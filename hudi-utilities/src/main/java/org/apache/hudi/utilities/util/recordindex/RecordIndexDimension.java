/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hudi.utilities.util.recordindex;

import org.apache.hudi.avro.model.HoodieRestorePlan;
import org.apache.hudi.client.common.HoodieSparkEngineContext;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.engine.HoodieEngineContext;
import org.apache.hudi.common.engine.ReaderContextFactory;
import org.apache.hudi.common.fs.FSUtils;
import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.model.HoodieWriteStat;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.TableSchemaResolver;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.table.timeline.InstantGenerator;
import org.apache.hudi.common.table.view.FileSystemViewManager;
import org.apache.hudi.common.table.view.FileSystemViewStorageConfig;
import org.apache.hudi.common.table.view.HoodieTableFileSystemView;
import org.apache.hudi.common.table.view.SyncableFileSystemView;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.VisibleForTesting;
import org.apache.hudi.common.util.collection.MappingIterator;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.config.HoodieCleanConfig;
import org.apache.hudi.exception.HoodieValidationException;
import org.apache.hudi.metadata.HoodieTableMetadata;
import org.apache.hudi.metadata.HoodieTableMetadataUtil;
import org.apache.hudi.metadata.MetadataPartitionType;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StorageConfiguration;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.utilities.util.BranchBeacon;
import org.apache.hudi.utilities.util.ExecutorReads;
import org.apache.hudi.utilities.util.ExecutorReads.GuardedReads;
import org.apache.hudi.utilities.util.ExecutorReads.ReadFailures;
import org.apache.hudi.utilities.util.Inconclusive;
import org.apache.hudi.utilities.util.InconclusiveCause;
import org.apache.hudi.utilities.util.JavaSerializedPayload;
import org.apache.hudi.utilities.util.ValidationMode;

import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.util.CollectionAccumulator;
import org.apache.spark.util.LongAccumulator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import scala.Tuple2;

import static org.apache.hudi.common.table.timeline.InstantComparison.GREATER_THAN;
import static org.apache.hudi.common.table.timeline.InstantComparison.compareTimestamps;

/**
 * The record index dimension of the v2 validator: compares every record key of the data table's
 * latest merged file slices with the record level index, both read at one pinned snapshot.
 *
 * <p>Data rows and RLI rows are read on executors and shuffled by comparison key straight into
 * {@code ceil(estimatedRows / rowsPerTask)} sorted partitions and matched one key at a time by
 * {@link RecordIndexKeyMatcher}, so neither side is ever held in memory.
 *
 * <p>A run that reaches no verdict concludes {@link Outcome#INCONCLUSIVE} under an
 * {@link InconclusiveCause}, with the mode contract of the FS-MDT comparison: fail-fast logs the
 * cause's marker and passes, exhaustive fails.
 */
public final class RecordIndexDimension {

  private static final Logger LOG = LoggerFactory.getLogger(RecordIndexDimension.class);

  private static final String RECORD_INDEX_PARTITION = MetadataPartitionType.RECORD_INDEX.getPartitionPath();

  private RecordIndexDimension() {
  }

  public enum Outcome {
    /** Every key matched. */
    PASS,
    /** At least one finding: the index disagrees with the data. */
    FAIL,
    /** No verdict; {@link Result#getInconclusive()} names the cause. */
    INCONCLUSIVE,
    /** The table has no record index, or does not populate meta fields. */
    NOT_APPLICABLE
  }

  /**
   * What one run of the dimension concluded, and the failure it raises, if any: a FAIL always, an
   * INCONCLUSIVE in exhaustive mode only. An INCONCLUSIVE result's tally holds whatever was matched
   * before the run lost its footing; its counts are not findings.
   */
  public static final class Result implements Serializable {

    private static final long serialVersionUID = 1L;

    private final Outcome outcome;
    private final RecordIndexTally tally;
    private final Option<String> reportDir;
    private final Option<Inconclusive> inconclusive;
    private final Option<String> notApplicableReason;
    private final Option<HoodieValidationException> failure;

    private Result(Outcome outcome, RecordIndexTally tally, Option<String> reportDir, Option<Inconclusive> inconclusive,
                   Option<String> notApplicableReason, Option<HoodieValidationException> failure) {
      this.outcome = outcome;
      this.tally = tally;
      this.reportDir = reportDir;
      this.inconclusive = inconclusive;
      this.notApplicableReason = notApplicableReason;
      this.failure = failure;
    }

    public static Result notApplicable(String basePath, String reason) {
      LOG.info("Record index validation (v2) is not applicable to table {}: {}", basePath, reason);
      return new Result(Outcome.NOT_APPLICABLE, new RecordIndexTally(0), Option.empty(), Option.empty(),
          Option.of(reason), Option.empty());
    }

    /**
     * No verdict. Fail-fast logs the cause's marker and passes; exhaustive carries the failure it
     * raises, so a run that never looked at the index cannot read as a clean one.
     */
    public static Result inconclusive(RecordIndexRunSettings settings, Inconclusive inconclusive,
                                      RecordIndexTally tally) {
      InconclusiveCause cause = inconclusive.getCause();
      Option<HoodieValidationException> failure = Option.empty();
      if (settings.getMode() == ValidationMode.EXHAUSTIVE) {
        BranchBeacon.hit(cause.exhaustiveBeacon());
        failure = Option.of(new HoodieValidationException(cause.messagePrefix() + settings.getBasePath() + ": "
            + inconclusive.getReason() + cause.messageTail()));
      } else {
        BranchBeacon.hit(cause.failFastBeacon());
        LOG.warn(skippedMessage(cause, settings.getBasePath(), inconclusive.getReason()));
      }
      return new Result(Outcome.INCONCLUSIVE, tally, Option.empty(), Option.of(inconclusive), Option.empty(), failure);
    }

    static Result pass(RecordIndexTally tally) {
      return new Result(Outcome.PASS, tally, Option.empty(), Option.empty(), Option.empty(), Option.empty());
    }

    static Result fail(String basePath, RecordIndexTally tally, Option<String> reportDir) {
      return new Result(Outcome.FAIL, tally, reportDir, Option.empty(), Option.empty(),
          Option.of(new HoodieValidationException(failureMessage(basePath, tally))));
    }

    public Outcome getOutcome() {
      return outcome;
    }

    public RecordIndexTally getTally() {
      return tally;
    }

    /** The exhaustive report directory; present only for a FAIL whose report was fully written. */
    public Option<String> getReportDir() {
      return reportDir;
    }

    /** Why an INCONCLUSIVE run reached no verdict; empty for every other outcome. */
    public Option<Inconclusive> getInconclusive() {
      return inconclusive;
    }

    /** Why the dimension reached no verdict, or was not applicable. */
    public Option<String> getReason() {
      return inconclusive.isPresent() ? Option.of(inconclusive.get().getReason()) : notApplicableReason;
    }

    /** What this outcome raises: a FAIL's findings, or an exhaustive INCONCLUSIVE. */
    public Option<HoodieValidationException> getFailure() {
      return failure;
    }

    @Override
    public String toString() {
      return "RecordIndexDimension.Result{" + outcome + ", " + tally + ", reportDir=" + reportDir
          + ", inconclusive=" + inconclusive + ", notApplicable=" + notApplicableReason + '}';
    }
  }

  /** The line a fail-fast run that reached no record index verdict leaves; it starts with the cause's marker. */
  public static String skippedMessage(InconclusiveCause cause, String basePath, String reason) {
    return cause.marker() + " table=" + basePath + " - " + reason + "; the record index was not validated on this run";
  }

  /**
   * Whether the table has a record index the dimension applies to: it populates meta fields (the data
   * side reads {@code _hoodie_record_key}) and lists {@code record_index} as completed or being built.
   * One being built still applies; a run then concludes INCONCLUSIVE with {@link InconclusiveCause#RLI_BEING_BUILT}.
   * Public for callers outside this module that decide whether to request the dimension.
   */
  public static boolean isApplicable(HoodieTableConfig tableConfig) {
    return !notApplicableReason(tableConfig).isPresent();
  }

  /** Why the dimension does not apply to the table, if it does not. */
  public static Option<String> notApplicableReason(HoodieTableConfig tableConfig) {
    if (!tableConfig.populateMetaFields()) {
      return Option.of("table does not populate meta fields");
    }
    if (!tableConfig.getMetadataPartitions().contains(RECORD_INDEX_PARTITION)
        && !tableConfig.getMetadataPartitionsInflight().contains(RECORD_INDEX_PARTITION)) {
      return Option.of("the table has no record_index metadata partition (completed: "
          + tableConfig.getMetadataPartitions() + ")");
    }
    return Option.empty();
  }

  /** Why the record index cannot be read as a whole now: it is being built or rebuilt, if so. */
  public static Option<String> beingBuiltReason(HoodieTableConfig tableConfig) {
    if (!tableConfig.getMetadataPartitionsInflight().contains(RECORD_INDEX_PARTITION)) {
      return Option.empty();
    }
    return Option.of("the record_index metadata partition is being built or rebuilt (completed: "
        + tableConfig.getMetadataPartitions() + ", inflight: " + tableConfig.getMetadataPartitionsInflight() + "); "
        + "if it stays inflight across runs, a failed initialisation was never retried: rebuild or drop the index");
  }

  /**
   * The data side of a pin: the data timeline {@code T_prev}, a meta client frozen at it for the
   * executors, the served view they read through, and the partitions and slices it listed.
   */
  public static final class DataSide {

    private final HoodieTimeline tPrev;
    private final HoodieTableMetaClient metaClient;
    private final FileSystemViewStorageConfig remoteViewConfig;
    private final List<String> partitions;
    private final long sliceCount;
    private final HoodieSchema tableSchema;
    private final ReaderContextFactory<?> readerContexts;

    private DataSide(HoodieTimeline tPrev, HoodieTableMetaClient metaClient, FileSystemViewStorageConfig remoteViewConfig,
                     List<String> partitions, long sliceCount, HoodieSchema tableSchema,
                     ReaderContextFactory<?> readerContexts) {
      this.tPrev = tPrev;
      this.metaClient = metaClient;
      this.remoteViewConfig = remoteViewConfig;
      this.partitions = partitions;
      this.sliceCount = sliceCount;
      this.tableSchema = tableSchema;
      this.readerContexts = readerContexts;
    }

    public HoodieTimeline getTPrev() {
      return tPrev;
    }
  }

  /** The record index side of a pin: its merged slices, valid instants and layout, read after {@code T_prev}. */
  public static final class RecordIndexSide {

    private final HoodieTableMetaClient metadataMetaClient;
    private final List<FileSlice> slices;
    private final Set<String> validInstants;
    private final String latestMetadataInstant;
    private final RecordIndexLayout layout;

    private RecordIndexSide(HoodieTableMetaClient metadataMetaClient, List<FileSlice> slices, Set<String> validInstants,
                            String latestMetadataInstant, RecordIndexLayout layout) {
      this.metadataMetaClient = metadataMetaClient;
      this.slices = slices;
      this.validInstants = validInstants;
      this.latestMetadataInstant = latestMetadataInstant;
      this.layout = layout;
    }
  }

  /** A usable pin: both sides, captured inside one stability bracket. */
  public static final class Pin {

    private final DataSide data;
    private final RecordIndexSide index;

    private Pin(DataSide data, RecordIndexSide index) {
      this.data = data;
      this.index = index;
    }

    public DataSide getData() {
      return data;
    }

    /**
     * Captures both sides inside the stability bracket, right after {@code dataMetaClient} read
     * {@code T_prev} and its table config. The data side is listed through {@code servedView}.
     *
     * @param dataMetaClient   its active timeline is {@code T_prev}; copied here, so a later reload of it
     *                         cannot change what the executors read
     * @param remoteViewConfig how executors reach {@code servedView}
     */
    public static PinCapture capture(HoodieTimeline tPrev, HoodieTableMetaClient dataMetaClient,
                                     SyncableFileSystemView servedView, FileSystemViewStorageConfig remoteViewConfig,
                                     HoodieEngineContext listingContext) throws IOException {
      HoodieTableConfig tableConfig = dataMetaClient.getTableConfig();
      Option<String> notApplicable = notApplicableReason(tableConfig);
      if (notApplicable.isPresent()) {
        return new PinCapture.NotApplicable(notApplicable.get());
      }
      Option<String> beingBuilt = beingBuiltReason(tableConfig);
      if (beingBuilt.isPresent()) {
        return new PinCapture.Unusable(new Inconclusive(InconclusiveCause.RLI_BEING_BUILT, beingBuilt.get()));
      }
      HoodieTableMetaClient frozen = new JavaSerializedPayload<>(dataMetaClient).get();
      // Listed inside the bracket: a partition added before T_prev must not be missed.
      List<String> partitions = FSUtils.getAllPartitionPaths(listingContext, frozen, true);
      long sliceCount = 0;
      for (String partition : partitions) {
        sliceCount += servedView.getLatestFileSlices(partition).count();
      }
      // Both read commit metadata, so both resolve inside the bracket: a revert after it deletes those files.
      HoodieSchema tableSchema;
      try {
        tableSchema = new TableSchemaResolver(frozen).getTableSchema();
      } catch (IOException e) {
        throw e;
      } catch (Exception e) {
        throw new IOException("Could not resolve the table schema at the pinned timeline of " + frozen.getBasePath(), e);
      }
      ReaderContextFactory<?> readerContexts = listingContext.getReaderContextFactory(frozen);
      DataSide data = new DataSide(tPrev, frozen, remoteViewConfig, partitions, sliceCount, tableSchema, readerContexts);

      HoodieTableMetaClient mdtClient = HoodieTableMetaClient.builder()
          .setConf(dataMetaClient.getStorageConf().newInstance())
          .setBasePath(HoodieTableMetadata.getMetadataTableBasePath(dataMetaClient.getBasePath()))
          .setLoadActiveTimelineOnLoad(true)
          .build();
      List<FileSlice> slices;
      try (HoodieTableFileSystemView fsView = HoodieTableMetadataUtil.getFileSystemViewForMetadataTable(mdtClient)) {
        slices = HoodieTableMetadataUtil.getPartitionLatestMergedFileSlices(mdtClient, fsView, RECORD_INDEX_PARTITION);
      }
      String latestMetadataInstant = mdtClient.getActiveTimeline().filterCompletedInstants().lastInstant()
          .map(HoodieInstant::requestedTime).orElse(null);
      Set<String> validInstants = new HashSet<>(RecordIndexValidInstants.forPinnedDataTimeline(tPrev, frozen, mdtClient));
      RecordIndexLayout layout;
      try {
        layout = RecordIndexLayout.of(slices);
      } catch (IllegalArgumentException e) {
        return PinCapture.Unusable.of("the record index file groups mix the global and partitioned layouts: "
            + e.getMessage());
      }
      if (slices.isEmpty()) {
        return PinCapture.Unusable.of("the metadata table lists no record index file group");
      }
      if (validInstants.isEmpty() || latestMetadataInstant == null) {
        return PinCapture.Unusable.of("no metadata table instant is valid for reading the record index at the "
            + "pinned data timeline");
      }
      return new PinCapture.Usable(new Pin(data, new RecordIndexSide(mdtClient, slices, validInstants,
          latestMetadataInstant, layout)));
    }
  }

  /** What one pinning attempt captured: {@link NotApplicable}, {@link Unusable} or {@link Usable}. */
  public abstract static class PinCapture {

    private PinCapture() {
    }

    /** The table has no record index the dimension applies to. */
    public static final class NotApplicable extends PinCapture {
      private final String reason;

      NotApplicable(String reason) {
        this.reason = reason;
      }

      public String getReason() {
        return reason;
      }
    }

    /** The pin holds but the record index cannot be read at it; the run reaches no verdict. */
    public static final class Unusable extends PinCapture {
      private final Inconclusive inconclusive;

      Unusable(Inconclusive inconclusive) {
        this.inconclusive = inconclusive;
      }

      static Unusable of(String reason) {
        return new Unusable(new Inconclusive(InconclusiveCause.RLI_PIN_UNUSABLE, reason));
      }

      public Inconclusive getInconclusive() {
        return inconclusive;
      }
    }

    /** Both sides captured; the dimension can run. */
    public static final class Usable extends PinCapture {
      private final Pin pin;

      Usable(Pin pin) {
        this.pin = pin;
      }

      public Pin getPin() {
        return pin;
      }
    }
  }

  /**
   * Steps 2-4 over a usable pin: read, match, then read {@code T_aft} and conclude.
   *
   * @param readTAft reads {@code T_aft} through a separate meta client; called once, after the scan
   */
  public static Result run(HoodieSparkEngineContext engineContext, RecordIndexRunSettings settings, Pin pin,
                           Supplier<HoodieTimeline> readTAft) throws Exception {
    JavaSparkContext jsc = engineContext.getJavaSparkContext();
    long startMs = System.currentTimeMillis();
    ReadFailures readFailures = new ReadFailures(jsc, "mdtValidatorV2RecordIndexReadFailures");
    CollectionAccumulator<MissingSlice> missing = jsc.sc().collectionAccumulator("mdtValidatorV2RecordIndexMissingSlices");
    JavaRDD<RecordIndexRow> rows = dataRows(engineContext, settings, pin, readFailures, missing)
        .union(rliRows(jsc, settings, pin.index, readFailures, missing));
    // Read after the pin: it only sizes the shuffle, so it need not be inside the stability bracket.
    long estimatedRows = estimateRliRows(pin.index.metadataMetaClient, pin.index.latestMetadataInstant);
    int tasks = matchTasks(estimatedRows, pin.index.slices.size(), settings.getRowsPerTask());
    LOG.info("Record index validation (v2) of table {} ({} data file slice(s), {} record index file slice(s), "
            + "about {} record index row(s)) matching across {} task(s)", settings.getBasePath(), pin.data.sliceCount,
        pin.index.slices.size(), estimatedRows, tasks);
    LongAccumulator writeFailures = jsc.sc().longAccumulator("mdtValidatorV2RecordIndexReportWriteFailures");
    RecordIndexTally tally = match(rows, tasks, settings, pin.data.metaClient.getStorageConf(), writeFailures);
    // A revert removes files whose slice stays latest, so it is checked before a missed read is read as lost storage.
    HoodieTimeline tAft = readTAft.get();
    Option<String> unstable = revertedCompletedInstant(pin.data.tPrev, tAft, pin.data.metaClient.getInstantGenerator());
    if (unstable.isPresent()) {
      return Result.inconclusive(settings, new Inconclusive(InconclusiveCause.RLI_REVERTED_DURING_SCAN, unstable.get()),
          readFailures.any() ? new RecordIndexTally(0) : tally);
    }
    // Reads run inside the match's shuffle, so this is the only point at which a missed read is known.
    if (readFailures.any()) {
      return Result.inconclusive(settings, missingFileInconclusive(engineContext, settings, pin, tAft, readFailures,
          missing.value(), System.currentTimeMillis() - startMs), new RecordIndexTally(0));
    }
    LOG.info("Record index validation (v2) of table {} completed in {} ms: {}", settings.getBasePath(),
        System.currentTimeMillis() - startMs, tally);
    if (tally.findingCount() == 0) {
      return Result.pass(tally);
    }
    return Result.fail(settings.getBasePath(), tally, completeReport(settings, pin.data.metaClient, tally,
        writeFailures.value()));
  }

  /**
   * Sizes the match shuffle from twice the RLI estimate, one row per side. A wrong estimate only
   * changes task size, never a verdict; with no estimate, two tasks per RLI file group.
   */
  public static int matchTasks(long estimatedRliRows, int rliFileGroups, long rowsPerTask) {
    if (estimatedRliRows <= 0) {
      return Math.max(1, 2 * rliFileGroups);
    }
    long rows = 2 * estimatedRliRows;
    return (int) Math.min(Integer.MAX_VALUE, Math.max(1L, (rows + rowsPerTask - 1) / rowsPerTask));
  }

  /**
   * The record index rows written by the latest completed MDT compaction at or before
   * {@code latestMetadataInstant} plus every deltacommit after it (all deltacommits when none is
   * active). Updates and deletes count again, so this over-estimates; 0 when nothing can be read.
   */
  public static long estimateRliRows(HoodieTableMetaClient mdtClient, String latestMetadataInstant) {
    if (latestMetadataInstant == null) {
      return 0L;
    }
    try {
      HoodieTimeline completed = mdtClient.getActiveTimeline().filterCompletedInstants()
          .findInstantsBeforeOrEquals(latestMetadataInstant);
      Option<HoodieInstant> compaction = completed.filter(i -> HoodieTimeline.COMMIT_ACTION.equals(i.getAction()))
          .lastInstant();
      List<HoodieInstant> sources = new ArrayList<>();
      compaction.ifPresent(sources::add);
      completed.filter(i -> HoodieTimeline.DELTA_COMMIT_ACTION.equals(i.getAction())
              && (!compaction.isPresent() || i.requestedTime().compareTo(compaction.get().requestedTime()) > 0))
          .getInstantsAsStream().forEach(sources::add);
      long rows = 0;
      for (HoodieInstant source : sources) {
        List<HoodieWriteStat> stats = completed.readCommitMetadata(source).getWriteStats(RECORD_INDEX_PARTITION);
        if (stats != null) {
          rows += stats.stream().mapToLong(HoodieWriteStat::getNumWrites).sum();
        }
      }
      return rows;
    } catch (Exception e) {
      LOG.warn("Could not estimate the record index row count of {}; sizing the match by file group",
          mdtClient.getBasePath(), e);
      return 0L;
    }
  }

  /** The message of the {@code HoodieValidationException} a FAIL raises: counts, then samples. */
  public static String failureMessage(String basePath, RecordIndexTally tally) {
    StringBuilder sb = new StringBuilder("Record index validation (v2) failed for table ").append(basePath)
        .append(": ").append(tally.findingCount()).append(" finding(s)");
    for (RecordIndexVerdict verdict : RecordIndexVerdict.values()) {
      if (verdict != RecordIndexVerdict.MATCH && tally.count(verdict) > 0) {
        sb.append(", ").append(verdict).append('=').append(tally.count(verdict));
      }
    }
    sb.append(" (").append(RecordIndexVerdict.MATCH).append('=').append(tally.count(RecordIndexVerdict.MATCH))
        .append("); samples:");
    for (RecordIndexVerdict verdict : RecordIndexVerdict.values()) {
      for (String sample : tally.samples(verdict)) {
        sb.append("\n  ").append(sample);
      }
    }
    return sb.toString();
  }

  /** A file slice a read task lost a file of. Each failed task records one: it stops at its first. */
  static final class MissingSlice implements Serializable {
    private static final long serialVersionUID = 1L;

    private final boolean recordIndexSide;
    private final String partition;
    private final String fileId;
    private final String baseInstant;
    // Every file of the slice as the pin listed it, path to the instant that wrote it.
    private final LinkedHashMap<String, String> files = new LinkedHashMap<>();
    private final Set<String> logFiles = new HashSet<>();

    MissingSlice(boolean recordIndexSide, FileSlice slice) {
      this.recordIndexSide = recordIndexSide;
      this.partition = slice.getPartitionPath();
      this.fileId = slice.getFileId();
      this.baseInstant = slice.getBaseInstantTime();
      slice.getBaseFile().ifPresent(f -> files.put(f.getPath(), f.getCommitTime()));
      slice.getLogFiles().forEach(f -> {
        files.put(f.getPath().toString(), f.getDeltaCommitTime());
        logFiles.add(f.getPath().toString());
      });
    }

    boolean isIn(Stream<FileSlice> latest) {
      return latest.anyMatch(s -> s.getFileId().equals(fileId) && s.getBaseInstantTime().equals(baseInstant));
    }

    /**
     * Whether the comparison reads the rows of the file at {@code path}: on the record index side a
     * base file, or a log file of a pinned valid instant; on the data side, a file of a completed instant.
     */
    private boolean comparisonReads(String path, Pin pin) {
      String instant = files.get(path);
      if (recordIndexSide) {
        return !logFiles.contains(path) || pin.index.validInstants.contains(instant);
      }
      return pin.data.tPrev.filterCompletedInstants().containsInstant(instant);
    }

    @Override
    public boolean equals(Object o) {
      if (!(o instanceof MissingSlice)) {
        return false;
      }
      MissingSlice that = (MissingSlice) o;
      return recordIndexSide == that.recordIndexSide && partition.equals(that.partition) && fileId.equals(that.fileId)
          && baseInstant.equals(that.baseInstant);
    }

    @Override
    public int hashCode() {
      return Objects.hash(recordIndexSide, partition, fileId, baseInstant);
    }

    @Override
    public String toString() {
      return (recordIndexSide ? "record index" : "data") + " file slice " + partition + "/" + fileId + "@" + baseInstant;
    }
  }

  /** The checks that tell why pinned files went missing, behind a seam so the classification can be unit tested. */
  @VisibleForTesting
  interface MissingFileChecks {

    /**
     * The missing slices whose every gone file is one the comparison does not read, mapped to the
     * instants that wrote those files.
     */
    Map<MissingSlice, Set<String>> goneOutsideTheValidSet() throws Exception;

    /** A rollback or restore not complete at {@code T_prev} that targets every instant given, described. */
    Option<String> revertOf(Set<String> instants) throws Exception;

    /** Of {@code missing}, the slices a freshly loaded timeline still lists as latest. */
    List<MissingSlice> stillListed(List<MissingSlice> missing) throws Exception;
  }

  private static Inconclusive missingFileInconclusive(HoodieEngineContext engineContext, RecordIndexRunSettings settings,
                                                      Pin pin, HoodieTimeline tAft, ReadFailures failures,
                                                      List<MissingSlice> missing, long scanMs) {
    return classifyMissingFiles(settings, failures, missing, scanMs, new MissingFileChecks() {
      @Override
      public Map<MissingSlice, Set<String>> goneOutsideTheValidSet() throws IOException {
        return RecordIndexDimension.goneOutsideTheValidSet(pin, missing);
      }

      @Override
      public Option<String> revertOf(Set<String> instants) throws IOException {
        return RecordIndexDimension.revertOf(pin.data.tPrev, tAft, pin.data.metaClient.getInstantGenerator(), instants);
      }

      @Override
      public List<MissingSlice> stillListed(List<MissingSlice> unexplained) throws IOException {
        return RecordIndexDimension.stillListed(engineContext, pin, unexplained);
      }
    });
  }

  /**
   * Why pinned files went missing. A file the comparison does not read (of an instant outside the
   * pinned valid set) is never lost storage that matters: a revert if one targets it, else unclassified.
   * Otherwise a slice a fresh timeline no longer lists as latest was removed by a service the scan
   * outlasted, and one it still lists means storage lost a file the table depends on. A failing check
   * leaves the cause unclassified, so the reason names neither retention nor a retry.
   */
  @VisibleForTesting
  static Inconclusive classifyMissingFiles(RecordIndexRunSettings settings, ReadFailures failures,
                                           List<MissingSlice> missing, long scanMs, MissingFileChecks checks) {
    String first = String.join("; ", failures.samples());
    List<MissingSlice> unexplained;
    try {
      Map<MissingSlice, Set<String>> outside = checks.goneOutsideTheValidSet();
      unexplained = missing.stream().filter(m -> !outside.containsKey(m)).distinct().collect(Collectors.toList());
      if (!outside.isEmpty() && unexplained.isEmpty()) {
        Set<String> instants = new TreeSet<>();
        outside.values().forEach(instants::addAll);
        String gone = failures.count() + " read task(s) could not read files of instant(s) " + instants
            + ", which the pinned timeline does not count as valid (missing: " + outside.keySet() + "; first: " + first
            + ")";
        Option<String> revert = checks.revertOf(instants);
        if (revert.isPresent()) {
          return new Inconclusive(InconclusiveCause.RLI_REVERTED_DURING_SCAN, gone + "; " + revert.get());
        }
        return new Inconclusive(InconclusiveCause.RLI_MISSING_FILE_UNCLASSIFIED, gone + "; no rollback or restore "
            + "that was not complete at the pinned timeline targets them. The comparison does not read these files, "
            + "so this is not a lost file it depends on");
      }
    } catch (Exception e) {
      return unclassified(settings, failures, missing, scanMs, first, e);
    }
    List<MissingSlice> listed;
    try {
      listed = checks.stillListed(unexplained);
    } catch (Exception e) {
      return unclassified(settings, failures, missing, scanMs, first, e);
    }
    if (listed.isEmpty()) {
      return new Inconclusive(InconclusiveCause.RLI_PINNED_FILE_MISSING, readFailedReason(settings, failures, scanMs));
    }
    return new Inconclusive(InconclusiveCause.RLI_LISTED_FILE_MISSING, failures.count()
        + " read task(s) could not read a file of a slice the metadata table still lists as latest (still listed: "
        + listed + "; first: " + first + "); storage lost a file the table depends "
        + "on, which a retry does not fix; run with --validate-fs-mdt-diff to compare the metadata table's listing "
        + "with storage");
  }

  private static Inconclusive unclassified(RecordIndexRunSettings settings, ReadFailures failures,
                                           List<MissingSlice> missing, long scanMs, String first, Exception e) {
    LOG.warn("Could not classify the missing file slices {} of table {}", missing, settings.getBasePath(), e);
    return new Inconclusive(InconclusiveCause.RLI_MISSING_FILE_UNCLASSIFIED, failures.count()
        + " read task(s) could not read a pinned file slice after a " + scanMs + " ms scan (missing: " + missing
        + "; first: " + first + "); the validator could not classify why, because checking the missing slices "
        + "failed (" + e + "); run with --validate-fs-mdt-diff to compare the metadata table's listing with storage");
  }

  /**
   * The missing slices whose every file gone from storage is one the comparison does not read, mapped
   * to the instants that wrote those files. A slice with no gone file, or a gone file the comparison
   * reads, is left out.
   */
  @VisibleForTesting
  static Map<MissingSlice, Set<String>> goneOutsideTheValidSet(Pin pin, List<MissingSlice> missing) throws IOException {
    HoodieStorage storage = pin.data.metaClient.getStorage();
    Map<MissingSlice, Set<String>> outside = new LinkedHashMap<>();
    for (MissingSlice m : new LinkedHashSet<>(missing)) {
      Set<String> instants = new TreeSet<>();
      boolean explained = true;
      for (Map.Entry<String, String> file : m.files.entrySet()) {
        if (!storage.exists(new StoragePath(file.getKey()))) {
          explained &= !m.comparisonReads(file.getKey(), pin);
          instants.add(file.getValue());
        }
      }
      if (explained && !instants.isEmpty()) {
        outside.put(m, instants);
      }
    }
    return outside;
  }

  /**
   * A rollback or restore of {@code tAft} that was not complete at {@code tPrev} and targets every
   * instant in {@code targets}, described; empty when none does.
   */
  @VisibleForTesting
  static Option<String> revertOf(HoodieTimeline tPrev, HoodieTimeline tAft, InstantGenerator instants,
                                 Set<String> targets) throws IOException {
    Set<String> completedAtPrev = tPrev.filterCompletedInstants().getInstantsAsStream()
        .map(HoodieInstant::requestedTime).collect(Collectors.toSet());
    Set<String> uncovered = new TreeSet<>(targets);
    List<String> reverts = new ArrayList<>();
    for (HoodieInstant revert : tAft.getRollbackAndRestoreTimeline().getInstants()) {
      if (completedAtPrev.contains(revert.requestedTime())) {
        continue;
      }
      HoodieInstant requested = instants.createNewInstant(HoodieInstant.State.REQUESTED, revert.getAction(),
          revert.requestedTime());
      Set<String> covered;
      if (HoodieTimeline.RESTORE_ACTION.equals(revert.getAction())) {
        HoodieRestorePlan plan = tAft.readRestorePlan(requested);
        String savepoint = plan.getSavepointToRestoreTimestamp();
        covered = uncovered.stream().filter(t -> (savepoint != null && compareTimestamps(t, GREATER_THAN, savepoint))
            || plan.getInstantsToRollback().stream().anyMatch(i -> i.getCommitTime().equals(t)))
            .collect(Collectors.toSet());
      } else {
        String target = tAft.readRollbackPlan(requested).getInstantToRollback().getCommitTime();
        covered = uncovered.contains(target) ? Collections.singleton(target) : Collections.emptySet();
      }
      if (!covered.isEmpty()) {
        uncovered.removeAll(covered);
        reverts.add(revert.getAction() + " " + revert.requestedTime() + " (" + revert.getState()
            + " at the post-scan timeline) reverts " + new TreeSet<>(covered));
      }
    }
    return uncovered.isEmpty() && !reverts.isEmpty() ? Option.of(String.join("; ", reverts)) : Option.empty();
  }

  /** The missing slices a freshly loaded timeline still lists as latest, on either side. */
  @VisibleForTesting
  static List<MissingSlice> stillListed(HoodieEngineContext engineContext, Pin pin, List<MissingSlice> missing)
      throws IOException {
    List<MissingSlice> listed = new ArrayList<>();
    HoodieTableMetaClient frozen = pin.data.metaClient;
    if (missing.stream().anyMatch(m -> !m.recordIndexSide)) {
      HoodieTableMetaClient fresh = HoodieTableMetaClient.builder().setConf(frozen.getStorageConf().newInstance())
          .setBasePath(frozen.getBasePath()).setLoadActiveTimelineOnLoad(true).build();
      HoodieTimeline visible = fresh.getActiveTimeline().filterCompletedAndCompactionInstants();
      Option<HoodieInstant> latest = visible.lastInstant();
      // The same visible timeline and merged slices the data side read through.
      try (HoodieTableFileSystemView view = FileSystemViewManager.createInMemoryFileSystemViewWithTimeline(
          engineContext, fresh, HoodieMetadataConfig.newBuilder().enable(true).build(), visible)) {
        for (MissingSlice m : missing) {
          if (!m.recordIndexSide && latest.isPresent()
              && m.isIn(view.getLatestMergedFileSlicesBeforeOrOn(m.partition, latest.get().requestedTime()))) {
            listed.add(m);
          }
        }
      }
    }
    if (missing.stream().anyMatch(m -> m.recordIndexSide)) {
      HoodieTableMetaClient mdtClient = HoodieTableMetaClient.builder().setConf(frozen.getStorageConf().newInstance())
          .setBasePath(HoodieTableMetadata.getMetadataTableBasePath(frozen.getBasePath()))
          .setLoadActiveTimelineOnLoad(true).build();
      List<FileSlice> latest;
      try (HoodieTableFileSystemView fsView = HoodieTableMetadataUtil.getFileSystemViewForMetadataTable(mdtClient)) {
        latest = HoodieTableMetadataUtil.getPartitionLatestMergedFileSlices(mdtClient, fsView, RECORD_INDEX_PARTITION);
      }
      for (MissingSlice m : missing) {
        if (m.recordIndexSide && m.isIn(latest.stream())) {
          listed.add(m);
        }
      }
    }
    return listed;
  }

  private static String readFailedReason(RecordIndexRunSettings settings, ReadFailures failures, long scanMs) {
    String retained = settings.getProps().getProperty(HoodieCleanConfig.CLEANER_COMMITS_RETAINED.key());
    return failures.count() + " read task(s) could not read a pinned file slice after a " + scanMs + " ms scan (first: "
        + String.join("; ", failures.samples()) + "); a fresh timeline no longer lists the slice as latest, so the "
        + "scan outlasted cleaner retention; retry in a quieter window, with more executors, or with higher "
        + HoodieCleanConfig.CLEANER_COMMITS_RETAINED.key()
        + (retained == null ? "" : " (validator config: " + retained + ")");
  }

  private static JavaRDD<RecordIndexRow> dataRows(HoodieSparkEngineContext engineContext, RecordIndexRunSettings settings,
                                                  Pin pin, ReadFailures readFailures,
                                                  CollectionAccumulator<MissingSlice> missing) throws Exception {
    JavaSparkContext jsc = engineContext.getJavaSparkContext();
    DataSide data = pin.data;
    Option<HoodieInstant> maxInstant = data.tPrev.filterCompletedAndCompactionInstants().lastInstant();
    Option<HoodieInstant> latestCompleted = data.tPrev.filterCompletedInstants().lastInstant();
    if (data.partitions.isEmpty() || !maxInstant.isPresent() || !latestCompleted.isPresent()) {
      return jsc.emptyRDD();
    }
    String maxInstantTime = maxInstant.get().requestedTime();
    String latestCompletedTime = latestCompleted.get().requestedTime();
    HoodieTableMetaClient dataMetaClient = data.metaClient;
    FileSystemViewStorageConfig remoteViewConfig = data.remoteViewConfig;
    Properties props = settings.getProps();
    RecordIndexLayout layout = pin.index.layout;
    HoodieSchema tableSchema = data.tableSchema;
    ReaderContextFactory<?> readerContexts = data.readerContexts;
    int listTasks = Math.max(1, Math.min(data.partitions.size(), settings.getReadParallelism()));
    int readTasks = (int) Math.max(1, Math.min(data.sliceCount, settings.getReadParallelism()));
    return jsc.parallelize(data.partitions, listTasks)
        .mapPartitions(partitions -> {
          SyncableFileSystemView view = ExecutorReads.remoteView(dataMetaClient, remoteViewConfig, props);
          List<JavaSerializedPayload<Pair<String, FileSlice>>> slices = new ArrayList<>();
          while (partitions.hasNext()) {
            String partition = partitions.next();
            view.getLatestMergedFileSlicesBeforeOrOn(partition, maxInstantTime)
                .forEach(slice -> slices.add(new JavaSerializedPayload<>(Pair.of(partition, slice))));
          }
          return slices.iterator();
        })
        .repartition(readTasks)
        .mapPartitions(slices -> new GuardedReads<>(slices, p -> RecordIndexDataSideReader.read(p.get().getRight(),
            p.get().getLeft(), dataMetaClient, readerContexts, tableSchema, latestCompletedTime, layout, props),
            readFailures, "data file slice", p -> missing.add(new MissingSlice(false, p.get().getRight()))));
  }

  private static JavaRDD<RecordIndexRow> rliRows(JavaSparkContext jsc, RecordIndexRunSettings settings,
                                                 RecordIndexSide index, ReadFailures readFailures,
                                                 CollectionAccumulator<MissingSlice> missing) {
    HoodieTableMetaClient mdtClient = index.metadataMetaClient;
    Set<String> validInstants = index.validInstants;
    String latestMetadataInstant = index.latestMetadataInstant;
    TypedProperties readerProps = TypedProperties.copy(settings.getProps());
    RecordIndexLayout layout = index.layout;
    List<JavaSerializedPayload<FileSlice>> slices = index.slices.stream().map(JavaSerializedPayload::new)
        .collect(Collectors.toList());
    return jsc.parallelize(slices, slices.size())
        .mapPartitions(it -> new GuardedReads<>(it, s -> RecordIndexRliSideReader.read(s.get(), mdtClient,
            validInstants, latestMetadataInstant, readerProps, layout), readFailures, "record index file slice",
            s -> missing.add(new MissingSlice(true, s.get()))));
  }

  private static RecordIndexTally match(JavaRDD<RecordIndexRow> rows, int tasks, RecordIndexRunSettings settings,
                                        StorageConfiguration<?> storageConf, LongAccumulator writeFailures) {
    RecordIndexKeyMatcher matcher = new RecordIndexKeyMatcher(settings.getSampleLimit());
    String reportDir = settings.getReportDir().orElse(null);
    // Tallies and slices travel as Java-serialized bytes: bare Kryo cannot rebuild an EnumMap or FileSlice.
    return rows.mapToPair(row -> new Tuple2<>(row, Boolean.TRUE))
        .repartitionAndSortWithinPartitions(RecordIndexRow.partitioner(tasks), RecordIndexRow.ORDER)
        .mapPartitionsWithIndex((partitionId, sorted) -> {
          Iterator<RecordIndexRow> keys = new MappingIterator<>(sorted, Tuple2::_1);
          if (reportDir == null) {
            return Collections.singletonList(new JavaSerializedPayload<>(matcher.match(keys, null))).iterator();
          }
          try (RecordIndexReportWriter.PartSink sink =
                   new RecordIndexReportWriter.PartSink(storageConf, reportDir, partitionId, writeFailures)) {
            return Collections.singletonList(new JavaSerializedPayload<>(matcher.match(keys, sink))).iterator();
          }
        }, false)
        // Tree-merged on executors so the driver receives a bounded number of sample-capped tallies.
        .treeReduce((a, b) -> new JavaSerializedPayload<>(a.get().merge(b.get())))
        .get();
  }

  /**
   * A completed instant of {@code tPrev} that {@code tAft} shows rolled back or restored: the scan may
   * have read files the revert removed or the index already forgot.
   */
  static Option<String> revertedCompletedInstant(HoodieTimeline tPrev, HoodieTimeline tAft, InstantGenerator instants) {
    Set<String> completedAtPrev = tPrev.filterCompletedInstants().getInstantsAsStream()
        .map(HoodieInstant::requestedTime).collect(Collectors.toSet());
    Set<String> pendingAtPrev = tPrev.getRollbackAndRestoreTimeline().filterInflightsAndRequested().getInstantsAsStream()
        .map(HoodieInstant::requestedTime).collect(Collectors.toSet());
    for (HoodieInstant revert : tAft.getRollbackAndRestoreTimeline().getInstants()) {
      if (completedAtPrev.contains(revert.requestedTime())) {
        continue;
      }
      String revertTime = revert.requestedTime();
      String when = pendingAtPrev.contains(revertTime) ? " was already pending at the pinned timeline"
          : " started during the scan";
      if (HoodieTimeline.RESTORE_ACTION.equals(revert.getAction())) {
        return Option.of("restore " + revertTime + when + " (" + revert.getState() + " at the post-scan timeline)");
      }
      String reverted;
      try {
        // The plan names the rollback's one target whatever its state, and stays until archival.
        reverted = tAft.readRollbackPlan(instants.createNewInstant(HoodieInstant.State.REQUESTED,
            HoodieTimeline.ROLLBACK_ACTION, revertTime)).getInstantToRollback().getCommitTime();
      } catch (Exception e) {
        return Option.of("rollback " + revertTime + when + " and its target could not be read: " + e.getMessage());
      }
      if (completedAtPrev.contains(reverted)) {
        return Option.of("rollback " + revertTime + when + " and reverts " + reverted
            + ", which was complete at the pinned timeline (" + revert.getState() + " at the post-scan timeline)");
      }
    }
    // Backstop for a revert archived before T_aft was read: commits are archived oldest first, so a
    // write newer than T_aft's first commit that is no longer complete was reverted.
    Option<HoodieInstant> firstWriteAft = tAft.getCommitsTimeline().firstInstant();
    if (firstWriteAft.isPresent()) {
      Set<String> completedWritesAft = tAft.getCommitsTimeline().filterCompletedInstants().getInstantsAsStream()
          .map(HoodieInstant::requestedTime).collect(Collectors.toSet());
      Option<String> gone = Option.fromJavaOptional(tPrev.getCommitsTimeline().filterCompletedInstants()
          .getInstantsAsStream().map(HoodieInstant::requestedTime)
          .filter(t -> !completedWritesAft.contains(t)
              && compareTimestamps(t, GREATER_THAN, firstWriteAft.get().requestedTime()))
          .findFirst());
      if (gone.isPresent()) {
        return Option.of(gone.get() + " was complete at the pinned timeline and is not at the post-scan timeline, "
            + "though newer than its first write " + firstWriteAft.get().requestedTime()
            + ": a rollback or restore reverted it and was archived");
      }
    }
    return Option.empty();
  }

  private static Option<String> completeReport(RecordIndexRunSettings settings, HoodieTableMetaClient dataMetaClient,
                                               RecordIndexTally tally, long writeFailures) {
    if (!settings.getReportDir().isPresent()) {
      return Option.empty();
    }
    String reportDir = settings.getReportDir().get();
    if (writeFailures > 0) {
      LOG.error("{} task(s) could not write their record index findings under {}; the report is incomplete and "
          + "not marked complete. The validation verdict is unaffected", writeFailures, reportDir);
      return Option.empty();
    }
    try {
      return Option.of(RecordIndexReportWriter.complete(dataMetaClient.getStorage(), reportDir,
          settings.getBasePath(), settings.getRunId(), settings.getMode().getFlagValue(), tally));
    } catch (Exception e) {
      LOG.error("Could not complete the record index report under {}; the validation verdict is unaffected",
          reportDir, e);
      return Option.empty();
    }
  }
}
