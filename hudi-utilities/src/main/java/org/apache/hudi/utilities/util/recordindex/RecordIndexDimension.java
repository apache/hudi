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

import org.apache.hudi.client.common.HoodieSparkEngineContext;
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
import org.apache.hudi.common.table.view.FileSystemViewStorageConfig;
import org.apache.hudi.common.table.view.HoodieTableFileSystemView;
import org.apache.hudi.common.table.view.SyncableFileSystemView;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.ValidationUtils;
import org.apache.hudi.common.util.collection.MappingIterator;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.config.HoodieCleanConfig;
import org.apache.hudi.exception.HoodieValidationException;
import org.apache.hudi.metadata.HoodieTableMetadata;
import org.apache.hudi.metadata.HoodieTableMetadataUtil;
import org.apache.hudi.metadata.MetadataPartitionType;
import org.apache.hudi.storage.StorageConfiguration;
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
import org.apache.spark.util.LongAccumulator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import scala.Tuple2;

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
    /** The table has no completed record index, or does not populate meta fields. */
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

    public static Result notApplicable(String basePath, HoodieTableConfig tableConfig) {
      String reason = !tableConfig.populateMetaFields() ? "table does not populate meta fields"
          : "the record_index metadata partition is not completed or is being rebuilt (completed: "
          + tableConfig.getMetadataPartitions() + ", inflight: " + tableConfig.getMetadataPartitionsInflight() + ")";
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
   * Whether the table config lists {@code record_index} as completed and not being (re)built, on a
   * table that populates meta fields: the data side reads keys from {@code _hoodie_record_key}.
   */
  public static boolean isApplicable(HoodieTableConfig tableConfig) {
    return tableConfig.populateMetaFields()
        && tableConfig.getMetadataPartitions().contains(RECORD_INDEX_PARTITION)
        && !tableConfig.getMetadataPartitionsInflight().contains(RECORD_INDEX_PARTITION);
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

    private DataSide(HoodieTimeline tPrev, HoodieTableMetaClient metaClient, FileSystemViewStorageConfig remoteViewConfig,
                     List<String> partitions, long sliceCount) {
      this.tPrev = tPrev;
      this.metaClient = metaClient;
      this.remoteViewConfig = remoteViewConfig;
      this.partitions = partitions;
      this.sliceCount = sliceCount;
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
    private final long estimatedRows;

    private RecordIndexSide(HoodieTableMetaClient metadataMetaClient, List<FileSlice> slices, Set<String> validInstants,
                            String latestMetadataInstant, RecordIndexLayout layout, long estimatedRows) {
      this.metadataMetaClient = metadataMetaClient;
      this.slices = slices;
      this.validInstants = validInstants;
      this.latestMetadataInstant = latestMetadataInstant;
      this.layout = layout;
      this.estimatedRows = estimatedRows;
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
      if (!isApplicable(dataMetaClient.getTableConfig())) {
        return PinCapture.notApplicable();
      }
      HoodieTableMetaClient frozen = new JavaSerializedPayload<>(dataMetaClient).get();
      // Listed inside the bracket: a partition added before T_prev must not be missed.
      List<String> partitions = FSUtils.getAllPartitionPaths(listingContext, frozen, true);
      long sliceCount = 0;
      for (String partition : partitions) {
        sliceCount += servedView.getLatestFileSlices(partition).count();
      }
      DataSide data = new DataSide(tPrev, frozen, remoteViewConfig, partitions, sliceCount);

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
        return PinCapture.unusable("the record index file groups mix the global and partitioned layouts: " + e.getMessage());
      }
      if (slices.isEmpty()) {
        return PinCapture.unusable("the metadata table lists no record index file group");
      }
      if (validInstants.isEmpty() || latestMetadataInstant == null) {
        return PinCapture.unusable("no metadata table instant is valid for reading the record index at the pinned "
            + "data timeline");
      }
      return PinCapture.usable(new Pin(data, new RecordIndexSide(mdtClient, slices, validInstants, latestMetadataInstant,
          layout, estimateRliRows(mdtClient, latestMetadataInstant))));
    }
  }

  /** What one pinning attempt captured: not applicable, unusable with a reason, or a usable {@link Pin}. */
  public static final class PinCapture {

    public enum Kind {
      NOT_APPLICABLE, UNUSABLE, USABLE
    }

    private final Kind kind;
    private final String unusableReason;
    private final Pin pin;

    private PinCapture(Kind kind, String unusableReason, Pin pin) {
      this.kind = kind;
      this.unusableReason = unusableReason;
      this.pin = pin;
    }

    static PinCapture notApplicable() {
      return new PinCapture(Kind.NOT_APPLICABLE, null, null);
    }

    static PinCapture unusable(String reason) {
      return new PinCapture(Kind.UNUSABLE, reason, null);
    }

    static PinCapture usable(Pin pin) {
      return new PinCapture(Kind.USABLE, null, pin);
    }

    public Kind getKind() {
      return kind;
    }

    public String getUnusableReason() {
      ValidationUtils.checkState(kind == Kind.UNUSABLE, "only an unusable capture has a reason; this one is " + kind);
      return unusableReason;
    }

    public Pin getPin() {
      ValidationUtils.checkState(kind == Kind.USABLE, "only a usable capture has a pin; this one is " + kind);
      return pin;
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
    JavaRDD<RecordIndexRow> rows = dataRows(engineContext, settings, pin, readFailures)
        .union(rliRows(jsc, settings, pin.index, readFailures));
    int tasks = matchTasks(pin.index.estimatedRows, pin.index.slices.size(), settings.getRowsPerTask());
    LOG.info("Record index validation (v2) of table {} ({} data file slice(s), {} record index file slice(s), "
            + "about {} record index row(s)) matching across {} task(s)", settings.getBasePath(), pin.data.sliceCount,
        pin.index.slices.size(), pin.index.estimatedRows, tasks);
    LongAccumulator writeFailures = jsc.sc().longAccumulator("mdtValidatorV2RecordIndexReportWriteFailures");
    RecordIndexTally tally = match(rows, tasks, settings, pin.data.metaClient.getStorageConf(), writeFailures);
    // Reads run inside the match's shuffle, so this is the only point at which a missed read is known.
    if (readFailures.any()) {
      return Result.inconclusive(settings, new Inconclusive(InconclusiveCause.RLI_PINNED_FILE_MISSING,
          readFailedReason(settings, readFailures, System.currentTimeMillis() - startMs)), new RecordIndexTally(0));
    }
    HoodieTimeline tAft = readTAft.get();
    Option<String> unstable = revertedCompletedInstant(pin.data.tPrev, tAft, pin.data.metaClient.getInstantGenerator());
    if (unstable.isPresent()) {
      return Result.inconclusive(settings, new Inconclusive(InconclusiveCause.RLI_REVERTED_DURING_SCAN, unstable.get()),
          tally);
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

  private static String readFailedReason(RecordIndexRunSettings settings, ReadFailures failures, long scanMs) {
    String retained = settings.getProps().getProperty(HoodieCleanConfig.CLEANER_COMMITS_RETAINED.key());
    return failures.count() + " read task(s) could not read a pinned file slice after a " + scanMs + " ms scan (first: "
        + String.join("; ", failures.samples()) + "); the scan outlasted cleaner retention or a pinned file was "
        + "removed; retry in a quieter window, with more executors, or with higher "
        + HoodieCleanConfig.CLEANER_COMMITS_RETAINED.key()
        + (retained == null ? "" : " (validator config: " + retained + ")");
  }

  private static JavaRDD<RecordIndexRow> dataRows(HoodieSparkEngineContext engineContext, RecordIndexRunSettings settings,
                                                  Pin pin, ReadFailures readFailures) throws Exception {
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
    HoodieSchema tableSchema = new TableSchemaResolver(dataMetaClient).getTableSchema();
    ReaderContextFactory<?> readerContexts = engineContext.getReaderContextFactory(dataMetaClient);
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
            readFailures, "data file slice"));
  }

  private static JavaRDD<RecordIndexRow> rliRows(JavaSparkContext jsc, RecordIndexRunSettings settings,
                                                 RecordIndexSide index, ReadFailures readFailures) {
    HoodieTableMetaClient mdtClient = index.metadataMetaClient;
    Set<String> validInstants = index.validInstants;
    String latestMetadataInstant = index.latestMetadataInstant;
    TypedProperties readerProps = TypedProperties.copy(settings.getProps());
    RecordIndexLayout layout = index.layout;
    List<JavaSerializedPayload<FileSlice>> slices = index.slices.stream().map(JavaSerializedPayload::new)
        .collect(Collectors.toList());
    return jsc.parallelize(slices, slices.size())
        .mapPartitions(it -> new GuardedReads<>(it, s -> RecordIndexRliSideReader.read(s.get(), mdtClient,
            validInstants, latestMetadataInstant, readerProps, layout), readFailures, "record index file slice"));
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
    for (HoodieInstant revert : tAft.getRollbackAndRestoreTimeline().getInstants()) {
      if (completedAtPrev.contains(revert.requestedTime())) {
        continue;
      }
      if (HoodieTimeline.RESTORE_ACTION.equals(revert.getAction())) {
        return Option.of("restore " + revert.requestedTime() + " started during the scan");
      }
      String reverted;
      try {
        // The plan names the rollback's one target whatever its state, and stays until archival.
        reverted = tAft.readRollbackPlan(instants.createNewInstant(HoodieInstant.State.REQUESTED,
            HoodieTimeline.ROLLBACK_ACTION, revert.requestedTime())).getInstantToRollback().getCommitTime();
      } catch (Exception e) {
        return Option.of("rollback " + revert.requestedTime() + " started during the scan and its target could not "
            + "be read: " + e.getMessage());
      }
      if (completedAtPrev.contains(reverted)) {
        return Option.of("rollback " + revert.requestedTime() + " reverted " + reverted
            + ", which was complete at the pinned timeline");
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
