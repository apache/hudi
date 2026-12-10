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

package org.apache.hudi.utilities.util;

import org.apache.hudi.client.common.HoodieSparkEngineContext;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.engine.ReaderContextFactory;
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
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.common.util.collection.MappingIterator;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.config.HoodieCleanConfig;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.metadata.HoodieTableMetadata;
import org.apache.hudi.metadata.HoodieTableMetadataUtil;
import org.apache.hudi.metadata.MetadataPartitionType;
import org.apache.hudi.storage.StorageConfiguration;

import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.util.AccumulatorV2;
import org.apache.spark.util.LongAccumulator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.FileNotFoundException;
import java.io.Serializable;
import java.nio.file.NoSuchFileException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Properties;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import scala.Tuple2;

/**
 * The record index dimension of the v2 validator: compares every record key of the data table's
 * latest merged file slices with the record level index, both read at one pinned snapshot.
 *
 * <p>Data rows and RLI rows are read on executors and shuffled by comparison key straight into
 * {@code ceil(estimatedRows / rowsPerTask)} sorted partitions and matched one key at a time by
 * {@link RecordIndexKeyMatcher}, so neither side is ever held in memory. INCONCLUSIVE and
 * PINNING_SKIPPED are logged under their markers and never fail the run.
 */
public final class RecordIndexDimension {

  private static final Logger LOG = LoggerFactory.getLogger(RecordIndexDimension.class);

  /** Alerting counts these; do not reword them. */
  public static final String INCONCLUSIVE_MARKER = "MDT_VALIDATOR_RLI_INCONCLUSIVE";
  public static final String PINNING_SKIPPED_MARKER = "MDT_VALIDATOR_RLI_PINNING_SKIPPED";

  private static final String RECORD_INDEX_PARTITION = MetadataPartitionType.RECORD_INDEX.getPartitionPath();

  private RecordIndexDimension() {
  }

  public enum Outcome {
    PASS, FAIL, INCONCLUSIVE, NOT_APPLICABLE, PINNING_SKIPPED
  }

  /**
   * What one run of the dimension concluded. An INCONCLUSIVE result's tally holds whatever was matched
   * before the run lost its footing; its counts are not findings.
   */
  public static final class Result {

    private final Outcome outcome;
    private final RecordIndexTally tally;
    private final Option<String> reportDir;
    private final Option<String> reason;

    private Result(Outcome outcome, RecordIndexTally tally, Option<String> reportDir, Option<String> reason) {
      this.outcome = outcome;
      this.tally = tally;
      this.reportDir = reportDir;
      this.reason = reason;
    }

    public static Result notApplicable(String basePath, HoodieTableConfig tableConfig) {
      String reason = !tableConfig.populateMetaFields() ? "table does not populate meta fields"
          : "the record_index metadata partition is not completed or is being rebuilt (completed: "
          + tableConfig.getMetadataPartitions() + ", inflight: " + tableConfig.getMetadataPartitionsInflight() + ")";
      LOG.info("Record index validation (v2) is not applicable to table {}: {}", basePath, reason);
      return new Result(Outcome.NOT_APPLICABLE, new RecordIndexTally(0), Option.empty(), Option.of(reason));
    }

    /** @param attempts the pinning attempts actually made */
    public static Result pinningSkipped(String basePath, int attempts) {
      String reason = "the active timeline changed during every one of the " + attempts
          + " attempts to pin the record index snapshot";
      LOG.warn("{} table={} - {}; the record index was not validated on this run", PINNING_SKIPPED_MARKER, basePath, reason);
      return new Result(Outcome.PINNING_SKIPPED, new RecordIndexTally(0), Option.empty(), Option.of(reason));
    }

    static Result inconclusive(String basePath, String reason, RecordIndexTally tally) {
      LOG.warn("{} table={} - {}; the record index was not validated on this run", INCONCLUSIVE_MARKER, basePath, reason);
      return new Result(Outcome.INCONCLUSIVE, tally, Option.empty(), Option.of(reason));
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

    /** Why the dimension reached no verdict, or was not applicable. */
    public Option<String> getReason() {
      return reason;
    }

    @Override
    public String toString() {
      return "RecordIndexDimension.Result{" + outcome + ", " + tally + ", reportDir=" + reportDir + ", reason=" + reason + '}';
    }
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
   * What one pinning attempt captured on the driver, inside the stability bracket: the data timeline
   * {@code T_prev}, the data partitions and the RLI side's merged slices, valid instants and layout.
   */
  public static final class Pin {

    private final HoodieTimeline tPrev;
    private final boolean applicable;
    private final List<String> partitions;
    private final long dataSliceCount;
    private final HoodieTableMetaClient metadataMetaClient;
    private final List<FileSlice> rliSlices;
    private final Set<String> validInstants;
    private final String latestMetadataInstant;
    private final RecordIndexLayout layout;
    private final long estimatedRliRows;
    private final String unusableReason;

    private Pin(HoodieTimeline tPrev, boolean applicable, List<String> partitions, long dataSliceCount,
                HoodieTableMetaClient metadataMetaClient, List<FileSlice> rliSlices, Set<String> validInstants,
                String latestMetadataInstant, RecordIndexLayout layout, long estimatedRliRows,
                String unusableReason) {
      this.tPrev = tPrev;
      this.applicable = applicable;
      this.partitions = partitions;
      this.dataSliceCount = dataSliceCount;
      this.metadataMetaClient = metadataMetaClient;
      this.rliSlices = rliSlices;
      this.validInstants = validInstants;
      this.latestMetadataInstant = latestMetadataInstant;
      this.layout = layout;
      this.estimatedRliRows = estimatedRliRows;
      this.unusableReason = unusableReason;
    }

    /**
     * Lists the RLI side against a metadata meta client loaded here, after {@code tPrev} was read.
     *
     * @param dataMetaClient its active timeline is {@code tPrev} and its table config was read after it
     */
    public static Pin capture(HoodieTimeline tPrev, HoodieTableMetaClient dataMetaClient, List<String> partitions,
                              long dataSliceCount) {
      if (!RecordIndexDimension.isApplicable(dataMetaClient.getTableConfig())) {
        return new Pin(tPrev, false, partitions, dataSliceCount, null, Collections.emptyList(),
            Collections.emptySet(), null, null, 0L, null);
      }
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
      Set<String> validInstants = new HashSet<>(RecordIndexValidInstants.strict(tPrev, dataMetaClient, mdtClient));
      String unusable = null;
      RecordIndexLayout layout = null;
      try {
        layout = RecordIndexLayout.of(slices);
      } catch (IllegalArgumentException e) {
        unusable = "the record index file groups mix the global and partitioned layouts: " + e.getMessage();
      }
      if (unusable == null && slices.isEmpty()) {
        unusable = "the metadata table lists no record index file group";
      } else if (unusable == null && (validInstants.isEmpty() || latestMetadataInstant == null)) {
        unusable = "no metadata table instant is valid for reading the record index at the pinned data timeline";
      }
      return new Pin(tPrev, true, partitions, dataSliceCount, mdtClient, slices, validInstants, latestMetadataInstant,
          layout, estimateRliRows(mdtClient, latestMetadataInstant), unusable);
    }

    public boolean isApplicable() {
      return applicable;
    }
  }

  /** The run's settings and the driver-side handles the executors are given. */
  public static final class Context {

    private final ValidationMode mode;
    private final String basePath;
    private final HoodieTableMetaClient dataMetaClient;
    private final FileSystemViewStorageConfig remoteViewConfig;
    private final Properties props;
    private final int readParallelism;
    private final long rowsPerTask;
    private final int sampleLimit;
    private final Option<String> reportDir;
    private final String runId;

    /**
     * @param dataMetaClient its active timeline must still be {@code T_prev}: executors read with it
     * @param reportDir      where exhaustive mode writes; empty in fail-fast mode
     */
    public Context(ValidationMode mode, String basePath, HoodieTableMetaClient dataMetaClient,
                   FileSystemViewStorageConfig remoteViewConfig, Properties props, int readParallelism,
                   long rowsPerTask, int sampleLimit, Option<String> reportDir, String runId) {
      this.mode = mode;
      this.basePath = basePath;
      this.dataMetaClient = dataMetaClient;
      this.remoteViewConfig = remoteViewConfig;
      this.props = props;
      this.readParallelism = readParallelism;
      this.rowsPerTask = rowsPerTask;
      this.sampleLimit = sampleLimit;
      this.reportDir = reportDir;
      this.runId = runId;
    }
  }

  /**
   * Steps 2-4 over an accepted pin: read, match, then read {@code T_aft} and conclude.
   *
   * @param readTAft reads {@code T_aft} through a separate meta client; called once, after the scan
   */
  public static Result run(JavaSparkContext jsc, HoodieSparkEngineContext engineContext, Context ctx, Pin pin,
                           Supplier<HoodieTimeline> readTAft) throws Exception {
    if (pin.unusableReason != null) {
      return Result.inconclusive(ctx.basePath, pin.unusableReason, new RecordIndexTally(0));
    }
    long startMs = System.currentTimeMillis();
    ReadFailures readFailures = new ReadFailures(jsc);
    JavaRDD<RecordIndexRow> rows = dataRows(jsc, engineContext, ctx, pin, readFailures)
        .union(rliRows(jsc, ctx, pin, readFailures));
    int tasks = matchTasks(pin.estimatedRliRows, pin.rliSlices.size(), ctx.rowsPerTask);
    LOG.info("Record index validation (v2) of table {} ({} data file slice(s), {} record index file slice(s), "
            + "about {} record index row(s)) matching across {} task(s)", ctx.basePath, pin.dataSliceCount,
        pin.rliSlices.size(), pin.estimatedRliRows, tasks);
    LongAccumulator writeFailures = jsc.sc().longAccumulator("mdtValidatorV2RecordIndexReportWriteFailures");
    RecordIndexTally tally = match(rows, tasks, ctx, pin.layout.isPartitioned(), writeFailures);
    // Reads run inside the match's shuffle, so this is the only point at which a missed read is known.
    if (readFailures.any()) {
      return readFailed(ctx, readFailures, System.currentTimeMillis() - startMs);
    }
    HoodieTimeline tAft = readTAft.get();
    Option<String> unstable = revertedCompletedInstant(pin.tPrev, tAft, ctx.dataMetaClient.getInstantGenerator());
    if (unstable.isPresent()) {
      return Result.inconclusive(ctx.basePath, unstable.get(), tally);
    }
    LOG.info("Record index validation (v2) of table {} completed in {} ms: {}", ctx.basePath,
        System.currentTimeMillis() - startMs, tally);
    if (tally.findingCount() == 0) {
      return new Result(Outcome.PASS, tally, Option.empty(), Option.empty());
    }
    return new Result(Outcome.FAIL, tally, completeReport(ctx, tally, writeFailures.value()), Option.empty());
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

  private static Result readFailed(Context ctx, ReadFailures failures, long scanMs) {
    String retained = ctx.props.getProperty(HoodieCleanConfig.CLEANER_COMMITS_RETAINED.key());
    return Result.inconclusive(ctx.basePath, failures.count.value() + " read task(s) could not read a pinned file "
        + "slice after a " + scanMs + " ms scan (first: " + String.join("; ", failures.samples.value()) + "); the "
        + "scan outlasted cleaner retention or a pinned file was removed; retry in a quieter window, with more "
        + "executors, or with higher " + HoodieCleanConfig.CLEANER_COMMITS_RETAINED.key()
        + (retained == null ? "" : " (validator config: " + retained + ")"), new RecordIndexTally(0));
  }

  private static JavaRDD<RecordIndexRow> dataRows(JavaSparkContext jsc, HoodieSparkEngineContext engineContext,
                                                  Context ctx, Pin pin, ReadFailures readFailures) throws Exception {
    Option<HoodieInstant> maxInstant = pin.tPrev.filterCompletedAndCompactionInstants().lastInstant();
    Option<HoodieInstant> latestCompleted = pin.tPrev.filterCompletedInstants().lastInstant();
    if (pin.partitions.isEmpty() || !maxInstant.isPresent() || !latestCompleted.isPresent()) {
      return jsc.emptyRDD();
    }
    String maxInstantTime = maxInstant.get().requestedTime();
    String latestCompletedTime = latestCompleted.get().requestedTime();
    HoodieTableMetaClient dataMetaClient = ctx.dataMetaClient;
    FileSystemViewStorageConfig remoteViewConfig = ctx.remoteViewConfig;
    Properties props = ctx.props;
    RecordIndexLayout layout = pin.layout;
    HoodieSchema tableSchema = new TableSchemaResolver(dataMetaClient).getTableSchema();
    ReaderContextFactory<?> readerContexts = engineContext.getReaderContextFactory(dataMetaClient);
    int listTasks = Math.max(1, Math.min(pin.partitions.size(), ctx.readParallelism));
    int readTasks = (int) Math.max(1, Math.min(pin.dataSliceCount, ctx.readParallelism));
    return jsc.parallelize(pin.partitions, listTasks)
        .mapPartitions(partitions -> {
          SyncableFileSystemView view = FsMdtDiffDimension.remoteView(dataMetaClient, remoteViewConfig, props);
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

  private static JavaRDD<RecordIndexRow> rliRows(JavaSparkContext jsc, Context ctx, Pin pin,
                                                 ReadFailures readFailures) {
    HoodieTableMetaClient mdtClient = pin.metadataMetaClient;
    Set<String> validInstants = pin.validInstants;
    String latestMetadataInstant = pin.latestMetadataInstant;
    TypedProperties readerProps = TypedProperties.copy(ctx.props);
    RecordIndexLayout layout = pin.layout;
    List<JavaSerializedPayload<FileSlice>> slices = pin.rliSlices.stream().map(JavaSerializedPayload::new)
        .collect(Collectors.toList());
    return jsc.parallelize(slices, slices.size())
        .mapPartitions(it -> new GuardedReads<>(it, s -> RecordIndexRliSideReader.read(s.get(), mdtClient,
            validInstants, latestMetadataInstant, readerProps, layout), readFailures, "record index file slice"));
  }

  private static RecordIndexTally match(JavaRDD<RecordIndexRow> rows, int tasks, Context ctx, boolean partitioned,
                                        LongAccumulator writeFailures) {
    RecordIndexKeyMatcher matcher = new RecordIndexKeyMatcher(partitioned, ctx.sampleLimit);
    String reportDir = ctx.reportDir.orElse(null);
    StorageConfiguration<?> storageConf = ctx.dataMetaClient.getStorageConf();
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
      List<String> reverted;
      try {
        reverted = revert.isCompleted()
            ? HoodieTableMetadataUtil.getRollbackedCommits(revert, tAft, instants)
            : Collections.singletonList(tAft.readRollbackPlan(instants.createNewInstant(HoodieInstant.State.REQUESTED,
                HoodieTimeline.ROLLBACK_ACTION, revert.requestedTime())).getInstantToRollback().getCommitTime());
      } catch (Exception e) {
        return Option.of("rollback " + revert.requestedTime() + " started during the scan and its target could not "
            + "be read: " + e.getMessage());
      }
      for (String instant : reverted) {
        if (completedAtPrev.contains(instant)) {
          return Option.of("rollback " + revert.requestedTime() + " reverted " + instant
              + ", which was complete at the pinned timeline");
        }
      }
    }
    return Option.empty();
  }

  private static Option<String> completeReport(Context ctx, RecordIndexTally tally, long writeFailures) {
    if (!ctx.reportDir.isPresent()) {
      return Option.empty();
    }
    if (writeFailures > 0) {
      LOG.error("{} task(s) could not write their record index findings under {}; the report is incomplete and "
          + "not marked complete. The validation verdict is unaffected", writeFailures, ctx.reportDir.get());
      return Option.empty();
    }
    try {
      return Option.of(RecordIndexReportWriter.complete(ctx.dataMetaClient.getStorage(), ctx.reportDir.get(),
          ctx.basePath, ctx.runId, ctx.mode.getFlagValue(), tally));
    } catch (Exception e) {
      LOG.error("Could not complete the record index report under {}; the validation verdict is unaffected",
          ctx.reportDir.get(), e);
      return Option.empty();
    }
  }

  /** Read tasks that hit a missing pinned file, and the first few such failures, described. */
  static final class ReadFailures implements Serializable {
    private static final long serialVersionUID = 1L;
    static final int MAX_SAMPLES = 5;
    static final int MAX_SAMPLE_LENGTH = 300;

    final LongAccumulator count;
    final BoundedSamples samples;

    ReadFailures(JavaSparkContext jsc) {
      this(jsc.sc().longAccumulator("mdtValidatorV2RecordIndexReadFailures"), new BoundedSamples(MAX_SAMPLES));
      jsc.sc().register(samples, "mdtValidatorV2RecordIndexReadFailureSamples");
    }

    ReadFailures(LongAccumulator count, BoundedSamples samples) {
      this.count = count;
      this.samples = samples;
    }

    boolean any() {
      return count.value() > 0;
    }

    void record(String what, Throwable notFound) {
      count.add(1);
      String sample = what + ": " + notFound.getClass().getName() + ": " + notFound.getMessage();
      samples.add(sample.length() <= MAX_SAMPLE_LENGTH ? sample : sample.substring(0, MAX_SAMPLE_LENGTH) + "...");
    }
  }

  /** Keeps the first {@code limit} values added, so a run with many failed tasks ships few strings. */
  static final class BoundedSamples extends AccumulatorV2<String, List<String>> {
    private static final long serialVersionUID = 1L;
    private final int limit;
    private final List<String> values = new ArrayList<>();

    BoundedSamples(int limit) {
      this.limit = limit;
    }

    @Override
    public boolean isZero() {
      return values.isEmpty();
    }

    @Override
    public AccumulatorV2<String, List<String>> copy() {
      BoundedSamples copy = new BoundedSamples(limit);
      copy.values.addAll(values);
      return copy;
    }

    @Override
    public void reset() {
      values.clear();
    }

    @Override
    public void add(String value) {
      if (values.size() < limit) {
        values.add(value);
      }
    }

    @Override
    public void merge(AccumulatorV2<String, List<String>> other) {
      other.value().forEach(this::add);
    }

    @Override
    public List<String> value() {
      return Collections.unmodifiableList(new ArrayList<>(values));
    }
  }

  /**
   * The {@link FileNotFoundException} (or NIO equivalent) in {@code e}'s cause chain, if any: the one
   * read failure a scan outliving a clean explains. Anything else is rethrown for Spark to retry.
   */
  static Option<Throwable> missingFileCause(Throwable e) {
    Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
    for (Throwable t = e; t != null && seen.add(t); t = t.getCause()) {
      if (t instanceof FileNotFoundException || t instanceof NoSuchFileException) {
        return Option.of(t);
      }
    }
    return Option.empty();
  }

  /**
   * Chains the readers of one task's inputs. A missing pinned file is logged, recorded in
   * {@code failures} and ends the task's output (the run is inconclusive anyway); any other
   * exception propagates, so Spark retries the task and a persistent error fails the run.
   */
  static final class GuardedReads<I> implements Iterator<RecordIndexRow> {

    private final Iterator<I> inputs;
    private final Function<I, ClosableIterator<RecordIndexRow>> reader;
    private final ReadFailures failures;
    private final String what;
    private ClosableIterator<RecordIndexRow> current;
    private I currentInput;
    private RecordIndexRow pending;
    private boolean done;

    GuardedReads(Iterator<I> inputs, Function<I, ClosableIterator<RecordIndexRow>> reader, ReadFailures failures,
                 String what) {
      this.inputs = inputs;
      this.reader = reader;
      this.failures = failures;
      this.what = what;
    }

    @Override
    public boolean hasNext() {
      if (pending != null) {
        return true;
      }
      if (done) {
        return false;
      }
      try {
        while (true) {
          if (current != null && current.hasNext()) {
            // Pulled here, so a failure inside next() is guarded as well.
            pending = current.next();
            return true;
          }
          closeCurrent();
          if (!inputs.hasNext()) {
            done = true;
            return false;
          }
          currentInput = inputs.next();
          current = reader.apply(currentInput);
        }
      } catch (Exception e) {
        // Exception, not RuntimeException: readers can sneak a checked IOException past the Iterator contract.
        done = true;
        closeQuietly();
        Option<Throwable> notFound = missingFileCause(e);
        if (!notFound.isPresent()) {
          throw e instanceof RuntimeException ? (RuntimeException) e : new HoodieException(e);
        }
        LOG.warn("Could not read {} {}: a pinned file is gone; this task stops reading and the record index "
            + "validation is inconclusive", what, currentInput, e);
        failures.record(what, notFound.get());
        return false;
      }
    }

    @Override
    public RecordIndexRow next() {
      if (!hasNext()) {
        throw new NoSuchElementException();
      }
      RecordIndexRow row = pending;
      pending = null;
      return row;
    }

    private void closeCurrent() {
      if (current != null) {
        ClosableIterator<RecordIndexRow> closing = current;
        current = null;
        closing.close();
      }
    }

    private void closeQuietly() {
      try {
        closeCurrent();
      } catch (Exception e) {
        LOG.debug("Ignoring a failure closing a reader that already failed", e);
      }
    }
  }
}
