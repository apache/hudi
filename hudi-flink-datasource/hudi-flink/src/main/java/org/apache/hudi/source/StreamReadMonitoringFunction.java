/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hudi.source;

import org.apache.hudi.adapter.RichSourceFunctionAdapter;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.read.TableState;
import org.apache.hudi.common.util.StringUtils;
import org.apache.hudi.common.util.ValidationUtils;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.configuration.HadoopConfigurations;
import org.apache.hudi.configuration.OptionsResolver;
import org.apache.hudi.metrics.FlinkStreamReadMetrics;
import org.apache.hudi.source.prune.PartitionPruners;
import org.apache.hudi.source.split.assign.DefaultHoodieSplitAssigner;
import org.apache.hudi.source.split.assign.HoodieSplitAssigner;
import org.apache.hudi.source.split.assign.HoodieSplitAssigners;
import org.apache.hudi.table.format.mor.MergeOnReadInputFormat;
import org.apache.hudi.table.format.mor.MergeOnReadInputSplit;
import org.apache.hudi.util.StreamerUtil;

import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeutils.base.StringSerializer;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.fs.Path;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.CompressedSerializedValue;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * This is the single (non-parallel) monitoring task which takes a {@link MergeOnReadInputSplit}
 * , it is responsible for:
 *
 * <ol>
 *     <li>Monitoring a user-provided hoodie table path.</li>
 *     <li>Deciding which files(or split) should be further read and processed.</li>
 *     <li>Creating the {@link MergeOnReadInputSplit splits} corresponding to those files.</li>
 *     <li>Assigning them to downstream tasks for further processing.</li>
 * </ol>
 *
 * <p>The splits to be read are forwarded to the downstream {@link StreamReadOperator}
 * which can have parallelism greater than one.
 *
 * <p><b>IMPORTANT NOTE: </b> Splits are forwarded downstream for reading in ascending instant commits time order,
 * in each downstream task, the splits are also read in receiving sequence. We do not ensure split consuming sequence
 * among the downstream tasks.
 */
@Slf4j
public class StreamReadMonitoringFunction
    extends RichSourceFunctionAdapter<SplitBatch> implements CheckpointedFunction {

  private static final long serialVersionUID = 1L;
  // Bound each network record independently of the per-poll read.splits.limit.
  static final int MAX_SPLITS_PER_BATCH = 64;

  /**
   * The path to monitor.
   */
  private final Path path;

  /**
   * The interval between consecutive path scans.
   */
  private final long interval;

  /**
   * Table to read from
   */
  private final String tableName;

  /**
   * Flag saying whether the change log capture is enabled.
   */
  private final boolean cdcEnabled;

  private final boolean resolvesSchemaVersions;

  private final int splitsLimit;

  private transient HoodieSplitAssigner splitAssigner;

  private transient Object checkpointLock;

  private volatile boolean isRunning = true;

  private String issuedInstant;

  @Getter
  private String issuedOffset;

  /**
   * the size of inputSplits
   */
  private int totalSplits = -1;

  private transient List<MergeOnReadInputSplit> remainingSplits = new ArrayList<>();
  // Shared across emissions of a throttled discovery and refreshed on restore.
  private transient CompressedSerializedValue<TableState> pendingTableState;

  private transient ListState<String> instantState;

  private transient ListState<SplitState> inputSplitsState;

  private final Configuration conf;

  private transient HoodieTableMetaClient metaClient;

  private final IncrementalInputSplits incrementalInputSplits;

  private transient FlinkStreamReadMetrics readMetrics;

  public StreamReadMonitoringFunction(
      String tableName,
      Configuration conf,
      Path path,
      RowType rowType,
      long maxCompactionMemoryInBytes,
      @Nullable PartitionPruners.PartitionPruner partitionPruner) {
    this(tableName, conf, path, rowType, maxCompactionMemoryInBytes, partitionPruner,
        !conf.get(FlinkOptions.CDC_ENABLED) && OptionsResolver.isSchemaEvolutionEnabled(conf));
  }

  public StreamReadMonitoringFunction(
      String tableName,
      Configuration conf,
      Path path,
      RowType rowType,
      long maxCompactionMemoryInBytes,
      @Nullable PartitionPruners.PartitionPruner partitionPruner,
      boolean resolvesSchemaVersions) {
    this.resolvesSchemaVersions = resolvesSchemaVersions;
    this.tableName = tableName;
    this.conf = conf;
    this.path = path;
    this.interval = conf.get(FlinkOptions.READ_STREAMING_CHECK_INTERVAL);
    this.cdcEnabled = conf.get(FlinkOptions.CDC_ENABLED);
    this.splitsLimit = conf.get(FlinkOptions.READ_SPLITS_LIMIT);
    this.incrementalInputSplits = IncrementalInputSplits.builder()
        .conf(conf)
        .path(path)
        .rowType(rowType)
        .maxCompactionMemoryInBytes(maxCompactionMemoryInBytes)
        .partitionPruner(partitionPruner)
        .skipCompaction(conf.get(FlinkOptions.READ_STREAMING_SKIP_COMPACT))
        .skipClustering(conf.get(FlinkOptions.READ_STREAMING_SKIP_CLUSTERING))
        .skipInsertOverwrite(conf.get(FlinkOptions.READ_STREAMING_SKIP_INSERT_OVERWRITE))
        .build();
  }

  public void initializeSplitAssigner(int readerParallelism, int maxParallelism) {
    this.splitAssigner = HoodieSplitAssigners.createHoodieSplitAssigner(conf, readerParallelism, maxParallelism);
  }

  @Override
  public void initializeState(FunctionInitializationContext context) throws Exception {
    this.remainingSplits = new ArrayList<>();

    ValidationUtils.checkState(this.instantState == null,
        "The " + getClass().getSimpleName() + " has already been initialized.");

    registerMetrics();

    this.instantState = context.getOperatorStateStore().getListState(
        new ListStateDescriptor<>(
            "file-monitoring-state",
            StringSerializer.INSTANCE
        )
    );

    this.inputSplitsState = context.getOperatorStateStore().getListState(
        new ListStateDescriptor<>(
            "file-monitoring-splits",
            TypeInformation.of(SplitState.class)));

    if (context.isRestored()) {
      log.info("Restoring state for the class {} with table {} and base path {}.",
          getClass().getSimpleName(), conf.get(FlinkOptions.TABLE_NAME), path);

      List<String> retrievedStates = new ArrayList<>();
      for (String entry : this.instantState.get()) {
        retrievedStates.add(entry);
      }

      ValidationUtils.checkArgument(retrievedStates.size() <= 2,
          getClass().getSimpleName() + " retrieved invalid state.");

      if (retrievedStates.size() == 1 && issuedInstant != null) {
        // this is the case where we have both legacy and new state.
        // the two should be mutually exclusive for the operator, thus we throw the exception.

        throw new IllegalArgumentException(
            "The " + getClass().getSimpleName() + " has already restored from a previous Flink version.");

      } else if (retrievedStates.size() == 1) {
        // for forward compatibility
        this.issuedInstant = retrievedStates.get(0);
        if (log.isDebugEnabled()) {
          log.debug("{} retrieved an issued instant of time {} for table {} with path {}.",
              getClass().getSimpleName(), issuedInstant, conf.get(FlinkOptions.TABLE_NAME), path);
        }
      } else if (retrievedStates.size() == 2) {
        this.issuedInstant = retrievedStates.get(0);
        this.issuedOffset = retrievedStates.get(1);
        if (log.isDebugEnabled()) {
          log.debug("{} retrieved an issued instant of time [{}, {}] for table {} with path {}.",
              getClass().getSimpleName(), issuedInstant, issuedOffset, conf.get(FlinkOptions.TABLE_NAME), path);
        }
      }
      Iterator<SplitState> inputSplitsIterable = inputSplitsState.get().iterator();
      if (inputSplitsIterable.hasNext()) {
        SplitState splitState = inputSplitsIterable.next();
        remainingSplits.addAll(splitState.getRemainingSplits());
        this.totalSplits = splitState.getTotalSplitState();
      }
    }
  }

  @Override
  public void run(SourceContext<SplitBatch> context) throws Exception {
    checkpointLock = context.getCheckpointLock();
    while (isRunning) {
      synchronized (checkpointLock) {
        monitorDirAndForwardSplits(context);
      }
      TimeUnit.SECONDS.sleep(interval);
    }
  }

  @Nullable
  private HoodieTableMetaClient getOrCreateMetaClient() {
    if (metaClient == null) {
      org.apache.hadoop.conf.Configuration hadoopConf = HadoopConfigurations.getHadoopConf(conf);
      if (StreamerUtil.tableExists(path.toString(), hadoopConf)) {
        metaClient = StreamerUtil.createMetaClient(path.toString(), hadoopConf);
      }
    } else if (remainingSplits.isEmpty()) {
      // Reload before each new discovery because a table upgrade can change the timeline layout.
      metaClient.reloadTableConfig();
    }
    return metaClient;
  }

  @VisibleForTesting
  public void monitorDirAndForwardSplits(SourceContext<SplitBatch> context) throws IOException {
    HoodieTableMetaClient metaClient = getOrCreateMetaClient();
    if (metaClient == null) {
      // table does not exist
      return;
    }

    IncrementalInputSplits.Result result = remainingSplits.isEmpty()
        ? incrementalInputSplits.inputSplits(metaClient, this.issuedOffset, this.cdcEnabled)
        : IncrementalInputSplits.Result.instance(remainingSplits, issuedInstant, issuedOffset);

    if (result.isEmpty() && StringUtils.isNullOrEmpty(result.getEndInstant())) {
      // no new instants, returns early
      log.info("No new instants to read for current run.");
      return;
    }

    List<MergeOnReadInputSplit> inputSplits = result.getInputSplits();
    int endIndex = Math.min(splitsLimit, inputSplits.size());
    forwardSplits(context, metaClient, inputSplits.subList(0, endIndex));
    remainingSplits = inputSplits.stream().skip(endIndex).collect(Collectors.toList());
    if (remainingSplits.isEmpty()) {
      pendingTableState = null;
    }
    if (totalSplits < 0 || !result.getEndInstant().equals(issuedInstant)) {
      totalSplits = inputSplits.size();
    }

    // update the issues instant time
    this.issuedInstant = result.getEndInstant();
    this.issuedOffset = result.getOffset();
    int sentSplits = totalSplits - remainingSplits.size();
    double sentPercentage = totalSplits == 0 ? 0 : (1 - remainingSplits.size() / (double) totalSplits) * 100;
    log.info("\n"
            + "------------------------------------------------------------\n"
            + "---------- table: {}\n"
            + "---------- consumed to instant: {}\n"
            + "---------- sent {} inputsplits out of {}, percentage is {}%\n"
            + "------------------------------------------------------------",
        conf.get(FlinkOptions.TABLE_NAME), this.issuedInstant, sentSplits, totalSplits, sentPercentage);
    if (result.isEmpty()) {
      log.info("No new files to read for current run.");
    }
  }

  @VisibleForTesting
  void forwardSplits(SourceContext<SplitBatch> context, HoodieTableMetaClient metaClient, List<MergeOnReadInputSplit> splits) throws IOException {
    if (splits.isEmpty()) {
      return;
    }
    CompressedSerializedValue<TableState> state = MergeOnReadInputFormat.canShareStreamingTableState(metaClient)
        ? getOrCreateTableState(metaClient) : null;
    boolean keyed = splitAssigner instanceof DefaultHoodieSplitAssigner;
    Map<Integer, SplitBatch> batches = new LinkedHashMap<>();
    String keyedCommit = null;
    for (MergeOnReadInputSplit split : splits) {
      // A reader may own several key groups. Append and bucket already batch in order per reader.
      if (keyed && !Objects.equals(keyedCommit, split.getLatestCommit())) {
        flushBatches(context, batches);
        keyedCommit = split.getLatestCommit();
      }

      // Keep each keyed batch in one key group so it stays together on rescaling.
      int batchKey = keyed ? ((DefaultHoodieSplitAssigner) splitAssigner).getKeyGroup(split.getFileId())
          : splitAssigner.assign(split.getSplitNumber(), split.getPartitionPath(), split.getFileId());
      SplitBatch batch = batches.computeIfAbsent(batchKey,
          key -> new SplitBatch(keyed ? null : key, new ArrayList<>(), state));
      batch.getSplits().add(split);
      if (batch.getSplits().size() == MAX_SPLITS_PER_BATCH) {
        batches.remove(batchKey);
        context.collect(batch);
      }
    }
    flushBatches(context, batches);
  }

  private CompressedSerializedValue<TableState> getOrCreateTableState(HoodieTableMetaClient metaClient) throws IOException {
    if (pendingTableState == null) {
      pendingTableState = CompressedSerializedValue.fromObject(
          HoodieScanContext.captureReaderTableState(metaClient, cdcEnabled, resolvesSchemaVersions));
    }
    return pendingTableState;
  }

  private static void flushBatches(SourceContext<SplitBatch> context, Map<Integer, SplitBatch> batches) {
    batches.values().forEach(context::collect);
    batches.clear();
  }

  @Override
  public void close() throws Exception {
    super.close();

    if (checkpointLock != null) {
      synchronized (checkpointLock) {
        issuedInstant = null;
        isRunning = false;
      }
    }

    log.debug("Closed File Monitoring Source for path: {}.", path);
  }

  @Override
  public void cancel() {
    if (checkpointLock != null) {
      // this is to cover the case where cancel() is called before the run()
      synchronized (checkpointLock) {
        isRunning = false;
      }
    } else {
      isRunning = false;
    }
  }

  // -------------------------------------------------------------------------
  //  Checkpointing
  // -------------------------------------------------------------------------

  @Override
  public void snapshotState(FunctionSnapshotContext context) throws Exception {
    this.instantState.clear();
    if (this.issuedInstant != null) {
      this.instantState.add(this.issuedInstant);
      this.readMetrics.setIssuedInstant(this.issuedInstant);
    }
    if (this.issuedOffset != null) {
      this.instantState.add(this.issuedOffset);
    }
    SplitState splitState = new SplitState(this.totalSplits, this.remainingSplits);
    inputSplitsState.clear();
    inputSplitsState.add(splitState);
  }

  private void registerMetrics() {
    MetricGroup metrics = getRuntimeContext().getMetricGroup();
    readMetrics = new FlinkStreamReadMetrics(metrics, tableName);
    readMetrics.registerMetrics();
  }

  private static class SplitState implements Serializable {

    @Getter
    private final int totalSplitState;
    private final List<MergeOnReadInputSplit> remainingSplitState;

    public SplitState(final int totalSplits, final List<MergeOnReadInputSplit> remainingSplits) {
      this.totalSplitState = Math.max(totalSplits, 0);
      this.remainingSplitState = remainingSplits;
    }

    public List<MergeOnReadInputSplit> getRemainingSplits() {
      return remainingSplitState;
    }
  }

}
