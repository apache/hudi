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

import org.apache.hudi.adapter.SourceFunctionAdapter;
import org.apache.hudi.adapter.YieldingOperatorFactoryAdapter;
import org.apache.hudi.common.table.read.TableState;
import org.apache.hudi.common.util.Lazy;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.metrics.FlinkStreamReadMetrics;
import org.apache.hudi.table.format.FormatUtils;
import org.apache.hudi.table.format.mor.MergeOnReadInputFormat;
import org.apache.hudi.table.format.mor.MergeOnReadInputSplit;
import org.apache.hudi.util.StreamerUtil;
import org.apache.hudi.utils.RuntimeContextUtils;
import org.apache.hudi.utils.SourceContextUtils;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.common.operators.MailboxExecutor;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.runtime.state.JavaSerializer;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.AbstractStreamOperatorFactory;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperatorFactory;
import org.apache.flink.streaming.api.operators.StreamOperator;
import org.apache.flink.streaming.api.operators.StreamOperatorParameters;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.runtime.tasks.ProcessingTimeService;
import org.apache.flink.table.data.RowData;
import org.apache.flink.util.CompressedSerializedValue;
import org.apache.flink.util.Preconditions;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;

/**
 * The operator that reads the {@link MergeOnReadInputSplit splits} received from the preceding {@link
 * StreamReadMonitoringFunction}. Contrary to the {@link StreamReadMonitoringFunction} which has a parallelism of 1,
 * this operator can have multiple parallelism.
 *
 * <p>The mailbox reads queued batches in order, yielding between chunks so checkpoints
 * can record progress even while a split is open.
 */
@Slf4j
public class StreamReadOperator extends AbstractStreamOperator<RowData>
    implements OneInputStreamOperator<SplitBatch, RowData> {

  private static final int MINI_BATCH_SIZE = 2048;

  // It's the same thread that runs this operator and checkpoint actions. Use this executor to schedule only
  // splits for subsequent reading, so that a new checkpoint could be triggered without blocking a long time
  // for exhausting all scheduled split reading tasks.
  private final MailboxExecutor executor;

  private MergeOnReadInputFormat format;

  private transient SourceFunctionAdapter.SourceContext<RowData> sourceContext;

  private transient ListState<MergeOnReadInputSplit> inputSplitsState;

  private transient Queue<PendingBatch> pendingBatches;

  // Keep at most one read task in the mailbox so reads cannot accumulate ahead of checkpoints.
  private transient boolean readScheduled;

  private transient FlinkStreamReadMetrics readMetrics;

  private StreamReadOperator(MergeOnReadInputFormat format, ProcessingTimeService timeService,
      MailboxExecutor mailboxExecutor) {
    this.format = Preconditions.checkNotNull(format, "The InputFormat should not be null.");
    this.processingTimeService = timeService;
    this.executor = Preconditions.checkNotNull(mailboxExecutor, "The mailboxExecutor should not be null.");
  }

  @Override
  public void initializeState(StateInitializationContext context) throws Exception {
    super.initializeState(context);

    registerMetrics();

    // TODO Replace Java serialization with Avro approach to keep state compatibility.
    inputSplitsState = context.getOperatorStateStore().getListState(
        new ListStateDescriptor<>("splits", new JavaSerializer<>()));

    pendingBatches = new ArrayDeque<>();
    if (context.isRestored()) {
      int subtaskIdx = RuntimeContextUtils.getIndexOfThisSubtask(getRuntimeContext());
      log.info("Restoring state for operator {} (task ID: {}).", getClass().getSimpleName(), subtaskIdx);

      // Operator state stores only splits and offsets. Restore them as one batch with current metadata.
      Queue<MergeOnReadInputSplit> restored = new ArrayDeque<>();
      inputSplitsState.get().forEach(restored::add);
      if (!restored.isEmpty()) {
        pendingBatches.add(new PendingBatch(restored, Lazy.lazily(this::loadCurrentTableState)));
      }
    }

    this.sourceContext = SourceContextUtils.getSourceContext(
        getOperatorConfig(),
        getProcessingTimeService(),
        output,
        RuntimeContextUtils.getWatermarkInternal(getRuntimeContext()));

    // Enqueue to process the recovered input splits.
    enqueueProcessSplits();
  }

  private TableState loadCurrentTableState() {
    Configuration conf = format.getConf();
    return FormatUtils.captureTableState(
        StreamerUtil.createMetaClient(conf), conf.get(FlinkOptions.CDC_ENABLED), format.resolvesSchemaVersions());
  }

  @Override
  public void snapshotState(StateSnapshotContext context) throws Exception {
    super.snapshotState(context);

    // The partially consumed split stays at the head until its last record has been read.
    List<MergeOnReadInputSplit> remaining = new ArrayList<>();
    for (PendingBatch batch : pendingBatches) {
      remaining.addAll(batch.splits);
    }
    inputSplitsState.update(remaining);
  }

  @Override
  public void processElement(StreamRecord<SplitBatch> element) {
    SplitBatch batch = element.getValue();
    if (batch.getSplits().isEmpty()) {
      return;
    }
    CompressedSerializedValue<TableState> serialized = batch.getSerializedTableState();
    Lazy<TableState> tableState = Lazy.lazily(() -> deserializeTableState(serialized));
    pendingBatches.add(new PendingBatch(new ArrayDeque<>(batch.getSplits()), tableState));
    enqueueProcessSplits();
  }

  private TableState deserializeTableState(CompressedSerializedValue<TableState> serialized) {
    try {
      return serialized.deserializeValue(getRuntimeContext().getUserCodeClassLoader());
    } catch (IOException | ClassNotFoundException e) {
      throw new HoodieException("Cannot deserialize reader table state", e);
    }
  }

  private void enqueueProcessSplits() {
    if (!readScheduled && !pendingBatches.isEmpty()) {
      readScheduled = true;
      executor.execute(this::processSplits, "process input split");
    }
  }

  private void processSplits() throws IOException {
    PendingBatch batch = pendingBatches.element();
    MergeOnReadInputSplit split = batch.splits.element();
    try {
      if (format.isClosed()) {
        log.info("Processing input split : {}", split);
        readMetrics.startSplit(String.valueOf(split.getSplitNumber()), split.getLatestCommit());
        format.open(split, batch.tableState.get());
      }
      if (consumeAsMiniBatch(split)) {
        batch.splits.remove();
        if (batch.splits.isEmpty()) {
          pendingBatches.remove();
        }
      }
    } finally {
      readScheduled = false;
    }

    // Re-schedule to process the next split.
    enqueueProcessSplits();
  }

  /** Reads up to {@link #MINI_BATCH_SIZE} records and returns whether the split is exhausted. */
  private boolean consumeAsMiniBatch(MergeOnReadInputSplit split) throws IOException {
    for (int i = 0; i < MINI_BATCH_SIZE; i++) {
      if (format.reachedEnd()) {
        format.close();
        readMetrics.finishSplit(String.valueOf(split.getSplitNumber()));
        return true;
      }
      sourceContext.collect(format.nextRecord(null));
      split.consume();
    }
    return false;
  }

  @Override
  public void processWatermark(Watermark mark) {
    // we do nothing because we emit our own watermarks if needed.
  }

  @Override
  public void close() throws Exception {
    super.close();

    if (format != null) {
      format.close();
      format.closeInputFormat();
      format = null;
    }

    sourceContext = null;
  }

  @Override
  public void finish() throws Exception {
    super.finish();
    output.close();
    if (sourceContext != null) {
      sourceContext.emitWatermark(Watermark.MAX_WATERMARK);
      sourceContext.close();
      sourceContext = null;
    }
  }

  private void registerMetrics() {
    MetricGroup metrics = getRuntimeContext().getMetricGroup();
    readMetrics = new FlinkStreamReadMetrics(metrics, format.getTableName());
    readMetrics.registerMetrics();
  }

  public static OneInputStreamOperatorFactory<SplitBatch, RowData> factory(MergeOnReadInputFormat format) {
    return new OperatorFactory(format);
  }

  /** Reader-local work. Only the first split opened in a batch decodes the snapshot. */
  @RequiredArgsConstructor
  private static final class PendingBatch {
    private final Queue<MergeOnReadInputSplit> splits;
    private final Lazy<TableState> tableState;
  }

  private static class OperatorFactory extends AbstractStreamOperatorFactory<RowData>
      implements OneInputStreamOperatorFactory<SplitBatch, RowData>, YieldingOperatorFactoryAdapter<RowData> {

    private final MergeOnReadInputFormat format;

    private OperatorFactory(MergeOnReadInputFormat format) {
      this.format = format;
    }

    @SuppressWarnings("unchecked")
    @Override
    public <O extends StreamOperator<RowData>> O createStreamOperator(StreamOperatorParameters<RowData> parameters) {
      StreamReadOperator operator = new StreamReadOperator(format, processingTimeService, getMailboxExecutor());
      operator.setup(parameters.getContainingTask(), parameters.getStreamConfig(), parameters.getOutput());
      return (O) operator;
    }

    @Override
    public Class<? extends StreamOperator> getStreamOperatorClass(ClassLoader classLoader) {
      return StreamReadOperator.class;
    }
  }
}
