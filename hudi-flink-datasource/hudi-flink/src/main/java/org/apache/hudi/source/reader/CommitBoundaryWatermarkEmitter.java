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

package org.apache.hudi.source.reader;

import org.apache.hudi.common.util.ValidationUtils;
import org.apache.hudi.common.util.VisibleForTesting;
import org.apache.hudi.source.split.HoodieCdcSourceSplit;
import org.apache.hudi.source.split.HoodieSourceSplit;
import org.apache.hudi.source.split.HoodieSourceSplitComparator;

import org.apache.flink.api.common.eventtime.TimestampAssigner;
import org.apache.flink.api.common.eventtime.TimestampAssignerSupplier;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkGeneratorSupplier;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.SourceOutput;
import org.apache.flink.connector.base.source.reader.RecordEmitter;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.util.clock.SystemClock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.Collections;
import java.util.Comparator;
import java.util.List;

/**
 * Assigns event timestamps and releases a bounded reader's watermarks at commit boundaries.
 * A split's commit is the instant that last wrote its base file, including any carried-over rows.
 * {@link HoodieSourceSplitComparator} uses the base file instant to break ties when incremental
 * splits share the same query end instant.
 *
 * <p>The delegate collects timestamped records through the split output. One generator per reader
 * observes those records. Before the first row of a strictly later commit, the emitter calls
 * {@link WatermarkGenerator#onPeriodicEmit} and releases the largest candidate through the
 * reader-wide {@link ReaderOutput}. Flink takes the minimum across split outputs, including splits
 * that have yet to emit a record. Only the strategy supplies watermarks, and Flink emits
 * {@code MAX} at end of input.
 *
 * <p>On restore the first assignment contains all checkpointed splits. Its highest commit is the
 * initial release threshold because the shared pool can still contain earlier splits. This uses
 * the existing split state and requires no additional checkpoint data.
 */
public class CommitBoundaryWatermarkEmitter<T> implements RecordEmitter<HoodieRecordWithPosition<T>, T, HoodieSourceSplit> {
  private static final Logger LOG = LoggerFactory.getLogger(CommitBoundaryWatermarkEmitter.class);

  private final RecordEmitter<HoodieRecordWithPosition<T>, T, HoodieSourceSplit> delegate;
  private final TimestampAssigner<T> timestampAssigner;
  private final WatermarkGenerator<T> watermarkGenerator;
  private final Comparator<HoodieSourceSplit> commitOrder;
  private final HeldWatermarkOutput heldOutput;
  private final TimestampingOutput timestampingOutput;

  // The reader-wide output that watermarks are released to.
  @Nullable
  private WatermarkOutput readerOutput;
  // The split whose records are being emitted, compared by reference: the reader passes the same
  // split state object for every record of a split.
  @Nullable
  private HoodieSourceSplit currentSplit;
  // The highest commit in the initial batch or in any split started since then.
  @Nullable
  private HoodieSourceSplit latestSplit;
  private long releasedWatermark = Long.MIN_VALUE;
  private boolean droppedEmitterWatermark;

  @VisibleForTesting
  CommitBoundaryWatermarkEmitter(
      RecordEmitter<HoodieRecordWithPosition<T>, T, HoodieSourceSplit> delegate,
      TimestampAssigner<T> timestampAssigner,
      WatermarkGenerator<T> watermarkGenerator) {
    this.delegate = delegate;
    this.timestampAssigner = timestampAssigner;
    this.watermarkGenerator = watermarkGenerator;
    this.commitOrder = new HoodieSourceSplitComparator();
    this.heldOutput = new HeldWatermarkOutput();
    this.timestampingOutput = new TimestampingOutput();
  }

  /**
   * Wraps {@code delegate} for one source reader.
   *
   * @param delegate          the record emitter to wrap
   * @param watermarkStrategy the strategy that assigns timestamps and generates watermarks
   * @param metricGroup       the metric group of the source reader, handed to the strategy
   */
  public static <T> CommitBoundaryWatermarkEmitter<T> create(
      RecordEmitter<HoodieRecordWithPosition<T>, T, HoodieSourceSplit> delegate,
      WatermarkStrategy<T> watermarkStrategy,
      MetricGroup metricGroup) {
    StrategyContext context = new StrategyContext(metricGroup);
    return new CommitBoundaryWatermarkEmitter<>(
        delegate,
        watermarkStrategy.createTimestampAssigner(context),
        watermarkStrategy.createWatermarkGenerator(context));
  }

  /**
   * Sets the reader-wide output that watermarks are released to. Called by the reader before it
   * emits records.
   */
  void setReaderOutput(WatermarkOutput readerOutput) {
    this.readerOutput = readerOutput;
  }

  void observeInitialSplits(List<HoodieSourceSplit> splits) {
    if (latestSplit == null && !splits.isEmpty()) {
      // SourceOperator and HybridSourceReader both deliver restored splits in the first batch.
      latestSplit = Collections.max(splits, commitOrder);
    }
  }

  @Override
  public void emitRecord(HoodieRecordWithPosition<T> record, SourceOutput<T> output, HoodieSourceSplit split) throws Exception {
    if (split != currentSplit) {
      onSplitStart(split);
      currentSplit = split;
    }
    timestampingOutput.output = output;
    delegate.emitRecord(record, timestampingOutput, split);
  }

  /**
   * Called before the first record of a split is emitted. Empty splits never get here, so they
   * release nothing.
   */
  private void onSplitStart(HoodieSourceSplit split) {
    checkBaseFileOnly(split);
    int order = latestSplit == null ? 1 : commitOrder.compare(split, latestSplit);
    if (order > 0) {
      latestSplit = split;
      if (currentSplit != null) {
        release();
      }
    } else if (order < 0 && releasedWatermark > Long.MIN_VALUE) {
      // Never release here: the watermark must not pass records of the earlier commit. Records of
      // this split can still be behind what was already released. An earlier split before any
      // release is expected after a restore and harmless.
      LOG.warn("Split {} of commit {} arrived after split {} of commit {}; "
              + "its records can be behind the watermark this reader already released ({}).",
          split.splitId(), split.getLatestCommit(), latestSplit.splitId(), latestSplit.getLatestCommit(), releasedWatermark);
    }
  }

  private void release() {
    watermarkGenerator.onPeriodicEmit(heldOutput);
    long held = heldOutput.maxWatermark;
    if (held > releasedWatermark) {
      ValidationUtils.checkState(readerOutput != null, "The reader output must be set before records are emitted.");
      releasedWatermark = held;
      readerOutput.emitWatermark(new Watermark(held));
    }
  }

  private static void checkBaseFileOnly(HoodieSourceSplit split) {
    if (split instanceof HoodieCdcSourceSplit) {
      throw new IllegalStateException(
          "Commit boundary watermarks do not support CDC splits, got split " + split.splitId());
    }
    List<String> logPaths = split.getLogPaths().orElse(null);
    if (logPaths != null && !logPaths.isEmpty()) {
      throw new IllegalStateException(
          "Commit boundary watermarks support base-file only splits (copy-on-write tables or "
              + "read-optimized queries), got split " + split.splitId() + " with log files " + logPaths);
    }
  }

  @VisibleForTesting
  long getReleasedWatermark() {
    return releasedWatermark;
  }

  /**
   * Keeps the largest watermark the generator offered, without forwarding it.
   */
  private static final class HeldWatermarkOutput implements WatermarkOutput {
    private long maxWatermark = Long.MIN_VALUE;

    @Override
    public void emitWatermark(Watermark watermark) {
      maxWatermark = Math.max(maxWatermark, watermark.getTimestamp());
    }

    @Override
    public void markIdle() {
      // Dropped: bounded readers end with MAX instead.
    }

    @Override
    public void markActive() {
      // Dropped together with markIdle.
    }
  }

  /**
   * The output handed to the wrapped emitter: assigns the timestamp of each collected record and
   * feeds it to the generator. Watermarks of the wrapped emitter are dropped.
   */
  private final class TimestampingOutput implements SourceOutput<T> {
    private SourceOutput<T> output;

    @Override
    public void collect(T record) {
      collect(record, TimestampAssigner.NO_TIMESTAMP);
    }

    @Override
    public void collect(T record, long timestamp) {
      long eventTimestamp = timestampAssigner.extractTimestamp(record, timestamp);
      output.collect(record, eventTimestamp);
      watermarkGenerator.onEvent(record, eventTimestamp, heldOutput);
    }

    @Override
    public void emitWatermark(Watermark watermark) {
      if (!droppedEmitterWatermark) {
        droppedEmitterWatermark = true;
        LOG.warn("Dropping watermarks emitted by record emitter {}: with a watermark strategy, the strategy "
            + "alone decides the watermark (first dropped: {}).", delegate.getClass().getName(), watermark.getTimestamp());
      }
    }

    @Override
    public void markIdle() {
      // Dropped: bounded readers end with MAX instead.
    }

    @Override
    public void markActive() {
      // Dropped together with markIdle.
    }
  }

  /**
   * The context the timestamp assigner and the watermark generator are created with.
   */
  private static final class StrategyContext implements WatermarkGeneratorSupplier.Context, TimestampAssignerSupplier.Context {
    private final MetricGroup metricGroup;

    private StrategyContext(MetricGroup metricGroup) {
      this.metricGroup = metricGroup;
    }

    @Override
    public MetricGroup getMetricGroup() {
      return metricGroup;
    }

    /**
     * Only idleness detection reads this clock, and idleness signals are dropped. Declared without
     * {@code @Override} so that it compiles against every supported Flink version: Flink 1.18 does
     * not have the method, Flink 1.19.2 and 1.20 declare it as a default method, and Flink 2 as an
     * abstract one, which the covariant return type implements.
     */
    public SystemClock getInputActivityClock() {
      return SystemClock.getInstance();
    }
  }
}
