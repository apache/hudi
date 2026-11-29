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

import org.apache.hudi.adapter.WatermarkStrategyContextAdapter;
import org.apache.hudi.common.util.VisibleForTesting;
import org.apache.hudi.source.split.HoodieCdcSourceSplit;
import org.apache.hudi.source.split.HoodieSourceSplit;
import org.apache.hudi.source.split.HoodieSourceSplitComparator;

import org.apache.flink.api.common.eventtime.TimestampAssigner;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.connector.source.SourceOutput;
import org.apache.flink.connector.base.source.reader.RecordEmitter;
import org.apache.flink.metrics.MetricGroup;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.Comparator;
import java.util.List;

/**
 * A record emitter that assigns event timestamps and releases watermarks only at commit
 * boundaries, for bounded reads.
 *
 * <p>Every record gets its timestamp from the {@link TimestampAssigner} of a user supplied
 * {@link WatermarkStrategy} and is fed to one {@link WatermarkGenerator} per reader, not per split.
 * Whatever the generator emits is held back. When the first record of a split arrives and the split
 * sorts after every split this reader has read so far under {@link HoodieSourceSplitComparator},
 * the held watermark is released before the record is emitted. The released watermark is computed
 * only from records the reader has already read. A split that sorts equal to the latest one, i.e.
 * a split of the same commit, releases nothing, and the source emits {@code MAX} at end of input as
 * usual.
 *
 * <p>The commit of a split is the instant of its base file, i.e. the commit that last wrote the
 * file: {@link HoodieSourceSplitComparator} orders by the split's latest commit, and for base-file
 * only splits that is the base file instant, or the end instant of an incremental read for every
 * split, in which case the base file instant breaks the tie. A record carried over into a file
 * that a later commit rewrote is therefore judged against the rewriting commit.
 *
 * <p>Why this bounds lateness: the bounded split pool hands out splits in
 * {@link HoodieSourceSplitComparator} order and a reader reads one split at a time, so each reader
 * sees non-decreasing split keys. A record is behind the watermark only if its event time is below
 * the maximum event time of splits that sort before its own split, minus the lateness of the
 * strategy, whatever the parallelism. Splits with log files and CDC splits are rejected: a file
 * slice holds data of many commits, so the base file instant does not order its records.
 *
 * <p>The generator is polled after every record and the maximum polled value is released, so
 * generators that report the latest rather than the largest candidate (e.g. the generated SQL
 * watermark generator) cannot lower the released watermark because of the order of rows in a
 * file. Idleness signals of the generator are dropped: bounded readers end with {@code MAX}
 * instead. Watermark state is transient and is not checkpointed, so after a restore the reader
 * starts again from {@code Long.MIN_VALUE}, which only lowers the watermark.
 *
 * <p>The wrapped emitter keeps its behavior: it is called with an output that attaches the
 * timestamp to every collected record. Watermarks the wrapped emitter emits itself are held back
 * like those of the generator.
 *
 * @param <T> record type
 */
public class CommitBoundaryWatermarkEmitter<T> implements RecordEmitter<HoodieRecordWithPosition<T>, T, HoodieSourceSplit> {
  private static final Logger LOG = LoggerFactory.getLogger(CommitBoundaryWatermarkEmitter.class);

  private final RecordEmitter<HoodieRecordWithPosition<T>, T, HoodieSourceSplit> delegate;
  private final TimestampAssigner<T> timestampAssigner;
  private final WatermarkGenerator<T> watermarkGenerator;
  private final Comparator<HoodieSourceSplit> commitOrder;
  private final HeldWatermarkOutput heldOutput;
  private final TimestampingOutput timestampingOutput;

  // The split whose records are being emitted, compared by reference: the reader passes the same
  // split state object for every record of a split.
  @Nullable
  private HoodieSourceSplit currentSplit;
  // The split with the highest commit key this reader has started so far.
  @Nullable
  private HoodieSourceSplit latestSplit;
  private long releasedWatermark = Long.MIN_VALUE;
  private long outOfOrderSplits;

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
    WatermarkStrategyContextAdapter context = new WatermarkStrategyContextAdapter(metricGroup);
    return new CommitBoundaryWatermarkEmitter<>(
        delegate,
        watermarkStrategy.createTimestampAssigner(context),
        watermarkStrategy.createWatermarkGenerator(context));
  }

  @Override
  public void emitRecord(HoodieRecordWithPosition<T> record, SourceOutput<T> output, HoodieSourceSplit split) throws Exception {
    if (split != currentSplit) {
      onSplitStart(split, output);
    }
    timestampingOutput.output = output;
    delegate.emitRecord(record, timestampingOutput, split);
  }

  /**
   * Called before the first record of a split is emitted. Empty splits never get here, so they
   * release nothing.
   */
  private void onSplitStart(HoodieSourceSplit split, SourceOutput<T> output) {
    checkBaseFileOnly(split);
    currentSplit = split;
    if (latestSplit == null) {
      // First split of this reader: nothing has been read yet, so there is nothing to release.
      latestSplit = split;
      return;
    }
    int order = commitOrder.compare(split, latestSplit);
    if (order > 0) {
      // Every record read so far sorts before this split, so the held watermark can be released.
      latestSplit = split;
      release(output);
    } else if (order < 0) {
      // Only happens if a split handed back by a failed reader reaches a reader that has already
      // read later commits. Never release here: the watermark must not pass records of the
      // earlier commit. Records of this split can still be behind what was already released.
      outOfOrderSplits++;
      LOG.warn("Split {} of commit {} arrived after split {} of commit {}; "
              + "its records can be behind the watermark this reader already released ({}).",
          split.splitId(), split.getLatestCommit(), latestSplit.splitId(), latestSplit.getLatestCommit(), releasedWatermark);
    }
  }

  private void release(SourceOutput<T> output) {
    long held = heldOutput.maxWatermark;
    if (held > releasedWatermark) {
      releasedWatermark = held;
      output.emitWatermark(new Watermark(held));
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

  @VisibleForTesting
  long getOutOfOrderSplits() {
    return outOfOrderSplits;
  }

  /**
   * Keeps the largest watermark the generator or the wrapped emitter offered, without forwarding
   * it.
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
   * The output handed to the wrapped emitter: assigns the timestamp of each collected record, feeds
   * it to the generator, and holds back watermarks.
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
      watermarkGenerator.onPeriodicEmit(heldOutput);
    }

    @Override
    public void emitWatermark(Watermark watermark) {
      heldOutput.emitWatermark(watermark);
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
}
