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

import org.apache.hudi.common.util.Option;
import org.apache.hudi.source.split.HoodieCdcSourceSplit;
import org.apache.hudi.source.split.HoodieSourceSplit;

import org.apache.flink.api.common.eventtime.TimestampAssigner;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.connector.source.SourceOutput;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;

/**
 * Test cases for {@link CommitBoundaryWatermarkEmitter}.
 *
 * <p>Records are strings {@code "<name>@<event time>"}; the strategy allows 10 ms of
 * out-of-orderness, so a bounded-out-of-orderness generator offers {@code max - 11}.
 */
public class TestCommitBoundaryWatermarkEmitter {
  private static final String COMMIT_1 = "20260101000000000";
  private static final String COMMIT_2 = "20260101010000000";
  private static final String COMMIT_3 = "20260101020000000";

  private static final WatermarkStrategy<String> STRATEGY = WatermarkStrategy
      .<String>forBoundedOutOfOrderness(Duration.ofMillis(10))
      .withTimestampAssigner((record, ts) -> eventTime(record));

  private RecordingOutput output;
  private CommitBoundaryWatermarkEmitter<String> emitter;

  @BeforeEach
  public void setUp() {
    output = new RecordingOutput();
    emitter = CommitBoundaryWatermarkEmitter.create(new HoodieRecordEmitter<>(), STRATEGY, new UnregisteredMetricsGroup());
  }

  @Test
  public void testAttachesEventTimestamps() throws Exception {
    emit(split(1, COMMIT_1), "a@100", "b@50");

    assertEquals(Arrays.asList("a@100 ts=100", "b@50 ts=50"), output.events);
  }

  @Test
  public void testSameCommitSplitsReleaseNothing() throws Exception {
    // Two files of the same commit on one reader: the second file's records may be earlier than the
    // first file's, so nothing may be released between them.
    emit(split(1, COMMIT_1), "a@100");
    emit(split(2, COMMIT_1), "b@10");

    assertEquals(Arrays.asList("a@100 ts=100", "b@10 ts=10"), output.events);
    assertEquals(Long.MIN_VALUE, emitter.getReleasedWatermark());
  }

  @Test
  public void testCommitChangeReleasesBeforeFirstRecord() throws Exception {
    emit(split(1, COMMIT_1), "a@100", "b@40");
    emit(split(2, COMMIT_1), "c@120");
    emit(split(3, COMMIT_2), "d@115", "e@200");

    // Released once, before the first record of the next commit, from the records read before it.
    assertEquals(
        Arrays.asList("a@100 ts=100", "b@40 ts=40", "c@120 ts=120", "watermark=109", "d@115 ts=115", "e@200 ts=200"),
        output.events);
    assertEquals(109L, emitter.getReleasedWatermark());
  }

  @Test
  public void testEmptySplitReleasesNothing() throws Exception {
    emit(split(1, COMMIT_1), "a@100");
    // An empty split of COMMIT_2 never reaches the emitter; the next non-empty split releases once.
    emit(split(3, COMMIT_3), "c@300");

    assertEquals(Arrays.asList("a@100 ts=100", "watermark=89", "c@300 ts=300"), output.events);
  }

  @Test
  public void testFirstSplitReleasesNothing() throws Exception {
    emit(split(1, COMMIT_2), "a@100");

    assertEquals(Collections.singletonList("a@100 ts=100"), output.events);
  }

  @Test
  public void testEarlierCommitAfterLaterOneReleasesNothing() throws Exception {
    // A split handed back by a failed reader reaches a reader that already read a later commit.
    emit(split(1, COMMIT_1), "a@100");
    emit(split(2, COMMIT_3), "b@300");
    emit(split(3, COMMIT_2), "c@200");

    assertEquals(1L, emitter.getOutOfOrderSplits());
    assertEquals(89L, emitter.getReleasedWatermark(), "The earlier commit must not release");

    // Moving on from COMMIT_2 to another COMMIT_3 split is not a boundary either: COMMIT_3 was
    // already started.
    emit(split(4, COMMIT_3), "d@310");
    assertEquals(89L, emitter.getReleasedWatermark());
  }

  @Test
  public void testRestoredReaderStartsFromMinimum() throws Exception {
    emit(split(1, COMMIT_1), "a@100");
    emit(split(2, COMMIT_2), "b@200");
    assertEquals(89L, emitter.getReleasedWatermark());

    // After a restore the reader gets a new emitter, which knows nothing of the records read before.
    CommitBoundaryWatermarkEmitter<String> restored =
        CommitBoundaryWatermarkEmitter.create(new HoodieRecordEmitter<>(), STRATEGY, new UnregisteredMetricsGroup());
    RecordingOutput restoredOutput = new RecordingOutput();
    emit(restored, restoredOutput, split(2, COMMIT_2), "c@150");
    emit(restored, restoredOutput, split(3, COMMIT_3), "d@300");

    assertEquals(Arrays.asList("c@150 ts=150", "watermark=139", "d@300 ts=300"), restoredOutput.events);
  }

  @Test
  public void testReleasesLargestCandidateOfLastValueGenerator() throws Exception {
    // A generator that offers the value computed from the latest row, like the generated SQL
    // watermark generator, must not lower the released watermark because of the row order.
    WatermarkStrategy<String> lastValue = WatermarkStrategy
        .<String>forGenerator(ctx -> new LastValueGenerator())
        .withTimestampAssigner((record, ts) -> eventTime(record));
    CommitBoundaryWatermarkEmitter<String> lastValueEmitter =
        CommitBoundaryWatermarkEmitter.create(new HoodieRecordEmitter<>(), lastValue, new UnregisteredMetricsGroup());

    emit(lastValueEmitter, output, split(1, COMMIT_1), "a@100", "b@1");
    emit(lastValueEmitter, output, split(2, COMMIT_2), "c@200");

    assertEquals(100L, lastValueEmitter.getReleasedWatermark());
  }

  @Test
  public void testHoldsBackWatermarksOfWrappedEmitter() throws Exception {
    HoodieRecordEmitter<String> watermarking = new HoodieRecordEmitter<String>() {
      @Override
      public void emitRecord(HoodieRecordWithPosition<String> record, SourceOutput<String> out, HoodieSourceSplit split) throws Exception {
        out.emitWatermark(new Watermark(1000L));
        super.emitRecord(record, out, split);
      }
    };
    CommitBoundaryWatermarkEmitter<String> wrapped =
        CommitBoundaryWatermarkEmitter.create(watermarking, STRATEGY, new UnregisteredMetricsGroup());

    emit(wrapped, output, split(1, COMMIT_1), "a@100");
    assertEquals(Collections.singletonList("a@100 ts=100"), output.events);

    emit(wrapped, output, split(2, COMMIT_2), "b@200");
    assertEquals(Arrays.asList("a@100 ts=100", "watermark=1000", "b@200 ts=200"), output.events);
  }

  @Test
  public void testUpdatesSplitPosition() throws Exception {
    HoodieSourceSplit split = split(1, COMMIT_1);
    emitter.emitRecord(new HoodieRecordWithPosition<>("a@100", 2, 7L), output, split);

    assertEquals(2, split.getFileOffset());
    assertEquals(7L, split.getConsumed());
  }

  @Test
  public void testRejectsSplitsWithLogFiles() {
    HoodieSourceSplit withLogs = new HoodieSourceSplit(
        1, basePath("f1", COMMIT_1), Option.of(Collections.singletonList(".f1_" + COMMIT_1 + ".log.1_0-1-1")),
        "/table", "par1", "payload_combine", COMMIT_1, "f1", Option.empty());

    assertThrows(IllegalStateException.class,
        () -> emitter.emitRecord(new HoodieRecordWithPosition<>("a@100", 0, 1L), output, withLogs));
  }

  @Test
  public void testAcceptsEmptyLogFileList() throws Exception {
    // Copy-on-write incremental splits carry an empty log file list.
    HoodieSourceSplit noLogs = new HoodieSourceSplit(
        1, basePath("f1", COMMIT_1), Option.of(Collections.emptyList()),
        "/table", "par1", "payload_combine", COMMIT_1, "f1", Option.empty());

    emitter.emitRecord(new HoodieRecordWithPosition<>("a@100", 0, 1L), output, noLogs);
    assertEquals(Collections.singletonList("a@100 ts=100"), output.events);
  }

  @Test
  public void testRejectsCdcSplits() {
    HoodieCdcSourceSplit cdcSplit = mock(HoodieCdcSourceSplit.class);

    assertThrows(IllegalStateException.class,
        () -> emitter.emitRecord(new HoodieRecordWithPosition<>("a@100", 0, 1L), output, cdcSplit));
  }

  private void emit(HoodieSourceSplit split, String... records) throws Exception {
    emit(emitter, output, split, records);
  }

  private static void emit(
      CommitBoundaryWatermarkEmitter<String> emitter, RecordingOutput output, HoodieSourceSplit split, String... records) throws Exception {
    long offset = 0;
    for (String record : records) {
      emitter.emitRecord(new HoodieRecordWithPosition<>(record, 0, ++offset), output, split);
    }
  }

  private static long eventTime(String record) {
    return Long.parseLong(record.substring(record.indexOf('@') + 1));
  }

  private static HoodieSourceSplit split(int splitNum, String commit) {
    String fileId = "file" + splitNum;
    return new HoodieSourceSplit(
        splitNum, basePath(fileId, commit), Option.empty(), "/table", "par1", "read_optimized", commit, fileId, Option.empty());
  }

  private static String basePath(String fileId, String commit) {
    return "/table/par1/" + fileId + "_1-0-1_" + commit + ".parquet";
  }

  /**
   * Offers the watermark computed from the latest record rather than the largest one.
   */
  private static class LastValueGenerator implements WatermarkGenerator<String> {
    private long current = Long.MIN_VALUE;

    @Override
    public void onEvent(String event, long eventTimestamp, WatermarkOutput output) {
      current = eventTimestamp;
    }

    @Override
    public void onPeriodicEmit(WatermarkOutput output) {
      output.emitWatermark(new Watermark(current));
    }
  }

  /**
   * Records collected records with their timestamps and emitted watermarks, in order.
   */
  private static class RecordingOutput implements SourceOutput<String> {
    private final List<String> events = new ArrayList<>();

    @Override
    public void collect(String record) {
      collect(record, TimestampAssigner.NO_TIMESTAMP);
    }

    @Override
    public void collect(String record, long timestamp) {
      events.add(record + " ts=" + timestamp);
    }

    @Override
    public void emitWatermark(Watermark watermark) {
      events.add("watermark=" + watermark.getTimestamp());
    }

    @Override
    public void markIdle() {
    }

    @Override
    public void markActive() {
    }
  }
}
