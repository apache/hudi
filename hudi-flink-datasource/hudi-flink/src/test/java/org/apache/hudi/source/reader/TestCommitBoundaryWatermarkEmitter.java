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

import org.apache.hudi.common.fs.FSUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.source.split.HoodieCdcSourceSplit;
import org.apache.hudi.source.split.HoodieSourceSplit;

import org.apache.flink.api.common.eventtime.BoundedOutOfOrdernessWatermarks;
import org.apache.flink.api.common.eventtime.TimestampAssigner;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.connector.source.SourceOutput;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.times;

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
    // The same output serves as the reader output and as every split output, so that one list
    // holds records and watermarks in order.
    emitter = newEmitter(new HoodieRecordEmitter<>(), output);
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
    RecordingOutput restoredOutput = new RecordingOutput();
    CommitBoundaryWatermarkEmitter<String> restored = newEmitter(new HoodieRecordEmitter<>(), restoredOutput);
    HoodieSourceSplit restoredSplit = split(2, COMMIT_2);
    emit(restored, restoredOutput, restoredSplit, "c@150");
    emit(restored, restoredOutput, split(3, COMMIT_3), "d@300");

    assertEquals(Arrays.asList("c@150 ts=150", "watermark=139", "d@300 ts=300"), restoredOutput.events);
  }

  @Test
  public void testRestoredSplitsReleaseNothing() throws Exception {
    // A scale-down after a partial failover: the reader restores splits of commits 1, 8 and 9, while
    // splits of commits 2 and 3, handed back by a failed reader before the checkpoint, wait in the
    // pool.
    HoodieSourceSplit restored1 = split(1, commit(1));
    HoodieSourceSplit restored8 = split(8, commit(8));
    HoodieSourceSplit restored9 = split(9, commit(9));

    emitter.observeInitialSplits(Arrays.asList(restored8, restored9, restored1));
    emit(restored1, "a@100");
    emit(restored8, "h@800");
    emit(restored9, "i@900");
    emit(split(2, commit(2)), "b@200");
    // Commit 3 sorts after commit 2, the split read before it, but not after commit 9.
    emit(split(3, commit(3)), "c@300");
    assertEquals(Long.MIN_VALUE, emitter.getReleasedWatermark(), "Nothing may be released before the rows at 200 and 300");

    // The first assigned split that sorts after everything read releases.
    emit(split(10, commit(10)), "j@1000");
    assertEquals(
        Arrays.asList(
            "a@100 ts=100", "h@800 ts=800", "i@900 ts=900", "b@200 ts=200", "c@300 ts=300", "watermark=889", "j@1000 ts=1000"),
        output.events);
  }

  @Test
  public void testReleasesThroughReaderOutput() throws Exception {
    // Flink combines the outputs of all splits assigned to a reader with the minimum, so a
    // watermark emitted through one split's output is held back by the reader's other splits.
    RecordingOutput readerOutput = new RecordingOutput();
    RecordingOutput splitOutput1 = new RecordingOutput();
    RecordingOutput splitOutput2 = new RecordingOutput();
    CommitBoundaryWatermarkEmitter<String> reader = newEmitter(new HoodieRecordEmitter<>(), readerOutput);

    emit(reader, splitOutput1, split(1, COMMIT_1), "a@100");
    emit(reader, splitOutput2, split(2, COMMIT_2), "b@200");

    assertEquals(Collections.singletonList("watermark=89"), readerOutput.events);
    assertEquals(Collections.singletonList("a@100 ts=100"), splitOutput1.events);
    assertEquals(Collections.singletonList("b@200 ts=200"), splitOutput2.events);
  }

  @Test
  public void testPollsGeneratorOncePerRelease() throws Exception {
    CountingGenerator generator = new CountingGenerator();
    CommitBoundaryWatermarkEmitter<String> counting =
        new CommitBoundaryWatermarkEmitter<>(new HoodieRecordEmitter<>(), (record, ts) -> eventTime(record), generator);
    counting.setReaderOutput(output);
    // The first assigned split can be empty. Its successor has no candidate to poll yet.
    counting.observeInitialSplits(Collections.singletonList(split(0, "20251231230000000")));

    emit(counting, output, split(1, COMMIT_1), "a@100", "b@40", "c@120");
    emit(counting, output, split(2, COMMIT_1), "d@110");
    assertEquals(0, generator.periodicEmits, "Records and same-commit splits must not poll the generator");

    emit(counting, output, split(3, COMMIT_2), "e@200", "f@210");
    assertEquals(1, generator.periodicEmits);
    assertEquals(109L, counting.getReleasedWatermark());
  }

  @Test
  public void testDropsWatermarksOfWrappedEmitter() throws Exception {
    HoodieRecordEmitter<String> watermarking = new HoodieRecordEmitter<String>() {
      @Override
      public void emitRecord(HoodieRecordWithPosition<String> record, SourceOutput<String> out, HoodieSourceSplit split) throws Exception {
        out.emitWatermark(new Watermark(1000L));
        super.emitRecord(record, out, split);
      }
    };
    CommitBoundaryWatermarkEmitter<String> wrapped = newEmitter(watermarking, output);

    emit(wrapped, output, split(1, COMMIT_1), "a@100");
    emit(wrapped, output, split(2, COMMIT_2), "b@200");

    // Only the strategy's candidate is released, so the row at 200 is still on time.
    assertEquals(Arrays.asList("a@100 ts=100", "watermark=89", "b@200 ts=200"), output.events);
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

  @Test
  public void testSharedLatestCommitReleasesWatermarksByBaseFileInstant() throws Exception {
    HoodieSourceSplit firstA = split(1, COMMIT_3, COMMIT_1);
    HoodieSourceSplit firstB = split(2, COMMIT_3, COMMIT_1);
    HoodieSourceSplit second = split(3, COMMIT_3, COMMIT_2);
    HoodieSourceSplit third = split(4, COMMIT_3, COMMIT_3);

    try (MockedStatic<FSUtils> fsUtils = mockStatic(FSUtils.class, CALLS_REAL_METHODS)) {
      emitter.observeInitialSplits(Arrays.asList(firstA, firstB));
      emit(firstA, "a@100");
      emit(firstB, "b@120");
      assertEquals(Long.MIN_VALUE, emitter.getReleasedWatermark());

      emit(second, "c@200");
      emit(third, "d@300");

      assertEquals(
          Arrays.asList("a@100 ts=100", "b@120 ts=120", "watermark=109", "c@200 ts=200", "watermark=189", "d@300 ts=300"),
          output.events);
      assertEquals(189L, emitter.getReleasedWatermark());
      fsUtils.verify(() -> FSUtils.getCommitTime(anyString()), times(4));
    }
  }

  private void emit(HoodieSourceSplit split, String... records) throws Exception {
    emit(emitter, output, split, records);
  }

  private static CommitBoundaryWatermarkEmitter<String> newEmitter(HoodieRecordEmitter<String> delegate, RecordingOutput readerOutput) {
    CommitBoundaryWatermarkEmitter<String> created = CommitBoundaryWatermarkEmitter.create(delegate, STRATEGY, new UnregisteredMetricsGroup());
    created.setReaderOutput(readerOutput);
    return created;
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
    return split(splitNum, commit, commit);
  }

  private static HoodieSourceSplit split(int splitNum, String latestCommit, String baseFileCommit) {
    String fileId = "file" + splitNum;
    return new HoodieSourceSplit(
        splitNum, basePath(fileId, baseFileCommit), Option.empty(), "/table", "par1", "read_optimized", latestCommit, fileId, Option.empty());
  }

  private static String commit(int hour) {
    return String.format("20260101%02d0000000", hour);
  }

  private static String basePath(String fileId, String commit) {
    return "/table/par1/" + fileId + "_1-0-1_" + commit + ".parquet";
  }

  /**
   * A bounded-out-of-orderness generator with 10 ms of lateness that counts its periodic calls.
   */
  private static class CountingGenerator implements WatermarkGenerator<String> {
    private final WatermarkGenerator<String> delegate = new BoundedOutOfOrdernessWatermarks<>(Duration.ofMillis(10));
    private int periodicEmits;

    @Override
    public void onEvent(String event, long eventTimestamp, WatermarkOutput output) {
      delegate.onEvent(event, eventTimestamp, output);
    }

    @Override
    public void onPeriodicEmit(WatermarkOutput output) {
      periodicEmits++;
      delegate.onPeriodicEmit(output);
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
