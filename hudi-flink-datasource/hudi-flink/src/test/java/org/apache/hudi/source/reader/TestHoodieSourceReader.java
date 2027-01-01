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

import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.read.TableState;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.metrics.FlinkStreamReadMetrics;
import org.apache.hudi.source.HoodieScanContext;
import org.apache.hudi.source.reader.function.SplitReaderFunction;
import org.apache.hudi.source.split.HoodieSourceSplit;
import org.apache.hudi.source.split.HoodieSourceSplitComparator;
import org.apache.hudi.source.split.HoodieSourceSplitSerializer;
import org.apache.hudi.source.split.RestoredSplitsEvent;
import org.apache.hudi.source.split.SplitRequestEvent;
import org.apache.hudi.source.split.TableStateEvent;
import org.apache.hudi.storage.StoragePath;

import org.apache.flink.api.common.eventtime.TimestampAssigner;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.SourceOutput;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.io.InputStatus;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Test cases for {@link HoodieSourceReader}.
 */
public class TestHoodieSourceReader {
  // Records are strings "<name>@<event time>"; 10 ms of out-of-orderness releases max - 11.
  private static final WatermarkStrategy<String> STRATEGY = WatermarkStrategy
      .<String>forBoundedOutOfOrderness(Duration.ofMillis(10))
      .withTimestampAssigner((record, ts) -> Long.parseLong(record.substring(record.indexOf('@') + 1)));

  private final FlinkStreamReadMetrics metrics = Mockito.mock(FlinkStreamReadMetrics.class);
  private final SourceReaderContext context = createContext();

  @Test
  public void testMetricsFinishSplitsOnceTheirRecordsAreEmitted() throws Exception {
    HoodieSourceReader<String> reader = createReader();
    HoodieSourceSplit split1 = createSplit(1);
    HoodieSourceSplit split2 = createSplit(2);
    Map<String, HoodieSourceSplit> finishedSplits = new LinkedHashMap<>();
    finishedSplits.put("split-1", split1);
    finishedSplits.put("split-2", split2);

    reader.onSplitFinished(finishedSplits);

    verify(metrics).finishSplit("split-1");
    verify(metrics).finishSplit("split-2");
    ArgumentCaptor<SplitRequestEvent> eventCaptor = ArgumentCaptor.forClass(SplitRequestEvent.class);
    verify(context).sendSourceEventToCoordinator(eventCaptor.capture());
    assertEquals(Arrays.asList("split-1", "split-2"), eventCaptor.getValue().finishedSplitIds());
    assertEquals(
        Arrays.asList(split1.trackingKey(), split2.trackingKey()),
        eventCaptor.getValue().finishedSplitKeys());
    reader.close();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testRestoredSplitsReleaseNoWatermark(boolean startBeforeRestore) throws Exception {
    // A scale-down after a partial failover gives one reader the splits of commits 1, 8 and 9 from
    // reader state, while splits of commits 2 and 3, which a failed reader handed back before the
    // checkpoint, are still in the enumerator's pool and are assigned afterwards.
    Map<String, List<String>> records = new HashMap<>();
    HoodieSourceSplit commit1 = createCommitSplit(1, records, "a@100");
    HoodieSourceSplit commit8 = createCommitSplit(8, records, "h@800");
    HoodieSourceSplit commit9 = createCommitSplit(9, records, "i@900");
    HoodieSourceSplit commit2 = createCommitSplit(2, records, "b@200");
    HoodieSourceSplit commit3 = createCommitSplit(3, records, "c@300");
    HoodieSourceSplit commit10 = createCommitSplit(10, records, "j@1000");
    List<HoodieSourceSplit> restored = checkpointAndRestore(records, commit1, commit8, commit9);
    HoodieSourceReader<String> reader = createWatermarkReader(records);
    RecordingReaderOutput output = new RecordingReaderOutput();

    if (startBeforeRestore) {
      // A hybrid source starts its underlying reader before it adds the restored splits.
      reader.start();
      reader.addSplits(restored);
    } else {
      // A source operator adds the restored splits before it starts the reader.
      reader.addSplits(restored);
      reader.start();
    }
    reader.handleSourceEvents(tableStateEvent("/table"));
    reader.addSplits(Collections.singletonList(commit2));
    reader.addSplits(Collections.singletonList(commit3));
    reader.addSplits(Collections.singletonList(commit10));
    reader.notifyNoMoreSplits();
    pollUntilEndOfInput(reader, output);
    reader.close();

    // Nothing is released before the rows at 200 and 300: commit 3 sorts after commit 2, the split
    // read before it, but not after commit 9. The first assigned split that sorts after everything
    // read releases, through the reader output.
    assertEquals(
        Arrays.asList(
            "a@100 ts=100", "h@800 ts=800", "i@900 ts=900", "b@200 ts=200", "c@300 ts=300", "watermark=889", "j@1000 ts=1000"),
        output.events);
    assertEquals(Collections.emptyList(), output.splitWatermarks, "No watermark may go through a split output");
  }

  @Test
  void testLaterAssignmentReleasesWatermarkAfterWaitingForSnapshot() throws Exception {
    Map<String, List<String>> records = new HashMap<>();
    HoodieSourceSplit first = createCommitSplit(1, records, "a@100");
    HoodieSourceSplit second = createCommitSplit(2, records, "b@200");
    try (HoodieSourceReader<String> reader = createWatermarkReader(records)) {
      reader.addSplits(Collections.singletonList(first));
      reader.start();
      reader.addSplits(Collections.singletonList(second));
      reader.notifyNoMoreSplits();
      reader.handleSourceEvents(tableStateEvent("/table"));
      RecordingReaderOutput output = new RecordingReaderOutput();
      pollUntilEndOfInput(reader, output);
      assertEquals(Arrays.asList("a@100 ts=100", "watermark=89", "b@200 ts=200"), output.events);
    }
  }

  /**
   * Gives {@code splits} to a reader, checkpoints it before it reads them, and returns the splits
   * of the checkpoint after a round trip through the split serializer, by split number.
   */
  private static List<HoodieSourceSplit> checkpointAndRestore(
      Map<String, List<String>> records, HoodieSourceSplit... splits) throws Exception {
    HoodieSourceReader<String> reader = createWatermarkReader(records);
    reader.handleSourceEvents(tableStateEvent("/table"));
    reader.addSplits(Arrays.asList(splits));
    List<HoodieSourceSplit> state = new ArrayList<>(reader.snapshotState(1L));
    reader.close();
    state.sort(Comparator.comparingInt(HoodieSourceSplit::getSplitNum));
    HoodieSourceSplitSerializer serializer = new HoodieSourceSplitSerializer();
    List<HoodieSourceSplit> restored = new ArrayList<>();
    for (HoodieSourceSplit split : state) {
      restored.add(serializer.deserialize(serializer.getVersion(), serializer.serialize(split)));
    }
    return restored;
  }

  private static HoodieSourceReader<String> createWatermarkReader(Map<String, List<String>> records) {
    SourceReaderContext context = createContext();
    return new HoodieSourceReader<>(
        Mockito.mock(FlinkStreamReadMetrics.class),
        CommitBoundaryWatermarkEmitter.create(new HoodieRecordEmitter<>(), STRATEGY, context.metricGroup()),
        createScanContext(),
        context,
        () -> new InMemoryReaderFunction(records),
        new HoodieSourceSplitComparator());
  }

  private static void pollUntilEndOfInput(HoodieSourceReader<String> reader, ReaderOutput<String> output) throws Exception {
    InputStatus status;
    do {
      status = reader.pollNext(output);
      if (status == InputStatus.NOTHING_AVAILABLE) {
        reader.isAvailable().get(30, TimeUnit.SECONDS);
      }
    } while (status != InputStatus.END_OF_INPUT);
  }

  private static SourceReaderContext createContext() {
    SourceReaderContext context = Mockito.mock(SourceReaderContext.class);
    when(context.metricGroup()).thenReturn(UnregisteredMetricsGroup.createSourceReaderMetricGroup());
    return context;
  }

  private static HoodieScanContext createScanContext() {
    HoodieScanContext scanContext = Mockito.spy(HoodieScanContext.builder()
        .conf(new Configuration())
        .limit(RecordLimiter.NO_LIMIT)
        .build());
    Mockito.doReturn(tableStateEvent("/table").getTableState()).when(scanContext).loadCurrentReaderTableState();
    return scanContext;
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void streamingReaderReportsRestoredSplits(boolean startBeforeRestore) throws Exception {
    HoodieScanContext scan = createScanContext();
    when(scan.isStreaming()).thenReturn(true);
    try (HoodieSourceReader<String> reader = new HoodieSourceReader<>(metrics, new HoodieRecordEmitter<>(),
        scan, context, () -> Mockito.mock(SplitReaderFunction.class), null)) {
      List<HoodieSourceSplit> restored = Collections.singletonList(createSplit(1));
      if (startBeforeRestore) {
        reader.start();
        reader.addSplits(restored);
      } else {
        reader.addSplits(restored);
        reader.start();
      }
      verify(context).sendSourceEventToCoordinator(new RestoredSplitsEvent(restored));
    }
  }

  @Test
  void restoredSplitsWaitForStateAndLaterPushesOnlyAffectNewAssignments() throws Exception {
    try (HoodieSourceReader<String> reader = createReader()) {
      HoodieSourceSplit restored = createSplit(1);
      reader.addSplits(Collections.singletonList(restored));
      reader.start();
      assertEquals(0, reader.getNumberOfCurrentlyAssignedSplits());
      assertEquals(Collections.singletonList(restored), reader.snapshotState(1));
      Mockito.verify(context, Mockito.never()).sendSourceEventToCoordinator(Mockito.any());

      reader.handleSourceEvents(tableStateEvent("/first"));
      HoodieSourceSplit next = createSplit(2);
      reader.addSplits(Collections.singletonList(next));
      assertSame(restored.getReaderTableState(), next.getReaderTableState());
      reader.handleSourceEvents(tableStateEvent("/second"));
      HoodieSourceSplit refreshed = createSplit(3);
      reader.addSplits(Collections.singletonList(refreshed));
      assertEquals(new StoragePath("/first"), restored.getReaderTableState().getBasePath());
      assertEquals(new StoragePath("/second"), refreshed.getReaderTableState().getBasePath());
    }
  }

  @SuppressWarnings("unchecked")
  private HoodieSourceReader<String> createReader() {
    return new HoodieSourceReader<>(metrics, new HoodieRecordEmitter<>(), createScanContext(), context, () -> Mockito.mock(SplitReaderFunction.class), null);
  }

  private static TableStateEvent tableStateEvent(String path) {
    return new TableStateEvent(TableState.of(new StoragePath(path), new HoodieTableConfig(), Option.empty(), Option.empty()));
  }

  private static HoodieSourceSplit createSplit(int splitNum) {
    return new HoodieSourceSplit(splitNum, "base-path-" + splitNum, Option.of(Collections.emptyList()),
        "/test/table", "/test/partition", "read_optimized", "20261109100000000", "file" + splitNum,
        Option.empty());
  }

  /**
   * Creates the split of the base file that commit {@code hour} wrote, holding {@code rows}.
   */
  private static HoodieSourceSplit createCommitSplit(int hour, Map<String, List<String>> records, String... rows) {
    String commit = String.format("20260101%02d0000000", hour);
    String fileId = "file" + hour;
    HoodieSourceSplit split = new HoodieSourceSplit(hour, "/test/table/par1/" + fileId + "_1-0-1_" + commit + ".parquet",
        Option.empty(), "/test/table", "par1", "read_optimized", commit, fileId, Option.empty());
    records.put(split.splitId(), Arrays.asList(rows));
    return split;
  }

  /**
   * Reads the records of each split from memory, in one batch.
   */
  private static class InMemoryReaderFunction implements SplitReaderFunction<String> {
    private final Map<String, List<String>> records;
    private transient Iterator<String> current;

    InMemoryReaderFunction(Map<String, List<String>> records) {
      this.records = records;
    }

    @Override
    public void open(HoodieSourceSplit split) {
      current = records.get(split.splitId()).iterator();
    }

    @Override
    public BatchRecords<String> readBatch(HoodieSourceSplit split, int batchSize, BooleanSupplier wakeupSignal) {
      if (current == null || !current.hasNext()) {
        return null;
      }
      List<String> batch = new ArrayList<>();
      while (current.hasNext() && batch.size() < batchSize) {
        batch.add(current.next());
      }
      return BatchRecords.forRecords(split.splitId(), batch, 0, 0L);
    }

    @Override
    public void closeCurrentSplit() {
      current = null;
    }

    @Override
    public void close() {
    }
  }

  /**
   * Records collected records with their timestamps and the watermarks of the reader output in
   * one list, in order, and the watermarks of the split outputs separately.
   */
  private static class RecordingReaderOutput implements ReaderOutput<String> {
    private final List<String> events = new ArrayList<>();
    private final List<String> splitWatermarks = new ArrayList<>();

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

    @Override
    public SourceOutput<String> createOutputForSplit(String splitId) {
      return new SourceOutput<String>() {
        @Override
        public void collect(String record) {
          RecordingReaderOutput.this.collect(record);
        }

        @Override
        public void collect(String record, long timestamp) {
          RecordingReaderOutput.this.collect(record, timestamp);
        }

        @Override
        public void emitWatermark(Watermark watermark) {
          splitWatermarks.add(splitId + ": " + watermark.getTimestamp());
        }

        @Override
        public void markIdle() {
        }

        @Override
        public void markActive() {
        }
      };
    }

    @Override
    public void releaseOutputForSplit(String splitId) {
    }
  }
}
