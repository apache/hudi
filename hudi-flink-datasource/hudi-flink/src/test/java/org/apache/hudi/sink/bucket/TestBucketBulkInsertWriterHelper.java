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

package org.apache.hudi.sink.bucket;

import org.apache.hudi.common.model.WriteConcurrencyMode;
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.io.storage.row.HoodieRowDataCreateHandle;
import org.apache.hudi.table.HoodieTable;
import org.apache.hudi.utils.TestConfigurations;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.memory.MemorySegment;
import org.apache.flink.core.memory.MemorySegmentFactory;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.data.binary.BinaryStringData;
import org.apache.flink.table.types.logical.RowType;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

/**
 * Tests for {@link BucketBulkInsertWriterHelper} and {@link LsmBucketBulkInsertWriterHelper}.
 */
class TestBucketBulkInsertWriterHelper {

  private static final RowType ROW_TYPE = TestConfigurations.ROW_TYPE;

  @Test
  void testSortedBucketHelperCachesBinaryFileIdAcrossReusedRows() throws Exception {
    HoodieRowDataCreateHandle handleA = mock(HoodieRowDataCreateHandle.class);
    HoodieRowDataCreateHandle handleB = mock(HoodieRowDataCreateHandle.class);
    TestBucketWriterHelper helper = new TestBucketWriterHelper(sortedBulkInsertConf());
    helper.registerHandle("file-a", handleA);
    helper.registerHandle("file-b", handleB);

    // The file ID bytes live in a caller-owned buffer that is reused and mutated between rows.
    ReusableFileId fileId = new ReusableFileId(16);
    helper.write(bucketRow(fileId.set("file-a"), row("key-1", "p1")));
    // The same bytes again: repeated rows of the same run must reuse the open handle.
    helper.write(bucketRow(fileId.set("file-a"), row("key-2", "p1")));
    // Mutating the shared buffer to a new ID must be detected even though the source row is reused.
    helper.write(bucketRow(fileId.set("file-b"), row("key-3", "p2")));
    helper.write(bucketRow(fileId.set("file-b"), row("key-4", "p2")));
    // Switching back to the first ID must route to the first handle again.
    helper.write(bucketRow(fileId.set("file-a"), row("key-5", "p2")));

    assertBucketWrites(handleA, "key-1", "p1", "key-2", "p1", "key-5", "p2");
    assertBucketWrites(handleB, "key-3", "p2", "key-4", "p2");
  }

  @Test
  void testSortedBucketHelperHandlesBinaryFileIdSpanningTwoSegments() throws Exception {
    HoodieRowDataCreateHandle handleA = mock(HoodieRowDataCreateHandle.class);
    HoodieRowDataCreateHandle handleB = mock(HoodieRowDataCreateHandle.class);
    TestBucketWriterHelper helper = new TestBucketWriterHelper(sortedBulkInsertConf());
    helper.registerHandle("file-spanning-id-1", handleA);
    helper.registerHandle("file-spanning-id-2", handleB);

    helper.write(bucketRow(twoSegmentString("file-spanning-id-1"), row("key-1", "p1")));
    // Same two equal-sized segments again: cache hit without decoding.
    helper.write(bucketRow(twoSegmentString("file-spanning-id-1"), row("key-2", "p1")));
    // Only the second segment differs.
    helper.write(bucketRow(twoSegmentString("file-spanning-id-2"), row("key-3", "p2")));

    assertBucketWrites(handleA, "key-1", "p1", "key-2", "p1");
    assertBucketWrites(handleB, "key-3", "p2");
  }

  @Test
  void testSortedLsmBucketHelperCachesBinaryFileIdAcrossReusedRows() throws Exception {
    HoodieRowDataCreateHandle handleA = mock(HoodieRowDataCreateHandle.class);
    HoodieRowDataCreateHandle handleB = mock(HoodieRowDataCreateHandle.class);
    TestLsmBucketWriterHelper helper = new TestLsmBucketWriterHelper(sortedBulkInsertConf());
    helper.registerHandle("file-a", handleA);
    helper.registerHandle("file-b", handleB);

    ReusableFileId fileId = new ReusableFileId(16);
    helper.write(lsmRow(fileId.set("file-a"), "key-1", "p1"));
    helper.write(lsmRow(fileId.set("file-a"), "key-2", "p1"));
    helper.write(lsmRow(fileId.set("file-b"), "key-3", "p1"));
    helper.write(lsmRow(fileId.set("file-b"), "key-4", "p2"));
    helper.write(lsmRow(fileId.set("file-a"), "key-5", "p2"));

    assertBucketWrites(handleA, "key-1", "p1", "key-2", "p1", "key-5", "p2");
    assertBucketWrites(handleB, "key-3", "p1", "key-4", "p2");
  }

  @Test
  void testSortedLsmBucketHelperHandlesBinaryFileIdSpanningTwoSegments() throws Exception {
    HoodieRowDataCreateHandle handleA = mock(HoodieRowDataCreateHandle.class);
    HoodieRowDataCreateHandle handleB = mock(HoodieRowDataCreateHandle.class);
    TestLsmBucketWriterHelper helper = new TestLsmBucketWriterHelper(sortedBulkInsertConf());
    helper.registerHandle("file-spanning-id-1", handleA);
    helper.registerHandle("file-spanning-id-2", handleB);

    helper.write(lsmRow(twoSegmentString("file-spanning-id-1"), "key-1", "p1"));
    helper.write(lsmRow(twoSegmentString("file-spanning-id-1"), "key-2", "p1"));
    helper.write(lsmRow(twoSegmentString("file-spanning-id-2"), "key-3", "p2"));

    assertBucketWrites(handleA, "key-1", "p1", "key-2", "p1");
    assertBucketWrites(handleB, "key-3", "p2");
  }

  @Test
  void testMixedRepresentationsKeepHandleAndCacheInSync() throws Exception {
    HoodieRowDataCreateHandle handleA = mock(HoodieRowDataCreateHandle.class);
    HoodieRowDataCreateHandle handleB = mock(HoodieRowDataCreateHandle.class);
    TestBucketWriterHelper helper = new TestBucketWriterHelper(sortedBulkInsertConf());
    helper.registerHandle("file-a", handleA);
    helper.registerHandle("file-b", handleB);

    // binary A -> non-binary B -> binary A -> binary B -> non-binary A -> non-binary B
    helper.write(bucketRow(binaryFileId("file-a"), row("key-1", "p1")));
    helper.write(bucketRow(plainFileId("file-b"), row("key-2", "p2")));
    helper.write(bucketRow(binaryFileId("file-a"), row("key-3", "p1")));
    helper.write(bucketRow(binaryFileId("file-b"), row("key-4", "p2")));
    helper.write(bucketRow(plainFileId("file-a"), row("key-5", "p1")));
    helper.write(bucketRow(plainFileId("file-b"), row("key-6", "p2")));

    assertBucketWrites(handleA, "key-1", "p1", "key-3", "p1", "key-5", "p1");
    assertBucketWrites(handleB, "key-2", "p2", "key-4", "p2", "key-6", "p2");
  }

  @Test
  void testLsmMixedRepresentationsKeepHandleAndCacheInSync() throws Exception {
    HoodieRowDataCreateHandle handleA = mock(HoodieRowDataCreateHandle.class);
    HoodieRowDataCreateHandle handleB = mock(HoodieRowDataCreateHandle.class);
    TestLsmBucketWriterHelper helper = new TestLsmBucketWriterHelper(sortedBulkInsertConf());
    helper.registerHandle("file-a", handleA);
    helper.registerHandle("file-b", handleB);

    helper.write(lsmRow(binaryFileId("file-a"), "key-1", "p1"));
    helper.write(lsmRow(plainFileId("file-b"), "key-2", "p2"));
    helper.write(lsmRow(binaryFileId("file-a"), "key-3", "p1"));
    helper.write(lsmRow(binaryFileId("file-b"), "key-4", "p2"));
    helper.write(lsmRow(plainFileId("file-a"), "key-5", "p1"));
    helper.write(lsmRow(plainFileId("file-b"), "key-6", "p2"));

    assertBucketWrites(handleA, "key-1", "p1", "key-3", "p1", "key-5", "p1");
    assertBucketWrites(handleB, "key-2", "p2", "key-4", "p2", "key-6", "p2");
  }

  @Test
  void testBinaryFileIdCacheIsGated() {
    BinaryStringData binaryId = BinaryStringData.fromBytes("file-a".getBytes(StandardCharsets.UTF_8));
    StringData plainId = new CountingStringData("file-a", new AtomicInteger());

    assertTrue(new TestBucketWriterHelper(sortedBulkInsertConf()).canUseBinaryFileIdCache(binaryId));
    assertTrue(new TestLsmBucketWriterHelper(sortedBulkInsertConf()).canUseBinaryFileIdCache(binaryId));
    // Non-binary representations keep the String path.
    assertFalse(new TestBucketWriterHelper(sortedBulkInsertConf()).canUseBinaryFileIdCache(plainId));
    // Unsorted input keeps the existing path.
    assertFalse(new TestBucketWriterHelper(configuration()).canUseBinaryFileIdCache(binaryId));
    // Fixed NBCC file IDs keep the existing path.
    assertFalse(new TestBucketWriterHelper(nbccSortedConf()).canUseBinaryFileIdCache(binaryId));
    assertFalse(new TestLsmBucketWriterHelper(nbccSortedConf()).canUseBinaryFileIdCache(binaryId));
  }

  @Test
  void testFallbackPathDecodesFileIdPerRow() throws Exception {
    HoodieRowDataCreateHandle handleA = mock(HoodieRowDataCreateHandle.class);
    HoodieRowDataCreateHandle handleB = mock(HoodieRowDataCreateHandle.class);
    TestBucketWriterHelper helper = new TestBucketWriterHelper(configuration());
    helper.registerHandle("file-a", handleA);
    helper.registerHandle("file-b", handleB);

    AtomicInteger toStringCalls = new AtomicInteger();
    helper.write(bucketRow(new CountingStringData("file-a", toStringCalls), row("key-1", "p1")));
    helper.write(bucketRow(new CountingStringData("file-a", toStringCalls), row("key-2", "p1")));
    helper.write(bucketRow(new CountingStringData("file-b", toStringCalls), row("key-3", "p2")));

    assertEquals(3, toStringCalls.get(), "the fallback path decodes the file ID on every row");
    assertBucketWrites(handleA, "key-1", "p1", "key-2", "p1");
    assertBucketWrites(handleB, "key-3", "p2");
  }

  private static void assertBucketWrites(HoodieRowDataCreateHandle handle, String... keyAndPartitionPairs) throws Exception {
    for (int i = 0; i < keyAndPartitionPairs.length; i += 2) {
      verify(handle).write(eq(keyAndPartitionPairs[i]), eq(keyAndPartitionPairs[i + 1]), any(RowData.class));
    }
    verifyNoMoreInteractions(handle);
  }

  private static RowData bucketRow(StringData fileId, RowData record) {
    return GenericRowData.of(fileId, record);
  }

  private static RowData lsmRow(StringData fileId, String recordKey, String partition) {
    return GenericRowData.of(fileId, StringData.fromString(recordKey), row(recordKey, partition));
  }

  private static RowData row(String recordKey, String partition) {
    return GenericRowData.of(
        StringData.fromString(recordKey),
        StringData.fromString("name"),
        1,
        TimestampData.fromEpochMillis(0L),
        StringData.fromString(partition));
  }

  private static Configuration configuration() {
    return TestConfigurations.getDefaultConf("file:///tmp/test-bucket-bulk-insert");
  }

  private static Configuration sortedBulkInsertConf() {
    Configuration conf = configuration();
    conf.set(FlinkOptions.OPERATION, WriteOperationType.BULK_INSERT.value());
    conf.set(FlinkOptions.WRITE_BULK_INSERT_SORT_INPUT, true);
    return conf;
  }

  private static Configuration nbccSortedConf() {
    Configuration conf = sortedBulkInsertConf();
    conf.setString(HoodieWriteConfig.WRITE_CONCURRENCY_MODE.key(), WriteConcurrencyMode.NON_BLOCKING_CONCURRENCY_CONTROL.name());
    return conf;
  }

  private static HoodieWriteConfig mockWriteConfig() {
    HoodieWriteConfig writeConfig = mock(HoodieWriteConfig.class);
    when(writeConfig.getMetaFieldsMode()).thenReturn(null);
    return writeConfig;
  }

  /**
   * Builds a {@link BinaryStringData} whose UTF-8 bytes are spread over two equal-sized
   * {@link MemorySegment}s, with a non-zero starting offset.
   */
  private static BinaryStringData twoSegmentString(String value) {
    byte[] utf8 = value.getBytes(StandardCharsets.UTF_8);
    int startOffset = 11;
    byte[] first = new byte[16];
    byte[] second = new byte[16];
    int firstLength = Math.min(first.length - startOffset, utf8.length);
    System.arraycopy(utf8, 0, first, startOffset, firstLength);
    System.arraycopy(utf8, firstLength, second, 0, utf8.length - firstLength);
    MemorySegment[] segments = new MemorySegment[] {
        MemorySegmentFactory.wrap(first), MemorySegmentFactory.wrap(second)};
    return BinaryStringData.fromAddress(segments, startOffset, utf8.length);
  }

  private static BinaryStringData binaryFileId(String value) {
    return BinaryStringData.fromBytes(value.getBytes(StandardCharsets.UTF_8));
  }

  private static StringData plainFileId(String value) {
    return new CountingStringData(value, new AtomicInteger());
  }

  private static class TestBucketWriterHelper extends BucketBulkInsertWriterHelper {
    TestBucketWriterHelper(Configuration conf) {
      super(conf, mock(HoodieTable.class), mockWriteConfig(), "20240101000000000", 0, 1, 0, ROW_TYPE);
    }

    void registerHandle(String fileId, HoodieRowDataCreateHandle handle) {
      handles.put(fileId, handle);
    }
  }

  private static class TestLsmBucketWriterHelper extends LsmBucketBulkInsertWriterHelper {
    TestLsmBucketWriterHelper(Configuration conf) {
      super(conf, mock(HoodieTable.class), mockWriteConfig(), "20240101000000000", 0, 1, 0, ROW_TYPE);
    }

    void registerHandle(String fileId, HoodieRowDataCreateHandle handle) {
      handles.put(fileId, handle);
    }
  }

  /**
   * A {@link StringData} implementation that is not a binary representation and counts decodes.
   */
  private static final class CountingStringData implements StringData {
    private final StringData delegate;
    private final AtomicInteger toStringCalls;

    private CountingStringData(String value, AtomicInteger toStringCalls) {
      this.delegate = StringData.fromString(value);
      this.toStringCalls = toStringCalls;
    }

    @Override
    public byte[] toBytes() {
      return delegate.toBytes();
    }

    @Override
    public String toString() {
      toStringCalls.incrementAndGet();
      return delegate.toString();
    }

    @Override
    public int compareTo(StringData o) {
      return delegate.compareTo(o);
    }

    @Override
    public boolean equals(Object o) {
      return delegate.equals(o);
    }

    @Override
    public int hashCode() {
      return delegate.hashCode();
    }
  }

  /**
   * A caller-owned byte buffer that can be rewritten and exposed as a binary string without copying.
   */
  private static final class ReusableFileId {
    private final MemorySegment segment;

    private ReusableFileId(int capacity) {
      this.segment = MemorySegmentFactory.wrap(new byte[capacity]);
    }

    private BinaryStringData set(String value) {
      byte[] utf8 = value.getBytes(StandardCharsets.UTF_8);
      segment.put(0, utf8, 0, utf8.length);
      return BinaryStringData.fromAddress(new MemorySegment[] {segment}, 0, utf8.length);
    }
  }
}
