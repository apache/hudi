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

import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.io.storage.row.HoodieRowDataCreateHandle;
import org.apache.hudi.table.HoodieTable;
import org.apache.hudi.utils.TestConfigurations;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.types.logical.RowType;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Tests for {@link BucketBulkInsertWriterHelper} and {@link LsmBucketBulkInsertWriterHelper}.
 */
class TestBucketBulkInsertWriterHelper {

  private static final RowType ROW_TYPE = TestConfigurations.ROW_TYPE;

  @Test
  void testBucketHelperDecodesFileIdOncePerRun() throws Exception {
    HoodieRowDataCreateHandle handleA = mock(HoodieRowDataCreateHandle.class);
    HoodieRowDataCreateHandle handleB = mock(HoodieRowDataCreateHandle.class);
    TestBucketWriterHelper helper = new TestBucketWriterHelper();
    helper.registerHandle("file-a", handleA);
    helper.registerHandle("file-b", handleB);

    AtomicInteger toStringCalls = new AtomicInteger();
    helper.write(bucketRow(new CountingStringData("file-a", toStringCalls), row("key-1", "p1")));
    helper.write(bucketRow(new CountingStringData("file-a", toStringCalls), row("key-2", "p1")));
    helper.write(bucketRow(new CountingStringData("file-a", toStringCalls), row("key-3", "p1")));
    helper.write(bucketRow(new CountingStringData("file-b", toStringCalls), row("key-4", "p1")));
    helper.write(bucketRow(new CountingStringData("file-b", toStringCalls), row("key-5", "p2")));
    helper.write(bucketRow(new CountingStringData("file-a", toStringCalls), row("key-6", "p2")));

    assertEquals(3, toStringCalls.get(), "the file ID should be decoded once per run of rows sharing it");
    verify(handleA, times(4)).write(anyString(), anyString(), any(RowData.class));
    verify(handleB, times(2)).write(anyString(), anyString(), any(RowData.class));
  }

  @Test
  void testLsmBucketHelperDecodesFileIdOncePerRun() throws Exception {
    HoodieRowDataCreateHandle handleA = mock(HoodieRowDataCreateHandle.class);
    HoodieRowDataCreateHandle handleB = mock(HoodieRowDataCreateHandle.class);
    TestLsmBucketWriterHelper helper = new TestLsmBucketWriterHelper();
    helper.registerHandle("file-a", handleA);
    helper.registerHandle("file-b", handleB);

    AtomicInteger toStringCalls = new AtomicInteger();
    helper.write(lsmRow(new CountingStringData("file-a", toStringCalls), "key-1", "p1"));
    helper.write(lsmRow(new CountingStringData("file-a", toStringCalls), "key-2", "p1"));
    helper.write(lsmRow(new CountingStringData("file-b", toStringCalls), "key-3", "p1"));
    helper.write(lsmRow(new CountingStringData("file-b", toStringCalls), "key-4", "p2"));

    assertEquals(2, toStringCalls.get(), "the file ID should be decoded once per run of rows sharing it");
    verify(handleA, times(2)).write(anyString(), anyString(), any(RowData.class));
    verify(handleB, times(2)).write(anyString(), anyString(), any(RowData.class));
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

  private static HoodieWriteConfig mockWriteConfig() {
    HoodieWriteConfig writeConfig = mock(HoodieWriteConfig.class);
    when(writeConfig.getMetaFieldsMode()).thenReturn(null);
    return writeConfig;
  }

  private static class TestBucketWriterHelper extends BucketBulkInsertWriterHelper {
    TestBucketWriterHelper() {
      super(configuration(), mock(HoodieTable.class), mockWriteConfig(), "20240101000000000", 0, 1, 0, ROW_TYPE);
    }

    void registerHandle(String fileId, HoodieRowDataCreateHandle handle) {
      handles.put(fileId, handle);
    }
  }

  private static class TestLsmBucketWriterHelper extends LsmBucketBulkInsertWriterHelper {
    TestLsmBucketWriterHelper() {
      super(configuration(), mock(HoodieTable.class), mockWriteConfig(), "20240101000000000", 0, 1, 0, ROW_TYPE);
    }

    void registerHandle(String fileId, HoodieRowDataCreateHandle handle) {
      handles.put(fileId, handle);
    }
  }

  /**
   * A {@link StringData} wrapper that counts {@link #toString()} calls.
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
}
