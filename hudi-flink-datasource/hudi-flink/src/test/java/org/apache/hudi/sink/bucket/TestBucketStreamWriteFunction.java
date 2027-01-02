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

import org.apache.hudi.client.model.HoodieFlinkInternalRow;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.WriteConcurrencyMode;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.sink.utils.BucketStreamWriteFunctionWrapper;
import org.apache.hudi.utils.TestConfigurations;
import org.apache.hudi.utils.TestData;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.data.RowData;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

/** Tests bucket assignment across checkpoint intervals. */
class TestBucketStreamWriteFunction {

  @Test
  void testNewBucketsAreScopedToPartitionAndCheckpoint(@TempDir File tableDir) throws Exception {
    String path = tableDir.getAbsolutePath();
    Configuration conf = TestConfigurations.getDefaultConf(path);
    conf.set(FlinkOptions.TABLE_TYPE, HoodieTableType.COPY_ON_WRITE.name());
    conf.set(FlinkOptions.OPERATION, "upsert");
    conf.set(FlinkOptions.INDEX_TYPE, "BUCKET");
    conf.set(FlinkOptions.BUCKET_INDEX_NUM_BUCKETS, 1);
    conf.set(FlinkOptions.BUCKET_INDEX_PARTITION_EXPRESSIONS, "par2,2");

    String firstFileId;
    String secondFileId;
    TestWriter writer = new TestWriter(path, conf);
    writer.openFunction();
    try {
      firstFileId = writer.write(TestData.DATA_SET_INSERT.get(0), "I");
      assertEquals(firstFileId, writer.write(TestData.DATA_SET_INSERT.get(1), "I"));
      writer.checkpoint(1);

      // Both partitions use bucket zero. Only par2 has new buckets, one for each key.
      secondFileId = writer.write(TestData.DATA_SET_INSERT.get(2), "I");
      String otherFileId = writer.write(TestData.DATA_SET_INSERT.get(3), "I");
      assertNotEquals(secondFileId, otherFileId);
      assertEquals(firstFileId, writer.write(TestData.DATA_SET_INSERT.get(0), "U"));
      assertEquals(secondFileId, writer.write(TestData.DATA_SET_INSERT.get(2), "I"));
      assertEquals(otherFileId, writer.write(TestData.DATA_SET_INSERT.get(3), "I"));
      writer.checkpoint(2);
      assertEquals(secondFileId, writer.write(TestData.DATA_SET_INSERT.get(2), "U"));
    } finally {
      writer.close();
    }

    TestWriter restarted = new TestWriter(path, conf);
    restarted.openFunction();
    try {
      assertEquals(firstFileId, restarted.write(TestData.DATA_SET_INSERT.get(0), "U"));
      assertEquals(secondFileId, restarted.write(TestData.DATA_SET_INSERT.get(2), "U"));
    } finally {
      restarted.close();
    }
  }

  @Test
  void testExistingAndNewBucketsInSamePartition(@TempDir File tableDir) throws Exception {
    String path = tableDir.getAbsolutePath();
    Configuration conf = TestConfigurations.getDefaultConf(path);
    conf.set(FlinkOptions.TABLE_TYPE, HoodieTableType.MERGE_ON_READ.name());
    conf.set(FlinkOptions.OPERATION, "upsert");
    conf.set(FlinkOptions.INDEX_TYPE, "BUCKET");
    conf.set(FlinkOptions.BUCKET_INDEX_NUM_BUCKETS, 4);
    conf.setString(HoodieWriteConfig.WRITE_CONCURRENCY_MODE.key(), WriteConcurrencyMode.NON_BLOCKING_CONCURRENCY_CONTROL.name());
    conf.set(FlinkOptions.COMPACTION_SCHEDULE_ENABLED, false);
    conf.set(FlinkOptions.COMPACTION_ASYNC_ENABLED, false);
    conf.set(FlinkOptions.PRE_COMBINE, true);

    // Four consecutive keys map to different buckets in par1.
    List<RowData> rows = TestData.dataSetInsert(1, 2, 3, 4);
    TestWriter writer = new TestWriter(path, conf);
    writer.openFunction();
    try {
      String existing = writer.write(rows.get(0), "I");
      writer.checkpoint(1);
      String firstNew = writer.write(rows.get(1), "I");
      writer.write(rows.get(2), "I");
      writer.write(rows.get(3), "I");
      assertEquals(existing, writer.write(rows.get(0), "U"));
      assertEquals(firstNew, writer.write(rows.get(1), "I"));
      writer.checkpoint(2);
      assertEquals(firstNew, writer.write(rows.get(1), "U"));
    } finally {
      writer.close();
    }
  }

  private static class TestWriter extends BucketStreamWriteFunctionWrapper<RowData> {
    TestWriter(String tablePath, Configuration conf) throws Exception {
      super(tablePath, conf);
    }

    String write(RowData row, String expectedType) throws Exception {
      HoodieFlinkInternalRow record = toHoodieFunction.map(row);
      writeFunction.processElement(record, null, null);
      assertEquals(expectedType, record.getInstantTime());
      return record.getFileId();
    }

    void checkpoint(long id) throws Exception {
      checkpointFunction(id);
      getCoordinator().handleEventFromOperator(0, getNextEvent());
      checkpointComplete(id);
    }
  }
}
