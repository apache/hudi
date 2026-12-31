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

package org.apache.hudi.sink.bootstrap;

import org.apache.hudi.client.model.HoodieFlinkInternalRow;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.sink.bootstrap.batch.BatchBootstrapOperator;
import org.apache.hudi.utils.TestConfigurations;
import org.apache.hudi.utils.TestData;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Tests {@link BootstrapOperator} and {@link BatchBootstrapOperator}.
 */
public class TestBootstrapOperator {

  @TempDir
  File tempFile;

  /**
   * The registered file is not parquet, so reading it would fail.
   */
  @Test
  void testIndexBootstrapNeverReadsRegisteredPartitions() throws Exception {
    Configuration conf = givenTableWithRegisteredPartition();

    try (OneInputStreamOperatorTestHarness<HoodieFlinkInternalRow, HoodieFlinkInternalRow> harness =
             new OneInputStreamOperatorTestHarness<>(new BootstrapOperator(conf), 1, 1, 0)) {
      harness.open();

      Set<String> partitions = harness.extractOutputValues().stream().map(HoodieFlinkInternalRow::getPartitionPath).collect(Collectors.toSet());
      assertEquals(8, harness.extractOutputValues().size());
      assertEquals(4, partitions.size());
    }
  }

  @Test
  void testBatchIndexBootstrapNeverReadsRegisteredPartitions() throws Exception {
    Configuration conf = givenTableWithRegisteredPartition();

    try (OneInputStreamOperatorTestHarness<HoodieFlinkInternalRow, HoodieFlinkInternalRow> harness =
             new OneInputStreamOperatorTestHarness<>(new BatchBootstrapOperator(conf), 1, 1, 0)) {
      harness.open();
      harness.processElement(new StreamRecord<>(new HoodieFlinkInternalRow("id12", "par5", "f0", "0")));

      assertEquals(1, harness.extractOutputValues().size(), "only the record itself is sent");
    }
  }

  private Configuration givenTableWithRegisteredPartition() throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(new File(tempFile, "table").getAbsolutePath());
    conf.set(FlinkOptions.METADATA_ENABLED, false);
    TestData.writeData(TestData.DATA_SET_INSERT, conf);
    TestData.registerUnreadablePartition(conf, new File(tempFile, "source"), "par5");
    return conf;
  }
}
