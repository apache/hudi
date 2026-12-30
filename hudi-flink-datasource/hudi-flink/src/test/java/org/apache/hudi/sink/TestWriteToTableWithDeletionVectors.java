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

package org.apache.hudi.sink;

import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.exception.HoodieNotSupportedException;
import org.apache.hudi.metadata.HoodieTableMetadata;
import org.apache.hudi.sink.clustering.FlinkClusteringConfig;
import org.apache.hudi.sink.clustering.HoodieFlinkClusteringJob;
import org.apache.hudi.sink.compact.FlinkCompactionConfig;
import org.apache.hudi.sink.compact.HoodieFlinkCompactor;
import org.apache.hudi.sink.v2.utils.PipelinesV2;
import org.apache.hudi.streamer.HoodieFlinkStreamer;
import org.apache.hudi.tableformat.DeletionVectorTestTableFormat;
import org.apache.hudi.util.HoodiePipeline;
import org.apache.hudi.util.StreamerUtil;
import org.apache.hudi.utils.TestConfigurations;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.operators.coordination.MockOperatorCoordinatorContext;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.data.RowData;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.util.Collections;
import java.util.List;
import java.util.Properties;

import static org.apache.hudi.common.testutils.HoodieTestUtils.INSTANT_GENERATOR;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

/**
 * Flink refuses to write to a table that keeps its deletes in deletion vectors, and to compact or cluster it, before
 * anything of the table changes.
 */
class TestWriteToTableWithDeletionVectors {

  private static final String WRITE_REFUSED = "Flink does not support writing to table";

  @TempDir
  File tableDir;

  private Configuration conf;
  private HoodieTableMetaClient metaClient;

  @BeforeEach
  void createTable() throws Exception {
    conf = TestConfigurations.getDefaultConf(tableDir.getAbsolutePath());
    conf.set(FlinkOptions.TABLE_TYPE, HoodieTableType.MERGE_ON_READ.name());
    conf.setString(HoodieTableConfig.TABLE_STORAGE_LAYOUT.key(), HoodieTableConfig.TableStorageLayout.DEFAULT.configValue());
    metaClient = StreamerUtil.initTableIfNotExists(conf);
    Properties properties = new Properties();
    properties.setProperty(HoodieTableConfig.TABLE_FORMAT.key(), DeletionVectorTestTableFormat.NAME);
    properties.setProperty(HoodieTableConfig.DELETION_VECTORS_ENABLE.key(), "true");
    HoodieTableConfig.update(metaClient.getStorage(), metaClient.getMetaPath(), properties);
    metaClient = StreamerUtil.createMetaClient(conf);
  }

  /** The job is refused while it is built, so nothing of it reaches the cluster. */
  @ParameterizedTest
  @ValueSource(strings = {"insert", "upsert", "bulk_insert"})
  void testPipelinesAreRefused(String operation) {
    conf.set(FlinkOptions.OPERATION, operation);
    DataStream<RowData> input = mock(DataStream.class);

    assertRefused(WRITE_REFUSED, () -> HoodiePipeline.builder("t1")
        .schema(Schema.newBuilder().fromResolvedSchema(TestConfigurations.TABLE_SCHEMA).build())
        .options(conf.toMap())
        .sink(input, true));
    assertRefused(WRITE_REFUSED, () -> PipelinesV2.composePipeline(input, conf, TestConfigurations.ROW_TYPE, false, true));
  }

  /** Only the cluster can need access to the storage of the table. */
  @Test
  void testClientWithoutAccessToTheStorageOfTheTable() {
    conf.set(FlinkOptions.PATH, "unknown-scheme://host/table");

    assertDoesNotThrow(() -> StreamerUtil.checkWriteSupported(conf));
  }

  @Test
  void testStreamerIsRefused() {
    assertRefused(WRITE_REFUSED, () -> HoodieFlinkStreamer.main(new String[] {
        "--kafka-topic", "topic",
        "--kafka-group-id", "group",
        "--kafka-bootstrap-servers", "broker:9092",
        "--target-base-path", tableDir.getAbsolutePath(),
        "--target-table", "t1",
        "--table-type", "MERGE_ON_READ",
        "--source-avro-schema", "{\"type\":\"record\",\"name\":\"r\",\"fields\":[{\"name\":\"uuid\",\"type\":\"string\"}]}"}));
  }

  /** A job that was submitted before the table enabled deletion vectors is refused when it starts again. */
  @Test
  void testCoordinatorIsRefused() throws Exception {
    try (StreamWriteOperatorCoordinator coordinator =
             new StreamWriteOperatorCoordinator(conf, new MockOperatorCoordinatorContext(new OperatorID(), 1))) {
      HoodieException failure = assertThrows(HoodieException.class, coordinator::start);

      assertInstanceOf(HoodieNotSupportedException.class, failure.getCause());
      assertTrue(failure.getCause().getMessage().contains(WRITE_REFUSED), failure.getCause().getMessage());
    }
    assertUnchanged(Collections.emptyList());
  }

  /** A plan that another engine scheduled stays requested. */
  @Test
  void testTableServiceJobsAreRefused() {
    HoodieInstant compaction = INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.REQUESTED, HoodieTimeline.COMPACTION_ACTION, "001");
    metaClient.getActiveTimeline().createNewInstant(compaction);
    List<HoodieInstant> before = Collections.singletonList(compaction);
    FlinkCompactionConfig compactionConfig = new FlinkCompactionConfig();
    compactionConfig.path = tableDir.getAbsolutePath();
    FlinkClusteringConfig clusteringConfig = new FlinkClusteringConfig();
    clusteringConfig.path = tableDir.getAbsolutePath();

    assertRefused("Compaction on FLINK is not supported", before,
        () -> new HoodieFlinkCompactor.AsyncCompactionService(compactionConfig, FlinkCompactionConfig.toFlinkConfig(compactionConfig)));
    assertRefused("Clustering on FLINK is not supported", before,
        () -> new HoodieFlinkClusteringJob.AsyncClusteringService(clusteringConfig, FlinkClusteringConfig.toFlinkConfig(clusteringConfig)));
  }

  private void assertRefused(String message, Executable write) {
    assertRefused(message, Collections.emptyList(), write);
  }

  private void assertRefused(String message, List<HoodieInstant> instants, Executable write) {
    HoodieNotSupportedException failure = assertThrows(HoodieNotSupportedException.class, write);
    assertTrue(failure.getMessage().contains(message), failure.getMessage());
    assertUnchanged(instants);
  }

  private void assertUnchanged(List<HoodieInstant> instants) {
    assertEquals(instants, metaClient.reloadActiveTimeline().getInstants());
    assertFalse(assertDoesNotThrow(() -> metaClient.getStorage().exists(HoodieTableMetadata.getMetadataTableBasePath(metaClient.getBasePath()))));
  }
}
