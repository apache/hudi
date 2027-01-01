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

import org.apache.hudi.client.HoodieFlinkWriteClient;
import org.apache.hudi.client.WriteStatus;
import org.apache.hudi.client.common.HoodieFlinkEngineContext;
import org.apache.hudi.client.heartbeat.HoodieHeartbeatClient;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.config.RecordMergeMode;
import org.apache.hudi.common.fs.FSUtils;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.HoodieFailedWritesCleaningPolicy;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.HoodieWriteStat;
import org.apache.hudi.common.model.MetaFieldsMode;
import org.apache.hudi.common.model.WriteConcurrencyMode;
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.timeline.HoodieActiveTimeline;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.testutils.HoodieTestTable;
import org.apache.hudi.common.testutils.HoodieTestUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.SerializationUtils;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.config.HoodieCleanConfig;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.configuration.HadoopConfigurations;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.exception.MissingSchemaFieldException;
import org.apache.hudi.exception.SchemaCompatibilityException;
import org.apache.hudi.hadoop.fs.HadoopFSUtils;
import org.apache.hudi.hive.HiveSyncConfigHolder;
import org.apache.hudi.hive.HoodieHiveSyncException;
import org.apache.hudi.metadata.HoodieTableMetadata;
import org.apache.hudi.metadata.MetadataPartitionType;
import org.apache.hudi.sink.event.Correspondent;
import org.apache.hudi.sink.event.WriteMetadataEvent;
import org.apache.hudi.sink.muttley.AthenaIngestionGateway;
import org.apache.hudi.sink.utils.CoordinationResponseSerDe;
import org.apache.hudi.sink.utils.EventBuffers;
import org.apache.hudi.sink.utils.MockCoordinatorExecutor;
import org.apache.hudi.sink.utils.MockCorrespondent;
import org.apache.hudi.sink.utils.MockOperatorStateStore;
import org.apache.hudi.sink.utils.NonThrownExecutor;
import org.apache.hudi.sink.utils.PendingTransaction;
import org.apache.hudi.sink.utils.WriterMetadataState;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.StoragePathInfo;
import org.apache.hudi.storage.hadoop.HadoopStorageConfiguration;
import org.apache.hudi.util.StreamerUtil;
import org.apache.hudi.utils.SharedCoordinatorMetricGroup;
import org.apache.hudi.utils.TestConfigurations;
import org.apache.hudi.utils.TestUtils;

import org.apache.flink.api.common.JobID;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.Histogram;
import org.apache.flink.metrics.groups.OperatorCoordinatorMetricGroup;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.operators.coordination.CoordinationResponse;
import org.apache.flink.runtime.operators.coordination.MockOperatorCoordinatorContext;
import org.apache.flink.runtime.operators.coordination.OperatorCoordinator;
import org.apache.flink.runtime.operators.coordination.OperatorEvent;
import org.apache.flink.util.FileUtils;
import org.apache.flink.util.SerializedValue;
import org.apache.flink.util.function.ThrowingRunnable;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;
import org.slf4j.Logger;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.file.NoSuchFileException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static org.apache.hudi.common.testutils.HoodieTestUtils.INSTANT_GENERATOR;
import static org.apache.hudi.index.HoodieIndex.IndexType.GLOBAL_RECORD_LEVEL_INDEX;
import static org.apache.hudi.sink.utils.TestFunctionWrapper.dataEvents;
import static org.apache.hudi.sink.utils.TestFunctionWrapper.indexEvents;
import static org.hamcrest.CoreMatchers.instanceOf;
import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.CoreMatchers.not;
import static org.hamcrest.CoreMatchers.startsWith;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Test cases for StreamingSinkOperatorCoordinator.
 */
public class TestStreamWriteOperatorCoordinator {
  private StreamWriteOperatorCoordinator coordinator;

  @TempDir
  File tempFile;

  @BeforeEach
  public void before() throws Exception {
    coordinator = startCoordinator(TestConfigurations.getDefaultConf(tempFile.getAbsolutePath()), 2);
  }

  @AfterEach
  public void after() throws Exception {
    coordinator.close();
  }

  @Test
  void testInstantState() {
    requestInstantTime(-1);
    String instant = coordinator.getInstant();
    assertNotEquals("", instant);

    OperatorEvent event0 = createOperatorEvent(0, instant, "par1", true, 0.1);
    OperatorEvent event1 = createOperatorEvent(1, instant, "par2", false, 0.2);
    coordinator.handleEventFromOperator(0, event0);
    coordinator.handleEventFromOperator(1, event1);

    coordinator.notifyCheckpointComplete(1);
    String inflight = TestUtils.getLastPendingInstant(tempFile.getAbsolutePath());
    String lastCompleted = TestUtils.getLastCompleteInstant(tempFile.getAbsolutePath());
    assertThat("Instant should be complete", lastCompleted, is(instant));
    assertNotEquals("", inflight, "Should start a new instant");
    assertNotEquals(instant, inflight, "Should start a new instant");
  }

  @ParameterizedTest
  @ValueSource(strings = {"upsert", "insert", "bulk_insert", "insert_overwrite", "insert_overwrite_table", "delete"})
  void testValidationOncePerInstant(String operation) throws Exception {
    coordinator.close();
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    conf.set(FlinkOptions.OPERATION, operation);
    coordinator = startCoordinator(conf, 2);
    HoodieFlinkWriteClient writeClient = Mockito.spy(coordinator.getWriteClient());
    setWriteClient(writeClient);

    String firstInstant = requestInstantTime(1);
    assertEquals(firstInstant, requestInstantTime(1));
    Mockito.verify(writeClient, Mockito.times(1)).preTxn(Mockito.eq(WriteOperationType.fromValue(operation)), Mockito.any());
    Mockito.verify(writeClient, Mockito.times(1)).validateAgainstTableProperties(Mockito.any(), Mockito.any(), Mockito.eq(WriteOperationType.fromValue(operation)));

    // Complete the first checkpoint so the next request can create a new instant.
    coordinator.handleEventFromOperator(0, createOperatorEvent(0, 1, firstInstant, "par1", false, true, 0.1));
    coordinator.handleEventFromOperator(1, createOperatorEvent(1, 1, firstInstant, "par2", false, true, 0.2));
    coordinator.notifyCheckpointComplete(2);
    assertNull(coordinator.getPendingTransaction(1));
    String nextInstant = requestInstantTime(2);
    assertNotEquals(firstInstant, nextInstant);
    Mockito.verify(writeClient, Mockito.times(2)).preTxn(Mockito.eq(WriteOperationType.fromValue(operation)), Mockito.any());
    Mockito.verify(writeClient, Mockito.times(2)).validateAgainstTableProperties(Mockito.any(), Mockito.any(), Mockito.eq(WriteOperationType.fromValue(operation)));
    assertFalse(((MockOperatorCoordinatorContext) coordinator.getContext()).isJobFailed());
  }

  @ParameterizedTest
  @ValueSource(strings = {"upsert", "insert", "bulk_insert", "insert_overwrite", "insert_overwrite_table", "delete"})
  void testColumnDropFailsBeforeInstantIsPublished(String operation) throws Exception {
    coordinator.close();
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    conf.set(FlinkOptions.OPERATION, operation);
    coordinator = startCoordinator(conf, 2);
    HoodieWriteConfig writeConfig = coordinator.getWriteClient().getConfig();
    assertFalse(writeConfig.shouldValidateAvroSchema());
    assertFalse(writeConfig.shouldAllowAutoEvolutionColumnDrop());

    // Complete an instant using the original schema, then drop a column for the next instant.
    HoodieCommitMetadata metadata = new HoodieCommitMetadata();
    metadata.addMetadata(HoodieCommitMetadata.SCHEMA_KEY, writeConfig.getSchema());
    HoodieTestTable.of(StreamerUtil.createMetaClient(conf)).addCommit("001", Option.of(metadata));
    conf.set(FlinkOptions.SOURCE_AVRO_SCHEMA_PATH,
        getClass().getClassLoader().getResource("test_read_schema_dropped_age.avsc").toString());
    writeConfig.setSchema(StreamerUtil.getSourceSchema(conf).toString());

    assertInstantCreationFails(conf, MissingSchemaFieldException.class, "age");
  }

  @ParameterizedTest
  @ValueSource(strings = {"upsert", "insert", "insert_overwrite", "insert_overwrite_table"})
  void testOrderingFieldTypeChangeFailsBeforeInstantIsPublished(String operation) throws Exception {
    coordinator.close();
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    conf.set(FlinkOptions.OPERATION, operation);
    coordinator = startCoordinator(conf, 2);
    HoodieTableConfig tableConfig = StreamerUtil.createMetaClient(conf).getTableConfig();
    assertEquals(RecordMergeMode.EVENT_TIME_ORDERING, tableConfig.getRecordMergeMode());
    assertEquals(Collections.singletonList("ts"), tableConfig.getOrderingFields());

    // Complete an instant using the original schema, then change the type of the ordering field for the next instant.
    HoodieWriteConfig writeConfig = coordinator.getWriteClient().getConfig();
    HoodieCommitMetadata metadata = new HoodieCommitMetadata();
    metadata.addMetadata(HoodieCommitMetadata.SCHEMA_KEY, writeConfig.getSchema());
    HoodieTestTable.of(StreamerUtil.createMetaClient(conf)).addCommit("001", Option.of(metadata));
    assertTrue(writeConfig.getSchema().contains("timestamp-millis"));
    writeConfig.setSchema(writeConfig.getSchema().replace("timestamp-millis", "timestamp-micros"));

    if (WriteOperationType.fromValue(operation) == WriteOperationType.INSERT_OVERWRITE_TABLE) {
      // insert_overwrite_table replaces every file group
      assertNotNull(requestInstantTime(1));
      assertFalse(((MockOperatorCoordinatorContext) coordinator.getContext()).isJobFailed());
    } else {
      assertInstantCreationFails(conf, SchemaCompatibilityException.class,
          "Ordering field 'ts' cannot change type from 'timestamp-millis' to 'timestamp-micros'.");
    }
  }

  @Test
  void testTablePropertyChangesAreValidatedBeforeInstantIsPublished() throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    HoodieTableMetaClient metaClient = StreamerUtil.createMetaClient(conf);
    Properties updatedProperties = new Properties();
    updatedProperties.setProperty(HoodieTableConfig.META_FIELDS_MODE.key(), MetaFieldsMode.NONE.name());
    updatedProperties.setProperty(HoodieTableConfig.POPULATE_META_FIELDS.key(), "false");
    HoodieTableConfig.update(metaClient.getStorage(), metaClient.getMetaPath(), updatedProperties);

    assertInstantCreationFails(conf, HoodieException.class, HoodieTableConfig.META_FIELDS_MODE.key());
  }

  private void assertInstantCreationFails(Configuration conf, Class<? extends Throwable> causeType, String message) throws Exception {
    Correspondent.InstantTimeResponse response = CoordinationResponseSerDe.unwrap(
        coordinator.handleCoordinationRequest(Correspondent.InstantTimeRequest.getInstance(1))
            .get(1, TimeUnit.SECONDS));
    assertNull(response.getInstant());
    assertNull(coordinator.getPendingTransaction(1));
    MockOperatorCoordinatorContext context = (MockOperatorCoordinatorContext) coordinator.getContext();
    assertTrue(context.isJobFailed());
    Throwable cause = context.getJobFailureReason();
    while (cause != null && !(causeType.isInstance(cause) && cause.getMessage() != null && cause.getMessage().contains(message))) {
      cause = cause.getCause();
    }
    assertNotNull(cause, "Expected " + causeType.getSimpleName() + " containing: " + message);
    HoodieTimeline pending = StreamerUtil.createMetaClient(conf).reloadActiveTimeline().filterPendingExcludingCompaction();
    assertTrue(pending.empty(), "Validation must fail before a new instant is created");
  }

  @Test
  public void testTableInitialized() throws IOException {
    final org.apache.hadoop.conf.Configuration hadoopConf = HadoopConfigurations.getHadoopConf(new Configuration());
    String basePath = tempFile.getAbsolutePath();
    try (FileSystem fs = HadoopFSUtils.getFs(basePath, hadoopConf)) {
      assertTrue(fs.exists(new Path(basePath, HoodieTableMetaClient.METAFOLDER_NAME)));
    }
  }

  /**
   * Verifies both coordinator restore paths. In case 1, a newly constructed coordinator receives
   * checkpoint data before {@link StreamWriteOperatorCoordinator#start()}, so it must deserialize
   * the event buffers for restoration during start. In case 2, global failover resets an already
   * started coordinator, so it recommits its live event buffers directly.
   */
  @ParameterizedTest
  @CsvSource({"false, false", "false, true", "true, false", "true, true"})
  public void testCheckpointAndRestore(boolean isStreamingIndexWriteEnabled, boolean restartCoordinator) throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    if (isStreamingIndexWriteEnabled) {
      enableStreamingIndexWrite(conf, 2);
      coordinator.close();
      coordinator = startCoordinator(conf, 2);
    }

    requestInstantTime(-1);
    String instant = coordinator.getInstant();
    assertNotEquals("", instant);

    // Writer checkpoint 1 finishes after the coordinator has taken its snapshot.
    coordinator.checkpointCoordinator(1, new CompletableFuture<>());
    OperatorEvent event0 = createOperatorEvent(0, instant, "par1", true, 0.1);
    OperatorEvent event1 = createOperatorEvent(1, instant, "par2", true, 0.2);
    coordinator.handleEventFromOperator(0, event0);
    coordinator.handleEventFromOperator(1, event1);

    if (isStreamingIndexWriteEnabled) {
      OperatorEvent indexEvent0 = createOperatorEvent(0, -1, instant, "record_index", false, true, 0.1, true);
      OperatorEvent indexEvent1 = createOperatorEvent(1, -1, instant, "record_index", false, true, 0.2, true);
      coordinator.handleEventFromOperator(0, indexEvent0);
      coordinator.handleEventFromOperator(1, indexEvent1);
    }

    CompletableFuture<byte[]> future = new CompletableFuture<>();
    coordinator.checkpointCoordinator(2, future);

    if (restartCoordinator) {
      coordinator.close();
      coordinator = createCoordinator(conf, 4);
      coordinator.resetToCheckpoint(2, future.get());
      PendingTransaction transaction = coordinator.getPendingTransaction(-1);
      assertEquals(-1L, transaction.getCheckpointId());
      assertEquals(instant, transaction.getInstantTime());
      assertEquals(2, dataEvents(transaction).length);
      assertEquals(isStreamingIndexWriteEnabled ? 2 : 0, indexEvents(transaction).length);
      // Exercise recommit during start, not only checkpoint deserialization.
      coordinator.start();
    } else {
      // Global failover recommits the live buffers of the already started coordinator.
      coordinator.resetToCheckpoint(2, future.get());
    }

    assertCommitted(conf, instant);
    if (isStreamingIndexWriteEnabled) {
      assertIndexCommitted(conf, instant, "index-0", "index-1");
    }
  }

  @Test
  void testSuccessfulCommitLeavesInflightSetBeforeReporting() {
    String instant = requestInstantTime(-1);
    WriteMetadataEvent event = createOperatorEvent(0, instant, "par1", true, 0.1);
    WriteStatus status = Mockito.spy(event.getWriteStatuses().get(0));
    AtomicReference<Map<Long, String>> inflightDuringReporting = new AtomicReference<>();
    // Observe the same inflight view that writers can query while the coordinator reports errors.
    Mockito.doAnswer(invocation -> {
      inflightDuringReporting.set(new MockCorrespondent(coordinator).requestInflightInstants());
      return invocation.callRealMethod();
    }).when(status).getTotalErrorRecords();
    event.setWriteStatuses(Collections.singletonList(status));
    coordinator.handleEventFromOperator(0, event);
    coordinator.handleEventFromOperator(1, createOperatorEvent(1, instant, "par2", true, 0.1));

    coordinator.notifyCheckpointComplete(1);
    assertEquals(instant, TestUtils.getLastCompleteInstant(tempFile.getAbsolutePath()));
    assertEquals(Collections.emptyMap(), inflightDuringReporting.get());
  }

  @Test
  void testGlobalRestoreWaitsForPendingCommit() throws Exception {
    coordinator.close();
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    conf.set(FlinkOptions.METADATA_ENABLED, false);
    conf.set(FlinkOptions.TABLE_SERVICES_ENABLED, false);
    coordinator = startCoordinator(conf, 2);
    String instant = requestInstantTime(-1);
    CompletableFuture<byte[]> checkpoint = new CompletableFuture<>();
    coordinator.checkpointCoordinator(1, checkpoint);
    coordinator.handleEventFromOperator(0, createOperatorEvent(0, instant, "par1", true, 0.1));
    coordinator.handleEventFromOperator(1, createOperatorEvent(1, instant, "par2", true, 0.2));
    byte[] checkpointData = checkpoint.get();

    CountDownLatch commitEntered = new CountDownLatch(1);
    CountDownLatch releaseCommit = new CountDownLatch(1);
    AtomicInteger commitCalls = new AtomicInteger();
    HoodieFlinkWriteClient client = Mockito.spy(coordinator.getWriteClient());
    Mockito.doAnswer(invocation -> {
      if (commitCalls.incrementAndGet() == 1) {
        commitEntered.countDown();
        assertTrue(releaseCommit.await(10, TimeUnit.SECONDS));
      }
      return invocation.callRealMethod();
    }).when(client).commit(Mockito.eq(instant), Mockito.anyList(), Mockito.any(), Mockito.anyString(), Mockito.anyMap());
    setWriteClient(client);

    MockOperatorCoordinatorContext ctx = (MockOperatorCoordinatorContext) coordinator.getContext();
    NonThrownExecutor worker = NonThrownExecutor.builder(Mockito.mock(Logger.class))
        .exceptionHook((message, cause) -> ctx.failJob(new HoodieException(message, cause)))
        .waitForTasksFinish(true).build();
    coordinator.setExecutor(worker);
    ExecutorService resetExecutor = Executors.newSingleThreadExecutor();
    CountDownLatch resetStarted = new CountDownLatch(1);
    try {
      coordinator.notifyCheckpointComplete(1);
      assertTrue(commitEntered.await(10, TimeUnit.SECONDS));
      CompletableFuture<byte[]> nextSnapshot = new CompletableFuture<>();
      coordinator.checkpointCoordinator(2, nextSnapshot);
      // Global failover reuses the coordinator while its event executor is still committing.
      Future<?> reset = resetExecutor.submit(() -> {
        resetStarted.countDown();
        coordinator.resetToCheckpoint(1, checkpointData);
        assertNull(coordinator.getPendingTransaction(-1), "Recovery must finish before reset returns");
      });
      assertTrue(resetStarted.await(10, TimeUnit.SECONDS));
      assertThrows(TimeoutException.class, () -> reset.get(200, TimeUnit.MILLISECONDS),
          "Reset must wait for the ongoing checkpoint commit");
      assertFalse(nextSnapshot.isDone(), "A snapshot cannot overtake the pending commit");
      releaseCommit.countDown();
      EventBuffers restored = EventBuffers.getInstance(conf, 2);
      restored.restore(nextSnapshot.get(10, TimeUnit.SECONDS));
      assertNull(restored.getTransaction(-1));
      reset.get(10, TimeUnit.SECONDS);
    } finally {
      releaseCommit.countDown();
      resetExecutor.shutdown();
      worker.close();
      assertTrue(resetExecutor.awaitTermination(10, TimeUnit.SECONDS));
    }

    assertNull(ctx.getJobFailureReason());
    assertEquals(1, commitCalls.get(), "Recovery must not commit the same instant again");
    HoodieTableMetaClient metaClient = StreamerUtil.createMetaClient(conf);
    // The logical timeline deduplicates completed entries, so inspect the physical files.
    long completedFiles = metaClient.getStorage().listDirectEntries(metaClient.getTimelinePath()).stream()
        .map(info -> info.getPath().getName())
        .filter(name -> name.startsWith(instant + "_") && name.endsWith(".commit"))
        .count();
    assertEquals(1L, completedFiles);
  }

  /**
   * Verifies both restore paths with the legacy checkpoint format.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testRestoreFromLegacyState(boolean restartCoordinator) throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    requestInstantTime(-1);
    String instant = coordinator.getInstant();
    assertNotEquals("", instant);

    // Writer checkpoint 1 finishes after the coordinator has taken its snapshot.
    coordinator.checkpointCoordinator(1, new CompletableFuture<>());
    OperatorEvent event0 = createOperatorEvent(0, instant, "par1", true, 0.1);
    OperatorEvent event1 = createOperatorEvent(1, instant, "par2", true, 0.2);
    coordinator.handleEventFromOperator(0, event0);
    coordinator.handleEventFromOperator(1, event1);

    CompletableFuture<byte[]> future = new CompletableFuture<>();
    coordinator.checkpointCoordinator(2, future);

    Map<Long, Pair<String, EventBuffers.EventBuffer>> eventBuffers = SerializationUtils.deserialize(future.get());
    // convert to legacy event buffers
    Map<Long, Pair<String, WriteMetadataEvent[]>> legacyEventBuffers = new HashMap<>();
    eventBuffers.forEach((ckpId, eventBuffer) -> {
      legacyEventBuffers.put(ckpId, Pair.of(eventBuffer.getLeft(), eventBuffer.getRight().getDataWriteEventBuffer()));
    });

    byte[] legacyState = SerializationUtils.serialize(legacyEventBuffers);
    if (restartCoordinator) {
      coordinator.close();
      coordinator = createCoordinator(conf, 4);
      coordinator.resetToCheckpoint(2, legacyState);
      PendingTransaction transaction = coordinator.getPendingTransaction(-1);
      assertEquals(-1L, transaction.getCheckpointId());
      assertEquals(instant, transaction.getInstantTime());
      assertEquals(2, dataEvents(transaction).length);
      assertEquals(0, indexEvents(transaction).length);
      coordinator.start();
    } else {
      // A coordinator surviving global failover recommits its live buffers directly.
      coordinator.resetToCheckpoint(2, legacyState);
    }

    assertCommitted(conf, instant);
  }

  private void assertCommitted(Configuration conf, String instant) throws Exception {
    assertNull(coordinator.getPendingTransaction(-1));
    assertNull(((MockOperatorCoordinatorContext) coordinator.getContext()).getJobFailureReason());
    HoodieTimeline completed = StreamerUtil.createMetaClient(conf).reloadActiveTimeline().filterCompletedInstants();
    assertTrue(completed.containsInstant(instant));
    HoodieCommitMetadata metadata = completed.readCommitMetadata(INSTANT_GENERATOR.createNewInstant(
        HoodieInstant.State.COMPLETED, HoodieTimeline.COMMIT_ACTION, instant));
    assertEquals(Set.of("par1", "par2"), metadata.getPartitionToWriteStats().keySet());
    for (String partition : Arrays.asList("par1", "par2")) {
      List<HoodieWriteStat> stats = metadata.getWriteStats(partition);
      assertEquals(1, stats.size());
      HoodieWriteStat stat = stats.get(0);
      assertEquals("fileId123", stat.getFileId());
      assertEquals(partition + "/" + FSUtils.makeBaseFileName(instant, "1-0-1", "fileId123", ".parquet"), stat.getPath());
      assertEquals(1L, stat.getNumWrites());
      assertEquals(123L, stat.getTotalWriteBytes());
      assertEquals(123L, stat.getFileSizeInBytes());
    }
  }

  private static void enableStreamingIndexWrite(Configuration conf, int indexTasks) {
    conf.set(FlinkOptions.INDEX_TYPE, GLOBAL_RECORD_LEVEL_INDEX.name());
    conf.set(FlinkOptions.INDEX_WRITE_TASKS, indexTasks);
    conf.setString(HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_ENABLE_PROP.key(), "true");
    conf.setString(HoodieMetadataConfig.STREAMING_WRITE_ENABLED.key(), "true");
  }

  private void assertIndexCommitted(Configuration conf, String instant, String... expectedFileIds) throws Exception {
    HoodieTableMetaClient metadataTable = HoodieTestUtils.createMetaClient(
        new HadoopStorageConfiguration(HadoopConfigurations.getHadoopConf(conf)),
        HoodieTableMetadata.getMetadataTableBasePath(tempFile.getAbsolutePath()));
    HoodieCommitMetadata metadata = metadataTable.getActiveTimeline().readCommitMetadata(INSTANT_GENERATOR.createNewInstant(
        HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, instant));
    List<HoodieWriteStat> stats = metadata.getWriteStats("record_index");
    assertEquals(Arrays.asList(expectedFileIds), stats.stream()
        .map(HoodieWriteStat::getFileId).sorted().collect(Collectors.toList()));
    stats.forEach(stat -> assertEquals(1L, stat.getNumWrites(), stat.getFileId()));
  }

  @Test
  public void testReceiveInvalidEvent() {
    CompletableFuture<byte[]> future = new CompletableFuture<>();
    coordinator.checkpointCoordinator(1, future);
    OperatorEvent event = WriteMetadataEvent.builder()
        .taskID(0)
        .checkpointId(1L)
        .instantTime("abc")
        .writeStatus(Collections.emptyList())
        .build();

    assertError(() -> coordinator.handleEventFromOperator(0, event),
        "Receive an unexpected event for instant abc from task 0");
  }

  @Test
  void testBootstrapAfterScaleDownUsesLastReportInstant() throws Exception {
    coordinator.close();
    reset();
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    conf.set(FlinkOptions.TABLE_TYPE, HoodieTableType.MERGE_ON_READ.name());
    coordinator = startCoordinator(conf, 3);
    String first = requestInstantTime(-1);
    String second = requestInstantTime(1);
    coordinator.close();

    // Writer 2 missed an aborted barrier. Scaling down combines its older instant with writer 0's checkpoint ID.
    coordinator = startCoordinator(conf, 2);
    WriteMetadataEvent merged = createBootstrapEvent(0, 1, second, "par1")
        .mergeWithRescale(createBootstrapEvent(2, -1, first, "par3"));
    assertEquals(1L, merged.getCheckpointId());
    assertEquals(first, merged.getInstantTime());
    coordinator.handleEventFromOperator(0, merged);

    // Writers can still query the original checkpoint mapping while the final report commits.
    HoodieFlinkWriteClient client = Mockito.spy(coordinator.getWriteClient());
    Mockito.doAnswer(invocation -> {
      assertEquals(first, requestInstantTime(1));
      assertEquals(first, new MockCorrespondent(coordinator).requestInflightInstants().get(1L));
      return invocation.callRealMethod();
    }).when(client).commit(Mockito.eq(second), Mockito.anyList(), Mockito.any(), Mockito.anyString(), Mockito.anyMap());
    setWriteClient(client);
    coordinator.handleEventFromOperator(1, createBootstrapEvent(1, 1, second, "par2"));
    assertNull(((MockOperatorCoordinatorContext) coordinator.getContext()).getJobFailureReason());

    HoodieTimeline completed = StreamerUtil.createMetaClient(conf).reloadActiveTimeline().filterCompletedInstants();
    assertTrue(completed.containsInstant(second));
    assertFalse(completed.containsInstant(first));
  }

  @Test
  void testDeferredRecommitAfterScaleUp() throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    String restoredInstant = restoreFirstCheckpointAfterScaleUp(conf);
    coordinator.handleEventFromOperator(0, createBootstrapEvent(0, -1, restoredInstant, "par1"));
    coordinator.handleEventFromOperator(1, createBootstrapEvent(1, -1, restoredInstant, "par2"));
    assertFalse(coordinator.getPendingTransaction(-1).hasAllBootstrapEvents());
    assertEquals("", coordinator.getInstant());
    assertFalse(StreamerUtil.createMetaClient(conf).reloadActiveTimeline().filterCompletedInstants().containsInstant(restoredInstant));
    String nextInstant = requestInstantTime(1);
    assertNotEquals(restoredInstant, nextInstant);
    assertEquals(nextInstant, coordinator.getInstant());
    coordinator.checkpointCoordinator(2, new CompletableFuture<>());
    sendCheckpointEvents(1, nextInstant, 4);

    coordinator.notifyCheckpointComplete(2);

    HoodieTimeline completed = StreamerUtil.createMetaClient(conf)
        .reloadActiveTimeline().filterCompletedInstants();
    assertTrue(completed.containsInstant(restoredInstant));
    assertTrue(completed.containsInstant(nextInstant));
    assertEquals(2, completed.readCommitMetadata(INSTANT_GENERATOR.createNewInstant(
        HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, restoredInstant))
        .getPartitionToWriteStats().size(), "Both original writers must be included in the restored commit");
    assertEquals(4, completed.readCommitMetadata(INSTANT_GENERATOR.createNewInstant(
        HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, nextInstant))
        .getPartitionToWriteStats().size(), "All scaled-up writers must be included in the next commit");
    assertNull(coordinator.getPendingTransaction(-1));
    assertNull(coordinator.getPendingTransaction(1));
    assertNull(((MockOperatorCoordinatorContext) coordinator.getContext()).getJobFailureReason());
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 1, 2})
  void testDeferredRecommitSurvivesAnotherRestart(int reportsBeforeSnapshot) throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    String restoredInstant = restoreFirstCheckpointAfterScaleUp(conf);
    HoodieTableMetaClient metaClient = StreamerUtil.createMetaClient(conf);
    HoodieTimeline pending = metaClient.reloadActiveTimeline().filterPendingExcludingCompaction();
    MockOperatorStateStore[] stores = new MockOperatorStateStore[4];
    List<WriterMetadataState> writers = new ArrayList<>();
    List<WriteMetadataEvent> delayed = new ArrayList<>();
    for (int task = 0; task < stores.length; task++) {
      stores[task] = new MockOperatorStateStore();
      // The two additional subtasks receive no state when restoring checkpoint 1.
      if (task < 2) {
        new WriterMetadataState(stores[task]).snapshot(
            createBootstrapEvent(task, -1, restoredInstant, "par" + (task + 1)), metaClient);
      }
      WriterMetadataState writer = new WriterMetadataState(stores[task]);
      writers.add(writer);
      for (WriteMetadataEvent event : writer.restore(pending)) {
        if (task < reportsBeforeSnapshot) {
          coordinator.handleEventFromOperator(task, event);
        } else {
          delayed.add(event);
        }
      }
    }
    String nextInstant = requestInstantTime(1);
    CompletableFuture<byte[]> secondCheckpoint = new CompletableFuture<>();
    coordinator.checkpointCoordinator(2, secondCheckpoint);
    for (WriteMetadataEvent event : delayed) {
      coordinator.handleEventFromOperator(event.getTaskID(), event);
    }
    sendCheckpointEvents(1, nextInstant, 4);
    for (int task = 0; task < stores.length; task++) {
      writers.get(task).snapshot(createBootstrapEvent(task, 1, nextInstant, "new" + task), metaClient);
      stores[task].checkpointBegin(2);
      stores[task].checkpointSuccess(2);
    }
    coordinator.close();

    // Checkpoint 2 succeeded, but the job stopped before notifyCheckpointComplete could commit it.
    for (int attempt = 0; attempt < 2; attempt++) {
      coordinator = createCoordinator(conf, 4);
      coordinator.resetToCheckpoint(2, secondCheckpoint.get());
      coordinator.start();
      setSynchronousExecutors(coordinator);
      // Even a snapshot taken after one report must not publish half the original transaction.
      if (attempt == 0) {
        assertFalse(metaClient.reloadActiveTimeline().filterCompletedInstants().containsInstant(restoredInstant));
      }
      pending = metaClient.reloadActiveTimeline().filterPendingExcludingCompaction();
      for (int task = 0; task < stores.length; task++) {
        stores[task].rollBackToLastSuccessCheckpoint();
        for (WriteMetadataEvent event : new WriterMetadataState(stores[task]).restore(pending)) {
          coordinator.handleEventFromOperator(task, event);
        }
      }
      coordinator.notifyCheckpointComplete(3);
      HoodieTimeline completed = metaClient.reloadActiveTimeline().filterCompletedInstants();
      assertTrue(completed.containsInstant(nextInstant));
      assertTrue(completed.containsInstant(restoredInstant), "The first batch must survive a second restart before its deferred commit");
      assertEquals(2, completed.countInstants());
      assertBatch(completed, restoredInstant, Set.of("par1", "par2"));
      assertBatch(completed, nextInstant, Set.of("new0", "new1", "new2", "new3"));
      assertNull(((MockOperatorCoordinatorContext) coordinator.getContext()).getJobFailureReason());
      if (attempt == 0) {
        coordinator.close();
      }
    }
  }

  private void assertBatch(HoodieTimeline timeline, String instant, Set<String> partitions) throws IOException {
    HoodieCommitMetadata metadata = timeline.readCommitMetadata(INSTANT_GENERATOR.createNewInstant(
        HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, instant));
    assertEquals(partitions, metadata.getPartitionToWriteStats().keySet());
    for (String partition : partitions) {
      assertEquals(1, metadata.getWriteStats(partition).size());
      assertEquals(1, metadata.getWriteStats(partition).get(0).getNumWrites());
    }
  }

  private String restoreFirstCheckpointAfterScaleUp(Configuration conf) throws Exception {
    resetToMergeOnRead(conf);
    String restoredInstant = requestInstantTime(-1);
    CompletableFuture<byte[]> firstCheckpoint = new CompletableFuture<>();
    // The first coordinator snapshot precedes the writer snapshots, so only writer state has this batch.
    coordinator.checkpointCoordinator(1, firstCheckpoint);
    coordinator.close();

    coordinator = createCoordinator(conf, 4);
    coordinator.resetToCheckpoint(1, firstCheckpoint.get());
    coordinator.start();
    setSynchronousExecutors(coordinator);
    return restoredInstant;
  }

  private void sendCheckpointEvents(long checkpointId, String instant, int parallelism) {
    for (int task = 0; task < parallelism; task++) {
      coordinator.handleEventFromOperator(task,
          createOperatorEvent(task, checkpointId, instant, "new" + task, false, true, 0.1));
    }
    assertNull(((MockOperatorCoordinatorContext) coordinator.getContext()).getJobFailureReason());
  }

  @Test
  public void testEventReset() throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    resetToMergeOnRead(conf);
    CompletableFuture<byte[]> future = new CompletableFuture<>();
    coordinator.checkpointCoordinator(1, future);
    String instant = requestInstantTime(0);
    OperatorEvent event1 = WriteMetadataEvent.builder()
        .taskID(0)
        .checkpointId(0)
        .instantTime(instant)
        .writeStatus(Collections.emptyList())
        .build();
    coordinator.handleEventFromOperator(0, event1);
    coordinator.subtaskFailed(0, null);
    assertNotNull(dataEvents(coordinator.getPendingTransaction())[0], "Events should not be cleared by subTask failure");

    OperatorEvent event2 = createOperatorEvent(0, 0, instant, "par1", false, false, 0.1);
    coordinator.handleEventFromOperator(0, event2);
    coordinator.subtaskFailed(0, null);
    assertNotNull(dataEvents(coordinator.getPendingTransaction())[0], "Events should not be cleared by subTask failure");

    OperatorEvent event3 = createOperatorEvent(0, 0, instant, "par1", false, false, 0.1);
    coordinator.handleEventFromOperator(0, event3);
    assertThat("Multiple events of same instant should be merged",
        dataEvents(coordinator.getPendingTransaction())[0].getWriteStatuses().size(), is(1));

    long nextCkpId = 1;
    String instant2 = requestInstantTime(nextCkpId);
    OperatorEvent event4 = createOperatorEvent(0, nextCkpId, instant2, "par1", false, false, 0.1);
    coordinator.handleEventFromOperator(0, event4);
    assertThat("First instant is not committed yet, new event should not override the old event",
        dataEvents(coordinator.getPendingTransaction(0))[0].getWriteStatuses().size(), is(1));
    assertThat("Second instant should have one newly added write status",
        dataEvents(coordinator.getPendingTransaction(1))[0].getWriteStatuses().size(), is(1));
  }

  @Test
  void testBoundedDataAndIndexReportsIncludeEachFlushOnce() throws Exception {
    coordinator.close();
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    enableStreamingIndexWrite(conf, 1);
    coordinator = startCoordinator(conf, 1);
    String instant = requestInstantTime(-1);

    WriteMetadataEvent early = createOperatorEvent(0, instant, "par1", true, 0.1);
    early.setLastBatch(false);
    coordinator.handleEventFromOperator(0, early);
    WriteMetadataEvent data = createOperatorEvent(0, instant, "par2", true, 0.1);
    data.setEndInput(true);
    coordinator.handleEventFromOperator(0, data);
    assertNull(TestUtils.getLastCompleteInstant(tempFile.getAbsolutePath()));
    assertEquals(2, coordinator.getPendingTransaction(-1).collectDataWriteStatuses().size());

    WriteMetadataEvent index = createOperatorEvent(0, -1, instant, "record_index", false, true, 0.1, true);
    index.setEndInput(true);
    coordinator.handleEventFromOperator(0, index);
    assertEquals(instant, TestUtils.getLastCompleteInstant(tempFile.getAbsolutePath()));
    assertCommitted(conf, instant);
    assertIndexCommitted(conf, instant, "index-0");
  }

  @Test
  void testBoundedCommitWithIgnoredWriteError() throws Exception {
    coordinator.close();
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    conf.set(FlinkOptions.IGNORE_FAILED, true);
    coordinator = startCoordinator(conf, 1);
    String instant = requestInstantTime(-1);
    WriteMetadataEvent event = createOperatorEvent(0, instant, "par1", false, 0.1);
    event.setEndInput(true);
    event.getWriteStatuses().get(0).markFailure("key", "par1", new NoSuchFileException("file"));

    // A bounded commit can consume the serialized operator event without taking a checkpoint.
    WriteMetadataEvent received = new SerializedValue<>(event).deserializeValue(getClass().getClassLoader());
    coordinator.handleEventFromOperator(0, received);
    assertNull(((MockOperatorCoordinatorContext) coordinator.getContext()).getJobFailureReason());
    assertEquals(instant, TestUtils.getLastCompleteInstant(tempFile.getAbsolutePath()));
  }

  @Test
  void testEndInputCommitsItsOwnCompleteBuffer() throws Exception {
    resetToMergeOnRead(TestConfigurations.getDefaultConf(tempFile.getAbsolutePath()));
    String first = requestInstantTime(-1);
    sendCheckpointEvents(-1, first, 2);
    String last = requestInstantTime(1);
    for (int task = 0; task < 2; task++) {
      WriteMetadataEvent event = createOperatorEvent(task, 1, last, "par" + task, false, true, 0.1);
      event.setEndInput(true);
      coordinator.handleEventFromOperator(task, event);
    }
    assertEquals(last, TestUtils.getLastCompleteInstant(tempFile.getAbsolutePath()));
    assertNotNull(coordinator.getPendingTransaction(-1));
    coordinator.notifyCheckpointComplete(1);
    assertNull(coordinator.getPendingTransaction(-1));
    assertEquals(2, TestUtils.getCompletedInstantCount(tempFile.getAbsolutePath(), HoodieTimeline.DELTA_COMMIT_ACTION));
  }

  @Test
  void testCompletedCheckpointSubsumesAbortedCheckpoint() throws Exception {
    resetToMergeOnRead(TestConfigurations.getDefaultConf(tempFile.getAbsolutePath()));
    String first = requestInstantTime(-1);
    sendCheckpointEvents(-1, first, 2);
    coordinator.notifyCheckpointAborted(1);
    assertNotNull(coordinator.getPendingTransaction(-1));
    assertNull(TestUtils.getLastCompleteInstant(tempFile.getAbsolutePath()));

    String second = requestInstantTime(1);
    sendCheckpointEvents(1, second, 2);
    coordinator.notifyCheckpointComplete(2);
    assertNull(coordinator.getPendingTransaction(-1));
    assertNull(coordinator.getPendingTransaction(1));
    assertEquals(second, TestUtils.getLastCompleteInstant(tempFile.getAbsolutePath()));
    assertEquals(2, TestUtils.getCompletedInstantCount(tempFile.getAbsolutePath(), HoodieTimeline.DELTA_COMMIT_ACTION));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testPartialCheckpointAbortDoesNotBlockLaterCommits(boolean endInput) throws Exception {
    resetToMergeOnRead(TestConfigurations.getDefaultConf(tempFile.getAbsolutePath()));
    String first = requestInstantTime(-1);
    // Only task 0 snapshots checkpoint 1. Task 1 never sees that barrier.
    coordinator.handleEventFromOperator(0, createOperatorEvent(0, -1, first, "a", false, true, 0.1));
    coordinator.notifyCheckpointAborted(1);
    // The next successful snapshot uses different previous IDs, then both advance to 2.
    coordinator.checkpointCoordinator(2, new CompletableFuture<>());
    String second = requestInstantTime(1);
    WriteMetadataEvent task0 = createOperatorEvent(0, 1, second, "a", false, true, 0.1);
    WriteMetadataEvent task1 = createOperatorEvent(1, -1, first, "b", false, true, 0.1);
    task0.setEndInput(endInput);
    task1.setEndInput(endInput);
    coordinator.handleEventFromOperator(0, task0);
    coordinator.handleEventFromOperator(1, task1);
    coordinator.notifyCheckpointComplete(2);
    assertNull(coordinator.getPendingTransaction(-1));
    assertNull(coordinator.getPendingTransaction(1));
    assertEquals(second, TestUtils.getLastCompleteInstant(tempFile.getAbsolutePath()));
    assertEquals(2, TestUtils.getCompletedInstantCount(tempFile.getAbsolutePath(), HoodieTimeline.DELTA_COMMIT_ACTION));
    if (endInput) {
      return;
    }

    String third = requestInstantTime(2);
    sendCheckpointEvents(2, third, 2);
    coordinator.notifyCheckpointComplete(3);
    assertNull(coordinator.getPendingTransaction(2));
    assertEquals(third, TestUtils.getLastCompleteInstant(tempFile.getAbsolutePath()));
    assertEquals(3, TestUtils.getCompletedInstantCount(tempFile.getAbsolutePath(), HoodieTimeline.DELTA_COMMIT_ACTION));
  }

  @Test
  public void testCheckpointCompleteWithPartialEvents() throws Exception {
    // reset
    reset();
    // override the default configuration
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    conf.setString(HoodieWriteConfig.ALLOW_EMPTY_COMMIT.key(), "false");

    OperatorCoordinator.Context context = new MockOperatorCoordinatorContext(new OperatorID(), 2);
    coordinator = startCoordinator(conf, 2);

    final CompletableFuture<byte[]> future = new CompletableFuture<>();
    coordinator.checkpointCoordinator(1, future);
    String instant = requestInstantTime(coordinator, 0);
    OperatorEvent event = WriteMetadataEvent.builder()
        .taskID(0)
        .checkpointId(0)
        .instantTime(instant)
        .writeStatus(Collections.emptyList())
        .build();
    coordinator.handleEventFromOperator(0, event);

    assertDoesNotThrow(() -> coordinator.notifyCheckpointComplete(1),
        "Returns early for empty write results");
    String lastCompleted = TestUtils.getLastCompleteInstant(tempFile.getAbsolutePath());
    assertNull(lastCompleted, "Returns early for empty write results");
    assertNull(coordinator.getPendingTransaction());
  }

  @Test
  public void testRecommitWithPartialUncommittedEvents() {
    final CompletableFuture<byte[]> future = new CompletableFuture<>();
    coordinator.checkpointCoordinator(1, future);
    String lastCompleted = TestUtils.getLastCompleteInstant(tempFile.getAbsolutePath());
    assertNull(lastCompleted, "Returns early for empty write results");
    String instant = requestInstantTime(-1);
    WriteMetadataEvent event1 = createOperatorEvent(0, instant, "par1", false, 0.2);
    event1.setBootstrap(true);
    WriteMetadataEvent event2 = createOperatorEvent(1, instant, "par1", false, 0.2);
    coordinator.handleEventFromOperator(1, event2);
    coordinator.handleEventFromOperator(0, event1);
    lastCompleted = TestUtils.getLastCompleteInstant(tempFile.getAbsolutePath());
    assertNull(lastCompleted, "Should not trigger the partial bootstrap commit");
    coordinator.notifyCheckpointComplete(1);
    lastCompleted = TestUtils.getLastCompleteInstant(tempFile.getAbsolutePath());
    assertThat("Recommits the instant with partial uncommitted events", lastCompleted, is(instant));
  }

  @ParameterizedTest
  @ValueSource(strings = {"COPY_ON_WRITE", "MERGE_ON_READ"})
  void testLateBootstrapAfterNormalCommit(String tableType) throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    conf.set(FlinkOptions.TABLE_TYPE, tableType);
    conf.set(FlinkOptions.WRITE_COMMIT_ACK_TIMEOUT, 1_000L);
    coordinator.close();
    reset();
    coordinator = startCoordinator(conf, 2);
    String instant = requestInstantTime(41);
    coordinator.handleEventFromOperator(0, createOperatorEvent(0, 41, instant, "par1", false, true, 0.1));
    coordinator.handleEventFromOperator(1, createOperatorEvent(1, 41, instant, "par2", false, true, 0.1));

    // The restored writer observes a pending instant, but its event is handled after the normal commit.
    WriteMetadataEvent delayed = createBootstrapEvent(0, 41, instant, "par1");
    coordinator.notifyCheckpointComplete(42);
    assertEquals(instant, TestUtils.getLastCompleteInstant(tempFile.getAbsolutePath()));
    assertNull(coordinator.getPendingTransaction(41));
    coordinator.handleEventFromOperator(0, delayed);
    assertNull(coordinator.getPendingTransaction(41), "A late bootstrap must not recreate a normally committed buffer");

    // COW instant creation must not block on a buffer recreated by the late event.
    String nextInstant = requestInstantTime(42);
    coordinator.handleEventFromOperator(0, createOperatorEvent(0, 42, nextInstant, "par1", false, true, 0.1));
    coordinator.handleEventFromOperator(1, createOperatorEvent(1, 42, nextInstant, "par2", false, true, 0.1));
    coordinator.notifyCheckpointComplete(43);
    assertEquals(nextInstant, TestUtils.getLastCompleteInstant(tempFile.getAbsolutePath()));
    assertNull(((MockOperatorCoordinatorContext) coordinator.getContext()).getJobFailureReason());
  }

  @Test
  void testIndexRecoveryRecommitsBootstrapReportsAfterGlobalReset() throws Exception {
    coordinator.close();
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    enableStreamingIndexWrite(conf, 1);
    coordinator = startCoordinator(conf, 1);
    CompletableFuture<byte[]> checkpoint = new CompletableFuture<>();
    coordinator.checkpointCoordinator(1, checkpoint);
    String instant = requestInstantTime(-1);
    coordinator.close();

    // Recover with one extra data writer. Only the original writers have metadata to replay.
    coordinator = createCoordinator(conf, 2);
    coordinator.resetToCheckpoint(1, checkpoint.get());
    coordinator.start();
    setSynchronousExecutors(coordinator);
    coordinator.resetToCheckpoint(1, checkpoint.get());
    coordinator.handleEventFromOperator(0, createBootstrapEvent(0, -1, instant, "par1"));
    coordinator.handleEventFromOperator(0, createOperatorEvent(0, -1, instant, "record_index", true, true, 0.1, true));
    assertFalse(coordinator.getPendingTransaction(-1).hasAllBootstrapEvents());

    // A regional reset to the same checkpoint must publish these reports before index readers start.
    coordinator.subtaskReset(0, 1);
    assertEquals(instant, TestUtils.getLastCompleteInstant(tempFile.getAbsolutePath()));
    assertNull(coordinator.getPendingTransaction(-1));
    assertIndexCommitted(conf, instant, "index-0");
  }

  @Test
  void testDuplicateBootstrapEvents() {
    String instant = requestInstantTime(-1);
    WriteMetadataEvent partial = createOperatorEvent(0, -1, instant, "par1", false, false, 0.1);
    partial.setLastBatch(false);
    coordinator.handleEventFromOperator(0, partial);
    WriteMetadataEvent first = createBootstrapEvent(0, -1, instant, "par1");
    coordinator.handleEventFromOperator(0, first);
    assertSame(first, dataEvents(coordinator.getPendingTransaction(-1))[0],
        "Recovery must replace an incomplete ordinary event");
    coordinator.handleEventFromOperator(0, createBootstrapEvent(0, -1, instant, "par1"));
    assertSame(first, dataEvents(coordinator.getPendingTransaction(-1))[0],
        "A retry must preserve the existing bootstrap event");
    assertEquals(1, coordinator.getPendingTransaction(-1).collectDataWriteStatuses().size(),
        "A retry must not accumulate write statuses");
    assertNull(TestUtils.getLastCompleteInstant(tempFile.getAbsolutePath()));

    // The other task's first delivery was lost; its retry completes the recovered batch.
    coordinator.handleEventFromOperator(1, createBootstrapEvent(1, -1, instant, "par2"));
    assertEquals(instant, TestUtils.getLastCompleteInstant(tempFile.getAbsolutePath()));
    assertNull(coordinator.getPendingTransaction(-1));
    coordinator.handleEventFromOperator(0, first);
    assertNull(coordinator.getPendingTransaction(-1), "A late retry must not recreate a committed buffer");

    String nextInstant = requestInstantTime(1);
    coordinator.handleEventFromOperator(0, createBootstrapEvent(0, 1, nextInstant, "par1"));
    coordinator.handleEventFromOperator(1, createBootstrapEvent(1, 1, nextInstant, "par2"));
    assertEquals(nextInstant, TestUtils.getLastCompleteInstant(tempFile.getAbsolutePath()));
    coordinator.handleEventFromOperator(0, first);
    assertNull(coordinator.getPendingTransaction(-1), "Older retries must remain ignored after a newer checkpoint");
  }

  @Test
  void testBootstrapDeduplicationSeparatesDataAndIndexWriters() throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    enableStreamingIndexWrite(conf, 2);
    coordinator.close();
    coordinator = startCoordinator(conf, 2);
    String instant = requestInstantTime(-1);
    WriteMetadataEvent dataEvent = createBootstrapEvent(0, -1, instant, "par1");
    WriteMetadataEvent indexEvent = createOperatorEvent(0, -1, instant, "record_index", true, true, 0.1, true);
    coordinator.handleEventFromOperator(0, dataEvent);
    coordinator.handleEventFromOperator(0, indexEvent);
    PendingTransaction transaction = coordinator.getPendingTransaction(-1);
    assertEquals(dataEvent, dataEvents(transaction)[0]);
    assertEquals(indexEvent, indexEvents(transaction)[0]);
    coordinator.handleEventFromOperator(0, createOperatorEvent(0, -1, instant, "record_index", true, true, 0.1, true));
    assertSame(indexEvent, indexEvents(transaction)[0], "An index retry must preserve the existing bootstrap event");
    assertEquals(1, transaction.collectIndexWriteStatuses().size(), "An index retry must not accumulate write statuses");
    assertEquals(dataEvent, dataEvents(transaction)[0], "An index retry must not replace the data writer's slot");
    assertFalse(transaction.hasAllBootstrapEvents());
  }

  @ParameterizedTest
  @ValueSource(strings = {"GLOBAL_RECORD_LEVEL_INDEX", "RECORD_LEVEL_INDEX"})
  public void testRecordLevelIndexFlag(String indexType) throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(new File(tempFile, indexType).getAbsolutePath());
    conf.set(FlinkOptions.INDEX_TYPE, indexType);
    conf.set(FlinkOptions.INDEX_WRITE_TASKS, 1);

    try (StreamWriteOperatorCoordinator coordinator = startCoordinator(conf, 1)) {
      assertTrue(getRecordLevelIndexFlag(coordinator));
    }
  }

  @Test
  public void testStopHeartbeatForUncommittedEventWithLazyCleanPolicy() throws Exception {
    // reset
    reset();
    // override the default configuration
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    conf.setString(HoodieCleanConfig.FAILED_WRITES_CLEANER_POLICY.key(), HoodieFailedWritesCleaningPolicy.LAZY.name());
    coordinator = startCoordinator(conf, 1);

    assertTrue(coordinator.getWriteClient().getConfig().getFailedWritesCleanPolicy().isLazy());

    // start one instant and not commit it
    requestInstantTime(0);
    String instant = coordinator.getInstant();
    HoodieHeartbeatClient heartbeatClient = coordinator.getWriteClient().getHeartbeatClient();
    assertNotNull(heartbeatClient.getHeartbeat(instant), "Heartbeat is missing");

    String basePath = tempFile.getAbsolutePath();
    HoodieStorage storage =
        coordinator.getWriteClient().getHoodieTable().getStorage();

    assertTrue(HoodieHeartbeatClient.heartbeatExists(storage, basePath, instant),
        "Heartbeat is existed");

    // send bootstrap event to stop the heartbeat for this instant
    WriteMetadataEvent event1 = createBootstrapEvent(0, 0, instant, "par1");
    coordinator.handleEventFromOperator(0, event1);

    assertFalse(HoodieHeartbeatClient.heartbeatExists(storage, basePath, instant),
        "Heartbeat is stopped and cleared");
  }

  @Test
  public void testRecommitWithLazyFailedWritesCleanPolicy() {
    coordinator.getWriteClient().getConfig().setValue(HoodieCleanConfig.FAILED_WRITES_CLEANER_POLICY, HoodieFailedWritesCleaningPolicy.LAZY.name());
    assertTrue(coordinator.getWriteClient().getConfig().getFailedWritesCleanPolicy().isLazy());
    final CompletableFuture<byte[]> future = new CompletableFuture<>();
    coordinator.checkpointCoordinator(1, future);
    String instant = requestInstantTime(0);
    WriteMetadataEvent event1 = createOperatorEvent(0, 0, instant, "par1", true, false, 0.2);
    WriteMetadataEvent event2 = createOperatorEvent(1, 0, instant, "par2", true, false, 0.3);
    coordinator.handleEventFromOperator(0, event1);
    coordinator.handleEventFromOperator(1, event2);
    assertThat("Recommits the instant with lazy failed writes clean policy", TestUtils.getLastCompleteInstant(tempFile.getAbsolutePath()), is(instant));
  }

  @Test
  void testEmptyCheckpointStillChecksTimeBasedCompactionOnce() throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    conf.set(FlinkOptions.COMPACTION_SCHEDULE_ENABLED, true);
    conf.set(FlinkOptions.COMPACTION_TRIGGER_STRATEGY, FlinkOptions.TIME_ELAPSED);
    resetToMergeOnRead(conf);
    HoodieFlinkWriteClient client = Mockito.spy(coordinator.getWriteClient());
    Mockito.doReturn(Option.empty()).when(client).scheduleCompaction(Mockito.any());
    setWriteClient(client);

    coordinator.notifyCheckpointComplete(1);
    Mockito.verify(client).scheduleCompaction(Option.empty());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testHiveSyncRunsOncePerNonEmptyCheckpoint(boolean separateNotifications) throws Exception {
    File table = new File(tempFile, "checkpoint-services");
    Configuration conf = TestConfigurations.getDefaultConf(table.getAbsolutePath());
    conf.set(FlinkOptions.TABLE_TYPE, HoodieTableType.MERGE_ON_READ.name());
    conf.set(FlinkOptions.HIVE_SYNC_ENABLED, true);
    StreamWriteOperatorCoordinator writer = Mockito.spy(createCoordinator(conf, 1));
    Mockito.doNothing().when(writer).doSyncHive();
    try (StreamWriteOperatorCoordinator ignored = writer) {
      writer.start();
      setSynchronousExecutors(writer);
      for (long id = 0; id < 2; id++) {
        String instant = requestInstantTime(writer, id);
        writer.handleEventFromOperator(0, createOperatorEvent(0, id, instant, "par1", false, true, 0.1));
      }
      if (separateNotifications) {
        writer.notifyCheckpointComplete(1);
      }
      writer.notifyCheckpointComplete(2);
      assertEquals(2, TestUtils.getCompletedInstantCount(table.getAbsolutePath(), HoodieTimeline.DELTA_COMMIT_ACTION));
      writer.notifyCheckpointComplete(3);
    }
    // Closing the coordinator drains the asynchronous Hive sync executor before verification.
    Mockito.verify(writer, Mockito.times(separateNotifications ? 2 : 1)).doSyncHive();
  }

  @Test
  public void testHiveSyncInvoked() throws Exception {
    // reset
    reset();
    // override the default configuration
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    conf.set(FlinkOptions.HIVE_SYNC_ENABLED, true);
    coordinator = startCoordinator(conf, 1);

    String instant = mockWriteWithMetadata(0);
    assertNotEquals("", instant);

    // never throw for hive synchronization now
    assertDoesNotThrow(() -> coordinator.notifyCheckpointComplete(1));
  }

  @Test
  void testHiveSyncMetricsNotRegisteredWhenHiveSyncDisabled() throws Exception {
    coordinator.close();
    CapturingCoordinatorMetricGroup metricGroup = new CapturingCoordinatorMetricGroup();
    coordinator = startCoordinator(TestConfigurations.getDefaultConf(tempFile.getAbsolutePath()), metricGroup);

    assertTrue(metricGroup.counters.isEmpty());
    assertTrue(metricGroup.histograms.isEmpty());
    assertTrue(metricGroup.gauges.isEmpty());
  }

  @Test
  void testHiveSyncBreakdownMetricsNotRegisteredUnlessDetailedMetricsEnabled() throws Exception {
    coordinator.close();
    CapturingCoordinatorMetricGroup metricGroup = new CapturingCoordinatorMetricGroup();
    coordinator = startCoordinator(getUnreachableMetastoreConf(), metricGroup);

    assertThrows(HoodieHiveSyncException.class, () -> coordinator.doSyncHive());

    assertEquals(1, metricGroup.counters.get("hiveSyncFailureCount").getCount(),
        "A failed sync is counted whether or not the detailed metrics are enabled");
    assertNotNull(metricGroup.counters.get("hiveSyncSuccessCount"));
    assertNotNull(metricGroup.histograms.get("hiveSyncDurationMs"));
    assertNotNull(metricGroup.gauges.get("hiveSyncLastSuccessTimeMs"));
    assertNull(metricGroup.histograms.get("hiveSyncInitDurationMs"));
    assertNull(metricGroup.histograms.get("hiveSyncSchemaReadDurationMs"));
    assertNull(metricGroup.histograms.get("hiveSyncPartitionScanDurationMs"));
    assertNull(metricGroup.histograms.get("hiveSyncRemainingDurationMs"));
    assertNull(metricGroup.counters.get("hiveSyncPartitionsAddedCount"));
    assertNull(metricGroup.counters.get("hiveSyncSchemaEvolvedCount"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"", "properties."})
  void testHiveSyncFailureUpdatesMetrics(String keyPrefix) throws Exception {
    coordinator.close();
    Configuration conf = getUnreachableMetastoreConf();
    conf.setString(keyPrefix + HiveSyncConfigHolder.HIVE_SYNC_DETAILED_METRICS_ENABLED.key(), "true");
    CapturingCoordinatorMetricGroup metricGroup = new CapturingCoordinatorMetricGroup();
    coordinator = startCoordinator(conf, metricGroup);

    assertEquals(0L, metricGroup.gauges.get("hiveSyncLastSuccessTimeMs").getValue());

    assertThrows(HoodieHiveSyncException.class, () -> coordinator.doSyncHive());
    assertThrows(HoodieHiveSyncException.class, () -> coordinator.doSyncHive());

    assertEquals(0, metricGroup.counters.get("hiveSyncSuccessCount").getCount());
    assertEquals(2, metricGroup.counters.get("hiveSyncFailureCount").getCount());
    assertEquals(2, metricGroup.histograms.get("hiveSyncDurationMs").getCount());
    assertEquals(0L, metricGroup.gauges.get("hiveSyncLastSuccessTimeMs").getValue());
    assertEquals(2, metricGroup.histograms.get("hiveSyncInitDurationMs").getCount(),
        "The time spent failing to build the sync tool is init time");
    assertEquals(0, metricGroup.histograms.get("hiveSyncRemainingDurationMs").getCount());
  }

  @Test
  void testHiveSyncWithIgnoredClientFailureCountsAsFailure() throws Exception {
    coordinator.close();
    Configuration conf = getUnreachableMetastoreConf();
    conf.set(FlinkOptions.HIVE_SYNC_IGNORE_EXCEPTIONS, true);
    conf.setString(HiveSyncConfigHolder.HIVE_SYNC_DETAILED_METRICS_ENABLED.key(), "true");
    CapturingCoordinatorMetricGroup metricGroup = new CapturingCoordinatorMetricGroup();
    coordinator = startCoordinator(conf, metricGroup);

    assertDoesNotThrow(() -> coordinator.doSyncHive());

    assertEquals(0, metricGroup.counters.get("hiveSyncSuccessCount").getCount());
    assertEquals(1, metricGroup.counters.get("hiveSyncFailureCount").getCount());
    assertEquals(1, metricGroup.histograms.get("hiveSyncDurationMs").getCount());
    assertEquals(0L, metricGroup.gauges.get("hiveSyncLastSuccessTimeMs").getValue());
    assertEquals(1, metricGroup.histograms.get("hiveSyncInitDurationMs").getCount(),
        "The time spent failing to connect is init time");
    assertEquals(0, metricGroup.histograms.get("hiveSyncRemainingDurationMs").getCount(),
        "A sync that never ran records no remaining time");
  }

  @Test
  void testHiveSyncMetricsReportSyncsAfterCoordinatorRestart() throws Exception {
    coordinator.close();
    Configuration conf = getUnreachableMetastoreConf();
    SharedCoordinatorMetricGroup metricGroup = new SharedCoordinatorMetricGroup(new JobID().toString(), new OperatorID().toString());
    coordinator = startCoordinator(conf, metricGroup);
    assertThrows(HoodieHiveSyncException.class, () -> coordinator.doSyncHive());
    coordinator.close();

    // a restart that rebuilds the execution graph creates a new coordinator on the same metric group
    coordinator = startCoordinator(conf, metricGroup.newView());
    assertThrows(HoodieHiveSyncException.class, () -> coordinator.doSyncHive());

    assertEquals(2, metricGroup.getCounter("hiveSyncFailureCount").getCount());
    assertEquals(2, metricGroup.getHistogram("hiveSyncDurationMs").getCount());
  }

  private Configuration getUnreachableMetastoreConf() {
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    conf.set(FlinkOptions.HIVE_SYNC_ENABLED, true);
    // nothing listens on port 1, so creating the metastore client fails on its only attempt
    conf.set(FlinkOptions.HIVE_SYNC_METASTORE_URIS, "thrift://localhost:1");
    conf.setString(HadoopConfigurations.HADOOP_PREFIX + "hive.metastore.connect.retries", "0");
    return conf;
  }

  @Test
  void testSyncMetadataTable() throws Exception {
    // reset
    reset();
    // override the default configuration
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    int metadataCompactionDeltaCommits = 5;
    conf.set(FlinkOptions.METADATA_ENABLED, true);
    conf.set(FlinkOptions.METADATA_COMPACTION_DELTA_COMMITS, metadataCompactionDeltaCommits);
    coordinator = startCoordinator(conf, 1);

    String instant = coordinator.getInstant();
    assertEquals("", instant);

    final String metadataTableBasePath = HoodieTableMetadata.getMetadataTableBasePath(tempFile.getAbsolutePath());
    HoodieTableMetaClient metadataTableMetaClient = HoodieTestUtils.createMetaClient(new HadoopStorageConfiguration(HadoopConfigurations.getHadoopConf(conf)), metadataTableBasePath);
    assertTrue(metadataTableMetaClient.getTableConfig().isLSMTreeStorageLayout());
    assertTrue(FSUtils.getAllDataFilesInPartition(
        metadataTableMetaClient.getStorage(),
        new StoragePath(metadataTableBasePath, MetadataPartitionType.FILES.getPartitionPath())).stream()
        .anyMatch(pathInfo -> FSUtils.isNativeLogFile(pathInfo.getPath().getName())));
    HoodieTimeline completedTimeline = metadataTableMetaClient.getActiveTimeline().filterCompletedInstants();
    HoodieTableMetaClient dataTableMetaClient =
        HoodieTestUtils.createMetaClient(new HadoopStorageConfiguration(HadoopConfigurations.getHadoopConf(conf)), new Path(metadataTableBasePath).getParent().getParent().toString());
    int metadataPartitions = dataTableMetaClient.getTableConfig().getMetadataPartitions().size();
    assertThat("Instants needed to sync to metadata table do not match", completedTimeline.countInstants(), is(metadataPartitions));
    assertThat(completedTimeline.lastInstant().get().requestedTime(), startsWith(HoodieTableMetadata.SOLO_COMMIT_TIMESTAMP));

    // test metadata table compaction
    // write few more commits until compaction
    int numCommits;
    int ckp = 0;
    for (numCommits = metadataPartitions; numCommits < metadataCompactionDeltaCommits; numCommits++) {
      instant = mockWriteWithMetadata(ckp++);
      metadataTableMetaClient.reloadActiveTimeline();
      completedTimeline = metadataTableMetaClient.getActiveTimeline().filterCompletedInstants();
      assertThat("One instant need to sync to metadata table", completedTimeline.countInstants(), is(numCommits + 1));
      assertThat(completedTimeline.lastInstant().get().requestedTime(), is(instant));
    }
    assertLsmMetadataTableReads(conf, dataTableMetaClient);

    // the 5th commit triggers the compaction
    mockWriteWithMetadata(ckp++);
    metadataTableMetaClient.reloadActiveTimeline();
    completedTimeline = metadataTableMetaClient.reloadActiveTimeline().filterCompletedAndCompactionInstants();
    assertThat("One instant need to sync to metadata table", completedTimeline.countInstants(), is(numCommits + 2));
    assertThat(completedTimeline.nthFromLastInstant(0).get().getAction(), is(HoodieTimeline.COMMIT_ACTION));
    // write another 2 commits
    for (int i = 7; i < 8; i++) {
      instant = mockWriteWithMetadata(ckp++);
      metadataTableMetaClient.reloadActiveTimeline();
      completedTimeline = metadataTableMetaClient.getActiveTimeline().filterCompletedInstants();
      assertThat("One instant need to sync to metadata table", completedTimeline.countInstants(), is(i + 1));
      assertThat(completedTimeline.lastInstant().get().requestedTime(), is(instant));
    }

    // write another commit to trigger clean
    instant = mockWriteWithMetadata(ckp++);
    metadataTableMetaClient.reloadActiveTimeline();
    completedTimeline = metadataTableMetaClient.getActiveTimeline().filterCompletedAndCompactionInstants();
    assertThat("One instant need to sync to metadata table", completedTimeline.countInstants(), is(9));

    // write three more commits
    mockWriteWithMetadata(ckp++);
    mockWriteWithMetadata(ckp++);
    mockWriteWithMetadata(ckp++);
    // write another commit to trigger compaction
    mockWriteWithMetadata(ckp++);
    metadataTableMetaClient.reloadActiveTimeline();
    completedTimeline = metadataTableMetaClient.getActiveTimeline().filterCompletedAndCompactionInstants();
    assertThat("One instant need to sync to metadata table", completedTimeline.countInstants(), is(14));
    HoodieInstant compactionInstant = completedTimeline.nthFromLastInstant(1).get();
    assertThat(compactionInstant.getAction(), is(HoodieTimeline.COMMIT_ACTION));

    // remove the last compaction completed file and write another commit
    TestUtils.deleteInstantFile(metadataTableMetaClient, compactionInstant);
    assertTrue(metadataTableMetaClient.reloadActiveTimeline().filterPendingCompactionTimeline().containsInstant(compactionInstant.requestedTime()));
    mockWriteWithMetadata(ckp++);
    metadataTableMetaClient.reloadActiveTimeline();
    completedTimeline = metadataTableMetaClient.getActiveTimeline().filterCompletedAndCompactionInstants();
    assertThat("The pending compaction should be recommitted",
        completedTimeline.nthFromLastInstant(3).get(), is(compactionInstant));
  }

  @Test
  void testSkipInlineMetadataTableServices() throws Exception {
    coordinator.close();
    reset();
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    int metadataCompactionDeltaCommits = 5;
    conf.set(FlinkOptions.METADATA_ENABLED, true);
    conf.set(FlinkOptions.METADATA_COMPACTION_DELTA_COMMITS, metadataCompactionDeltaCommits);
    conf.setString(HoodieMetadataConfig.INLINE_TABLE_SERVICES_ENABLED.key(), "false");
    coordinator = startCoordinator(conf, 1);

    final String metadataTableBasePath = HoodieTableMetadata.getMetadataTableBasePath(tempFile.getAbsolutePath());
    HoodieTableMetaClient metadataTableMetaClient = HoodieTestUtils.createMetaClient(
        new HadoopStorageConfiguration(HadoopConfigurations.getHadoopConf(conf)), metadataTableBasePath);
    List<HoodieInstant> before = metadataTableMetaClient.getActiveTimeline().getInstants();

    // Commits past the compaction threshold only add their own deltacommits: no clean, compaction or archival.
    List<String> instants = new ArrayList<>();
    for (int ckp = 0; ckp <= metadataCompactionDeltaCommits; ckp++) {
      instants.add(mockWriteWithMetadata(ckp));
    }
    List<HoodieInstant> afterWrites = metadataTableMetaClient.reloadActiveTimeline().getInstants();
    assertTrue(afterWrites.containsAll(before), "nothing should have been archived");
    List<HoodieInstant> added = afterWrites.stream().filter(i -> !before.contains(i)).collect(Collectors.toList());
    assertTrue(added.stream().allMatch(i -> i.getAction().equals(HoodieTimeline.DELTA_COMMIT_ACTION)),
        "unexpected metadata instants " + added);
    assertEquals(instants, added.stream().map(HoodieInstant::requestedTime).collect(Collectors.toList()));

    // Restarting the coordinator does not run them either.
    coordinator.close();
    coordinator = startCoordinator(conf, 1);
    assertEquals(afterWrites, metadataTableMetaClient.reloadActiveTimeline().getInstants());

    // The same restart with the services enabled compacts, so the checks above cannot pass vacuously.
    coordinator.close();
    conf.setString(HoodieMetadataConfig.INLINE_TABLE_SERVICES_ENABLED.key(), "true");
    coordinator = startCoordinator(conf, 1);
    assertTrue(metadataTableMetaClient.reloadActiveTimeline().getInstants().stream()
            .anyMatch(i -> i.getAction().equals(HoodieTimeline.COMMIT_ACTION) && !afterWrites.contains(i)),
        "a compaction was due and should have run");
  }

  @Test
  void testSyncMetadataTableWithLogCompaction() throws Exception {
    // reset
    reset();
    // override the default configuration
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    conf.set(FlinkOptions.METADATA_ENABLED, true);
    conf.set(FlinkOptions.METADATA_COMPACTION_DELTA_COMMITS, 20);
    conf.setString("hoodie.metadata.log.compaction.enable", "true");
    coordinator = startCoordinator(conf, 1);

    String instant = coordinator.getInstant();
    assertEquals("", instant);

    final String metadataTableBasePath = HoodieTableMetadata.getMetadataTableBasePath(tempFile.getAbsolutePath());
    HoodieTableMetaClient metadataTableMetaClient = HoodieTestUtils.createMetaClient(new HadoopStorageConfiguration(HadoopConfigurations.getHadoopConf(conf)), metadataTableBasePath);
    HoodieTimeline completedTimeline = metadataTableMetaClient.getActiveTimeline().filterCompletedInstants();
    HoodieTableMetaClient dataTableMetaClient =
        HoodieTestUtils.createMetaClient(new HadoopStorageConfiguration(HadoopConfigurations.getHadoopConf(conf)), new Path(metadataTableBasePath).getParent().getParent().toString());
    int metadataPartitions = dataTableMetaClient.getTableConfig().getMetadataPartitions().size();
    assertThat("Instants needed to sync to metadata table do not match", completedTimeline.countInstants(), is(metadataPartitions));
    assertThat(completedTimeline.lastInstant().get().requestedTime(), startsWith(HoodieTableMetadata.SOLO_COMMIT_TIMESTAMP));

    // test metadata table log compaction
    // already 1 commit is used to initialized FILES partition in MDT
    // write another 4 commits
    int numCommits;
    int ckp = 0;
    for (numCommits = metadataPartitions; numCommits < metadataPartitions + 4; numCommits++) {
      instant = mockWriteWithMetadata(ckp++);
      metadataTableMetaClient.reloadActiveTimeline();
      completedTimeline = metadataTableMetaClient.getActiveTimeline().filterCompletedInstants();
      assertThat("One instant need to sync to metadata table", completedTimeline.countInstants(), is(numCommits + 1));
      assertThat(completedTimeline.lastInstant().get().requestedTime(), is(instant));
    }
    // the 5th commit triggers the log compaction
    mockWriteWithMetadata(ckp++);
    metadataTableMetaClient.reloadActiveTimeline();
    completedTimeline = metadataTableMetaClient.reloadActiveTimeline().filterCompletedAndCompactionInstants();
    assertThat("One instant need to sync to metadata table", completedTimeline.countInstants(), is(numCommits + 2));
    assertThat("The log compaction instant time should be new generated",
        completedTimeline.nthFromLastInstant(1).get().requestedTime(), not(instant));
    // log compaction is another delta commit
    assertThat(completedTimeline.nthFromLastInstant(1).get().getAction(), is(HoodieTimeline.DELTA_COMMIT_ACTION));
  }

  @Test
  void testSyncMetadataTableWithRollback() throws Exception {
    // reset
    reset();
    // override the default configuration
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    conf.set(FlinkOptions.METADATA_ENABLED, true);
    coordinator = startCoordinator(conf, 1);

    String instant = coordinator.getInstant();
    assertEquals("", instant);

    final String metadataTableBasePath = HoodieTableMetadata.getMetadataTableBasePath(tempFile.getAbsolutePath());
    HoodieTableMetaClient metadataTableMetaClient = HoodieTestUtils.createMetaClient(new HadoopStorageConfiguration(HadoopConfigurations.getHadoopConf(conf)), metadataTableBasePath);
    HoodieTimeline completedTimeline = metadataTableMetaClient.getActiveTimeline().filterCompletedInstants();
    HoodieTableMetaClient dataTableMetaClient =
        HoodieTestUtils.createMetaClient(new HadoopStorageConfiguration(HadoopConfigurations.getHadoopConf(conf)), new Path(metadataTableBasePath).getParent().getParent().toString());
    int metadataPartitions = dataTableMetaClient.getTableConfig().getMetadataPartitions().size();
    assertThat("Instants needed to sync to metadata table do not match", completedTimeline.countInstants(), is(metadataPartitions));
    assertThat(completedTimeline.lastInstant().get().requestedTime(), startsWith(HoodieTableMetadata.SOLO_COMMIT_TIMESTAMP));

    int ckp = 0;
    // writes a normal commit
    mockWriteWithMetadata(ckp++);
    instant = requestInstantTime(ckp++);
    // creates an inflight commit on the metadata timeline
    metadataTableMetaClient.getActiveTimeline()
        .createNewInstant(INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.REQUESTED, HoodieActiveTimeline.DELTA_COMMIT_ACTION, instant));
    metadataTableMetaClient.getActiveTimeline().transitionRequestedToInflight(HoodieActiveTimeline.DELTA_COMMIT_ACTION, instant);
    metadataTableMetaClient.reloadActiveTimeline();
    // reset the coordinator to mimic the job failover.
    coordinator = startCoordinator(conf, 1);

    // write another commit with new instant on the metadata timeline
    instant = mockWriteWithMetadata(ckp);
    metadataTableMetaClient.reloadActiveTimeline();

    completedTimeline = metadataTableMetaClient.getActiveTimeline().filterCompletedInstants();
    assertThat("One instant need to sync to metadata table", completedTimeline.countInstants(), is(metadataPartitions + 3));
    assertThat(completedTimeline.lastInstant().get().requestedTime(), is(instant));
    assertThat("The pending instant should be rolled back first",
        completedTimeline.nthFromLastInstant(1).get().getAction(), is(HoodieTimeline.ROLLBACK_ACTION));
  }

  @Test
  public void testEndInputIsTheLastEvent() throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    Logger logger = Mockito.mock(Logger.class); // avoid too many logs by executor
    NonThrownExecutor executor = NonThrownExecutor.builder(logger).waitForTasksFinish(true).build();

    try (StreamWriteOperatorCoordinator coordinator = startCoordinator(conf, 1)) {
      String instant = requestInstantTime(coordinator, 0);
      coordinator.setExecutor(executor);
      int eventCount = 20_000; // big enough to fill executor's queue
      for (int i = 0; i < eventCount; i++) {
        WriteMetadataEvent flush = createOperatorEvent(0, 0, instant, "par1", false, true, 0.1);
        flush.setLastBatch(false);
        coordinator.handleEventFromOperator(0, flush);
      }

      WriteMetadataEvent endInput = WriteMetadataEvent.builder()
          .taskID(0)
          .checkpointId(0)
          .instantTime(instant)
          .writeStatus(Collections.emptyList())
          .lastBatch(true)
          .endInput(true)
          .build();
      coordinator.handleEventFromOperator(0, endInput);
      assertNull(coordinator.getPendingTransaction(0));
      HoodieTimeline completed = StreamerUtil.createMetaClient(conf).getCommitsTimeline().filterCompletedInstants();
      HoodieInstant lastCommit = completed.lastInstant().get();
      assertEquals(instant, lastCommit.requestedTime());
      assertEquals(eventCount, completed.readCommitMetadata(lastCommit).fetchTotalRecordsWritten());
    }
  }

  @Test
  void testLockForMetadataTable() throws Exception {
    // reset
    reset();
    // override the default configuration
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    conf.set(FlinkOptions.METADATA_ENABLED, true);

    conf.setString(HoodieWriteConfig.WRITE_CONCURRENCY_MODE.key(), WriteConcurrencyMode.OPTIMISTIC_CONCURRENCY_CONTROL.name());
    conf.setString("hoodie.write.lock.client.num_retries", "1");

    coordinator = startCoordinator(conf, 1);

    String instant = coordinator.getInstant();
    assertEquals("", instant);

    final String metadataTableBasePath = HoodieTableMetadata.getMetadataTableBasePath(tempFile.getAbsolutePath());
    HoodieTableMetaClient metadataTableMetaClient = HoodieTestUtils.createMetaClient(new HadoopStorageConfiguration(HadoopConfigurations.getHadoopConf(conf)), metadataTableBasePath);
    HoodieTimeline completedTimeline = metadataTableMetaClient.getActiveTimeline().filterCompletedInstants();
    HoodieTableMetaClient dataTableMetaClient =
        HoodieTestUtils.createMetaClient(new HadoopStorageConfiguration(HadoopConfigurations.getHadoopConf(conf)), new Path(metadataTableBasePath).getParent().getParent().toString());
    int metadataPartitions = dataTableMetaClient.getTableConfig().getMetadataPartitions().size();
    assertThat("Instants needed to sync to metadata table do not match", completedTimeline.countInstants(), is(metadataPartitions));
    assertThat(completedTimeline.lastInstant().get().requestedTime(), startsWith(HoodieTableMetadata.SOLO_COMMIT_TIMESTAMP));

    instant = mockWriteWithMetadata(0);
    metadataTableMetaClient.reloadActiveTimeline();
    completedTimeline = metadataTableMetaClient.getActiveTimeline().filterCompletedInstants();
    assertThat("One instant need to sync to metadata table", completedTimeline.countInstants(), is(metadataPartitions + 1));
    assertThat(completedTimeline.lastInstant().get().requestedTime(), is(instant));
  }

  @Test
  public void testCommitOnEmptyBatch() throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    conf.setString(HoodieWriteConfig.ALLOW_EMPTY_COMMIT.key(), "true");
    try (StreamWriteOperatorCoordinator coordinator = startCoordinator(conf, 2)) {
      // Coordinator start the instant
      String instant = requestInstantTime(coordinator, -1);

      OperatorEvent event1 = WriteMetadataEvent.builder()
          .taskID(0)
          .instantTime(instant)
          .writeStatus(Collections.emptyList())
          .lastBatch(true)
          .build();
      OperatorEvent event2 = WriteMetadataEvent.builder()
          .taskID(1)
          .instantTime(instant)
          .writeStatus(Collections.emptyList())
          .lastBatch(true)
          .build();
      coordinator.handleEventFromOperator(0, event1);
      coordinator.handleEventFromOperator(1, event2);

      assertDoesNotThrow(() -> coordinator.notifyCheckpointComplete(1),
          "Commit the instant");
      String lastCompleted = TestUtils.getLastCompleteInstant(tempFile.getAbsolutePath());
      assertThat("Commits the instant with empty batch anyway", lastCompleted, is(instant));
      assertNull(coordinator.getPendingTransaction());
    }
  }

  @Test
  void testHandleInFlightInstantsRequest() throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    resetToMergeOnRead(conf);

    // Request an instant time to create an initial instant
    String instant1 = requestInstantTime(1);
    assertThat(instant1, not(is("")));

    // Add some events to the buffer to simulate ongoing processing
    OperatorEvent event1 = createOperatorEvent(0, 1, instant1, "par1", false, false, 0.1);
    coordinator.handleEventFromOperator(0, event1);

    // Request another instant time to create a second instant
    String instant2 = requestInstantTime(2);
    assertThat(instant2, not(is("")));

    // Add more events for the second instant
    OperatorEvent event2 = createOperatorEvent(1, 2, instant2, "par2", false, false, 0.2);
    coordinator.handleEventFromOperator(1, event2);

    // Call handleCoordinationRequest with InflightInstantsRequest
    CompletableFuture<CoordinationResponse> responseFuture =
        coordinator.handleCoordinationRequest(Correspondent.InflightInstantsRequest.getInstance());

    // Unwrap and verify the response
    Correspondent.InflightInstantsResponse response =
        CoordinationResponseSerDe.unwrap(responseFuture.get());

    // Check that the response contains the expected checkpoint IDs and instant times
    Map<Long, String> inflightInstants = response.getInflightInstants();
    assertEquals(2, inflightInstants.size());
    assertTrue(inflightInstants.containsKey(1L));
    assertTrue(inflightInstants.containsKey(2L));
    assertEquals(instant1, inflightInstants.get(1L));
    assertEquals(instant2, inflightInstants.get(2L));
  }

  @Test
  void testInstantRequestPollsWhileCreationBlockedThenSucceeds() throws Exception {
    MockOperatorCoordinatorContext ctx = (MockOperatorCoordinatorContext) coordinator.getContext();
    CountDownLatch lockHeld = new CountDownLatch(1);
    NonThrownExecutor gatedWorker = Mockito.spy(new GatedInstantRequestExecutor(
        Mockito.mock(Logger.class),
        (errMsg, t) -> ctx.failJob(new HoodieException(errMsg, t)),
        lockHeld));
    coordinator.setInstantRequestExecutor(gatedWorker);

    try {
      // The first request starts creation; subsequent requests must not queue more work while it is blocked.
      for (long checkpointId : new long[] {1L, 1L, 2L}) {
        Correspondent.InstantTimeResponse pending = CoordinationResponseSerDe.unwrap(
            coordinator.handleCoordinationRequest(Correspondent.InstantTimeRequest.getInstance(checkpointId))
                .get(1, TimeUnit.SECONDS));
        assertNull(pending.getInstant());
      }
      assertTrue(gatedWorker.hasRunningTasks());
      Mockito.verify(gatedWorker, Mockito.times(1)).execute(Mockito.any(), Mockito.eq("request instant time"));
    } finally {
      lockHeld.countDown();
    }

    String instant = requestInstantTime(1L);
    assertNotNull(instant);
    assertEquals(instant, requestInstantTime(1L), "Repeated requests must reuse the instant");
    assertFalse(ctx.isJobFailed());
    HoodieTimeline inflights = StreamerUtil.createMetaClient(TestConfigurations.getDefaultConf(tempFile.getAbsolutePath()))
        .reloadActiveTimeline().filterInflights();
    assertEquals(1, inflights.countInstants());
    assertTrue(inflights.containsInstant(instant));
  }

  @Test
  void testReadyInstantRemainsAvailableWhileAnotherCreationIsBlocked() throws Exception {
    resetToMergeOnRead(TestConfigurations.getDefaultConf(tempFile.getAbsolutePath()));
    String existingInstant = requestInstantTime(1L);
    MockOperatorCoordinatorContext ctx = (MockOperatorCoordinatorContext) coordinator.getContext();
    CountDownLatch gate = new CountDownLatch(1);
    NonThrownExecutor worker = new GatedInstantRequestExecutor(
        Mockito.mock(Logger.class),
        (errMsg, t) -> ctx.failJob(new HoodieException(errMsg, t)), gate);
    coordinator.setInstantRequestExecutor(worker);
    try {
      Correspondent.InstantTimeResponse pending = CoordinationResponseSerDe.unwrap(
          coordinator.handleCoordinationRequest(Correspondent.InstantTimeRequest.getInstance(2L))
              .get(1, TimeUnit.SECONDS));
      assertNull(pending.getInstant());
      assertTrue(worker.hasRunningTasks());
      Correspondent.InstantTimeResponse ready = CoordinationResponseSerDe.unwrap(
          coordinator.handleCoordinationRequest(Correspondent.InstantTimeRequest.getInstance(1L))
              .get(1, TimeUnit.SECONDS));
      assertEquals(existingInstant, ready.getInstant(),
          "An existing instant must remain available while another checkpoint's creation is blocked");
    } finally {
      gate.countDown();
    }
  }

  @Test
  void testEarlierPendingInstantDefersCreationUntilRetry() throws Exception {
    String instant1 = requestInstantTime(1L);
    MockOperatorCoordinatorContext ctx = (MockOperatorCoordinatorContext) coordinator.getContext();
    NonThrownExecutor worker = Mockito.spy(NonThrownExecutor.builder(Mockito.mock(Logger.class))
        .exceptionHook((errMsg, t) -> ctx.failJob(new HoodieException(errMsg, t)))
        .build());
    coordinator.setInstantRequestExecutor(worker);

    // An earlier checkpoint with an empty event buffer still represents a pending instant.
    Correspondent.InstantTimeResponse pending = CoordinationResponseSerDe.unwrap(
        coordinator.handleCoordinationRequest(Correspondent.InstantTimeRequest.getInstance(2L))
            .get(1, TimeUnit.SECONDS));
    assertNull(pending.getInstant());
    Mockito.verify(worker, Mockito.never()).execute(Mockito.any(), Mockito.eq("request instant time"));
    assertEquals(instant1, requestInstantTime(1L), "Matching checkpoint requests must reuse the pending instant");
    assertEquals(0, TestUtils.getCompletedInstantCount(tempFile.getAbsolutePath(), HoodieTimeline.ROLLBACK_ACTION));

    coordinator.handleEventFromOperator(0, createOperatorEvent(0, 1L, instant1, "par1", false, true, 0.1));
    coordinator.handleEventFromOperator(1, createOperatorEvent(1, 1L, instant1, "par2", false, true, 0.1));
    coordinator.notifyCheckpointComplete(2L);
    assertEquals(instant1, TestUtils.getLastCompleteInstant(tempFile.getAbsolutePath()));
    assertFalse(worker.hasRunningTasks(), "Commit completion must not create an instant for a previously deferred request");
    assertNull(coordinator.getPendingTransaction(2L));

    assertNotEquals(instant1, requestInstantTime(2L), "A new task-side poll must create the next instant");
    assertEquals(0, TestUtils.getCompletedInstantCount(tempFile.getAbsolutePath(), HoodieTimeline.ROLLBACK_ACTION));
    assertFalse(ctx.isJobFailed());
  }

  @ParameterizedTest
  @ValueSource(strings = {"regional", "global"})
  void testRecoveredWriterReusesPendingInstantAndRetries(String failover) throws Exception {
    String instant1 = requestInstantTime(1L);
    Correspondent.InstantTimeResponse pending = CoordinationResponseSerDe.unwrap(
        coordinator.handleCoordinationRequest(Correspondent.InstantTimeRequest.getInstance(2L)).get(1, TimeUnit.SECONDS));
    assertNull(pending.getInstant());

    if ("regional".equals(failover)) {
      coordinator.subtaskReset(0, 1L);
    } else {
      CompletableFuture<byte[]> checkpoint = new CompletableFuture<>();
      coordinator.checkpointCoordinator(1L, checkpoint);
      coordinator.resetToCheckpoint(1L, checkpoint.get());
    }
    assertEquals(instant1, requestInstantTime(1L));
    assertNull(coordinator.getPendingTransaction(2L));

    coordinator.handleEventFromOperator(0, createOperatorEvent(0, 1L, instant1, "par1", false, true, 0.1));
    coordinator.handleEventFromOperator(1, createOperatorEvent(1, 1L, instant1, "par2", false, true, 0.1));
    coordinator.notifyCheckpointComplete(2L);
    assertNotEquals(instant1, requestInstantTime(2L));
    assertEquals(0, TestUtils.getCompletedInstantCount(tempFile.getAbsolutePath(), HoodieTimeline.ROLLBACK_ACTION));
    assertFalse(((MockOperatorCoordinatorContext) coordinator.getContext()).isJobFailed());
  }

  @ParameterizedTest
  @ValueSource(strings = {"regional", "global"})
  void testRecoveredWriterRollsBackLaterInstantAndContinues(String failover) throws Exception {
    CompletableFuture<byte[]> checkpoint = new CompletableFuture<>();
    coordinator.checkpointCoordinator(1L, checkpoint);
    String abandonedInstant = requestInstantTime(2L);
    coordinator.handleEventFromOperator(1, createOperatorEvent(1, 2L, abandonedInstant, "par2", false, true, 0.1));

    if ("regional".equals(failover)) {
      coordinator.subtaskReset(0, 1L);
      coordinator.subtaskReset(1, 1L);
    } else {
      coordinator.resetToCheckpoint(1L, checkpoint.get());
    }
    // One restored writer requests its instant before the other writer clears its old metadata.
    coordinator.handleEventFromOperator(0, WriteMetadataEvent.emptyBootstrap(0, 1L, false));

    String recoveredInstant = requestInstantTime(1L);
    assertNotEquals(abandonedInstant, recoveredInstant);
    assertEquals(recoveredInstant, requestInstantTime(1L));
    assertEquals(1, TestUtils.getCompletedInstantCount(tempFile.getAbsolutePath(), HoodieTimeline.ROLLBACK_ACTION));
    assertEquals(recoveredInstant, TestUtils.getLastPendingInstant(tempFile.getAbsolutePath()));

    coordinator.handleEventFromOperator(1, WriteMetadataEvent.emptyBootstrap(1, 1L, false));
    coordinator.handleEventFromOperator(0, createOperatorEvent(0, 1L, recoveredInstant, "par1", false, true, 0.1));
    coordinator.handleEventFromOperator(1, createOperatorEvent(1, 1L, recoveredInstant, "par2", false, true, 0.1));
    coordinator.notifyCheckpointComplete(3L);
    assertEquals(recoveredInstant, TestUtils.getLastCompleteInstant(tempFile.getAbsolutePath()));
    assertNull(coordinator.getPendingTransaction(2L), "Checkpoint completion must remove the abandoned empty buffer");
    assertNotEquals(recoveredInstant, requestInstantTime(3L));
    assertFalse(((MockOperatorCoordinatorContext) coordinator.getContext()).isJobFailed());
  }

  @Test
  void testInstantCreationRechecksPendingBuffersOnWorker() throws Exception {
    String restoredInstant = requestInstantTime(1L);
    coordinator.close();
    coordinator = startCoordinator(TestConfigurations.getDefaultConf(tempFile.getAbsolutePath()), 2);
    MockOperatorCoordinatorContext ctx = (MockOperatorCoordinatorContext) coordinator.getContext();
    CountDownLatch gate = new CountDownLatch(1);
    NonThrownExecutor worker = new GatedInstantRequestExecutor(Mockito.mock(Logger.class),
        (errMsg, t) -> ctx.failJob(new HoodieException(errMsg, t)), gate);
    coordinator.setInstantRequestExecutor(worker);
    try {
      Correspondent.InstantTimeResponse pending = CoordinationResponseSerDe.unwrap(
          coordinator.handleCoordinationRequest(Correspondent.InstantTimeRequest.getInstance(2L)).get(1, TimeUnit.SECONDS));
      assertNull(pending.getInstant());
      // Bootstrap can restore a pending buffer after admission but before the creation worker runs.
      coordinator.handleEventFromOperator(0, createBootstrapEvent(0, 1L, restoredInstant, "par1"));
    } finally {
      gate.countDown();
    }
    worker.executeSync(() -> { }, "drain instant requests");
    assertNull(coordinator.getPendingTransaction(2L));
    assertEquals(restoredInstant, coordinator.getPendingTransaction(1L).getInstantTime());
    assertEquals(restoredInstant, TestUtils.getLastPendingInstant(tempFile.getAbsolutePath()));
    assertEquals(0, TestUtils.getCompletedInstantCount(tempFile.getAbsolutePath(), HoodieTimeline.ROLLBACK_ACTION));
    assertFalse(ctx.isJobFailed());
  }

  @Test
  void testNonblockingInstantGenerationAllowsPendingBuffers() throws Exception {
    resetToMergeOnRead(TestConfigurations.getDefaultConf(tempFile.getAbsolutePath()));
    String instant1 = requestInstantTime(1L);
    assertNotEquals(instant1, requestInstantTime(2L));
    assertNotNull(coordinator.getPendingTransaction(1L));
    assertNotNull(coordinator.getPendingTransaction(2L));
    assertFalse(((MockOperatorCoordinatorContext) coordinator.getContext()).isJobFailed());
  }

  // -------------------------------------------------------------------------
  //  Utilities
  // -------------------------------------------------------------------------

  private String requestInstantTime(long checkpointId) {
    return requestInstantTime(this.coordinator, checkpointId);
  }

  private String requestInstantTime(StreamWriteOperatorCoordinator coordinator, long checkpointId) {
    return new MockCorrespondent(coordinator)
        .requestInstantTime(checkpointId, TimeUnit.SECONDS.toMillis(10));
  }

  private void resetToMergeOnRead(Configuration conf) throws Exception {
    coordinator.close();
    reset();
    conf.set(FlinkOptions.TABLE_TYPE, HoodieTableType.MERGE_ON_READ.name());
    coordinator = startCoordinator(conf, 2);
  }

  private static StreamWriteOperatorCoordinator startCoordinator(Configuration conf, int subTasks) throws Exception {
    StreamWriteOperatorCoordinator coordinator = createCoordinator(conf, subTasks);
    coordinator.start();
    setSynchronousExecutors(coordinator);
    return coordinator;
  }

  private static StreamWriteOperatorCoordinator startCoordinator(
      Configuration conf, OperatorCoordinatorMetricGroup metricGroup) throws Exception {
    MockOperatorCoordinatorContext coordinatorContext = new MockOperatorCoordinatorContext(new OperatorID(), 1) {
      @Override
      public OperatorCoordinatorMetricGroup metricGroup() {
        return metricGroup;
      }
    };
    StreamWriteOperatorCoordinator coordinator = new StreamWriteOperatorCoordinator(conf, coordinatorContext);
    coordinator.start();
    setSynchronousExecutors(coordinator);
    return coordinator;
  }

  private void setWriteClient(HoodieFlinkWriteClient writeClient) throws ReflectiveOperationException {
    Field writeClientField = StreamWriteOperatorCoordinator.class.getDeclaredField("writeClient");
    writeClientField.setAccessible(true);
    writeClientField.set(coordinator, writeClient);
  }

  private static void setSynchronousExecutors(StreamWriteOperatorCoordinator coordinator) throws Exception {
    MockOperatorCoordinatorContext coordinatorContext = (MockOperatorCoordinatorContext) coordinator.getContext();
    coordinator.setExecutor(new MockCoordinatorExecutor(coordinatorContext));
    coordinator.setInstantRequestExecutor(new MockCoordinatorExecutor(coordinatorContext));
  }

  private static StreamWriteOperatorCoordinator createCoordinator(Configuration conf, int subTasks) {
    MockOperatorCoordinatorContext coordinatorContext = new MockOperatorCoordinatorContext(new OperatorID(), subTasks);
    return new StreamWriteOperatorCoordinator(conf, coordinatorContext);
  }

  /**
   * A coordinator metric group that keeps what is registered on it.
   */
  private static final class CapturingCoordinatorMetricGroup extends UnregisteredMetricsGroup
      implements OperatorCoordinatorMetricGroup {
    private final Map<String, Counter> counters = new HashMap<>();
    private final Map<String, Histogram> histograms = new HashMap<>();
    private final Map<String, Gauge<?>> gauges = new HashMap<>();

    @Override
    public <C extends Counter> C counter(String name, C counter) {
      counters.put(name, counter);
      return counter;
    }

    @Override
    public <H extends Histogram> H histogram(String name, H histogram) {
      histograms.put(name, histogram);
      return histogram;
    }

    @Override
    public <T, G extends Gauge<T>> G gauge(String name, G gauge) {
      gauges.put(name, gauge);
      return gauge;
    }
  }

  /**
   * A real single-thread instant-request worker whose submitted creation task blocks on a latch before
   * running, to deterministically delay instant creation (simulating a held table lock).
   */
  private static final class GatedInstantRequestExecutor extends NonThrownExecutor {
    private final CountDownLatch gate;

    private GatedInstantRequestExecutor(Logger logger, ExceptionHook exceptionHook, CountDownLatch gate) {
      super(logger, null, exceptionHook, true);
      this.gate = gate;
    }

    @Override
    public void execute(ThrowingRunnable<Throwable> action, String actionName, Object... actionParams) {
      super.execute(() -> {
        gate.await();
        action.run();
      }, actionName, actionParams);
    }
  }

  private String mockWriteWithMetadata(long checkpointId) {
    String instant = requestInstantTime(checkpointId);
    OperatorEvent event = createOperatorEvent(0, checkpointId, instant, "par1", false, true, 0.1);

    coordinator.handleEventFromOperator(0, event);
    // uses the next checkpoint id because the checkpoint id used in events come from the last round.
    coordinator.notifyCheckpointComplete(checkpointId + 1);
    return instant;
  }

  private static void assertLsmMetadataTableReads(Configuration conf, HoodieTableMetaClient dataTableMetaClient)
      throws Exception {
    String dataTableBasePath = dataTableMetaClient.getBasePath().toString();
    String partitionPath = new Path(dataTableBasePath, "par1").toString();
    List<String> partitionPaths = Arrays.asList(
        partitionPath,
        new Path(dataTableBasePath, "missing-partition").toString());

    List<String> actualPartitions;
    Map<String, List<StoragePathInfo>> actualFiles;
    try (HoodieTableMetadata metadataTable = dataTableMetaClient.getTableFormat().getMetadataFactory().create(
        HoodieFlinkEngineContext.DEFAULT,
        dataTableMetaClient.getStorage(),
        StreamerUtil.metadataConfig(conf),
        dataTableBasePath,
        false)) {
      actualPartitions = metadataTable.getAllPartitionPaths();
      actualFiles = metadataTable.getAllFilesInPartitions(partitionPaths);
    }

    try (HoodieTableMetadata metadataTable = dataTableMetaClient.getTableFormat().getMetadataFactory().create(
        HoodieFlinkEngineContext.DEFAULT,
        dataTableMetaClient.getStorage(),
        StreamerUtil.metadataConfig(conf),
        dataTableBasePath,
        true)) {
      assertEquals(actualPartitions, metadataTable.getAllPartitionPaths());
      assertEquals(actualFiles, metadataTable.getAllFilesInPartitions(partitionPaths));
    }

    assertEquals(Collections.singletonList("par1"), actualPartitions);
    assertFalse(actualFiles.get(partitionPath).isEmpty());
  }

  private static WriteMetadataEvent createBootstrapEvent(int taskId, long checkpointId, String instant, String partitionPath) {
    return createOperatorEvent(taskId, checkpointId, instant, partitionPath, true, false, 0.1);
  }

  private static WriteMetadataEvent createOperatorEvent(
      int taskId,
      String instant,
      String partitionPath,
      boolean trackSuccessRecords,
      double failureFraction) {
    return createOperatorEvent(taskId, -1, instant, partitionPath, false, trackSuccessRecords, failureFraction);
  }

  private static WriteMetadataEvent createOperatorEvent(
      int taskId,
      long checkpointId,
      String instant,
      String partitionPath,
      boolean isBootstrap,
      boolean trackSuccessRecords,
      double failureFraction) {
    return createOperatorEvent(taskId, checkpointId, instant, partitionPath, isBootstrap, trackSuccessRecords, failureFraction, false);
  }

  private static WriteMetadataEvent createOperatorEvent(
      int taskId,
      long checkpointId,
      String instant,
      String partitionPath,
      boolean isBootstrap,
      boolean trackSuccessRecords,
      double failureFraction,
      boolean isMetadataTable) {
    final WriteStatus writeStatus = new WriteStatus(trackSuccessRecords, failureFraction, isMetadataTable);
    writeStatus.setPartitionPath(partitionPath);

    HoodieWriteStat writeStat = new HoodieWriteStat();
    writeStat.setPartitionPath(partitionPath);
    String fileId = isMetadataTable ? "index-" + taskId : "fileId123";
    writeStat.setFileId(fileId);
    writeStat.setPath(partitionPath + "/" + FSUtils.makeBaseFileName(instant, "1-0-1", fileId, ".parquet"));
    writeStat.setFileSizeInBytes(123);
    writeStat.setTotalWriteBytes(123);
    writeStat.setNumWrites(1);

    writeStatus.setStat(writeStat);

    return WriteMetadataEvent.builder()
        .taskID(taskId)
        .checkpointId(checkpointId)
        .instantTime(instant)
        .writeStatus(Collections.singletonList(writeStatus))
        .bootstrap(isBootstrap)
        .lastBatch(true)
        .metadataTable(isMetadataTable)
        .build();
  }

  private void reset() throws Exception {
    FileUtils.cleanDirectory(tempFile);
  }

  private void assertError(Runnable runnable, String message) {
    runnable.run();
    // wait a little while for the task to finish
    assertThat(coordinator.getContext(), instanceOf(MockOperatorCoordinatorContext.class));
    MockOperatorCoordinatorContext context = (MockOperatorCoordinatorContext) coordinator.getContext();
    assertTrue(context.isJobFailed(), message);
  }

  private static boolean getRecordLevelIndexFlag(StreamWriteOperatorCoordinator coordinator) throws Exception {
    Field tableStateField = StreamWriteOperatorCoordinator.class.getDeclaredField("tableState");
    tableStateField.setAccessible(true);
    Object tableState = tableStateField.get(coordinator);

    Field recordLevelIndexField = tableState.getClass().getDeclaredField("isRecordLevelIndex");
    recordLevelIndexField.setAccessible(true);
    return recordLevelIndexField.getBoolean(tableState);
  }

  // -------------------------------------------------------------------------
  //  Kafka Offset Tests
  // -------------------------------------------------------------------------

  @Test
  public void testStringFyMethod() throws Exception {
    String topic = "test-topic";
    Map<Integer, Long> offsetMap = new HashMap<>();
    offsetMap.put(0, 100L);
    offsetMap.put(1, 200L);
    offsetMap.put(2, 300L);

    String result = StreamerUtil.stringFy(topic, "test-cluster", offsetMap);

    assertEquals("kafka_metadata%3Atest-topic%3A0:100;kafka_metadata%3Atest-topic%3A1:200;"
        + "kafka_metadata%3Atest-topic%3A2:300;kafka_metadata%3Akafka_cluster%3Atest-topic%3A:test-cluster", result);
  }

  @Test
  public void testCollectKafkaOffsetCheckpointException() throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    conf.set(FlinkOptions.DC, "dca");
    conf.set(FlinkOptions.ENV, "production");
    conf.set(FlinkOptions.JOB_NAME, "test-job");
    conf.set(FlinkOptions.HADOOP_USER, "test-user");
    conf.set(FlinkOptions.SOURCE_KAFKA_CLUSTER, "kafka-test");
    conf.set(FlinkOptions.TARGET_KAFKA_CLUSTER, "kafka-test");
    conf.set(FlinkOptions.ATHENA_SERVICE, "athena-test");
    conf.set(FlinkOptions.CALLER_SERVICE_NAME, "test-service");
    conf.set(FlinkOptions.KAFKA_TOPIC_NAME, "test-topic");
    conf.set(FlinkOptions.SERVICE_TIER, "DEFAULT");
    conf.set(FlinkOptions.SERVICE_NAME, "ingestion-rt");

    AthenaIngestionGateway mockGateway = Mockito.mock(AthenaIngestionGateway.class);
    Mockito.when(mockGateway.getKafkaCheckpointsInfo(
        Mockito.anyString(), Mockito.anyString(), Mockito.anyLong(),
        Mockito.anyString(), Mockito.anyString(), Mockito.anyString(),
        Mockito.anyString(), Mockito.anyInt(), Mockito.anyMap(),
        Mockito.anyString(), Mockito.anyString()))
        .thenThrow(new IOException("Network error"));

    FlinkCheckpointClient mockClient = new FlinkCheckpointClient(mockGateway);
    String result = StreamerUtil.collectKafkaOffsetCheckpoint(conf, 123L, mockClient);

    // Fail open: returns cluster metadata even on exception
    assertNotNull(result);
    assertEquals("kafka_metadata%3Akafka_cluster%3Atest-topic%3A:kafka-test", result);
  }

  @Test
  public void testCollectKafkaOffsetCheckpointNullKafkaOffsetsInfo() throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    conf.set(FlinkOptions.DC, "dca");
    conf.set(FlinkOptions.ENV, "production");
    conf.set(FlinkOptions.JOB_NAME, "test-job");
    conf.set(FlinkOptions.HADOOP_USER, "test-user");
    conf.set(FlinkOptions.SOURCE_KAFKA_CLUSTER, "kafka-test");
    conf.set(FlinkOptions.TARGET_KAFKA_CLUSTER, "kafka-test");
    conf.set(FlinkOptions.ATHENA_SERVICE, "athena-test");
    conf.set(FlinkOptions.CALLER_SERVICE_NAME, "test-service");
    conf.set(FlinkOptions.KAFKA_TOPIC_NAME, "test-topic");
    conf.set(FlinkOptions.SERVICE_TIER, "DEFAULT");
    conf.set(FlinkOptions.SERVICE_NAME, "ingestion-rt");

    AthenaIngestionGateway mockGateway = Mockito.mock(AthenaIngestionGateway.class);
    AthenaIngestionGateway.CheckpointKafkaOffsetInfo offsetInfo =
        new AthenaIngestionGateway.CheckpointKafkaOffsetInfo(
            String.valueOf(System.currentTimeMillis()),
            null,
            "20231201120000",
            "14458"
        );

    Mockito.when(mockGateway.getKafkaCheckpointsInfo(
        Mockito.anyString(), Mockito.anyString(), Mockito.anyLong(),
        Mockito.anyString(), Mockito.anyString(), Mockito.anyString(),
        Mockito.anyString(), Mockito.anyInt(), Mockito.anyMap(),
        Mockito.anyString(), Mockito.anyString()))
        .thenReturn(Option.of(offsetInfo));

    FlinkCheckpointClient mockClient = new FlinkCheckpointClient(mockGateway);
    String result = StreamerUtil.collectKafkaOffsetCheckpoint(conf, 123L, mockClient);

    // Fail open: returns cluster metadata when kafkaOffsetsInfo is null
    assertNotNull(result);
    assertEquals("kafka_metadata%3Akafka_cluster%3Atest-topic%3A:kafka-test", result);
  }

  @Test
  public void testCollectKafkaOffsetCheckpointMultipleTopics() throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    conf.set(FlinkOptions.DC, "dca");
    conf.set(FlinkOptions.ENV, "production");
    conf.set(FlinkOptions.JOB_NAME, "test-job");
    conf.set(FlinkOptions.HADOOP_USER, "test-user");
    conf.set(FlinkOptions.SOURCE_KAFKA_CLUSTER, "kafka-test");
    conf.set(FlinkOptions.TARGET_KAFKA_CLUSTER, "kafka-test");
    conf.set(FlinkOptions.ATHENA_SERVICE, "athena-test");
    conf.set(FlinkOptions.CALLER_SERVICE_NAME, "test-service");
    conf.set(FlinkOptions.KAFKA_TOPIC_NAME, "test-topic");
    conf.set(FlinkOptions.SERVICE_TIER, "DEFAULT");
    conf.set(FlinkOptions.SERVICE_NAME, "ingestion-rt");

    AthenaIngestionGateway mockGateway = Mockito.mock(AthenaIngestionGateway.class);

    AthenaIngestionGateway.CheckpointKafkaOffsetInfo.KafkaOffsetsInfo.Offsets offsets1 =
        new AthenaIngestionGateway.CheckpointKafkaOffsetInfo.KafkaOffsetsInfo.Offsets(
            Collections.singletonMap(0, 100L));
    AthenaIngestionGateway.CheckpointKafkaOffsetInfo.KafkaOffsetsInfo topic1 =
        new AthenaIngestionGateway.CheckpointKafkaOffsetInfo.KafkaOffsetsInfo("topic1", "test-cluster", offsets1);

    AthenaIngestionGateway.CheckpointKafkaOffsetInfo.KafkaOffsetsInfo.Offsets offsets2 =
        new AthenaIngestionGateway.CheckpointKafkaOffsetInfo.KafkaOffsetsInfo.Offsets(
            Collections.singletonMap(0, 200L));
    AthenaIngestionGateway.CheckpointKafkaOffsetInfo.KafkaOffsetsInfo topic2 =
        new AthenaIngestionGateway.CheckpointKafkaOffsetInfo.KafkaOffsetsInfo("topic2", "test-cluster", offsets2);

    AthenaIngestionGateway.CheckpointKafkaOffsetInfo offsetInfo =
        new AthenaIngestionGateway.CheckpointKafkaOffsetInfo(
            String.valueOf(System.currentTimeMillis()),
            Arrays.asList(topic1, topic2),
            "20231201120000",
            "14458"
        );

    Mockito.when(mockGateway.getKafkaCheckpointsInfo(
        Mockito.anyString(), Mockito.anyString(), Mockito.anyLong(),
        Mockito.anyString(), Mockito.anyString(), Mockito.anyString(),
        Mockito.anyString(), Mockito.anyInt(), Mockito.anyMap(),
        Mockito.anyString(), Mockito.anyString()))
        .thenReturn(Option.of(offsetInfo));

    FlinkCheckpointClient mockClient = new FlinkCheckpointClient(mockGateway);
    // Multiple topics throws IllegalStateException, caught by fail-open
    String result = StreamerUtil.collectKafkaOffsetCheckpoint(conf, 123L, mockClient);
    assertNotNull(result);
    assertEquals("kafka_metadata%3Akafka_cluster%3Atest-topic%3A:kafka-test", result);
  }

  @Test
  public void testCollectKafkaOffsetCheckpointWithoutKafkaTopicName() throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    conf.set(FlinkOptions.DC, "dca1");
    conf.set(FlinkOptions.ENV, "production");
    conf.set(FlinkOptions.JOB_NAME, "test-job");
    conf.set(FlinkOptions.HADOOP_USER, "test-user");
    conf.set(FlinkOptions.SOURCE_KAFKA_CLUSTER, "test-kafka-cluster");
    conf.set(FlinkOptions.TARGET_KAFKA_CLUSTER, "kafka-test");
    conf.set(FlinkOptions.ATHENA_SERVICE, "athena-test");
    conf.set(FlinkOptions.CALLER_SERVICE_NAME, "test-service");
    conf.set(FlinkOptions.SERVICE_TIER, "DEFAULT");
    conf.set(FlinkOptions.SERVICE_NAME, "ingestion-rt");
    conf.set(FlinkOptions.TOPIC_ID, "test-job_production_dca1_test-owner_kafka_hoodie_10_test-feed");
    conf.set(FlinkOptions.KAFKA_TOPIC_NAME, "test-topic");

    AthenaIngestionGateway mockGateway = Mockito.mock(AthenaIngestionGateway.class);

    Map<Integer, Long> offsetMap = new HashMap<>();
    offsetMap.put(0, 1000L);

    AthenaIngestionGateway.CheckpointKafkaOffsetInfo.KafkaOffsetsInfo.Offsets offsets =
        new AthenaIngestionGateway.CheckpointKafkaOffsetInfo.KafkaOffsetsInfo.Offsets(offsetMap);

    String expectedTopicId = "test-job_production_dca1_test-owner_kafka_hoodie_10_test-feed";
    AthenaIngestionGateway.CheckpointKafkaOffsetInfo.KafkaOffsetsInfo kafkaOffsetsInfo =
        new AthenaIngestionGateway.CheckpointKafkaOffsetInfo.KafkaOffsetsInfo(expectedTopicId, "test-cluster", offsets);

    AthenaIngestionGateway.CheckpointKafkaOffsetInfo offsetInfo =
        new AthenaIngestionGateway.CheckpointKafkaOffsetInfo(
            String.valueOf(System.currentTimeMillis()),
            Collections.singletonList(kafkaOffsetsInfo),
            "20231201120000",
            "14458"
        );

    Mockito.when(mockGateway.getKafkaCheckpointsInfo(
        Mockito.anyString(), Mockito.anyString(), Mockito.anyLong(),
        Mockito.anyString(), Mockito.anyString(), Mockito.anyString(),
        Mockito.anyString(), Mockito.anyInt(), Mockito.anyMap(),
        Mockito.anyString(), Mockito.anyString()))
        .thenReturn(Option.of(offsetInfo));

    FlinkCheckpointClient mockClient = new FlinkCheckpointClient(mockGateway);
    String result = StreamerUtil.collectKafkaOffsetCheckpoint(conf, 123L, mockClient);

    assertNotNull(result);
    assertEquals("kafka_metadata%3Atest-topic%3A0:1000;kafka_metadata%3Akafka_cluster%3Atest-topic%3A:test-kafka-cluster", result);
  }

  @Test
  public void testCollectKafkaOffsetCheckpointMissingConfig() throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    // Missing DC - only set some configs
    conf.set(FlinkOptions.ENV, "production");
    conf.set(FlinkOptions.JOB_NAME, "test-job");
    conf.set(FlinkOptions.HADOOP_USER, "test-user");
    conf.set(FlinkOptions.SOURCE_KAFKA_CLUSTER, "kafka-test");
    conf.set(FlinkOptions.TARGET_KAFKA_CLUSTER, "kafka-test");
    conf.set(FlinkOptions.ATHENA_SERVICE, "athena-test");
    conf.set(FlinkOptions.CALLER_SERVICE_NAME, "test-service");
    conf.set(FlinkOptions.KAFKA_TOPIC_NAME, "test-topic");
    conf.set(FlinkOptions.SERVICE_TIER, "DEFAULT");
    conf.set(FlinkOptions.SERVICE_NAME, "ingestion-rt");

    // Missing DC: returns cluster metadata (fail open)
    String result = StreamerUtil.collectKafkaOffsetCheckpoint(conf, 123L, null);
    assertNotNull(result);
    assertEquals("kafka_metadata%3Akafka_cluster%3Atest-topic%3A:kafka-test", result);
  }

  @Test
  public void testStringFyWithEmptyOffsets() {
    String result = StreamerUtil.stringFy("test-topic", "test-cluster", new HashMap<>());
    assertEquals("kafka_metadata%3Akafka_cluster%3Atest-topic%3A:test-cluster", result);
  }

  @Test
  public void testStringFyWithNullOffsetMap() {
    String result = StreamerUtil.stringFy("test-topic", "test-cluster", null);
    assertEquals("kafka_metadata%3Akafka_cluster%3Atest-topic%3A:test-cluster", result);
  }

  @Test
  public void testStringFyWithSinglePartition() {
    Map<Integer, Long> offsetMap = new HashMap<>();
    offsetMap.put(0, 12345L);

    String result = StreamerUtil.stringFy("single-partition-topic", "test-cluster", offsetMap);
    assertEquals("kafka_metadata%3Asingle-partition-topic%3A0:12345;"
        + "kafka_metadata%3Akafka_cluster%3Asingle-partition-topic%3A:test-cluster", result);
  }

  @Test
  public void testStringFyWithUnorderedPartitions() {
    Map<Integer, Long> offsetMap = new HashMap<>();
    offsetMap.put(2, 300L);
    offsetMap.put(0, 100L);
    offsetMap.put(3, 400L);
    offsetMap.put(1, 200L);

    String result = StreamerUtil.stringFy("unordered-topic", "test-cluster", offsetMap);
    assertEquals("kafka_metadata%3Aunordered-topic%3A0:100;kafka_metadata%3Aunordered-topic%3A1:200;"
        + "kafka_metadata%3Aunordered-topic%3A2:300;kafka_metadata%3Aunordered-topic%3A3:400;"
        + "kafka_metadata%3Akafka_cluster%3Aunordered-topic%3A:test-cluster", result);
  }

  @Test
  public void testCollectKafkaOffsetCheckpointEmptyOffsets() throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    conf.set(FlinkOptions.DC, "dca");
    conf.set(FlinkOptions.ENV, "production");
    conf.set(FlinkOptions.JOB_NAME, "test-job");
    conf.set(FlinkOptions.HADOOP_USER, "test-user");
    conf.set(FlinkOptions.SOURCE_KAFKA_CLUSTER, "kafka-test");
    conf.set(FlinkOptions.TARGET_KAFKA_CLUSTER, "kafka-test");
    conf.set(FlinkOptions.ATHENA_SERVICE, "athena-test");
    conf.set(FlinkOptions.CALLER_SERVICE_NAME, "test-service");
    conf.set(FlinkOptions.KAFKA_TOPIC_NAME, "test-topic");
    conf.set(FlinkOptions.SERVICE_TIER, "DEFAULT");
    conf.set(FlinkOptions.SERVICE_NAME, "ingestion-rt");

    AthenaIngestionGateway mockGateway = Mockito.mock(AthenaIngestionGateway.class);
    Mockito.when(mockGateway.getKafkaCheckpointsInfo(
        Mockito.anyString(), Mockito.anyString(), Mockito.anyLong(),
        Mockito.anyString(), Mockito.anyString(), Mockito.anyString(),
        Mockito.anyString(), Mockito.anyInt(), Mockito.anyMap(),
        Mockito.anyString(), Mockito.anyString()))
        .thenReturn(Option.empty());

    FlinkCheckpointClient mockClient = new FlinkCheckpointClient(mockGateway);
    String result = StreamerUtil.collectKafkaOffsetCheckpoint(conf, 123L, mockClient);

    // Fail open: returns cluster metadata when no offsets found
    assertNotNull(result);
    assertEquals("kafka_metadata%3Akafka_cluster%3Atest-topic%3A:kafka-test", result);
  }

  @Test
  public void testCollectKafkaOffsetCheckpointNegativeCheckpointId() throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    conf.set(FlinkOptions.DC, "dca");
    conf.set(FlinkOptions.ENV, "production");
    conf.set(FlinkOptions.JOB_NAME, "test-job");
    conf.set(FlinkOptions.HADOOP_USER, "test-user");
    conf.set(FlinkOptions.SOURCE_KAFKA_CLUSTER, "kafka-test");
    conf.set(FlinkOptions.TARGET_KAFKA_CLUSTER, "kafka-test");
    conf.set(FlinkOptions.ATHENA_SERVICE, "athena-test");
    conf.set(FlinkOptions.CALLER_SERVICE_NAME, "test-service");
    conf.set(FlinkOptions.KAFKA_TOPIC_NAME, "test-topic");
    conf.set(FlinkOptions.SERVICE_TIER, "DEFAULT");
    conf.set(FlinkOptions.SERVICE_NAME, "ingestion-rt");

    // Negative checkpoint ID: returns cluster metadata (fail open)
    String result = StreamerUtil.collectKafkaOffsetCheckpoint(conf, -1L, null);
    assertNotNull(result);
    assertEquals("kafka_metadata%3Akafka_cluster%3Atest-topic%3A:kafka-test", result);

    result = StreamerUtil.collectKafkaOffsetCheckpoint(conf, -100L, null);
    assertNotNull(result);
    assertEquals("kafka_metadata%3Akafka_cluster%3Atest-topic%3A:kafka-test", result);
  }

  @Test
  public void testStringFyWithNullOrEmptyTopic() {
    Map<Integer, Long> offsetMap = new HashMap<>();
    offsetMap.put(0, 100L);
    offsetMap.put(1, 200L);

    assertEquals("", StreamerUtil.stringFy(null, "test-cluster", offsetMap));
    assertEquals("", StreamerUtil.stringFy("", "test-cluster", offsetMap));
  }

  @Test
  public void testStringFyWithNullCluster() {
    Map<Integer, Long> offsetMap = new HashMap<>();
    offsetMap.put(0, 100L);
    offsetMap.put(1, 200L);

    String result = StreamerUtil.stringFy("test-topic", null, offsetMap);
    assertEquals("kafka_metadata%3Atest-topic%3A0:100;kafka_metadata%3Atest-topic%3A1:200", result);

    result = StreamerUtil.stringFy("test-topic", "", offsetMap);
    assertEquals("kafka_metadata%3Atest-topic%3A0:100;kafka_metadata%3Atest-topic%3A1:200", result);
  }

  @Test
  public void testCollectKafkaOffsetCheckpointWithInvalidPartitionData() throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    conf.set(FlinkOptions.DC, "dca");
    conf.set(FlinkOptions.ENV, "production");
    conf.set(FlinkOptions.JOB_NAME, "test-job");
    conf.set(FlinkOptions.HADOOP_USER, "test-user");
    conf.set(FlinkOptions.SOURCE_KAFKA_CLUSTER, "kafka-test");
    conf.set(FlinkOptions.TARGET_KAFKA_CLUSTER, "kafka-test");
    conf.set(FlinkOptions.ATHENA_SERVICE, "athena-test");
    conf.set(FlinkOptions.CALLER_SERVICE_NAME, "test-service");
    conf.set(FlinkOptions.KAFKA_TOPIC_NAME, "test-topic");
    conf.set(FlinkOptions.SERVICE_TIER, "DEFAULT");
    conf.set(FlinkOptions.SERVICE_NAME, "ingestion-rt");

    // Negative partition ID
    Map<Integer, Long> offsetMapNegativePartition = new HashMap<>();
    offsetMapNegativePartition.put(-1, 1000L);
    offsetMapNegativePartition.put(0, 2000L);

    AthenaIngestionGateway.CheckpointKafkaOffsetInfo.KafkaOffsetsInfo.Offsets offsetsNegPartition =
        new AthenaIngestionGateway.CheckpointKafkaOffsetInfo.KafkaOffsetsInfo.Offsets(offsetMapNegativePartition);
    AthenaIngestionGateway.CheckpointKafkaOffsetInfo.KafkaOffsetsInfo kafkaOffsetsInfoNegPartition =
        new AthenaIngestionGateway.CheckpointKafkaOffsetInfo.KafkaOffsetsInfo("test-topic", "test-cluster", offsetsNegPartition);
    AthenaIngestionGateway.CheckpointKafkaOffsetInfo offsetInfoNegPartition =
        new AthenaIngestionGateway.CheckpointKafkaOffsetInfo(
            String.valueOf(System.currentTimeMillis()),
            Collections.singletonList(kafkaOffsetsInfoNegPartition),
            "20231201120000",
            "14458"
        );

    AthenaIngestionGateway mockGateway = Mockito.mock(AthenaIngestionGateway.class);
    Mockito.when(mockGateway.getKafkaCheckpointsInfo(
        Mockito.anyString(), Mockito.anyString(), Mockito.eq(123L),
        Mockito.anyString(), Mockito.anyString(), Mockito.anyString(),
        Mockito.anyString(), Mockito.anyInt(), Mockito.anyMap(),
        Mockito.anyString(), Mockito.anyString()))
        .thenReturn(Option.of(offsetInfoNegPartition));

    FlinkCheckpointClient mockClient = new FlinkCheckpointClient(mockGateway);
    String result = StreamerUtil.collectKafkaOffsetCheckpoint(conf, 123L, mockClient);
    // Negative partition is still included in offsets (stringFy doesn't filter)
    assertNotNull(result);
    assertTrue(result.contains("kafka_metadata%3Akafka_cluster%3Atest-topic%3A:kafka-test"));
  }

  @Test
  public void testCollectKafkaOffsetCheckpointFormat() throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(tempFile.getAbsolutePath());
    conf.set(FlinkOptions.DC, "dca");
    conf.set(FlinkOptions.ENV, "production");
    conf.set(FlinkOptions.JOB_NAME, "production_hp-bliss-policy-engine-execution-service-execute-policy_streaming_shadow_1");
    conf.set(FlinkOptions.HADOOP_USER, "hoover");
    conf.set(FlinkOptions.SOURCE_KAFKA_CLUSTER, "kafka-ingestion-dca");
    conf.set(FlinkOptions.TARGET_KAFKA_CLUSTER, "kafka-ingestion-dca");
    conf.set(FlinkOptions.ATHENA_SERVICE, "athena-test");
    conf.set(FlinkOptions.CALLER_SERVICE_NAME, "test-service");
    conf.set(FlinkOptions.SERVICE_TIER, "DEFAULT");
    conf.set(FlinkOptions.SERVICE_NAME, "ingestion-rt");
    conf.set(FlinkOptions.KAFKA_TOPIC_NAME,
        "production_hp-bliss-policy-engine-execution-service-execute-policy_streaming_shadow");
    conf.set(FlinkOptions.TOPIC_ID,
        "production_hp-bliss-policy-engine-execution-service-execute-policy_streaming_shadow_1_"
        + "production_dca1_hadoop_platform_self_serve_5_kafka_hoodie_streaming_"
        + "hp-bliss-policy-engine-execution-service-execute-policy_streaming_shadow");

    AthenaIngestionGateway mockGateway = Mockito.mock(AthenaIngestionGateway.class);

    Map<Integer, Long> offsetMap = new HashMap<>();
    offsetMap.put(0, 1000L);
    offsetMap.put(1, 2000L);
    offsetMap.put(2, 3000L);

    AthenaIngestionGateway.CheckpointKafkaOffsetInfo.KafkaOffsetsInfo.Offsets offsets =
        new AthenaIngestionGateway.CheckpointKafkaOffsetInfo.KafkaOffsetsInfo.Offsets(offsetMap);
    AthenaIngestionGateway.CheckpointKafkaOffsetInfo.KafkaOffsetsInfo kafkaOffsetsInfo =
        new AthenaIngestionGateway.CheckpointKafkaOffsetInfo.KafkaOffsetsInfo(
            "production_hp-bliss-policy-engine-execution-service-execute-policy_streaming_shadow_1_"
            + "production_dca1_hadoop_platform_self_serve_5_kafka_hoodie_streaming_"
            + "hp-bliss-policy-engine-execution-service-execute-policy_streaming_shadow",
            "test-cluster",
            offsets);
    AthenaIngestionGateway.CheckpointKafkaOffsetInfo offsetInfo =
        new AthenaIngestionGateway.CheckpointKafkaOffsetInfo(
            String.valueOf(System.currentTimeMillis()),
            Collections.singletonList(kafkaOffsetsInfo),
            "20231201120000",
            "14458"
        );

    Mockito.when(mockGateway.getKafkaCheckpointsInfo(
        Mockito.anyString(), Mockito.anyString(), Mockito.anyLong(),
        Mockito.anyString(), Mockito.anyString(), Mockito.anyString(),
        Mockito.anyString(), Mockito.anyInt(), Mockito.anyMap(),
        Mockito.anyString(), Mockito.anyString()))
        .thenReturn(Option.of(offsetInfo));

    FlinkCheckpointClient mockClient = new FlinkCheckpointClient(mockGateway);
    String result = StreamerUtil.collectKafkaOffsetCheckpoint(conf, 14458L, mockClient);

    assertNotNull(result);
    assertTrue(result.contains("kafka_metadata%3A"));
    assertTrue(result.contains("production_hp-bliss-policy-engine-execution-service-execute-policy_streaming_shadow"));
    assertTrue(result.contains("kafka_metadata%3Akafka_cluster%3A"));
    assertTrue(result.contains("kafka-ingestion-dca"));
  }
}
