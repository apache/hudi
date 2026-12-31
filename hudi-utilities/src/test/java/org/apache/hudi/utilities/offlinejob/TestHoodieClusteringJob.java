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

package org.apache.hudi.utilities.offlinejob;

import org.apache.hudi.client.SparkRDDWriteClient;
import org.apache.hudi.client.WriteStatus;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.config.HoodieStorageConfig;
import org.apache.hudi.common.model.HoodieAvroPayload;
import org.apache.hudi.common.model.HoodieCleaningPolicy;
import org.apache.hudi.common.model.HoodieFailedWritesCleaningPolicy;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.testutils.HoodieTestDataGenerator;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.config.HoodieCleanConfig;
import org.apache.hudi.config.HoodieClusteringConfig;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.hadoop.fs.HadoopFSUtils;
import org.apache.hudi.testutils.HoodieClientTestUtils;
import org.apache.hudi.utilities.HoodieClusteringJob;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Properties;

import static org.apache.hudi.common.table.HoodieTableMetaClient.METAFOLDER_NAME;
import static org.apache.hudi.common.table.HoodieTableMetaClient.TIMELINEFOLDER_NAME;
import static org.apache.hudi.common.testutils.HoodieTestDataGenerator.TRIP_EXAMPLE_SCHEMA;
import static org.apache.hudi.common.testutils.HoodieTestUtils.INSTANT_FILE_NAME_GENERATOR;
import static org.apache.hudi.utilities.UtilHelpers.EXECUTE;
import static org.apache.hudi.utilities.UtilHelpers.PURGE_PENDING_INSTANT;
import static org.apache.hudi.utilities.UtilHelpers.SCHEDULE;
import static org.apache.hudi.utilities.UtilHelpers.SCHEDULE_AND_EXECUTE;
import static org.apache.hudi.utilities.testutils.UtilitiesTestBase.Helpers.deleteFileFromDfs;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Test cases for {@link HoodieClusteringJob}.
 */
public class TestHoodieClusteringJob extends HoodieOfflineJobTestBase {

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testHoodieClusteringJobWithClean(boolean skipClean) throws Exception {
    String tableBasePath = basePath + "/asyncClustering_" + skipClean;
    Properties props = getPropertiesForKeyGen(true);
    HoodieWriteConfig config = getWriteConfig(tableBasePath);
    props.putAll(config.getProps());
    metaClient = HoodieTableMetaClient.newTableBuilder()
        .setTableType(HoodieTableType.COPY_ON_WRITE)
        .setPayloadClass(HoodieAvroPayload.class)
        .fromProperties(props)
        .initTable(HadoopFSUtils.getStorageConfWithCopy(jsc.hadoopConfiguration()), tableBasePath);

    client = new SparkRDDWriteClient(context, config);

    writeData(false, 100, true);
    writeData(false, 100, true);

    // offline clustering execute without clean
    HoodieClusteringJob hoodieCluster =
        init(tableBasePath, true, "scheduleAndExecute", false, skipClean);
    hoodieCluster.cluster(0);
    HoodieOfflineJobTestBase.TestHelpers.assertNClusteringCommits(1, tableBasePath);
    HoodieOfflineJobTestBase.TestHelpers.assertNCleanCommits(0, tableBasePath);

    writeData(false, 100, true);
    writeData(false, 100, true);

    // offline clustering execute with sync clean
    hoodieCluster =
        init(tableBasePath, true, "scheduleAndExecute", false, skipClean);
    hoodieCluster.cluster(0);
    HoodieOfflineJobTestBase.TestHelpers.assertNClusteringCommits(2, tableBasePath);
    if (!skipClean) {
      HoodieOfflineJobTestBase.TestHelpers.assertNCleanCommits(1, tableBasePath);
    }
  }

  /**
   * A writer without concurrency control and a separate clustering job, both with the default strategies. The default update strategy
   * does not reject the update, because the write started before clustering was planned.
   */
  @Test
  public void testUpdateCommittedWhileClusteringIsPending() throws Exception {
    String tableBasePath = basePath + "/concurrentUpdate";
    Properties props = getPropertiesForKeyGen(true);
    HoodieWriteConfig config = getWriteConfig(tableBasePath);
    props.putAll(config.getProps());
    metaClient = HoodieTableMetaClient.newTableBuilder()
        .setTableType(HoodieTableType.COPY_ON_WRITE)
        .setPayloadClass(HoodieAvroPayload.class)
        .fromProperties(props)
        .initTable(HadoopFSUtils.getStorageConfWithCopy(jsc.hadoopConfiguration()), tableBasePath);
    client = new SparkRDDWriteClient(context, config);
    writeData(false, 100, true);

    String updateInstant = client.startCommit();
    List<WriteStatus> statuses = client.upsert(jsc.parallelize(dataGen.generateUniqueUpdates(updateInstant, 100), 2), updateInstant).collect();
    assertEquals(0, init(tableBasePath, true, SCHEDULE, false, true).cluster(0));
    metaClient = HoodieTableMetaClient.reload(metaClient);
    HoodieInstant clusteringInstant = metaClient.getActiveTimeline().getFirstPendingClusterInstant().get();
    assertTrue(client.commit(updateInstant, jsc.parallelize(statuses)));

    // The job does not commit the clustering, and does not fail
    assertEquals(0, init(tableBasePath, true, EXECUTE, false, true).cluster(0));
    metaClient = HoodieTableMetaClient.reload(metaClient);
    assertFalse(metaClient.getActiveTimeline().filterCompletedAndCompactionInstants().containsInstant(clusteringInstant.requestedTime()));
    assertFalse(metaClient.getActiveTimeline().getFirstPendingClusterInstant().isPresent());
    assertRowsWrittenBy(updateInstant, tableBasePath);

    // The next run plans again
    assertEquals(0, init(tableBasePath, true, SCHEDULE_AND_EXECUTE, false, true).cluster(0));
    HoodieOfflineJobTestBase.TestHelpers.assertNClusteringCommits(1, tableBasePath);
    assertRowsWrittenBy(updateInstant, tableBasePath);
  }

  /**
   * Checks the 100 rows by their commit time, because a hidden update leaves 100 old rows.
   */
  private void assertRowsWrittenBy(String instantTime, String tableBasePath) {
    Dataset<Row> rows = sqlContext.read().format("hudi").load(tableBasePath);
    assertEquals(100, rows.count());
    assertEquals(100, rows.filter("_hoodie_commit_time = '" + instantTime + "'").count());
  }

  @Test
  public void testPurgePendingInstants() throws Exception {
    String tableBasePath = basePath + "/purgePendingClustering";
    Properties props = getPropertiesForKeyGen(true);
    HoodieWriteConfig config = getWriteConfig(tableBasePath);
    props.putAll(config.getProps());
    metaClient = HoodieTableMetaClient.newTableBuilder()
        .setTableType(HoodieTableType.COPY_ON_WRITE)
        .setPayloadClass(HoodieAvroPayload.class)
        .fromProperties(props)
        .initTable(HadoopFSUtils.getStorageConfWithCopy(jsc.hadoopConfiguration()), tableBasePath);
    client = new SparkRDDWriteClient(context, config);

    writeData(false, 100, true);
    writeData(false, 100, true);

    // offline clustering execute without clean
    HoodieClusteringJob hoodieCluster =
        init(tableBasePath, true, "scheduleAndExecute", false, false);
    hoodieCluster.cluster(0);
    HoodieOfflineJobTestBase.TestHelpers.assertNClusteringCommits(1, tableBasePath);
    HoodieOfflineJobTestBase.TestHelpers.assertNCleanCommits(0, tableBasePath);

    // remove the completed instant from timeline and trigger purge of pending clustering instant.
    HoodieInstant latestClusteringInstant = metaClient.getActiveTimeline()
        .filterCompletedInstantsOrRewriteTimeline().getCompletedReplaceTimeline().getInstants().get(0);
    String completedFilePath = tableBasePath + "/" + METAFOLDER_NAME + "/" + TIMELINEFOLDER_NAME + "/" + INSTANT_FILE_NAME_GENERATOR.getFileName(latestClusteringInstant);
    deleteFileFromDfs(fs, completedFilePath);

    // trigger purge.
    hoodieCluster =
        getClusteringConfigForPurge(tableBasePath, true, PURGE_PENDING_INSTANT, latestClusteringInstant.requestedTime());
    hoodieCluster.cluster(0);
    // validate that there are no clustering commits in timeline.
    HoodieOfflineJobTestBase.TestHelpers.assertNClusteringCommits(0, tableBasePath);

    // validate that no records match the clustering instant.
    String[] fullPartitionPaths = new String[dataGen.getPartitionPaths().length];
    for (int i = 0; i < fullPartitionPaths.length; i++) {
      fullPartitionPaths[i] = String.format("%s/%s/*", tableBasePath, dataGen.getPartitionPaths()[i]);
    }
    assertEquals(0, HoodieClientTestUtils.read(jsc, tableBasePath, sqlContext, storage, fullPartitionPaths).filter("_hoodie_commit_time = " + latestClusteringInstant.requestedTime()).count(),
        "Must not contain any records w/ clustering instant time");
  }

  @Test
  public void testGetPendingClusteringInstantsForPartitions() throws Exception {
    String tableBasePath = basePath + "/pendingClusteringPartitions";
    Properties props = getPropertiesForKeyGen(true);
    HoodieWriteConfig config = getWriteConfig(tableBasePath);
    props.putAll(config.getProps());
    metaClient = HoodieTableMetaClient.newTableBuilder()
        .setTableType(HoodieTableType.COPY_ON_WRITE)
        .setPayloadClass(HoodieAvroPayload.class)
        .fromProperties(props)
        .initTable(HadoopFSUtils.getStorageConfWithCopy(jsc.hadoopConfiguration()), tableBasePath);
    client = new SparkRDDWriteClient(context, config);

    writeData(false, 100, true);
    writeData(false, 100, true);

    // Schedule clustering only (don't execute) — leaves a pending clustering plan
    HoodieClusteringJob hoodieCluster = init(tableBasePath, true, SCHEDULE, false, false);
    assertEquals(0, hoodieCluster.cluster(0));

    metaClient = HoodieTableMetaClient.reload(metaClient);

    // Verify a pending clustering plan exists
    assertTrue(metaClient.getActiveTimeline().getFirstPendingClusterInstant().isPresent());

    // getPendingClusteringInstantsForPartitions should find the instant when queried with matching partitions
    List<HoodieInstant> matchingInstants = HoodieClusteringJob.getPendingClusteringInstantsForPartitions(
        metaClient, Arrays.asList(HoodieTestDataGenerator.DEFAULT_PARTITION_PATHS));
    assertFalse(matchingInstants.isEmpty(),
        "Should find pending clustering instants for data partitions");

    // getPendingClusteringInstantsForPartitions should return empty for non-overlapping partitions
    List<HoodieInstant> noMatchInstants = HoodieClusteringJob.getPendingClusteringInstantsForPartitions(
        metaClient, Collections.singletonList("non/existent/partition"));
    assertTrue(noMatchInstants.isEmpty(),
        "Should not find pending clustering instants for non-existent partition");
  }

  @Test
  public void testExpiredClusteringRolledBackForPartitions() throws Exception {
    String tableBasePath = basePath + "/expiredClusteringRollback";
    Properties props = getPropertiesForKeyGen(true);
    HoodieWriteConfig config = getWriteConfigWithClusteringExpiration(tableBasePath);
    props.putAll(config.getProps());
    metaClient = HoodieTableMetaClient.newTableBuilder()
        .setTableType(HoodieTableType.COPY_ON_WRITE)
        .setPayloadClass(HoodieAvroPayload.class)
        .fromProperties(props)
        .initTable(HadoopFSUtils.getStorageConfWithCopy(jsc.hadoopConfiguration()), tableBasePath);
    client = new SparkRDDWriteClient(context, config);

    writeData(false, 100, true);
    writeData(false, 100, true);

    // Schedule clustering only
    HoodieClusteringJob hoodieCluster = init(tableBasePath, true, SCHEDULE, false, false);
    assertEquals(0, hoodieCluster.cluster(0));

    metaClient = HoodieTableMetaClient.reload(metaClient);
    Option<HoodieInstant> pendingCluster = metaClient.getActiveTimeline().getFirstPendingClusterInstant();
    assertTrue(pendingCluster.isPresent());
    String clusteringInstantTime = pendingCluster.get().requestedTime();

    // No heartbeat file exists (simulates failed/dead clustering job) → heartbeat expired
    // rollbackFailedClusteringForPartitions should roll it back
    try (SparkRDDWriteClient rollbackClient = new SparkRDDWriteClient(context, config)) {
      HoodieClusteringJob.rollbackFailedClusteringForPartitions(
          rollbackClient, metaClient, Arrays.asList(HoodieTestDataGenerator.DEFAULT_PARTITION_PATHS));
    }

    metaClient = HoodieTableMetaClient.reload(metaClient);
    assertFalse(metaClient.getActiveTimeline().getFirstPendingClusterInstant().isPresent(),
        "Pending clustering instant should have been rolled back");
  }

  @Test
  public void testClusteringExpirationSkipsInstantWithActiveHeartbeat() throws Exception {
    String tableBasePath = basePath + "/expirationSkipsActiveHeartbeat";
    Properties props = getPropertiesForKeyGen(true);
    HoodieWriteConfig config = getWriteConfigWithClusteringExpiration(tableBasePath);
    props.putAll(config.getProps());
    metaClient = HoodieTableMetaClient.newTableBuilder()
        .setTableType(HoodieTableType.COPY_ON_WRITE)
        .setPayloadClass(HoodieAvroPayload.class)
        .fromProperties(props)
        .initTable(HadoopFSUtils.getStorageConfWithCopy(jsc.hadoopConfiguration()), tableBasePath);
    client = new SparkRDDWriteClient(context, config);

    writeData(false, 100, true);
    writeData(false, 100, true);

    // Schedule clustering only
    HoodieClusteringJob hoodieCluster = init(tableBasePath, true, SCHEDULE, false, false);
    assertEquals(0, hoodieCluster.cluster(0));

    metaClient = HoodieTableMetaClient.reload(metaClient);
    Option<HoodieInstant> pendingCluster = metaClient.getActiveTimeline().getFirstPendingClusterInstant();
    assertTrue(pendingCluster.isPresent());
    String clusteringInstantTime = pendingCluster.get().requestedTime();

    // Start a heartbeat for the clustering instant (simulates an alive clustering job)
    try (SparkRDDWriteClient rollbackClient = new SparkRDDWriteClient(context, config)) {
      rollbackClient.getHeartbeatClient().start(clusteringInstantTime);

      assertThrows(HoodieException.class, () ->
          HoodieClusteringJob.rollbackFailedClusteringForPartitions(
              rollbackClient, metaClient, Arrays.asList(HoodieTestDataGenerator.DEFAULT_PARTITION_PATHS)));

      rollbackClient.getHeartbeatClient().stop(clusteringInstantTime);
    }

    metaClient = HoodieTableMetaClient.reload(metaClient);
    assertTrue(metaClient.getActiveTimeline().getFirstPendingClusterInstant().isPresent(),
        "Pending clustering instant should NOT be rolled back when heartbeat is active");
  }

  // -------------------------------------------------------------------------
  //  Utilities
  // -------------------------------------------------------------------------

  private HoodieClusteringJob init(String tableBasePath, boolean runSchedule, String scheduleAndExecute, boolean isAutoClean, boolean skipClean) {
    HoodieClusteringJob.Config clusterConfig = buildHoodieClusteringUtilConfig(tableBasePath, runSchedule, scheduleAndExecute, skipClean);
    clusterConfig.configs.add(String.format("%s=%s", "hoodie.datasource.write.row.writer.enable", "false"));
    return new HoodieClusteringJob(jsc, clusterConfig);
  }

  private HoodieClusteringJob getClusteringConfigForPurge(String tableBasePath, boolean runSchedule, String scheduleAndExecute,
                                                          String pendingInstant) {
    HoodieClusteringJob.Config clusterConfig = buildHoodieClusteringUtilConfig(tableBasePath, runSchedule, scheduleAndExecute, false);
    clusterConfig.configs.add(String.format("%s=%s", "hoodie.datasource.write.row.writer.enable", "false"));
    clusterConfig.clusteringInstantTime = pendingInstant;
    return new HoodieClusteringJob(jsc, clusterConfig);
  }

  private HoodieClusteringJob.Config  buildHoodieClusteringUtilConfig(String basePath, boolean runSchedule, String runningMode,
                                                                      boolean skipClean) {
    HoodieClusteringJob.Config config = new HoodieClusteringJob.Config();
    config.basePath = basePath;
    config.runSchedule = runSchedule;
    config.runningMode = runningMode;
    config.configs.add("hoodie.metadata.enable=false");
    config.skipClean = skipClean;
    config.configs.add(String.format("%s=%s", HoodieCleanConfig.CLEANER_COMMITS_RETAINED.key(), 1));
    config.configs.add(String.format("%s=%s", HoodieClusteringConfig.INLINE_CLUSTERING_MAX_COMMITS.key(), 1));
    return config;
  }

  private HoodieWriteConfig getWriteConfig(String tableBasePath) {
    return HoodieWriteConfig.newBuilder()
        .forTable("asyncClustering")
        .withPath(tableBasePath)
        .withSchema(TRIP_EXAMPLE_SCHEMA)
        .withParallelism(2, 2)
        .withMetadataConfig(HoodieMetadataConfig.newBuilder().enable(false).build())
        .withClusteringConfig(HoodieClusteringConfig.newBuilder()
            .withInlineClustering(false)
            .withScheduleInlineClustering(false)
            .withAsyncClustering(false).build())
        .withStorageConfig(HoodieStorageConfig.newBuilder()
            .logFileMaxSize(1024).build())
        .withCleanConfig(HoodieCleanConfig.newBuilder()
            .withCleanerPolicy(HoodieCleaningPolicy.KEEP_LATEST_COMMITS)
            .withAutoClean(false).withAsyncClean(false).build())
        .build();
  }

  private HoodieWriteConfig getWriteConfigWithClusteringExpiration(String tableBasePath) {
    Properties extraProps = new Properties();
    extraProps.setProperty(HoodieClusteringConfig.ENABLE_EXPIRATIONS.key(), "true");
    extraProps.setProperty(HoodieClusteringConfig.EXPIRATION_THRESHOLD_MINS.key(), "0");
    return HoodieWriteConfig.newBuilder()
        .forTable("asyncClustering")
        .withPath(tableBasePath)
        .withSchema(TRIP_EXAMPLE_SCHEMA)
        .withParallelism(2, 2)
        .withMetadataConfig(HoodieMetadataConfig.newBuilder().enable(false).build())
        .withClusteringConfig(HoodieClusteringConfig.newBuilder()
            .withInlineClustering(false)
            .withScheduleInlineClustering(false)
            .withAsyncClustering(false).build())
        .withStorageConfig(HoodieStorageConfig.newBuilder()
            .logFileMaxSize(1024).build())
        .withCleanConfig(HoodieCleanConfig.newBuilder()
            .withCleanerPolicy(HoodieCleaningPolicy.KEEP_LATEST_COMMITS)
            .withFailedWritesCleaningPolicy(HoodieFailedWritesCleaningPolicy.LAZY)
            .withAutoClean(false).withAsyncClean(false).build())
        .withProperties(extraProps)
        .build();
  }

}
