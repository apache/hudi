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

package org.apache.hudi.client.functional;

import org.apache.hudi.avro.model.HoodieCleanMetadata;
import org.apache.hudi.avro.model.HoodieFileStatus;
import org.apache.hudi.bootstrap.SparkParquetBootstrapDataProvider;
import org.apache.hudi.client.HoodieWriteResult;
import org.apache.hudi.client.SparkRDDWriteClient;
import org.apache.hudi.client.bootstrap.BootstrapMode;
import org.apache.hudi.client.bootstrap.ZeroCopyBootstrapPartitionRegistrar;
import org.apache.hudi.client.bootstrap.selector.BootstrapModeSelector;
import org.apache.hudi.client.bootstrap.selector.RegisterOnlyBootstrapModeSelector;
import org.apache.hudi.common.bootstrap.ZeroCopyBootstrapRegistry;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.model.HoodieCleaningPolicy;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.TableSchemaResolver;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.table.timeline.TimelineUtils;
import org.apache.hudi.common.util.ExternalFilePathUtil;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.config.HoodieBootstrapConfig;
import org.apache.hudi.config.HoodieCleanConfig;
import org.apache.hudi.config.HoodieIndexConfig;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.keygen.SimpleKeyGenerator;
import org.apache.hudi.metadata.HoodieBackedTableMetadata;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.StoragePathInfo;
import org.apache.hudi.testutils.HoodieClientTestBase;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.hudi.index.HoodieIndex.IndexType.INMEMORY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Asserts that a table reads partitions registered by zero copy bootstrap, alongside or instead of partitions under the
 * table, with and without the metadata table.
 * <p>
 * The registered partitions belong to a Hive table: its parquet files carry neither the Hudi metadata columns nor the
 * partition column. Registering lists their files without opening them; nothing is copied and nothing is written under
 * the table for them. Their base path is the table's bootstrap base path; the partitions are recorded in
 * {@link ZeroCopyBootstrapRegistry}.
 */
public class TestZeroCopyBootstrapRead extends HoodieClientTestBase {

  private static final String TABLE_NAME = "hudi_table";
  private static final String REGISTERED_PARTITION = "datestr=2022-01-01";
  private static final StructType TABLE_SCHEMA = new StructType()
      .add("id", DataTypes.IntegerType)
      .add("name", DataTypes.StringType)
      .add("datestr", DataTypes.StringType);
  private static final StructType HIVE_FILE_SCHEMA = new StructType()
      .add("id", DataTypes.IntegerType)
      .add("name", DataTypes.StringType);
  private static final String AVRO_SCHEMA = "{\"type\":\"record\",\"name\":\"hudi_table_record\",\"namespace\":\"hoodie.hudi_table\",\"fields\":["
      + "{\"name\":\"id\",\"type\":[\"null\",\"int\"],\"default\":null},"
      + "{\"name\":\"name\",\"type\":[\"null\",\"string\"],\"default\":null},"
      + "{\"name\":\"datestr\",\"type\":[\"null\",\"string\"],\"default\":null}]}";

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testReadOnlyRegisteredPartitions(boolean metadataEnabled) throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    writeHivePartition(hivePath, "datestr=2022-01-01", 101, 102, 103);
    writeHivePartition(hivePath, "datestr=2022-01-02", 104, 105);
    createTable(tablePath);

    register(tablePath, AVRO_SCHEMA, metadataEnabled, false, hivePath, "datestr=2022-01-01", "datestr=2022-01-02");

    assertFalse(storage.exists(new StoragePath(tablePath, "datestr=2022-01-01")), "nothing is written under the table for the partition");
    if (metadataEnabled) {
      assertMetadataTableFilesUnder(tablePath, "datestr=2022-01-01", new StoragePath(hivePath, "datestr=2022-01-01"));
    }
    assertIds(readTable(tablePath, metadataEnabled), 101, 102, 103, 104, 105);
    assertIds(readTable(tablePath, metadataEnabled).where("datestr = '2022-01-02'"), 104, 105);
    assertMetaColumnsNullForRegisteredRows(readTable(tablePath, metadataEnabled));
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testReadOnlyNativePartitions(boolean metadataEnabled) {
    String tablePath = tablePath();
    writeRows(tablePath, metadataEnabled, false, SaveMode.Overwrite, RowFactory.create(1, "alice", "2026-10-01"), RowFactory.create(2, "bob", "2026-10-02"));

    assertIds(readTable(tablePath, metadataEnabled), 1, 2);
    assertIds(readTable(tablePath, metadataEnabled).where("datestr = '2026-10-02'"), 2);
  }

  /**
   * Partitions under both base paths, registered after the table has native partitions and followed by another native
   * write. With the metadata table, it is compacted after every commit.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testReadRegisteredAndNativePartitions(boolean metadataEnabled) throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    writeHivePartition(hivePath, "datestr=2022-01-01", 101, 102, 103);
    writeRows(tablePath, metadataEnabled, false, SaveMode.Overwrite, RowFactory.create(1, "alice", "2026-10-01"), RowFactory.create(2, "bob", "2026-10-01"));

    register(tablePath, tableSchema(tablePath), metadataEnabled, false, hivePath, "datestr=2022-01-01");
    writeRows(tablePath, metadataEnabled, false, SaveMode.Append, RowFactory.create(3, "carol", "2026-10-02"));

    assertIds(readTable(tablePath, metadataEnabled), 1, 2, 3, 101, 102, 103);
    assertIds(readTable(tablePath, metadataEnabled).where("datestr = '2022-01-01'"), 101, 102, 103);
    assertIds(readTable(tablePath, metadataEnabled).where("datestr >= '2026-10-01'"), 1, 2, 3);
    assertMetaColumnsNullForRegisteredRows(readTable(tablePath, metadataEnabled));
  }

  /**
   * A registration whose instant never completes leaves its registry snapshot behind; readers keep the previous one.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testIncompleteRegistrationIsNotVisible(boolean metadataEnabled) throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    writeHivePartition(hivePath, "datestr=2022-01-01", 101, 102);
    writeHivePartition(hivePath, "datestr=2022-01-02", 103);
    createTable(tablePath);
    register(tablePath, AVRO_SCHEMA, metadataEnabled, false, hivePath, "datestr=2022-01-01");

    try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient<>(context, writeConfig(tablePath, AVRO_SCHEMA, metadataEnabled, false))) {
      HoodieTableMetaClient tableMetaClient = reloadMetaClient(tablePath);
      String pendingInstant = client.startCommit(HoodieTimeline.REPLACE_COMMIT_ACTION, tableMetaClient);
      ZeroCopyBootstrapRegistry.load(tableMetaClient)
          .withPartitions(Collections.singletonList("datestr=2022-01-02"), pendingInstant)
          .write(tableMetaClient, pendingInstant);
    }

    assertEquals(Collections.singleton("datestr=2022-01-01"), ZeroCopyBootstrapRegistry.load(reloadMetaClient(tablePath)).getPartitionPaths());
    assertIds(readTable(tablePath, metadataEnabled), 101, 102);
  }

  /**
   * Partitions registered while the table has no metadata table are picked up when it is initialized from a listing.
   */
  @Test
  public void testMetadataTableInitializedFromListingIncludesRegisteredPartitions() throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    writeHivePartition(hivePath, "datestr=2022-01-01", 101, 102, 103);
    writeRows(tablePath, false, false, SaveMode.Overwrite, RowFactory.create(1, "alice", "2026-10-01"));
    register(tablePath, tableSchema(tablePath), false, false, hivePath, "datestr=2022-01-01");

    writeRows(tablePath, true, false, SaveMode.Append, RowFactory.create(2, "bob", "2026-10-02"));

    assertTrue(reloadMetaClient(tablePath).getTableConfig().isMetadataTableAvailable());
    assertMetadataTableFilesUnder(tablePath, "datestr=2022-01-01", new StoragePath(hivePath, "datestr=2022-01-01"));
    assertIds(readTable(tablePath, true), 1, 2, 101, 102, 103);
  }

  @Test
  public void testWriteToRegisteredPartitionIsRejected() throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    writeHivePartition(hivePath, "datestr=2022-01-01", 101);
    writeRows(tablePath, true, false, SaveMode.Overwrite, RowFactory.create(1, "alice", "2026-10-01"));
    register(tablePath, tableSchema(tablePath), true, false, hivePath, "datestr=2022-01-01");

    Exception e = assertThrows(Exception.class,
        () -> writeRows(tablePath, true, false, SaveMode.Append, RowFactory.create(2, "bob", "2022-01-01")));
    assertTrue(rootCauseMessage(e).contains("registered by zero copy bootstrap"), rootCauseMessage(e));
    assertIds(readTable(tablePath, true), 1, 101);
  }

  /**
   * Only the files partition of the metadata table is supported: registering into a table with column stats or
   * partition stats is rejected, and so is enabling them once partitions are registered.
   */
  @Test
  public void testStatsIndexesAreRejected() throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    writeHivePartition(hivePath, "datestr=2022-01-01", 101);
    writeRows(tablePath, true, true, SaveMode.Overwrite, RowFactory.create(1, "alice", "2026-10-01"));
    Exception e = assertThrows(Exception.class, () -> register(tablePath, tableSchema(tablePath), true, true, hivePath, "datestr=2022-01-01"));
    assertTrue(rootCauseMessage(e).contains("supports only the files partition"), rootCauseMessage(e));
    assertFalse(reloadMetaClient(tablePath).getTableConfig().isZeroCopyBootstrapEnabled(), "a rejected registration leaves the table config alone");
    assertFalse(reloadMetaClient(tablePath).getTableConfig().getBootstrapBasePath().isPresent());

    String otherTablePath = basePath + "/other_table";
    writeRows(otherTablePath, true, false, SaveMode.Overwrite, RowFactory.create(1, "alice", "2026-10-01"));
    register(otherTablePath, tableSchema(otherTablePath), true, false, hivePath, "datestr=2022-01-01");
    e = assertThrows(Exception.class, () -> writeRows(otherTablePath, true, true, SaveMode.Append, RowFactory.create(2, "bob", "2026-10-02")));
    assertTrue(rootCauseMessage(e).contains("supports only the files partition"), rootCauseMessage(e));
    assertIds(readTable(otherTablePath, true), 1, 101);
  }

  /**
   * Reading with data skipping options, but no stats index, keeps registered partitions.
   */
  @Test
  public void testDataSkippingKeepsRegisteredPartitions() throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    givenRegisteredAndNativePartition(tablePath, hivePath, true, false);

    Dataset<Row> table = readWithDataSkipping(tablePath);
    assertIds(table.where("id > 100"), 101, 102, 103);
    assertIds(table.where("name = 'name_102'"), 102);
    assertIds(table.where("datestr = '2022-01-01' and id >= 102"), 102, 103);
  }

  /**
   * Registered partitions are read-only: dropping one is rejected, and so is overwriting one.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testDeletePartitionAndOverwriteOfRegisteredPartitionAreRejected(boolean metadataEnabled) throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    List<StoragePathInfo> hiveFiles = givenRegisteredAndNativePartition(tablePath, hivePath, metadataEnabled, false);

    try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient<>(context, cleanConfig(tablePath, metadataEnabled, false))) {
      String instantTime = client.startCommit(HoodieTimeline.REPLACE_COMMIT_ACTION);
      Exception e = assertThrows(Exception.class, () -> {
        HoodieWriteResult result = client.deletePartitions(Collections.singletonList(REGISTERED_PARTITION), instantTime);
        client.commit(instantTime, jsc.parallelize(result.getWriteStatuses().collect(), 1), Option.empty(),
            HoodieTimeline.REPLACE_COMMIT_ACTION, result.getPartitionToReplaceFileIds(), Option.empty());
      });
      assertTrue(rootCauseMessage(e).contains("registered by zero copy bootstrap"), rootCauseMessage(e));
    }
    Exception e = assertThrows(Exception.class,
        () -> writeRows(tablePath, metadataEnabled, false, "insert_overwrite", SaveMode.Append, RowFactory.create(201, "bob", "2022-01-01")));
    assertTrue(rootCauseMessage(e).contains("registered by zero copy bootstrap"), rootCauseMessage(e));

    assertTrue(ZeroCopyBootstrapRegistry.load(reloadMetaClient(tablePath)).contains(REGISTERED_PARTITION));
    assertFalse(storage.exists(new StoragePath(tablePath, REGISTERED_PARTITION)), "nothing is written under the table for the partition");
    assertHiveFilesExist(hiveFiles);
    assertIds(readTable(tablePath, metadataEnabled), 1, 101, 102, 103);
  }

  /**
   * Unregistering a partition takes it out of the table without deleting its files. The cleaner then removes its
   * replaced file groups from the metadata table, again without deleting the files where they live.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testUnregisterPartition(boolean metadataEnabled) throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    List<StoragePathInfo> hiveFiles = givenRegisteredAndNativePartition(tablePath, hivePath, metadataEnabled, false);

    HoodieCleanMetadata cleanMetadata;
    try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient<>(context, cleanConfig(tablePath, metadataEnabled, false))) {
      ZeroCopyBootstrapPartitionRegistrar.unregister(client, Collections.singletonList(REGISTERED_PARTITION));
      assertFalse(ZeroCopyBootstrapRegistry.load(reloadMetaClient(tablePath)).contains(REGISTERED_PARTITION));
      assertIds(readTable(tablePath, metadataEnabled), 1);
      cleanMetadata = client.clean();
    }

    if (metadataEnabled) {
      // The metadata table still lists the replaced files until they are cleaned; without it nothing lists them.
      assertNotNull(cleanMetadata, "the replaced registered file groups are eligible to clean");
      List<String> cleaned = cleanMetadata.getPartitionMetadata().get(REGISTERED_PARTITION).getSuccessDeleteFiles();
      assertEquals(parquetFileCount(hiveFiles), cleaned.size(), cleaned.toString());
      assertTrue(cleaned.stream().allMatch(ExternalFilePathUtil::isExternallyCreatedFile), cleaned.toString());
      assertTrue(metadataTableFiles(tablePath, REGISTERED_PARTITION).isEmpty());
    }
    assertHiveFilesExist(hiveFiles);
    assertIds(readTable(tablePath, metadataEnabled), 1);

    try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient<>(context, cleanConfig(tablePath, metadataEnabled, false))) {
      Exception e = assertThrows(Exception.class,
          () -> ZeroCopyBootstrapPartitionRegistrar.unregister(client, Collections.singletonList(REGISTERED_PARTITION)));
      assertTrue(rootCauseMessage(e).contains("not registered"), rootCauseMessage(e));
    }
    // its files would get the file ids of the replaced file groups, and stay hidden
    Exception e = assertThrows(Exception.class, () -> register(tablePath, tableSchema(tablePath), metadataEnabled, false, hivePath, REGISTERED_PARTITION));
    assertTrue(rootCauseMessage(e).contains("were unregistered at"), rootCauseMessage(e));
  }

  /**
   * Registration is repeatable with other partitions at other times; a partition already registered, or already under
   * the table, cannot be registered, and neither can a partition of another source base path.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testRepeatedRegistrationAndItsValidations(boolean metadataEnabled) throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    writeHivePartition(hivePath, "datestr=2022-01-01", 101, 102);
    writeHivePartition(hivePath, "datestr=2022-01-02", 103);
    writeHivePartition(hivePath, "datestr=2026-10-01", 104);
    writeRows(tablePath, metadataEnabled, false, SaveMode.Overwrite, RowFactory.create(1, "alice", "2026-10-01"));

    register(tablePath, tableSchema(tablePath), metadataEnabled, false, hivePath, "datestr=2022-01-01");
    writeRows(tablePath, metadataEnabled, false, SaveMode.Append, RowFactory.create(2, "bob", "2026-10-02"));
    register(tablePath, tableSchema(tablePath), metadataEnabled, false, hivePath, "datestr=2022-01-02");

    HoodieTableMetaClient metaClient = reloadMetaClient(tablePath);
    assertEquals(new HashSet<>(Arrays.asList("datestr=2022-01-01", "datestr=2022-01-02")),
        ZeroCopyBootstrapRegistry.load(metaClient).getPartitionPaths());
    assertEquals(new StoragePath(hivePath), new StoragePath(metaClient.getTableConfig().getBootstrapBasePath().get()));
    assertIds(readTable(tablePath, metadataEnabled), 1, 2, 101, 102, 103);

    Exception e = assertThrows(Exception.class, () -> register(tablePath, tableSchema(tablePath), metadataEnabled, false, hivePath, "datestr=2022-01-01"));
    assertTrue(rootCauseMessage(e).contains("already registered"), rootCauseMessage(e));
    e = assertThrows(Exception.class, () -> register(tablePath, tableSchema(tablePath), metadataEnabled, false, hivePath, "datestr=2026-10-01"));
    assertTrue(rootCauseMessage(e).contains("already exists under the table"), rootCauseMessage(e));
    e = assertThrows(Exception.class, () -> register(tablePath, tableSchema(tablePath), metadataEnabled, false, basePath + "/other_source", "datestr=2021-01-01"));
    assertTrue(rootCauseMessage(e).contains("bootstrap base path"), rootCauseMessage(e));
    assertIds(readTable(tablePath, metadataEnabled), 1, 2, 101, 102, 103);
  }

  /**
   * Without the metadata table nothing reads the registered files from the commit, so registering does not list them;
   * the commit still names the partitions, which is what incremental meta sync reads.
   */
  @Test
  public void testRegistrationWithoutMetadataTableNamesPartitionsOnly() throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    writeHivePartition(hivePath, REGISTERED_PARTITION, 101, 102);
    createTable(tablePath);

    register(tablePath, AVRO_SCHEMA, false, false, hivePath, REGISTERED_PARTITION);

    HoodieTableMetaClient metaClient = reloadMetaClient(tablePath);
    HoodieTimeline completed = metaClient.getActiveTimeline().getCommitsTimeline().filterCompletedInstants();
    HoodieCommitMetadata metadata = TimelineUtils.getCommitMetadata(completed.lastInstant().get(), completed);
    assertEquals(Collections.singleton(REGISTERED_PARTITION), metadata.getPartitionToWriteStats().keySet());
    assertTrue(metadata.getPartitionToWriteStats().get(REGISTERED_PARTITION).isEmpty());
    assertEquals(Collections.singletonList(REGISTERED_PARTITION), TimelineUtils.getWrittenPartitions(completed));
    assertIds(readTable(tablePath, false), 101, 102);
  }

  /**
   * Bootstrap with {@link RegisterOnlyBootstrapModeSelector} registers every partition of the bootstrap base path. Their
   * files are never opened, so the schema comes from the write config.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testRegisterOnlyBootstrap(boolean metadataEnabled) throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    writeHivePartition(hivePath, "datestr=2022-01-01", 101, 102);
    writeHivePartition(hivePath, "datestr=2022-01-02", 103);
    createBootstrapTable(tablePath, hivePath);

    try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient<>(context,
        bootstrapConfig(tablePath, hivePath, AVRO_SCHEMA, metadataEnabled, RegisterOnlyBootstrapModeSelector.class.getName()))) {
      client.bootstrap(Option.empty());
    }

    assertEquals(new HashSet<>(Arrays.asList("datestr=2022-01-01", "datestr=2022-01-02")),
        ZeroCopyBootstrapRegistry.load(reloadMetaClient(tablePath)).getPartitionPaths());
    assertFalse(storage.exists(new StoragePath(tablePath, "datestr=2022-01-01")));
    assertIds(readTable(tablePath, metadataEnabled), 101, 102, 103);
    assertIds(readTable(tablePath, metadataEnabled).where("datestr = '2022-01-02'"), 103);

    // bootstrapping again registers only the partitions not registered yet; their files are never read for a schema
    writeHivePartition(hivePath, "datestr=2022-01-03", 104);
    try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient<>(context,
        bootstrapConfig(tablePath, hivePath, null, metadataEnabled, RegisterOnlyBootstrapModeSelector.class.getName()))) {
      Exception e = assertThrows(Exception.class, () -> client.bootstrap(Option.empty()));
      assertTrue(rootCauseMessage(e).contains("schema must be provided"), rootCauseMessage(e));
    }
    try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient<>(context,
        bootstrapConfig(tablePath, hivePath, AVRO_SCHEMA, metadataEnabled, RegisterOnlyBootstrapModeSelector.class.getName()))) {
      client.bootstrap(Option.empty());
      // nothing left to register: a no-op
      client.bootstrap(Option.empty());
    }
    assertEquals(new HashSet<>(Arrays.asList("datestr=2022-01-01", "datestr=2022-01-02", "datestr=2022-01-03")),
        ZeroCopyBootstrapRegistry.load(reloadMetaClient(tablePath)).getPartitionPaths());
    assertIds(readTable(tablePath, metadataEnabled), 101, 102, 103, 104);
  }

  /**
   * One bootstrap rewrites some partitions and registers others. The schema is read from a rewritten partition only:
   * the registered partition holds a file that is not parquet at all, standing in for an archived object.
   */
  @Test
  public void testBootstrapMixingFullRecordAndRegisterOnly() throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    sparkSession.createDataFrame(Arrays.asList(RowFactory.create(1, "alice", "2026-10-01"), RowFactory.create(2, "bob", "2026-10-01")), TABLE_SCHEMA)
        .write().mode(SaveMode.Overwrite).parquet(new StoragePath(hivePath, "datestr=2026-10-01").toString());
    StoragePath unreadable = new StoragePath(hivePath, "datestr=2021-01-01/part-00000-archived.parquet");
    try (OutputStream out = storage.create(unreadable, true)) {
      out.write("not a parquet file".getBytes(StandardCharsets.UTF_8));
    }
    createBootstrapTable(tablePath, hivePath);

    try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient<>(context,
        bootstrapConfig(tablePath, hivePath, null, true, FullRecordUnlessColdSelector.class.getName()))) {
      client.bootstrap(Option.empty());
    }

    HoodieTableMetaClient metaClient = reloadMetaClient(tablePath);
    assertEquals(Collections.singleton("datestr=2021-01-01"), ZeroCopyBootstrapRegistry.load(metaClient).getPartitionPaths());
    assertTrue(storage.exists(new StoragePath(tablePath, "datestr=2026-10-01")), "the full record partition is rewritten under the table");
    assertMetadataTableFilesUnder(tablePath, "datestr=2021-01-01", new StoragePath(hivePath, "datestr=2021-01-01"));
    assertIds(readTable(tablePath, true).where("datestr = '2026-10-01'"), 1, 2);
  }

  /**
   * Rewrites every partition except the cold ones of 2021, which it registers in place.
   */
  public static class FullRecordUnlessColdSelector extends BootstrapModeSelector {
    public FullRecordUnlessColdSelector(HoodieWriteConfig writeConfig) {
      super(writeConfig);
    }

    @Override
    public Map<BootstrapMode, List<String>> select(List<Pair<String, List<HoodieFileStatus>>> partitions) {
      return partitions.stream().map(Pair::getKey).collect(Collectors.groupingBy(
          partition -> partition.startsWith("datestr=2021") ? BootstrapMode.REGISTER_ONLY : BootstrapMode.FULL_RECORD));
    }
  }

  /**
   * An unregistration that fails after writing its registry snapshot leaves the snapshot for a pending instant. Rolling
   * it back deletes the snapshot, so the partition stays registered even once the instant is older than the timeline.
   */
  @Test
  public void testRollbackOfUnregisteringCommitDeletesItsSnapshot() throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    givenRegisteredAndNativePartition(tablePath, hivePath, true, false);

    try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient<>(context, cleanConfig(tablePath, true, false))) {
      String instantTime = client.startCommit(HoodieTimeline.REPLACE_COMMIT_ACTION);
      HoodieTableMetaClient metaClient = reloadMetaClient(tablePath);
      metaClient.getActiveTimeline().transitionReplaceRequestedToInflight(
          metaClient.createNewInstant(HoodieInstant.State.REQUESTED, HoodieTimeline.REPLACE_COMMIT_ACTION, instantTime), Option.empty());
      ZeroCopyBootstrapRegistry.load(metaClient).withoutPartitions(Collections.singletonList(REGISTERED_PARTITION)).write(metaClient, instantTime);
      StoragePath snapshot = new StoragePath(tablePath, HoodieTableMetaClient.ZERO_COPY_BOOTSTRAP_FOLDER_PATH + "/" + instantTime + ".json");
      assertTrue(storage.exists(snapshot));

      client.rollback(instantTime);

      assertFalse(storage.exists(snapshot));
    }
    assertTrue(ZeroCopyBootstrapRegistry.load(reloadMetaClient(tablePath)).contains(REGISTERED_PARTITION));
    assertIds(readTable(tablePath, true), 1, 101, 102, 103);
  }

  private List<StoragePathInfo> givenRegisteredAndNativePartition(String tablePath, String hivePath, boolean metadataEnabled, boolean statsEnabled)
      throws Exception {
    writeHivePartition(hivePath, REGISTERED_PARTITION, 101, 102, 103);
    writeRows(tablePath, metadataEnabled, statsEnabled, SaveMode.Overwrite, RowFactory.create(1, "alice", "2026-10-01"));
    register(tablePath, tableSchema(tablePath), metadataEnabled, statsEnabled, hivePath, REGISTERED_PARTITION);
    return storage.listDirectEntries(new StoragePath(hivePath, REGISTERED_PARTITION));
  }

  private HoodieWriteConfig cleanConfig(String tablePath, boolean metadataEnabled, boolean statsEnabled) throws Exception {
    return HoodieWriteConfig.newBuilder().withProperties(writeConfig(tablePath, tableSchema(tablePath), metadataEnabled, statsEnabled).getProps())
        .withCleanConfig(HoodieCleanConfig.newBuilder().withAutoClean(false)
            .withCleanerPolicy(HoodieCleaningPolicy.KEEP_LATEST_FILE_VERSIONS).retainFileVersions(1).build())
        .build();
  }

  private List<StoragePathInfo> metadataTableFiles(String tablePath, String partition) throws Exception {
    try (HoodieBackedTableMetadata tableMetadata = new HoodieBackedTableMetadata(context, storage, metadataConfig(true, false), tablePath, true)) {
      return tableMetadata.getAllFilesInPartition(new StoragePath(tablePath, partition));
    }
  }

  private void assertHiveFilesExist(List<StoragePathInfo> hiveFiles) throws IOException {
    for (StoragePathInfo hiveFile : hiveFiles) {
      assertTrue(storage.exists(hiveFile.getPath()), "registered file must not be deleted: " + hiveFile.getPath());
    }
  }

  private static long parquetFileCount(List<StoragePathInfo> files) {
    return files.stream().filter(file -> file.getPath().getName().endsWith(".parquet")).count();
  }

  private void register(String tablePath, String schema, boolean metadataEnabled, boolean statsEnabled, String externalBasePath, String... partitions) {
    try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient<>(context, writeConfig(tablePath, schema, metadataEnabled, statsEnabled))) {
      ZeroCopyBootstrapPartitionRegistrar.register(client, Option.of(externalBasePath), Arrays.asList(partitions));
    }
  }

  private HoodieWriteConfig writeConfig(String tablePath, String schema, boolean metadataEnabled, boolean statsEnabled) {
    return HoodieWriteConfig.newBuilder()
        .withPath(tablePath)
        .forTable(TABLE_NAME)
        .withSchema(schema)
        .withIndexConfig(HoodieIndexConfig.newBuilder().withIndexType(INMEMORY).build())
        .withEmbeddedTimelineServerEnabled(false)
        .withMetadataConfig(metadataConfig(metadataEnabled, statsEnabled))
        .build();
  }

  private void createTable(String tablePath) throws IOException {
    HoodieTableMetaClient.newTableBuilder()
        .setTableType(HoodieTableType.COPY_ON_WRITE)
        .setTableName(TABLE_NAME)
        .setRecordKeyFields("id")
        .setPartitionFields("datestr")
        .setHiveStylePartitioningEnable(true)
        .initTable(storageConf, tablePath);
  }

  private void createBootstrapTable(String tablePath, String hivePath) throws IOException {
    HoodieTableMetaClient.newTableBuilder()
        .setTableType(HoodieTableType.COPY_ON_WRITE)
        .setTableName(TABLE_NAME)
        .setRecordKeyFields("id")
        .setPartitionFields("datestr")
        .setHiveStylePartitioningEnable(true)
        .setBootstrapBasePath(hivePath)
        .initTable(storageConf, tablePath);
  }

  private HoodieWriteConfig bootstrapConfig(String tablePath, String hivePath, String schema, boolean metadataEnabled, String selector) {
    HoodieWriteConfig.Builder builder = HoodieWriteConfig.newBuilder()
        .withPath(tablePath)
        .forTable(TABLE_NAME)
        .withIndexConfig(HoodieIndexConfig.newBuilder().withIndexType(INMEMORY).build())
        .withEmbeddedTimelineServerEnabled(false)
        .withMetadataConfig(metadataConfig(metadataEnabled, false))
        .withBootstrapConfig(HoodieBootstrapConfig.newBuilder()
            .withBootstrapBasePath(hivePath)
            .withBootstrapModeSelector(selector)
            .withFullBootstrapInputProvider(SparkParquetBootstrapDataProvider.class.getName())
            .withBootstrapParallelism(2)
            .build());
    if (schema != null) {
      builder.withSchema(schema);
    }
    builder.withProps(Collections.singletonMap("hoodie.datasource.write.recordkey.field", "id"));
    builder.withProps(Collections.singletonMap("hoodie.datasource.write.partitionpath.field", "datestr"));
    builder.withProps(Collections.singletonMap("hoodie.datasource.write.hive_style_partitioning", "true"));
    builder.withProps(Collections.singletonMap("hoodie.datasource.write.keygenerator.class", SimpleKeyGenerator.class.getName()));
    builder.withProps(Collections.singletonMap("hoodie.datasource.write.precombine.field", "id"));
    builder.withProps(Collections.singletonMap("hoodie.table.ordering.fields", "id"));
    return builder.build();
  }

  private void assertMetadataTableFilesUnder(String tablePath, String partition, StoragePath expectedDirectory) throws Exception {
    try (HoodieBackedTableMetadata tableMetadata = new HoodieBackedTableMetadata(context, storage, metadataConfig(true, false), tablePath, true)) {
      List<StoragePathInfo> files = tableMetadata.getAllFilesInPartition(new StoragePath(tablePath, partition));
      assertFalse(files.isEmpty(), partition);
      assertTrue(files.stream().allMatch(file -> file.getPath().getParent().equals(expectedDirectory)), files.toString());
    }
  }

  private static void assertIds(Dataset<Row> rows, Integer... expectedIds) {
    Set<Integer> ids = rows.collectAsList().stream().map(row -> row.<Integer>getAs("id")).collect(Collectors.toSet());
    assertEquals(new HashSet<>(Arrays.asList(expectedIds)), ids);
  }

  private static void assertMetaColumnsNullForRegisteredRows(Dataset<Row> table) {
    List<Row> registeredRows = table.where("id > 100").collectAsList();
    assertFalse(registeredRows.isEmpty());
    for (Row row : registeredRows) {
      assertNull(row.getAs("_hoodie_record_key"));
      assertNull(row.getAs("_hoodie_commit_time"));
    }
  }

  private static String rootCauseMessage(Throwable e) {
    StringBuilder messages = new StringBuilder();
    for (Throwable cause = e; cause != null; cause = cause.getCause()) {
      messages.append(cause.getMessage()).append(" | ");
    }
    return messages.toString();
  }

  private Dataset<Row> readTable(String tablePath, boolean metadataEnabled) {
    return sparkSession.read().format("hudi")
        .option(HoodieMetadataConfig.ENABLE.key(), String.valueOf(metadataEnabled))
        .load(tablePath);
  }

  private Dataset<Row> readWithDataSkipping(String tablePath) {
    return sparkSession.read().format("hudi")
        .option(HoodieMetadataConfig.ENABLE.key(), "true")
        .option(HoodieMetadataConfig.ENABLE_METADATA_INDEX_COLUMN_STATS.key(), "true")
        .option("hoodie.enable.data.skipping", "true")
        .load(tablePath);
  }

  private void writeRows(String tablePath, boolean metadataEnabled, boolean statsEnabled, SaveMode saveMode, Row... rows) {
    writeRows(tablePath, metadataEnabled, statsEnabled, "insert", saveMode, rows);
  }

  private void writeRows(String tablePath, boolean metadataEnabled, boolean statsEnabled, String operation, SaveMode saveMode, Row... rows) {
    sparkSession.createDataFrame(Arrays.asList(rows), TABLE_SCHEMA).write().format("hudi")
        .option("hoodie.table.name", TABLE_NAME)
        .option("hoodie.datasource.write.recordkey.field", "id")
        .option("hoodie.datasource.write.partitionpath.field", "datestr")
        .option("hoodie.datasource.write.hive_style_partitioning", "true")
        .option("hoodie.datasource.write.operation", operation)
        .option("hoodie.embed.timeline.server", "false")
        .option(HoodieMetadataConfig.ENABLE.key(), String.valueOf(metadataEnabled))
        .option(HoodieMetadataConfig.ENABLE_METADATA_INDEX_COLUMN_STATS.key(), String.valueOf(statsEnabled))
        .option(HoodieMetadataConfig.ENABLE_METADATA_INDEX_PARTITION_STATS.key(), String.valueOf(statsEnabled))
        .option(HoodieMetadataConfig.COMPACT_NUM_DELTA_COMMITS.key(), "1")
        .mode(saveMode)
        .save(tablePath);
  }

  private void writeHivePartition(String hivePath, String partition, Integer... ids) {
    List<Row> rows = Arrays.stream(ids).map(id -> RowFactory.create(id, "name_" + id)).collect(Collectors.toList());
    sparkSession.createDataFrame(rows, HIVE_FILE_SCHEMA).repartition(2)
        .write().mode(SaveMode.Overwrite).parquet(new StoragePath(hivePath, partition).toString());
  }

  private String tableSchema(String tablePath) throws Exception {
    return new TableSchemaResolver(reloadMetaClient(tablePath)).getTableSchema(false).toString();
  }

  private static HoodieMetadataConfig metadataConfig(boolean metadataEnabled, boolean statsEnabled) {
    return HoodieMetadataConfig.newBuilder()
        .enable(metadataEnabled)
        .withMetadataIndexColumnStats(statsEnabled)
        .withMetadataIndexPartitionStats(statsEnabled)
        .withMaxNumDeltaCommitsBeforeCompaction(1)
        .build();
  }

  private HoodieTableMetaClient reloadMetaClient(String tablePath) {
    return HoodieTableMetaClient.builder().setConf(storageConf).setBasePath(tablePath).build();
  }

  private String tablePath() {
    return basePath + "/" + TABLE_NAME;
  }

  private String hivePath() {
    return basePath + "/hive_table";
  }
}
