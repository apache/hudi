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
import org.apache.hudi.avro.model.HoodieRollbackRequest;
import org.apache.hudi.bootstrap.SparkParquetBootstrapDataProvider;
import org.apache.hudi.client.HoodieWriteResult;
import org.apache.hudi.client.SparkRDDWriteClient;
import org.apache.hudi.client.bootstrap.BootstrapMode;
import org.apache.hudi.client.bootstrap.ZeroCopyBootstrapPartitionRegistrar;
import org.apache.hudi.client.bootstrap.selector.BootstrapModeSelector;
import org.apache.hudi.client.bootstrap.selector.RegisterOnlyBootstrapModeSelector;
import org.apache.hudi.common.bootstrap.ZeroCopyBootstrapRegistry;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.engine.HoodieEngineContext;
import org.apache.hudi.common.model.HoodieCleaningPolicy;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.HoodieFileFormat;
import org.apache.hudi.common.model.HoodiePartitionMetadata;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaType;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.HoodieTableVersion;
import org.apache.hudi.common.table.TableSchemaResolver;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.table.timeline.TimelineUtils;
import org.apache.hudi.common.testutils.InProcessTimeGenerator;
import org.apache.hudi.common.util.ExternalFilePathUtil;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.config.HoodieBootstrapConfig;
import org.apache.hudi.config.HoodieCleanConfig;
import org.apache.hudi.config.HoodieIndexConfig;
import org.apache.hudi.config.HoodieTTLConfig;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.hadoop.HoodieParquetInputFormat;
import org.apache.hudi.index.HoodieIndex;
import org.apache.hudi.keygen.SimpleKeyGenerator;
import org.apache.hudi.metadata.HoodieBackedTableMetadata;
import org.apache.hudi.metadata.HoodieTableMetadataUtil;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.StoragePathInfo;
import org.apache.hudi.table.HoodieSparkTable;
import org.apache.hudi.table.HoodieTable;
import org.apache.hudi.table.action.bootstrap.SparkBootstrapCommitActionExecutor;
import org.apache.hudi.table.action.rollback.ListingBasedRollbackStrategy;
import org.apache.hudi.table.action.ttl.strategy.PartitionTTLStrategy;
import org.apache.hudi.testutils.HoodieClientTestBase;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.mapred.FileInputFormat;
import org.apache.hadoop.mapred.JobConf;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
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
   * Hive names its files without an extension, e.g. {@code 000000_0}: such files are registered and read too.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testFilesWithoutExtensionAreRegistered(boolean metadataEnabled) throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    writeHivePartition(hivePath, REGISTERED_PARTITION, 101, 102, 103);
    StoragePath partitionPath = new StoragePath(hivePath, REGISTERED_PARTITION);
    int renamed = 0;
    for (StoragePathInfo file : storage.listDirectEntries(partitionPath)) {
      if (file.getPath().getName().endsWith(".parquet")) {
        assertTrue(storage.rename(file.getPath(), new StoragePath(partitionPath, String.format("%06d_0", renamed++))));
      }
    }
    assertTrue(renamed > 0);
    createTable(tablePath);

    register(tablePath, AVRO_SCHEMA, metadataEnabled, false, hivePath, REGISTERED_PARTITION);

    assertIds(readTable(tablePath, metadataEnabled), 101, 102, 103);
  }

  /**
   * Files in a subdirectory of a registered partition would be silently left out, so registering it is rejected.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testPartitionWithSubdirectoryIsRejected(boolean metadataEnabled) throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    writeHivePartition(hivePath, REGISTERED_PARTITION, 101);
    writeHivePartition(hivePath, REGISTERED_PARTITION + "/HIVE_UNION_SUBDIR_1", 102);
    createTable(tablePath);

    Exception e = assertThrows(Exception.class, () -> register(tablePath, AVRO_SCHEMA, metadataEnabled, false, hivePath, REGISTERED_PARTITION));
    assertTrue(rootCauseMessage(e).contains("has a subdirectory"), rootCauseMessage(e));
  }

  /**
   * A partition path that does not match the table's partitioning would read wrong partition values.
   */
  @Test
  public void testPartitionLayoutMismatchIsRejected() throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    writeHivePartition(hivePath, "2022-01-01", 101);
    writeHivePartition(hivePath, "datestr=2022-01-02/hh=01", 102);
    createTable(tablePath);

    for (String partition : Arrays.asList("2022-01-01", "datestr=2022-01-02/hh=01", "dt=2022-01-02", "/datestr=2022-01-02")) {
      Exception e = assertThrows(Exception.class, () -> register(tablePath, AVRO_SCHEMA, true, false, hivePath, partition));
      assertTrue(rootCauseMessage(e).contains("does not match the table's partitioning"), partition + ": " + rootCauseMessage(e));
    }
  }

  /**
   * A filter composes the partition path from the value, so a partition whose name is escaped differently from what the
   * table writes would be left out of the result.
   */
  @Test
  public void testPartitionEscapedUnlikeTheTableIsRejected() throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    writeHivePartition(hivePath, "datestr=a%23b", 101, 102);
    createTable(tablePath);
    Exception e = assertThrows(Exception.class, () -> register(tablePath, AVRO_SCHEMA, true, false, hivePath, "datestr=a%23b"));
    assertTrue(rootCauseMessage(e).contains("filters on its value a#b would not find it"), rootCauseMessage(e));
    assertFalse(reloadMetaClient(tablePath).getTableConfig().isRegisterOnlyBootstrapEnabled());

    String encodedTablePath = tablePath + "_encoded";
    HoodieTableMetaClient.newTableBuilder()
        .setTableType(HoodieTableType.COPY_ON_WRITE)
        .setTableName(TABLE_NAME)
        .setRecordKeyFields("id")
        .setPartitionFields("datestr")
        .setHiveStylePartitioningEnable(true)
        .setUrlEncodePartitioning(true)
        .initTable(storageConf, encodedTablePath);
    e = assertThrows(Exception.class, () -> register(encodedTablePath, AVRO_SCHEMA, true, false, hivePath, "datestr=a#b"));
    assertTrue(rootCauseMessage(e).contains("filters on its value a#b would not find it"), rootCauseMessage(e));
    register(encodedTablePath, AVRO_SCHEMA, true, false, hivePath, "datestr=a%23b");
    assertIds(readTable(encodedTablePath, true).where("datestr = 'a#b'"), 101, 102);
    assertIds(readTable(encodedTablePath, false).where("datestr = 'a#b'"), 101, 102);
  }

  /**
   * Truncating a table deletes its base path, and with it a source under it.
   */
  @Test
  public void testSourceOverlappingTheTableIsRejected() throws Exception {
    String tablePath = tablePath();
    createTable(tablePath);

    for (String sourcePath : Arrays.asList(tablePath, tablePath + "/source", "file:" + tablePath + "/source", basePath)) {
      writeHivePartition(sourcePath, REGISTERED_PARTITION, 101);
      Exception e = assertThrows(Exception.class, () -> register(tablePath, AVRO_SCHEMA, true, false, sourcePath, REGISTERED_PARTITION));
      assertTrue(rootCauseMessage(e).contains("overlaps the table base path"), sourcePath + ": " + rootCauseMessage(e));
      assertFalse(reloadMetaClient(tablePath).getTableConfig().isRegisterOnlyBootstrapEnabled());
      assertFalse(reloadMetaClient(tablePath).getTableConfig().getBootstrapBasePath().isPresent());
      assertTrue(storage.deleteDirectory(new StoragePath(sourcePath, REGISTERED_PARTITION)));
    }

    String siblingPath = tablePath + "_source";
    writeHivePartition(siblingPath, REGISTERED_PARTITION, 101);
    register(tablePath, AVRO_SCHEMA, true, false, siblingPath, REGISTERED_PARTITION);
    assertIds(readTable(tablePath, true), 101);
  }

  /**
   * Only string partition columns whose values are the path values as is can be registered.
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {
      "datestr | org.apache.hudi.keygen.TimestampBasedKeyGenerator | name | string | simple or complex key generator",
      "datestr:SIMPLE | org.apache.hudi.keygen.CustomKeyGenerator | name | string | simple or complex key generator",
      "datestr | org.apache.hudi.keygen.SimpleKeyGenerator | datestr | string | is also an ordering field",
      "datestr | org.apache.hudi.keygen.SimpleKeyGenerator | name | int | supports only string partition columns",
      "dt | org.apache.hudi.keygen.SimpleKeyGenerator | name | string | has no partition column dt"})
  public void testUnsupportedPartitioningIsRejected(String partitionFields, String keyGenerator, String orderingField, String type,
                                                    String expectedMessage) throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    String partition = partitionFields.split(":")[0] + "=1";
    writeHivePartition(hivePath, partition, 101);
    HoodieTableMetaClient.newTableBuilder()
        .setTableType(HoodieTableType.COPY_ON_WRITE)
        .setTableName(TABLE_NAME)
        .setRecordKeyFields("id")
        .setPartitionFields(partitionFields)
        .setKeyGeneratorClassProp(keyGenerator)
        .setOrderingFields(orderingField)
        .setHiveStylePartitioningEnable(true)
        .initTable(storageConf, tablePath);
    String datestr = "{\"name\":\"datestr\",\"type\":[\"null\",\"";
    String schema = AVRO_SCHEMA.replace(datestr + "string", datestr + type);

    Exception e = assertThrows(Exception.class, () -> register(tablePath, schema, true, false, hivePath, partition));
    assertTrue(rootCauseMessage(e).contains(expectedMessage), rootCauseMessage(e));
    assertFalse(reloadMetaClient(tablePath).getTableConfig().isRegisterOnlyBootstrapEnabled());
  }

  /**
   * More than one partition column, with a value that an integer column would read differently.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testMultiLevelStringPartitions(boolean metadataEnabled) throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    writeHivePartition(hivePath, "datestr=2022-01-01/hh=01", 101);
    writeHivePartition(hivePath, "datestr=2022-01-01/hh=02", 102);
    HoodieTableMetaClient.newTableBuilder()
        .setTableType(HoodieTableType.COPY_ON_WRITE)
        .setTableName(TABLE_NAME)
        .setRecordKeyFields("id")
        .setPartitionFields("datestr,hh")
        .setKeyGeneratorClassProp("org.apache.hudi.keygen.ComplexKeyGenerator")
        .setHiveStylePartitioningEnable(true)
        .initTable(storageConf, tablePath);
    String schema = AVRO_SCHEMA.replace("]}", ",{\"name\":\"hh\",\"type\":[\"null\",\"string\"],\"default\":null}]}");

    register(tablePath, schema, metadataEnabled, false, hivePath, "datestr=2022-01-01/hh=01", "datestr=2022-01-01/hh=02");

    assertIds(readTable(tablePath, metadataEnabled), 101, 102);
    assertIds(readTable(tablePath, metadataEnabled).where("datestr = '2022-01-01' and hh = '01'"), 101);
    assertIds(readTable(tablePath, metadataEnabled).where("hh = '02'"), 102);
  }

  @Test
  public void testBucketIndexIsRejected() throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    writeHivePartition(hivePath, REGISTERED_PARTITION, 101);
    createTable(tablePath);
    HoodieWriteConfig config = HoodieWriteConfig.newBuilder()
        .withProperties(writeConfig(tablePath, AVRO_SCHEMA, true, false).getProps())
        .withProps(Collections.singletonMap("hoodie.datasource.write.recordkey.field", "id"))
        .withProps(Collections.singletonMap("hoodie.index.type", HoodieIndex.IndexType.BUCKET.name()))
        .withProps(Collections.singletonMap("hoodie.bucket.index.num.buckets", "2"))
        .build();

    try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient<>(context, config)) {
      Exception e = assertThrows(Exception.class,
          () -> ZeroCopyBootstrapPartitionRegistrar.register(client, Option.of(hivePath), Collections.singletonList(REGISTERED_PARTITION)));
      assertTrue(rootCauseMessage(e).contains("does not support the bucket index"), rootCauseMessage(e));
    }
  }

  @Test
  public void testMergeOnReadTableIsRejected() throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    writeHivePartition(hivePath, REGISTERED_PARTITION, 101);
    HoodieTableMetaClient.newTableBuilder()
        .setTableType(HoodieTableType.MERGE_ON_READ)
        .setTableName(TABLE_NAME)
        .setRecordKeyFields("id")
        .setPartitionFields("datestr")
        .setHiveStylePartitioningEnable(true)
        .initTable(storageConf, tablePath);

    Exception e = assertThrows(Exception.class, () -> register(tablePath, AVRO_SCHEMA, true, false, hivePath, REGISTERED_PARTITION));
    assertTrue(rootCauseMessage(e).contains("supports only COPY_ON_WRITE"), rootCauseMessage(e));
  }

  @Test
  public void testNonParquetTableIsRejected() throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    writeHivePartition(hivePath, REGISTERED_PARTITION, 101);
    HoodieTableMetaClient.newTableBuilder()
        .setTableType(HoodieTableType.COPY_ON_WRITE)
        .setTableName(TABLE_NAME)
        .setRecordKeyFields("id")
        .setPartitionFields("datestr")
        .setHiveStylePartitioningEnable(true)
        .setBaseFileFormat(HoodieFileFormat.ORC.name())
        .initTable(storageConf, tablePath);

    Exception e = assertThrows(Exception.class, () -> register(tablePath, AVRO_SCHEMA, true, false, hivePath, REGISTERED_PARTITION));
    assertTrue(rootCauseMessage(e).contains("PARQUET base files"), rootCauseMessage(e));
  }

  /**
   * Registration lists the partitions even without the metadata table, so a mistyped partition or source path fails
   * before the table changes.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testMissingPartitionIsRejected(boolean metadataEnabled) throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    writeHivePartition(hivePath, REGISTERED_PARTITION, 101);
    createTable(tablePath);

    Exception e = assertThrows(Exception.class, () -> register(tablePath, AVRO_SCHEMA, metadataEnabled, false, hivePath, "datestr=2099-01-01"));
    assertTrue(rootCauseMessage(e).contains("does not exist"), rootCauseMessage(e));
    e = assertThrows(Exception.class, () -> register(tablePath, AVRO_SCHEMA, metadataEnabled, false, hivePath + "_typo", REGISTERED_PARTITION));
    assertTrue(rootCauseMessage(e).contains("does not exist"), rootCauseMessage(e));
    HoodieTableMetaClient metaClient = reloadMetaClient(tablePath);
    assertFalse(metaClient.getTableConfig().isRegisterOnlyBootstrapEnabled(), "a rejected registration leaves the table config alone");
    assertFalse(metaClient.getTableConfig().getBootstrapBasePath().isPresent());
  }

  /**
   * Zero copy bootstrap works on tables at version 6, which stay at version 6: registering, writing native partitions
   * and reading, with and without the metadata table.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testTableVersionSix(boolean metadataEnabled) throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    writeHivePartition(hivePath, "datestr=2022-01-01", 101, 102);
    writeHivePartition(hivePath, "datestr=2022-01-02", 103);
    Map<String, String> versionSix = new HashMap<>();
    versionSix.put(HoodieWriteConfig.WRITE_TABLE_VERSION.key(), "6");
    versionSix.put(HoodieWriteConfig.AUTO_UPGRADE_VERSION.key(), "false");
    writeRows(tablePath, metadataEnabled, false, "upsert", SaveMode.Overwrite, versionSix, RowFactory.create(1, "alice", "2026-10-01"));
    assertEquals(HoodieTableVersion.SIX, reloadMetaClient(tablePath).getTableConfig().getTableVersion());

    registerWith(tablePath, metadataEnabled, versionSix, hivePath, "datestr=2022-01-01");
    writeRows(tablePath, metadataEnabled, false, "upsert", SaveMode.Append, versionSix, RowFactory.create(2, "bob", "2026-10-02"));
    registerWith(tablePath, metadataEnabled, versionSix, hivePath, "datestr=2022-01-02");

    HoodieTableMetaClient metaClient = reloadMetaClient(tablePath);
    assertEquals(HoodieTableVersion.SIX, metaClient.getTableConfig().getTableVersion());
    assertEquals(new HashSet<>(Arrays.asList("datestr=2022-01-01", "datestr=2022-01-02")),
        ZeroCopyBootstrapRegistry.load(metaClient).getPartitionPaths());
    assertIds(readTable(tablePath, metadataEnabled), 1, 2, 101, 102, 103);
  }

  private void registerWith(String tablePath, boolean metadataEnabled, Map<String, String> props, String hivePath, String... partitions)
      throws Exception {
    HoodieWriteConfig config = HoodieWriteConfig.newBuilder()
        .withProperties(writeConfig(tablePath, tableSchema(tablePath), metadataEnabled, false).getProps())
        .withProps(props)
        .build();
    try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient<>(context, config)) {
      ZeroCopyBootstrapPartitionRegistrar.register(client, Option.of(hivePath), Arrays.asList(partitions));
    }
  }

  /**
   * Engines that cannot read registered partitions yet fail clearly instead of leaving them out.
   */
  @Test
  public void testHiveInputFormatRejectsZeroCopyTable() throws Exception {
    String tablePath = tablePath();
    givenRegisteredAndNativePartition(tablePath, hivePath(), false, false);

    JobConf jobConf = new JobConf(storageConf.unwrapAs(Configuration.class));
    FileInputFormat.setInputPaths(jobConf, new Path(tablePath, "datestr=2026-10-01"));
    HoodieParquetInputFormat inputFormat = new HoodieParquetInputFormat();
    inputFormat.setConf(jobConf);
    Exception e = assertThrows(Exception.class, () -> inputFormat.listStatus(jobConf));
    assertTrue(rootCauseMessage(e).contains("cannot read yet"), rootCauseMessage(e));
  }

  /**
   * Rolling back a failed commit by listing lists every partition under the table; registered partitions have no
   * directory there and are left out.
   */
  @Test
  public void testListingBasedRollbackSkipsRegisteredPartitions() throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    givenRegisteredAndNativePartition(tablePath, hivePath, false, false);
    HoodieTableMetaClient metaClient = reloadMetaClient(tablePath);
    HoodieInstant failedWrite = metaClient.createNewInstant(HoodieInstant.State.REQUESTED, HoodieTimeline.COMMIT_ACTION,
        InProcessTimeGenerator.createNewInstantTime());
    metaClient.getActiveTimeline().createNewInstant(failedWrite);
    metaClient.getActiveTimeline().transitionRequestedToInflight(failedWrite, Option.empty());

    HoodieWriteConfig config = writeConfig(tablePath, tableSchema(tablePath), false, false);
    HoodieTable<?, ?, ?, ?> table = HoodieSparkTable.create(config, context, reloadMetaClient(tablePath));
    HoodieInstant inflight = table.getMetaClient().getActiveTimeline().filterInflights().lastInstant().get();
    List<HoodieRollbackRequest> requests = new ListingBasedRollbackStrategy(table, context, config, InProcessTimeGenerator.createNewInstantTime(), false)
        .getRollbackRequests(inflight);
    assertTrue(requests.stream().noneMatch(request -> request.getPartitionPath().equals(REGISTERED_PARTITION)), requests.toString());
  }

  /**
   * Indexes never read registered files: here a registered file is not parquet at all, so reading it would fail.
   * Upserts into native partitions succeed with every index type, including global ones; an upsert into the registered
   * partition is rejected by the write check, not by a failed read.
   */
  @ParameterizedTest
  @ValueSource(strings = {"BLOOM", "GLOBAL_BLOOM", "SIMPLE", "GLOBAL_SIMPLE"})
  public void testIndexesNeverReadRegisteredFiles(String indexType) throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    writeHivePartition(hivePath, REGISTERED_PARTITION, 101);
    try (OutputStream out = storage.create(new StoragePath(new StoragePath(hivePath, REGISTERED_PARTITION), "not-parquet-0"))) {
      out.write("not a parquet file".getBytes(StandardCharsets.UTF_8));
    }
    Map<String, String> index = Collections.singletonMap("hoodie.index.type", indexType);
    writeRows(tablePath, true, false, "upsert", SaveMode.Overwrite, index, RowFactory.create(1, "alice", "2026-10-01"));
    register(tablePath, tableSchema(tablePath), true, false, hivePath, REGISTERED_PARTITION);

    writeRows(tablePath, true, false, "upsert", SaveMode.Append, index, RowFactory.create(1, "alice2", "2026-10-01"),
        RowFactory.create(2, "bob", "2026-10-02"));
    assertIds(readTable(tablePath, true).where("datestr >= '2026-10-01'"), 1, 2);
    assertEquals("alice2", readTable(tablePath, true).where("datestr = '2026-10-01' and id = 1").collectAsList().get(0).getAs("name"));

    Exception e = assertThrows(Exception.class,
        () -> writeRows(tablePath, true, false, "upsert", SaveMode.Append, index, RowFactory.create(3, "carol", "2022-01-01")));
    assertTrue(rootCauseMessage(e).contains("registered by zero copy bootstrap"), rootCauseMessage(e));
  }

  /**
   * Partition TTL never expires a registered partition: it stays registered and readable.
   */
  @Test
  public void testPartitionTtlSkipsRegisteredPartitions() throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    givenRegisteredAndNativePartition(tablePath, hivePath, true, false);
    HoodieWriteConfig config = HoodieWriteConfig.newBuilder()
        .withProperties(writeConfig(tablePath, tableSchema(tablePath), true, false).getProps())
        .withTTLConfig(HoodieTTLConfig.newBuilder().withTTLStrategyClass(ExpireAllPartitionsStrategy.class.getName()).build())
        .build();

    try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient<>(context, config)) {
      HoodieWriteResult result = client.managePartitionTTL(client.startDeletePartitionCommit());
      assertEquals(Collections.singleton("datestr=2026-10-01"), result.getPartitionToReplaceFileIds().keySet());
    }

    assertTrue(ZeroCopyBootstrapRegistry.load(reloadMetaClient(tablePath)).contains(REGISTERED_PARTITION));
    assertIds(readTable(tablePath, true), 101, 102, 103);
  }

  /**
   * An incremental query skips the registration: it adds no new records.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testIncrementalQuerySkipsRegistration(boolean metadataEnabled) throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    givenRegisteredAndNativePartition(tablePath, hivePath, metadataEnabled, false);
    writeRows(tablePath, metadataEnabled, false, SaveMode.Append, RowFactory.create(2, "bob", "2026-10-02"));

    Dataset<Row> incremental = sparkSession.read().format("hudi")
        .option("hoodie.datasource.query.type", "incremental")
        .option("hoodie.datasource.read.begin.instanttime", "0")
        .option(HoodieMetadataConfig.ENABLE.key(), String.valueOf(metadataEnabled))
        .load(tablePath);
    assertIds(incremental, 1, 2);
  }

  /**
   * Registering partitions does not put the table on the bootstrap read path, which is neither vectorized nor split:
   * native partitions read as fast as before.
   */
  @Test
  public void testRegistrationKeepsNativeReadPath() throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    givenRegisteredAndNativePartition(tablePath, hivePath, true, false);

    assertFalse(ZeroCopyBootstrapRegistry.needsBootstrapReadPath(reloadMetaClient(tablePath)));
    assertIds(readTable(tablePath, true), 1, 101, 102, 103);
  }

  /**
   * Tables without zero copy bootstrap never look for a registry.
   */
  @Test
  public void testRegularTableNeverListsRegistry() throws Exception {
    String tablePath = tablePath();
    writeRows(tablePath, true, false, SaveMode.Overwrite, RowFactory.create(1, "alice", "2026-10-01"));
    HoodieTableMetaClient metaClient = reloadMetaClient(tablePath);
    assertTrue(ZeroCopyBootstrapRegistry.load(metaClient) == ZeroCopyBootstrapRegistry.empty());
    assertFalse(storage.exists(new StoragePath(tablePath, HoodieTableMetaClient.REGISTER_ONLY_BOOTSTRAP_FOLDER_PATH)));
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
    assertFalse(reloadMetaClient(tablePath).getTableConfig().isRegisterOnlyBootstrapEnabled(), "a rejected registration leaves the table config alone");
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
    String beforeUnregistration = reloadMetaClient(tablePath).getActiveTimeline().getCommitsTimeline().filterCompletedInstants()
        .lastInstant().get().requestedTime();

    HoodieCleanMetadata cleanMetadata;
    String unregistration;
    try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient<>(context, cleanConfig(tablePath, metadataEnabled, false))) {
      unregistration = ZeroCopyBootstrapPartitionRegistrar.unregister(client, Collections.singletonList(REGISTERED_PARTITION));
      assertFalse(ZeroCopyBootstrapRegistry.load(reloadMetaClient(tablePath)).contains(REGISTERED_PARTITION));
      assertIds(readTable(tablePath, metadataEnabled), 1);
      cleanMetadata = client.clean();
    }
    // time travel to before the unregistration fails cleanly; to after it, it reads as usual
    Exception timeTravel = assertThrows(Exception.class, () -> readTable(tablePath, metadataEnabled)
        .sparkSession().read().format("hudi").option(HoodieMetadataConfig.ENABLE.key(), String.valueOf(metadataEnabled))
        .option("as.of.instant", beforeUnregistration).load(tablePath).collectAsList());
    assertTrue(rootCauseMessage(timeTravel).contains("Time travel to " + beforeUnregistration + " is not supported"), rootCauseMessage(timeTravel));
    // also when the filter matches only the unregistered partition, or no partition at all
    for (String filter : Arrays.asList("datestr = '2022-01-01'", "datestr = '1999-01-01'")) {
      Exception filtered = assertThrows(Exception.class, () -> sparkSession.read().format("hudi")
          .option(HoodieMetadataConfig.ENABLE.key(), String.valueOf(metadataEnabled))
          .option("as.of.instant", beforeUnregistration).load(tablePath).where(filter).collectAsList(), filter);
      assertTrue(rootCauseMessage(filtered).contains("Time travel to " + beforeUnregistration + " is not supported"), rootCauseMessage(filtered));
    }
    assertIds(sparkSession.read().format("hudi").option(HoodieMetadataConfig.ENABLE.key(), String.valueOf(metadataEnabled))
        .option("as.of.instant", unregistration).load(tablePath), 1);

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
    assertTrue(rootCauseMessage(e).contains("was unregistered at"), rootCauseMessage(e));
  }

  /**
   * Without the metadata table nothing records the files, so a partition can be unregistered once its source is gone.
   */
  @Test
  public void testUnregisterPartitionWhoseSourceIsGone() throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    givenRegisteredAndNativePartition(tablePath, hivePath, false, false);
    writeHivePartition(hivePath, "datestr=2022-01-02", 201);
    register(tablePath, tableSchema(tablePath), false, false, hivePath, "datestr=2022-01-02");
    storage.deleteDirectory(new StoragePath(hivePath, REGISTERED_PARTITION));

    try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient<>(context, cleanConfig(tablePath, false, false))) {
      ZeroCopyBootstrapPartitionRegistrar.unregister(client, Arrays.asList(REGISTERED_PARTITION, "datestr=2022-01-02"));
      client.clean();
    }
    assertTrue(ZeroCopyBootstrapRegistry.load(reloadMetaClient(tablePath)).isEmpty());
    assertIds(readTable(tablePath, false), 1);
    assertTrue(storage.exists(new StoragePath(hivePath, "datestr=2022-01-02")));
    writeRows(tablePath, false, false, SaveMode.Append, RowFactory.create(2, "bob", "2026-10-02"));
    assertIds(readTable(tablePath, false), 1, 2);
  }

  /**
   * Once the last partition is unregistered, nothing of zero copy bootstrap is left in the table, and it takes what the
   * registered partitions did not allow. The unregistered files are still never deleted, and time travel to before the
   * unregistration still fails.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testRestrictionsEndWithLastUnregistration(boolean metadataEnabled) throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    List<StoragePathInfo> hiveFiles = givenRegisteredAndNativePartition(tablePath, hivePath, metadataEnabled, false);
    writeHivePartition(hivePath, "datestr=2022-01-02", 201);
    writeHivePartition(hivePath, "datestr=2022-01-03", 301);
    register(tablePath, tableSchema(tablePath), metadataEnabled, false, hivePath, "datestr=2022-01-02");
    String beforeUnregistration = lastCompletedCommit(tablePath);

    unregister(tablePath, metadataEnabled, REGISTERED_PARTITION);
    assertZeroCopyBootstrapEnabled(tablePath, hivePath);
    HoodieTableMetaClient plannedBefore = reloadMetaClient(tablePath);
    plannedBefore.getActiveTimeline();
    unregister(tablePath, metadataEnabled, "datestr=2022-01-02");
    assertZeroCopyBootstrapRemoved(tablePath);
    // a query planned before would leave out the partition that its timeline still has
    Exception stale = assertThrows(Exception.class, () -> ZeroCopyBootstrapRegistry.load(plannedBefore));
    assertTrue(rootCauseMessage(stale).contains("unregistered concurrently"), rootCauseMessage(stale));

    // before the replaced file groups are cleaned
    writeRows(tablePath, metadataEnabled, metadataEnabled, SaveMode.Append, RowFactory.create(2, "bob", "2026-10-02"));
    assertEquals(metadataEnabled, reloadMetaClient(tablePath).getTableConfig().getMetadataPartitions().contains("column_stats"));
    assertIds(readTable(tablePath, metadataEnabled), 1, 2);
    assertIds(readWithDataSkipping(tablePath).where("id > 0"), 1, 2);

    try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient<>(context, cleanConfig(tablePath, metadataEnabled, metadataEnabled))) {
      HoodieCleanMetadata cleanMetadata = client.clean();
      if (metadataEnabled) {
        List<String> cleaned = cleanMetadata.getPartitionMetadata().get(REGISTERED_PARTITION).getSuccessDeleteFiles();
        assertEquals(parquetFileCount(hiveFiles), cleaned.size(), cleaned.toString());
        assertTrue(metadataTableFiles(tablePath, REGISTERED_PARTITION).isEmpty());
        assertTrue(metadataTableFiles(tablePath, "datestr=2022-01-02").isEmpty());
      }
    }
    assertHiveFilesExist(hiveFiles);
    assertTrue(storage.exists(new StoragePath(hivePath, "datestr=2022-01-02")));
    assertIds(readTable(tablePath, metadataEnabled), 1, 2);

    Exception timeTravel = assertThrows(Exception.class, () -> sparkSession.read().format("hudi")
        .option(HoodieMetadataConfig.ENABLE.key(), String.valueOf(metadataEnabled))
        .option("as.of.instant", beforeUnregistration).load(tablePath).collectAsList());
    assertTrue(rootCauseMessage(timeTravel).contains("Time travel to " + beforeUnregistration + " is not supported"), rootCauseMessage(timeTravel));

    JobConf jobConf = new JobConf(storageConf.unwrapAs(Configuration.class));
    FileInputFormat.setInputPaths(jobConf, new Path(tablePath, "datestr=2026-10-01"));
    HoodieParquetInputFormat inputFormat = new HoodieParquetInputFormat();
    inputFormat.setConf(jobConf);
    assertEquals(1, inputFormat.listStatus(jobConf).length);
    ZeroCopyBootstrapRegistry.validateReadable(reloadMetaClient(tablePath).getTableConfig(), "Flink");

    if (!metadataEnabled) {
      // registering starts over; a partition just unregistered would reuse the replaced file ids
      Exception e = assertThrows(Exception.class, () -> register(tablePath, tableSchema(tablePath), false, false, hivePath, "datestr=2022-01-02"));
      assertTrue(rootCauseMessage(e).contains("was unregistered at"), rootCauseMessage(e));
      register(tablePath, tableSchema(tablePath), false, false, hivePath, "datestr=2022-01-03");
      assertZeroCopyBootstrapEnabled(tablePath, hivePath);
      assertIds(readTable(tablePath, false), 1, 2, 301);
      unregister(tablePath, false, "datestr=2022-01-03");
      assertZeroCopyBootstrapRemoved(tablePath);
    }
    Map<String, String> bucketIndex = new HashMap<>();
    bucketIndex.put("hoodie.index.type", HoodieIndex.IndexType.BUCKET.name());
    bucketIndex.put("hoodie.bucket.index.num.buckets", "2");
    writeRows(tablePath, metadataEnabled, false, "insert", SaveMode.Append, bucketIndex, RowFactory.create(3, "carol", "2026-10-03"));
    assertIds(readTable(tablePath, metadataEnabled), 1, 2, 3);
    if (metadataEnabled) {
      addColumnWithSchemaOnRead(tablePath);
      assertTrue(tableSchema(tablePath).contains("extra"));
    }
  }

  /**
   * A restore to before the unregistrations registers the partitions again as of then, also when the registry was
   * removed, the replaced file groups cleaned and another metadata index built since.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testRestoreBringsBackUnregisteredPartitions(boolean metadataEnabled) throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    writeHivePartition(hivePath, "datestr=2022-01-01", 101, 102);
    writeHivePartition(hivePath, "datestr=2022-01-02", 201);
    writeHivePartition(hivePath, "datestr=2022-01-03", 301);
    writeRows(tablePath, metadataEnabled, false, SaveMode.Overwrite, RowFactory.create(1, "alice", "2026-10-01"));
    register(tablePath, tableSchema(tablePath), metadataEnabled, false, hivePath, "datestr=2022-01-01");
    register(tablePath, tableSchema(tablePath), metadataEnabled, false, hivePath, "datestr=2022-01-02");
    String registered = lastCompletedCommit(tablePath);
    savepoint(tablePath, metadataEnabled);

    // the registry before the last unregistration no longer has the first partition, and has one registered later
    register(tablePath, tableSchema(tablePath), metadataEnabled, false, hivePath, "datestr=2022-01-03");
    unregister(tablePath, metadataEnabled, "datestr=2022-01-01");
    unregister(tablePath, metadataEnabled, "datestr=2022-01-02", "datestr=2022-01-03");
    assertZeroCopyBootstrapRemoved(tablePath);
    writeRows(tablePath, metadataEnabled, metadataEnabled, SaveMode.Append, RowFactory.create(2, "bob", "2026-10-02"));
    try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient<>(context, cleanConfig(tablePath, metadataEnabled, metadataEnabled))) {
      client.clean();
    }

    if (metadataEnabled) {
      List<HoodieInstant> timeline = reloadMetaClient(tablePath).getActiveTimeline().getInstants();
      try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient<>(context, writeConfig(tablePath, tableSchema(tablePath), true, true))) {
        Exception e = assertThrows(Exception.class, () -> client.restoreToSavepoint(registered));
        assertTrue(rootCauseMessage(e).contains("Disable these metadata indexes"), rootCauseMessage(e));
      }
      assertEquals(timeline, reloadMetaClient(tablePath).getActiveTimeline().getInstants(), "nothing is rolled back");
    }
    restore(tablePath, metadataEnabled, registered);
    assertZeroCopyBootstrapEnabled(tablePath, hivePath);
    assertEquals(new HashSet<>(Arrays.asList("datestr=2022-01-01", "datestr=2022-01-02")),
        ZeroCopyBootstrapRegistry.load(reloadMetaClient(tablePath)).getPartitionPaths());
    assertIds(readTable(tablePath, metadataEnabled), 1, 101, 102, 201);
    if (metadataEnabled) {
      assertEquals(Collections.singleton("files"), reloadMetaClient(tablePath).getTableConfig().getMetadataPartitions());
      assertFalse(metadataTableFiles(tablePath, "datestr=2022-01-01").isEmpty(), "entries that were cleaned are back");
    }
    writeRows(tablePath, metadataEnabled, false, SaveMode.Append, RowFactory.create(3, "carol", "2026-10-03"));
    assertIds(readTable(tablePath, metadataEnabled), 1, 3, 101, 102, 201);
  }

  /**
   * A restore to before the first registration leaves nothing of zero copy bootstrap behind, whether or not every
   * partition was unregistered since.
   */
  @ParameterizedTest
  @CsvSource({"true,true", "true,false", "false,true", "false,false"})
  public void testRestoreToBeforeFirstRegistration(boolean metadataEnabled, boolean unregisterAll) throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    writeHivePartition(hivePath, "datestr=2022-01-01", 101, 102);
    writeHivePartition(hivePath, "datestr=2022-01-02", 201);
    writeRows(tablePath, metadataEnabled, false, SaveMode.Overwrite, RowFactory.create(1, "alice", "2026-10-01"));
    // the metadata table cannot be restored to the first commit of a table
    writeRows(tablePath, metadataEnabled, false, SaveMode.Append, RowFactory.create(2, "bob", "2026-10-02"));
    String beforeRegistration = lastCompletedCommit(tablePath);
    savepoint(tablePath, metadataEnabled);
    register(tablePath, tableSchema(tablePath), metadataEnabled, false, hivePath, "datestr=2022-01-01");
    register(tablePath, tableSchema(tablePath), metadataEnabled, false, hivePath, "datestr=2022-01-02");
    unregister(tablePath, metadataEnabled, "datestr=2022-01-01");
    if (unregisterAll) {
      unregister(tablePath, metadataEnabled, "datestr=2022-01-02");
    }

    restore(tablePath, metadataEnabled, beforeRegistration);
    assertZeroCopyBootstrapRemoved(tablePath);
    assertIds(readTable(tablePath, metadataEnabled), 1, 2);
    writeRows(tablePath, metadataEnabled, metadataEnabled, SaveMode.Append, RowFactory.create(3, "carol", "2026-10-03"));
    assertIds(readTable(tablePath, metadataEnabled), 1, 2, 3);
  }

  /**
   * If the process dies after the last unregistration commits, the table stays restricted until the next write, or
   * registration, removes what is left.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testInterruptedRemovalIsFinishedLater(boolean byRegistration) throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    givenRegisteredAndNativePartition(tablePath, hivePath, true, false);
    writeHivePartition(hivePath, "datestr=2022-01-02", 201);
    unregister(tablePath, true, REGISTERED_PARTITION);
    // as the commit left it
    String unregistration = lastCompletedCommit(tablePath);
    setSourceBasePath(tablePath, hivePath);
    Properties enabled = new Properties();
    enabled.setProperty(HoodieTableConfig.REGISTER_ONLY_BOOTSTRAP_ENABLE.key(), "true");
    HoodieTableConfig.update(storage, reloadMetaClient(tablePath).getMetaPath(), enabled);
    ZeroCopyBootstrapRegistry.empty().withoutPartitions(Collections.singletonList(REGISTERED_PARTITION), unregistration)
        .write(reloadMetaClient(tablePath), unregistration);
    assertTrue(ZeroCopyBootstrapRegistry.load(reloadMetaClient(tablePath)).isEverythingUnregistered());
    assertIds(readTable(tablePath, true), 1);

    if (byRegistration) {
      register(tablePath, tableSchema(tablePath), true, false, hivePath, "datestr=2022-01-02");
      assertZeroCopyBootstrapEnabled(tablePath, hivePath);
      assertIds(readTable(tablePath, true), 1, 201);
    } else {
      writeRows(tablePath, true, true, SaveMode.Append, RowFactory.create(2, "bob", "2026-10-02"));
      assertZeroCopyBootstrapRemoved(tablePath);
      assertIds(readTable(tablePath, true), 1, 2);
    }
  }

  /**
   * A registration that started before the last partition was unregistered fails at commit: the table properties are
   * gone, so its partitions would be invisible.
   */
  @Test
  public void testRegistrationFailsWhenLastPartitionIsUnregisteredConcurrently() throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    givenRegisteredAndNativePartition(tablePath, hivePath, true, false);
    writeHivePartition(hivePath, "datestr=2022-01-02", 201);
    AtomicBoolean unregistered = new AtomicBoolean();
    try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient(context, writeConfig(tablePath, tableSchema(tablePath), true, false)) {
      @Override
      public String startCommit(String actionType, HoodieTableMetaClient metaClient) {
        if (unregistered.compareAndSet(false, true)) {
          unregister(tablePath, true, REGISTERED_PARTITION);
        }
        return super.startCommit(actionType, metaClient);
      }
    }) {
      Exception e = assertThrows(Exception.class,
          () -> ZeroCopyBootstrapPartitionRegistrar.register(client, Option.of(hivePath), Collections.singletonList("datestr=2022-01-02")));
      assertTrue(rootCauseMessage(e).contains("was unregistered concurrently"), rootCauseMessage(e));
    }
    assertZeroCopyBootstrapRemoved(tablePath);
    register(tablePath, tableSchema(tablePath), true, false, hivePath, "datestr=2022-01-02");
    assertIds(readTable(tablePath, true), 1, 201);
  }

  /**
   * A first registration that failed does not get in the way of the next one, also from another source base path.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testRegistrationAfterFailedFirstRegistration(boolean metadataEnabled) throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    String otherHivePath = hivePath + "_other";
    writeHivePartition(otherHivePath, REGISTERED_PARTITION, 101);
    writeRows(tablePath, metadataEnabled, false, SaveMode.Overwrite, RowFactory.create(1, "alice", "2026-10-01"));
    // as a registration that failed at commit leaves the table
    try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient<>(context, writeConfig(tablePath, tableSchema(tablePath), metadataEnabled, false))) {
      setSourceBasePath(tablePath, hivePath);
      Properties enabled = new Properties();
      enabled.setProperty(HoodieTableConfig.REGISTER_ONLY_BOOTSTRAP_ENABLE.key(), "true");
      HoodieTableConfig.update(storage, reloadMetaClient(tablePath).getMetaPath(), enabled);
      HoodieTableMetaClient metaClient = reloadMetaClient(tablePath);
      String instantTime = client.startCommit(HoodieTimeline.REPLACE_COMMIT_ACTION, metaClient);
      metaClient.getActiveTimeline().transitionReplaceRequestedToInflight(
          metaClient.createNewInstant(HoodieInstant.State.REQUESTED, HoodieTimeline.REPLACE_COMMIT_ACTION, instantTime), Option.empty());
    }

    register(tablePath, tableSchema(tablePath), metadataEnabled, false, otherHivePath, REGISTERED_PARTITION);

    assertZeroCopyBootstrapEnabled(tablePath, otherHivePath);
    assertIds(readTable(tablePath, metadataEnabled), 1, 101);
  }

  /**
   * A registration that fails at commit has already set the table properties. Rolling it back removes them only if no
   * partition was registered before.
   */
  @ParameterizedTest
  @CsvSource({"true,true", "true,false", "false,true", "false,false"})
  public void testRollbackOfFailedRegistration(boolean metadataEnabled, boolean first) throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    writeHivePartition(hivePath, REGISTERED_PARTITION, 101);
    writeHivePartition(hivePath, "datestr=2022-01-02", 201);
    writeRows(tablePath, metadataEnabled, false, SaveMode.Overwrite, RowFactory.create(1, "alice", "2026-10-01"));
    if (!first) {
      register(tablePath, tableSchema(tablePath), metadataEnabled, false, hivePath, REGISTERED_PARTITION);
    }
    AtomicBoolean written = new AtomicBoolean();
    try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient(context, writeConfig(tablePath, tableSchema(tablePath), metadataEnabled, false)) {
      @Override
      public String startCommit(String actionType, HoodieTableMetaClient metaClient) {
        if (written.compareAndSet(false, true)) {
          writeRows(tablePath, metadataEnabled, false, SaveMode.Append, RowFactory.create(2, "bob", "2022-01-02"));
        }
        return super.startCommit(actionType, metaClient);
      }
    }) {
      Exception e = assertThrows(Exception.class,
          () -> ZeroCopyBootstrapPartitionRegistrar.register(client, Option.of(hivePath), Collections.singletonList("datestr=2022-01-02")));
      assertTrue(rootCauseMessage(e).contains("while being registered"), rootCauseMessage(e));
      assertZeroCopyBootstrapEnabled(tablePath, hivePath);

      String failed = reloadMetaClient(tablePath).getActiveTimeline().filterPendingReplaceTimeline().lastInstant().get().requestedTime();
      assertTrue(client.rollback(failed));
    }

    if (first) {
      assertZeroCopyBootstrapRemoved(tablePath);
      ZeroCopyBootstrapRegistry.validateReadable(reloadMetaClient(tablePath).getTableConfig(), "Flink");
      assertIds(readTable(tablePath, metadataEnabled), 1, 2);
    } else {
      assertZeroCopyBootstrapEnabled(tablePath, hivePath);
      assertIds(readTable(tablePath, metadataEnabled), 1, 2, 101);
    }
  }

  private void unregister(String tablePath, boolean metadataEnabled, String... partitions) {
    try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient<>(context, cleanConfig(tablePath, metadataEnabled, false))) {
      ZeroCopyBootstrapPartitionRegistrar.unregister(client, Arrays.asList(partitions));
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  private void savepoint(String tablePath, boolean metadataEnabled) throws Exception {
    try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient<>(context, writeConfig(tablePath, tableSchema(tablePath), metadataEnabled, false))) {
      client.savepoint("user", "comment");
    }
  }

  private void restore(String tablePath, boolean metadataEnabled, String instantTime) throws Exception {
    try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient<>(context, writeConfig(tablePath, tableSchema(tablePath), metadataEnabled, false))) {
      client.restoreToSavepoint(instantTime);
    }
  }

  private void assertZeroCopyBootstrapEnabled(String tablePath, String hivePath) {
    HoodieTableConfig tableConfig = reloadMetaClient(tablePath).getTableConfig();
    assertTrue(tableConfig.isRegisterOnlyBootstrapEnabled());
    assertEquals(new StoragePath(hivePath), new StoragePath(tableConfig.getBootstrapBasePath().get()));
  }

  private void assertZeroCopyBootstrapRemoved(String tablePath) throws IOException {
    HoodieTableConfig tableConfig = reloadMetaClient(tablePath).getTableConfig();
    assertFalse(tableConfig.contains(HoodieTableConfig.REGISTER_ONLY_BOOTSTRAP_ENABLE));
    assertFalse(tableConfig.contains(HoodieTableConfig.BOOTSTRAP_BASE_PATH));
    assertFalse(storage.exists(new StoragePath(tablePath, HoodieTableMetaClient.REGISTER_ONLY_BOOTSTRAP_FOLDER_PATH)));
  }

  /**
   * An unregistering writer that would build another metadata index is rejected before the commit starts.
   */
  @Test
  public void testUnregistrationWithUnsupportedIndexStartsNoInstant() throws Exception {
    String tablePath = tablePath();
    givenRegisteredAndNativePartition(tablePath, hivePath(), true, false);
    List<HoodieInstant> timeline = reloadMetaClient(tablePath).getActiveTimeline().getInstants();

    try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient<>(context, writeConfig(tablePath, tableSchema(tablePath), true, true))) {
      Exception e = assertThrows(Exception.class,
          () -> ZeroCopyBootstrapPartitionRegistrar.unregister(client, Collections.singletonList(REGISTERED_PARTITION)));
      assertTrue(rootCauseMessage(e).contains("Disable these metadata indexes"), rootCauseMessage(e));
    }
    assertEquals(timeline, reloadMetaClient(tablePath).getActiveTimeline().getInstants());
    assertIds(readTable(tablePath, true), 1, 101, 102, 103);
  }

  /**
   * An unregistration must not save an evolution schema while other partitions stay registered.
   */
  @Test
  public void testUnregistrationIsRejectedWhenItWouldSaveAnEvolutionSchema() throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    writeHivePartition(hivePath, "datestr=2022-01-02", 104);
    givenRegisteredAndNativePartition(tablePath, hivePath, true, false);
    register(tablePath, tableSchema(tablePath), true, false, hivePath, "datestr=2022-01-02");
    String lastCommit = lastCompletedCommit(tablePath);

    HoodieWriteConfig config = HoodieWriteConfig.newBuilder()
        .withProperties(cleanConfig(tablePath, true, false).getProps())
        .withProps(implicitSchemaOnReadEvolution())
        .build();
    try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient<>(context, config)) {
      Exception e = assertThrows(Exception.class,
          () -> ZeroCopyBootstrapPartitionRegistrar.unregister(client, Collections.singletonList(REGISTERED_PARTITION)));
      assertTrue(rootCauseMessage(e).contains("schema-on-read"), rootCauseMessage(e));
    }
    assertEquals(lastCommit, reloadMetaClient(tablePath).getActiveTimeline().getCommitsTimeline().lastInstant().get().requestedTime(),
        "a rejected unregistration leaves no instant behind");
    assertIds(readTable(tablePath, true), 1, 101, 102, 103, 104);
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
    assertTrue(rootCauseMessage(e).contains("already exist under the table"), rootCauseMessage(e));
    e = assertThrows(Exception.class, () -> register(tablePath, tableSchema(tablePath), metadataEnabled, false, basePath + "/other_source", "datestr=2021-01-01"));
    assertTrue(rootCauseMessage(e).contains("bootstrap base path"), rootCauseMessage(e));
    assertIds(readTable(tablePath, metadataEnabled), 1, 2, 101, 102, 103);
  }

  /**
   * A registration fails at commit when one requested after it has completed, so registry snapshots always complete in
   * the order their instants were requested.
   */
  @Test
  public void testRegistrationFailsWhenALaterOneCompletedFirst() throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    writeHivePartition(hivePath, REGISTERED_PARTITION, 101);
    createTable(tablePath);
    String earlierInstant = InProcessTimeGenerator.createNewInstantTime();

    register(tablePath, AVRO_SCHEMA, true, false, hivePath, REGISTERED_PARTITION);

    HoodieTableMetaClient metaClient = reloadMetaClient(tablePath);
    String registeringInstant = metaClient.getActiveTimeline().getCommitsTimeline().filterCompletedInstants().lastInstant().get().requestedTime();
    Exception e = assertThrows(Exception.class,
        () -> ZeroCopyBootstrapRegistry.validateNoLaterRegistrationCompleted(metaClient, earlierInstant));
    assertTrue(rootCauseMessage(e).contains("registered or unregistered concurrently"), rootCauseMessage(e));
    ZeroCopyBootstrapRegistry.validateNoLaterRegistrationCompleted(metaClient, registeringInstant);
  }

  /**
   * A partition written by a commit that completed after it was checked cannot be registered: the commit is checked
   * again under the lock.
   */
  @Test
  public void testRegistrationFailsWhenPartitionWrittenSinceChecked() throws Exception {
    String tablePath = tablePath();
    writeRows(tablePath, true, false, SaveMode.Overwrite, RowFactory.create(1, "alice", "2026-10-01"));
    HoodieTimeline checked = reloadMetaClient(tablePath).getActiveTimeline().getCommitsTimeline().filterCompletedInstants();

    writeRows(tablePath, true, false, SaveMode.Append, RowFactory.create(2, "bob", "2022-01-01"));

    HoodieTableMetaClient metaClient = reloadMetaClient(tablePath);
    Exception e = assertThrows(Exception.class, () -> ZeroCopyBootstrapPartitionRegistrar.validateNotWrittenSince(
        metaClient, checked, Collections.singletonList(REGISTERED_PARTITION)));
    assertTrue(rootCauseMessage(e).contains("while being registered"), rootCauseMessage(e));
    ZeroCopyBootstrapPartitionRegistrar.validateNotWrittenSince(metaClient, checked, Collections.singletonList("datestr=2022-01-02"));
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
   * Restoring to a savepoint keeps the partitions registered before it, also when their registration is archived and
   * every later one, including the one the last snapshot was based on, is rolled back.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testRestoreKeepsPartitionsRegisteredBeforeSavepoint(boolean metadataEnabled) throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    writeHivePartition(hivePath, "datestr=2022-01-01", 101, 102);
    writeHivePartition(hivePath, "datestr=2022-01-02", 103);
    writeHivePartition(hivePath, "datestr=2022-01-03", 104);
    writeRows(tablePath, metadataEnabled, false, SaveMode.Overwrite, RowFactory.create(1, "alice", "2026-10-01"));
    register(tablePath, tableSchema(tablePath), metadataEnabled, false, hivePath, "datestr=2022-01-01");
    String registeringInstant = lastCompletedCommit(tablePath);

    Map<String, String> archiveEagerly = new HashMap<>();
    archiveEagerly.put("hoodie.clean.commits.retained", "1");
    archiveEagerly.put("hoodie.keep.min.commits", "2");
    archiveEagerly.put("hoodie.keep.max.commits", "3");
    for (int id = 2; id <= 9; id++) {
      writeRows(tablePath, metadataEnabled, false, "insert", SaveMode.Append, archiveEagerly, RowFactory.create(id, "name", "2026-10-02"));
    }
    assertFalse(reloadMetaClient(tablePath).getActiveTimeline().getCommitsTimeline().containsInstant(registeringInstant),
        "the first registration must be archived");

    String savepoint = lastCompletedCommit(tablePath);
    try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient<>(context, writeConfig(tablePath, tableSchema(tablePath), metadataEnabled, false))) {
      client.savepoint("user", "before more partitions are registered");
    }
    register(tablePath, tableSchema(tablePath), metadataEnabled, false, hivePath, "datestr=2022-01-02");
    register(tablePath, tableSchema(tablePath), metadataEnabled, false, hivePath, "datestr=2022-01-03");
    assertIds(readTable(tablePath, metadataEnabled), 1, 2, 3, 4, 5, 6, 7, 8, 9, 101, 102, 103, 104);

    try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient<>(context, writeConfig(tablePath, tableSchema(tablePath), metadataEnabled, false))) {
      client.restoreToSavepoint(savepoint);
    }

    assertEquals(Collections.singleton("datestr=2022-01-01"), ZeroCopyBootstrapRegistry.load(reloadMetaClient(tablePath)).getPartitionPaths());
    assertIds(readTable(tablePath, metadataEnabled), 1, 2, 3, 4, 5, 6, 7, 8, 9, 101, 102);
  }

  /**
   * With archival beyond savepoints, a savepointed commit stays in the active timeline after a later registration is
   * archived. The registration is still known as archived, so its partitions stay registered. This covers the registry
   * only: the file system view hides files of such archived commits for any table, registered or not.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testRegistrationArchivedBeyondSavepointStaysVisible(boolean metadataEnabled) throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    writeHivePartition(hivePath, "datestr=2022-01-01", 101, 102);
    writeHivePartition(hivePath, "datestr=2022-01-02", 103);
    writeRows(tablePath, metadataEnabled, false, SaveMode.Overwrite, RowFactory.create(1, "alice", "2026-10-01"));
    String savepoint = lastCompletedCommit(tablePath);
    try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient<>(context, writeConfig(tablePath, tableSchema(tablePath), metadataEnabled, false))) {
      client.savepoint("user", "before partitions are registered");
    }
    register(tablePath, tableSchema(tablePath), metadataEnabled, false, hivePath, "datestr=2022-01-01");
    String registeringInstant = lastCompletedCommit(tablePath);

    Map<String, String> archiveBeyondSavepoint = new HashMap<>();
    archiveBeyondSavepoint.put("hoodie.archive.beyond.savepoint", "true");
    // the other policies keep replace commits after a savepoint active until the savepoint is gone
    archiveBeyondSavepoint.put("hoodie.clean.policy", HoodieCleaningPolicy.KEEP_LATEST_FILE_VERSIONS.name());
    archiveBeyondSavepoint.put("hoodie.clean.fileversions.retained", "1");
    archiveBeyondSavepoint.put("hoodie.keep.min.commits", "2");
    archiveBeyondSavepoint.put("hoodie.keep.max.commits", "3");
    for (int id = 2; id <= 9; id++) {
      writeRows(tablePath, metadataEnabled, false, "insert", SaveMode.Append, archiveBeyondSavepoint, RowFactory.create(id, "name", "2026-10-02"));
    }
    HoodieTimeline commits = reloadMetaClient(tablePath).getActiveTimeline().getCommitsTimeline();
    assertTrue(commits.containsInstant(savepoint), "the savepointed commit must be active");
    assertFalse(commits.containsInstant(registeringInstant), "the registration must be archived");

    assertEquals(Collections.singleton("datestr=2022-01-01"), ZeroCopyBootstrapRegistry.load(reloadMetaClient(tablePath)).getPartitionPaths());

    // a later registration builds on the archived one
    register(tablePath, tableSchema(tablePath), metadataEnabled, false, hivePath, "datestr=2022-01-02");
    assertEquals(new HashSet<>(Arrays.asList("datestr=2022-01-01", "datestr=2022-01-02")),
        ZeroCopyBootstrapRegistry.load(reloadMetaClient(tablePath)).getPartitionPaths());
  }

  /**
   * A failed write may leave a partition metafile under the table for a registered partition. Restore lists the table
   * and then sees the partition both there and in the registry.
   */
  @Test
  public void testRestoreWithLeftoverMetafileOfRegisteredPartition() throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    givenRegisteredAndNativePartition(tablePath, hivePath, true, false);
    String savepoint = lastCompletedCommit(tablePath);
    try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient<>(context, writeConfig(tablePath, tableSchema(tablePath), true, false))) {
      client.savepoint("user", "after a partition is registered");
    }
    writeRows(tablePath, true, false, SaveMode.Append, RowFactory.create(2, "bob", "2026-10-02"));
    new HoodiePartitionMetadata(storage, savepoint, new StoragePath(tablePath), new StoragePath(tablePath, REGISTERED_PARTITION), Option.empty())
        .trySave(REGISTERED_PARTITION);

    try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient<>(context, writeConfig(tablePath, tableSchema(tablePath), true, false))) {
      client.restoreToSavepoint(savepoint);
    }

    assertMetadataTableFilesUnder(tablePath, REGISTERED_PARTITION, new StoragePath(hivePath, REGISTERED_PARTITION));
    assertIds(readTable(tablePath, true), 1, 101, 102, 103);
  }

  /**
   * Rows of registered partitions have no Hudi meta fields, which SQL writes locate rows by: changing them is rejected,
   * and rows of other partitions can still be changed.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testSqlChangeOfRegisteredRowsIsRejected(boolean optimizedWrites) throws Exception {
    String tablePath = tablePath();
    givenRegisteredAndNativePartition(tablePath, hivePath(), true, false);
    sparkSession.sql("set hoodie.spark.sql.optimized.writes.enable=" + optimizedWrites);
    sparkSession.sql("set hoodie.metadata.index.column.stats.enable=false");
    sparkSession.sql("set hoodie.metadata.index.partition.stats.enable=false");
    sparkSession.sql("create table zero_copy_sql using hudi location '" + tablePath + "'");
    try {
      for (String statement : Arrays.asList(
          "update zero_copy_sql set name = 'changed' where id = 101",
          "update zero_copy_sql set name = 'changed'",
          "delete from zero_copy_sql where id = 101",
          "delete from zero_copy_sql where datestr = '2022-01-01'")) {
        Exception e = assertThrows(Exception.class, () -> sparkSession.sql(statement), statement);
        assertTrue(rootCauseMessage(e).contains("read-only"), statement + ": " + rootCauseMessage(e));
        assertIds(readTable(tablePath, true), 1, 101, 102, 103);
      }

      sparkSession.sql("update zero_copy_sql set name = 'changed' where id = 1");
      assertEquals("changed", readTable(tablePath, true).where("id = 1").select("name").first().getString(0));
      sparkSession.sql("delete from zero_copy_sql where id = 1");
      assertIds(readTable(tablePath, true), 101, 102, 103);
    } finally {
      sparkSession.sql("drop table if exists zero_copy_sql");
    }
  }

  /**
   * The Spark record merger reads the meta fields from Spark rows and not Avro records.
   */
  @Test
  public void testSqlUpdateOfRegisteredRowsWithSparkRecordMergerIsRejected() throws Exception {
    String tablePath = tablePath();
    givenRegisteredAndNativePartition(tablePath, hivePath(), true, false);
    Map<String, String> settings = new HashMap<>();
    settings.put("hoodie.spark.sql.optimized.writes.enable", "true");
    settings.put("hoodie.write.record.merge.custom.implementation.classes", "org.apache.hudi.DefaultSparkRecordMerger");
    settings.put("hoodie.metadata.index.column.stats.enable", "false");
    settings.put("hoodie.metadata.index.partition.stats.enable", "false");
    settings.forEach((key, value) -> sparkSession.sql("set " + key + "=" + value));
    sparkSession.sql("create table zero_copy_sql using hudi location '" + tablePath + "'");
    try {
      Exception e = assertThrows(Exception.class, () -> sparkSession.sql("update zero_copy_sql set name = 'changed' where id = 101"));
      assertTrue(rootCauseMessage(e).contains("read-only"), rootCauseMessage(e));
      assertIds(readTable(tablePath, true), 1, 101, 102, 103);
    } finally {
      sparkSession.sql("drop table if exists zero_copy_sql");
      settings.keySet().forEach(key -> sparkSession.conf().unset(key));
    }
  }

  /**
   * Schema-on-read takes the schema a file was written with from the commit time in its name, which registered files
   * do not have. So a table with a saved evolution schema cannot register partitions.
   */
  @Test
  public void testRegistrationIsRejectedAfterSchemaOnReadEvolution() throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    writeHivePartition(hivePath, REGISTERED_PARTITION, 101);
    writeRows(tablePath, true, false, SaveMode.Overwrite, RowFactory.create(1, "alice", "2026-10-01"));
    addColumnWithSchemaOnRead(tablePath);
    String lastCommit = lastCompletedCommit(tablePath);

    Exception e = assertThrows(Exception.class, () -> register(tablePath, tableSchema(tablePath), true, false, hivePath, REGISTERED_PARTITION));
    assertTrue(rootCauseMessage(e).contains("schema-on-read"), rootCauseMessage(e));
    assertFalse(reloadMetaClient(tablePath).getTableConfig().isRegisterOnlyBootstrapEnabled());
    assertEquals(lastCommit, reloadMetaClient(tablePath).getActiveTimeline().getCommitsTimeline().lastInstant().get().requestedTime());
  }

  /**
   * The latest commit does not carry the evolution schema if it was written without schema-on-read, but files written
   * before the change still need it.
   */
  @Test
  public void testRegistrationIsRejectedWhenAWriteFollowedSchemaOnReadEvolution() throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    writeHivePartition(hivePath, REGISTERED_PARTITION, 101);
    writeRows(tablePath, true, false, SaveMode.Overwrite, RowFactory.create(1, "alice", "2026-10-01"));
    addColumnWithSchemaOnRead(tablePath);
    writeRows(tablePath, true, false, "insert", SaveMode.Append, Collections.singletonMap("hoodie.write.set.null.for.missing.columns", "true"),
        RowFactory.create(2, "bob", "2026-10-02"));
    assertFalse(new TableSchemaResolver(reloadMetaClient(tablePath)).getTableInternalSchemaFromCommitMetadata().isPresent(),
        "the latest commit has no evolution schema");

    Exception e = assertThrows(Exception.class, () -> register(tablePath, tableSchema(tablePath), true, false, hivePath, REGISTERED_PARTITION));
    assertTrue(rootCauseMessage(e).contains("schema-on-read"), rootCauseMessage(e));
    assertFalse(reloadMetaClient(tablePath).getTableConfig().isRegisterOnlyBootstrapEnabled());
  }

  /**
   * The table property alone restricts the table, also before the first registration completes: neither a schema-on-read
   * change nor a write with the bucket index starts an instant.
   */
  @Test
  public void testRestrictionsDependOnTheTablePropertyOnly() throws Exception {
    String tablePath = tablePath();
    writeRows(tablePath, true, false, SaveMode.Overwrite, RowFactory.create(1, "alice", "2026-10-01"));
    Properties registered = new Properties();
    registered.setProperty(HoodieTableConfig.REGISTER_ONLY_BOOTSTRAP_ENABLE.key(), "true");
    HoodieTableConfig.update(storage, reloadMetaClient(tablePath).getMetaPath(), registered);
    assertTrue(ZeroCopyBootstrapRegistry.load(reloadMetaClient(tablePath)).isEmpty());

    assertRestrictedWritesStartNoInstant(tablePath);
    assertIds(readTable(tablePath, true), 1);
  }

  @Test
  public void testBucketIndexWritesAreRejectedAfterRegistration() throws Exception {
    String tablePath = tablePath();
    givenRegisteredAndNativePartition(tablePath, hivePath(), true, false);

    assertRestrictedWritesStartNoInstant(tablePath);
    assertIds(readTable(tablePath, true), 1, 101, 102, 103);
  }

  private void assertRestrictedWritesStartNoInstant(String tablePath) throws Exception {
    List<HoodieInstant> timeline = reloadMetaClient(tablePath).getActiveTimeline().getInstants();
    Exception e = assertThrows(Exception.class, () -> addColumnWithSchemaOnRead(tablePath));
    assertTrue(rootCauseMessage(e).contains("schema-on-read"), rootCauseMessage(e));
    assertEquals(timeline, reloadMetaClient(tablePath).getActiveTimeline().getInstants(), "a schema change must not start an instant");

    Map<String, String> bucketIndex = new HashMap<>();
    bucketIndex.put("hoodie.index.type", HoodieIndex.IndexType.BUCKET.name());
    bucketIndex.put("hoodie.bucket.index.num.buckets", "2");
    for (String operation : Arrays.asList("insert", "upsert", "bulk_insert")) {
      e = assertThrows(Exception.class, () -> writeRows(tablePath, true, false, operation, SaveMode.Append, bucketIndex,
          RowFactory.create(2, "bob", "2026-10-02")), operation);
      assertTrue(rootCauseMessage(e).contains("does not support the bucket index"), operation + ": " + rootCauseMessage(e));
      assertEquals(timeline, reloadMetaClient(tablePath).getActiveTimeline().getInstants(), operation + " must not start an instant");
    }
  }

  /**
   * A registration must not save an evolution schema itself.
   */
  @Test
  public void testRegistrationIsRejectedWhenItWouldSaveAnEvolutionSchema() throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    writeHivePartition(hivePath, REGISTERED_PARTITION, 101);
    writeRows(tablePath, true, false, SaveMode.Overwrite, RowFactory.create(1, "alice", "2026-10-01"));

    Exception e = assertThrows(Exception.class, () -> registerWith(tablePath, true, implicitSchemaOnReadEvolution(), hivePath, REGISTERED_PARTITION));
    assertTrue(rootCauseMessage(e).contains("schema-on-read"), rootCauseMessage(e));
    assertFalse(reloadMetaClient(tablePath).getTableConfig().isRegisterOnlyBootstrapEnabled());
  }

  /**
   * The other order: once partitions are registered, neither an explicit nor an implicit schema-on-read change is
   * committed, and the table stays readable.
   */
  @Test
  public void testSchemaOnReadEvolutionIsRejectedAfterRegistration() throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    givenRegisteredAndNativePartition(tablePath, hivePath, true, false);
    String lastCommit = lastCompletedCommit(tablePath);

    Exception e = assertThrows(Exception.class, () -> addColumnWithSchemaOnRead(tablePath));
    assertTrue(rootCauseMessage(e).contains("schema-on-read"), rootCauseMessage(e));
    assertEquals(lastCommit, reloadMetaClient(tablePath).getActiveTimeline().getCommitsTimeline().lastInstant().get().requestedTime(),
        "a rejected schema change leaves no instant behind");

    List<HoodieInstant> timeline = reloadMetaClient(tablePath).getActiveTimeline().getInstants();
    Map<String, String> options = implicitSchemaOnReadEvolution();
    options.put("hoodie.datasource.write.partitions.to.delete", "datestr=2026-10-01");
    for (String operation : Arrays.asList("insert", "upsert", "bulk_insert", "delete_partition")) {
      e = assertThrows(Exception.class, () -> writeRows(tablePath, true, false, operation, SaveMode.Append, options,
          RowFactory.create(2, "bob", "2026-10-02")), operation);
      assertTrue(rootCauseMessage(e).contains("schema-on-read"), operation + ": " + rootCauseMessage(e));
      assertEquals(timeline, reloadMetaClient(tablePath).getActiveTimeline().getInstants(), operation + " must not start an instant");
    }
    assertIds(readTable(tablePath, true), 1, 101, 102, 103);
  }

  /**
   * Another first registration sets a different source base path after this one checked the table: this one fails
   * instead of overwriting it, which would resolve the other's partitions under the wrong path.
   */
  @Test
  public void testConcurrentFirstRegistrationDoesNotOverwriteSourceBasePath() throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    String otherSource = basePath + "/other_hive_table";
    writeHivePartition(hivePath, REGISTERED_PARTITION, 101);
    createTable(tablePath);

    AtomicBoolean registering = new AtomicBoolean();
    AtomicInteger calls = new AtomicInteger();
    try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient(context, writeConfig(tablePath, AVRO_SCHEMA, true, false)) {
      @Override
      public HoodieEngineContext getEngineContext() {
        // the first call builds the meta client the registration checks; the other registration comes right after
        if (registering.get() && calls.incrementAndGet() == 2) {
          setSourceBasePath(tablePath, otherSource);
        }
        return super.getEngineContext();
      }
    }) {
      registering.set(true);
      Exception e = assertThrows(Exception.class,
          () -> ZeroCopyBootstrapPartitionRegistrar.register(client, Option.of(hivePath), Collections.singletonList(REGISTERED_PARTITION)));
      assertTrue(rootCauseMessage(e).contains("bootstrap base path"), rootCauseMessage(e));
      registering.set(false);
    }

    HoodieTableMetaClient metaClient = reloadMetaClient(tablePath);
    assertEquals(new StoragePath(otherSource), new StoragePath(metaClient.getTableConfig().getBootstrapBasePath().get()));
    assertTrue(metaClient.getActiveTimeline().getCommitsTimeline().empty(), "the failed registration leaves no instant behind");
  }

  /**
   * The source base path is checked again at commit, under the lock.
   */
  @Test
  public void testRegistrationFailsWhenSourceBasePathChangedBeforeCommit() throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    writeHivePartition(hivePath, REGISTERED_PARTITION, 101);
    createTable(tablePath);

    try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient(context, writeConfig(tablePath, AVRO_SCHEMA, true, false)) {
      @Override
      public String startCommit(String actionType, HoodieTableMetaClient metaClient) {
        setSourceBasePath(tablePath, basePath + "/other_hive_table");
        return super.startCommit(actionType, metaClient);
      }
    }) {
      Exception e = assertThrows(Exception.class,
          () -> ZeroCopyBootstrapPartitionRegistrar.register(client, Option.of(hivePath), Collections.singletonList(REGISTERED_PARTITION)));
      assertTrue(rootCauseMessage(e).contains("bootstrap base path"), rootCauseMessage(e));
    }
    assertTrue(reloadMetaClient(tablePath).getActiveTimeline().getCommitsTimeline().filterCompletedInstants().empty());
  }

  /**
   * A trailing slash, as object store listings print it, registers the same partition as without it.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testTrailingSlashIsIgnored(boolean metadataEnabled) throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    writeHivePartition(hivePath, REGISTERED_PARTITION, 101, 102);
    createTable(tablePath);

    register(tablePath, AVRO_SCHEMA, metadataEnabled, false, hivePath, REGISTERED_PARTITION + "/", REGISTERED_PARTITION);

    assertEquals(Collections.singleton(REGISTERED_PARTITION), ZeroCopyBootstrapRegistry.load(reloadMetaClient(tablePath)).getPartitionPaths());
    assertIds(readTable(tablePath, metadataEnabled), 101, 102);
    Exception e = assertThrows(Exception.class, () -> writeRows(tablePath, metadataEnabled, false, SaveMode.Append,
        RowFactory.create(1, "alice", "2022-01-01")));
    assertTrue(rootCauseMessage(e).contains("read-only"), rootCauseMessage(e));
  }

  /**
   * Hive may write empty files. They hold no rows and the metadata table rejects them, so they are left out, also when
   * the metadata table is initialized after the registration.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testEmptyFilesAreLeftOut(boolean metadataEnabled) throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    writeHivePartition(hivePath, REGISTERED_PARTITION, 101, 102);
    storage.create(new StoragePath(new StoragePath(hivePath, REGISTERED_PARTITION), "000000_0")).close();
    writeRows(tablePath, metadataEnabled, false, SaveMode.Overwrite, RowFactory.create(1, "alice", "2026-10-01"));

    register(tablePath, tableSchema(tablePath), metadataEnabled, false, hivePath, REGISTERED_PARTITION);
    assertIds(readTable(tablePath, metadataEnabled), 1, 101, 102);

    writeRows(tablePath, true, false, SaveMode.Append, RowFactory.create(2, "bob", "2026-10-02"));
    assertIds(readTable(tablePath, true), 1, 2, 101, 102);
  }

  /**
   * A file that is still being copied into the source partition is not read, with or without the metadata table.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testFilesBeingCopiedAreLeftOut(boolean metadataEnabled) throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    writeHivePartition(hivePath, REGISTERED_PARTITION, 101, 102);
    try (OutputStream out = storage.create(new StoragePath(new StoragePath(hivePath, REGISTERED_PARTITION), "part-9.parquet._COPYING_"))) {
      out.write(new byte[] {1, 2, 3});
    }
    createTable(tablePath);

    register(tablePath, AVRO_SCHEMA, metadataEnabled, false, hivePath, REGISTERED_PARTITION);

    assertIds(readTable(tablePath, metadataEnabled), 101, 102);
  }

  private static Map<String, String> implicitSchemaOnReadEvolution() {
    Map<String, String> options = new HashMap<>();
    options.put("hoodie.schema.on.read.enable", "true");
    options.put("hoodie.datasource.write.reconcile.schema", "true");
    return options;
  }

  private void addColumnWithSchemaOnRead(String tablePath) throws Exception {
    HoodieWriteConfig config = HoodieWriteConfig.newBuilder()
        .withProperties(writeConfig(tablePath, tableSchema(tablePath), true, false).getProps())
        .withProps(Collections.singletonMap("hoodie.schema.on.read.enable", "true"))
        .build();
    try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient<>(context, config)) {
      client.addColumn("extra", HoodieSchema.createNullable(HoodieSchemaType.STRING));
    }
  }

  private void setSourceBasePath(String tablePath, String sourceBasePath) {
    Properties props = new Properties();
    props.setProperty(HoodieTableConfig.BOOTSTRAP_BASE_PATH.key(), sourceBasePath);
    HoodieTableConfig.update(storage, new StoragePath(tablePath, HoodieTableMetaClient.METAFOLDER_NAME), props);
  }

  private String lastCompletedCommit(String tablePath) {
    return reloadMetaClient(tablePath).getActiveTimeline().getCommitsTimeline().filterCompletedInstants().lastInstant().get().requestedTime();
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
    // the datasource passes the null schema when it is given an empty dataframe
    for (String missingSchema : new String[] {null, HoodieSchema.NULL_SCHEMA.toString()}) {
      try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient<>(context,
          bootstrapConfig(tablePath, hivePath, missingSchema, metadataEnabled, RegisterOnlyBootstrapModeSelector.class.getName()))) {
        Exception e = assertThrows(Exception.class, () -> client.bootstrap(Option.empty()));
        assertTrue(rootCauseMessage(e).contains("schema must be provided"), rootCauseMessage(e));
      }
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
   * Register-only bootstrap finds partitions whose files have no extension, as Hive writes them (000000_0).
   */
  @Test
  public void testRegisterOnlyBootstrapFindsFilesWithoutExtension() throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    writeHivePartition(hivePath, "datestr=2022-01-01", 101, 102);
    writeHivePartition(hivePath, "datestr=2022-01-02", 103);
    StoragePath partitionPath = new StoragePath(hivePath, "datestr=2022-01-02");
    int renamed = 0;
    for (StoragePathInfo file : storage.listDirectEntries(partitionPath)) {
      if (file.getPath().getName().endsWith(".parquet")) {
        assertTrue(storage.rename(file.getPath(), new StoragePath(partitionPath, String.format("%06d_0", renamed++))));
      }
    }
    assertTrue(renamed > 0);
    // a partition whose first file is still being copied has no data yet
    try (OutputStream out = storage.create(new StoragePath(hivePath, "datestr=2022-01-03/part-0.parquet._COPYING_"))) {
      out.write(new byte[] {1, 2, 3});
    }
    createBootstrapTable(tablePath, hivePath);

    try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient<>(context,
        bootstrapConfig(tablePath, hivePath, AVRO_SCHEMA, true, RegisterOnlyBootstrapModeSelector.class.getName()))) {
      client.bootstrap(Option.empty());
    }

    assertEquals(new HashSet<>(Arrays.asList("datestr=2022-01-01", "datestr=2022-01-02")),
        ZeroCopyBootstrapRegistry.load(reloadMetaClient(tablePath)).getPartitionPaths());
    assertIds(readTable(tablePath, true), 101, 102, 103);
  }

  /**
   * The partitions to register are checked and listed before any partition is rewritten, so a bad one fails the
   * bootstrap with nothing completed, and the same bootstrap can run again once it is fixed.
   */
  @Test
  public void testBootstrapChecksRegisteredPartitionsBeforeRewriting() throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    sparkSession.createDataFrame(Arrays.asList(RowFactory.create(1, "alice", "2026-10-01")), TABLE_SCHEMA)
        .write().mode(SaveMode.Overwrite).parquet(new StoragePath(hivePath, "datestr=2026-10-01").toString());
    writeHivePartition(hivePath, "datestr=2021-01-01", 101);
    StoragePath nested = new StoragePath(hivePath, "datestr=2021-01-01/HIVE_UNION_SUBDIR_1/000000_0");
    try (OutputStream out = storage.create(nested, true)) {
      out.write("nested".getBytes(StandardCharsets.UTF_8));
    }
    createBootstrapTable(tablePath, hivePath);

    try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient<>(context,
        bootstrapConfig(tablePath, hivePath, null, true, FullRecordUnlessColdSelector.class.getName()))) {
      Exception e = assertThrows(Exception.class, () -> client.bootstrap(Option.empty()));
      assertTrue(rootCauseMessage(e).contains("has a subdirectory"), rootCauseMessage(e));
    }
    assertFalse(reloadMetaClient(tablePath).getActiveTimeline().getCommitsTimeline().filterCompletedInstants().lastInstant().isPresent(),
        "nothing is rewritten before the partitions to register are checked");
    assertFalse(storage.exists(new StoragePath(tablePath, "datestr=2026-10-01")));
  }

  /**
   * The registration commit carries the extra metadata given to bootstrap, such as the checkpoint of HoodieStreamer.
   */
  @Test
  public void testRegisterOnlyBootstrapKeepsExtraMetadata() throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    writeHivePartition(hivePath, REGISTERED_PARTITION, 101);
    createBootstrapTable(tablePath, hivePath);

    Map<String, String> extraMetadata = new HashMap<>();
    extraMetadata.put(HoodieWriteConfig.STREAMER_CHECKPOINT_KEY, "checkpoint-1");
    // run_bootstrap passes a null checkpoint
    extraMetadata.put("unset", null);
    try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient<>(context,
        bootstrapConfig(tablePath, hivePath, AVRO_SCHEMA, true, RegisterOnlyBootstrapModeSelector.class.getName()))) {
      client.bootstrap(Option.of(extraMetadata));
    }

    HoodieTimeline commits = reloadMetaClient(tablePath).getActiveTimeline().getCommitsTimeline().filterCompletedInstants();
    HoodieCommitMetadata metadata = TimelineUtils.getCommitMetadata(commits.lastInstant().get(), commits);
    assertEquals("checkpoint-1", metadata.getMetadata(HoodieWriteConfig.STREAMER_CHECKPOINT_KEY));
    assertEquals("true", metadata.getMetadata(ZeroCopyBootstrapPartitionRegistrar.REGISTRATION_KEY));
    assertIds(readTable(tablePath, true), 101);
  }

  /**
   * An unsupported metadata index fails register-only bootstrap before the metadata table is initialized with it, so the
   * same bootstrap works once the index is disabled.
   */
  @Test
  public void testRegisterOnlyBootstrapWorksAfterDisablingIndexes() throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    writeHivePartition(hivePath, REGISTERED_PARTITION, 101);
    createBootstrapTable(tablePath, hivePath);
    HoodieWriteConfig supported = bootstrapConfig(tablePath, hivePath, AVRO_SCHEMA, true, RegisterOnlyBootstrapModeSelector.class.getName());
    Properties withStats = new Properties();
    withStats.putAll(supported.getProps());
    withStats.setProperty(HoodieMetadataConfig.ENABLE_METADATA_INDEX_COLUMN_STATS.key(), "true");
    withStats.setProperty(HoodieMetadataConfig.ENABLE_METADATA_INDEX_PARTITION_STATS.key(), "true");

    try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient<>(context, HoodieWriteConfig.newBuilder().withProps(withStats).build())) {
      Exception e = assertThrows(Exception.class, () -> client.bootstrap(Option.empty()));
      assertTrue(rootCauseMessage(e).contains("Disable these metadata indexes"), rootCauseMessage(e));
    }
    assertTrue(reloadMetaClient(tablePath).getTableConfig().getMetadataPartitions().isEmpty(), "the metadata table is not initialized");

    try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient<>(context, supported)) {
      client.bootstrap(Option.empty());
    }
    assertIds(readTable(tablePath, true), 101);
  }

  /**
   * The error for a metadata index that already exists says how to remove it: a write with it disabled.
   */
  @Test
  public void testExistingMetadataIndexIsRemovedByAWriteWithItDisabled() throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    writeHivePartition(hivePath, REGISTERED_PARTITION, 101);
    writeRows(tablePath, true, true, SaveMode.Overwrite, RowFactory.create(1, "alice", "2026-10-01"));

    // whether or not the registering writer disables the index
    for (boolean statsEnabled : new boolean[] {true, false}) {
      Exception e = assertThrows(Exception.class, () -> register(tablePath, tableSchema(tablePath), true, statsEnabled, hivePath, REGISTERED_PARTITION));
      assertTrue(rootCauseMessage(e).contains("write to the table once with these indexes disabled"), rootCauseMessage(e));
    }

    writeRows(tablePath, true, false, SaveMode.Append, RowFactory.create(2, "bob", "2026-10-02"));
    register(tablePath, tableSchema(tablePath), true, false, hivePath, REGISTERED_PARTITION);
    assertIds(readTable(tablePath, true), 1, 2, 101);
  }

  /**
   * A bootstrap that mixes modes initializes the metadata table before it selects modes, so a rejected index stays in
   * the table. No write can remove it before the bootstrap completes; deleting the metadata table does.
   */
  @Test
  public void testMixedBootstrapWorksAfterDeletingMetadataTable() throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    sparkSession.createDataFrame(Arrays.asList(RowFactory.create(1, "alice", "2026-10-01")), TABLE_SCHEMA)
        .write().mode(SaveMode.Overwrite).parquet(new StoragePath(hivePath, "datestr=2026-10-01").toString());
    writeHivePartition(hivePath, "datestr=2021-01-01", 101);
    createBootstrapTable(tablePath, hivePath);
    HoodieWriteConfig supported = bootstrapConfig(tablePath, hivePath, null, true, FullRecordUnlessColdSelector.class.getName());
    Properties withStats = new Properties();
    withStats.putAll(supported.getProps());
    withStats.setProperty(HoodieMetadataConfig.ENABLE_METADATA_INDEX_COLUMN_STATS.key(), "true");
    withStats.setProperty(HoodieMetadataConfig.ENABLE_METADATA_INDEX_PARTITION_STATS.key(), "true");

    for (HoodieWriteConfig config : Arrays.asList(HoodieWriteConfig.newBuilder().withProps(withStats).build(), supported)) {
      try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient<>(context, config)) {
        Exception e = assertThrows(Exception.class, () -> client.bootstrap(Option.empty()));
        assertTrue(rootCauseMessage(e).contains("delete_metadata_table"), rootCauseMessage(e));
      }
    }

    HoodieTableMetadataUtil.deleteMetadataTable(reloadMetaClient(tablePath), context, false);
    try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient<>(context, supported)) {
      client.bootstrap(Option.empty());
    }
    assertIds(readTable(tablePath, true).where("datestr = '2026-10-01'"), 1);
    assertEquals(Collections.singleton("datestr=2021-01-01"), ZeroCopyBootstrapRegistry.load(reloadMetaClient(tablePath)).getPartitionPaths());
  }

  /**
   * A registration commits its write schema, so an older one would drop columns from the table. As for an insert, it is
   * rejected, through the registration API and through bootstrap.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testRegistrationWithOlderSchemaIsRejected(boolean metadataEnabled) throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    writeHivePartition(hivePath, "datestr=2022-01-01", 101);
    writeHivePartition(hivePath, "datestr=2022-01-02", 102);
    createBootstrapTable(tablePath, hivePath);
    String newerSchema = AVRO_SCHEMA.replace("{\"name\":\"datestr\"", "{\"name\":\"city\",\"type\":[\"null\",\"string\"],\"default\":null},{\"name\":\"datestr\"");
    register(tablePath, newerSchema, metadataEnabled, false, hivePath, "datestr=2022-01-01");
    List<HoodieInstant> timeline = reloadMetaClient(tablePath).getActiveTimeline().getInstants();

    Exception e = assertThrows(Exception.class, () -> register(tablePath, AVRO_SCHEMA, metadataEnabled, false, hivePath, "datestr=2022-01-02"));
    assertTrue(rootCauseMessage(e).contains("schema compatibility check"), rootCauseMessage(e));
    try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient<>(context,
        bootstrapConfig(tablePath, hivePath, AVRO_SCHEMA, metadataEnabled, RegisterOnlyBootstrapModeSelector.class.getName()))) {
      e = assertThrows(Exception.class, () -> client.bootstrap(Option.empty()));
      assertTrue(rootCauseMessage(e).contains("schema compatibility check"), rootCauseMessage(e));
    }
    assertEquals(timeline, reloadMetaClient(tablePath).getActiveTimeline().getInstants(), "a rejected registration starts no instant");
    assertTrue(tableSchema(tablePath).contains("city"));

    register(tablePath, newerSchema, metadataEnabled, false, hivePath, "datestr=2022-01-02");
    assertIds(readTable(tablePath, metadataEnabled), 101, 102);
  }

  /**
   * A registration whose commit would hold no files needs empty commits. Without them it fails before it changes the
   * table: no table property is set and no instant is left behind.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testRegistrationNeedingEmptyCommitsChangesNothing(boolean metadataEnabled) throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    if (metadataEnabled) {
      storage.create(new StoragePath(hivePath, REGISTERED_PARTITION + "/000000_0"), true).close();
    } else {
      writeHivePartition(hivePath, REGISTERED_PARTITION, 101);
    }
    createTable(tablePath);
    Properties noEmptyCommits = new Properties();
    noEmptyCommits.putAll(writeConfig(tablePath, AVRO_SCHEMA, metadataEnabled, false).getProps());
    noEmptyCommits.setProperty("hoodie.allow.empty.commit", "false");

    try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient<>(context, HoodieWriteConfig.newBuilder().withProps(noEmptyCommits).build())) {
      Exception e = assertThrows(Exception.class,
          () -> ZeroCopyBootstrapPartitionRegistrar.register(client, Option.of(hivePath), Collections.singletonList(REGISTERED_PARTITION)));
      assertTrue(rootCauseMessage(e).contains("hoodie.allow.empty.commit"), rootCauseMessage(e));
    }

    HoodieTableMetaClient metaClient = reloadMetaClient(tablePath);
    assertTrue(metaClient.getActiveTimeline().getCommitsTimeline().empty(), "no instant is left behind");
    assertFalse(metaClient.getTableConfig().isRegisterOnlyBootstrapEnabled());
    assertFalse(metaClient.getTableConfig().getBootstrapBasePath().isPresent());
  }

  /**
   * Bootstrapping again logs the source partitions it leaves out because the table has its own data for them, but not
   * the ones registered before.
   */
  @Test
  public void testRegisterOnlyBootstrapLogsPartitionsAlreadyUnderTheTable() throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    givenRegisteredAndNativePartition(tablePath, hivePath, true, false);
    writeHivePartition(hivePath, "datestr=2026-10-01", 201);
    writeHivePartition(hivePath, "datestr=2022-01-03", 104);

    List<String> messages = new CopyOnWriteArrayList<>();
    Logger logger = (Logger) LogManager.getLogger(SparkBootstrapCommitActionExecutor.class);
    AbstractAppender appender = new AbstractAppender("skipped-partitions", null, null, false, null) {
      @Override
      public void append(LogEvent event) {
        messages.add(event.getMessage().getFormattedMessage());
      }
    };
    Level previousLevel = logger.getLevel();
    appender.start();
    logger.addAppender(appender);
    logger.setLevel(Level.INFO);
    try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient<>(context,
        bootstrapConfig(tablePath, hivePath, AVRO_SCHEMA, true, RegisterOnlyBootstrapModeSelector.class.getName()))) {
      client.bootstrap(Option.empty());
    } finally {
      logger.removeAppender(appender);
      logger.setLevel(previousLevel);
      appender.stop();
    }

    List<String> skipped = messages.stream().filter(message -> message.contains("already exist under")).collect(Collectors.toList());
    assertEquals(1, skipped.size(), messages.toString());
    assertTrue(skipped.get(0).startsWith("Skipping 1 source partition"), skipped.get(0));
    assertTrue(skipped.get(0).contains("datestr=2026-10-01"), skipped.get(0));
    assertFalse(skipped.get(0).contains(REGISTERED_PARTITION), skipped.get(0));
    assertEquals(new HashSet<>(Arrays.asList(REGISTERED_PARTITION, "datestr=2022-01-03")),
        ZeroCopyBootstrapRegistry.load(reloadMetaClient(tablePath)).getPartitionPaths());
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
      ZeroCopyBootstrapRegistry.load(metaClient).withoutPartitions(Collections.singletonList(REGISTERED_PARTITION), instantTime).write(metaClient, instantTime);
      StoragePath snapshot = new StoragePath(tablePath, HoodieTableMetaClient.REGISTER_ONLY_BOOTSTRAP_FOLDER_PATH + "/" + instantTime + ".json");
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
    List<Integer> ids = rows.collectAsList().stream().map(row -> row.<Integer>getAs("id")).sorted().collect(Collectors.toList());
    assertEquals(Arrays.stream(expectedIds).sorted().collect(Collectors.toList()), ids);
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
    writeRows(tablePath, metadataEnabled, statsEnabled, operation, saveMode, Collections.emptyMap(), rows);
  }

  private void writeRows(String tablePath, boolean metadataEnabled, boolean statsEnabled, String operation, SaveMode saveMode,
                         Map<String, String> options, Row... rows) {
    sparkSession.createDataFrame(Arrays.asList(rows), TABLE_SCHEMA).write().format("hudi")
        .options(options)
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

  /**
   * Expires every partition the TTL considers.
   */
  public static class ExpireAllPartitionsStrategy extends PartitionTTLStrategy {
    public ExpireAllPartitionsStrategy(HoodieTable hoodieTable, String instantTime) {
      super(hoodieTable, instantTime);
    }

    @Override
    public List<String> getExpiredPartitionPaths() {
      return getPartitionPathsForTTL();
    }
  }
}
