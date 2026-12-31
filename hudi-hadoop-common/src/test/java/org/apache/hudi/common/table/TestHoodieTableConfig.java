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

package org.apache.hudi.common.table;

import org.apache.hudi.common.NativeTableFormat;
import org.apache.hudi.common.config.ConfigProperty;
import org.apache.hudi.common.config.HoodieConfig;
import org.apache.hudi.common.config.RecordMergeMode;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.model.AWSDmsAvroPayload;
import org.apache.hudi.common.model.DefaultHoodieRecordPayload;
import org.apache.hudi.common.model.EventTimeAvroPayload;
import org.apache.hudi.common.model.HoodieFileFormat;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.MetaFieldsMode;
import org.apache.hudi.common.model.OverwriteNonDefaultsWithLatestAvroPayload;
import org.apache.hudi.common.model.OverwriteWithLatestAvroPayload;
import org.apache.hudi.common.model.PartialUpdateAvroPayload;
import org.apache.hudi.common.model.debezium.MySqlDebeziumAvroPayload;
import org.apache.hudi.common.model.debezium.PostgresDebeziumAvroPayload;
import org.apache.hudi.common.table.timeline.versioning.TimelineLayoutVersion;
import org.apache.hudi.common.testutils.HoodieCommonTestHarness;
import org.apache.hudi.common.testutils.HoodieTestUtils;
import org.apache.hudi.common.util.CollectionUtils;
import org.apache.hudi.common.util.ConfigUtils;
import org.apache.hudi.common.util.HoodieStorageUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.collection.Triple;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.exception.TableNotFoundException;
import org.apache.hudi.keygen.BaseKeyGenerator;
import org.apache.hudi.keygen.constant.ComplexKeyGenEncoding;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.tableformat.TestTableFormat;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Stream;

import static org.apache.hudi.common.config.RecordMergeMode.COMMIT_TIME_ORDERING;
import static org.apache.hudi.common.config.RecordMergeMode.CUSTOM;
import static org.apache.hudi.common.config.RecordMergeMode.EVENT_TIME_ORDERING;
import static org.apache.hudi.common.model.DefaultHoodieRecordPayload.DELETE_KEY;
import static org.apache.hudi.common.model.DefaultHoodieRecordPayload.DELETE_MARKER;
import static org.apache.hudi.common.model.HoodieRecordMerger.COMMIT_TIME_BASED_MERGE_STRATEGY_UUID;
import static org.apache.hudi.common.model.HoodieRecordMerger.CUSTOM_MERGE_STRATEGY_UUID;
import static org.apache.hudi.common.model.HoodieRecordMerger.EVENT_TIME_BASED_MERGE_STRATEGY_UUID;
import static org.apache.hudi.common.model.HoodieRecordMerger.PAYLOAD_BASED_MERGE_STRATEGY_UUID;
import static org.apache.hudi.common.model.HoodieRecordMerger.getRecordMergeStrategyId;
import static org.apache.hudi.common.table.HoodieTableConfig.LEGACY_PAYLOAD_CLASS_NAME;
import static org.apache.hudi.common.table.HoodieTableConfig.PAYLOAD_CLASS_NAME;
import static org.apache.hudi.common.table.HoodieTableConfig.RECORD_MERGE_MODE;
import static org.apache.hudi.common.table.HoodieTableConfig.RECORD_MERGE_STRATEGY_ID;
import static org.apache.hudi.common.table.HoodieTableConfig.TABLE_CHECKSUM;
import static org.apache.hudi.common.table.HoodieTableConfig.inferMergingConfigsForPreV9Table;
import static org.apache.hudi.common.table.HoodieTableConfig.inferRecordMergeModeFromPayloadClass;
import static org.apache.hudi.common.util.ConfigUtils.recoverIfNeeded;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.params.provider.Arguments.arguments;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * Tests {@link HoodieTableConfig}.
 */
class TestHoodieTableConfig extends HoodieCommonTestHarness {
  private HoodieStorage storage;
  private StoragePath metaPath;
  private StoragePath cfgPath;
  private StoragePath backupCfgPath;

  @BeforeEach
  public void setUp() throws Exception {
    initPath();
    storage = HoodieStorageUtils.getStorage(basePath, HoodieTestUtils.getDefaultStorageConfWithDefaults());
    metaPath = new StoragePath(basePath, HoodieTableMetaClient.METAFOLDER_NAME);
    Properties props = new Properties();
    props.setProperty(HoodieTableConfig.NAME.key(), "test-table");
    initializeNewTableConfig(props);
  }

  @AfterEach
  public void tearDown() throws Exception {
    storage.close();
  }

  private void initializeNewTableConfig(Properties properties) throws IOException {
    HoodieTableConfig.create(storage, metaPath, properties);
    cfgPath = new StoragePath(metaPath, HoodieTableConfig.HOODIE_PROPERTIES_FILE);
    backupCfgPath = new StoragePath(metaPath, HoodieTableConfig.HOODIE_PROPERTIES_FILE_BACKUP);
  }

  @ParameterizedTest
  @ValueSource(strings = {"test-format", "TEST-FORMAT", "Test-Format"})
  void testGetTableFormatMatchesNameIgnoringCase(String configuredName) {
    HoodieTableConfig config = new HoodieTableConfig();
    config.setValue(HoodieTableConfig.TABLE_FORMAT, configuredName);
    assertTrue(config.getTableFormat(TimelineLayoutVersion.CURR_LAYOUT_VERSION) instanceof TestTableFormat);
  }

  @ParameterizedTest
  @NullSource
  @ValueSource(strings = {"native", "NATIVE"})
  void testGetTableFormatResolvesNative(String configuredName) {
    HoodieTableConfig config = new HoodieTableConfig();
    if (configuredName != null) {
      config.setValue(HoodieTableConfig.TABLE_FORMAT, configuredName);
    }
    assertTrue(config.getTableFormat(TimelineLayoutVersion.CURR_LAYOUT_VERSION) instanceof NativeTableFormat);
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {
      "9|MERGE_ON_READ|test-format|requires table version 10, the table has version 9",
      "10|COPY_ON_WRITE|test-format|requires a merge-on-read table, the table is COPY_ON_WRITE",
      "10|MERGE_ON_READ|test-format|requires a table format that supports deletion vectors, test-format does not",
      "10|MERGE_ON_READ|native|requires a table format that supports deletion vectors, native does not"})
  void testGetTableFormatRefusesDeletionVectorsItCannotHold(int tableVersion, HoodieTableType tableType, String tableFormat,
                                                            String expectedMessage) {
    HoodieTableConfig config = new HoodieTableConfig();
    config.setValue(HoodieTableConfig.VERSION, String.valueOf(tableVersion));
    config.setValue(HoodieTableConfig.TYPE, tableType.name());
    config.setValue(HoodieTableConfig.TABLE_FORMAT, tableFormat);
    assertTrue(config.getTableFormat(TimelineLayoutVersion.CURR_LAYOUT_VERSION) != null);

    config.setValue(HoodieTableConfig.DELETION_VECTORS_ENABLE, "true");
    HoodieException exception = assertThrows(HoodieException.class,
        () -> config.getTableFormat(TimelineLayoutVersion.CURR_LAYOUT_VERSION));
    assertEquals(HoodieTableConfig.DELETION_VECTORS_ENABLE.key() + " " + expectedMessage, exception.getMessage());
  }

  @Test
  void testUpdateRefusesDeletionVectorsTheTableCannotHold() throws IOException {
    Properties tableProps = new Properties();
    tableProps.setProperty(HoodieTableConfig.TYPE.key(), HoodieTableType.COPY_ON_WRITE.name());
    HoodieTableConfig.update(storage, metaPath, tableProps);
    Properties enable = new Properties();
    enable.setProperty(HoodieTableConfig.DELETION_VECTORS_ENABLE.key(), "true");
    HoodieException exception = assertThrows(HoodieException.class, () -> HoodieTableConfig.update(storage, metaPath, enable));
    assertTrue(exception.getMessage().contains("requires a merge-on-read table"), exception.getMessage());
    // Nothing was written, so the table still loads
    HoodieTableConfig config = new HoodieTableConfig(storage, metaPath);
    assertFalse(config.isDeletionVectorsEnabled());
    assertFalse(storage.exists(backupCfgPath));
  }

  /**
   * The property cannot be turned off, by update or delete, once a table has it on.
   */
  @Test
  void testDeletionVectorsCannotBeTurnedOff() throws IOException {
    Properties tableProps = new Properties();
    tableProps.setProperty(HoodieTableConfig.NAME.key(), "test-table");
    tableProps.setProperty(HoodieTableConfig.DELETION_VECTORS_ENABLE.key(), "true");
    initializeNewTableConfig(tableProps);
    Properties disable = new Properties();
    disable.setProperty(HoodieTableConfig.DELETION_VECTORS_ENABLE.key(), "false");
    HoodieException updated = assertThrows(HoodieException.class, () -> HoodieTableConfig.update(storage, metaPath, disable));
    assertEquals("Cannot turn off " + HoodieTableConfig.DELETION_VECTORS_ENABLE.key() + " once it is on", updated.getMessage());
    HoodieException deleted = assertThrows(HoodieException.class,
        () -> HoodieTableConfig.delete(storage, metaPath, Collections.singleton(HoodieTableConfig.DELETION_VECTORS_ENABLE.key())));
    assertEquals(updated.getMessage(), deleted.getMessage());
    assertTrue(new HoodieTableConfig(storage, metaPath).isDeletionVectorsEnabled());
    assertFalse(storage.exists(backupCfgPath));
  }

  @Test
  void testDeletionVectorsRefuseBaseFilesOtherThanParquet() {
    HoodieTableConfig config = new HoodieTableConfig();
    config.setValue(HoodieTableConfig.VERSION, "10");
    config.setValue(HoodieTableConfig.TYPE, HoodieTableType.MERGE_ON_READ.name());
    config.setValue(HoodieTableConfig.BASE_FILE_FORMAT, HoodieFileFormat.ORC.name());
    config.setValue(HoodieTableConfig.DELETION_VECTORS_ENABLE, "true");
    HoodieException exception = assertThrows(HoodieException.class,
        () -> config.getTableFormat(TimelineLayoutVersion.CURR_LAYOUT_VERSION));
    assertEquals(HoodieTableConfig.DELETION_VECTORS_ENABLE.key() + " requires Parquet base files, the table has ORC", exception.getMessage());
  }

  @Test
  void testDeletionVectorsRefuseTheLsmStorageLayout() {
    HoodieTableConfig config = new HoodieTableConfig();
    config.setValue(HoodieTableConfig.VERSION, "10");
    config.setValue(HoodieTableConfig.TYPE, HoodieTableType.MERGE_ON_READ.name());
    config.setValue(HoodieTableConfig.TABLE_STORAGE_LAYOUT, HoodieTableConfig.TableStorageLayout.LSM_TREE.configValue());
    config.setValue(HoodieTableConfig.DELETION_VECTORS_ENABLE, "true");
    HoodieException exception = assertThrows(HoodieException.class,
        () -> config.getTableFormat(TimelineLayoutVersion.CURR_LAYOUT_VERSION));
    assertEquals(HoodieTableConfig.DELETION_VECTORS_ENABLE.key() + " requires the default storage layout, the table has lsm_tree",
        exception.getMessage());
  }

  @Test
  void testDeletionVectorsPropertyIsKeptOnOlderTableVersions() {
    assertTrue(HoodieTableConfig.validateConfigVersion(HoodieTableConfig.DELETION_VECTORS_ENABLE, HoodieTableVersion.SIX));
  }

  @Test
  void testGetTableFormatFailsOnUnknownName() {
    HoodieTableConfig config = new HoodieTableConfig();
    config.setValue(HoodieTableConfig.TABLE_FORMAT, "missing-format");
    HoodieException exception = assertThrows(HoodieException.class,
        () -> config.getTableFormat(TimelineLayoutVersion.CURR_LAYOUT_VERSION));
    assertEquals("Table format 'missing-format' set by hoodie.table.format matches none of the table formats found "
        + "[native, test-format]; add the jar that provides it to the classpath", exception.getMessage());
  }

  @Test
  void testCreate() throws IOException {
    assertTrue(
        storage.exists(new StoragePath(metaPath, HoodieTableConfig.HOODIE_PROPERTIES_FILE)));
    HoodieTableConfig config = new HoodieTableConfig(storage, metaPath);
    assertEquals(7, config.getProps().size());
  }

  @Test
  void testUpdate() throws IOException {
    Properties updatedProps = new Properties();
    updatedProps.setProperty(HoodieTableConfig.NAME.key(), "test-table2");
    updatedProps.setProperty(HoodieTableConfig.ORDERING_FIELDS.key(), "new_field");
    HoodieTableConfig.update(storage, metaPath, updatedProps);

    assertTrue(storage.exists(cfgPath));
    assertFalse(storage.exists(backupCfgPath));
    HoodieTableConfig config = new HoodieTableConfig(storage, metaPath);
    assertEquals(8, config.getProps().size());
    assertEquals("test-table2", config.getTableName());
    assertEquals(Collections.singletonList("new_field"), config.getOrderingFields());
    assertEquals(Option.of("new_field"), config.getOrderingFieldsStr());
  }

  @Test
  void testDelete() throws IOException {
    Set<String> deletedProps = CollectionUtils.createSet(HoodieTableConfig.TIMELINE_HISTORY_PATH.key(),
        "hoodie.invalid.config");
    HoodieTableConfig.delete(storage, metaPath, deletedProps);

    assertTrue(storage.exists(cfgPath));
    assertFalse(storage.exists(backupCfgPath));
    HoodieTableConfig config = new HoodieTableConfig(storage, metaPath);
    assertEquals(6, config.getProps().size());
    assertNull(config.getProps().getProperty("hoodie.invalid.config"));
    assertFalse(config.getProps().contains(HoodieTableConfig.TIMELINE_HISTORY_PATH.key()));
  }

  @Test
  void testUpdateAndDelete() throws IOException {
    Properties updatedProps = new Properties();
    updatedProps.setProperty(HoodieTableConfig.NAME.key(), "test-table2");
    updatedProps.setProperty(HoodieTableConfig.ORDERING_FIELDS.key(), "new_field");
    updatedProps.setProperty(HoodieTableConfig.PARTITION_FIELDS.key(), "partition_path");
    HoodieTableConfig.update(storage, metaPath, updatedProps);

    assertTrue(storage.exists(cfgPath));
    assertFalse(storage.exists(backupCfgPath));
    HoodieTableConfig config = new HoodieTableConfig(storage, metaPath);
    assertEquals(9, config.getProps().size());
    assertEquals("test-table2", config.getTableName());
    assertEquals(Collections.singletonList("new_field"), config.getOrderingFields());
    assertEquals("partition_path", config.getPartitionFields().get()[0]);

    // update 1 property and delete 1 property
    updatedProps = new Properties();
    updatedProps.setProperty(HoodieTableConfig.ORDERING_FIELDS.key(), "new_field2");
    Set<String> propsToDelete = new HashSet<>();
    propsToDelete.add(HoodieTableConfig.PARTITION_FIELDS.key());
    // delete a non-existent property as well
    propsToDelete.add(HoodieTableConfig.RECORDKEY_FIELDS.key());
    HoodieTableConfig.updateAndDeleteProps(storage, metaPath, updatedProps, propsToDelete);
    config = new HoodieTableConfig(storage, metaPath);
    assertEquals(8, config.getProps().size());
    assertEquals("test-table2", config.getTableName());
    assertEquals(Collections.singletonList("new_field2"), config.getOrderingFields());
    assertFalse(config.getPartitionFields().isPresent());

    // just delete 1 property w/o updating anything.
    updatedProps = new Properties();
    HoodieTableConfig.updateAndDeleteProps(storage, metaPath, updatedProps, Collections.singleton(HoodieTableConfig.ORDERING_FIELDS.key()));
    config = new HoodieTableConfig(storage, metaPath);
    assertEquals(7, config.getProps().size());
    assertEquals("test-table2", config.getTableName());
    assertTrue(config.getOrderingFields().isEmpty());
    assertFalse(config.getPartitionFields().isPresent());
  }

  @Test
  void testReadsWhenPropsFileDoesNotExist() throws IOException {
    storage.deleteFile(cfgPath);
    assertThrows(HoodieIOException.class, () -> {
      new HoodieTableConfig(storage, metaPath);
    });
  }

  @Test
  void testReadsWithoutMetaFolderFailWithoutRetrying() throws IOException {
    HoodieStorage spiedStorage = spy(storage);
    StoragePath missingMetaPath = new StoragePath(basePath, "missing/" + HoodieTableMetaClient.METAFOLDER_NAME);
    assertThrows(TableNotFoundException.class, () -> ConfigUtils.fetchConfigs(spiedStorage, missingMetaPath,
        HoodieTableConfig.HOODIE_PROPERTIES_FILE, HoodieTableConfig.HOODIE_PROPERTIES_FILE_BACKUP, 3, 1));
    // a single attempt: the properties file and its backup
    verify(spiedStorage, times(2)).open(any());
  }

  @Test
  void testReadsWithoutPropertiesRetryWhileMetaFolderExists() throws IOException {
    HoodieStorage spiedStorage = spy(storage);
    StoragePath emptyMetaPath = new StoragePath(basePath, "empty/" + HoodieTableMetaClient.METAFOLDER_NAME);
    storage.createDirectory(emptyMetaPath);
    assertThrows(HoodieIOException.class, () -> ConfigUtils.fetchConfigs(spiedStorage, emptyMetaPath,
        HoodieTableConfig.HOODIE_PROPERTIES_FILE, HoodieTableConfig.HOODIE_PROPERTIES_FILE_BACKUP, 3, 1));
    // three attempts, as a concurrent update of the properties may still complete
    verify(spiedStorage, times(6)).open(any());
  }

  @Test
  void testReadsWithUpdateFailures() throws IOException {
    HoodieTableConfig config = new HoodieTableConfig(storage, metaPath);
    storage.deleteFile(cfgPath);
    try (OutputStream out = storage.create(backupCfgPath)) {
      config.getProps().store(out, "");
    }

    assertFalse(storage.exists(cfgPath));
    assertTrue(storage.exists(backupCfgPath));
    config = new HoodieTableConfig(storage, metaPath);
    assertEquals(7, config.getProps().size());
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testUpdateRecovery(boolean shouldPropsFileExist) throws IOException {
    HoodieTableConfig config = new HoodieTableConfig(storage, metaPath);
    if (!shouldPropsFileExist) {
      storage.deleteFile(cfgPath);
    }
    try (OutputStream out = storage.create(backupCfgPath)) {
      config.getProps().store(out, "");
    }

    recoverIfNeeded(storage, cfgPath, backupCfgPath);
    assertTrue(storage.exists(cfgPath));
    assertFalse(storage.exists(backupCfgPath));
    config = new HoodieTableConfig(storage, metaPath);
    assertEquals(7, config.getProps().size());
  }

  @Test
  void testUpdateRecoveryWithInvalidProps() throws IOException {
    // 1. Actual props is invalid, populate it from backup if they are valid
    HoodieTableConfig config = new HoodieTableConfig(storage, metaPath);
    try (OutputStream out = storage.create(backupCfgPath)) {
      config.getProps().store(out, "");
    }
    storage.deleteFile(cfgPath);
    // create the empty file
    storage.create(cfgPath);
    recoverIfNeeded(storage, cfgPath, backupCfgPath);
    assertTrue(storage.exists(cfgPath));
    assertFalse(storage.exists(backupCfgPath));
    config = new HoodieTableConfig(storage, metaPath);
    assertEquals(7, config.getProps().size());

    // 2. Backup properties file is also invalid
    try (InputStream in = storage.open(cfgPath);
            OutputStream out = storage.create(backupCfgPath)) {
      TypedProperties props = new TypedProperties();
      props.load(in);
      // Keeping the invalid checksum
      props.setProperty(TABLE_CHECKSUM.key(), "000000000");
      props.store(out, "");
    }
    storage.deleteFile(cfgPath);
    assertThrows(IOException.class, () -> recoverIfNeeded(storage, cfgPath, backupCfgPath));
    assertFalse(storage.exists(backupCfgPath));
    assertFalse(storage.exists(cfgPath));
  }

  @Test
  void testReadRetry() throws IOException {
    // When both the hoodie.properties and hoodie.properties.backup do not exist then the read fails
    storage.rename(cfgPath, new StoragePath(cfgPath.toString() + ".bak"));
    assertThrows(HoodieIOException.class, () -> new HoodieTableConfig(storage, metaPath));

    // Should return the backup config if hoodie.properties is not present
    storage.rename(new StoragePath(cfgPath.toString() + ".bak"), backupCfgPath);
    new HoodieTableConfig(storage, metaPath);

    // Should return backup config if hoodie.properties is corrupted
    Properties props = new Properties();
    props.put(TABLE_CHECKSUM.key(), "0");
    try (OutputStream out = storage.create(cfgPath)) {
      props.store(out, "Wrong checksum in file so is invalid");
    }
    new HoodieTableConfig(storage, metaPath);

    // Should throw exception if both hoodie.properties and backup are corrupted
    try (OutputStream out = storage.create(backupCfgPath)) {
      props.store(out, "Wrong checksum in file so is invalid");
    }
    assertThrows(IllegalArgumentException.class, () -> new HoodieTableConfig(storage, metaPath));
  }

  @Test
  void testConcurrentlyUpdate() throws ExecutionException, InterruptedException {
    final ExecutorService executor = Executors.newFixedThreadPool(2);
    Future updaterFuture = executor.submit(() -> {
      for (int i = 0; i < 100; i++) {
        Properties updatedProps = new Properties();
        updatedProps.setProperty(HoodieTableConfig.NAME.key(), "test-table" + i);
        updatedProps.setProperty(HoodieTableConfig.ORDERING_FIELDS.key(), "new_field" + i);
        HoodieTableConfig.update(storage, metaPath, updatedProps);
      }
    });

    Future readerFuture = executor.submit(() -> {
      for (int i = 0; i < 100; i++) {
        // Try to load the table properties, won't throw any exception
        new HoodieTableConfig(storage, metaPath);
      }
    });

    updaterFuture.get();
    readerFuture.get();
    executor.shutdown();
  }

  @ParameterizedTest
  @EnumSource(value = HoodieTableVersion.class, names = {"SEVEN", "EIGHT"})
  void testPartitionFields(HoodieTableVersion version) {
    Properties updatedProps = new Properties();
    updatedProps.setProperty(HoodieTableConfig.PARTITION_FIELDS.key(), version.greaterThan(HoodieTableVersion.SEVEN) ? "p1:simple,p2:timestamp" : "p1,p2");
    updatedProps.setProperty(HoodieTableConfig.VERSION.key(), String.valueOf(HoodieTableVersion.EIGHT.versionCode()));
    HoodieTableConfig.update(storage, metaPath, updatedProps);

    // Test makes sure that the partition fields returned by table config do not have partition type
    // to ensure backward compatibility for the API
    HoodieTableConfig config = new HoodieTableConfig(storage, metaPath);
    assertArrayEquals(new String[] {"p1", "p2"}, config.getPartitionFields().get());
    assertEquals("p1,p2", config.getPartitionFieldProp());
  }

  @ParameterizedTest
  @ValueSource(strings = {"p1:simple,p2:timestamp", "p1,p2"})
  void testPartitionFieldAPIs(String partitionFields) {
    Properties updatedProps = new Properties();
    updatedProps.setProperty(HoodieTableConfig.PARTITION_FIELDS.key(), partitionFields);
    HoodieTableConfig.update(storage, metaPath, updatedProps);

    HoodieTableConfig config = new HoodieTableConfig(storage, metaPath);
    assertEquals(partitionFields, HoodieTableConfig.getPartitionFieldPropForKeyGenerator(config).get());
    assertEquals("p1,p2", HoodieTableConfig.getPartitionFieldProp(config).get());
    assertArrayEquals(Arrays.stream(partitionFields.split(BaseKeyGenerator.FIELD_SEPARATOR)).toArray(), HoodieTableConfig.getPartitionFieldsForKeyGenerator(config).get().toArray());
    assertArrayEquals(new String[] {"p1", "p2"}, HoodieTableConfig.getPartitionFields(config).get());
    assertEquals("p1", HoodieTableConfig.getPartitionFieldWithoutKeyGenPartitionType(partitionFields.split(",")[0], config));
  }

  /**
   * The resolution rules themselves are unit-tested in {@code TestHoodieTableConfigMetaFieldsMode} against an
   * in-memory config. This covers the part that needs real storage: that the mode survives a
   * {@code hoodie.properties} write / read round trip and still resolves the same way afterwards.
   */
  @ParameterizedTest
  @ValueSource(strings = {"ALL", "NONE", "COMMIT_TIME_ONLY", "FILE_NAME_ONLY", "COMMIT_TIME_AND_FILE_NAME"})
  void testMetaFieldsModeSurvivesAPropertiesRoundTrip(String modeName) {
    MetaFieldsMode mode = MetaFieldsMode.valueOf(modeName);
    Properties updatedProps = new Properties();
    updatedProps.setProperty(HoodieTableConfig.META_FIELDS_MODE.key(), mode.name());
    // Written the way TableBuilder writes it: the legacy boolean is derived from the mode, never
    // taken from the caller, so hoodie.properties cannot contradict itself.
    updatedProps.setProperty(HoodieTableConfig.POPULATE_META_FIELDS.key(),
        String.valueOf(mode.toLegacyPopulateMetaFields()));
    HoodieTableConfig.update(storage, metaPath, updatedProps);

    HoodieTableConfig config = new HoodieTableConfig(storage, metaPath);
    assertEquals(mode, config.getMetaFieldsMode());
    assertEquals(mode.name(), config.getString(HoodieTableConfig.META_FIELDS_MODE));
    assertEquals(mode.toLegacyPopulateMetaFields(), config.populateMetaFields(),
        "populateMetaFields() is derived from the mode, so it must agree after a reload");
    assertEquals(mode.isCommitTimePopulated(), config.isCommitTimePopulated());
    assertEquals(mode.isFileNamePopulated(), config.isFileNamePopulated());
  }

  @Test
  void testValidateConfigVersion() {
    assertTrue(HoodieTableConfig.validateConfigVersion(HoodieTableConfig.INITIAL_VERSION, HoodieTableVersion.EIGHT));
    assertTrue(HoodieTableConfig.validateConfigVersion(ConfigProperty.key("").noDefaultValue().withDocumentation(""),
        HoodieTableVersion.SIX));
    assertFalse(HoodieTableConfig.validateConfigVersion(HoodieTableConfig.TABLE_STORAGE_LAYOUT, HoodieTableVersion.NINE));
    assertTrue(HoodieTableConfig.validateConfigVersion(HoodieTableConfig.TABLE_STORAGE_LAYOUT, HoodieTableVersion.TEN));
    assertFalse(HoodieTableConfig.validateConfigVersion(HoodieTableConfig.INITIAL_VERSION, HoodieTableVersion.SIX));
  }

  /**
   * {@code hoodie.meta.fields.mode} must remain valid on every table version 1.x can write, down to
   * v6. Meta-field population is not a v10 concept: a table that old can carry a selective mode, set
   * at creation or through the hudi-cli.
   *
   * <p>This is a real hazard rather than a hypothetical one. Giving the property a
   * {@code sinceVersion} would make {@code validateConfigVersion} return false below that version,
   * and {@code dropInvalidConfigs} then *removes* the property from the loaded config -- so an
   * older table would silently revert to ALL and start writing meta columns its files do not have.
   * It reads like tidy housekeeping and would be a data-correctness bug.
   */
  @ParameterizedTest
  @EnumSource(value = HoodieTableVersion.class, names = {"SIX", "EIGHT", "NINE", "TEN"})
  void testMetaFieldsModeIsValidOnEveryWritableTableVersion(HoodieTableVersion tableVersion) {
    assertTrue(HoodieTableConfig.validateConfigVersion(HoodieTableConfig.META_FIELDS_MODE, tableVersion),
        "hoodie.meta.fields.mode must not be version-gated; it would be stripped on " + tableVersion);
  }

  @Test
  void testMetaFieldsModeSurvivesConfigVersionDroppingOnAnOldTable() {
    // End to end through the drop path rather than the predicate alone: a v6 table carrying a
    // selective mode must still have it after validateConfigVersions runs.
    HoodieConfig config = new HoodieConfig();
    config.setValue(HoodieTableConfig.META_FIELDS_MODE, MetaFieldsMode.COMMIT_TIME_ONLY.name());
    config.setValue(HoodieTableConfig.POPULATE_META_FIELDS, "false");
    config.setValue(HoodieTableConfig.VERSION, String.valueOf(HoodieTableVersion.SIX.versionCode()));

    HoodieTableConfig.dropInvalidConfigs(config);

    assertEquals(MetaFieldsMode.COMMIT_TIME_ONLY.name(),
        config.getString(HoodieTableConfig.META_FIELDS_MODE),
        "the mode must survive on a v6 table -- Uber-style deployments set it there via hudi-cli");
  }

  @ParameterizedTest
  @EnumSource(value = HoodieTableVersion.class, names = {"SIX", "EIGHT", "NINE", "TEN"})
  void testComplexKeyGenEncodingSurvivesConfigVersionDropping(HoodieTableVersion tableVersion) {
    // the property records what the table's data carries, so it is kept on every table version
    HoodieConfig config = new HoodieConfig();
    config.setValue(HoodieTableConfig.COMPLEX_KEYGEN_ENCODING, ComplexKeyGenEncoding.VALUE_ONLY.name());
    config.setValue(HoodieTableConfig.VERSION, String.valueOf(tableVersion.versionCode()));

    HoodieTableConfig.dropInvalidConfigs(config);

    assertEquals(ComplexKeyGenEncoding.VALUE_ONLY.name(), config.getString(HoodieTableConfig.COMPLEX_KEYGEN_ENCODING),
        "the recorded encoding must survive on a " + tableVersion + " table");
  }

  @ParameterizedTest
  @EnumSource(value = HoodieTableVersion.class, names = {"SIX", "EIGHT", "NINE", "TEN"})
  void testTimestampPartitionFractionalSecondsSurvivesConfigVersionDropping(HoodieTableVersion tableVersion) {
    // loading the table keeps the layout its partition paths were written in, at any table version
    HoodieConfig config = new HoodieConfig();
    config.setValue(HoodieTableConfig.TIMESTAMP_PARTITION_FRACTIONAL_SECONDS, "true");
    config.setValue(HoodieTableConfig.VERSION, String.valueOf(tableVersion.versionCode()));

    HoodieTableConfig.dropInvalidConfigs(config);

    assertEquals("true", config.getString(HoodieTableConfig.TIMESTAMP_PARTITION_FRACTIONAL_SECONDS));
  }

  @Test
  void testNewTableRecordsTimestampPartitionFractionalSeconds() {
    assertEquals("true", newTableProps(HoodieTableVersion.TEN, "ts", null)
        .getProperty(HoodieTableConfig.TIMESTAMP_PARTITION_FRACTIONAL_SECONDS.key()));
    // a table created at an older version keeps the layout the writers of that version produce
    assertEquals("false", newTableProps(HoodieTableVersion.NINE, "ts", null)
        .getProperty(HoodieTableConfig.TIMESTAMP_PARTITION_FRACTIONAL_SECONDS.key()));
    assertEquals("false", newTableProps(HoodieTableVersion.TEN, "ts", false)
        .getProperty(HoodieTableConfig.TIMESTAMP_PARTITION_FRACTIONAL_SECONDS.key()));
    // an older writer truncates the fractional seconds, so a table created at an older version cannot keep them
    assertThrows(IllegalArgumentException.class, () -> newTableProps(HoodieTableVersion.NINE, "ts", true));
    assertEquals("false", newTableProps(HoodieTableVersion.NINE, "ts", false)
        .getProperty(HoodieTableConfig.TIMESTAMP_PARTITION_FRACTIONAL_SECONDS.key()));
    assertFalse(newTableProps(HoodieTableVersion.TEN, null, null)
        .containsKey(HoodieTableConfig.TIMESTAMP_PARTITION_FRACTIONAL_SECONDS.key()));
  }

  @Test
  void testTableInitializedAgainKeepsItsTimestampPartitionFractionalSeconds() throws IOException {
    String key = HoodieTableConfig.TIMESTAMP_PARTITION_FRACTIONAL_SECONDS.key();
    String tablePath = new StoragePath(basePath, "partitioned").toString();
    HoodieTableMetaClient created = HoodieTableMetaClient.newTableBuilder()
        .setTableType(HoodieTableType.COPY_ON_WRITE)
        .setTableName("test-table")
        .setTableVersion(HoodieTableVersion.TEN)
        .setPartitionFields("ts")
        .initTable(HoodieTestUtils.getDefaultStorageConf(), tablePath);
    assertEquals("true", created.getTableConfig().getString(key));

    // ALTER TABLE RENAME initializes the table again from its own properties
    HoodieTableMetaClient renamed = HoodieTableMetaClient.newTableBuilder()
        .fromProperties(created.getTableConfig().getProps())
        .setTableName("renamed")
        .initTable(HoodieTestUtils.getDefaultStorageConf(), tablePath);
    assertEquals("true", renamed.getTableConfig().getString(key));

    // A table that records no value truncates, as one written by a release that predates the property, and
    // taking the default of a new table would move its rows with fractional seconds to other partition paths
    HoodieTableConfig.delete(renamed.getStorage(), renamed.getMetaPath(), Collections.singleton(key));
    HoodieTableMetaClient renamedAgain = HoodieTableMetaClient.newTableBuilder()
        .fromProperties(HoodieTestUtils.createMetaClient(tablePath).getTableConfig().getProps())
        .setTableName("renamed_again")
        .initTable(HoodieTestUtils.getDefaultStorageConf(), tablePath);
    assertEquals("renamed_again", renamedAgain.getTableConfig().getTableName());
    assertEquals("ts", renamedAgain.getTableConfig().getProps().getProperty(HoodieTableConfig.PARTITION_FIELDS.key()));
    assertFalse(renamedAgain.getTableConfig().contains(key));

    // The same holds without the table's properties: an existing table is never given the default
    HoodieTableMetaClient initializedAgain = HoodieTableMetaClient.newTableBuilder()
        .setTableType(HoodieTableType.COPY_ON_WRITE)
        .setTableName("test-table")
        .setTableVersion(HoodieTableVersion.TEN)
        .setPartitionFields("ts")
        .initTable(HoodieTestUtils.getDefaultStorageConf(), tablePath);
    assertFalse(initializedAgain.getTableConfig().contains(key));
  }

  private static Properties newTableProps(HoodieTableVersion tableVersion, String partitionFields, Boolean fractionalSeconds) {
    return HoodieTableMetaClient.newTableBuilder()
        .setTableType(HoodieTableType.COPY_ON_WRITE)
        .setTableName("test-table")
        .setTableVersion(tableVersion)
        .setPartitionFields(partitionFields)
        .setTimestampPartitionFractionalSeconds(fractionalSeconds)
        .build();
  }

  private static Stream<Arguments> tableVersionsAndMetaFieldsModes() {
    return Stream.of(HoodieTableVersion.SIX, HoodieTableVersion.NINE, HoodieTableVersion.TEN)
        .flatMap(version -> Arrays.stream(MetaFieldsMode.values())
            .map(mode -> arguments(version, mode)));
  }

  /**
   * {@link HoodieTableConfig#create} must derive and persist the legacy populate boolean below
   * table version 10 on its own: callers such as the repair-overwrite-props procedure invoke it
   * directly with user-supplied properties, without going through the table builder that also
   * derives the boolean. From version 10 the mode alone is recorded.
   */
  @ParameterizedTest
  @MethodSource("tableVersionsAndMetaFieldsModes")
  void testCreatePersistsLegacyBooleanPerTableVersion(HoodieTableVersion version, MetaFieldsMode mode)
      throws IOException {
    StoragePath versionedMetaPath = new StoragePath(basePath,
        "v" + version.versionCode() + "-" + mode.name() + "/" + HoodieTableMetaClient.METAFOLDER_NAME);
    Properties props = new Properties();
    props.setProperty(HoodieTableConfig.NAME.key(), "test-table");
    props.setProperty(HoodieTableConfig.VERSION.key(), String.valueOf(version.versionCode()));
    props.setProperty(HoodieTableConfig.META_FIELDS_MODE.key(), mode.name());
    HoodieTableConfig.create(storage, versionedMetaPath, props);

    HoodieTableConfig persisted = new HoodieTableConfig(storage, versionedMetaPath);
    if (version.lesserThan(HoodieTableVersion.TEN)) {
      assertEquals(Boolean.toString(mode.toLegacyPopulateMetaFields()),
          persisted.getProps().getProperty(HoodieTableConfig.POPULATE_META_FIELDS.key()),
          "create() must persist the derived boolean below v10 for unpatched readers, " + mode);
    } else {
      assertFalse(persisted.getProps().containsKey(HoodieTableConfig.POPULATE_META_FIELDS.key()),
          "create() must record the mode alone from v10, " + mode);
    }
  }

  @Test
  void testDropInvalidConfigs() {
    // test invalid configs are dropped
    HoodieConfig config = new HoodieConfig();
    config.setValue(HoodieTableConfig.VERSION, String.valueOf(HoodieTableVersion.SIX.versionCode()));
    config.setValue(HoodieTableConfig.INITIAL_VERSION, String.valueOf(HoodieTableVersion.EIGHT.versionCode()));
    config.setValue(RECORD_MERGE_MODE, COMMIT_TIME_ORDERING.name());

    HoodieTableConfig.dropInvalidConfigs(config);
    assertTrue(config.contains(HoodieTableConfig.VERSION));
    assertFalse(config.contains(HoodieTableConfig.INITIAL_VERSION));
    assertFalse(config.contains(RECORD_MERGE_MODE));

    // test valid ones are not dropped
    config = new HoodieConfig();
    config.setValue(HoodieTableConfig.VERSION, String.valueOf(HoodieTableVersion.EIGHT.versionCode()));
    config.setValue(RECORD_MERGE_MODE, COMMIT_TIME_ORDERING.name());
    HoodieTableConfig.dropInvalidConfigs(config);
    assertTrue(config.contains(RECORD_MERGE_MODE));
  }

  @Test
  void testDefinedTableConfigs() {
    List<ConfigProperty<?>> configProperties = HoodieTableConfig.definedTableConfigs();
    assertEquals(49, configProperties.size());
    configProperties.forEach(c -> {
      assertNotNull(c);
      assertFalse(c.doc().isEmpty());
    });
  }

  @Test
  void testTableMergeProperties() throws IOException {
    // for out of the box, there are no merge properties
    HoodieTableConfig config = new HoodieTableConfig(storage, metaPath);
    assertTrue(config.getTableMergeProperties(config.getPayloadClass()).isEmpty());

    // delete and re-create w/ merge properties
    storage.deleteFile(cfgPath);
    storage.deleteFile(backupCfgPath);

    Properties props = new Properties();
    props.setProperty(HoodieTableConfig.NAME.key(), "test-table");
    // no merge props
    props.setProperty(HoodieTableConfig.RECORD_MERGE_PROPERTY_PREFIX + "key1", "value1");
    props.setProperty(HoodieTableConfig.RECORD_MERGE_PROPERTY_PREFIX + "key2", "value2");
    // add some random property which does not match the prefix.
    props.setProperty("key3", "value3");

    initializeNewTableConfig(props);
    config = new HoodieTableConfig(storage, metaPath);
    Map<String, String> expectedProps = new HashMap<>();
    expectedProps.put("key1","value1");
    expectedProps.put("key2","value2");
    assertEquals(expectedProps, config.getTableMergeProperties(config.getPayloadClass()));
  }

  private static Stream<Arguments> testInferMergingConfigsForPreV9Table() {
    String defaultPayload = DefaultHoodieRecordPayload.class.getName();
    String overwritePayload = OverwriteWithLatestAvroPayload.class.getName();
    String customPayload = "custom_payload";
    String customStrategy = "custom_strategy";
    String orderingFieldName = "timestamp";

    Stream<Arguments> arguments = Stream.of(
        //test empty args with both null and ""
        arguments(null, null, null, null,
            "false", COMMIT_TIME_ORDERING, overwritePayload, COMMIT_TIME_BASED_MERGE_STRATEGY_UUID),
        arguments(null, null, null, "",
            "false", COMMIT_TIME_ORDERING, overwritePayload, COMMIT_TIME_BASED_MERGE_STRATEGY_UUID),
        arguments(null, null, null, orderingFieldName,
            "false", EVENT_TIME_ORDERING, defaultPayload, EVENT_TIME_BASED_MERGE_STRATEGY_UUID),
        arguments(null, "", "", null,
            "false", COMMIT_TIME_ORDERING, overwritePayload, COMMIT_TIME_BASED_MERGE_STRATEGY_UUID),
        arguments(null, "", "", orderingFieldName,
            "false", EVENT_TIME_ORDERING, defaultPayload, EVENT_TIME_BASED_MERGE_STRATEGY_UUID),

        //test legal event time ordering combos
        arguments(EVENT_TIME_ORDERING, null, null, null,
            "false", EVENT_TIME_ORDERING, defaultPayload, EVENT_TIME_BASED_MERGE_STRATEGY_UUID),
        arguments(EVENT_TIME_ORDERING, null, null, orderingFieldName,
            "false", EVENT_TIME_ORDERING, defaultPayload, EVENT_TIME_BASED_MERGE_STRATEGY_UUID),
        arguments(EVENT_TIME_ORDERING, defaultPayload, null, orderingFieldName,
            "false", EVENT_TIME_ORDERING, defaultPayload, EVENT_TIME_BASED_MERGE_STRATEGY_UUID),
        arguments(EVENT_TIME_ORDERING, defaultPayload, EVENT_TIME_BASED_MERGE_STRATEGY_UUID, orderingFieldName,
            "false", EVENT_TIME_ORDERING, defaultPayload, EVENT_TIME_BASED_MERGE_STRATEGY_UUID),
        arguments(EVENT_TIME_ORDERING, null, EVENT_TIME_BASED_MERGE_STRATEGY_UUID, orderingFieldName,
            "false", EVENT_TIME_ORDERING, defaultPayload, EVENT_TIME_BASED_MERGE_STRATEGY_UUID),
        arguments(null, defaultPayload, null, null,
            "false", EVENT_TIME_ORDERING, defaultPayload, EVENT_TIME_BASED_MERGE_STRATEGY_UUID),
        arguments(null, defaultPayload, null, orderingFieldName,
            "false", EVENT_TIME_ORDERING, defaultPayload, EVENT_TIME_BASED_MERGE_STRATEGY_UUID),
        arguments(null, defaultPayload, EVENT_TIME_BASED_MERGE_STRATEGY_UUID, orderingFieldName,
            "false", EVENT_TIME_ORDERING, defaultPayload, EVENT_TIME_BASED_MERGE_STRATEGY_UUID),
        arguments(null, null, EVENT_TIME_BASED_MERGE_STRATEGY_UUID, null,
            "false", EVENT_TIME_ORDERING, defaultPayload, EVENT_TIME_BASED_MERGE_STRATEGY_UUID),
        arguments(null, null, EVENT_TIME_BASED_MERGE_STRATEGY_UUID, orderingFieldName,
            "false", EVENT_TIME_ORDERING, defaultPayload, EVENT_TIME_BASED_MERGE_STRATEGY_UUID),

        //test legal commit time ordering combos
        arguments(COMMIT_TIME_ORDERING, null, null, null,
            "false", COMMIT_TIME_ORDERING, overwritePayload, COMMIT_TIME_BASED_MERGE_STRATEGY_UUID),
        arguments(COMMIT_TIME_ORDERING, null, null, "",
            "false", COMMIT_TIME_ORDERING, overwritePayload, COMMIT_TIME_BASED_MERGE_STRATEGY_UUID),
        arguments(COMMIT_TIME_ORDERING, null, null, orderingFieldName,
            "false", COMMIT_TIME_ORDERING, overwritePayload, COMMIT_TIME_BASED_MERGE_STRATEGY_UUID),
        arguments(COMMIT_TIME_ORDERING, overwritePayload, null, null,
            "false", COMMIT_TIME_ORDERING, overwritePayload, COMMIT_TIME_BASED_MERGE_STRATEGY_UUID),
        arguments(COMMIT_TIME_ORDERING, overwritePayload, COMMIT_TIME_BASED_MERGE_STRATEGY_UUID, null,
            "false", COMMIT_TIME_ORDERING, overwritePayload, COMMIT_TIME_BASED_MERGE_STRATEGY_UUID),
        arguments(COMMIT_TIME_ORDERING, null, COMMIT_TIME_BASED_MERGE_STRATEGY_UUID, null,
            "false", COMMIT_TIME_ORDERING, overwritePayload, COMMIT_TIME_BASED_MERGE_STRATEGY_UUID),
        arguments(null, overwritePayload, null, null,
            "false", COMMIT_TIME_ORDERING, overwritePayload, COMMIT_TIME_BASED_MERGE_STRATEGY_UUID),
        arguments(null, overwritePayload, null, "",
            "false", COMMIT_TIME_ORDERING, overwritePayload, COMMIT_TIME_BASED_MERGE_STRATEGY_UUID),
        arguments(null, overwritePayload, null, orderingFieldName,
            "false", COMMIT_TIME_ORDERING, overwritePayload, COMMIT_TIME_BASED_MERGE_STRATEGY_UUID),
        arguments(null, overwritePayload, COMMIT_TIME_BASED_MERGE_STRATEGY_UUID, null,
            "false", COMMIT_TIME_ORDERING, overwritePayload, COMMIT_TIME_BASED_MERGE_STRATEGY_UUID),
        arguments(null, null, COMMIT_TIME_BASED_MERGE_STRATEGY_UUID, null,
            "false", COMMIT_TIME_ORDERING, overwritePayload, COMMIT_TIME_BASED_MERGE_STRATEGY_UUID),
        arguments(null, null, COMMIT_TIME_BASED_MERGE_STRATEGY_UUID, orderingFieldName,
            "false", COMMIT_TIME_ORDERING, overwritePayload, COMMIT_TIME_BASED_MERGE_STRATEGY_UUID),

        //test legal custom merge mode combos
        arguments(CUSTOM, customPayload, null, null,
            "false", CUSTOM, customPayload, PAYLOAD_BASED_MERGE_STRATEGY_UUID),
        arguments(CUSTOM, customPayload, PAYLOAD_BASED_MERGE_STRATEGY_UUID, null,
            "false", CUSTOM, customPayload, PAYLOAD_BASED_MERGE_STRATEGY_UUID),
        arguments(null, customPayload, PAYLOAD_BASED_MERGE_STRATEGY_UUID, null,
            "false", CUSTOM, customPayload, PAYLOAD_BASED_MERGE_STRATEGY_UUID),
        arguments(null, customPayload, null, null,
            "false", CUSTOM, customPayload, PAYLOAD_BASED_MERGE_STRATEGY_UUID),
        arguments(CUSTOM, null, customStrategy, null,
            "false", CUSTOM, defaultPayload, customStrategy),
        arguments(CUSTOM, customPayload, customStrategy, null,
            "false", CUSTOM, customPayload, null),

        //test legal configs that work but should not be used usually
        arguments(CUSTOM, defaultPayload, customStrategy, null,
            "six-only", CUSTOM, defaultPayload, customStrategy),
        arguments(CUSTOM, defaultPayload, PAYLOAD_BASED_MERGE_STRATEGY_UUID, null,
            "six-only", CUSTOM, defaultPayload, PAYLOAD_BASED_MERGE_STRATEGY_UUID),
        arguments(CUSTOM, overwritePayload, PAYLOAD_BASED_MERGE_STRATEGY_UUID, null,
            "six-only", CUSTOM, overwritePayload, PAYLOAD_BASED_MERGE_STRATEGY_UUID),
        arguments(null, defaultPayload, PAYLOAD_BASED_MERGE_STRATEGY_UUID, null,
            "false", null, defaultPayload, null),
        arguments(null, overwritePayload, PAYLOAD_BASED_MERGE_STRATEGY_UUID, null,
            "false", null, overwritePayload, null),

        //test illegal combos due to missing info
        arguments(CUSTOM, null, null, null,
            "true", null, null, null),
        arguments(CUSTOM, null, PAYLOAD_BASED_MERGE_STRATEGY_UUID, null,
            "true", null, null, null),

        //test illegal combos
        arguments(EVENT_TIME_ORDERING, overwritePayload, null, orderingFieldName,
            "true", null, null, null),
        arguments(EVENT_TIME_ORDERING, customPayload, null, orderingFieldName,
            "true", null, null, null),
        arguments(EVENT_TIME_ORDERING, null, COMMIT_TIME_BASED_MERGE_STRATEGY_UUID, orderingFieldName,
            "true", null, null, null),
        arguments(EVENT_TIME_ORDERING, null, customStrategy, orderingFieldName,
            "true", null, null, null),
        arguments(EVENT_TIME_ORDERING, null, PAYLOAD_BASED_MERGE_STRATEGY_UUID, orderingFieldName,
            "true", null, null, null),
        arguments(COMMIT_TIME_ORDERING, defaultPayload, null, null,
            "true", null, null, null),
        arguments(COMMIT_TIME_ORDERING, customPayload, null, null,
            "true", null, null, null),
        arguments(COMMIT_TIME_ORDERING, null, EVENT_TIME_BASED_MERGE_STRATEGY_UUID, null,
            "true", null, null, null),
        arguments(COMMIT_TIME_ORDERING, null, customStrategy, null,
            "true", null, null, null),
        arguments(COMMIT_TIME_ORDERING, null, PAYLOAD_BASED_MERGE_STRATEGY_UUID, null,
            "true", null, null, null),
        arguments(CUSTOM, defaultPayload, null, null,
            "true", null, null, null),
        arguments(CUSTOM, overwritePayload, null, null,
            "true", null, null, null),
        arguments(CUSTOM, null, EVENT_TIME_BASED_MERGE_STRATEGY_UUID, null,
            "true", null, null, null),
        arguments(CUSTOM, null, COMMIT_TIME_BASED_MERGE_STRATEGY_UUID, null,
            "true", null, null, null),
        arguments(CUSTOM, defaultPayload, COMMIT_TIME_BASED_MERGE_STRATEGY_UUID, null,
            "true", null, null, null),
        arguments(CUSTOM, overwritePayload, EVENT_TIME_BASED_MERGE_STRATEGY_UUID, null,
            "true", null, null, null),

        // dimensions that should pass validation on table version 6, not table version 8
        arguments(null, defaultPayload, COMMIT_TIME_BASED_MERGE_STRATEGY_UUID, null,
            "eight-only", EVENT_TIME_ORDERING, defaultPayload, EVENT_TIME_BASED_MERGE_STRATEGY_UUID),
        arguments(null, overwritePayload, EVENT_TIME_BASED_MERGE_STRATEGY_UUID, null,
            "eight-only", COMMIT_TIME_ORDERING, overwritePayload, COMMIT_TIME_BASED_MERGE_STRATEGY_UUID)
    );
    return arguments;
  }

  @ParameterizedTest
  @MethodSource
  void testInferMergingConfigsForPreV9Table(RecordMergeMode inputMergeMode, String inputPayloadClass,
                                            String inputMergeStrategy, String orderingFieldName,
                                            String shouldThrowString, RecordMergeMode outputMergeMode,
                                            String outputPayloadClass, String outputMergeStrategy) throws IOException {
    Arrays.stream(new HoodieTableVersion[] {HoodieTableVersion.EIGHT, HoodieTableVersion.SIX})
        .forEach(tableVersion -> {
          boolean shouldThrow = "eight-only".equals(shouldThrowString)
              ? tableVersion.greaterThanOrEquals(HoodieTableVersion.EIGHT)
              : "six-only".equals(shouldThrowString)
              ? !tableVersion.greaterThanOrEquals(HoodieTableVersion.EIGHT)
              : Boolean.parseBoolean(shouldThrowString);
          RecordMergeMode expectedMergeMode = outputMergeMode;
          String expectedMergeStrategy = outputMergeStrategy;
          if (!shouldThrow && (outputMergeMode == null || outputMergeStrategy == null)) {
            expectedMergeMode = tableVersion.greaterThanOrEquals(HoodieTableVersion.EIGHT)
                ? CUSTOM : inferRecordMergeModeFromPayloadClass(outputPayloadClass);
            expectedMergeStrategy = getRecordMergeStrategyId(expectedMergeMode, outputPayloadClass, inputMergeStrategy, tableVersion);
          }
          if (shouldThrow) {
            assertThrows(IllegalArgumentException.class,
                () -> inferMergingConfigsForPreV9Table(
                    inputMergeMode, inputPayloadClass, inputMergeStrategy, orderingFieldName,
                    tableVersion));
          } else {
            Triple<RecordMergeMode, String, String> inferredConfigs =
                inferMergingConfigsForPreV9Table(
                    inputMergeMode, inputPayloadClass, inputMergeStrategy, orderingFieldName,
                    tableVersion);
            assertEquals(expectedMergeMode, inferredConfigs.getLeft());
            assertEquals(outputPayloadClass, inferredConfigs.getMiddle());
            assertEquals(expectedMergeStrategy, inferredConfigs.getRight());
          }
        });
  }

  private static Stream<Arguments> testInferMergingConfigsForV9TableCreation() {
    return Stream.of(
        // Test case: Non-version 9 table should return empty configs
        arguments(
            "Non-version 9 table", EVENT_TIME_ORDERING, null, EVENT_TIME_BASED_MERGE_STRATEGY_UUID, "ts", HoodieTableVersion.EIGHT,
            0, null, null, null, null, null, null, null, null, null),

        // Test case: Version 9 table with null payload class and event time ordering
        arguments("Version 9 with event time ordering", EVENT_TIME_ORDERING, null, EVENT_TIME_BASED_MERGE_STRATEGY_UUID, "ts", HoodieTableVersion.NINE,
            1, EVENT_TIME_ORDERING.name(), null, null, null, null, null, null, null),

        // Test case: Version 9 table with null payload class and commit time ordering
        arguments("Version 9 with commit time ordering", COMMIT_TIME_ORDERING, null, COMMIT_TIME_BASED_MERGE_STRATEGY_UUID, null, HoodieTableVersion.NINE,
            1, COMMIT_TIME_ORDERING.name(), null, null, null, null, null, null, null),

        // Test case: Version 9 table with null payload class and custom merge mode
        arguments("Version 9 with custom merge mode", CUSTOM, null, CUSTOM_MERGE_STRATEGY_UUID, null, HoodieTableVersion.NINE,
            2, CUSTOM.name(), null, CUSTOM_MERGE_STRATEGY_UUID, null, null, null, null, null),

        // Test case: Version 9 table with custom payload class (not under deprecation)
        arguments("Version 9 with custom payload", null, "com.example.CustomPayload", null, null, HoodieTableVersion.NINE,
            3, CUSTOM.name(), "com.example.CustomPayload", PAYLOAD_BASED_MERGE_STRATEGY_UUID, null, null, null, null, null),

        // Test case: Version 9 table with event time based payload (DefaultHoodieRecordPayload)
        arguments("Version 9 with DefaultHoodieRecordPayload", null, DefaultHoodieRecordPayload.class.getName(), null, "ts", HoodieTableVersion.NINE,
            2, EVENT_TIME_ORDERING.name(), null, null, DefaultHoodieRecordPayload.class.getName(), null, null, null, null),

        // Test case: Version 9 table with commit time based payload (OverwriteWithLatestAvroPayload)
        arguments("Version 9 with OverwriteWithLatestAvroPayload", null, OverwriteWithLatestAvroPayload.class.getName(), null, null, HoodieTableVersion.NINE,
            2, COMMIT_TIME_ORDERING.name(), null, null, OverwriteWithLatestAvroPayload.class.getName(), null, null, null, null),

        // Test case: Version 9 table with PartialUpdateAvroPayload (should set partial update mode)
        arguments("Version 9 with PartialUpdateAvroPayload", null, PartialUpdateAvroPayload.class.getName(), null, "ts", HoodieTableVersion.NINE,
            3, EVENT_TIME_ORDERING.name(), null, null, PartialUpdateAvroPayload.class.getName(), PartialUpdateMode.IGNORE_DEFAULTS.name(),
            null, null, null),

        // Test case: Version 9 table with OverwriteNonDefaultsWithLatestAvroPayload (should set partial update mode)
        arguments("Version 9 with OverwriteNonDefaultsWithLatestAvroPayload", null, OverwriteNonDefaultsWithLatestAvroPayload.class.getName(), null, null, HoodieTableVersion.NINE,
            3, COMMIT_TIME_ORDERING.name(), null, null, OverwriteNonDefaultsWithLatestAvroPayload.class.getName(),
            PartialUpdateMode.IGNORE_DEFAULTS.name(), null, null, null),

        // Test case: Version 9 table with PostgresDebeziumAvroPayload (should set partial update mode and custom properties)
        arguments("Version 9 with PostgresDebeziumAvroPayload", null, PostgresDebeziumAvroPayload.class.getName(), null, "ts", HoodieTableVersion.NINE,
            7, EVENT_TIME_ORDERING.name(), null, null, PostgresDebeziumAvroPayload.class.getName(),
            PartialUpdateMode.FILL_UNAVAILABLE.name(), HoodieTableConfig.DEBEZIUM_UNAVAILABLE_VALUE, "_change_operation_type", "d"),

        // Test case: Version 9 table with AWSDmsAvroPayload (should set custom delete properties)
        arguments("Version 9 with AWSDmsAvroPayload", null, AWSDmsAvroPayload.class.getName(), null, null, HoodieTableVersion.NINE,
            4, COMMIT_TIME_ORDERING.name(), null, null, AWSDmsAvroPayload.class.getName(), null, null, "Op", "D"),

        // Test case: Version 9 table with EventTimeAvroPayload (event time based payload)
        arguments("Version 9 with EventTimeAvroPayload", null, EventTimeAvroPayload.class.getName(), null, "ts", HoodieTableVersion.NINE,
            2, EVENT_TIME_ORDERING.name(), null, null, EventTimeAvroPayload.class.getName(), null, null, null, null),

        // Test case: Version 9 table with MySqlDebeziumAvroPayload (event time based payload)
        arguments("Version 9 with MySqlDebeziumAvroPayload", null, MySqlDebeziumAvroPayload.class.getName(), null, "ts", HoodieTableVersion.NINE,
            5, EVENT_TIME_ORDERING.name(), null, null, MySqlDebeziumAvroPayload.class.getName(), null, null, "_change_operation_type", "d")
    );
  }

  @ParameterizedTest
  @MethodSource
  void testInferMergingConfigsForV9TableCreation(String testName, RecordMergeMode recordMergeMode, String payloadClassName,
                                                 String recordMergeStrategyId, String orderingFieldName, HoodieTableVersion tableVersion,
                                                 int expectedConfigSize, String expectedMergeMode, String expectedPayloadClass,
                                                 String expectedMergeStrategyId, String expectedLegacyPayloadClass,
                                                 String expectedPartialUpdateMode, String expectedDebeziumMarker,
                                                 String expectedDeleteKey, String expectedDeleteMarker) {
    if (tableVersion.lesserThan(HoodieTableVersion.NINE)) {
      assertExceptionWithInferMergingConfigsForV9TableCreation(recordMergeMode, payloadClassName, recordMergeStrategyId, orderingFieldName, tableVersion);
    } else {
      Map<String, String> configs = HoodieTableConfig.inferMergingConfigsForV9TableCreation(
          recordMergeMode, payloadClassName, recordMergeStrategyId, orderingFieldName, tableVersion);

      assertEquals(expectedConfigSize, configs.size(), "Config size mismatch for: " + testName);
      if (expectedMergeMode != null) {
        assertEquals(expectedMergeMode, configs.get(RECORD_MERGE_MODE.key()),
            "Merge mode mismatch for: " + testName);
      } else {
        assertFalse(configs.containsKey(RECORD_MERGE_MODE.key()), "Record merge mode not expected to be set");
      }
      if (expectedPayloadClass != null) {
        assertEquals(expectedPayloadClass, configs.get(PAYLOAD_CLASS_NAME.key()),
            "Payload class mismatch for: " + testName);
      } else {
        assertFalse(configs.containsKey(PAYLOAD_CLASS_NAME.key()), "Payload class not expected to be set");
      }
      if (expectedMergeStrategyId != null) {
        assertEquals(expectedMergeStrategyId, configs.get(RECORD_MERGE_STRATEGY_ID.key()),
            "Merge strategy ID mismatch for: " + testName);
      } else {
        assertFalse(configs.containsKey(RECORD_MERGE_STRATEGY_ID.key()), "Record merge strategy id not expected to be set");
      }

      if (expectedLegacyPayloadClass != null) {
        assertEquals(expectedLegacyPayloadClass, configs.get(LEGACY_PAYLOAD_CLASS_NAME.key()),
            "Legacy payload class mismatch for: " + testName);
      } else {
        assertFalse(configs.containsKey(LEGACY_PAYLOAD_CLASS_NAME.key()), "Legacy payload class not expected to be set");
      }

      if (expectedPartialUpdateMode != null) {
        assertEquals(expectedPartialUpdateMode, configs.get(HoodieTableConfig.PARTIAL_UPDATE_MODE.key()),
            "Partial update mode mismatch for: " + testName);
      } else {
        assertFalse(configs.containsKey(HoodieTableConfig.PARTIAL_UPDATE_MODE.key()), HoodieTableConfig.PARTIAL_UPDATE_MODE.key() + " not expected to be set");
      }

      if (expectedDebeziumMarker != null) {
        assertEquals(expectedDebeziumMarker, configs.get(
                HoodieTableConfig.RECORD_MERGE_PROPERTY_PREFIX + HoodieTableConfig.PARTIAL_UPDATE_UNAVAILABLE_VALUE),
            "Debezium marker mismatch for: " + testName);
      } else {
        assertFalse(configs.containsKey(HoodieTableConfig.RECORD_MERGE_PROPERTY_PREFIX + HoodieTableConfig.PARTIAL_UPDATE_UNAVAILABLE_VALUE),
            "Custom merge property " + HoodieTableConfig.RECORD_MERGE_PROPERTY_PREFIX + HoodieTableConfig.PARTIAL_UPDATE_UNAVAILABLE_VALUE + " not expected to be set");
      }

      if (expectedDeleteKey != null || configs.containsKey(HoodieTableConfig.RECORD_MERGE_PROPERTY_PREFIX + DELETE_KEY)) {
        assertEquals(expectedDeleteKey, configs.get(HoodieTableConfig.RECORD_MERGE_PROPERTY_PREFIX + DELETE_KEY),
            "Delete key mismatch for: " + testName);
      } else {
        assertFalse(configs.containsKey(HoodieTableConfig.RECORD_MERGE_PROPERTY_PREFIX + DELETE_KEY),
            "Custom merge property " + HoodieTableConfig.RECORD_MERGE_PROPERTY_PREFIX + DELETE_KEY + "  not expected to be set");
      }

      if (expectedDeleteMarker != null) {
        assertEquals(expectedDeleteMarker, configs.get(HoodieTableConfig.RECORD_MERGE_PROPERTY_PREFIX + DELETE_MARKER),
            "Delete marker mismatch for: " + testName);
      } else {
        assertFalse(configs.containsKey(HoodieTableConfig.RECORD_MERGE_PROPERTY_PREFIX + DELETE_MARKER),
            "Custom merge property " + HoodieTableConfig.RECORD_MERGE_PROPERTY_PREFIX + DELETE_MARKER + "  not expected to be set");
      }
    }
  }

  @Test
  void testInferMergingConfigsForVersion9WithInconsistentConfigs() {
    // Test case: Inconsistent merge mode and strategy should throw exception
    assertThrows(IllegalArgumentException.class, () -> {
      HoodieTableConfig.inferMergingConfigsForV9TableCreation(
          EVENT_TIME_ORDERING, null, COMMIT_TIME_BASED_MERGE_STRATEGY_UUID, "ts", HoodieTableVersion.NINE);
    });
    assertThrows(IllegalArgumentException.class, () -> {
      HoodieTableConfig.inferMergingConfigsForV9TableCreation(
          COMMIT_TIME_ORDERING, null, EVENT_TIME_BASED_MERGE_STRATEGY_UUID, null, HoodieTableVersion.NINE);
    });
    assertThrows(IllegalArgumentException.class, () -> {
      HoodieTableConfig.inferMergingConfigsForV9TableCreation(
          CUSTOM, null, EVENT_TIME_BASED_MERGE_STRATEGY_UUID, null, HoodieTableVersion.NINE);
    });
  }

  @Test
  void testInferMergingConfigsForVersion9EdgeCases() {
    // Test case: Empty string payload class should be treated as null
    Map<String, String> configs = HoodieTableConfig.inferMergingConfigsForV9TableCreation(
        EVENT_TIME_ORDERING, "", EVENT_TIME_BASED_MERGE_STRATEGY_UUID, "ts", HoodieTableVersion.NINE);
    assertEquals(1, configs.size());
    assertEquals(EVENT_TIME_ORDERING.name(), configs.get(RECORD_MERGE_MODE.key()));

    // Test case: Non-version 9 table with all parameters should throw
    assertExceptionWithInferMergingConfigsForV9TableCreation(EVENT_TIME_ORDERING, DefaultHoodieRecordPayload.class.getName(),
        EVENT_TIME_BASED_MERGE_STRATEGY_UUID, "ts", HoodieTableVersion.EIGHT);

    // Test case: Version 9 table with null ordering field for event time ordering should still work
    configs = HoodieTableConfig.inferMergingConfigsForV9TableCreation(
        EVENT_TIME_ORDERING, null, EVENT_TIME_BASED_MERGE_STRATEGY_UUID, null, HoodieTableVersion.NINE);
    assertEquals(1, configs.size());
    assertEquals(EVENT_TIME_ORDERING.name(), configs.get(RECORD_MERGE_MODE.key()));
  }

  @Test
  void testInferMergingConfigsForVersion9WithAllTableVersions() {
    // Test that only version 9 returns configs, others throw exception
    for (HoodieTableVersion version : HoodieTableVersion.values()) {
      if (version.lesserThan(HoodieTableVersion.NINE)) {
        assertExceptionWithInferMergingConfigsForV9TableCreation(EVENT_TIME_ORDERING, DefaultHoodieRecordPayload.class.getName(),
            EVENT_TIME_BASED_MERGE_STRATEGY_UUID, "ts", version);
      } else {
        Map<String, String> configs = HoodieTableConfig.inferMergingConfigsForV9TableCreation(
            EVENT_TIME_ORDERING, DefaultHoodieRecordPayload.class.getName(),
            EVENT_TIME_BASED_MERGE_STRATEGY_UUID, "ts", version);
        assertEquals(2, configs.size(), "Table version 9 and above should return 2 configs");
      }
    }
  }

  private void assertExceptionWithInferMergingConfigsForV9TableCreation(RecordMergeMode recordMergeMode,
                                                                        String payloadClassName,
                                                                        String recordMergeStrategyId,
                                                                        String orderingFieldName,
                                                                        HoodieTableVersion tableVersion) {
    HoodieIOException ioException = assertThrows(HoodieIOException.class, () -> {
      HoodieTableConfig.inferMergingConfigsForV9TableCreation(recordMergeMode, payloadClassName,
          recordMergeStrategyId, orderingFieldName, tableVersion);
    });
    assertEquals("Unsupported flow for table versions less than 9", ioException.getMessage().toString());
  }
}
