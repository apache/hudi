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

package org.apache.hudi.metadata;

import org.apache.hudi.client.transaction.lock.FileSystemBasedLockProvider;
import org.apache.hudi.client.transaction.lock.StorageBasedLockProvider;
import org.apache.hudi.client.transaction.lock.ZookeeperBasedImplicitBasePathLockProvider;
import org.apache.hudi.client.transaction.lock.ZookeeperBasedLockProvider;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.config.HoodieStorageConfig;
import org.apache.hudi.common.config.metrics.HoodieMetricsConfig;
import org.apache.hudi.common.engine.HoodieLocalEngineContext;
import org.apache.hudi.common.engine.TaskContextSupplier;
import org.apache.hudi.common.fs.FSUtils;
import org.apache.hudi.common.model.ActionType;
import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.model.HoodieBaseFile;
import org.apache.hudi.common.model.HoodieCleaningPolicy;
import org.apache.hudi.common.model.HoodieFailedWritesCleaningPolicy;
import org.apache.hudi.common.model.HoodieFileFormat;
import org.apache.hudi.common.model.HoodieLogFile;
import org.apache.hudi.common.model.HoodieWriteStat;
import org.apache.hudi.common.model.WriteConcurrencyMode;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaUtils;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.HoodieTableVersion;
import org.apache.hudi.common.table.log.HoodieLogFormat;
import org.apache.hudi.common.table.log.NativeLogFooterMetadata;
import org.apache.hudi.common.table.log.block.HoodieLogBlock.HeaderMetadataType;
import org.apache.hudi.common.table.view.FileSystemViewManager;
import org.apache.hudi.common.table.view.SpillableMapBasedFileSystemView;
import org.apache.hudi.common.table.view.SyncableFileSystemView;
import org.apache.hudi.common.util.HoodieStorageUtils;
import org.apache.hudi.config.HoodieCleanConfig;
import org.apache.hudi.config.HoodieLockConfig;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.core.io.storage.HoodieIOFactory;
import org.apache.hudi.core.transaction.lock.InProcessLockProvider;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.exception.HoodieMetadataException;
import org.apache.hudi.metrics.MetricsReporterType;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StoragePath;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;

import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Stream;

import static org.apache.hudi.common.testutils.HoodieTestUtils.getDefaultStorageConf;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

public class TestHoodieMetadataWriteUtils {

  @Test
  void testGetFilesToFetchColumnStatsExcludesReplacedFileGroups() {
    String partition = "p1";
    String instant = "002";
    FileSlice replaced = new FileSlice(partition, "001", "replaced");
    replaced.setBaseFile(new HoodieBaseFile("/table/p1/replaced_1-0-1_001.parquet"));
    replaced.addLogFile(new HoodieLogFile("/table/p1/.replaced_001.log.1_1-0-1"));
    FileSlice untouched = new FileSlice(partition, "001", "untouched");
    untouched.setBaseFile(new HoodieBaseFile("/table/p1/untouched_1-0-1_001.parquet"));
    untouched.addLogFile(new HoodieLogFile("/table/p1/.untouched_001.log.1_1-0-1"));
    FileSlice current = new FileSlice(partition, instant, "current");
    current.setBaseFile(new HoodieBaseFile("/table/p1/current_1-0-1_002.parquet"));
    current.addLogFile(new HoodieLogFile("/table/p1/.current_002.log.1_1-0-1"));
    HoodieWriteStat baseWrite = new HoodieWriteStat();
    baseWrite.setPath(partition + "/" + current.getBaseFile().get().getFileName());
    HoodieWriteStat logWrite = new HoodieWriteStat();
    logWrite.setPath(partition + "/" + current.getLogFiles().findFirst().get().getFileName());
    List<HoodieWriteStat> writes = Arrays.asList(baseWrite, logWrite);
    HoodieTableMetaClient metaClient = mock(HoodieTableMetaClient.class);
    when(metaClient.getBasePath()).thenReturn(new StoragePath("/table"));
    doReturn(getDefaultStorageConf()).when(metaClient).getStorageConf();
    HoodieWriteConfig config = HoodieWriteConfig.newBuilder().withPath("/table").build();
    HoodieTableMetadata metadata = mock(HoodieTableMetadata.class);
    FileSystemViewManager manager = mock(FileSystemViewManager.class);
    SyncableFileSystemView committedView = mock(SyncableFileSystemView.class);
    when(manager.getFileSystemView(metaClient)).thenReturn(committedView);
    when(committedView.getLatestMergedFileSlicesBeforeOrOn(partition, instant))
        .thenReturn(Stream.of(replaced, untouched));

    try (MockedStatic<FileSystemViewManager> viewManager = mockStatic(FileSystemViewManager.class);
         MockedStatic<HoodieTableMetadataUtil> metadataUtil = mockStatic(HoodieTableMetadataUtil.class);
         MockedConstruction<SpillableMapBasedFileSystemView> consolidatedViews = mockConstruction(
             SpillableMapBasedFileSystemView.class, (view, context) ->
                 when(view.getLatestMergedFileSlicesBeforeOrOnIncludingInflight(partition, instant, instant))
                     .thenReturn(Stream.of(replaced, untouched, current)))) {
      viewManager.when(() -> FileSystemViewManager.createViewManager(any(), any(), any(), any(), any()))
          .thenReturn(manager);
      metadataUtil.when(() -> HoodieTableMetadataUtil.translateWriteStatToFileStats(any(), any(), any(), any()))
          .thenReturn(Collections.emptyList());

      Set<String> files = HoodieMetadataWriteUtils.getFilesToFetchColumnStats(
          writes, metaClient, metadata, config, partition, instant, instant,
          Collections.singletonMap(partition, Collections.singleton(replaced.getFileId())),
          Collections.singletonList("age"), HoodieIndexVersion.V1);

      assertEquals(new HashSet<>(Arrays.asList("untouched_1-0-1_001.parquet", ".untouched_001.log.1_1-0-1")), files);
      assertEquals(1, consolidatedViews.constructed().size());
    }
  }

  @Test
  void testCreateEmptyNativeLogFile(@TempDir Path tempDir) throws Exception {
    String instantTime = "20260717120000000";
    String fileId = "files-0000";
    HoodieSchema writeSchema = HoodieSchema.parse(
        "{\"type\":\"record\",\"name\":\"metadata\",\"fields\":[]}");
    StoragePath parentPath = new StoragePath(tempDir.resolve("files").toString());
    HoodieStorage storage = HoodieStorageUtils.getStorage(parentPath, getDefaultStorageConf());
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath(tempDir.toString())
        .withSchema(writeSchema.toString())
        .withWriteTableVersion(HoodieTableVersion.TEN.versionCode())
        .withPopulateMetaFields(false)
        .build();
    TaskContextSupplier taskContextSupplier =
        new HoodieLocalEngineContext(getDefaultStorageConf()).getTaskContextSupplier();
    StoragePath nativeLogPath = new StoragePath(parentPath, FSUtils.makeNativeLogFileName(
        fileId,
        HoodieLogFormat.DEFAULT_WRITE_TOKEN,
        instantTime,
        HoodieLogFile.LOGFILE_BASE_VERSION,
        "log",
        HoodieFileFormat.HFILE));

    HoodieMetadataWriteUtils.createEmptyFileGroupLogFile(
        storage, parentPath, fileId, instantTime, taskContextSupplier, writeConfig);

    assertTrue(nativeLogPath.getName().endsWith(".log.hfile"));
    assertTrue(FSUtils.isNativeLogFile(nativeLogPath.getName()));
    assertTrue(storage.exists(nativeLogPath));
    assertTrue(storage.getPathInfo(nativeLogPath).getLength() > 0);
    Map<String, String> footer = HoodieIOFactory.getIOFactory(storage)
        .getFileFormatUtils(HoodieFileFormat.HFILE)
        .readFooter(storage, false, nativeLogPath, NativeLogFooterMetadata.FOOTER_METADATA_KEY);
    Map<HeaderMetadataType, String> footerHeader = NativeLogFooterMetadata.fromFooterMetadata(footer);
    assertEquals(instantTime, footerHeader.get(HeaderMetadataType.INSTANT_TIME));
    assertEquals(HoodieSchemaUtils.createHoodieWriteSchema(writeConfig.getWriteSchema(), false).toString(),
        footerHeader.get(HeaderMetadataType.SCHEMA));
    assertEquals(String.valueOf(HoodieLogFormat.CURRENT_VERSION), footerHeader.get(HeaderMetadataType.VERSION));
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testCreateMetadataWriteConfigPropagatesHFileBloomFilterSetting(boolean hfileBloomFilterEnabled) {
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath("/tmp/base_path/")
        .withStorageConfig(HoodieStorageConfig.newBuilder()
            .hfileBloomFilterEnable(hfileBloomFilterEnabled)
            .build())
        .build();

    HoodieWriteConfig metadataWriteConfig = HoodieMetadataWriteUtils.createMetadataWriteConfig(
        writeConfig, HoodieFailedWritesCleaningPolicy.EAGER, HoodieTableVersion.EIGHT);
    assertEquals(hfileBloomFilterEnabled, metadataWriteConfig.hfileBloomFilterEnabled());
  }

  @Test
  public void testCreateMetadataWriteConfigPropagatesParquetCompressionCodec() {
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath("/tmp/base_path/")
        .withStorageConfig(HoodieStorageConfig.newBuilder()
            .parquetCompressionCodec("snappy")
            .build())
        .build();

    HoodieWriteConfig metadataWriteConfig = HoodieMetadataWriteUtils.createMetadataWriteConfig(
        writeConfig, HoodieFailedWritesCleaningPolicy.EAGER, HoodieTableVersion.EIGHT);
    assertEquals("snappy", metadataWriteConfig.getParquetCompressionCodec());
  }

  @ParameterizedTest
  @EnumSource(value = MetricsReporterType.class, names = {
      "GRAPHITE", "JMX", "PROMETHEUS_PUSHGATEWAY", "M3", "PROMETHEUS"
  })
  void testCreateMetadataWriteConfigPropagatesSupportedMetricsReporter(MetricsReporterType reporterType) {
    // Metadata writes must retain every reporter supported by the writer path.
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath("/tmp/base_path/")
        .withProps(Collections.singletonMap(
            "hoodie.metrics.graphite.metric.prefix", "metadata-test"))
        .withMetricsConfig(HoodieMetricsConfig.newBuilder()
            .on(true)
            .withReporterType(reporterType.name())
            .build())
        .build();

    HoodieWriteConfig metadataWriteConfig = HoodieMetadataWriteUtils.createMetadataWriteConfig(
        writeConfig, HoodieFailedWritesCleaningPolicy.EAGER, HoodieTableVersion.EIGHT);

    assertTrue(metadataWriteConfig.isMetricsOn());
    assertEquals(reporterType, metadataWriteConfig.getMetricsReporterType());
  }

  @Test
  void testCreateMetadataWriteConfigRejectsUnsupportedMetricsReporter() {
    // Reject unsupported reporters before the metadata writer starts.
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath("/tmp/base_path/")
        .withMetricsConfig(HoodieMetricsConfig.newBuilder()
            .on(true)
            .withReporterType(MetricsReporterType.SLF4J.name())
            .build())
        .build();

    HoodieMetadataException exception = assertThrows(HoodieMetadataException.class,
        () -> HoodieMetadataWriteUtils.createMetadataWriteConfig(
            writeConfig, HoodieFailedWritesCleaningPolicy.EAGER, HoodieTableVersion.EIGHT));
    assertTrue(exception.getMessage().contains("Unsupported Metrics Reporter type SLF4J"));
  }

  @Test
  public void testCreateMetadataWriteConfigForCleaner() {
    HoodieWriteConfig writeConfig1 = HoodieWriteConfig.newBuilder()
        .withPath("/tmp/")
        .withCleanConfig(HoodieCleanConfig.newBuilder()
            .withCleanerPolicy(HoodieCleaningPolicy.KEEP_LATEST_COMMITS)
            .retainCommits(5).build())
        .build();

    HoodieWriteConfig metadataWriteConfig1 = HoodieMetadataWriteUtils.createMetadataWriteConfig(writeConfig1, HoodieFailedWritesCleaningPolicy.EAGER,
        HoodieTableVersion.SIX);
    assertEquals(HoodieFailedWritesCleaningPolicy.EAGER, metadataWriteConfig1.getFailedWritesCleanPolicy());
    assertEquals(HoodieCleaningPolicy.KEEP_LATEST_COMMITS, metadataWriteConfig1.getCleanerPolicy());
    assertEquals(1, metadataWriteConfig1.getCleanTriggerMaxCommits());
    // default value already greater than data cleaner commits retained * 1.2
    assertEquals(HoodieMetadataConfig.DEFAULT_METADATA_CLEANER_COMMITS_RETAINED, metadataWriteConfig1.getCleanerCommitsRetained());

    assertNotEquals(HoodieCleaningPolicy.KEEP_LATEST_FILE_VERSIONS, metadataWriteConfig1.getCleanerPolicy());
    assertNotEquals(HoodieCleaningPolicy.KEEP_LATEST_BY_HOURS, metadataWriteConfig1.getCleanerPolicy());

    HoodieWriteConfig writeConfig2 = HoodieWriteConfig.newBuilder()
        .withPath("/tmp")
        .withCleanConfig(HoodieCleanConfig.newBuilder()
            .withCleanerPolicy(HoodieCleaningPolicy.KEEP_LATEST_COMMITS)
            .retainCommits(20)
            .withMaxCommitsBeforeCleaning(10)
            .build())
        .build();
    HoodieWriteConfig metadataWriteConfig2 = HoodieMetadataWriteUtils.createMetadataWriteConfig(writeConfig2, HoodieFailedWritesCleaningPolicy.EAGER,
        HoodieTableVersion.SIX);
    assertEquals(HoodieFailedWritesCleaningPolicy.EAGER, metadataWriteConfig2.getFailedWritesCleanPolicy());
    assertEquals(HoodieCleaningPolicy.KEEP_LATEST_COMMITS, metadataWriteConfig2.getCleanerPolicy());
    // data cleaner commits retained * 1.2 is greater than default
    assertEquals(24, metadataWriteConfig2.getCleanerCommitsRetained());
    assertEquals(10, metadataWriteConfig2.getCleanTriggerMaxCommits());
  }

  @Test
  public void testCreateMetadataWriteConfigForNBCC() {
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath("/tmp/base_path/")
        .withCleanConfig(HoodieCleanConfig.newBuilder()
            .withCleanerPolicy(HoodieCleaningPolicy.KEEP_LATEST_COMMITS)
            .retainCommits(5).build())
        .withMetadataConfig(HoodieMetadataConfig.newBuilder().withStreamingWriteEnabled(true).build())
        .build();

    HoodieWriteConfig metadataWriteConfig = HoodieMetadataWriteUtils.createMetadataWriteConfig(writeConfig, HoodieFailedWritesCleaningPolicy.EAGER,
        HoodieTableVersion.EIGHT);
    validateMetadataWriteConfig(metadataWriteConfig, HoodieFailedWritesCleaningPolicy.LAZY,
        WriteConcurrencyMode.NON_BLOCKING_CONCURRENCY_CONTROL, InProcessLockProvider.class.getCanonicalName());

    // disable streaming writes to metadata table.
    Properties properties = new Properties();
    properties.put(HoodieMetadataConfig.STREAMING_WRITE_ENABLED.key(), "false");
    writeConfig = HoodieWriteConfig.newBuilder()
        .withPath("/tmp/base_path/.hoodie/metadata/")
        .withCleanConfig(HoodieCleanConfig.newBuilder()
            .withCleanerPolicy(HoodieCleaningPolicy.KEEP_LATEST_COMMITS)
            .retainCommits(5).build())
        .withProperties(properties)
        .build();

    metadataWriteConfig = HoodieMetadataWriteUtils.createMetadataWriteConfig(writeConfig, HoodieFailedWritesCleaningPolicy.EAGER,
        HoodieTableVersion.EIGHT);
    validateMetadataWriteConfig(metadataWriteConfig, HoodieFailedWritesCleaningPolicy.EAGER,
        WriteConcurrencyMode.SINGLE_WRITER, null);
  }

  @Test
  public void testCreateMetadataWriteConfigForOCC() {
    String dataTableBasePath = "/tmp/base_path/";
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath(dataTableBasePath)
        .withCleanConfig(HoodieCleanConfig.newBuilder()
            .withCleanerPolicy(HoodieCleaningPolicy.KEEP_LATEST_COMMITS)
            .retainCommits(5).build())
        .withMetadataConfig(HoodieMetadataConfig.newBuilder()
            .withStreamingWriteEnabled(false)
            .withWriteConcurrencyMode(WriteConcurrencyMode.OPTIMISTIC_CONCURRENCY_CONTROL).build())
        .withWriteConcurrencyMode(WriteConcurrencyMode.OPTIMISTIC_CONCURRENCY_CONTROL)
        .withLockConfig(HoodieLockConfig.newBuilder()
            .withLockProvider(FileSystemBasedLockProvider.class)
            .withFileSystemLockPath("/tmp/lock_dir")
            .build())
        .build();

    HoodieWriteConfig metadataWriteConfig = HoodieMetadataWriteUtils.createMetadataWriteConfig(
        writeConfig, HoodieFailedWritesCleaningPolicy.EAGER, HoodieTableVersion.EIGHT);
    // HoodieWriteConfig builder auto-adjusts failed writes policy to LAZY for multi-writer modes
    validateMetadataWriteConfig(metadataWriteConfig, HoodieFailedWritesCleaningPolicy.LAZY,
        WriteConcurrencyMode.OPTIMISTIC_CONCURRENCY_CONTROL, FileSystemBasedLockProvider.class.getCanonicalName());
    // MDT base path should NOT be overwritten to data table's base path
    String expectedMdtBasePath = HoodieTableMetadata.getMetadataTableBasePath(dataTableBasePath);
    assertEquals(expectedMdtBasePath, metadataWriteConfig.getBasePath());
  }

  @Test
  public void testCreateMetadataWriteConfigRejectsInProcessLockProvider() {
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath("/tmp/base_path/")
        .withMetadataConfig(HoodieMetadataConfig.newBuilder()
            .withStreamingWriteEnabled(false)
            .withWriteConcurrencyMode(WriteConcurrencyMode.OPTIMISTIC_CONCURRENCY_CONTROL).build())
        .withWriteConcurrencyMode(WriteConcurrencyMode.OPTIMISTIC_CONCURRENCY_CONTROL)
        .withLockConfig(HoodieLockConfig.newBuilder()
            .withLockProvider(InProcessLockProvider.class).build())
        .build();

    IllegalStateException ex = assertThrows(IllegalStateException.class, () ->
        HoodieMetadataWriteUtils.createMetadataWriteConfig(
            writeConfig, HoodieFailedWritesCleaningPolicy.EAGER, HoodieTableVersion.EIGHT));
    assertTrue(ex.getMessage().contains("InProcessLockProvider cannot be used"));
  }

  @Test
  public void testCreateMetadataWriteConfigForcesStreamingWritesOffWithMultiWriter() {
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath("/tmp/base_path/")
        .withCleanConfig(HoodieCleanConfig.newBuilder()
            .withCleanerPolicy(HoodieCleaningPolicy.KEEP_LATEST_COMMITS)
            .retainCommits(5).build())
        .withMetadataConfig(HoodieMetadataConfig.newBuilder()
            .withStreamingWriteEnabled(true)
            .withWriteConcurrencyMode(WriteConcurrencyMode.OPTIMISTIC_CONCURRENCY_CONTROL).build())
        .withWriteConcurrencyMode(WriteConcurrencyMode.OPTIMISTIC_CONCURRENCY_CONTROL)
        .withLockConfig(HoodieLockConfig.newBuilder()
            .withLockProvider(FileSystemBasedLockProvider.class)
            .withFileSystemLockPath("/tmp/lock_dir")
            .build())
        .build();

    HoodieWriteConfig metadataWriteConfig = HoodieMetadataWriteUtils.createMetadataWriteConfig(
        writeConfig, HoodieFailedWritesCleaningPolicy.EAGER, HoodieTableVersion.EIGHT);
    // Multi-writer takes precedence over streaming writes; streaming writes are forced off
    validateMetadataWriteConfig(metadataWriteConfig, HoodieFailedWritesCleaningPolicy.LAZY,
        WriteConcurrencyMode.OPTIMISTIC_CONCURRENCY_CONTROL, FileSystemBasedLockProvider.class.getCanonicalName());
  }

  @Test
  public void testCreateMetadataWriteConfigWithTableServiceManager() {
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath("/tmp/base_path/")
        .withMetadataConfig(HoodieMetadataConfig.newBuilder()
            .withTableServiceManagerEnabled(true)
            .withTableServiceManagerActions("compaction,logcompaction")
            .build())
        .build();

    HoodieWriteConfig metadataWriteConfig = HoodieMetadataWriteUtils.createMetadataWriteConfig(
        writeConfig, HoodieFailedWritesCleaningPolicy.EAGER, HoodieTableVersion.EIGHT);
    assertTrue(metadataWriteConfig.getTableServiceManagerConfig().isTableServiceManagerEnabled());
    assertTrue(metadataWriteConfig.getTableServiceManagerConfig().isEnabledAndActionSupported(ActionType.compaction));
    assertTrue(metadataWriteConfig.getTableServiceManagerConfig().isEnabledAndActionSupported(ActionType.logcompaction));
    assertFalse(metadataWriteConfig.getTableServiceManagerConfig().isEnabledAndActionSupported(ActionType.clean));
  }

  @Test
  public void testCreateMetadataWriteConfigWithTableServiceManagerLogCompactionOnly() {
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath("/tmp/base_path/")
        .withMetadataConfig(HoodieMetadataConfig.newBuilder()
            .withTableServiceManagerEnabled(true)
            .withTableServiceManagerActions("logcompaction")
            .build())
        .build();

    HoodieWriteConfig metadataWriteConfig = HoodieMetadataWriteUtils.createMetadataWriteConfig(
        writeConfig, HoodieFailedWritesCleaningPolicy.EAGER, HoodieTableVersion.EIGHT);
    assertTrue(metadataWriteConfig.getTableServiceManagerConfig().isTableServiceManagerEnabled());
    assertFalse(metadataWriteConfig.getTableServiceManagerConfig().isEnabledAndActionSupported(ActionType.compaction),
        "compaction should not match when only logcompaction is configured");
    assertTrue(metadataWriteConfig.getTableServiceManagerConfig().isEnabledAndActionSupported(ActionType.logcompaction));
  }

  @Test
  public void testCreateMetadataWriteConfigWithTableServiceManagerDisabled() {
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath("/tmp/base_path/")
        .build();

    HoodieWriteConfig metadataWriteConfig = HoodieMetadataWriteUtils.createMetadataWriteConfig(
        writeConfig, HoodieFailedWritesCleaningPolicy.EAGER, HoodieTableVersion.EIGHT);
    assertFalse(metadataWriteConfig.getTableServiceManagerConfig().isTableServiceManagerEnabled());
    assertFalse(metadataWriteConfig.getTableServiceManagerConfig().isEnabledAndActionSupported(ActionType.compaction));
  }

  @Test
  public void testCreateMetadataWriteConfigForOCCWithZookeeperLockProvider() {
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath("/tmp/base_path/")
        .withCleanConfig(HoodieCleanConfig.newBuilder()
            .withCleanerPolicy(HoodieCleaningPolicy.KEEP_LATEST_COMMITS)
            .retainCommits(5).build())
        .withMetadataConfig(HoodieMetadataConfig.newBuilder()
            .withStreamingWriteEnabled(false)
            .withWriteConcurrencyMode(WriteConcurrencyMode.OPTIMISTIC_CONCURRENCY_CONTROL).build())
        .withWriteConcurrencyMode(WriteConcurrencyMode.OPTIMISTIC_CONCURRENCY_CONTROL)
        .withLockConfig(HoodieLockConfig.newBuilder()
            .withLockProvider(ZookeeperBasedLockProvider.class)
            .withZkQuorum("zk-host:2181")
            .withZkBasePath("/hudi/locks")
            .withZkLockKey("test_table")
            .withZkPort("2181")
            .withZkSessionTimeoutInMs(30000L)
            .withZkConnectionTimeoutInMs(15000L)
            .build())
        .build();

    HoodieWriteConfig metadataWriteConfig = HoodieMetadataWriteUtils.createMetadataWriteConfig(
        writeConfig, HoodieFailedWritesCleaningPolicy.EAGER, HoodieTableVersion.EIGHT);
    validateMetadataWriteConfig(metadataWriteConfig, HoodieFailedWritesCleaningPolicy.LAZY,
        WriteConcurrencyMode.OPTIMISTIC_CONCURRENCY_CONTROL, ZookeeperBasedLockProvider.class.getCanonicalName());
    assertEquals("zk-host:2181", metadataWriteConfig.getProps().getString(HoodieLockConfig.ZK_CONNECT_URL.key()));
    assertEquals("/hudi/locks", metadataWriteConfig.getProps().getString(HoodieLockConfig.ZK_BASE_PATH.key()));
    assertEquals("test_table", metadataWriteConfig.getProps().getString(HoodieLockConfig.ZK_LOCK_KEY.key()));
    assertEquals("2181", metadataWriteConfig.getProps().getString(HoodieLockConfig.ZK_PORT.key()));
    assertEquals(30000, metadataWriteConfig.getProps().getInteger(HoodieLockConfig.ZK_SESSION_TIMEOUT_MS.key()));
    assertEquals(15000, metadataWriteConfig.getProps().getInteger(HoodieLockConfig.ZK_CONNECTION_TIMEOUT_MS.key()));
  }

  @Test
  public void testCreateMetadataWriteConfigForOCCWithHiveMetastoreLockProvider() {
    String hmsLockProviderClass = "org.apache.hudi.hive.transaction.lock.HiveMetastoreBasedLockProvider";
    Properties lockProps = new Properties();
    lockProps.put(HoodieLockConfig.LOCK_PROVIDER_CLASS_NAME.key(), hmsLockProviderClass);
    lockProps.put(HoodieLockConfig.HIVE_DATABASE_NAME.key(), "my_database");
    lockProps.put(HoodieLockConfig.HIVE_TABLE_NAME.key(), "my_table");
    lockProps.put(HoodieLockConfig.HIVE_METASTORE_URI.key(), "thrift://hms-host:9083");

    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath("/tmp/base_path/")
        .withCleanConfig(HoodieCleanConfig.newBuilder()
            .withCleanerPolicy(HoodieCleaningPolicy.KEEP_LATEST_COMMITS)
            .retainCommits(5).build())
        .withMetadataConfig(HoodieMetadataConfig.newBuilder()
            .withStreamingWriteEnabled(false)
            .withWriteConcurrencyMode(WriteConcurrencyMode.OPTIMISTIC_CONCURRENCY_CONTROL).build())
        .withWriteConcurrencyMode(WriteConcurrencyMode.OPTIMISTIC_CONCURRENCY_CONTROL)
        .withLockConfig(HoodieLockConfig.newBuilder()
            .fromProperties(lockProps)
            .build())
        .build();

    HoodieWriteConfig metadataWriteConfig = HoodieMetadataWriteUtils.createMetadataWriteConfig(
        writeConfig, HoodieFailedWritesCleaningPolicy.EAGER, HoodieTableVersion.EIGHT);
    validateMetadataWriteConfig(metadataWriteConfig, HoodieFailedWritesCleaningPolicy.LAZY,
        WriteConcurrencyMode.OPTIMISTIC_CONCURRENCY_CONTROL, hmsLockProviderClass);
    assertEquals("my_database", metadataWriteConfig.getProps().getString(HoodieLockConfig.HIVE_DATABASE_NAME.key()));
    assertEquals("my_table", metadataWriteConfig.getProps().getString(HoodieLockConfig.HIVE_TABLE_NAME.key()));
    assertEquals("thrift://hms-host:9083", metadataWriteConfig.getProps().getString(HoodieLockConfig.HIVE_METASTORE_URI.key()));
  }

  @Test
  public void testCreateMetadataWriteConfigForOCCWithFileSystemLockProvider() {
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath("/tmp/base_path/")
        .withCleanConfig(HoodieCleanConfig.newBuilder()
            .withCleanerPolicy(HoodieCleaningPolicy.KEEP_LATEST_COMMITS)
            .retainCommits(5).build())
        .withMetadataConfig(HoodieMetadataConfig.newBuilder()
            .withStreamingWriteEnabled(false)
            .withWriteConcurrencyMode(WriteConcurrencyMode.OPTIMISTIC_CONCURRENCY_CONTROL).build())
        .withWriteConcurrencyMode(WriteConcurrencyMode.OPTIMISTIC_CONCURRENCY_CONTROL)
        .withLockConfig(HoodieLockConfig.newBuilder()
            .withLockProvider(FileSystemBasedLockProvider.class)
            .withFileSystemLockPath("/tmp/lock_dir")
            .withFileSystemLockExpire(10)
            .build())
        .build();

    HoodieWriteConfig metadataWriteConfig = HoodieMetadataWriteUtils.createMetadataWriteConfig(
        writeConfig, HoodieFailedWritesCleaningPolicy.EAGER, HoodieTableVersion.EIGHT);
    validateMetadataWriteConfig(metadataWriteConfig, HoodieFailedWritesCleaningPolicy.LAZY,
        WriteConcurrencyMode.OPTIMISTIC_CONCURRENCY_CONTROL, FileSystemBasedLockProvider.class.getCanonicalName());
    assertEquals("/tmp/lock_dir", metadataWriteConfig.getProps().getString(HoodieLockConfig.FILESYSTEM_LOCK_PATH.key()));
    assertEquals(10, metadataWriteConfig.getProps().getInteger(HoodieLockConfig.FILESYSTEM_LOCK_EXPIRE.key()));
  }

  @Test
  public void testCreateMetadataWriteConfigRejectsCustomLockProvider() {
    String customLockProviderClass = "com.example.custom.MyCustomLockProvider";
    Properties lockProps = new Properties();
    lockProps.put(HoodieLockConfig.LOCK_PROVIDER_CLASS_NAME.key(), customLockProviderClass);

    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath("/tmp/base_path/")
        .withMetadataConfig(HoodieMetadataConfig.newBuilder()
            .withStreamingWriteEnabled(false)
            .withWriteConcurrencyMode(WriteConcurrencyMode.OPTIMISTIC_CONCURRENCY_CONTROL).build())
        .withWriteConcurrencyMode(WriteConcurrencyMode.OPTIMISTIC_CONCURRENCY_CONTROL)
        .withLockConfig(HoodieLockConfig.newBuilder()
            .fromProperties(lockProps)
            .build())
        .build();

    HoodieException ex = assertThrows(HoodieException.class, () ->
        HoodieMetadataWriteUtils.createMetadataWriteConfig(
            writeConfig, HoodieFailedWritesCleaningPolicy.EAGER, HoodieTableVersion.EIGHT));
    assertTrue(ex.getMessage().contains("only supported for built-in lock providers"));
    assertTrue(ex.getMessage().contains(customLockProviderClass));
  }

  @Test
  public void testCreateMetadataWriteConfigRejectsConcurrencyModeMismatch() {
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath("/tmp/base_path/")
        .withMetadataConfig(HoodieMetadataConfig.newBuilder()
            .withStreamingWriteEnabled(false)
            .withWriteConcurrencyMode(WriteConcurrencyMode.OPTIMISTIC_CONCURRENCY_CONTROL).build())
        .build();

    IllegalStateException ex = assertThrows(IllegalStateException.class, () ->
        HoodieMetadataWriteUtils.createMetadataWriteConfig(
            writeConfig, HoodieFailedWritesCleaningPolicy.EAGER, HoodieTableVersion.EIGHT));
    assertTrue(ex.getMessage().contains("must match the data table concurrency mode"));
  }

  @Test
  public void testCreateMetadataWriteConfigForOCCPreservesMdtSpecificValues() {
    String dataTableBasePath = "/tmp/base_path/";

    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath(dataTableBasePath)
        .withCleanConfig(HoodieCleanConfig.newBuilder()
            .withCleanerPolicy(HoodieCleaningPolicy.KEEP_LATEST_COMMITS)
            .retainCommits(5).build())
        .withMetadataConfig(HoodieMetadataConfig.newBuilder()
            .withStreamingWriteEnabled(false)
            .withWriteConcurrencyMode(WriteConcurrencyMode.OPTIMISTIC_CONCURRENCY_CONTROL).build())
        .withWriteConcurrencyMode(WriteConcurrencyMode.OPTIMISTIC_CONCURRENCY_CONTROL)
        .withLockConfig(HoodieLockConfig.newBuilder()
            .withLockProvider(FileSystemBasedLockProvider.class)
            .withFileSystemLockPath("/tmp/lock_dir")
            .withFileSystemLockExpire(10)
            .build())
        .build();

    HoodieWriteConfig metadataWriteConfig = HoodieMetadataWriteUtils.createMetadataWriteConfig(
        writeConfig, HoodieFailedWritesCleaningPolicy.EAGER, HoodieTableVersion.EIGHT);

    validateMetadataWriteConfig(metadataWriteConfig, HoodieFailedWritesCleaningPolicy.LAZY,
        WriteConcurrencyMode.OPTIMISTIC_CONCURRENCY_CONTROL, FileSystemBasedLockProvider.class.getCanonicalName());

    // MDT-specific values must be preserved
    String expectedMdtBasePath = HoodieTableMetadata.getMetadataTableBasePath(dataTableBasePath);
    assertEquals(expectedMdtBasePath, metadataWriteConfig.getBasePath());
    assertFalse(metadataWriteConfig.isAutoClean(), "Auto clean should be disabled for MDT");
    assertFalse(metadataWriteConfig.inlineCompactionEnabled(), "Inline compaction should be disabled for MDT");
    assertFalse(metadataWriteConfig.isMetadataTableEnabled(), "Metadata listing should be disabled for MDT");
    assertNotEquals(dataTableBasePath, metadataWriteConfig.getBasePath(),
        "MDT base path should not be overwritten to data table base path");
  }

  @Test
  public void testCreateMetadataWriteConfigForOCCWithDynamoDBLockProvider() {
    Properties lockProps = new Properties();
    lockProps.put(HoodieLockConfig.LOCK_PROVIDER_CLASS_NAME.key(),
        HoodieLockConfig.DYNAMODB_BASED_LOCK_PROVIDER_CLASS);
    lockProps.put("hoodie.write.lock.dynamodb.table", "my_lock_table");
    lockProps.put("hoodie.write.lock.dynamodb.region", "us-west-2");
    lockProps.put("hoodie.write.lock.dynamodb.partition_key", "test_table");

    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath("/tmp/base_path/")
        .withMetadataConfig(HoodieMetadataConfig.newBuilder()
            .withStreamingWriteEnabled(false)
            .withWriteConcurrencyMode(WriteConcurrencyMode.OPTIMISTIC_CONCURRENCY_CONTROL).build())
        .withWriteConcurrencyMode(WriteConcurrencyMode.OPTIMISTIC_CONCURRENCY_CONTROL)
        .withLockConfig(HoodieLockConfig.newBuilder()
            .fromProperties(lockProps)
            .build())
        .build();

    HoodieWriteConfig metadataWriteConfig = HoodieMetadataWriteUtils.createMetadataWriteConfig(
        writeConfig, HoodieFailedWritesCleaningPolicy.EAGER, HoodieTableVersion.EIGHT);
    validateMetadataWriteConfig(metadataWriteConfig, HoodieFailedWritesCleaningPolicy.LAZY,
        WriteConcurrencyMode.OPTIMISTIC_CONCURRENCY_CONTROL,
        HoodieLockConfig.DYNAMODB_BASED_LOCK_PROVIDER_CLASS);
    assertEquals("my_lock_table", metadataWriteConfig.getProps().getString("hoodie.write.lock.dynamodb.table"));
    assertEquals("us-west-2", metadataWriteConfig.getProps().getString("hoodie.write.lock.dynamodb.region"));
    assertEquals("test_table", metadataWriteConfig.getProps().getString("hoodie.write.lock.dynamodb.partition_key"));
  }

  @Test
  public void testCreateMetadataWriteConfigRejectsStorageBasedLockProvider() {
    Properties lockProps = new Properties();
    lockProps.put(HoodieLockConfig.LOCK_PROVIDER_CLASS_NAME.key(),
        StorageBasedLockProvider.class.getCanonicalName());
    lockProps.put("hoodie.write.lock.storage.validity.timeout.secs", "600");
    lockProps.put("hoodie.write.lock.storage.renew.interval.secs", "60");

    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath("/tmp/base_path/")
        .withMetadataConfig(HoodieMetadataConfig.newBuilder()
            .withStreamingWriteEnabled(false)
            .withWriteConcurrencyMode(WriteConcurrencyMode.OPTIMISTIC_CONCURRENCY_CONTROL).build())
        .withWriteConcurrencyMode(WriteConcurrencyMode.OPTIMISTIC_CONCURRENCY_CONTROL)
        .withLockConfig(HoodieLockConfig.newBuilder()
            .fromProperties(lockProps)
            .build())
        .build();

    IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () ->
        HoodieMetadataWriteUtils.createMetadataWriteConfig(
            writeConfig, HoodieFailedWritesCleaningPolicy.EAGER, HoodieTableVersion.EIGHT));
    assertTrue(ex.getMessage().contains("derives its lock identity from the table's base path"));
  }

  @Test
  public void testCreateMetadataWriteConfigRejectsZookeeperImplicitBasePathLockProvider() {
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath("/tmp/base_path/")
        .withMetadataConfig(HoodieMetadataConfig.newBuilder()
            .withStreamingWriteEnabled(false)
            .withWriteConcurrencyMode(WriteConcurrencyMode.OPTIMISTIC_CONCURRENCY_CONTROL).build())
        .withWriteConcurrencyMode(WriteConcurrencyMode.OPTIMISTIC_CONCURRENCY_CONTROL)
        .withLockConfig(HoodieLockConfig.newBuilder()
            .withLockProvider(ZookeeperBasedImplicitBasePathLockProvider.class)
            .withZkQuorum("zk-host:2181")
            .withZkPort("2181")
            .build())
        .build();

    IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () ->
        HoodieMetadataWriteUtils.createMetadataWriteConfig(
            writeConfig, HoodieFailedWritesCleaningPolicy.EAGER, HoodieTableVersion.EIGHT));
    assertTrue(ex.getMessage().contains("derives its lock identity from the table's base path"));
  }

  @Test
  public void testCreateMetadataWriteConfigRejectsCustomLockProviders() {
    String customLockProviderClass = "com.example.custom.DistributedLockProvider";
    Properties lockProps = new Properties();
    lockProps.put(HoodieLockConfig.LOCK_PROVIDER_CLASS_NAME.key(), customLockProviderClass);

    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath("/tmp/base_path/")
        .withMetadataConfig(HoodieMetadataConfig.newBuilder()
            .withStreamingWriteEnabled(false)
            .withWriteConcurrencyMode(WriteConcurrencyMode.OPTIMISTIC_CONCURRENCY_CONTROL).build())
        .withWriteConcurrencyMode(WriteConcurrencyMode.OPTIMISTIC_CONCURRENCY_CONTROL)
        .withLockConfig(HoodieLockConfig.newBuilder()
            .fromProperties(lockProps)
            .build())
        .build();

    HoodieException ex = assertThrows(HoodieException.class, () ->
        HoodieMetadataWriteUtils.createMetadataWriteConfig(
            writeConfig, HoodieFailedWritesCleaningPolicy.EAGER, HoodieTableVersion.EIGHT));
    assertTrue(ex.getMessage().contains("only supported for built-in lock providers"));
  }

  private void validateMetadataWriteConfig(HoodieWriteConfig metadataWriteConfig, HoodieFailedWritesCleaningPolicy expectedPolicy,
                                           WriteConcurrencyMode expectedWriteConcurrencyMode, String expectedLockProviderClass) {
    assertEquals(expectedPolicy, metadataWriteConfig.getFailedWritesCleanPolicy());
    assertEquals(expectedWriteConcurrencyMode, metadataWriteConfig.getWriteConcurrencyMode());
    if (expectedLockProviderClass != null) {
      assertEquals(expectedLockProviderClass, metadataWriteConfig.getLockProviderClass());
    } else {
      assertNull(metadataWriteConfig.getLockProviderClass());
    }
  }

  @Test
  void testMetadataHFileConfigsApplyToMetadataTableOnly() {
    int blockSize = 64 * 1024;
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath("/tmp/base_path/")
        .withMetadataConfig(HoodieMetadataConfig.newBuilder()
            .withHFileCompressionAlgorithm("ZSTD")
            .withHFileBlockSize(blockSize)
            .build())
        .build();

    HoodieWriteConfig metadataWriteConfig = HoodieMetadataWriteUtils.createMetadataWriteConfig(
        writeConfig, HoodieFailedWritesCleaningPolicy.EAGER, HoodieTableVersion.EIGHT);

    assertEquals("ZSTD", metadataWriteConfig.getHFileCompressionAlgorithm());
    assertEquals(blockSize, metadataWriteConfig.getHFileBlockSize());
    // The data table keeps its own HFile settings.
    assertEquals(HoodieStorageConfig.HFILE_COMPRESSION_ALGORITHM_NAME.defaultValue(), writeConfig.getHFileCompressionAlgorithm());
    assertEquals(Integer.parseInt(HoodieStorageConfig.HFILE_BLOCK_SIZE.defaultValue()), writeConfig.getHFileBlockSize());
  }

  @Test
  void testMetadataHFileConfigsDoNotInheritDataTableSettings() {
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath("/tmp/base_path/")
        .withStorageConfig(HoodieStorageConfig.newBuilder()
            .hfileCompressionAlgorithm("SNAPPY")
            .hfileBlockSize(4096)
            .build())
        .build();

    HoodieWriteConfig metadataWriteConfig = HoodieMetadataWriteUtils.createMetadataWriteConfig(
        writeConfig, HoodieFailedWritesCleaningPolicy.EAGER, HoodieTableVersion.EIGHT);

    assertEquals(HoodieStorageConfig.HFILE_COMPRESSION_ALGORITHM_NAME.defaultValue(), metadataWriteConfig.getHFileCompressionAlgorithm());
    assertEquals(Integer.parseInt(HoodieStorageConfig.HFILE_BLOCK_SIZE.defaultValue()), metadataWriteConfig.getHFileBlockSize());
  }

  @ParameterizedTest
  @ValueSource(strings = {"LZO", "BOGUS"})
  void testCreateMetadataWriteConfigRejectsUnsupportedMetadataHFileCodec(String codec) {
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath("/tmp/base_path/")
        .withMetadataConfig(HoodieMetadataConfig.newBuilder().withHFileCompressionAlgorithm(codec).build())
        .build();

    HoodieMetadataException exception = assertThrows(HoodieMetadataException.class,
        () -> HoodieMetadataWriteUtils.createMetadataWriteConfig(
            writeConfig, HoodieFailedWritesCleaningPolicy.EAGER, HoodieTableVersion.EIGHT));
    assertTrue(exception.getMessage().contains(codec));
    assertTrue(exception.getMessage().contains(HoodieMetadataConfig.HFILE_COMPRESSION_ALGORITHM.key()));
  }

  @ParameterizedTest
  @ValueSource(ints = {0, -1})
  void testCreateMetadataWriteConfigRejectsNonPositiveMetadataHFileBlockSize(int blockSize) {
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath("/tmp/base_path/")
        .withMetadataConfig(HoodieMetadataConfig.newBuilder().withHFileBlockSize(blockSize).build())
        .build();

    IllegalArgumentException exception = assertThrows(IllegalArgumentException.class,
        () -> HoodieMetadataWriteUtils.createMetadataWriteConfig(
            writeConfig, HoodieFailedWritesCleaningPolicy.EAGER, HoodieTableVersion.EIGHT));
    assertTrue(exception.getMessage().contains(HoodieMetadataConfig.HFILE_BLOCK_SIZE.key()));
  }
}
