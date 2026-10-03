/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.
 */

package org.apache.hudi.metadata.index.expression;

import org.apache.hudi.avro.model.HoodieCleanMetadata;
import org.apache.hudi.avro.model.HoodieCleanPartitionMetadata;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.data.HoodieData;
import org.apache.hudi.common.engine.HoodieEngineContext;
import org.apache.hudi.common.engine.HoodieLocalEngineContext;
import org.apache.hudi.common.fs.FSUtils;
import org.apache.hudi.common.model.BaseFile;
import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.model.HoodieBaseFile;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.HoodieIndexDefinition;
import org.apache.hudi.common.model.HoodieIndexMetadata;
import org.apache.hudi.common.model.HoodieLogFile;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieWriteStat;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.TableSchemaResolver;
import org.apache.hudi.common.util.Lazy;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.metadata.HoodieBackedTableMetadata;
import org.apache.hudi.metadata.HoodieIndexVersion;
import org.apache.hudi.metadata.HoodieMetadataPayload;
import org.apache.hudi.metadata.HoodieTableMetadataUtil;
import org.apache.hudi.metadata.index.EngineIndexerSupport;
import org.apache.hudi.metadata.index.model.IndexCleanContext;
import org.apache.hudi.metadata.index.model.IndexInitializationContext;
import org.apache.hudi.metadata.index.model.IndexInitializationPlan;
import org.apache.hudi.metadata.index.model.IndexPartitionAndRecords;
import org.apache.hudi.metadata.index.model.IndexUpdateContext;
import org.apache.hudi.metadata.model.FileInfoAndPartition;
import org.apache.hudi.metadata.model.FileSliceAndPartition;
import org.apache.hudi.metadata.stats.HoodieColumnRangeMetadata;
import org.apache.hudi.storage.StoragePath;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.apache.hudi.common.table.timeline.HoodieTimeline.METADATA_BOOTSTRAP_INSTANT_TS;
import static org.apache.hudi.common.testutils.HoodieTestUtils.getDefaultStorageConf;
import static org.apache.hudi.metadata.HoodieTableMetadataUtil.PARTITION_NAME_BLOOM_FILTERS;
import static org.apache.hudi.metadata.HoodieTableMetadataUtil.PARTITION_NAME_COLUMN_STATS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class TestExpressionIndexer {

  private static final String CLEANED_BASE_FILE = "f1_1-0-1_001.parquet";
  private static final String CLEANED_LOG_FILE = ".f1_001.log.1_1-0-1";

  @Test
  void testSkipWhenMultipleExpressionPartitions() throws IOException {
    HoodieEngineContext engineContext = mock(HoodieEngineContext.class);
    HoodieWriteConfig writeConfig = mock(HoodieWriteConfig.class);
    HoodieMetadataConfig metadataConfig = mock(HoodieMetadataConfig.class);
    HoodieTableMetaClient metaClient = mock(HoodieTableMetaClient.class);

    when(writeConfig.getMetadataConfig()).thenReturn(metadataConfig);

    try (MockedStatic<HoodieTableMetadataUtil> mockedUtil = mockStatic(HoodieTableMetadataUtil.class)) {
      mockedUtil.when(() -> HoodieTableMetadataUtil.getExpressionIndexPartitionsToInit(any(), any(), any()))
          .thenReturn(Set.of("expr1", "expr2"));

      ExpressionIndexer indexer = new ExpressionIndexer(engineContext, writeConfig, metaClient, mock(EngineIndexerSupport.class));
      List<IndexInitializationPlan> result = indexer.buildInitialization(IndexInitializationContext.of(
          "001", "002", Collections.emptyMap(), Lazy.lazily(Collections::emptyList), Lazy.lazily(Option::empty)));
      assertTrue(result.isEmpty());
    }
  }

  @SuppressWarnings("unchecked")
  @Test
  void testInitializeWithRealEngineContextAndIndexDataContent() throws IOException {
    HoodieEngineContext engineContext = new HoodieLocalEngineContext(getDefaultStorageConf());
    HoodieWriteConfig writeConfig = mock(HoodieWriteConfig.class);
    HoodieMetadataConfig metadataConfig = mock(HoodieMetadataConfig.class);
    HoodieTableMetaClient metaClient = mock(HoodieTableMetaClient.class);
    EngineIndexerSupport engineIndexerSupport = mock(EngineIndexerSupport.class);
    HoodieIndexDefinition definition = mock(HoodieIndexDefinition.class);
    HoodieSchema tableSchema = mock(HoodieSchema.class);
    HoodieSchema projectedSchema = mock(HoodieSchema.class);

    when(writeConfig.getMetadataConfig()).thenReturn(metadataConfig);
    when(metadataConfig.getExpressionIndexFileGroupCount()).thenReturn(6);
    when(metadataConfig.getExpressionIndexParallelism()).thenReturn(10);

    HoodieData<HoodieRecord> records = (HoodieData<HoodieRecord>) (HoodieData<?>) engineContext.parallelize(
        Collections.singletonList(HoodieMetadataPayload.createPartitionFilesRecord("p_expr",
            Collections.singletonMap("f_expr.parquet", 55L), Collections.emptyList())),
        1);
    when(engineIndexerSupport.generateExpressionIndexRecords(any(), any(), any(), anyInt(), any(), any(), any(), any(), any())).thenReturn(records);

    String fileId = UUID.randomUUID().toString();
    FileSlice fileSlice = new FileSlice("p1", "001", fileId);
    String baseFileName = FSUtils.makeBaseFileName("001", "1-0-1", fileId, ".parquet");
    fileSlice.setBaseFile(new HoodieBaseFile("file:///tmp/p1/" + baseFileName));
    List<FileSliceAndPartition> fileSlices = Collections.singletonList(FileSliceAndPartition.of("p1", fileSlice));

    try (MockedStatic<HoodieTableMetadataUtil> mockedUtil = mockStatic(HoodieTableMetadataUtil.class)) {
      mockedUtil.when(() -> HoodieTableMetadataUtil.getExpressionIndexPartitionsToInit(any(), any(), any()))
          .thenReturn(Collections.singleton("expr_idx"));
      mockedUtil.when(() -> HoodieTableMetadataUtil.getHoodieIndexDefinition("expr_idx", metaClient)).thenReturn(definition);
      mockedUtil.when(() -> HoodieTableMetadataUtil.getProjectedSchemaForExpressionIndex(definition, metaClient, tableSchema)).thenReturn(projectedSchema);

      ExpressionIndexer indexer = new ExpressionIndexer(engineContext, writeConfig, metaClient, engineIndexerSupport);
      List<IndexInitializationPlan> initializationList = indexer.buildInitialization(IndexInitializationContext.of(
          "001", "002", new HashMap<>(), Lazy.lazily(() -> fileSlices), Lazy.lazily(() -> Option.of(tableSchema))));
      assertEquals(1, initializationList.size());

      assertEquals("expr_idx", initializationList.get(0).indexPartitionName());
      List<HoodieRecord> collected = initializationList.get(0).dataPartitionAndRecords().get(0).indexRecords().collectAsList();
      assertEquals(1, collected.size());
      assertEquals("p_expr", collected.get(0).getRecordKey());
    }
  }

  @SuppressWarnings("unchecked")
  @Test
  void testInitializeKeepsBootstrapBaseFileOfSkeletonFile() throws IOException {
    HoodieEngineContext engineContext = new HoodieLocalEngineContext(getDefaultStorageConf());
    HoodieWriteConfig writeConfig = mock(HoodieWriteConfig.class);
    HoodieMetadataConfig metadataConfig = mock(HoodieMetadataConfig.class);
    HoodieTableMetaClient metaClient = mock(HoodieTableMetaClient.class);
    EngineIndexerSupport engineIndexerSupport = mock(EngineIndexerSupport.class);
    HoodieSchema tableSchema = mock(HoodieSchema.class);

    when(writeConfig.getMetadataConfig()).thenReturn(metadataConfig);
    when(metadataConfig.getExpressionIndexFileGroupCount()).thenReturn(1);
    when(metadataConfig.getExpressionIndexParallelism()).thenReturn(10);

    // A METADATA_ONLY bootstrap skeleton file, with the bootstrap source file attached by the file system view
    String fileId = UUID.randomUUID().toString();
    FileSlice fileSlice = new FileSlice("p1", METADATA_BOOTSTRAP_INSTANT_TS, fileId);
    String skeletonFileName = FSUtils.makeBaseFileName(METADATA_BOOTSTRAP_INSTANT_TS, "1-0-1", fileId, ".parquet");
    BaseFile bootstrapBaseFile = new BaseFile("file:///tmp/src/p1/source.parquet");
    fileSlice.setBaseFile(new HoodieBaseFile("file:///tmp/p1/" + skeletonFileName, bootstrapBaseFile));
    List<FileSliceAndPartition> fileSlices = Collections.singletonList(FileSliceAndPartition.of("p1", fileSlice));

    try (MockedStatic<HoodieTableMetadataUtil> mockedUtil = mockStatic(HoodieTableMetadataUtil.class)) {
      mockedUtil.when(() -> HoodieTableMetadataUtil.getExpressionIndexPartitionsToInit(any(), any(), any()))
          .thenReturn(Collections.singleton("expr_idx"));
      mockedUtil.when(() -> HoodieTableMetadataUtil.getHoodieIndexDefinition("expr_idx", metaClient))
          .thenReturn(mock(HoodieIndexDefinition.class));

      new ExpressionIndexer(engineContext, writeConfig, metaClient, engineIndexerSupport).buildInitialization(IndexInitializationContext.of(
          "001", "002", new HashMap<>(), Lazy.lazily(() -> fileSlices), Lazy.lazily(() -> Option.of(tableSchema))));
    }

    ArgumentCaptor<List<FileInfoAndPartition>> filesToIndex = ArgumentCaptor.forClass(List.class);
    verify(engineIndexerSupport).generateExpressionIndexRecords(filesToIndex.capture(), any(), any(), anyInt(), any(), any(), any(), any(), any());
    assertEquals(1, filesToIndex.getValue().size());
    assertEquals(Option.of(bootstrapBaseFile), filesToIndex.getValue().get(0).bootstrapBaseFile());
  }

  @SuppressWarnings("unchecked")
  @ParameterizedTest
  @CsvSource({PARTITION_NAME_BLOOM_FILTERS + ",1", PARTITION_NAME_COLUMN_STATS + ",2"})
  void testInitializeIndexesLogFilesUnlessBloomFilterIndex(String indexType, int expectedFiles) throws IOException {
    HoodieEngineContext engineContext = new HoodieLocalEngineContext(getDefaultStorageConf());
    HoodieWriteConfig writeConfig = mock(HoodieWriteConfig.class);
    HoodieMetadataConfig metadataConfig = mock(HoodieMetadataConfig.class);
    HoodieTableMetaClient metaClient = mock(HoodieTableMetaClient.class);
    EngineIndexerSupport engineIndexerSupport = mock(EngineIndexerSupport.class);
    HoodieIndexDefinition definition = mock(HoodieIndexDefinition.class);
    when(definition.getIndexType()).thenReturn(indexType);
    when(writeConfig.getMetadataConfig()).thenReturn(metadataConfig);
    when(metadataConfig.getExpressionIndexFileGroupCount()).thenReturn(1);
    when(metadataConfig.getExpressionIndexParallelism()).thenReturn(10);

    String fileId = UUID.randomUUID().toString();
    FileSlice fileSlice = new FileSlice("p1", "001", fileId);
    String baseFilePath = "file:///tmp/p1/" + FSUtils.makeBaseFileName("001", "1-0-1", fileId, ".parquet");
    fileSlice.setBaseFile(new HoodieBaseFile(baseFilePath));
    fileSlice.addLogFile(new HoodieLogFile(new StoragePath("file:///tmp/p1/." + fileId + "_002.log.1_1-0-1")));
    List<FileSliceAndPartition> fileSlices = Collections.singletonList(FileSliceAndPartition.of("p1", fileSlice));

    try (MockedStatic<HoodieTableMetadataUtil> mockedUtil = mockStatic(HoodieTableMetadataUtil.class)) {
      mockedUtil.when(() -> HoodieTableMetadataUtil.getExpressionIndexPartitionsToInit(any(), any(), any()))
          .thenReturn(Collections.singleton("expr_idx"));
      mockedUtil.when(() -> HoodieTableMetadataUtil.getHoodieIndexDefinition("expr_idx", metaClient)).thenReturn(definition);

      new ExpressionIndexer(engineContext, writeConfig, metaClient, engineIndexerSupport).buildInitialization(IndexInitializationContext.of(
          "001", "002", new HashMap<>(), Lazy.lazily(() -> fileSlices), Lazy.lazily(() -> Option.of(mock(HoodieSchema.class)))));
    }

    ArgumentCaptor<List<FileInfoAndPartition>> filesToIndex = ArgumentCaptor.forClass(List.class);
    verify(engineIndexerSupport).generateExpressionIndexRecords(filesToIndex.capture(), any(), any(), anyInt(), any(), any(), any(), any(), any());
    assertEquals(expectedFiles, filesToIndex.getValue().size());
    assertEquals(baseFilePath, filesToIndex.getValue().get(0).filePath());
  }

  @SuppressWarnings("unchecked")
  @Test
  void testBuildUpdateForAvailableExpressionPartitions() {
    HoodieEngineContext engineContext = mock(HoodieEngineContext.class);
    HoodieWriteConfig writeConfig = mock(HoodieWriteConfig.class);
    HoodieMetadataConfig metadataConfig = mock(HoodieMetadataConfig.class);
    HoodieTableMetaClient metaClient = mock(HoodieTableMetaClient.class);
    HoodieTableConfig tableConfig = mock(HoodieTableConfig.class);
    EngineIndexerSupport generator = mock(EngineIndexerSupport.class);
    HoodieIndexMetadata indexMetadata = mock(HoodieIndexMetadata.class);
    HoodieIndexDefinition indexDefinition = mock(HoodieIndexDefinition.class);
    HoodieSchema tableSchema = mock(HoodieSchema.class);
    HoodieSchema projectedSchema = mock(HoodieSchema.class);
    HoodieData<HoodieRecord> records = mock(HoodieData.class);

    when(writeConfig.getMetadataConfig()).thenReturn(metadataConfig);
    when(metadataConfig.getExpressionIndexParallelism()).thenReturn(10);
    when(metaClient.getTableConfig()).thenReturn(tableConfig);
    when(tableConfig.isMetadataPartitionAvailable(any())).thenReturn(true);
    when(tableConfig.getMetadataPartitions()).thenReturn(Set.of("expr_index_idx"));
    when(metaClient.getIndexMetadata()).thenReturn(Option.of(indexMetadata));
    when(indexMetadata.getIndexDefinitions()).thenReturn(Collections.singletonMap("expr_index_idx", indexDefinition));
    when(indexDefinition.getIndexName()).thenReturn("expr_index_idx");
    when(indexDefinition.getIndexType()).thenReturn(PARTITION_NAME_BLOOM_FILTERS);
    when(metaClient.getBasePath()).thenReturn(new StoragePath("/tmp/table"));
    ArgumentCaptor<List<FileInfoAndPartition>> filesCaptor = ArgumentCaptor.forClass(List.class);
    when(generator.generateExpressionIndexRecords(filesCaptor.capture(), any(), any(), anyInt(), any(), any(), any(), any(), any())).thenReturn(records);
    // a bloom filter expression index only indexes the base file of the commit
    HoodieCommitMetadata commitMetadata = new HoodieCommitMetadata();
    commitMetadata.addWriteStat("p1", writeStat("p1", "f1_1-0-1_007.parquet"));
    commitMetadata.addWriteStat("p1", writeStat("p1", ".f2_006.log.1_1-0-1"));

    List<IndexPartitionAndRecords> result;
    try (MockedStatic<HoodieTableMetadataUtil> mockedUtil = mockStatic(HoodieTableMetadataUtil.class);
         MockedConstruction<TableSchemaResolver> mockedResolver =
             mockConstruction(TableSchemaResolver.class,
                 (resolver, ctx) -> when(resolver.getTableSchema()).thenReturn(tableSchema))) {
      mockedUtil.when(() -> HoodieTableMetadataUtil.getHoodieIndexDefinition("expr_index_idx", metaClient)).thenReturn(indexDefinition);
      mockedUtil.when(() -> HoodieTableMetadataUtil.getProjectedSchemaForExpressionIndex(indexDefinition, metaClient, tableSchema)).thenReturn(projectedSchema);

      ExpressionIndexer indexer = new ExpressionIndexer(engineContext, writeConfig, metaClient, generator);
      result = indexer.buildUpdate(IndexUpdateContext.of(
          "007",
          mock(HoodieBackedTableMetadata.class),
          Lazy.lazily(() -> null),
          commitMetadata));
    }

    assertEquals(1, result.size());
    assertEquals("expr_index_idx", result.get(0).indexPartitionName());
    assertSame(records, result.get(0).indexRecords());
    assertEquals(1, filesCaptor.getValue().size());
    assertEquals("/tmp/table/p1/f1_1-0-1_007.parquet", filesCaptor.getValue().get(0).filePath());
  }

  private static HoodieWriteStat writeStat(String partition, String fileName) {
    HoodieWriteStat writeStat = new HoodieWriteStat();
    writeStat.setPartitionPath(partition);
    writeStat.setPath(partition + "/" + fileName);
    writeStat.setFileSizeInBytes(100L);
    return writeStat;
  }

  @Test
  void testBuildCleanThrowsWhenIndexMetadataMissing() {
    HoodieEngineContext engineContext = mock(HoodieEngineContext.class);
    HoodieWriteConfig writeConfig = mock(HoodieWriteConfig.class);
    HoodieTableMetaClient metaClient = mock(HoodieTableMetaClient.class);
    when(metaClient.getIndexMetadata()).thenReturn(Option.empty());

    ExpressionIndexer indexer = new ExpressionIndexer(engineContext, writeConfig, metaClient, mock(EngineIndexerSupport.class));
    assertThrows(RuntimeException.class, () -> indexer.buildClean(IndexCleanContext.of(
        "008", org.apache.hudi.avro.model.HoodieCleanMetadata.newBuilder().setPartitionMetadata(Collections.emptyMap()).build())));
  }

  @Test
  void testBuildCleanThrowsWhenIndexDefinitionsEmpty() {
    HoodieEngineContext engineContext = mock(HoodieEngineContext.class);
    HoodieWriteConfig writeConfig = mock(HoodieWriteConfig.class);
    HoodieTableMetaClient metaClient = mock(HoodieTableMetaClient.class);
    HoodieIndexMetadata indexMetadata = mock(HoodieIndexMetadata.class);
    when(metaClient.getIndexMetadata()).thenReturn(Option.of(indexMetadata));
    when(indexMetadata.getIndexDefinitions()).thenReturn(Collections.emptyMap());

    ExpressionIndexer indexer = new ExpressionIndexer(engineContext, writeConfig, metaClient, mock(EngineIndexerSupport.class));
    assertThrows(RuntimeException.class, () -> indexer.buildClean(IndexCleanContext.of(
        "009", org.apache.hudi.avro.model.HoodieCleanMetadata.newBuilder().setPartitionMetadata(Collections.emptyMap()).build())));
  }

  @Test
  void testBuildCleanForBloomExpressionIndex() {
    HoodieTableMetaClient metaClient = mockMetaClientWithIndex("expr_index_bloom", PARTITION_NAME_BLOOM_FILTERS);
    HoodieWriteConfig writeConfig = mock(HoodieWriteConfig.class);
    when(writeConfig.getBloomIndexParallelism()).thenReturn(3);

    ExpressionIndexer indexer = new ExpressionIndexer(
        new HoodieLocalEngineContext(getDefaultStorageConf()), writeConfig, metaClient, mock(EngineIndexerSupport.class));
    List<IndexPartitionAndRecords> result = indexer.buildClean(IndexCleanContext.of("010", cleanMetadataOf("p1", CLEANED_BASE_FILE, CLEANED_LOG_FILE)));

    assertEquals(1, result.size());
    assertEquals("expr_index_bloom", result.get(0).indexPartitionName());
    List<HoodieRecord> records = result.get(0).indexRecords().collectAsList();
    assertEquals(1, records.size());
    assertEquals("expr_index_bloom", records.get(0).getPartitionPath());
    assertEquals(HoodieMetadataPayload.createBloomFilterMetadataRecord(
        "p1", CLEANED_BASE_FILE, "010", "", ByteBuffer.allocate(0), true).getRecordKey(), records.get(0).getRecordKey());
    assertTrue(((HoodieMetadataPayload) records.get(0).getData()).isDeleted());
  }

  @Test
  void testBuildCleanForColumnStatsExpressionIndex() {
    HoodieTableMetaClient metaClient = mockMetaClientWithIndex("expr_index_col_stats", PARTITION_NAME_COLUMN_STATS);
    HoodieWriteConfig writeConfig = mock(HoodieWriteConfig.class);
    HoodieMetadataConfig metadataConfig = mock(HoodieMetadataConfig.class);
    when(writeConfig.getMetadataConfig()).thenReturn(metadataConfig);
    when(metadataConfig.getColumnStatsIndexParallelism()).thenReturn(3);

    ExpressionIndexer indexer = new ExpressionIndexer(
        new HoodieLocalEngineContext(getDefaultStorageConf()), writeConfig, metaClient, mock(EngineIndexerSupport.class));
    List<IndexPartitionAndRecords> result = indexer.buildClean(IndexCleanContext.of("011", cleanMetadataOf("p1", CLEANED_BASE_FILE, CLEANED_LOG_FILE)));

    assertEquals(1, result.size());
    assertEquals("expr_index_col_stats", result.get(0).indexPartitionName());
    // one record per cleaned file for the index's source field only, in the expression index partition
    List<HoodieRecord> records = result.get(0).indexRecords().collectAsList();
    assertEquals(new HashSet<>(Arrays.asList(CLEANED_BASE_FILE, CLEANED_LOG_FILE)), records.stream()
        .map(record -> ((HoodieMetadataPayload) record.getData()).getColumnStatMetadata().get().getFileName()).collect(Collectors.toSet()));
    for (HoodieRecord record : records) {
      assertEquals("expr_index_col_stats", record.getPartitionPath());
      HoodieMetadataPayload payload = (HoodieMetadataPayload) record.getData();
      assertTrue(payload.isDeleted());
      assertEquals("c1", payload.getColumnStatMetadata().get().getColumnName());
      assertEquals(HoodieMetadataPayload.getColumnStatsIndexKey("p1",
          HoodieColumnRangeMetadata.stub(payload.getColumnStatMetadata().get().getFileName(), "c1", HoodieIndexVersion.V1)), record.getRecordKey());
    }
  }

  private static HoodieTableMetaClient mockMetaClientWithIndex(String indexName, String indexType) {
    HoodieTableMetaClient metaClient = mock(HoodieTableMetaClient.class);
    HoodieIndexMetadata indexMetadata = mock(HoodieIndexMetadata.class);
    HoodieIndexDefinition indexDefinition = mock(HoodieIndexDefinition.class);
    when(metaClient.getIndexMetadata()).thenReturn(Option.of(indexMetadata));
    when(indexMetadata.getIndexDefinitions()).thenReturn(Collections.singletonMap(indexName, indexDefinition));
    when(indexDefinition.getIndexName()).thenReturn(indexName);
    when(indexDefinition.getIndexType()).thenReturn(indexType);
    when(indexDefinition.getSourceFields()).thenReturn(Collections.singletonList("c1"));
    when(indexDefinition.getVersion()).thenReturn(HoodieIndexVersion.V1);
    return metaClient;
  }

  private static HoodieCleanMetadata cleanMetadataOf(String partition, String... deletedFiles) {
    HoodieCleanPartitionMetadata partitionMetadata = new HoodieCleanPartitionMetadata(
        partition, "KEEP_LATEST_COMMITS", Arrays.asList(deletedFiles), Arrays.asList(deletedFiles), Collections.emptyList(), false);
    return new HoodieCleanMetadata("009", 100L, deletedFiles.length, "008", "008",
        Collections.singletonMap(partition, partitionMetadata), 2, Collections.emptyMap(), Collections.emptyMap());
  }
}
