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

package org.apache.hudi.utilities;

import org.apache.hudi.DataSourceWriteOptions;
import org.apache.hudi.avro.model.HoodieInstantInfo;
import org.apache.hudi.avro.model.HoodieRollbackPlan;
import org.apache.hudi.client.WriteClientTestUtils;
import org.apache.hudi.client.common.HoodieSparkEngineContext;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.config.HoodieTimeGeneratorConfig;
import org.apache.hudi.common.engine.HoodieEngineContext;
import org.apache.hudi.common.fs.FSUtils;
import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.model.HoodieBaseFile;
import org.apache.hudi.common.model.HoodieFileFormat;
import org.apache.hudi.common.model.HoodieFileGroup;
import org.apache.hudi.common.model.HoodieFileGroupId;
import org.apache.hudi.common.model.HoodieLogFile;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.HoodieTableVersion;
import org.apache.hudi.common.table.log.HoodieLogFormat;
import org.apache.hudi.common.table.log.HoodieLogFormatWriter;
import org.apache.hudi.common.table.log.block.HoodieAvroDataBlock;
import org.apache.hudi.common.table.log.block.HoodieCommandBlock;
import org.apache.hudi.common.table.log.block.HoodieLogBlock;
import org.apache.hudi.common.table.timeline.HoodieActiveTimeline;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.table.timeline.InstantComparison;
import org.apache.hudi.common.table.timeline.TimeGenerator;
import org.apache.hudi.common.table.timeline.TimeGenerators;
import org.apache.hudi.common.table.timeline.TimelineUtils;
import org.apache.hudi.common.table.timeline.versioning.v2.ActiveTimelineV2;
import org.apache.hudi.common.table.timeline.versioning.v2.InstantComparatorV2;
import org.apache.hudi.common.table.view.FileSystemViewStorageType;
import org.apache.hudi.common.table.view.HoodieTableFileSystemView;
import org.apache.hudi.common.testutils.HoodieTestDataGenerator;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.StringUtils;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.config.HoodieCompactionConfig;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.exception.HoodieValidationException;
import org.apache.hudi.hadoop.fs.HadoopFSUtils;
import org.apache.hudi.metadata.HoodieTableMetadata;
import org.apache.hudi.metadata.HoodieTableMetadataWriter;
import org.apache.hudi.metadata.MetadataPartitionType;
import org.apache.hudi.metadata.SparkMetadataWriterFactory;
import org.apache.hudi.metadata.stats.HoodieColumnRangeMetadata;
import org.apache.hudi.metadata.stats.ValueMetadata;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.StoragePathInfo;
import org.apache.hudi.storage.hadoop.HoodieHadoopStorage;
import org.apache.hudi.testutils.HoodieSparkClientTestBase;
import org.apache.hudi.testutils.SparkRDDValidationUtils;

import lombok.AccessLevel;
import lombok.Setter;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.spark.SparkException;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.apache.hadoop.fs.FileUtil.copy;
import static org.apache.hudi.common.testutils.HoodieTestDataGenerator.recordToString;
import static org.apache.hudi.common.testutils.HoodieTestUtils.INSTANT_FILE_NAME_GENERATOR;
import static org.apache.hudi.common.testutils.HoodieTestUtils.INSTANT_GENERATOR;
import static org.apache.hudi.common.testutils.SchemaTestUtil.getSimpleSchema;
import static org.apache.hudi.common.util.StringUtils.toStringWithThreshold;
import static org.apache.hudi.common.util.TestStringUtils.generateRandomString;
import static org.apache.hudi.utilities.HoodieMetadataTableValidator.computeDiffSummary;
import static org.apache.spark.sql.types.DataTypes.IntegerType;
import static org.apache.spark.sql.types.DataTypes.StringType;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class TestHoodieMetadataTableValidator extends HoodieSparkClientTestBase {
  private static final Random RANDOM = new Random();

  private static Stream<Arguments> lastNFileSlicesTestArgs() {
    return Stream.of(-1, 1, 3, 4, 5).flatMap(i -> Stream.of(Arguments.of(i, true), Arguments.of(i, false)));
  }

  private final int logDetailMaxLength = new HoodieMetadataTableValidator.Config().logDetailMaxLength;

  private static Stream<Arguments> viewStorageArgs() {
    return Stream.of(
        Arguments.of(null, null, false),
        Arguments.of(FileSystemViewStorageType.MEMORY.name(), FileSystemViewStorageType.MEMORY.name(), true),
        Arguments.of(FileSystemViewStorageType.SPILLABLE_DISK.name(), FileSystemViewStorageType.SPILLABLE_DISK.name(), false),
        Arguments.of(FileSystemViewStorageType.MEMORY.name(), FileSystemViewStorageType.SPILLABLE_DISK.name(), true)
    );
  }

  @Test
  public void testValidationWithoutDataTable() throws Exception {
    SparkRDDValidationUtils.withRDDPersistenceValidation(sparkSession, () -> {
      storage.deleteDirectory(metaClient.getBasePath());
      validateSecondaryIndex();
    });
  }

  @Test
  public void testConfigEqualsAndHashCodeIgnoreHelp() {
    HoodieMetadataTableValidator.Config config = new HoodieMetadataTableValidator.Config();
    config.basePath = "/tmp/table";
    HoodieMetadataTableValidator.Config askedForHelp = new HoodieMetadataTableValidator.Config();
    askedForHelp.basePath = "/tmp/table";
    askedForHelp.help = true;

    // --help is not compared, so it must not be hashed either
    assertEquals(config, askedForHelp);
    assertEquals(config.hashCode(), askedForHelp.hashCode());

    // a Config straight out of JCommander has no base path yet
    assertEquals(new HoodieMetadataTableValidator.Config(), new HoodieMetadataTableValidator.Config());
    assertEquals(new HoodieMetadataTableValidator.Config().hashCode(),
        new HoodieMetadataTableValidator.Config().hashCode());
  }

  @Test
  public void testColumnStatsOfNullOnlyColumn() {
    // Older writers stored 0 / 0 for a numeric column with only nulls, the file footer has no min / max
    HoodieColumnRangeMetadata<Comparable> stored = HoodieColumnRangeMetadata.<Comparable>create(
        "file1", "col1", 0, 0, 10, 10, 100, 200, ValueMetadata.V1EmptyMetadata.get());
    HoodieColumnRangeMetadata<Comparable> footer = HoodieColumnRangeMetadata.<Comparable>create(
        "file1", "col1", null, null, 10, 10, 100, 200, ValueMetadata.V1EmptyMetadata.get());
    HoodieColumnRangeMetadata<Comparable> bounded = HoodieColumnRangeMetadata.<Comparable>create(
        "file1", "col2", 0, 0, 9, 10, 100, 200, ValueMetadata.V1EmptyMetadata.get());
    assertEquals(Arrays.asList(footer, bounded),
        HoodieMetadataTableValidator.withoutBoundsOfNullOnlyChunks(Arrays.asList(stored, bounded)));
    assertEquals(Collections.singletonList(footer),
        HoodieMetadataTableValidator.withoutBoundsOfNullOnlyChunks(Collections.singletonList(footer)));

    HoodieMetadataTableValidator.Config config = new HoodieMetadataTableValidator.Config();
    config.basePath = basePath;
    config.validateAllColumnStats = true;
    HoodieMetadataTableValidator validator = new HoodieMetadataTableValidator(jsc, config);
    assertDoesNotThrow(() -> validator.validateColumnStats(
        Arrays.asList(stored, bounded), Arrays.asList(footer, bounded), "p1"));
    // the bounds of a column that is not null only are still compared
    HoodieColumnRangeMetadata<Comparable> otherBounds = HoodieColumnRangeMetadata.<Comparable>create(
        "file1", "col2", 0, 1, 9, 10, 100, 200, ValueMetadata.V1EmptyMetadata.get());
    assertThrows(HoodieValidationException.class, () -> validator.validateColumnStats(
        Arrays.asList(stored, bounded), Arrays.asList(footer, otherBounds), "p1"));
  }

  @Test
  public void testAggregateColumnStats() {
    HoodieColumnRangeMetadata<Comparable> fileColumn1Range1 = HoodieColumnRangeMetadata.<Comparable>create(
        "path/to/file1", "col1", 1, 5, 0, 10, 100, 200, ValueMetadata.V1EmptyMetadata.get());
    HoodieColumnRangeMetadata<Comparable> fileColumn1Range2 = HoodieColumnRangeMetadata.<Comparable>create(
        "path/to/file1", "col1", 1, 10, 5, 10, 100, 200, ValueMetadata.V1EmptyMetadata.get());
    HoodieColumnRangeMetadata<Comparable> fileColumn2Range1 = HoodieColumnRangeMetadata.<Comparable>create(
        "path/to/file1", "col2", 3, 8, 1, 15, 120, 250, ValueMetadata.V1EmptyMetadata.get());
    HoodieColumnRangeMetadata<Comparable> fileColumn2Range2 = HoodieColumnRangeMetadata.<Comparable>create(
        "path/to/file1", "col2", 5, 9, 4, 5, 80, 150, ValueMetadata.V1EmptyMetadata.get());
    List<HoodieColumnRangeMetadata<Comparable>> colStats = new ArrayList<>();
    colStats.add(fileColumn1Range1);
    colStats.add(fileColumn1Range2);
    colStats.add(fileColumn2Range1);
    colStats.add(fileColumn2Range2);

    int col1Count = 0;
    int col2Count = 0;
    // Ensure merge logic for column stats is correct and aggregate logic creates two entries for two columns
    TreeSet<HoodieColumnRangeMetadata<Comparable>> aggregatedStats = HoodieMetadataTableValidator.aggregateColumnStats("path/to/file1", colStats);
    assertEquals(2, aggregatedStats.size());
    for (HoodieColumnRangeMetadata<Comparable> stat : aggregatedStats) {
      if (stat.getColumnName().equals("col1")) {
        assertEquals(1, stat.getMinValue());
        assertEquals(10, stat.getMaxValue());
        col1Count++;
      } else if (stat.getColumnName().equals("col2")) {
        assertEquals(3, stat.getMinValue());
        assertEquals(9, stat.getMaxValue());
        col2Count++;
      }

      assertEquals(5, stat.getNullCount());
      assertEquals(20, stat.getValueCount());
      assertEquals(200, stat.getTotalSize());
      assertEquals(400, stat.getTotalUncompressedSize());
    }
    assertEquals(1, col1Count);
    assertEquals(1, col2Count);
  }

  @ParameterizedTest
  @MethodSource("viewStorageArgs")
  public void testMetadataTableValidation(String viewStorageTypeForFSListing, String viewStorageTypeForMDTListing, boolean includeUncommittedLogFiles) throws Exception {
    runMetadataTableValidation(viewStorageTypeForFSListing, viewStorageTypeForMDTListing, includeUncommittedLogFiles, false);
  }

  /**
   * Same MOR scenario under the v2 validator. Unlike v1, v2 does not tolerate the uncommitted log
   * file a simulated task retry leaves in a data partition: the completed deltacommit does not name
   * it, so it is reported DANGLING. The v1 view-storage knobs are not part of the matrix here: v2
   * hosts its own driver-side view (configured via fsViewStorageType) and ignores them, so varying
   * them would only produce duplicate runs.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testMetadataTableValidationWithValidatorV2(boolean includeUncommittedLogFiles) throws Exception {
    runMetadataTableValidation(null, null, includeUncommittedLogFiles, true);
  }

  /**
   * The log file a retried task would leave beside {@code logPath}: the same file group, delta commit
   * and log version under a different write token, named in the same (inline or native) format.
   * Cutting the path at its last '-' only works for the inline format: a native log file name
   * carries its write token mid-name, so the cut would leave a name that is not a log file at all.
   */
  private static StoragePath retryCopyOf(StoragePath logPath) {
    HoodieLogFile logFile = new HoodieLogFile(logPath);
    String token = logFile.getLogWriteToken();
    String retryToken = token.substring(0, token.lastIndexOf('-') + 1) + "000";
    String name = logFile.isNativeLogFile()
        ? FSUtils.makeNativeLogFileName(logFile.getFileId(), retryToken, logFile.getDeltaCommitTime(),
            logFile.getLogVersion(), logFile.getFileExtension(),
            HoodieFileFormat.fromFileExtension("." + logFile.getSuffix()))
        : FSUtils.makeInlineLogFileName(logFile.getFileId(), "." + logFile.getFileExtension(),
            logFile.getDeltaCommitTime(), logFile.getLogVersion(), retryToken);
    return new StoragePath(logPath.getParent(), name);
  }

  private void runMetadataTableValidation(String viewStorageTypeForFSListing, String viewStorageTypeForMDTListing,
                                          boolean includeUncommittedLogFiles, boolean useValidatorV2) throws Exception {
    Map<String, String> writeOptions = new HashMap<>();
    writeOptions.put(DataSourceWriteOptions.TABLE_NAME().key(), "test_table");
    writeOptions.put(DataSourceWriteOptions.TABLE_TYPE().key(), "MERGE_ON_READ");
    writeOptions.put(DataSourceWriteOptions.RECORDKEY_FIELD().key(), "_row_key");
    writeOptions.put(HoodieTableConfig.ORDERING_FIELDS.key(), "timestamp");
    writeOptions.put(DataSourceWriteOptions.PARTITIONPATH_FIELD().key(), "partition_path");

    Dataset<Row> inserts = makeInsertDf("000", 5).cache();
    inserts.write().format("hudi").options(writeOptions)
        .option(DataSourceWriteOptions.OPERATION().key(), WriteOperationType.BULK_INSERT.value())
        .option(HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_ENABLE_PROP.key(), "true")
        .option(HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_MIN_FILE_GROUP_COUNT_PROP.key(), "1")
        .option(HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_MAX_FILE_GROUP_COUNT_PROP.key(), "1")
        .mode(SaveMode.Overwrite)
        .save(basePath);
    inserts.unpersist(true);
    Dataset<Row> updates = makeUpdateDf("001", 5).cache();
    updates.write().format("hudi").options(writeOptions)
        .option(DataSourceWriteOptions.OPERATION().key(), WriteOperationType.UPSERT.value())
        .option(HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_ENABLE_PROP.key(), "true")
        .option(HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_MIN_FILE_GROUP_COUNT_PROP.key(), "1")
        .option(HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_MAX_FILE_GROUP_COUNT_PROP.key(), "1")
        .mode(SaveMode.Append)
        .save(basePath);
    updates.unpersist(true);

    StoragePath uncommittedLogFile = null;
    if (includeUncommittedLogFiles) {
      // add uncommitted log file to simulate task retry. For v2 the copy must land in a data
      // partition, so the metadata table's own log files are skipped there; the v1 case keeps
      // upstream's input unchanged.
      for (StoragePathInfo storagePathInfo : storage.listFiles(new StoragePath(basePath))) {
        StoragePath path = storagePathInfo.getPath();
        if (FSUtils.isLogFile(path)
            && (!useValidatorV2 || !path.toString().contains(HoodieTableMetaClient.METAFOLDER_NAME))) {
          String modifiedPath = useValidatorV2
              ? retryCopyOf(path).toString()
              : path.toString().substring(0, path.toString().lastIndexOf("-") + 1) + "000";
          FileSystem fs = HadoopFSUtils.getFs(path, new Configuration(false));
          fs.copyFromLocalFile(new Path(path.toString()), new Path(modifiedPath));
          uncommittedLogFile = new StoragePath(modifiedPath);
          break;
        }
      }
      if (useValidatorV2) {
        assertNotNull(uncommittedLogFile, "the table has no data log file to copy");
      }
    }

    // validate MDT
    HoodieMetadataTableValidator.Config config = new HoodieMetadataTableValidator.Config();
    config.basePath = "file:" + basePath;
    config.validateLatestFileSlices = true;
    // v2 implements latest-file-slice validation only and rejects a run that asks for more,
    // rather than skipping it and reporting success.
    config.validateAllFileGroups = !useValidatorV2;
    config.useValidatorV2 = useValidatorV2;
    if (viewStorageTypeForFSListing != null && viewStorageTypeForMDTListing != null) {
      config.viewStorageTypeForFSListing = viewStorageTypeForFSListing;
      config.viewStorageTypeForMetadata = viewStorageTypeForMDTListing;
    }
    HoodieMetadataTableValidator validator = new HoodieMetadataTableValidator(jsc, config);
    if (useValidatorV2 && uncommittedLogFile != null) {
      HoodieValidationException failure = assertThrows(HoodieValidationException.class, validator::run);
      String partition = FSUtils.getRelativePartitionPath(new StoragePath(basePath), uncommittedLogFile.getParent());
      assertTrue(failure.getMessage().contains("1 of 1 differing file(s) fail validation")
          && failure.getMessage().contains("{DANGLING=1}")
          && failure.getMessage().contains("Partition(s): " + partition), failure.getMessage());
      return;
    }
    assertTrue(validator.run());
    assertFalse(validator.hasValidationFailure());
    assertTrue(validator.getThrowables().isEmpty());
  }

  /**
   * A stale metadata table missing the newest log file must fail validation under both validators:
   * v1's latest-file-slice comparison sees a log file storage has and the metadata table does not,
   * and so does v2's FS-MDT comparison.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void missingLogFileFailsValidation(boolean useValidatorV2) throws Exception {
    FileSystem fs = HadoopFSUtils.getFs(tempDir.toString(), new Configuration(false));

    Map<String, String> writeOptions = new HashMap<>();
    writeOptions.put(DataSourceWriteOptions.TABLE_NAME().key(), "test_table");
    writeOptions.put("hoodie.table.name", "test_table");
    writeOptions.put(DataSourceWriteOptions.TABLE_TYPE().key(), "MERGE_ON_READ");
    writeOptions.put(DataSourceWriteOptions.RECORDKEY_FIELD().key(), "_row_key");
    writeOptions.put(HoodieTableConfig.ORDERING_FIELDS.key(), "timestamp");
    writeOptions.put(DataSourceWriteOptions.PARTITIONPATH_FIELD().key(), "partition_path");

    Dataset<Row> inserts = makeInsertDf("000", 5).cache();
    inserts.write().format("hudi").options(writeOptions)
        .option(DataSourceWriteOptions.OPERATION().key(), WriteOperationType.BULK_INSERT.value())
        .option(HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_ENABLE_PROP.key(), "true")
        .option(HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_MIN_FILE_GROUP_COUNT_PROP.key(), "1")
        .option(HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_MAX_FILE_GROUP_COUNT_PROP.key(), "1")
        .mode(SaveMode.Overwrite)
        .save(basePath);
    inserts.unpersist(true);

    // copy the metadata dir to a separate dir before update and then replace the proper table with this out of date version
    String metadataPath = basePath + "/.hoodie/metadata";
    String backupDir = tempDir.resolve("backup").toString();
    copy(fs, new Path(metadataPath), fs, new Path(backupDir), false, fs.getConf());

    Dataset<Row> updates = makeUpdateDf("001", 5).cache();
    updates.write().format("hudi").options(writeOptions)
        .option(DataSourceWriteOptions.OPERATION().key(), WriteOperationType.UPSERT.value())
        .option(HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_ENABLE_PROP.key(), "true")
        .option(HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_MIN_FILE_GROUP_COUNT_PROP.key(), "1")
        .option(HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_MAX_FILE_GROUP_COUNT_PROP.key(), "1")
        .mode(SaveMode.Append)
        .save(basePath);
    updates.unpersist(true);

    // clear MDT and replace with old copy
    fs.delete(new Path(metadataPath), true);
    copy(fs, new Path(backupDir), fs, new Path(metadataPath), true, fs.getConf());

    // validate MDT is out of date
    HoodieMetadataTableValidator.Config config = new HoodieMetadataTableValidator.Config();
    config.basePath = "file:" + basePath;
    config.validateLatestFileSlices = true;
    config.validateAllFileGroups = !useValidatorV2;
    config.ignoreFailed = true;
    config.useValidatorV2 = useValidatorV2;
    HoodieMetadataTableValidator validator = new HoodieMetadataTableValidator(jsc, config);
    assertFalse(validator.run());
    assertTrue(validator.hasValidationFailure());
    assertFalse(validator.getThrowables().isEmpty());
  }

  /**
   * The mirror of {@link #missingLogFileFailsValidation}: there the metadata table is stale and
   * missing a file the file system has; here the metadata table reports a log file that is no
   * longer on storage. Both validators must fail on it, and both must pass again once the file is
   * restored — a validator that only detects one direction of divergence is half a validator.
   *
   * <p>Only the latest-file-slice half of {@code testAdditionalFilesInMetadata} is exercised
   * against both: the rest of that test drives --validate-all-file-groups and
   * --validate-last-n-file-slices, which v2 does not implement and rejects in its config
   * validation.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void logFileMissingFromStorageFailsValidation(boolean useValidatorV2) throws Exception {
    Map<String, String> writeOptions = new HashMap<>();
    writeOptions.put(DataSourceWriteOptions.TABLE_NAME().key(), "test_table");
    writeOptions.put("hoodie.table.name", "test_table");
    writeOptions.put(DataSourceWriteOptions.TABLE_TYPE().key(), "MERGE_ON_READ");
    writeOptions.put(DataSourceWriteOptions.RECORDKEY_FIELD().key(), "_row_key");
    writeOptions.put(HoodieTableConfig.ORDERING_FIELDS.key(), "timestamp");
    writeOptions.put(HoodieCompactionConfig.INLINE_COMPACT_NUM_DELTA_COMMITS.key(), "2");

    Dataset<Row> inserts = makeInsertDf("000", 10).cache();
    inserts.write().format("hudi").options(writeOptions).mode(SaveMode.Overwrite).save(basePath);
    for (int i = 0; i < 6; i++) {
      inserts.write().format("hudi").options(writeOptions).mode(SaveMode.Append).save(basePath);
    }
    inserts.unpersist(true);

    HoodieSparkEngineContext engineContext = new HoodieSparkEngineContext(jsc);
    HoodieTableMetaClient localMetaClient = HoodieTableMetaClient.builder()
        .setBasePath(basePath).setConf(engineContext.getStorageConf()).build();

    java.nio.file.Path quarantineNioPath = tempDir.resolve("missing_log_file_quarantine");
    java.nio.file.Files.createDirectories(quarantineNioPath);
    Path quarantinePath = new Path(quarantineNioPath.toAbsolutePath().toString());

    // Take a log file out of the latest file slice: the metadata table still reports it.
    HoodieTableFileSystemView fsView = HoodieTableFileSystemView.fileListingBasedFileSystemView(
        context, localMetaClient,
        localMetaClient.getActiveTimeline().filterCompletedAndCompactionInstants(), false);
    FileSlice latestFileSlice = fsView.getLatestFileSlices(StringUtils.EMPTY_STRING)
        .filter(fileSlice -> fileSlice.getLogFiles().count() > 0)
        .collect(Collectors.toList()).get(0);
    HoodieLogFile latestLogFile = latestFileSlice.getLogFiles().collect(Collectors.toList()).get(0);
    Path logFilePath = new Path(latestLogFile.getPath().toString());
    FileSystem fs = HadoopFSUtils.getFs(logFilePath, new Configuration(false));
    fs.moveFromLocalFile(logFilePath, quarantinePath);

    HoodieMetadataTableValidator.Config config = new HoodieMetadataTableValidator.Config();
    config.basePath = "file:" + basePath;
    config.validateLatestFileSlices = true;
    config.ignoreFailed = true;
    config.useValidatorV2 = useValidatorV2;
    HoodieMetadataTableValidator validator = new HoodieMetadataTableValidator(jsc, config);
    assertFalse(validator.run(), "Validation must fail while a reported log file is absent");
    assertTrue(validator.hasValidationFailure());
    assertFalse(validator.getThrowables().isEmpty());
    assertTrue(validator.getThrowables().get(0) instanceof HoodieValidationException);

    // Restore it and the same configuration must pass, so the failure above is attributable to
    // the missing file and not to the fixture.
    fs.moveFromLocalFile(new Path(quarantinePath + "/" + latestLogFile.getFileName()),
        new Path(basePath));
    validator = new HoodieMetadataTableValidator(jsc, config);
    assertTrue(validator.run(), "Validation must pass once the log file is restored");
    assertFalse(validator.hasValidationFailure());
  }

  @Test
  public void testSecondaryIndexValidation() throws Exception {
    SparkRDDValidationUtils.withRDDPersistenceValidation(sparkSession, () -> {
      // To overwrite the table properties created during test setup
      storage.deleteDirectory(metaClient.getBasePath());

      sparkSession.sql("set hoodie.write.lock.provider = org.apache.hudi.client.transaction.lock.InProcessLockProvider");
      sparkSession.sql(
          "create table tbl ("
              + "ts bigint, "
              + "record_key_col string, "
              + "not_record_key_col string, "
              + "partition_key_col string "
              + ") using hudi "
              + "options ("
              + "primaryKey = 'record_key_col', "
              + "type = 'mor', "
              + "hoodie.metadata.enable = 'true', "
              + "hoodie.metadata.record.index.enable = 'true', "
              + "hoodie.datasource.write.recordkey.field = 'record_key_col', "
              + "hoodie.enable.data.skipping = 'true', "
              + "hoodie.table.ordering.fields = 'ts', "
              + "hoodie.datasource.write.payload.class = 'org.apache.hudi.common.model.OverwriteWithLatestAvroPayload'"
              + ") "
              + "partitioned by(partition_key_col) "
              + "location '" + basePath + "'");

      Dataset<Row> rows = getRowDataset(1, "row1", "abc", "p1");
      rows.write().mode(SaveMode.Append).save(basePath);
      rows = getRowDataset(2, "row2", "ghi", "p2");
      rows.write().mode(SaveMode.Append).save(basePath);
      rows = getRowDataset(3, "row3", "def", "p2");
      rows.write().format("hudi").mode(SaveMode.Append).save(basePath);

      // create secondary index
      sparkSession.sql("create index idx_not_record_key_col on tbl (not_record_key_col)");
      validateSecondaryIndex();

      // updating record `not_record_key_col` column from `abc` to `cde`
      rows = getRowDataset(1, "row1", "cde", "p1");
      rows.write().format("hudi")
          .option("hoodie.metadata.enable", "true")
          .option("hoodie.metadata.record.index.enable", "true")
          .option("hoodie.metadata.index.column.stats.enable", "false")
          .mode(SaveMode.Append)
          .save(basePath);

      // validate MDT partition stats
      validateSecondaryIndex();

      sparkSession.sql("set hoodie.write.lock.provider=");
    });
  }

  @Test
  public void testGetFSSecondaryKeyToRecordKeys() throws Exception {
    SparkRDDValidationUtils.withRDDPersistenceValidation(sparkSession, () -> {
      // To overwrite the table properties created during test setup
      storage.deleteDirectory(metaClient.getBasePath());

      sparkSession.sql(
          "create table tbl ("
              + "ts bigint, "
              + "record_key_col string, "
              + "not_record_key_col string, "
              + "partition_key_col string "
              + ") using hudi "
              + "options ("
              + "primaryKey = 'record_key_col', "
              + "type = 'mor', "
              + "hoodie.metadata.enable = 'true', "
              + "hoodie.metadata.record.index.enable = 'true', "
              + "hoodie.datasource.write.recordkey.field = 'record_key_col', "
              + "hoodie.enable.data.skipping = 'true', "
              + "hoodie.table.ordering.fields = 'ts'"
              + ") "
              + "partitioned by(partition_key_col) "
              + "location '" + basePath + "'");

      Dataset<Row> rows = getRowDataset(1, "row1", "abc", "p1");
      rows.write().format("hudi").mode(SaveMode.Append).save(basePath);
      rows = getRowDataset(2, "row2", "cde", "p2");
      rows.write().format("hudi").mode(SaveMode.Append).save(basePath);
      rows = getRowDataset(3, "row3", "def", "p2");
      rows.write().format("hudi").mode(SaveMode.Append).save(basePath);

      HoodieMetadataTableValidator.Config config = new HoodieMetadataTableValidator.Config();
      config.basePath = "file:" + basePath;
      config.validateLatestFileSlices = true;
      config.validateAllFileGroups = true;
      config.ignoreFailed = true;
      HoodieMetadataTableValidator validator = new HoodieMetadataTableValidator(jsc, config);
      metaClient = HoodieTableMetaClient.reload(metaClient);

      // Validate getFSSecondaryKeyToRecordKeys API
      int i = 1;
      for (String secKey : new String[]{"abc", "cde", "def"}) {
        // There is one to one mapping between record key and secondary key
        String recKey = "row" + i++;
        Set<String> recKeys = validator.getFSSecondaryKeyToRecordKeys(new HoodieSparkEngineContext(jsc, sqlContext), basePath,
                metaClient.getActiveTimeline().lastInstant().get().requestedTime(), "not_record_key_col", Collections.singletonList(secKey))
            .get(secKey);
        assertEquals(Collections.singleton(recKey), recKeys);
      }
    });
  }

  private Dataset<Row> getRowDataset(Object... rowValues) {
    List<Row> values = Collections.singletonList(RowFactory.create(rowValues));
    Dataset<Row> rows = sparkSession.createDataFrame(values, new StructType()
        .add(new StructField("ts", IntegerType, true, Metadata.empty()))
        .add(new StructField("record_key_col", StringType, true, Metadata.empty()))
        .add(new StructField("not_record_key_col", StringType, true, Metadata.empty()))
        .add(new StructField("partition_key_col", StringType, true, Metadata.empty()))
    );
    return rows;
  }

  @ParameterizedTest
  @ValueSource(strings = {"MERGE_ON_READ", "COPY_ON_WRITE"})
  public void testColumnStatsValidation(String tableType) {
    Map<String, String> writeOptions = new HashMap<>();
    writeOptions.put(DataSourceWriteOptions.TABLE_NAME().key(), "test_table");
    writeOptions.put("hoodie.table.name", "test_table");
    writeOptions.put(DataSourceWriteOptions.TABLE_TYPE().key(), tableType);
    writeOptions.put(DataSourceWriteOptions.RECORDKEY_FIELD().key(), "_row_key");
    writeOptions.put(HoodieTableConfig.ORDERING_FIELDS.key(), "timestamp");
    writeOptions.put(DataSourceWriteOptions.PARTITIONPATH_FIELD().key(), "partition_path");
    writeOptions.put(HoodieMetadataConfig.ENABLE_METADATA_INDEX_COLUMN_STATS.key(), "true");

    Dataset<Row> inserts = makeInsertDf("000", 5);
    inserts.write().format("hudi").options(writeOptions)
        .option(DataSourceWriteOptions.OPERATION().key(), WriteOperationType.BULK_INSERT.value())
        .mode(SaveMode.Overwrite)
        .save(basePath);
    // validate MDT column stats
    validateColumnStats();

    Dataset<Row> updates = makeUpdateDf("001", 5);
    updates.write().format("hudi").options(writeOptions)
        .option(DataSourceWriteOptions.OPERATION().key(), WriteOperationType.UPSERT.value())
        .mode(SaveMode.Append)
        .save(basePath);

    // validate MDT column stats
    validateColumnStats();
  }

  @ParameterizedTest
  @ValueSource(strings = {"MERGE_ON_READ", "COPY_ON_WRITE"})
  public void testPartitionStatsValidation(String tableType) throws Exception {
    SparkRDDValidationUtils.withRDDPersistenceValidation(sparkSession, () -> {
      // TODO: Add validation for compaction and clustering cases
      Map<String, String> writeOptions = new HashMap<>();
      writeOptions.put(DataSourceWriteOptions.TABLE_NAME().key(), "test_table");
      writeOptions.put("hoodie.table.name", "test_table");
      writeOptions.put(DataSourceWriteOptions.TABLE_TYPE().key(), tableType);
      writeOptions.put(DataSourceWriteOptions.RECORDKEY_FIELD().key(), "_row_key");
      writeOptions.put(HoodieTableConfig.ORDERING_FIELDS.key(), "timestamp");
      writeOptions.put(DataSourceWriteOptions.PARTITIONPATH_FIELD().key(), "partition_path");
      writeOptions.put(HoodieMetadataConfig.ENABLE_METADATA_INDEX_COLUMN_STATS.key(), "true");

      Dataset<Row> inserts = makeInsertDf("000", 5);
      inserts.write().format("hudi").options(writeOptions)
          .option(DataSourceWriteOptions.OPERATION().key(), WriteOperationType.BULK_INSERT.value())
          .mode(SaveMode.Overwrite)
          .save(basePath);
      // validate MDT partition stats
      validatePartitionStats();

      Dataset<Row> updates = makeUpdateDf("001", 5);
      updates.write().format("hudi").options(writeOptions)
          .option(DataSourceWriteOptions.OPERATION().key(), WriteOperationType.UPSERT.value())
          .mode(SaveMode.Append)
          .save(basePath);

      // validate MDT partition stats
      validatePartitionStats();
    });
  }

  private void validateColumnStats() {
    HoodieMetadataTableValidator.Config config = new HoodieMetadataTableValidator.Config();
    config.basePath = basePath;
    config.validateLatestFileSlices = false;
    config.validateAllFileGroups = false;
    config.validateAllColumnStats = true;
    HoodieMetadataTableValidator validator = new HoodieMetadataTableValidator(jsc, config);
    assertTrue(validator.run());
    assertFalse(validator.hasValidationFailure());
    assertTrue(validator.getThrowables().isEmpty());
  }

  private void validatePartitionStats() {
    HoodieMetadataTableValidator.Config config = new HoodieMetadataTableValidator.Config();
    config.basePath = basePath;
    config.validateLatestFileSlices = false;
    config.validateAllFileGroups = false;
    config.validatePartitionStats = true;
    HoodieMetadataTableValidator validator = new HoodieMetadataTableValidator(jsc, config);
    assertTrue(validator.run());
    assertFalse(validator.hasValidationFailure());
    assertTrue(validator.getThrowables().isEmpty());
  }

  private void validateSecondaryIndex() {
    HoodieMetadataTableValidator.Config config = new HoodieMetadataTableValidator.Config();
    config.basePath = basePath;
    config.validateLatestFileSlices = false;
    config.validateAllFileGroups = false;
    config.validateSecondaryIndex = true;
    HoodieMetadataTableValidator validator = new HoodieMetadataTableValidator(jsc, config);
    assertTrue(validator.run());
    assertFalse(validator.hasValidationFailure());
    assertTrue(validator.getThrowables().isEmpty());
  }

  @Test
  void testAdditionalEmptyPartitionInFileSystem() throws IOException {
    String partition1 = "PARTITION1";
    String partition2 = "PARTITION2";
    // create a new partition which exists only in FS based listing. mimicing a scenario where new partition was added by a commit which failed eventually.
    // so empty dir exists w/o any valid data. In this case, FS based listing will list this additional partiton, while MDT may not list it.
    String partition3 = "PARTITION3";

    HoodieMetadataTableValidator.Config config = new HoodieMetadataTableValidator.Config();
    config.basePath = basePath;
    config.validateLatestFileSlices = true;
    config.validateAllFileGroups = true;
    MockHoodieMetadataTableValidator validator = new MockHoodieMetadataTableValidator(jsc, config);
    HoodieSparkEngineContext engineContext = new HoodieSparkEngineContext(jsc);
    HoodieTableMetaClient metaClient = mock(HoodieTableMetaClient.class);
    HoodieStorage storage = mock(HoodieStorage.class);
    when(metaClient.getStorage()).thenReturn(storage);
    when(storage.exists(new StoragePath(basePath + "/" + partition1))).thenReturn(true);
    when(storage.exists(new StoragePath(basePath + "/" + partition2))).thenReturn(true);
    // mock partitions 1-3 to have at least one file
    mockPartitionWithFiles(Arrays.asList(partition1, partition2), storage);
    // mock that partition4 only has the partition marker file
    StoragePathInfo storagePathInfo = mock(StoragePathInfo.class);
    when(storagePathInfo.isFile()).thenReturn(true);
    when(storagePathInfo.getPath()).thenReturn(new StoragePath(basePath, partition3 + "/.hoodie_partition_metadata"));
    when(storage.listFiles(new StoragePath(basePath, partition3))).thenReturn(Collections.singletonList(storagePathInfo));

    // mock list of partitions to return
    // - FS listing to have one additonal partition which is empty.
    List<String> mdtPartitions = Arrays.asList(partition1, partition2);
    validator.setMetadataPartitionsToReturn(mdtPartitions);
    List<String> fsPartitions = Arrays.asList(partition1, partition2, partition3);
    validator.setFsPartitionsToReturn(fsPartitions);

    // mock completed timeline.
    HoodieTimeline commitsTimeline = mock(HoodieTimeline.class);
    HoodieTimeline completedTimeline = mock(HoodieTimeline.class);
    when(metaClient.getCommitsTimeline()).thenReturn(commitsTimeline);
    when(commitsTimeline.filterCompletedInstants()).thenReturn(completedTimeline);

    // validate that all 3 partitions are returned
    assertEquals(mdtPartitions, validator.validatePartitions(engineContext, new StoragePath(basePath), metaClient));
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testAdditionalPartitionsinMDT(boolean testFailureCase) throws IOException, InterruptedException {
    Map<String, String> writeOptions = new HashMap<>();
    writeOptions.put(DataSourceWriteOptions.TABLE_NAME().key(), "test_table");
    writeOptions.put(DataSourceWriteOptions.TABLE_TYPE().key(), "MERGE_ON_READ");
    writeOptions.put(DataSourceWriteOptions.RECORDKEY_FIELD().key(), "_row_key");
    writeOptions.put(HoodieTableConfig.ORDERING_FIELDS.key(), "timestamp");
    writeOptions.put(DataSourceWriteOptions.PARTITIONPATH_FIELD().key(), "partition_path");

    // constructor of HoodieMetadataValidator instantiates HoodieTableMetaClient. hence creating an actual table. but rest of tests is mocked.
    Dataset<Row> inserts = makeInsertDf("000", 5).cache();
    inserts.write().format("hudi").options(writeOptions)
        .option(DataSourceWriteOptions.OPERATION().key(), WriteOperationType.BULK_INSERT.value())
        .mode(SaveMode.Overwrite)
        .save(basePath);
    inserts.unpersist(true);

    String partition1 = "PARTITION1";
    String partition2 = "PARTITION2";
    String partition3 = "PARTITION3";

    HoodieMetadataTableValidator.Config config = new HoodieMetadataTableValidator.Config();
    config.basePath = basePath;
    config.validateLatestFileSlices = true;
    config.validateAllFileGroups = true;
    MockHoodieMetadataTableValidator validator = new MockHoodieMetadataTableValidator(jsc, config);
    HoodieSparkEngineContext engineContext = new HoodieSparkEngineContext(jsc);
    HoodieTableMetaClient metaClient = mock(HoodieTableMetaClient.class);
    HoodieStorage storage = mock(HoodieHadoopStorage.class);
    when(metaClient.getStorage()).thenReturn(storage);
    when(storage.exists(new StoragePath(basePath + "/" + partition1))).thenReturn(true);
    when(storage.exists(new StoragePath(basePath + "/" + partition2))).thenReturn(true);
    when(storage.exists(new StoragePath(basePath + "/" + partition3))).thenReturn(true);

    // mock list of partitions to return
    // - MDT to have 1 additional partition compared to FS based listing.
    // - FS listing to have one additonal partition which is empty.
    List<String> mdtPartitions = Arrays.asList(partition1, partition2, partition3);
    validator.setMetadataPartitionsToReturn(mdtPartitions);
    List<String> fsPartitions = Arrays.asList(partition1, partition2);
    validator.setFsPartitionsToReturn(fsPartitions);

    // mock completed timeline.
    HoodieTimeline commitsTimeline = mock(HoodieTimeline.class);
    HoodieTimeline completedTimeline = mock(HoodieTimeline.class);
    when(metaClient.getCommitsTimeline()).thenReturn(commitsTimeline);
    when(commitsTimeline.filterCompletedInstants()).thenReturn(completedTimeline);

    TimeGenerator timeGenerator = TimeGenerators
        .getTimeGenerator(HoodieTimeGeneratorConfig.defaultConfig(basePath),
            HadoopFSUtils.getStorageConf(jsc.hadoopConfiguration()));

    StoragePath baseStoragePath = new StoragePath(basePath);

    if (testFailureCase) {
      // 3rd partition which is additional in MDT should have creation time before last instant in timeline.

      String partition3CreationTime = TimelineUtils.generateInstantTime(true, timeGenerator);
      Thread.sleep(100);
      String lastIntantCreationTime = TimelineUtils.generateInstantTime(true, timeGenerator);

      HoodieInstant lastInstant = INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.COMMIT_ACTION, lastIntantCreationTime);
      when(completedTimeline.lastInstant()).thenReturn(Option.of(lastInstant));
      validator.setPartitionCreationTime(Option.of(partition3CreationTime));
      // validate that exception is thrown since MDT has one additional partition.
      assertThrows(HoodieValidationException.class, () -> {
        validator.validatePartitions(engineContext, baseStoragePath, metaClient);
      });
    } else {
      // 3rd partition creation time is > last completed instant
      HoodieInstant lastInstant = INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.COMMIT_ACTION,
          TimelineUtils.generateInstantTime(true, timeGenerator));
      when(completedTimeline.lastInstant()).thenReturn(Option.of(lastInstant));
      Thread.sleep(100);
      validator.setPartitionCreationTime(Option.of(TimelineUtils.generateInstantTime(true, timeGenerator)));

      // validate that all 3 partitions are returned
      assertEquals(mdtPartitions, validator.validatePartitions(engineContext, baseStoragePath, metaClient));
    }
  }

  @ParameterizedTest
  @MethodSource("lastNFileSlicesTestArgs")
  public void testAdditionalFilesInMetadata(Integer lastNFileSlices, boolean ignoreFailed) throws Exception {
    SparkRDDValidationUtils.withRDDPersistenceValidation(sparkSession, () -> {
      Map<String, String> writeOptions = new HashMap<>();
      writeOptions.put(DataSourceWriteOptions.TABLE_NAME().key(), "test_table");
      writeOptions.put(DataSourceWriteOptions.TABLE_TYPE().key(), "MERGE_ON_READ");
      writeOptions.put(DataSourceWriteOptions.RECORDKEY_FIELD().key(), "_row_key");
      writeOptions.put(HoodieTableConfig.ORDERING_FIELDS.key(), "timestamp");
      writeOptions.put(HoodieCompactionConfig.INLINE_COMPACT_NUM_DELTA_COMMITS.key(), "2");

      Dataset<Row> inserts = makeInsertDf("000", 10).cache();
      inserts.write().format("hudi").options(writeOptions)
          .mode(SaveMode.Overwrite)
          .save(basePath);

      for (int i = 0; i < 6; i++) {
        inserts.write().format("hudi").options(writeOptions)
            .mode(SaveMode.Append)
            .save(basePath);
      }
      inserts.unpersist(true);

      HoodieMetadataTableValidator.Config config = new HoodieMetadataTableValidator.Config();
      config.basePath = "file:" + basePath;
      config.validateLatestFileSlices = true;
      config.validateAllFileGroups = true;
      config.ignoreFailed = ignoreFailed;
      HoodieMetadataTableValidator validator = new HoodieMetadataTableValidator(jsc, config);
      HoodieSparkEngineContext engineContext = new HoodieSparkEngineContext(jsc);

      validator.run();
      // assertFalse(validator.hasValidationFailure());
      HoodieTableMetaClient metaClient = HoodieTableMetaClient.builder().setBasePath(basePath).setConf(engineContext.getStorageConf()).build();

      java.nio.file.Path tempFolderNioPath = tempDir.resolve("temp_folder");
      java.nio.file.Files.createDirectories(tempFolderNioPath);
      String tempFolder = tempFolderNioPath.toAbsolutePath().toString();
      Path tempFolderPath = new Path(tempFolder);

      // lets move one of the log files from latest file slice to the temp dir. so validation w/ latest file slice should fail.
      HoodieTableFileSystemView fsView = HoodieTableFileSystemView.fileListingBasedFileSystemView(context, metaClient, metaClient.getActiveTimeline().filterCompletedAndCompactionInstants(), false);
      FileSlice latestFileSlice = fsView.getLatestFileSlices(StringUtils.EMPTY_STRING).filter(fileSlice -> {
        return fileSlice.getLogFiles().count() > 0;
      }).collect(Collectors.toList()).get(0);
      HoodieLogFile latestLogFile = latestFileSlice.getLogFiles().collect(Collectors.toList()).get(0);
      FileSystem fs = HadoopFSUtils.getFs(new Path(latestLogFile.getPath().toString()), new Configuration(false));
      fs.moveFromLocalFile(new Path(latestLogFile.getPath().toString()), tempFolderPath);

      config = new HoodieMetadataTableValidator.Config();
      config.basePath = "file:" + basePath;
      config.validateLatestFileSlices = true;
      config.ignoreFailed = ignoreFailed;

      HoodieMetadataTableValidator localValidator = new HoodieMetadataTableValidator(jsc, config);
      if (ignoreFailed) {
        localValidator.run();
        assertTrue(localValidator.hasValidationFailure());
        assertTrue(localValidator.getThrowables().get(0) instanceof HoodieValidationException);
      } else {
        assertThrows(HoodieValidationException.class, localValidator::run);
      }

      // lets move back the log file and validate validation suceeds.
      fs.moveFromLocalFile(new Path(tempFolderPath + "/" + latestLogFile.getFileName()), new Path(basePath));
      config = new HoodieMetadataTableValidator.Config();
      config.basePath = "file:" + basePath;
      config.validateLatestFileSlices = true;
      config.ignoreFailed = ignoreFailed;

      localValidator = new HoodieMetadataTableValidator(jsc, config);
      localValidator.run();
      // no exception should be thrown

      // let's delete one of the log files from 1st commit and so FS based listing and MDT based listing diverges when all file slices are validated.
      fsView = HoodieTableFileSystemView.fileListingBasedFileSystemView(context, metaClient, metaClient.getActiveTimeline().filterCompletedAndCompactionInstants(), false);
      HoodieFileGroup fileGroup = fsView.getAllFileGroups(StringUtils.EMPTY_STRING).collect(Collectors.toList()).get(0);
      List<FileSlice> allFileSlices = fileGroup.getAllFileSlices().collect(Collectors.toList());
      FileSlice earliestFileSlice = allFileSlices.get(allFileSlices.size() - 1);
      HoodieLogFile earliestLogFile = earliestFileSlice.getLogFiles().collect(Collectors.toList()).get(0);
      fs.delete(new Path(earliestLogFile.getPath().toString()));

      config = new HoodieMetadataTableValidator.Config();
      config.basePath = "file:" + basePath;
      config.validateLatestFileSlices = true;
      config.validateAllFileGroups = true;
      config.ignoreFailed = ignoreFailed;
      HoodieMetadataTableValidator.Config finalConfig = config;
      localValidator = new HoodieMetadataTableValidator(jsc, finalConfig);
      if (ignoreFailed) {
        localValidator.run();
        assertTrue(localValidator.hasValidationFailure());
        assertTrue(localValidator.getThrowables().get(0) instanceof HoodieValidationException);
      } else {
        assertThrows(HoodieValidationException.class, localValidator::run);
      }

      // lets set lastN file slices to argument value and so validation should succeed. (bcoz, there will be mis-match only on first file slice)
      config = new HoodieMetadataTableValidator.Config();
      config.basePath = "file:" + basePath;
      config.validateLatestFileSlices = true;
      config.validateAllFileGroups = true;
      if (lastNFileSlices != -1) {
        config.validateLastNFileSlices = lastNFileSlices;
      }
      config.ignoreFailed = ignoreFailed;
      validator = new HoodieMetadataTableValidator(jsc, config);
      if (lastNFileSlices != -1 && lastNFileSlices < 4) {
        validator.run();
        assertFalse(validator.hasValidationFailure());
      } else {
        if (ignoreFailed) {
          validator.run();
          assertTrue(validator.hasValidationFailure());
          assertTrue(validator.getThrowables().get(0) instanceof HoodieValidationException);
        } else {
          assertThrows(HoodieValidationException.class, validator::run);
        }
      }
    });
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testAdditionalPartitionsinMdtEndToEnd(boolean ignoreFailed) throws Exception {
    SparkRDDValidationUtils.withRDDPersistenceValidation(sparkSession, () -> {
      Map<String, String> writeOptions = new HashMap<>();
      writeOptions.put(DataSourceWriteOptions.TABLE_NAME().key(), "test_table");
      writeOptions.put("hoodie.table.name", "test_table");
      writeOptions.put(DataSourceWriteOptions.TABLE_TYPE().key(), "MERGE_ON_READ");
      writeOptions.put(DataSourceWriteOptions.RECORDKEY_FIELD().key(), "_row_key");
      writeOptions.put(HoodieTableConfig.ORDERING_FIELDS.key(), "timestamp");
      writeOptions.put(DataSourceWriteOptions.PARTITIONPATH_FIELD().key(),"partition_path");
      writeOptions.put(HoodieCompactionConfig.INLINE_COMPACT_NUM_DELTA_COMMITS.key(), "2");

      Dataset<Row> inserts = makeInsertDf("000", 100).cache();
      inserts.write().format("hudi").options(writeOptions)
          .mode(SaveMode.Overwrite)
          .save(basePath);

      for (int i = 0; i < 6; i++) {
        inserts.write().format("hudi").options(writeOptions)
            .mode(SaveMode.Append)
            .save(basePath);
      }
      inserts.unpersist(true);

      HoodieMetadataTableValidator.Config config = new HoodieMetadataTableValidator.Config();
      config.basePath = "file:" + basePath;
      config.validateLatestFileSlices = true;
      config.validateAllFileGroups = true;
      config.ignoreFailed = ignoreFailed;
      HoodieMetadataTableValidator validator = new HoodieMetadataTableValidator(jsc, config);
      HoodieSparkEngineContext engineContext = new HoodieSparkEngineContext(jsc);

      validator.run();
      assertFalse(validator.hasValidationFailure());

      // let's delete one of the partitions, so validation fails
      FileSystem fs = HadoopFSUtils.getFs(basePath, new Configuration(false));
      fs.delete(new Path(basePath + "/" + HoodieTestDataGenerator.DEFAULT_SECOND_PARTITION_PATH));

      config = new HoodieMetadataTableValidator.Config();
      config.basePath = "file:" + basePath;
      config.validateLatestFileSlices = true;
      config.ignoreFailed = ignoreFailed;

      HoodieMetadataTableValidator localValidator = new HoodieMetadataTableValidator(jsc, config);
      if (ignoreFailed) {
        localValidator.run();
        assertTrue(localValidator.hasValidationFailure());
        assertTrue(localValidator.getThrowables().get(0) instanceof HoodieValidationException);
      } else {
        assertThrows(HoodieValidationException.class, localValidator::run);
      }
    });
  }

  @Test
  void testHasCommittedLogFiles() throws Exception, InterruptedException {
    HoodieTableMetaClient metaClient = mock(HoodieTableMetaClient.class);
    when(metaClient.getBasePath()).thenReturn(new StoragePath(tempDir.toString()));
    HoodieMetadataTableValidator.Config config = new HoodieMetadataTableValidator.Config();
    config.basePath = basePath;
    config.validateLatestFileSlices = true;
    config.validateAllFileGroups = true;
    TimeGenerator timeGenerator = TimeGenerators
        .getTimeGenerator(HoodieTimeGeneratorConfig.defaultConfig(basePath),
            HadoopFSUtils.getStorageConf(jsc.hadoopConfiguration()));
    MockHoodieMetadataTableValidator validator = new MockHoodieMetadataTableValidator(jsc, config);
    Map<String, Set<String>> committedFilesMap = new HashMap<>();
    String baseInstantTime = TimelineUtils.generateInstantTime(true, timeGenerator);
    String logInstantTime = TimelineUtils.generateInstantTime(true, timeGenerator);
    String newInstantTime = TimelineUtils.generateInstantTime(true, timeGenerator);

    // Empty log file set
    assertEquals(Pair.of(false, ""), validator.hasCommittedLogFiles(
        storage, Collections.emptySet(), metaClient, committedFilesMap));
    // Empty log file
    HoodieLogFile logFile = new HoodieLogFile(new StoragePath(
        tempDir.toString(),
        FSUtils.makeInlineLogFileName(
            UUID.randomUUID().toString(), HoodieLogFile.DELTA_EXTENSION, logInstantTime, 1, "1-0-1")));
    storage.create(logFile.getPath()).close();
    prepareTimelineAndValidate(metaClient, validator, Collections.emptyList(),
        logFile, committedFilesMap, Pair.of(false, ""));

    // Log file with command log block
    logFile = prepareLogFile(
        UUID.randomUUID().toString(), baseInstantTime, logInstantTime, false);
    prepareTimelineAndValidate(metaClient, validator, Collections.emptyList(),
        logFile, committedFilesMap, Pair.of(false, ""));

    // Log file with data log block
    logFile = prepareLogFile(
        UUID.randomUUID().toString(), baseInstantTime, logInstantTime, true);
    // Log block created by completed delta commit in active timeline
    committedFilesMap.put(logInstantTime, Collections.emptySet());
    prepareTimelineAndValidate(metaClient, validator,
        Collections.singletonList(INSTANT_GENERATOR.createNewInstant(
            HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, logInstantTime)),
        logFile, committedFilesMap, Pair.of(false, ""));

    // Log block created by completed delta commit but not included in the commit metadata
    committedFilesMap.put(logInstantTime,
        new HashSet<>(Collections.singletonList(logFile.getPath().getName())));
    prepareTimelineAndValidate(metaClient, validator,
        Collections.singletonList(INSTANT_GENERATOR.createNewInstant(
            HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, logInstantTime)),
        logFile, committedFilesMap,
        Pair.of(true,
            String.format("Log file is committed in an instant in active timeline: instantTime=%s %s",
                logInstantTime, logFile.getPath().toString())));
    committedFilesMap.clear();

    // Log block created by completed delta commit before active timeline starts
    prepareTimelineAndValidate(metaClient, validator,
        Collections.singletonList(INSTANT_GENERATOR.createNewInstant(
            HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, newInstantTime)),
        logFile, committedFilesMap,
        Pair.of(true,
            String.format("Log file is committed in an instant in archived timeline: instantTime=%s %s",
                logInstantTime, logFile.getPath().toString())));

    // Log block created by inflight delta commit in active timeline
    prepareTimelineAndValidate(metaClient, validator,
        Collections.singletonList(INSTANT_GENERATOR.createNewInstant(
            HoodieInstant.State.INFLIGHT, HoodieTimeline.DELTA_COMMIT_ACTION, logInstantTime)),
        logFile, committedFilesMap, Pair.of(false, ""));

    // Log block created by a delta commit not in active timeline
    prepareTimelineAndValidate(metaClient, validator,
        Collections.singletonList(INSTANT_GENERATOR.createNewInstant(
            HoodieInstant.State.INFLIGHT, HoodieTimeline.DELTA_COMMIT_ACTION, baseInstantTime)),
        logFile, committedFilesMap, Pair.of(false, ""));
  }

  private void prepareTimelineAndValidate(HoodieTableMetaClient metaClient,
                                          MockHoodieMetadataTableValidator validator,
                                          List<HoodieInstant> instantList,
                                          HoodieLogFile logFile,
                                          Map<String, Set<String>> committedFilesMap,
                                          Pair<Boolean, String> expected) {
    HoodieTimeline timeline = new ActiveTimelineV2();
    timeline.setInstants(instantList);
    when(metaClient.getCommitsTimeline()).thenReturn(timeline);
    when(metaClient.getStorage()).thenReturn(storage);
    assertEquals(expected,
        validator.hasCommittedLogFiles(
            storage, new HashSet<>(Collections.singletonList(logFile.getPath().toString())),
            metaClient, committedFilesMap));
  }

  private HoodieLogFile prepareLogFile(String fileId,
                                       String baseInstantTime,
                                       String instantTime,
                                       boolean writeDataBlock) throws IOException, InterruptedException {
    try (HoodieLogFormat.Writer writer = HoodieLogFormatWriter.builder()
        .withParentPath(new StoragePath(tempDir.toString()))
        .withFileExtension(HoodieLogFile.DELTA_EXTENSION)
        .withLogFileId(fileId)
        .withInstantTime(instantTime)
        .withStorage(storage)
        .withSizeThreshold(Long.MAX_VALUE).build()) {
      Map<HoodieLogBlock.HeaderMetadataType, String> header =
          new EnumMap<>(HoodieLogBlock.HeaderMetadataType.class);
      if (writeDataBlock) {
        header.put(HoodieLogBlock.HeaderMetadataType.INSTANT_TIME, instantTime);
        header.put(HoodieLogBlock.HeaderMetadataType.SCHEMA, getSimpleSchema().toString());
        writer.appendBlock(new HoodieAvroDataBlock(
            Collections.emptyList(), header, HoodieRecord.RECORD_KEY_METADATA_FIELD));
      } else {
        header.put(HoodieLogBlock.HeaderMetadataType.INSTANT_TIME, instantTime);
        header.put(HoodieLogBlock.HeaderMetadataType.TARGET_INSTANT_TIME, baseInstantTime);
        header.put(HoodieLogBlock.HeaderMetadataType.COMMAND_BLOCK_TYPE,
            String.valueOf(HoodieCommandBlock.HoodieCommandBlockTypeEnum.ROLLBACK_BLOCK.ordinal()));
        writer.appendBlock(new HoodieCommandBlock(header));
      }
      return writer.getLogFile();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testValidate(boolean oversizeList) {
    HoodieMetadataTableValidator.Config config = new HoodieMetadataTableValidator.Config();
    config.basePath = basePath;
    config.validateLatestFileSlices = true;
    config.validateAllFileGroups = true;
    MockHoodieMetadataTableValidator validator = new MockHoodieMetadataTableValidator(jsc, config);
    int listSize = oversizeList ? 5000 : 100;
    String partition = "partition10";
    String label = "metadata item";

    // Base file list
    Pair<List<HoodieBaseFile>, List<HoodieBaseFile>> filelistPair = generateTwoEqualBaseFileList(listSize);
    runValidateAndVerify(
        validator, oversizeList, partition, label, filelistPair.getLeft(), filelistPair.getRight(),
        generateRandomBaseFile().getLeft());

    // Column stats list
    Pair<List<HoodieColumnRangeMetadata<Comparable>>, List<HoodieColumnRangeMetadata<Comparable>>> statsListPair =
        generateTwoEqualColumnStatsList(listSize);
    runValidateAndVerify(
        validator, oversizeList, partition, label, statsListPair.getLeft(), statsListPair.getRight(),
        generateRandomColumnStats().getLeft());
  }

  private <T> void runValidateAndVerify(HoodieMetadataTableValidator validator,
                                        boolean oversizeList, String partition, String label,
                                        List<T> listMdt, List<T> listFs, T newItem) {
    assertEquals(
        oversizeList,
        toStringWithThreshold(listMdt, Integer.MAX_VALUE).length() > logDetailMaxLength);
    assertEquals(
        oversizeList,
        toStringWithThreshold(listFs, Integer.MAX_VALUE).length() > logDetailMaxLength);
    // Equal case
    assertDoesNotThrow(() ->
        validator.validate(listMdt, listFs, partition, label));
    // Size mismatch
    listFs.add(newItem);
    Exception exception = assertThrows(
        HoodieValidationException.class,
        () -> validator.validate(listMdt, listFs, partition, label));
    assertEquals(
        String.format(
            "Validation of %s for partition %s failed for table: %s. "
                + "Number of %s based on the file system does not match that based on "
                + "the metadata table. File system-based listing (%s): %s; "
                + "MDT-based listing (%s): %s.",
            label, partition, basePath, label, listFs.size(),
            toStringWithThreshold(listFs, logDetailMaxLength),
            listMdt.size(), toStringWithThreshold(listMdt, logDetailMaxLength)),
        exception.getMessage());
    listFs.remove(listFs.size() - 1);
    // Item mismatch
    int i = 35;
    listFs.set(i, newItem);
    exception = assertThrows(
        HoodieValidationException.class,
        () -> validator.validate(listMdt, listFs, partition, label));
    assertEquals(
        String.format(
            "Validation of %s for partition %s failed for table: %s. "
                + "%s mismatch. File slice from file system-based listing: %s; "
                + "File slice from MDT-based listing: %s.",
            label, partition, basePath, label, listFs.get(i), listMdt.get(i)),
        exception.getMessage());
  }

  @Test
  void testValidateFileSlicesWithInstantInRollback() throws IOException {
    HoodieMetadataTableValidator.Config config = new HoodieMetadataTableValidator.Config();
    config.basePath = basePath;
    config.validateLatestFileSlices = true;
    config.validateAllFileGroups = true;
    MockHoodieMetadataTableValidator validator = new MockHoodieMetadataTableValidator(jsc, config);
    String partition = "partition10";
    String label = "metadata item";

    TimeGenerator timeGenerator = TimeGenerators
            .getTimeGenerator(HoodieTimeGeneratorConfig.defaultConfig(basePath),
                HadoopFSUtils.getStorageConf(jsc.hadoopConfiguration()));
    // Base file list
    Pair<List<FileSlice>, List<FileSlice>> filelistPair = generateTwoEqualFileSliceList(5, timeGenerator);
    List<FileSlice> listMdt = filelistPair.getLeft();
    List<FileSlice> listFs = filelistPair.getRight();

    // Size mismatch
    FileSlice extraFileSlice = generateRandomFileSlice(
        TimelineUtils.generateInstantTime(true, timeGenerator),
        TimelineUtils.generateInstantTime(true, timeGenerator),
        TimelineUtils.generateInstantTime(true, timeGenerator)).getLeft();
    listFs.add(extraFileSlice);

    // Mock the rollback timeline
    HoodieTableMetaClient spyMetaClient = spy(metaClient);
    HoodieActiveTimeline spyTimeline = spy(metaClient.getActiveTimeline());
    doReturn(spyTimeline).when(spyMetaClient).getActiveTimeline();
    HoodieTimeline mockRollbackTimeline = mock(HoodieTimeline.class, RETURNS_DEEP_STUBS);
    doReturn(mockRollbackTimeline).when(spyTimeline).getRollbackTimeline();
    HoodieInstant rollbackInstant = new HoodieInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.ROLLBACK_ACTION, "001", InstantComparatorV2.REQUESTED_TIME_BASED_COMPARATOR);
    HoodieInstant rollbackRequestedInstant = new HoodieInstant(HoodieInstant.State.REQUESTED, HoodieTimeline.ROLLBACK_ACTION, "001", InstantComparatorV2.REQUESTED_TIME_BASED_COMPARATOR);
    HoodieInstant matchingRollbackInstant = new HoodieInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.ROLLBACK_ACTION, "002", InstantComparatorV2.REQUESTED_TIME_BASED_COMPARATOR);
    HoodieInstant matchingRollbackRequestedInstant = new HoodieInstant(HoodieInstant.State.REQUESTED, HoodieTimeline.ROLLBACK_ACTION, "002", InstantComparatorV2.REQUESTED_TIME_BASED_COMPARATOR);

    when(mockRollbackTimeline.getInstantsAsStream()).thenReturn(Stream.of(rollbackInstant, matchingRollbackInstant));
    HoodieRollbackPlan rollbackPlan = new HoodieRollbackPlan();
    rollbackPlan.setInstantToRollback(HoodieInstantInfo.newBuilder().setCommitTime("000").setAction("commit").build());
    doReturn(rollbackPlan).when(spyTimeline).readInstantContent(rollbackRequestedInstant, HoodieRollbackPlan.class);
    HoodieRollbackPlan matchingRollbackPlan = new HoodieRollbackPlan();
    matchingRollbackPlan.setInstantToRollback(HoodieInstantInfo.newBuilder().setCommitTime(extraFileSlice.getBaseInstantTime()).setAction("commit").build());
    doReturn(matchingRollbackPlan).when(spyTimeline).readInstantContent(matchingRollbackRequestedInstant, HoodieRollbackPlan.class);

    Exception exception = assertThrows(
        HoodieValidationException.class,
        () -> validator.validateFileSlices(listMdt, listFs, partition, spyMetaClient, label));
    assertEquals(
        String.format(
            "Validation of %s for partition %s failed for table: %s. "
                + "Number of file slices based on the file system does not match that based on the "
                + "metadata table. File system-based listing: %d & MDT-based listing: %d. %s",
            label, partition, basePath, listFs.size(),
            listMdt.size(), computeDiffSummary(listMdt, listFs, metaClient, logDetailMaxLength)),
        exception.getMessage());
    verify(spyTimeline, times(2)).readInstantContent(any(), any());
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testValidateFileSlices(boolean oversizeList) throws Exception {
    SparkRDDValidationUtils.withRDDPersistenceValidation(sparkSession, () -> {
      HoodieMetadataTableValidator.Config config = new HoodieMetadataTableValidator.Config();
      config.basePath = basePath;
      config.validateLatestFileSlices = true;
      config.validateAllFileGroups = true;
      TimeGenerator timeGenerator = TimeGenerators
          .getTimeGenerator(HoodieTimeGeneratorConfig.defaultConfig(basePath),
              HadoopFSUtils.getStorageConf(jsc.hadoopConfiguration()));
      MockHoodieMetadataTableValidator validator = new MockHoodieMetadataTableValidator(jsc, config);
      int listSize = oversizeList ? 500 : 50;
      String partition = "partition10";
      String label = "metadata item";

      // Base file list
      Pair<List<FileSlice>, List<FileSlice>> filelistPair =
          generateTwoEqualFileSliceList(listSize, timeGenerator);
      List<FileSlice> listMdt = filelistPair.getLeft();
      List<FileSlice> listFs = filelistPair.getRight();
      // Equal case
      assertDoesNotThrow(() ->
          validator.validateFileSlices(listMdt, listFs, partition, metaClient, label));
      // Size mismatch
      listFs.add(generateRandomFileSlice(
          TimelineUtils.generateInstantTime(true, timeGenerator),
          TimelineUtils.generateInstantTime(true, timeGenerator),
          TimelineUtils.generateInstantTime(true, timeGenerator)).getLeft());
      assertEquals(
          oversizeList,
          toStringWithThreshold(listMdt, Integer.MAX_VALUE).length() > logDetailMaxLength);
      assertEquals(
          oversizeList,
          toStringWithThreshold(listFs, Integer.MAX_VALUE).length() > logDetailMaxLength);
      Exception exception = assertThrows(
          HoodieValidationException.class,
          () -> validator.validateFileSlices(listMdt, listFs, partition, metaClient, label));
      assertEquals(
          String.format(
              "Validation of %s for partition %s failed for table: %s. "
                  + "Number of file slices based on the file system does not match that based on the "
                  + "metadata table. File system-based listing: %d & MDT-based listing: %d. %s",
              label, partition, basePath, listFs.size(), listMdt.size(),
              computeDiffSummary(listMdt, listFs, metaClient, logDetailMaxLength)),
          exception.getMessage());
      listFs.remove(listFs.size() - 1);
      // Item mismatch
      int i = 35;
      // Instant time mismatch
      FileSlice originalFileSlice = listMdt.get(i);
      FileSlice mismatchFileSlice = new FileSlice(
          originalFileSlice.getFileGroupId(),
          TimelineUtils.generateInstantTime(true, timeGenerator),
          originalFileSlice.getBaseFile().get(),
          originalFileSlice.getLogFiles().collect(Collectors.toList()));
      listMdt.set(i, mismatchFileSlice);
      exception = assertThrows(
          HoodieValidationException.class,
          () -> validator.validateFileSlices(listMdt, listFs, partition, metaClient, label));
      assertEquals(
          String.format(
              "Validation of %s for partition %s failed for table: %s. "
                  + "File group ID (missing a file group in MDT) "
                  + "or base instant time mismatches. File slice from file system-based listing: %s; "
                  + "File slice from MDT-based listing: %s.",
              label, partition, basePath, listFs.get(i), listMdt.get(i)),
          exception.getMessage());
      // base file mismatch
      mismatchFileSlice = new FileSlice(
          originalFileSlice.getFileGroupId(),
          originalFileSlice.getBaseInstantTime(),
          generateRandomBaseFile().getLeft(),
          originalFileSlice.getLogFiles().collect(Collectors.toList()));
      listMdt.set(i, mismatchFileSlice);
      exception = assertThrows(
          HoodieValidationException.class,
          () -> validator.validateFileSlices(listMdt, listFs, partition, metaClient, label));
      assertEquals(
          String.format(
              "Validation of %s for partition %s failed for table: %s. "
                  + "Base files mismatch. "
                  + "File slice from file system-based listing: %s; "
                  + "File slice from MDT-based listing: %s.",
              label, partition, basePath, listFs.get(i), listMdt.get(i)),
          exception.getMessage());
    });
  }

  Pair<List<HoodieBaseFile>, List<HoodieBaseFile>> generateTwoEqualBaseFileList(int size) {
    List<HoodieBaseFile> list1 = new ArrayList<>();
    List<HoodieBaseFile> list2 = new ArrayList<>();
    IntStream.range(0, size).forEach(i -> {
      Pair<HoodieBaseFile, HoodieBaseFile> pair = generateRandomBaseFile();
      list1.add(pair.getLeft());
      list2.add(pair.getRight());
    });
    return Pair.of(
        list1.stream().sorted(new HoodieMetadataTableValidator.HoodieBaseFileComparator())
            .collect(Collectors.toList()),
        list2.stream().sorted(new HoodieMetadataTableValidator.HoodieBaseFileComparator())
            .collect(Collectors.toList()));
  }

  Pair<List<HoodieColumnRangeMetadata<Comparable>>,
      List<HoodieColumnRangeMetadata<Comparable>>> generateTwoEqualColumnStatsList(int size) {
    List<HoodieColumnRangeMetadata<Comparable>> list1 = new ArrayList<>();
    List<HoodieColumnRangeMetadata<Comparable>> list2 = new ArrayList<>();
    IntStream.range(0, size).forEach(i -> {
      Pair<HoodieColumnRangeMetadata, HoodieColumnRangeMetadata> pair = generateRandomColumnStats();
      list1.add(pair.getLeft());
      list2.add(pair.getRight());
    });
    return Pair.of(
        list1.stream().sorted(new HoodieMetadataTableValidator.HoodieColumnRangeMetadataComparator())
            .collect(Collectors.toList()),
        list2.stream().sorted(new HoodieMetadataTableValidator.HoodieColumnRangeMetadataComparator())
            .collect(Collectors.toList()));
  }

  Pair<List<FileSlice>, List<FileSlice>> generateTwoEqualFileSliceList(int size,
                                                                       TimeGenerator timeGenerator) {
    List<FileSlice> list1 = new ArrayList<>();
    List<FileSlice> list2 = new ArrayList<>();
    String baseInstantTime = TimelineUtils.generateInstantTime(true, timeGenerator);
    String logInstantTime1 = TimelineUtils.generateInstantTime(true, timeGenerator);
    String logInstantTime2 = TimelineUtils.generateInstantTime(true, timeGenerator);
    IntStream.range(0, size).forEach(i -> {
      Pair<FileSlice, FileSlice> pair =
          generateRandomFileSlice(baseInstantTime, logInstantTime1, logInstantTime2);
      list1.add(pair.getLeft());
      list2.add(pair.getRight());
    });
    return Pair.of(
        list1.stream().sorted(new HoodieMetadataTableValidator.FileSliceComparator())
            .collect(Collectors.toList()),
        list2.stream().sorted(new HoodieMetadataTableValidator.FileSliceComparator())
            .collect(Collectors.toList()));
  }

  private Pair<HoodieBaseFile, HoodieBaseFile> generateRandomBaseFile() {
    String filePath = "/dummy/base/" + FSUtils.makeBaseFileName(
        "001", "1-0-1", UUID.randomUUID().toString(), HoodieFileFormat.PARQUET.getFileExtension());
    return Pair.of(new HoodieBaseFile(filePath), new HoodieBaseFile(new String(filePath)));
  }

  private Pair<HoodieColumnRangeMetadata, HoodieColumnRangeMetadata> generateRandomColumnStats() {
    long count = RANDOM.nextLong();
    long size = RANDOM.nextLong();
    switch (RANDOM.nextInt(3)) {
      case 0:
        HoodieColumnRangeMetadata<Integer> intMetadata = HoodieColumnRangeMetadata.create(
            generateRandomString(30), generateRandomString(5),
            RANDOM.nextInt() % 30, RANDOM.nextInt() % 1000_000_000 + 30,
            count / 3L, count, size, size / 8L, ValueMetadata.V1EmptyMetadata.get());
        return Pair.of(intMetadata,
            HoodieColumnRangeMetadata.create(
                new String(intMetadata.getFilePath()), new String(intMetadata.getColumnName()),
                (int) intMetadata.getMinValue(), (int) intMetadata.getMaxValue(),
                count / 3L, count, size, size / 8L, ValueMetadata.V1EmptyMetadata.get()));
      case 1:
        HoodieColumnRangeMetadata<Long> longMetadata = HoodieColumnRangeMetadata.create(
            generateRandomString(30), generateRandomString(5),
            RANDOM.nextLong() % 30L, RANDOM.nextInt() % 1000_000_000_000_000L + 30L,
            count / 3L, count, size, size / 8L, ValueMetadata.V1EmptyMetadata.get());
        return Pair.of(longMetadata,
            HoodieColumnRangeMetadata.create(
                new String(longMetadata.getFilePath()), new String(longMetadata.getColumnName()),
                (long) longMetadata.getMinValue(), (long) longMetadata.getMaxValue(),
                count / 3L, count, size, size / 8L, ValueMetadata.V1EmptyMetadata.get()));
      default:
        String stringValue1 = generateRandomString(20);
        String stringValue2 = generateRandomString(20);
        HoodieColumnRangeMetadata<String> stringMetadata = HoodieColumnRangeMetadata.create(
            generateRandomString(30), generateRandomString(5),
            stringValue1, stringValue2,
            count / 3L, count, size, size / 8L, ValueMetadata.V1EmptyMetadata.get());
        return Pair.of(stringMetadata,
            HoodieColumnRangeMetadata.create(
                new String(stringMetadata.getFilePath()), new String(stringMetadata.getColumnName()),
                new String(stringValue1), new String(stringValue2),
                count / 3L, count, size, size / 8L, ValueMetadata.V1EmptyMetadata.get()));
    }
  }

  private Pair<FileSlice, FileSlice> generateRandomFileSlice(String baseInstantTime,
                                                             String logInstantTime1,
                                                             String logInstantTime2) {
    String partition = "partition";
    String fileId = UUID.randomUUID().toString();
    Pair<HoodieBaseFile, HoodieBaseFile> baseFilePair = generateRandomBaseFile();
    List<HoodieLogFile> logFileList = new ArrayList<>();
    logFileList.add(generateRandomLogFile(fileId, logInstantTime1));
    logFileList.add(generateRandomLogFile(fileId, logInstantTime2));
    FileSlice fileSlice = new FileSlice(
        new HoodieFileGroupId(partition, fileId), baseInstantTime,
        baseFilePair.getLeft(), logFileList);
    return Pair.of(fileSlice,
        new FileSlice(new HoodieFileGroupId(partition, fileId),
            new String(baseInstantTime), baseFilePair.getRight(),
            logFileList.stream().map(HoodieLogFile::new).collect(Collectors.toList())));
  }

  private HoodieLogFile generateRandomLogFile(String fileId, String instantTime) {
    return new HoodieLogFile("/dummy/base/" + FSUtils.makeInlineLogFileName(
        fileId, HoodieLogFile.DELTA_EXTENSION, instantTime, 1, "1-0-1"));
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testRecordIndexMismatch(boolean ignoreFailed) throws IOException {
    Map<String, String> writeOptions = new HashMap<>();
    writeOptions.put(DataSourceWriteOptions.TABLE_NAME().key(), "test_table");
    writeOptions.put("hoodie.table.name", "test_table");
    writeOptions.put(DataSourceWriteOptions.TABLE_TYPE().key(), "COPY_ON_WRITE");
    writeOptions.put(DataSourceWriteOptions.RECORDKEY_FIELD().key(), "_row_key");
    writeOptions.put(HoodieTableConfig.ORDERING_FIELDS.key(), "timestamp");
    writeOptions.put(DataSourceWriteOptions.OPERATION().key(),"bulk_insert");
    writeOptions.put(HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_ENABLE_PROP.key(), "true");

    Dataset<Row> inserts = makeInsertDf("000", 50).cache();
    inserts.write().format("hudi").options(writeOptions)
        .mode(SaveMode.Overwrite)
        .save(basePath);

    for (int i = 0; i < 6; i++) {
      makeInsertDf("000", (i + 1) * 100).write().format("hudi").options(writeOptions)
          .mode(SaveMode.Append)
          .save(basePath);
    }
    inserts.unpersist(true);
    HoodieMetadataTableValidator.Config config = new HoodieMetadataTableValidator.Config();
    config.basePath = "file:" + basePath;
    config.validateLatestFileSlices = true;
    config.ignoreFailed = ignoreFailed;
    HoodieMetadataTableValidator validator = new HoodieMetadataTableValidator(jsc, config);
    HoodieSparkEngineContext engineContext = new HoodieSparkEngineContext(jsc);
    HoodieTableMetaClient metaClient = HoodieTableMetaClient.builder().setBasePath(basePath).setConf(engineContext.getStorageConf()).build();

    validator.run();
    assertFalse(validator.hasValidationFailure());

    // lets override one of the latest base file w/ another. so that file slice validation succeeds, but record index comparison fails.
    HoodieTableFileSystemView fsView = HoodieTableFileSystemView.fileListingBasedFileSystemView(engineContext,
        metaClient, metaClient.getActiveTimeline().filterCompletedAndCompactionInstants(), false);
    List<HoodieBaseFile> allBaseFiles = fsView.getLatestBaseFiles(StringUtils.EMPTY_STRING).collect(Collectors.toList());

    FileSystem fs = HadoopFSUtils.getFs(basePath, new Configuration(false));
    fs.copyFromLocalFile(
        new Path(allBaseFiles.get(0).getStoragePath().toString()),
        new Path(allBaseFiles.get(1).getStoragePath().toString()));

    config = new HoodieMetadataTableValidator.Config();
    config.basePath = "file:" + basePath;
    config.validateLatestFileSlices = true;
    config.validateRecordIndexContent = true;
    config.ignoreFailed = ignoreFailed;

    HoodieMetadataTableValidator localValidator = new HoodieMetadataTableValidator(jsc, config);
    if (ignoreFailed) {
      localValidator.run();
      assertTrue(localValidator.hasValidationFailure());
      assertTrue(localValidator.getThrowables().get(0) instanceof HoodieValidationException);
    } else {
      assertThrows(HoodieValidationException.class, localValidator::run);
    }
  }

  @Setter(AccessLevel.PACKAGE)
  class MockHoodieMetadataTableValidator extends HoodieMetadataTableValidator {

    private List<String> metadataPartitionsToReturn;
    private List<String> fsPartitionsToReturn;
    private Option<String> partitionCreationTime;

    public MockHoodieMetadataTableValidator(JavaSparkContext jsc, Config cfg) {
      super(jsc, cfg);
    }

    @Override
    List<String> getPartitionsFromFileSystem(HoodieEngineContext engineContext, HoodieTableMetaClient metaClient, HoodieTimeline completedTimeline) {
      return fsPartitionsToReturn;
    }

    @Override
    List<String> getPartitionsFromMDT(HoodieEngineContext engineContext, HoodieTableMetaClient metaClient) {
      return metadataPartitionsToReturn;
    }

    @Override
    Option<String> getPartitionCreationInstant(HoodieStorage storage, StoragePath basePath, String partition) {
      return this.partitionCreationTime;
    }
  }

  @Test
  public void testRliValidationFalsePositiveCase() throws Exception {
    SparkRDDValidationUtils.withRDDPersistenceValidation(sparkSession, () -> {
      Map<String, String> writeOptions = new HashMap<>();
      writeOptions.put(DataSourceWriteOptions.TABLE_NAME().key(), "test_table");
      writeOptions.put(DataSourceWriteOptions.TABLE_TYPE().key(), "MERGE_ON_READ");
      writeOptions.put(DataSourceWriteOptions.RECORDKEY_FIELD().key(), "_row_key");
      writeOptions.put(HoodieTableConfig.ORDERING_FIELDS.key(), "timestamp");
      writeOptions.put(DataSourceWriteOptions.PARTITIONPATH_FIELD().key(), "partition_path");

      Dataset<Row> inserts = makeInsertDf("000", 5).cache();
      inserts.write().format("hudi").options(writeOptions)
          .option(DataSourceWriteOptions.OPERATION().key(), WriteOperationType.BULK_INSERT.value())
          .option(HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_ENABLE_PROP.key(), "true")
          .option(HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_MIN_FILE_GROUP_COUNT_PROP.key(), "1")
          .option(HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_MAX_FILE_GROUP_COUNT_PROP.key(), "1")
          .mode(SaveMode.Overwrite)
          .save(basePath);
      inserts.unpersist(true);
      Dataset<Row> updates = makeUpdateDf("001", 5).cache();
      updates.write().format("hudi").options(writeOptions)
          .option(DataSourceWriteOptions.OPERATION().key(), WriteOperationType.UPSERT.value())
          .option(HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_ENABLE_PROP.key(), "true")
          .option(HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_MIN_FILE_GROUP_COUNT_PROP.key(), "1")
          .option(HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_MAX_FILE_GROUP_COUNT_PROP.key(), "1")
          .mode(SaveMode.Append)
          .save(basePath);
      updates.unpersist(true);

      Dataset<Row> inserts2 = makeInsertDf("002", 5).cache();
      inserts2.write().format("hudi").options(writeOptions)
          .option(DataSourceWriteOptions.OPERATION().key(), WriteOperationType.BULK_INSERT.value())
          .option(HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_ENABLE_PROP.key(), "true")
          .option(HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_MIN_FILE_GROUP_COUNT_PROP.key(), "1")
          .option(HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_MAX_FILE_GROUP_COUNT_PROP.key(), "1")
          .mode(SaveMode.Append)
          .save(basePath);
      inserts2.unpersist(true);

      // validate MDT
      HoodieMetadataTableValidator.Config config = new HoodieMetadataTableValidator.Config();
      config.basePath = "file://" + basePath;
      config.validateLatestFileSlices = true;
      config.validateAllFileGroups = true;

      // lets ensure we have a pending commit when FS based polling is done. and the commit completes when MDT is polled.
      HoodieTableMetaClient metaClient = HoodieTableMetaClient.builder().setBasePath(basePath).setConf(HadoopFSUtils.getStorageConfWithCopy(jsc.hadoopConfiguration())).build();
      // moving out the completed commit meta file to a temp location
      HoodieInstant lastInstant = metaClient.getActiveTimeline().filterCompletedInstants().lastInstant().get();
      String latestCompletedCommitMetaFile = basePath + "/.hoodie/timeline/" + INSTANT_FILE_NAME_GENERATOR.getFileName(lastInstant);
      String tempDir = getTempLocation();
      String destFilePath = tempDir + "/" + INSTANT_FILE_NAME_GENERATOR.getFileName(lastInstant);
      new File(latestCompletedCommitMetaFile).renameTo(new File(destFilePath));

      MockHoodieMetadataTableValidatorForRli validator = new MockHoodieMetadataTableValidatorForRli(jsc, config);
      validator.setOriginalFilePath(latestCompletedCommitMetaFile);
      validator.setDestFilePath(destFilePath);
      assertTrue(validator.run());
      assertFalse(validator.hasValidationFailure());
      assertTrue(validator.getThrowables().isEmpty());
    });
  }

  /**
   * Class to assist with testing a false positive case with RLI validation.
   */
  @Setter
  static class MockHoodieMetadataTableValidatorForRli extends HoodieMetadataTableValidator {

    private String destFilePath;
    private String originalFilePath;

    public MockHoodieMetadataTableValidatorForRli(JavaSparkContext jsc, Config cfg) {
      super(jsc, cfg);
    }

    @Override
    JavaPairRDD<String, Pair<String, String>> getRecordLocationsFromRLI(HoodieSparkEngineContext sparkEngineContext,
                                                                        String basePath,
                                                                        String latestCompletedCommit) {
      // move the completed file back to ".hoodie" to simuate the false positive case.
      new File(destFilePath).renameTo(new File(originalFilePath));
      return super.getRecordLocationsFromRLI(sparkEngineContext, basePath, latestCompletedCommit);
    }
  }

  private String getTempLocation() {
    try {
      String folderName = "temp_location";
      java.nio.file.Path tempPath = tempDir.resolve(folderName);
      java.nio.file.Files.createDirectories(tempPath);
      return tempPath.toAbsolutePath().toString();
    } catch (IOException ioe) {
      throw new HoodieIOException(ioe.getMessage(), ioe);
    }
  }

  protected Dataset<Row> makeInsertDf(String instantTime, Integer n) {
    List<String> records = dataGen.generateInserts(instantTime, n).stream()
        .map(r -> recordToString(r).get()).collect(Collectors.toList());
    JavaRDD<String> rdd = jsc.parallelize(records);
    return sparkSession.read().json(rdd);
  }

  protected Dataset<Row> makeUpdateDf(String instantTime, Integer n) {
    try {
      List<String> records = dataGen.generateUpdates(instantTime, n).stream()
          .map(r -> recordToString(r).get()).collect(Collectors.toList());
      JavaRDD<String> rdd = jsc.parallelize(records);
      return sparkSession.read().json(rdd);
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  void testLogDetailMaxLength() {
    Map<String, String> writeOptions = new HashMap<>();
    writeOptions.put(DataSourceWriteOptions.TABLE_NAME().key(), "test_table");
    writeOptions.put("hoodie.table.name", "test_table");
    writeOptions.put(DataSourceWriteOptions.TABLE_TYPE().key(), "MERGE_ON_READ");
    writeOptions.put(DataSourceWriteOptions.RECORDKEY_FIELD().key(), "_row_key");
    writeOptions.put(HoodieTableConfig.ORDERING_FIELDS.key(), "timestamp");
    writeOptions.put(DataSourceWriteOptions.PARTITIONPATH_FIELD().key(), "partition_path");

    // Create a large dataset to generate long validation messages
    Dataset<Row> inserts = makeInsertDf("000", 1000).cache();
    inserts.write().format("hudi").options(writeOptions)
        .option(DataSourceWriteOptions.OPERATION().key(), WriteOperationType.BULK_INSERT.value())
        .mode(SaveMode.Overwrite)
        .save(basePath);
    inserts.unpersist(true);

    // Test with default max length
    HoodieMetadataTableValidator.Config config = new HoodieMetadataTableValidator.Config();
    config.basePath = "file:" + basePath;
    config.validateLatestFileSlices = true;
    config.validateAllFileGroups = true;
    MockHoodieMetadataTableValidator validator = new MockHoodieMetadataTableValidator(jsc, config);

    // Generate two unequal lists to trigger validation error
    TimeGenerator timeGenerator = TimeGenerators
        .getTimeGenerator(HoodieTimeGeneratorConfig.defaultConfig(basePath),
            HadoopFSUtils.getStorageConf(jsc.hadoopConfiguration()));
    Pair<List<FileSlice>, List<FileSlice>> filelistPair = generateTwoEqualFileSliceList(500, timeGenerator);
    List<FileSlice> listMdt = filelistPair.getLeft();
    List<FileSlice> listFs = new ArrayList<>(filelistPair.getRight());
    listFs.add(generateRandomFileSlice(TimelineUtils.generateInstantTime(true, timeGenerator),
        TimelineUtils.generateInstantTime(true, timeGenerator),
        TimelineUtils.generateInstantTime(true, timeGenerator)).getLeft());

    // Verify default behavior (100,000 chars)
    MockHoodieMetadataTableValidator finalValidator = validator;
    Exception exception = assertThrows(
        HoodieValidationException.class,
        () -> finalValidator.validateFileSlices(listMdt, listFs, "partition", metaClient, "test"));
    // The message include 3 parts: Truncated file slice list of MDT, truncated file slice list of File system, other exception message strings.
    assertTrue(exception.getMessage().length() <= 100_000 * 2 + 1000);

    // Test with custom small max length
    config.logDetailMaxLength = 1000;
    validator = new MockHoodieMetadataTableValidator(jsc, config);
    MockHoodieMetadataTableValidator finalValidator1 = validator;
    exception = assertThrows(
        HoodieValidationException.class,
        () -> finalValidator1.validateFileSlices(listMdt, listFs, "partition", metaClient, "test"));
    // The message include 3 parts: Truncated file slice list of MDT, truncated file slice list of File system, other exception message strings.
    assertTrue(exception.getMessage().length() <= 1000 * 2 + 1000);

    // Test with custom large max length
    config.logDetailMaxLength = 200_000;
    validator = new MockHoodieMetadataTableValidator(jsc, config);
    MockHoodieMetadataTableValidator finalValidator2 = validator;
    exception = assertThrows(
        HoodieValidationException.class,
        () -> finalValidator2.validateFileSlices(listMdt, listFs, "partition", metaClient, "test"));
    // The message include 3 parts: Truncated file slice list of MDT, truncated file slice list of File system, other exception message strings.
    assertTrue(exception.getMessage().length() <= 200_000 * 2 + 1000);
  }

  @Test
  void testValidatePartitionsTruncation() throws IOException {
    // Setup mock objects
    HoodieMetadataTableValidator.Config config = new HoodieMetadataTableValidator.Config();
    config.basePath = basePath;
    config.logDetailMaxLength = 100; // Small length to force truncation
    
    MockHoodieMetadataTableValidator validator = new MockHoodieMetadataTableValidator(jsc, config);
    HoodieSparkEngineContext engineContext = new HoodieSparkEngineContext(jsc);
    HoodieTableMetaClient metaClient = mock(HoodieTableMetaClient.class);
    HoodieStorage fs = mock(HoodieStorage.class);
    
    // Generate long partition lists that will exceed the truncation threshold
    List<String> mdtPartitions = new ArrayList<>();
    List<String> fsPartitions = new ArrayList<>();
    for (int i = 0; i < 20; i++) {
      mdtPartitions.add("partition_" + generateRandomString(20));
    }
    for (int i = 0; i < 15; i++) {
      fsPartitions.add("partition_" + generateRandomString(20));
    }
    
    // Setup mocks
    when(metaClient.getStorage()).thenReturn(fs);
    for (String partition : mdtPartitions) {
      when(fs.exists(new StoragePath(basePath + "/" + partition))).thenReturn(true);
    }
    mockPartitionWithFiles(fsPartitions, fs);

    // Mock timeline
    HoodieTimeline commitsTimeline = mock(HoodieTimeline.class);
    HoodieTimeline completedTimeline = mock(HoodieTimeline.class);
    when(metaClient.getCommitsTimeline()).thenReturn(commitsTimeline);
    when(commitsTimeline.filterCompletedInstants()).thenReturn(completedTimeline);
    
    // Setup validator with test data
    validator.setMetadataPartitionsToReturn(mdtPartitions);
    validator.setFsPartitionsToReturn(fsPartitions);

    // Test validation with truncation
    HoodieValidationException exception = assertThrows(HoodieValidationException.class, () -> {
      validator.validatePartitions(engineContext, new StoragePath(basePath), metaClient);
    });
    
    // Verify truncation in error message
    String errorMsg = exception.getMessage();
    assertTrue(errorMsg.contains("..."));  // Should contain truncation indicator
    assertTrue(errorMsg.length() <= config.logDetailMaxLength * 2 + 1000); // Account for both lists and additional message text
    
    // Verify the error message contains the count of partitions
    assertTrue(errorMsg.contains(String.format("Additional %d partitions from FS, but missing from MDT : ",
        fsPartitions.size())));
    assertTrue(errorMsg.contains(String.format("additional %d partitions from MDT, but missing from FS listing :",
        mdtPartitions.size())));
  }

  @Test
  void testValidateFileSlicesTruncation() {
    // Setup mock objects
    HoodieMetadataTableValidator.Config config = new HoodieMetadataTableValidator.Config();
    config.basePath = basePath;
    config.logDetailMaxLength = 100; // Small length to force truncation
    
    MockHoodieMetadataTableValidator validator = new MockHoodieMetadataTableValidator(jsc, config);
    
    // Generate large lists of file slices that will exceed truncation threshold
    String partition = "partition_" + generateRandomString(10);
    List<FileSlice> mdtFileSlices = new ArrayList<>();
    List<FileSlice> fsFileSlices = new ArrayList<>();
    
    // Generate 20 file slices for MDT and 15 for FS to ensure they're different
    TimeGenerator timeGenerator = TimeGenerators
        .getTimeGenerator(HoodieTimeGeneratorConfig.defaultConfig(basePath),
            HadoopFSUtils.getStorageConf(jsc.hadoopConfiguration()));
    for (int i = 0; i < 20; i++) {
      String fileId = UUID.randomUUID().toString();

      String baseInstantTime = WriteClientTestUtils.createNewInstantTime();

      // Create file slice with base file and log files
      HoodieBaseFile baseFile = new HoodieBaseFile(FSUtils.makeBaseFileName(
          baseInstantTime, "1-0-1", fileId, HoodieFileFormat.PARQUET.getFileExtension()));
      List<HoodieLogFile> logFiles = Arrays.asList(
        new HoodieLogFile(FSUtils.makeInlineLogFileName(fileId, HoodieLogFile.DELTA_EXTENSION, baseInstantTime, 1, "1-0-1")),
        new HoodieLogFile(FSUtils.makeInlineLogFileName(fileId, HoodieLogFile.DELTA_EXTENSION, baseInstantTime, 2, "1-0-1"))
      );

      FileSlice slice = new FileSlice(new HoodieFileGroupId(partition, fileId), baseInstantTime);
      slice.setBaseFile(baseFile);
      logFiles.forEach(slice::addLogFile);
      mdtFileSlices.add(slice);

      // Add to FS list for first 15 entries
      if (i < 15) {
        fsFileSlices.add(new FileSlice(slice));
      }
    }
    
    // Test validation with truncation
    HoodieValidationException exception = assertThrows(
        HoodieValidationException.class,
        () -> validator.validateFileSlices(mdtFileSlices, fsFileSlices, partition, metaClient, "test"));
    
    String errorMsg = exception.getMessage();
    
    // Verify truncation behavior
    assertTrue(errorMsg.contains("..."));  // Should contain truncation indicator
    assertTrue(errorMsg.length() <= config.logDetailMaxLength * 2 + 1000); // Account for both lists and additional message text
    
    // Verify error message contains file slice counts
    assertTrue(errorMsg.contains(String.format("Number of file slices based on the file system does not match that based on the metadata table. File system-based listing: %d & MDT-based listing: %d.",
        fsFileSlices.size(), mdtFileSlices.size())));
  }

  @Test
  void testDoMetadataTableValidationThrowsHoodieExceptionOnSparkContextShutdown() throws Exception {
    Map<String, String> writeOptions = new HashMap<>();
    writeOptions.put(DataSourceWriteOptions.TABLE_NAME().key(), "test_table");
    writeOptions.put("hoodie.table.name", "test_table");
    writeOptions.put(DataSourceWriteOptions.TABLE_TYPE().key(), "MERGE_ON_READ");
    writeOptions.put(DataSourceWriteOptions.RECORDKEY_FIELD().key(), "_row_key");
    writeOptions.put(DataSourceWriteOptions.PRECOMBINE_FIELD().key(), "timestamp");
    writeOptions.put(DataSourceWriteOptions.PARTITIONPATH_FIELD().key(), "partition_path");

    // Write with RLI enabled so checkMetadataTableIsAvailable() returns true and
    // doMetadataTableValidation() proceeds to call validateRecordIndex.
    // File-slice validation flags are intentionally NOT set so validateFilesInPartition
    // is a no-op and cannot mask the SparkContext-shutdown exception we are testing.
    makeInsertDf("000", 5).write().format("hudi").options(writeOptions)
        .option(DataSourceWriteOptions.OPERATION().key(), WriteOperationType.BULK_INSERT.value())
        .option(HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_ENABLE_PROP.key(), "true")
        .option(HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_MIN_FILE_GROUP_COUNT_PROP.key(), "1")
        .option(HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_MAX_FILE_GROUP_COUNT_PROP.key(), "1")
        .mode(SaveMode.Overwrite)
        .save(basePath);

    HoodieMetadataTableValidator.Config config = new HoodieMetadataTableValidator.Config();
    config.basePath = "file:" + basePath;
    // Do NOT enable validateLatestFileSlices / validateAllFileGroups: those call
    // validateFilesInPartition inside a Spark map, and HoodieValidationException from
    // that path would be re-thrown before validateRecordIndex is ever reached.

    // NOTE: static nested class, not anonymous, so it does NOT capture
    // TestHoodieMetadataTableValidator.this (which is not Serializable). An anonymous class
    // would cause Spark's parallelize().map() to throw "Task not serializable", which the
    // outer catch converts to HoodieValidationException instead of HoodieException.
    HoodieMetadataTableValidator validator = new SparkContextShutdownValidator(jsc, config);
    HoodieException ex = assertThrows(HoodieException.class, validator::doMetadataTableValidation);
    assertFalse(ex instanceof HoodieValidationException,
        "Expected HoodieException wrapping SparkContext shutdown, not HoodieValidationException.");
  }

  @Test
  void testDoMetadataTableValidationThrowsHoodieValidationExceptionOnUnexpectedSparkFailure() throws Exception {
    Map<String, String> writeOptions = new HashMap<>();
    writeOptions.put(DataSourceWriteOptions.TABLE_NAME().key(), "test_table");
    writeOptions.put("hoodie.table.name", "test_table");
    writeOptions.put(DataSourceWriteOptions.TABLE_TYPE().key(), "MERGE_ON_READ");
    writeOptions.put(DataSourceWriteOptions.RECORDKEY_FIELD().key(), "_row_key");
    writeOptions.put(DataSourceWriteOptions.PRECOMBINE_FIELD().key(), "timestamp");
    writeOptions.put(DataSourceWriteOptions.PARTITIONPATH_FIELD().key(), "partition_path");

    makeInsertDf("000", 5).write().format("hudi").options(writeOptions)
        .option(DataSourceWriteOptions.OPERATION().key(), WriteOperationType.BULK_INSERT.value())
        .option(HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_ENABLE_PROP.key(), "true")
        .option(HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_MIN_FILE_GROUP_COUNT_PROP.key(), "1")
        .option(HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_MAX_FILE_GROUP_COUNT_PROP.key(), "1")
        .mode(SaveMode.Overwrite)
        .save(basePath);

    HoodieMetadataTableValidator.Config config = new HoodieMetadataTableValidator.Config();
    config.basePath = "file:" + basePath;

    // Covers the false branch of else if (ExceptionUtil.validateErrorMsg(...)):
    // a SparkException with a non-cancellation message should still produce
    // HoodieValidationException("Unexpected spark failure").
    HoodieMetadataTableValidator validator = new UnexpectedSparkFailureValidator(jsc, config);
    HoodieValidationException ex = assertThrows(HoodieValidationException.class, validator::doMetadataTableValidation);
    assertTrue(ex.getMessage().contains("Unexpected spark failure"));
  }

  /** Static nested class; does NOT capture the enclosing test instance (not Serializable). */
  private static final class SparkContextShutdownValidator extends HoodieMetadataTableValidator {
    private static final long serialVersionUID = 1L;

    SparkContextShutdownValidator(JavaSparkContext jsc, Config cfg) {
      super(jsc, cfg);
    }

    @Override
    void validateRecordIndex(HoodieSparkEngineContext sparkEngineContext, HoodieTableMetaClient metaClient) {
      sneakyThrow(new SparkException("cancelled because SparkContext was shut down"));
    }
  }

  /** Covers the false branch of the cancellation-message check. */
  private static final class UnexpectedSparkFailureValidator extends HoodieMetadataTableValidator {
    private static final long serialVersionUID = 1L;

    UnexpectedSparkFailureValidator(JavaSparkContext jsc, Config cfg) {
      super(jsc, cfg);
    }

    @Override
    void validateRecordIndex(HoodieSparkEngineContext sparkEngineContext, HoodieTableMetaClient metaClient) {
      sneakyThrow(new SparkException("some unexpected spark error"));
    }
  }

  @SuppressWarnings("unchecked")
  private static <T extends Throwable> void sneakyThrow(Throwable e) throws T {
    throw (T) e;
  }

  private void mockPartitionWithFiles(List<String> partition1, HoodieStorage storage) throws IOException {
    for (String partition : partition1) {
      StoragePathInfo storagePathInfo = mock(StoragePathInfo.class);
      when(storagePathInfo.getPath()).thenReturn(new StoragePath(basePath + "/" + partition + "/001.parquet"));
      when(storagePathInfo.isFile()).thenReturn(true);
      when(storage.listFiles(new StoragePath(basePath + "/" + partition))).thenReturn(Collections.singletonList(storagePathInfo));
    }
  }

  /**
   * On a table version 6 metadata table the partition-initialization deltacommits are the data instant
   * they were derived from with a three-digit suffix appended (010 for FILES, 011 for RECORD_INDEX) -
   * see {@code HoodieBackedTableMetadataWriterTableVersionSix#createIndexInitTimestamp}. Those instants
   * sort AFTER the bare data instant under Hudi's lexicographic instant comparison, so a metadata-table
   * snapshot taken as of the data table's latest completed commit must still include them. When the data
   * table has no commit after the metadata table was initialized, failing to do so makes the record index
   * read back empty and every data-table key is reported as missing from it.
   * <p>
   * Table version 8 and above are unaffected: {@code HoodieBackedTableMetadataWriter#generateUniqueInstantTime}
   * derives the init instants from {@code SOLO_COMMIT_TIMESTAMP}, which sorts below every data instant.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testRecordIndexValidationWhenMdtInitializedAtLatestDataCommit(boolean validateContent) throws Exception {
    Map<String, String> writeOptions = new HashMap<>();
    writeOptions.put(DataSourceWriteOptions.TABLE_NAME().key(), "test_table");
    writeOptions.put("hoodie.table.name", "test_table");
    writeOptions.put(DataSourceWriteOptions.TABLE_TYPE().key(), "COPY_ON_WRITE");
    writeOptions.put(DataSourceWriteOptions.RECORDKEY_FIELD().key(), "_row_key");
    writeOptions.put(DataSourceWriteOptions.PRECOMBINE_FIELD().key(), "timestamp");
    writeOptions.put(DataSourceWriteOptions.OPERATION().key(), WriteOperationType.BULK_INSERT.value());
    // Leave the metadata table off for the write; it is bootstrapped out of band below so that the
    // data table's latest completed commit stays the instant the init instants are derived from.
    writeOptions.put(HoodieMetadataConfig.ENABLE.key(), "false");
    // Table version 6 is the one whose metadata table initialization instants carry the suffix.
    writeOptions.put(HoodieWriteConfig.WRITE_TABLE_VERSION.key(), "6");

    makeInsertDf("000", 50).write().format("hudi").options(writeOptions)
        .mode(SaveMode.Overwrite)
        .save(basePath);

    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath(basePath)
        .forTable("test_table")
        .withWriteTableVersion(6)
        .withMetadataConfig(HoodieMetadataConfig.newBuilder()
            .enable(true)
            .withEnableGlobalRecordLevelIndex(true)
            .withRecordIndexFileGroupCount(1, 1)
            .build())
        .build();
    HoodieTableMetaClient metaClientBeforeInit = HoodieTableMetaClient.builder()
        .setBasePath(basePath).setConf(HadoopFSUtils.getStorageConf(jsc.hadoopConfiguration())).build();
    assertEquals(HoodieTableVersion.SIX, metaClientBeforeInit.getTableConfig().getTableVersion(),
        "the suffixed initialization instants only exist on table version 6");

    // Creating the writer initializes the FILES and RECORD_INDEX partitions from the filesystem
    // without adding a commit to the data table. Go through the factory so the table-version-6 writer
    // is selected, exactly as production does.
    try (HoodieTableMetadataWriter ignored = SparkMetadataWriterFactory.create(
        HadoopFSUtils.getStorageConf(jsc.hadoopConfiguration()), writeConfig, context,
        Option.empty(), metaClientBeforeInit.getTableConfig())) {
      // constructing the writer performs the initialization
    }

    HoodieTableMetaClient dataMetaClient = HoodieTableMetaClient.reload(metaClientBeforeInit);
    assertTrue(dataMetaClient.getTableConfig().isMetadataPartitionAvailable(MetadataPartitionType.RECORD_INDEX),
        "record index should be registered on the data table");
    String latestDataCommit = dataMetaClient.getActiveTimeline().getCommitsAndCompactionTimeline()
        .filterCompletedInstants().lastInstant().get().requestedTime();
    HoodieTableMetaClient mdtMetaClient = HoodieTableMetaClient.builder()
        .setBasePath(HoodieTableMetadata.getMetadataTableBasePath(basePath))
        .setConf(HadoopFSUtils.getStorageConf(jsc.hadoopConfiguration())).build();
    List<String> mdtInstants = mdtMetaClient.getActiveTimeline().filterCompletedInstants()
        .getInstantsAsStream().map(HoodieInstant::requestedTime).collect(Collectors.toList());
    assertTrue(
        mdtInstants.stream().allMatch(instant -> instant.startsWith(latestDataCommit)
            && instant.length() > latestDataCommit.length()),
        "expected every metadata instant to be a suffixed extension of " + latestDataCommit
            + " but got " + mdtInstants);

    HoodieMetadataTableValidator.Config config = new HoodieMetadataTableValidator.Config();
    config.basePath = "file:" + basePath;
    config.validateLatestFileSlices = true;
    // validateRecordIndexContent shadows validateRecordIndexCount, so toggling it exercises both paths.
    config.validateRecordIndexContent = validateContent;
    config.validateRecordIndexCount = true;
    config.ignoreFailed = true;

    HoodieMetadataTableValidator validator = new HoodieMetadataTableValidator(jsc, config);
    // Assert on the record index validation directly: doMetadataTableValidation() reports any
    // non-HoodieValidationException as a successful run, so run() alone cannot distinguish a genuine
    // pass from the read blowing up.
    assertDoesNotThrow(() -> validator.validateRecordIndex(new HoodieSparkEngineContext(jsc), dataMetaClient),
        "record index validation should pass against an intact record index");
    assertTrue(validator.run(), "validation should succeed against an intact record index");
    assertFalse(validator.hasValidationFailure(), () -> "unexpected validation failures: "
        + validator.getThrowables());
  }

  @Test
  public void testMetadataTableInstantForIncludesEveryDerivedInstant() {
    String dataTableInstant = "20231012054834279";

    String queryInstant = HoodieMetadataTableValidator.metadataTableInstantFor(dataTableInstant);

    assertEquals("20231012054834280", queryInstant, "the bound should advance the instant by one millisecond");
    // 010-013 are appended when a metadata table partition is initialized, 001-006 by the
    // metadata-table-internal operations; all of them must fall inside the queried window.
    for (String suffix : new String[] {"001", "002", "003", "004", "005", "006", "010", "011", "012", "013"}) {
      assertTrue(
          InstantComparison.compareTimestamps(dataTableInstant + suffix, InstantComparison.LESSER_THAN_OR_EQUALS, queryInstant),
          () -> "metadata instant " + dataTableInstant + suffix + " should be included by " + queryInstant);
    }
    // ... while the next data table instant stays outside it.
    assertTrue(InstantComparison.compareTimestamps("20231012054834281", InstantComparison.GREATER_THAN, queryInstant),
        "a later data table instant should not be included");
  }

  @Test
  public void testMetadataTableInstantForLeavesNonTimestampInstantUnchanged() {
    assertEquals("100", HoodieMetadataTableValidator.metadataTableInstantFor("100"));
  }
}
