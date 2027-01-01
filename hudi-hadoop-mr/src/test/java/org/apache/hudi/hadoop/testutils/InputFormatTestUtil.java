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

package org.apache.hudi.hadoop.testutils;

import org.apache.hudi.common.avro.HoodieAvroUtils;
import org.apache.hudi.common.fs.FSUtils;
import org.apache.hudi.common.model.HoodieAvroIndexedRecord;
import org.apache.hudi.common.model.HoodieFileFormat;
import org.apache.hudi.common.model.HoodieLogFile;
import org.apache.hudi.common.model.HoodiePartitionMetadata;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaField;
import org.apache.hudi.common.schema.HoodieSchemaType;
import org.apache.hudi.common.schema.HoodieSchemaUtils;
import org.apache.hudi.common.table.log.HoodieLogFormat;
import org.apache.hudi.common.table.log.HoodieLogFormatWriter;
import org.apache.hudi.common.table.log.block.HoodieAvroDataBlock;
import org.apache.hudi.common.table.log.block.HoodieCommandBlock;
import org.apache.hudi.common.table.log.block.HoodieDataBlock;
import org.apache.hudi.common.table.log.block.HoodieHFileDataBlock;
import org.apache.hudi.common.table.log.block.HoodieLogBlock;
import org.apache.hudi.common.table.log.block.HoodieParquetDataBlock;
import org.apache.hudi.common.testutils.HoodieTestUtils;
import org.apache.hudi.common.testutils.InProcessTimeGenerator;
import org.apache.hudi.common.testutils.SchemaTestUtil;
import org.apache.hudi.common.util.HoodieStorageUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.hadoop.fs.HadoopFSUtils;
import org.apache.hudi.hadoop.utils.HoodieHiveUtils;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StoragePath;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.IndexedRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.LocalFileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.hadoop.hive.metastore.api.hive_metastoreConstants;
import org.apache.hadoop.hive.serde2.ColumnProjectionUtils;
import org.apache.hadoop.mapred.JobConf;
import org.apache.parquet.avro.AvroParquetWriter;
import org.apache.parquet.avro.AvroSchemaConverter;
import org.apache.parquet.avro.AvroWriteSupport;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.api.WriteSupport;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Type;
import org.apache.parquet.schema.Types;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.apache.hudi.common.config.HoodieStorageConfig.HFILE_COMPRESSION_ALGORITHM_NAME;

public class InputFormatTestUtil {

  private static final String TEST_WRITE_TOKEN = "1-0-1";

  public static File prepareTable(java.nio.file.Path basePath, HoodieFileFormat baseFileFormat, int numberOfFiles,
                                  String commitNumber) throws IOException {
    return prepareCustomizedTable(basePath, baseFileFormat, numberOfFiles, commitNumber, false, true, false, null);
  }

  public static File prepareCustomizedTable(java.nio.file.Path basePath, HoodieFileFormat baseFileFormat, int numberOfFiles,
                                            String commitNumber, boolean useNonPartitionedKeyGen, boolean populateMetaFields, boolean injectData, HoodieSchema schema)
      throws IOException {
    if (useNonPartitionedKeyGen) {
      HoodieTestUtils.init(HoodieTestUtils.getDefaultStorageConf(), basePath.toString(), HoodieTableType.COPY_ON_WRITE,
          baseFileFormat, true, "org.apache.hudi.keygen.NonpartitionedKeyGenerator", populateMetaFields);
    } else {
      HoodieTestUtils.init(HoodieTestUtils.getDefaultStorageConf(), basePath.toString(), HoodieTableType.COPY_ON_WRITE,
          baseFileFormat);
    }

    java.nio.file.Path partitionPath = useNonPartitionedKeyGen
        ? basePath
        : basePath.resolve(Paths.get("2016", "05", "01"));

    setupPartition(basePath, partitionPath);

    if (injectData) {
      try {
        createSimpleData(schema, partitionPath, numberOfFiles, 100, commitNumber);
        return partitionPath.toFile();
      } catch (Exception e) {
        throw new IOException("Exception thrown while writing data ", e);
      }
    } else {
      return simulateInserts(partitionPath.toFile(), baseFileFormat.getFileExtension(), "fileId1", numberOfFiles,
          commitNumber);
    }
  }

  public static File prepareMultiPartitionTable(java.nio.file.Path basePath, HoodieFileFormat baseFileFormat, int numberOfFiles,
                                                String commitNumber, String finalLevelPartitionName)
      throws IOException {
    HoodieTestUtils.init(HoodieTestUtils.getDefaultStorageConf(), basePath.toString(), HoodieTableType.COPY_ON_WRITE,
        baseFileFormat);

    java.nio.file.Path partitionPath = basePath.resolve(Paths.get("2016", "05", finalLevelPartitionName));
    setupPartition(basePath, partitionPath);

    return simulateInserts(partitionPath.toFile(), baseFileFormat.getFileExtension(), "fileId1" + finalLevelPartitionName, numberOfFiles,
        commitNumber);
  }

  public static File simulateInserts(File partitionPath, String baseFileExtension, String fileId, int numberOfFiles,
                                     String commitNumber)
      throws IOException {
    for (int i = 0; i < numberOfFiles; i++) {
      Files.createFile(partitionPath.toPath()
          .resolve(FSUtils.makeBaseFileName(commitNumber, TEST_WRITE_TOKEN, fileId + i, baseFileExtension)));
    }
    return partitionPath;
  }

  public static void simulateUpdates(File directory, String baseFileExtension, final String originalCommit,
                                     int numberOfFilesUpdated, String newCommit, boolean randomize) throws IOException {
    List<File> dataFiles = Arrays.asList(Objects.requireNonNull(directory.listFiles((dir, name) -> {
      String commitTs = FSUtils.getCommitTime(name);
      return originalCommit.equals(commitTs);
    })));
    if (randomize) {
      Collections.shuffle(dataFiles);
    }
    List<File> toUpdateList = dataFiles.subList(0, Math.min(numberOfFilesUpdated, dataFiles.size()));
    for (File file : toUpdateList) {
      String fileId = FSUtils.getFileId(file.getName());
      Files.createFile(directory.toPath().resolve(FSUtils.makeBaseFileName(newCommit, TEST_WRITE_TOKEN, fileId,
          baseFileExtension)));
    }
  }

  public static void commit(java.nio.file.Path basePath, String commitNumber) throws IOException {
    // create the commit
    Files.createFile(basePath.resolve(Paths.get(".hoodie/timeline", commitNumber + "_" + InProcessTimeGenerator.createNewInstantTime() + ".commit")));
  }

  public static void deltaCommit(java.nio.file.Path basePath, String commitNumber) throws IOException {
    // create the commit
    Files.createFile(basePath.resolve(Paths.get(".hoodie/timeline", commitNumber + "_" + InProcessTimeGenerator.createNewInstantTime() + ".deltacommit")));
  }

  public static void setupIncremental(JobConf jobConf, String startCommit, int numberOfCommitsToPull) {
    setupIncremental(jobConf, startCommit, numberOfCommitsToPull, false);
  }

  public static void setupIncremental(JobConf jobConf, String startCommit, int numberOfCommitsToPull, boolean isIncrementalUseDatabase) {
    String modePropertyName =
        String.format(HoodieHiveUtils.HOODIE_CONSUME_MODE_PATTERN, HoodieTestUtils.RAW_TRIPS_TEST_NAME);
    jobConf.set(modePropertyName, HoodieHiveUtils.INCREMENTAL_SCAN_MODE);

    String startCommitTimestampName =
        String.format(HoodieHiveUtils.HOODIE_START_COMMIT_PATTERN, HoodieTestUtils.RAW_TRIPS_TEST_NAME);
    jobConf.set(startCommitTimestampName, startCommit);

    String maxCommitPulls =
        String.format(HoodieHiveUtils.HOODIE_MAX_COMMIT_PATTERN, HoodieTestUtils.RAW_TRIPS_TEST_NAME);
    jobConf.setInt(maxCommitPulls, numberOfCommitsToPull);

    jobConf.setBoolean(HoodieHiveUtils.HOODIE_INCREMENTAL_USE_DATABASE, isIncrementalUseDatabase);
  }

  public static void setupIncremental(JobConf jobConf, String startCommit, int numberOfCommitsToPull, String databaseName, boolean isIncrementalUseDatabase) {
    String modePropertyName =
        String.format(HoodieHiveUtils.HOODIE_CONSUME_MODE_PATTERN, databaseName + "." + HoodieTestUtils.RAW_TRIPS_TEST_NAME);
    jobConf.set(modePropertyName, HoodieHiveUtils.INCREMENTAL_SCAN_MODE);

    String startCommitTimestampName =
        String.format(HoodieHiveUtils.HOODIE_START_COMMIT_PATTERN, databaseName + "." + HoodieTestUtils.RAW_TRIPS_TEST_NAME);
    jobConf.set(startCommitTimestampName, startCommit);

    String maxCommitPulls =
        String.format(HoodieHiveUtils.HOODIE_MAX_COMMIT_PATTERN, databaseName + "." + HoodieTestUtils.RAW_TRIPS_TEST_NAME);
    jobConf.setInt(maxCommitPulls, numberOfCommitsToPull);

    jobConf.setBoolean(HoodieHiveUtils.HOODIE_INCREMENTAL_USE_DATABASE, isIncrementalUseDatabase);
  }

  public static void setupSnapshotIncludePendingCommits(JobConf jobConf, String instantTime) {
    setupSnapshotScanMode(jobConf, true);
    String validateTimestampName =
        String.format(HoodieHiveUtils.HOODIE_CONSUME_COMMIT, HoodieTestUtils.RAW_TRIPS_TEST_NAME);
    jobConf.set(validateTimestampName, instantTime);
  }

  public static void setupSnapshotMaxCommitTimeQueryMode(JobConf jobConf, String maxInstantTime) {
    setUpScanMode(jobConf);
    String validateTimestampName =
        String.format(HoodieHiveUtils.HOODIE_CONSUME_COMMIT, HoodieTestUtils.RAW_TRIPS_TEST_NAME);
    jobConf.set(validateTimestampName, maxInstantTime);
  }

  public static void setupSnapshotScanMode(JobConf jobConf) {
    setupSnapshotScanMode(jobConf, false);
  }

  private static void setupSnapshotScanMode(JobConf jobConf, boolean includePending) {
    setUpScanMode(jobConf);
    String includePendingCommitsName =
        String.format(HoodieHiveUtils.HOODIE_CONSUME_PENDING_COMMITS, HoodieTestUtils.RAW_TRIPS_TEST_NAME);
    jobConf.setBoolean(includePendingCommitsName, includePending);
  }

  private static void setUpScanMode(JobConf jobConf) {
    String modePropertyName =
        String.format(HoodieHiveUtils.HOODIE_CONSUME_MODE_PATTERN, HoodieTestUtils.RAW_TRIPS_TEST_NAME);
    jobConf.set(modePropertyName, HoodieHiveUtils.SNAPSHOT_SCAN_MODE);
  }

  public static File prepareParquetTable(java.nio.file.Path basePath, HoodieSchema schema, int numberOfFiles,
                                         int numberOfRecords, String commitNumber) throws IOException {
    return prepareParquetTable(basePath, schema, numberOfFiles, numberOfRecords, commitNumber, HoodieTableType.COPY_ON_WRITE);
  }

  public static File prepareParquetTable(java.nio.file.Path basePath, HoodieSchema schema, int numberOfFiles,
                                         int numberOfRecords, String commitNumber, HoodieTableType tableType) throws IOException {
    HoodieTestUtils.init(HoodieTestUtils.getDefaultStorageConf(), basePath.toString(), tableType, HoodieFileFormat.PARQUET);

    java.nio.file.Path partitionPath = basePath.resolve(Paths.get("2016", "05", "01"));
    setupPartition(basePath, partitionPath);

    createData(schema, partitionPath, numberOfFiles, numberOfRecords, commitNumber);

    return partitionPath.toFile();
  }

  public static File prepareSimpleParquetTable(java.nio.file.Path basePath, HoodieSchema schema, int numberOfFiles,
                                               int numberOfRecords, String commitNumber) throws Exception {
    return prepareSimpleParquetTable(basePath, schema, numberOfFiles, numberOfRecords, commitNumber, HoodieTableType.COPY_ON_WRITE);
  }

  public static File prepareSimpleParquetTable(java.nio.file.Path basePath, HoodieSchema schema, int numberOfFiles,
                                               int numberOfRecords, String commitNumber, HoodieTableType tableType) throws Exception {
    return prepareSimpleParquetTable(basePath, schema, numberOfFiles, numberOfRecords, commitNumber, tableType, "2016", "05", "01");
  }

  public static File prepareSimpleParquetTable(java.nio.file.Path basePath, HoodieSchema schema, int numberOfFiles,
                                               int numberOfRecords, String commitNumber, HoodieTableType tableType, String year, String month, String date) throws Exception {
    HoodieTestUtils.init(HoodieTestUtils.getDefaultStorageConf(), basePath.toString(), tableType, HoodieFileFormat.PARQUET);

    java.nio.file.Path partitionPath = basePath.resolve(Paths.get(year, month, date));
    setupPartition(basePath, partitionPath);

    createSimpleData(schema, partitionPath, numberOfFiles, numberOfRecords, commitNumber);

    return partitionPath.toFile();
  }

  public static File prepareNonPartitionedParquetTable(java.nio.file.Path basePath, HoodieSchema schema, int numberOfFiles,
                                                       int numberOfRecords, String commitNumber) throws IOException {
    return prepareNonPartitionedParquetTable(basePath, schema, numberOfFiles, numberOfRecords, commitNumber, HoodieTableType.COPY_ON_WRITE);
  }

  public static File prepareNonPartitionedParquetTable(java.nio.file.Path basePath, HoodieSchema schema, int numberOfFiles,
                                                       int numberOfRecords, String commitNumber, HoodieTableType tableType) throws IOException {
    HoodieTestUtils.init(HoodieTestUtils.getDefaultStorageConf(), basePath.toString(), tableType, HoodieFileFormat.PARQUET);
    createData(schema, basePath, numberOfFiles, numberOfRecords, commitNumber);
    return basePath.toFile();
  }

  public static List<File> prepareMultiPartitionedParquetTable(java.nio.file.Path basePath, HoodieSchema schema,
                                                               int numberPartitions, int numberOfRecordsPerPartition, String commitNumber, HoodieTableType tableType) throws IOException {
    List<File> result = new ArrayList<>();
    HoodieTestUtils.init(HoodieTestUtils.getDefaultStorageConf(), basePath.toString(), tableType, HoodieFileFormat.PARQUET);
    for (int i = 0; i < numberPartitions; i++) {
      java.nio.file.Path partitionPath = basePath.resolve(Paths.get(2016 + i + "", "05", "01"));
      setupPartition(basePath, partitionPath);

      createData(schema, partitionPath, 1, numberOfRecordsPerPartition, commitNumber);

      result.add(partitionPath.toFile());
    }
    return result;
  }

  private static void createData(HoodieSchema schema, java.nio.file.Path partitionPath, int numberOfFiles, int numberOfRecords,
                                 String commitNumber) throws IOException {
    AvroParquetWriter parquetWriter;
    for (int i = 0; i < numberOfFiles; i++) {
      String fileId = FSUtils.makeBaseFileName(commitNumber, TEST_WRITE_TOKEN, "fileid" + i, HoodieFileFormat.PARQUET.getFileExtension());
      parquetWriter = new AvroParquetWriter(new Path(partitionPath.resolve(fileId).toString()), schema.toAvroSchema());
      try {
        for (GenericRecord record : generateAvroRecords(schema, numberOfRecords, commitNumber, fileId)) {
          parquetWriter.write(record);
        }
      } finally {
        parquetWriter.close();
      }
    }
  }

  private static void createSimpleData(HoodieSchema schema, java.nio.file.Path partitionPath, int numberOfFiles, int numberOfRecords, String commitNumber) throws Exception {
    AvroParquetWriter parquetWriter;
    for (int i = 0; i < numberOfFiles; i++) {
      String fileId = FSUtils.makeBaseFileName(commitNumber, "1", "fileid" + i, HoodieFileFormat.PARQUET.getFileExtension());
      parquetWriter = new AvroParquetWriter(new Path(partitionPath.resolve(fileId).toString()), schema.toAvroSchema());
      try {
        List<IndexedRecord> records = SchemaTestUtil.generateTestRecords(0, numberOfRecords);
        HoodieSchema hoodieFieldsSchema = HoodieSchemaUtils.addMetadataFields(schema);
        for (IndexedRecord record : records) {
          GenericRecord p = HoodieAvroUtils.rewriteRecord((GenericRecord) record, hoodieFieldsSchema.toAvroSchema());
          p.put(HoodieRecord.RECORD_KEY_METADATA_FIELD, UUID.randomUUID().toString());
          p.put(HoodieRecord.PARTITION_PATH_METADATA_FIELD, "0000/00/00");
          p.put(HoodieRecord.COMMIT_TIME_METADATA_FIELD, commitNumber);
          parquetWriter.write(p);
        }
      } finally {
        parquetWriter.close();
      }
    }
  }

  private static Iterable<? extends GenericRecord> generateAvroRecords(HoodieSchema schema, int numberOfRecords,
                                                                       String instantTime, String fileId) throws IOException {
    List<GenericRecord> records = new ArrayList<>(numberOfRecords);
    for (int i = 0; i < numberOfRecords; i++) {
      records.add(SchemaTestUtil.generateAvroRecordFromJson(schema, i, instantTime, fileId));
    }
    return records;
  }

  public static void simulateParquetUpdates(File directory, HoodieSchema schema, String originalCommit,
                                            int totalNumberOfRecords, int numberOfRecordsToUpdate, String newCommit) throws IOException {
    File fileToUpdate = Objects.requireNonNull(directory.listFiles((dir, name) -> name.endsWith("parquet")))[0];
    String fileId = FSUtils.getFileId(fileToUpdate.getName());
    File dataFile = new File(directory,
        FSUtils.makeBaseFileName(newCommit, TEST_WRITE_TOKEN, fileId, HoodieFileFormat.PARQUET.getFileExtension()));
    try (AvroParquetWriter parquetWriter = new AvroParquetWriter(new Path(dataFile.getAbsolutePath()), schema.toAvroSchema())) {
      for (GenericRecord record : generateAvroRecords(schema, totalNumberOfRecords, originalCommit, fileId)) {
        if (numberOfRecordsToUpdate > 0) {
          // update this record
          record.put(HoodieRecord.COMMIT_TIME_METADATA_FIELD, newCommit);
          String oldSeqNo = (String) record.get(HoodieRecord.COMMIT_SEQNO_METADATA_FIELD);
          record.put(HoodieRecord.COMMIT_SEQNO_METADATA_FIELD,
              oldSeqNo.replace(originalCommit, newCommit));
          numberOfRecordsToUpdate--;
        }
        parquetWriter.write(record);
      }
    }
  }

  public static HoodieLogFormat.Writer writeRollback(File partitionDir, HoodieStorage storage,
                                                     String fileId,
                                                     String baseCommit,
                                                     String newCommit, String rolledBackInstant,
                                                     int logVersion)
      throws InterruptedException, IOException {
    HoodieLogFormat.Writer writer =
        HoodieLogFormatWriter.builder()
            .withParentPath(new StoragePath(partitionDir.getPath()))
            .withLogFileId(fileId)
            .withInstantTime(baseCommit)
            .withStorage(storage)
            .withLogVersion(logVersion)
            .withFileExtension(HoodieLogFile.DELTA_EXTENSION)
            .build();
    // generate metadata
    Map<HoodieLogBlock.HeaderMetadataType, String> header = new HashMap<>();
    header.put(HoodieLogBlock.HeaderMetadataType.INSTANT_TIME, newCommit);
    header.put(HoodieLogBlock.HeaderMetadataType.TARGET_INSTANT_TIME, rolledBackInstant);
    header.put(HoodieLogBlock.HeaderMetadataType.COMMAND_BLOCK_TYPE,
        String.valueOf(HoodieCommandBlock.HoodieCommandBlockTypeEnum.ROLLBACK_BLOCK.ordinal()));
    // if update belongs to an existing log file
    writer.appendBlock(new HoodieCommandBlock(header));
    return writer;
  }

  public static HoodieLogFormat.Writer writeDataBlockToLogFile(File partitionDir,
                                                               HoodieStorage storage,
                                                               HoodieSchema schema, String fileId,
                                                               String baseCommit, String newCommit,
                                                               int numberOfRecords, int offset,
                                                               int logVersion)
      throws IOException, InterruptedException {
    return writeDataBlockToLogFile(partitionDir, storage, schema, fileId, baseCommit, newCommit,
        numberOfRecords, offset, logVersion, HoodieLogBlock.HoodieLogBlockType.AVRO_DATA_BLOCK);
  }

  public static HoodieLogFormat.Writer writeDataBlockToLogFile(File partitionDir,
                                                               HoodieStorage storage,
                                                               HoodieSchema schema, String fileId,
                                                               String baseCommit, String newCommit,
                                                               int numberOfRecords, int offset,
                                                               int logVersion,
                                                               HoodieLogBlock.HoodieLogBlockType logBlockType)
      throws InterruptedException, IOException {
    HoodieLogFormat.Writer writer =
        HoodieLogFormatWriter.builder()
            .withParentPath(new StoragePath(partitionDir.getPath()))
            .withFileExtension(HoodieLogFile.DELTA_EXTENSION)
            .withLogFileId(fileId)
            .withLogVersion(logVersion)
            .withInstantTime(newCommit)
            .withStorage(storage)
            .build();
    List<IndexedRecord> records = new ArrayList<>();
    for (int i = offset; i < offset + numberOfRecords; i++) {
      records.add(SchemaTestUtil.generateAvroRecordFromJson(schema, i, newCommit, "fileid0"));
    }
    Schema writeSchema = records.get(0).getSchema();
    Map<HoodieLogBlock.HeaderMetadataType, String> header = new HashMap<>();
    header.put(HoodieLogBlock.HeaderMetadataType.INSTANT_TIME, newCommit);
    header.put(HoodieLogBlock.HeaderMetadataType.SCHEMA, writeSchema.toString());
    HoodieDataBlock dataBlock = null;
    List<HoodieRecord> hoodieRecords = records.stream().map(HoodieAvroIndexedRecord::new).collect(Collectors.toList());
    if (logBlockType == HoodieLogBlock.HoodieLogBlockType.HFILE_DATA_BLOCK) {
      dataBlock = new HoodieHFileDataBlock(
          hoodieRecords, header, HFILE_COMPRESSION_ALGORITHM_NAME.defaultValue(), writer.getLogFile().getPath());
    } else if (logBlockType == HoodieLogBlock.HoodieLogBlockType.PARQUET_DATA_BLOCK) {
      dataBlock = new HoodieParquetDataBlock(hoodieRecords, header,
          HoodieRecord.RECORD_KEY_METADATA_FIELD, "zstd", 0.1, true);
    } else {
      dataBlock = new HoodieAvroDataBlock(
          hoodieRecords, header, HoodieRecord.RECORD_KEY_METADATA_FIELD);
    }
    writer.appendBlock(dataBlock);
    return writer;
  }

  public static HoodieLogFormat.Writer writeRollbackBlockToLogFile(File partitionDir,
                                                                   HoodieStorage storage,
                                                                   HoodieSchema schema,
                                                                   String fileId, String baseCommit,
                                                                   String newCommit,
                                                                   String oldCommit, int logVersion)
      throws InterruptedException, IOException {
    HoodieLogFormat.Writer writer =
        HoodieLogFormatWriter.builder()
            .withParentPath(new StoragePath(partitionDir.getPath()))
            .withFileExtension(HoodieLogFile.DELTA_EXTENSION)
            .withLogFileId(fileId)
            .withInstantTime(baseCommit)
            .withLogVersion(logVersion).withStorage(storage).build();

    Map<HoodieLogBlock.HeaderMetadataType, String> header = new HashMap<>();
    header.put(HoodieLogBlock.HeaderMetadataType.INSTANT_TIME, newCommit);
    header.put(HoodieLogBlock.HeaderMetadataType.SCHEMA, schema.toString());
    header.put(HoodieLogBlock.HeaderMetadataType.TARGET_INSTANT_TIME, oldCommit);
    header.put(HoodieLogBlock.HeaderMetadataType.COMMAND_BLOCK_TYPE,
        String.valueOf(HoodieCommandBlock.HoodieCommandBlockTypeEnum.ROLLBACK_BLOCK.ordinal()));
    HoodieCommandBlock rollbackBlock = new HoodieCommandBlock(header);
    writer.appendBlock(rollbackBlock);
    return writer;
  }

  public static void setProjectFieldsForInputFormat(JobConf jobConf,
                                                    HoodieSchema schema, String hiveColumnTypes) {
    List<HoodieSchemaField> fields = schema.getFields();
    String names = fields.stream().map(HoodieSchemaField::name).collect(Collectors.joining(","));
    String positions = fields.stream().map(f -> String.valueOf(f.pos())).collect(Collectors.joining(","));
    Configuration conf = HoodieTestUtils.getDefaultStorageConf().unwrap();

    String hiveColumnNames = fields.stream().map(HoodieSchemaField::name)
        .filter(name -> !name.equalsIgnoreCase("datestr")).collect(Collectors.joining(","));
    hiveColumnNames = hiveColumnNames + ",datestr";
    String modifiedHiveColumnTypes = HoodieSchemaUtils.addMetadataColumnTypes(hiveColumnTypes);
    modifiedHiveColumnTypes = modifiedHiveColumnTypes + ",string";
    jobConf.set(hive_metastoreConstants.META_TABLE_COLUMNS, hiveColumnNames);
    jobConf.set(hive_metastoreConstants.META_TABLE_COLUMN_TYPES, modifiedHiveColumnTypes);
    // skip choose hoodie meta_columns, only choose one origin column to trigger HUDI-1722
    jobConf.set(ColumnProjectionUtils.READ_COLUMN_NAMES_CONF_STR, names.split(",")[5]);
    jobConf.set(ColumnProjectionUtils.READ_COLUMN_IDS_CONF_STR, positions.split(",")[5]);
    jobConf.set(hive_metastoreConstants.META_TABLE_PARTITION_COLUMNS, "datestr");
    conf.set(hive_metastoreConstants.META_TABLE_COLUMNS, hiveColumnNames);
    // skip choose hoodie meta_columns, only choose one origin column to trigger HUDI-1722
    conf.set(ColumnProjectionUtils.READ_COLUMN_NAMES_CONF_STR, names.split(",")[5]);
    conf.set(ColumnProjectionUtils.READ_COLUMN_IDS_CONF_STR, positions.split(",")[5]);
    conf.set(hive_metastoreConstants.META_TABLE_PARTITION_COLUMNS, "datestr");
    conf.set(hive_metastoreConstants.META_TABLE_COLUMN_TYPES, modifiedHiveColumnTypes);
    jobConf.addResource(conf);
  }

  public static void setPropsForInputFormat(JobConf jobConf,
                                            HoodieSchema schema, String hiveColumnTypes) {
    List<HoodieSchemaField> fields = schema.getFields();
    String names = fields.stream().map(HoodieSchemaField::name).collect(Collectors.joining(","));
    String positions = fields.stream().map(f -> String.valueOf(f.pos())).collect(Collectors.joining(","));
    Configuration conf = HoodieTestUtils.getDefaultStorageConf().unwrap();

    String hiveColumnNames = fields.stream().map(HoodieSchemaField::name)
        .filter(name -> !name.equalsIgnoreCase("datestr")).collect(Collectors.joining(","));
    hiveColumnNames = hiveColumnNames + ",datestr";
    String modifiedHiveColumnTypes = HoodieSchemaUtils.addMetadataColumnTypes(hiveColumnTypes);
    modifiedHiveColumnTypes = modifiedHiveColumnTypes + ",string";
    jobConf.set(hive_metastoreConstants.META_TABLE_COLUMNS, hiveColumnNames);
    jobConf.set(hive_metastoreConstants.META_TABLE_COLUMN_TYPES, modifiedHiveColumnTypes);
    jobConf.set(ColumnProjectionUtils.READ_COLUMN_NAMES_CONF_STR, names);
    jobConf.set(ColumnProjectionUtils.READ_COLUMN_IDS_CONF_STR, positions);
    jobConf.set(hive_metastoreConstants.META_TABLE_PARTITION_COLUMNS, "datestr");
    conf.set(hive_metastoreConstants.META_TABLE_COLUMNS, hiveColumnNames);
    conf.set(ColumnProjectionUtils.READ_COLUMN_NAMES_CONF_STR, names);
    conf.set(ColumnProjectionUtils.READ_COLUMN_IDS_CONF_STR, positions);
    conf.set(hive_metastoreConstants.META_TABLE_PARTITION_COLUMNS, "datestr");
    conf.set(hive_metastoreConstants.META_TABLE_COLUMN_TYPES, modifiedHiveColumnTypes);
    jobConf.addResource(conf);
  }

  public static void setupPartition(java.nio.file.Path basePath, java.nio.file.Path partitionPath) throws IOException {
    Files.createDirectories(partitionPath);

    // Create partition metadata to properly setup table's partition
    try (RawLocalFileSystem lfs = new RawLocalFileSystem()) {
      lfs.setConf(HoodieTestUtils.getDefaultStorageConf().unwrap());

      HoodiePartitionMetadata partitionMetadata =
          new HoodiePartitionMetadata(
              HoodieStorageUtils.getStorage(String.valueOf(basePath),
                  HadoopFSUtils.getStorageConf(new LocalFileSystem(lfs).getConf())),
              "0",
              new StoragePath(basePath.toAbsolutePath().toString()),
              new StoragePath(partitionPath.toAbsolutePath().toString()),
              Option.of(HoodieFileFormat.PARQUET));

      partitionMetadata.trySave(basePath.toAbsolutePath().relativize(partitionPath.toAbsolutePath()).toString());
    }
  }

  /** A shredded variant schema whose typed_value carries one string field {@code key}. */
  static HoodieSchema.Variant shreddedVariantSchema() {
    return HoodieSchema.createVariantShreddedObject(null, null, null,
        Collections.singletonMap("key", HoodieSchema.create(HoodieSchemaType.STRING)));
  }

  /** Writes a one-row parquet file with an {@code id} column and a {@code v} variant column, shredded or not. */
  public static StoragePath writeVariantParquetFile(java.nio.file.Path dir, String fileName, boolean shredded) throws IOException {
    return writeVariantParquetFile(dir, fileName, shredded, false);
  }

  /**
   * As {@link #writeVariantParquetFile(java.nio.file.Path, String, boolean)}, optionally adding a
   * {@code ts} column stored as an INT96 primitive: the encoding Spark gives timestamps by default,
   * which the avro converter refuses to read back.
   */
  public static StoragePath writeVariantParquetFile(java.nio.file.Path dir, String fileName, boolean shredded,
                                                    boolean withInt96Timestamp) throws IOException {
    HoodieSchema.Variant variantSchema = shredded ? shreddedVariantSchema() : HoodieSchema.createVariant();
    HoodieSchema timestampSchema = HoodieSchema.createFixed("ts_fixed", null, null, 12);
    List<HoodieSchemaField> fields = new ArrayList<>(Arrays.asList(
        HoodieSchemaField.of("id", HoodieSchema.create(HoodieSchemaType.INT)),
        HoodieSchemaField.of("v", variantSchema)));
    if (withInt96Timestamp) {
      fields.add(HoodieSchemaField.of("ts", timestampSchema));
    }
    HoodieSchema writeSchema = HoodieSchema.createRecord("TestRecord", null, null, fields);
    java.nio.file.Path file = dir.resolve(fileName);
    Path path = new Path(file.toString());
    try (ParquetWriter<GenericRecord> writer = withInt96Timestamp
        ? new Int96TimestampWriterBuilder(path, writeSchema.toAvroSchema()).withConf(new Configuration()).build()
        : AvroParquetWriter.<GenericRecord>builder(path).withSchema(writeSchema.toAvroSchema()).withConf(new Configuration()).build()) {
      GenericRecord record = new GenericData.Record(writeSchema.toAvroSchema());
      record.put("id", 1);
      record.put("v", variantValue(variantSchema, shredded));
      if (withInt96Timestamp) {
        record.put("ts", new GenericData.Fixed(timestampSchema.toAvroSchema(), new byte[12]));
      }
      writer.write(record);
    }
    return new StoragePath(file.toUri().toString());
  }

  /**
   * Writes avro records with the {@code ts} column typed as an INT96 primitive in the parquet schema,
   * since parquet-avro before 1.13 ignores {@code parquet.avro.writeFixedAsInt96} and writes a fixed.
   */
  private static class Int96TimestampWriterBuilder extends ParquetWriter.Builder<GenericRecord, Int96TimestampWriterBuilder> {
    private final Schema avroSchema;

    private Int96TimestampWriterBuilder(Path file, Schema avroSchema) {
      super(file);
      this.avroSchema = avroSchema;
    }

    @Override
    protected Int96TimestampWriterBuilder self() {
      return this;
    }

    @Override
    protected WriteSupport<GenericRecord> getWriteSupport(Configuration conf) {
      MessageType converted = new AvroSchemaConverter(conf).convert(avroSchema);
      List<Type> fields = converted.getFields().stream()
          .map(field -> field.getName().equals("ts") ? Types.required(PrimitiveTypeName.INT96).named("ts") : field)
          .collect(Collectors.toList());
      return new AvroWriteSupport<>(new MessageType(converted.getName(), fields), avroSchema, GenericData.get());
    }
  }

  /**
   * Writes a one-row parquet file with an {@code id} column and a struct column {@code s} whose
   * {@code inner} member is a shredded variant: the shape both write paths produce at depth, since
   * the forced DDL reaches a variant record member at any depth on the row and the Avro path alike.
   */
  public static StoragePath writeNestedShreddedVariantParquetFile(java.nio.file.Path dir, String fileName) throws IOException {
    return writeNestedShreddedVariantParquetFile(dir, fileName, false);
  }

  /**
   * As {@link #writeNestedShreddedVariantParquetFile(java.nio.file.Path, String)}, optionally
   * giving {@code s} a second member {@code other}: a plain struct whose only field is named
   * {@code typed_value}, i.e. a user struct that must not be mistaken for a variant group.
   */
  public static StoragePath writeNestedShreddedVariantParquetFile(java.nio.file.Path dir, String fileName,
                                                                  boolean withTypedValueSibling) throws IOException {
    HoodieSchema.Variant shreddedVariant = shreddedVariantSchema();
    HoodieSchema siblingSchema = HoodieSchema.createRecord("other_t", null, null,
        Collections.singletonList(HoodieSchemaField.of("typed_value", HoodieSchema.create(HoodieSchemaType.STRING))));
    List<HoodieSchemaField> structFields = new ArrayList<>();
    structFields.add(HoodieSchemaField.of("inner", shreddedVariant));
    if (withTypedValueSibling) {
      structFields.add(HoodieSchemaField.of("other", siblingSchema));
    }
    HoodieSchema structWithShredded = HoodieSchema.createRecord("s_t", null, null, structFields);
    HoodieSchema writeSchema = HoodieSchema.createRecord("TestRecord", null, null, Arrays.asList(
        HoodieSchemaField.of("id", HoodieSchema.create(HoodieSchemaType.INT)),
        HoodieSchemaField.of("s", structWithShredded)));
    java.nio.file.Path file = dir.resolve(fileName);
    try (AvroParquetWriter<GenericRecord> writer =
             new AvroParquetWriter<>(new Path(file.toString()), writeSchema.toAvroSchema())) {
      GenericRecord struct = new GenericData.Record(structWithShredded.toAvroSchema());
      struct.put("inner", variantValue(shreddedVariant, true));
      if (withTypedValueSibling) {
        GenericRecord sibling = new GenericData.Record(siblingSchema.toAvroSchema());
        sibling.put("typed_value", "s1");
        struct.put("other", sibling);
      }
      GenericRecord record = new GenericData.Record(writeSchema.toAvroSchema());
      record.put("id", 1);
      record.put("s", struct);
      writer.write(record);
    }
    return new StoragePath(file.toUri().toString());
  }

  /**
   * Writes a one-row parquet file with an {@code id} column and an {@code a} column holding an
   * array of shredded variants: the shape either write path produces from a write schema that
   * declares it, a bare array element being the one position the forced DDL leaves alone on both.
   *
   * <p>parquet-avro 1.13 writes the 2-level list layout by default
   * ({@code parquet.avro.write-old-list-structure} is true unless set), so the element group is
   * named {@code array} and the shredded group sits at {@code a.array}; on the 3-level layout it
   * sits at {@code a.list.element}. Either is fine for the guard, which walks every child group.
   */
  public static StoragePath writeArrayShreddedVariantParquetFile(java.nio.file.Path dir, String fileName) throws IOException {
    return writeArrayShreddedVariantParquetFile(dir, fileName, false, false);
  }

  /**
   * As {@link #writeArrayShreddedVariantParquetFile(java.nio.file.Path, String)}, optionally
   * wrapping the element in a {@code struct<key:string, value:<variant>>}. On the 2-level layout
   * the repeated group IS that element, so its member named {@code value} is a user field holding
   * the shredded variant, not a collection level: the group must land at {@code a.value}.
   */
  public static StoragePath writeArrayShreddedVariantParquetFile(java.nio.file.Path dir, String fileName,
                                                                 boolean wrapElementInStruct) throws IOException {
    return writeArrayShreddedVariantParquetFile(dir, fileName, wrapElementInStruct, false);
  }

  /**
   * As {@link #writeArrayShreddedVariantParquetFile(java.nio.file.Path, String, boolean)}, with
   * {@code threeLevelList} switching the layout from parquet-avro's default 2-level {@code array}
   * to the 3-level {@code list}/{@code element} one, which is what the Spark row writer emits; the
   * Avro write path emits the 2-level form, so both layouts reach the guard.
   */
  public static StoragePath writeArrayShreddedVariantParquetFile(java.nio.file.Path dir, String fileName,
                                                                 boolean wrapElementInStruct,
                                                                 boolean threeLevelList) throws IOException {
    HoodieSchema.Variant shreddedVariant = shreddedVariantSchema();
    HoodieSchema elementSchema = wrapElementInStruct
        ? HoodieSchema.createRecord("a_t", null, null, Arrays.asList(
            HoodieSchemaField.of("key", HoodieSchema.create(HoodieSchemaType.STRING)),
            HoodieSchemaField.of("value", shreddedVariant)))
        : shreddedVariant;
    HoodieSchema writeSchema = HoodieSchema.createRecord("TestRecord", null, null, Arrays.asList(
        HoodieSchemaField.of("id", HoodieSchema.create(HoodieSchemaType.INT)),
        HoodieSchemaField.of("a", HoodieSchema.createArray(elementSchema))));
    Configuration conf = new Configuration();
    if (threeLevelList) {
      conf.setBoolean(AvroWriteSupport.WRITE_OLD_LIST_STRUCTURE, false);
    }
    java.nio.file.Path file = dir.resolve(fileName);
    try (ParquetWriter<GenericRecord> writer = AvroParquetWriter.<GenericRecord>builder(new Path(file.toString()))
        .withSchema(writeSchema.toAvroSchema())
        .withConf(conf)
        .build()) {
      GenericRecord element = variantValue(shreddedVariant, true);
      if (wrapElementInStruct) {
        GenericRecord wrapper = new GenericData.Record(elementSchema.toAvroSchema());
        wrapper.put("key", "k1");
        wrapper.put("value", element);
        element = wrapper;
      }
      GenericRecord record = new GenericData.Record(writeSchema.toAvroSchema());
      record.put("id", 1);
      record.put("a", Collections.singletonList(element));
      writer.write(record);
    }
    return new StoragePath(file.toUri().toString());
  }

  /**
   * Writes a one-row parquet file whose {@code a} column is a 3-level LIST with its repeated level
   * named {@code other_tuple} and a shredded variant as that level's single child. Parquet's
   * backward-compatibility rule (AvroSchemaConverter.isElementType) takes a repeated group for
   * the element only when it is named {@code array} or exactly {@code <list>_tuple}, so this level
   * is a synthetic one and the shredded group has to land at the column's own path {@code a}.
   * Nothing in Hudi writes this shape; it pins that the guard applies the rule by the list's own
   * name rather than by the suffix alone, which would have collected {@code a.element} instead.
   */
  public static StoragePath writeMisnamedTupleListShreddedVariantParquetFile(java.nio.file.Path dir, String fileName)
      throws IOException {
    MessageType schema = MessageTypeParser.parseMessageType(
        "message TestRecord {"
            + " required int32 id;"
            + " optional group a (LIST) {"
            + "   repeated group other_tuple {"
            + "     optional group element {"
            + "       optional binary metadata;"
            + "       optional binary value;"
            + "       optional int64 typed_value;"
            + "     }"
            + "   }"
            + " }"
            + "}");
    java.nio.file.Path file = dir.resolve(fileName);
    try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(new Path(file.toString()))
        .withType(schema)
        .build()) {
      Group record = new SimpleGroupFactory(schema).newGroup();
      record.add("id", 1);
      Group element = record.addGroup("a").addGroup("other_tuple").addGroup("element");
      element.add("metadata", Binary.fromConstantByteArray(new byte[] {1}));
      element.add("typed_value", 5L);
      writer.write(record);
    }
    return new StoragePath(file.toUri().toString());
  }

  /**
   * Writes a one-row parquet file with an {@code id} column and an {@code m} column holding a
   * {@code map<string, variant>} whose value is shredded: the shape either write path produces from
   * a write schema that declares it, a bare map value being the other position the forced DDL
   * leaves alone on both. A map's entry level, key and value are levels Hive's dotted paths never
   * name, so the shredded group has to land at the column's own path {@code m}.
   */
  public static StoragePath writeMapShreddedVariantParquetFile(java.nio.file.Path dir, String fileName) throws IOException {
    HoodieSchema.Variant shreddedVariant = shreddedVariantSchema();
    HoodieSchema writeSchema = HoodieSchema.createRecord("TestRecord", null, null, Arrays.asList(
        HoodieSchemaField.of("id", HoodieSchema.create(HoodieSchemaType.INT)),
        HoodieSchemaField.of("m", HoodieSchema.createMap(shreddedVariant))));
    java.nio.file.Path file = dir.resolve(fileName);
    try (AvroParquetWriter<GenericRecord> writer =
             new AvroParquetWriter<>(new Path(file.toString()), writeSchema.toAvroSchema())) {
      GenericRecord record = new GenericData.Record(writeSchema.toAvroSchema());
      record.put("id", 1);
      record.put("m", Collections.singletonMap("k1", variantValue(shreddedVariant, true)));
      writer.write(record);
    }
    return new StoragePath(file.toUri().toString());
  }

  /** A value of {@code variantSchema}: typed ({@code key = "k1"}) when asked, a residual value otherwise. */
  static GenericRecord variantValue(HoodieSchema.Variant variantSchema, boolean populateTypedValue) {
    GenericRecord variant = new GenericData.Record(variantSchema.toAvroSchema());
    variant.put("metadata", ByteBuffer.wrap(new byte[] {1}));
    if (populateTypedValue) {
      Schema typedValueSchema = HoodieAvroUtils.unwrapNullable(variantSchema.getTypedValueField().get().toAvroSchema());
      GenericRecord keyWrapper = new GenericData.Record(HoodieAvroUtils.unwrapNullable(typedValueSchema.getField("key").schema()));
      keyWrapper.put("typed_value", "k1");
      GenericRecord typedValue = new GenericData.Record(typedValueSchema);
      typedValue.put("key", keyWrapper);
      variant.put("typed_value", typedValue);
    } else {
      variant.put("value", ByteBuffer.wrap(new byte[] {0}));
    }
    return variant;
  }

  public static void setInputPath(JobConf jobConf, String inputPath) {
    jobConf.set("mapreduce.input.fileinputformat.inputdir", inputPath);
    jobConf.set("mapreduce.input.fileinputformat.inputdir", inputPath);
    jobConf.set("map.input.dir", inputPath);
  }
}
