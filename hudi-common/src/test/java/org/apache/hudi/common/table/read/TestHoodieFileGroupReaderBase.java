/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.hudi.common.table.read;

import org.apache.hudi.common.DeletedPositions;
import org.apache.hudi.common.DeletionVectorRef;
import org.apache.hudi.common.DeletionVectorSupport;
import org.apache.hudi.common.DeletionVectorWriter;
import org.apache.hudi.common.ResolvedDeletionVectors;
import org.apache.hudi.common.avro.HoodieAvroUtils;
import org.apache.hudi.common.config.HoodieCommonConfig;
import org.apache.hudi.common.config.HoodieMemoryConfig;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.config.HoodieReaderConfig;
import org.apache.hudi.common.config.HoodieStorageConfig;
import org.apache.hudi.common.config.RecordMergeMode;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.engine.HoodieEngineContext;
import org.apache.hudi.common.engine.HoodieLocalEngineContext;
import org.apache.hudi.common.engine.HoodieReaderContext;
import org.apache.hudi.common.fs.FSUtils;
import org.apache.hudi.common.model.BaseFile;
import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.model.HoodieAvroIndexedRecord;
import org.apache.hudi.common.model.HoodieBaseFile;
import org.apache.hudi.common.model.HoodieFileFormat;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.SerializableIndexedRecord;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaField;
import org.apache.hudi.common.schema.HoodieSchemaType;
import org.apache.hudi.common.schema.HoodieSchemaUtils;
import org.apache.hudi.common.schema.internal.InternalSchema;
import org.apache.hudi.common.schema.internal.convert.InternalSchemaConverter;
import org.apache.hudi.common.serialization.DefaultSerializer;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.TableSchemaResolver;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.view.FileSystemViewManager;
import org.apache.hudi.common.table.view.FileSystemViewStorageConfig;
import org.apache.hudi.common.table.view.HoodieTableFileSystemView;
import org.apache.hudi.common.testutils.HoodieTestDataGenerator;
import org.apache.hudi.common.testutils.HoodieTestUtils;
import org.apache.hudi.common.util.CollectionUtils;
import org.apache.hudi.common.util.DefaultSizeEstimator;
import org.apache.hudi.common.util.HoodieRecordSizeEstimator;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.OrderingValues;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.common.util.collection.ExternalSpillableMap;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.exception.HoodieNotSupportedException;
import org.apache.hudi.keygen.constant.KeyGeneratorOptions;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StorageConfiguration;
import org.apache.hudi.storage.StoragePath;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.IndexedRecord;
import org.apache.parquet.hadoop.ParquetInputFormat;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static org.apache.hudi.common.model.HoodieRecordMerger.PAYLOAD_BASED_MERGE_STRATEGY_UUID;
import static org.apache.hudi.common.model.WriteOperationType.INSERT;
import static org.apache.hudi.common.model.WriteOperationType.UPSERT;
import static org.apache.hudi.common.table.HoodieTableConfig.PARTITION_FIELDS;
import static org.apache.hudi.common.table.HoodieTableConfig.PAYLOAD_CLASS_NAME;
import static org.apache.hudi.common.table.HoodieTableConfig.RECORD_MERGE_MODE;
import static org.apache.hudi.common.table.HoodieTableConfig.RECORD_MERGE_STRATEGY_ID;
import static org.apache.hudi.common.testutils.HoodieTestDataGenerator.TRIP_EXAMPLE_SCHEMA;
import static org.apache.hudi.common.testutils.HoodieTestUtils.getLogFileListFromFileSlice;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.params.provider.Arguments.arguments;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

/**
 * Tests {@link HoodieFileGroupReader} with different engines
 */
public abstract class TestHoodieFileGroupReaderBase<T> {
  private static final List<HoodieFileFormat> DEFAULT_SUPPORTED_FILE_FORMATS = Arrays.asList(HoodieFileFormat.PARQUET, HoodieFileFormat.ORC);
  protected static List<HoodieFileFormat> supportedFileFormats;
  private static final String KEY_FIELD_NAME = "_row_key";
  protected static final String ORDERING_FIELD_NAME = "timestamp";
  private static final String PARTITION_FIELD_NAME = "partition_path";
  private static final String RIDER_FIELD_NAME = "rider";
  @TempDir
  protected java.nio.file.Path tempDir;

  public abstract StorageConfiguration<?> getStorageConf();

  public abstract String getBasePath();

  public abstract HoodieReaderContext<T> getHoodieReaderContext(String tablePath, HoodieSchema schema, StorageConfiguration<?> storageConf, HoodieTableMetaClient metaClient);

  public abstract String getCustomPayload();

  public abstract void commitProcessedRecordsToTable(List<HoodieRecord> recordList,
                                     String operation,
                                     boolean firstCommit,
                                     Map<String, String> writeConfigs,
                                     String schemaStr);

  public void commitToTable(List<HoodieRecord> recordList,
                            String operation,
                            boolean firstCommit,
                            Map<String, String> writeConfigs,
                            String schemaStr) {
    boolean isLance = writeConfigs.getOrDefault(HoodieTableConfig.BASE_FILE_FORMAT.key(), HoodieFileFormat.PARQUET.name()).equalsIgnoreCase(HoodieFileFormat.LANCE.name());
    if (isLance) {
      // Currently we have some extra steps for preprocessing records for lance
      // This is due to Lance format version 2.1 not supporting MAP types as well as requiring nested fields to be nullable
      HoodieSchema originalSchema = HoodieSchema.parse(schemaStr);
      HoodieSchema processedSchema = makeNestedFieldsNullable(removeMapsFromSchema(originalSchema));
      List<HoodieRecord> updatedRecords = recordList.stream().map(hoodieRecord -> {
        try {
          return hoodieRecord.toIndexedRecord(originalSchema, CollectionUtils.emptyProps()).map(originalRecord -> {
            IndexedRecord processedRecord = removeMapsFromRecord((GenericRecord) originalRecord.getData(), processedSchema);
            return (HoodieRecord) new HoodieAvroIndexedRecord(hoodieRecord.getKey(), processedRecord);
          }).orElse(hoodieRecord);
        } catch (IOException e) {
          throw new UncheckedIOException(e);
        }
      }).collect(Collectors.toList());
      commitProcessedRecordsToTable(updatedRecords, operation, firstCommit, writeConfigs, processedSchema.toString());
    } else {
      commitProcessedRecordsToTable(recordList, operation, firstCommit, writeConfigs, schemaStr);
    }
  }

  private HoodieSchema removeMapsFromSchema(HoodieSchema schema) {
    HoodieSchemaType type = schema.getType();

    switch (type) {
      case RECORD:
        List<HoodieSchemaField> newFields = new ArrayList<>();
        for (HoodieSchemaField field : schema.getFields()) {
          HoodieSchema fieldSchema = field.schema();
          // Skip map fields entirely
          if (fieldSchema.getNonNullType().getType() != HoodieSchemaType.MAP) {
            HoodieSchema processedFieldSchema = removeMapsFromSchema(fieldSchema);
            HoodieSchemaField newField = HoodieSchemaField.of(
                field.name(),
                processedFieldSchema,
                field.doc().orElse(null),
                field.defaultVal().orElse(null),
                field.order()
            );
            // Copy field properties
            for (Map.Entry<String, Object> prop : field.getObjectProps().entrySet()) {
              newField.addProp(prop.getKey(), prop.getValue());
            }
            newFields.add(newField);
          }
        }
        return HoodieSchema.createRecord(
            schema.getName(),
            schema.getDoc().orElse(null),
            schema.getNamespace().orElse(null),
            newFields
        );
      case UNION:
        List<HoodieSchema> newUnionSchemas = new ArrayList<>();
        for (HoodieSchema unionSchema : schema.getTypes()) {
          if (unionSchema.getType() != HoodieSchemaType.MAP) {
            newUnionSchemas.add(removeMapsFromSchema(unionSchema));
          }
        }
        return HoodieSchema.createUnion(newUnionSchemas);
      case ARRAY:
        HoodieSchema elementSchema = schema.getElementType();
        HoodieSchema newElementSchema = removeMapsFromSchema(elementSchema);
        return HoodieSchema.createArray(newElementSchema);
      case MAP:
        // Return null for map types - they should be filtered out by the caller
        throw new IllegalStateException("Map types should be filtered out by the caller");
      default:
        // Primitive types, return as-is
        return schema;
    }
  }

  private HoodieSchema makeNestedFieldsNullable(HoodieSchema schema) {
    return makeNestedFieldsNullableRecursive(schema);
  }

  private HoodieSchema makeNestedFieldsNullableRecursive(HoodieSchema schema) {
    HoodieSchemaType type = schema.getType();

    switch (type) {
      case RECORD:
        List<HoodieSchemaField> newFields = new ArrayList<>();
        for (HoodieSchemaField field : schema.getFields()) {
          HoodieSchema fieldSchema = field.schema();
          HoodieSchema processedFieldSchema = makeNestedFieldsNullableRecursive(fieldSchema);

          // Make all struct fields nullable for Lance
          if (processedFieldSchema.getNonNullType().getType() == HoodieSchemaType.RECORD
              && !processedFieldSchema.isNullable()) {
            processedFieldSchema = HoodieSchema.createNullable(processedFieldSchema);
          }

          HoodieSchemaField newField = HoodieSchemaField.of(
              field.name(),
              processedFieldSchema,
              field.doc().orElse(null),
              field.defaultVal().orElse(null),
              field.order()
          );
          // Copy field properties
          for (Map.Entry<String, Object> prop : field.getObjectProps().entrySet()) {
            newField.addProp(prop.getKey(), prop.getValue());
          }
          newFields.add(newField);
        }
        return HoodieSchema.createRecord(
            schema.getName(),
            schema.getDoc().orElse(null),
            schema.getNamespace().orElse(null),
            newFields
        );
      case UNION:
        List<HoodieSchema> newUnionSchemas = new ArrayList<>();
        for (HoodieSchema unionSchema : schema.getTypes()) {
          newUnionSchemas.add(makeNestedFieldsNullableRecursive(unionSchema));
        }
        return HoodieSchema.createUnion(newUnionSchemas);
      case ARRAY:
        HoodieSchema elementSchema = schema.getElementType();
        HoodieSchema newElementSchema = makeNestedFieldsNullableRecursive(elementSchema);

        // Make struct array elements nullable for Lance
        if (newElementSchema.getNonNullType().getType() == HoodieSchemaType.RECORD
            && !newElementSchema.isNullable()) {
          newElementSchema = HoodieSchema.createNullable(newElementSchema);
        }

        return HoodieSchema.createArray(newElementSchema);
      default:
        // Primitive types, return as-is
        return schema;
    }
  }

  private GenericRecord removeMapsFromRecord(GenericRecord record, HoodieSchema schema) {
    return removeMapsFromRecordWithSchema(record, record.getSchema(), schema.toAvroSchema());
  }

  private GenericRecord removeMapsFromRecordWithSchema(GenericRecord record, Schema originalSchema, Schema targetSchema) {
    GenericRecord newRecord = new GenericData.Record(targetSchema);

    for (Schema.Field targetField : targetSchema.getFields()) {
      String fieldName = targetField.name();
      Schema.Field originalField = originalSchema.getField(fieldName);

      if (originalField != null) {
        Object value = record.get(originalField.pos());
        Object processedValue = removeMapsFromValue(value, originalField.schema(), targetField.schema());
        newRecord.put(targetField.pos(), processedValue);
      }
    }

    return newRecord;
  }

  private Object removeMapsFromValue(Object value, Schema originalSchema, Schema targetSchema) {
    if (value == null) {
      return null;
    }

    Schema.Type originalType = HoodieAvroUtils.unwrapNullable(originalSchema).getType();
    Schema unwrappedTargetSchema = HoodieAvroUtils.unwrapNullable(targetSchema);

    switch (originalType) {
      case RECORD:
        return removeMapsFromRecordWithSchema((GenericRecord) value, HoodieAvroUtils.unwrapNullable(originalSchema), unwrappedTargetSchema);
      case ARRAY:
        List<Object> originalList = (List<Object>) value;
        Schema originalElementSchema = HoodieAvroUtils.unwrapNullable(originalSchema).getElementType();
        Schema targetElementSchema = unwrappedTargetSchema.getElementType();
        return originalList.stream().map(element -> removeMapsFromValue(element, originalElementSchema, targetElementSchema)).collect(Collectors.toList());
      case MAP:
        return null;
      default:
        // Primitive types and other types, return as-is
        return value;
    }
  }

  public void commitToTable(List<HoodieRecord> recordList,
                            String operation,
                            boolean firstCommit,
                            Map<String, String> writeConfigs) {
    commitToTable(recordList, operation, firstCommit, writeConfigs, TRIP_EXAMPLE_SCHEMA);
  }

  public abstract void assertRecordsEqual(HoodieSchema schema, T expected, T actual);

  public abstract void assertRecordMatchesSchema(HoodieSchema schema, T record);

  public abstract HoodieTestDataGenerator.SchemaEvolutionConfigs getSchemaEvolutionConfigs();

  private static Stream<Arguments> supportedBaseFileFormatArgs() {
    return supportedFileFormats.stream()
        .map(Arguments::of);
  }

  private static Stream<Arguments> testArguments() {
    boolean supportsORC = supportedFileFormats.contains(HoodieFileFormat.ORC);
    boolean supportsLance = supportedFileFormats.contains(HoodieFileFormat.LANCE);
    List<Arguments> args = new ArrayList<>();
    if (supportsORC) {
      args.add(arguments(RecordMergeMode.COMMIT_TIME_ORDERING, HoodieFileFormat.ORC, "avro", false));
      args.add(arguments(RecordMergeMode.EVENT_TIME_ORDERING, HoodieFileFormat.ORC, "avro", true));
    }
    if (supportsLance) {
      args.add(arguments(RecordMergeMode.COMMIT_TIME_ORDERING, HoodieFileFormat.LANCE, "avro", false));
      args.add(arguments(RecordMergeMode.EVENT_TIME_ORDERING, HoodieFileFormat.LANCE, "avro", true));
    }
    if (!supportsORC && !supportsLance) {
      args.add(arguments(RecordMergeMode.COMMIT_TIME_ORDERING, HoodieFileFormat.PARQUET, "avro", false));
      args.add(arguments(RecordMergeMode.EVENT_TIME_ORDERING, HoodieFileFormat.PARQUET, "avro", true));
    }
    args.add(arguments(RecordMergeMode.COMMIT_TIME_ORDERING, HoodieFileFormat.PARQUET, "parquet", true));
    args.add(arguments(RecordMergeMode.EVENT_TIME_ORDERING, HoodieFileFormat.PARQUET, "parquet", true));
    args.add(arguments(RecordMergeMode.CUSTOM, HoodieFileFormat.PARQUET, "avro", false));
    args.add(arguments(RecordMergeMode.CUSTOM, HoodieFileFormat.PARQUET, "parquet", true));

    return args.stream();
  }

  @BeforeAll
  public static void setUpClass() throws IOException {
    supportedFileFormats = new ArrayList<>(DEFAULT_SUPPORTED_FILE_FORMATS);
  }

  @ParameterizedTest
  @MethodSource("testArguments")
  public void testReadFileGroupInMergeOnReadTable(RecordMergeMode recordMergeMode, HoodieFileFormat baseFileFormat, String logDataBlockFormat, boolean populateMetaFields) throws Exception {
    Map<String, String> writeConfigs = new HashMap<>(getCommonConfigs(recordMergeMode, populateMetaFields));
    writeConfigs.put(HoodieStorageConfig.LOGFILE_DATA_BLOCK_FORMAT.key(), logDataBlockFormat);
    writeConfigs.put(HoodieTableConfig.BASE_FILE_FORMAT.key(), baseFileFormat.name());

    try (HoodieTestDataGenerator dataGen = new HoodieTestDataGenerator(0xDEEF)) {
      // One commit; reading one file group containing a base file only
      List<HoodieRecord> initialRecords = dataGen.generateInserts("001", 100);
      commitToTable(initialRecords, INSERT.value(), true, writeConfigs);
      validateOutputFromFileGroupReader(
          getStorageConf(), getBasePath(), true, 0, recordMergeMode,
          initialRecords, initialRecords, new String[]{ORDERING_FIELD_NAME});

      // Two commits; reading one file group containing a base file and a log file
      List<HoodieRecord> updates = dataGen.generateUniqueUpdates("002", 50);
      List<HoodieRecord> allRecords = mergeRecordLists(updates, initialRecords);
      List<HoodieRecord> unmergedRecords = CollectionUtils.combine(initialRecords, updates);
      commitToTable(updates, UPSERT.value(), false, writeConfigs);
      validateOutputFromFileGroupReader(
          getStorageConf(), getBasePath(), true, 1, recordMergeMode,
          allRecords, unmergedRecords, new String[]{ORDERING_FIELD_NAME});

      // Three commits; reading one file group containing a base file and two log files
      List<HoodieRecord> updates2 = dataGen.generateUniqueUpdates("003", 100);
      List<HoodieRecord> finalRecords = mergeRecordLists(updates2, allRecords);
      commitToTable(updates2, UPSERT.value(), false, writeConfigs);
      validateOutputFromFileGroupReader(
          getStorageConf(), getBasePath(), true, 2, recordMergeMode,
          finalRecords, CollectionUtils.combine(unmergedRecords, updates2), new String[]{ORDERING_FIELD_NAME});
    }
  }

  @Test
  public void testReadFileGroupWithMultipleOrderingFields() throws Exception {
    RecordMergeMode recordMergeMode = RecordMergeMode.EVENT_TIME_ORDERING;
    Map<String, String> writeConfigs = new HashMap<>(getCommonConfigs(recordMergeMode, true));
    writeConfigs.put(HoodieStorageConfig.LOGFILE_DATA_BLOCK_FORMAT.key(), "avro");
    writeConfigs.put("hoodie.datasource.write.table.type", HoodieTableType.MERGE_ON_READ.name());
    // Use two precombine values - combination of timestamp and rider
    String orderingFields = "timestamp,rider";
    writeConfigs.put(HoodieTableConfig.ORDERING_FIELDS.key(), orderingFields);
    writeConfigs.put("hoodie.payload.ordering.field", orderingFields);

    try (HoodieTestDataGenerator dataGen = new HoodieTestDataGenerator(0xDEEF)) {
      // Initial commit. rider column gets value of rider-002
      List<HoodieRecord> initialRecords = dataGen.generateInserts("002", 100);
      long initialTs = (long) ((GenericRecord) initialRecords.get(0).getData()).get("timestamp");
      commitToTable(initialRecords, INSERT.value(), true, writeConfigs);
      validateOutputFromFileGroupReader(
          getStorageConf(), getBasePath(), true, 0, recordMergeMode,
          initialRecords, initialRecords, orderingFields.split(","));

      // The updates have rider values as rider-001 and the existing records have rider values as rider-002
      // timestamp is 0 for all records so will not be considered
      // All updates in this batch will be ignored as rider values are smaller and timestamp value is same
      List<HoodieRecord> updates = dataGen.generateUniqueUpdates("001", 5, initialTs);
      List<HoodieRecord> allRecords = initialRecords;
      List<HoodieRecord> unmergedRecords = CollectionUtils.combine(updates, allRecords);
      commitToTable(updates, UPSERT.value(), false, writeConfigs);
      validateOutputFromFileGroupReader(
          getStorageConf(), getBasePath(), true, 1, recordMergeMode,
          allRecords, unmergedRecords, orderingFields.split(","));

      // The updates have rider values as rider-003 and the existing records have rider values as rider-002
      // timestamp is 0 for all records so will not be considered
      // All updates in this batch will reflect in the final records
      List<HoodieRecord> updates2 = dataGen.generateUniqueUpdates("003", 10, initialTs);
      List<HoodieRecord> finalRecords = mergeRecordLists(updates2, allRecords);
      commitToTable(updates2, UPSERT.value(), false, writeConfigs);
      validateOutputFromFileGroupReader(
          getStorageConf(), getBasePath(), true, 2, recordMergeMode,
          finalRecords, CollectionUtils.combine(unmergedRecords, updates2), orderingFields.split(","));
    }
  }

  private static Stream<Arguments> logFileOnlyCases() {
    return Stream.of(
        arguments(RecordMergeMode.COMMIT_TIME_ORDERING, "avro"),
        arguments(RecordMergeMode.EVENT_TIME_ORDERING, "parquet"),
        arguments(RecordMergeMode.CUSTOM, "avro"));
  }

  @ParameterizedTest
  @MethodSource("logFileOnlyCases")
  public void testReadLogFilesOnlyInMergeOnReadTable(RecordMergeMode recordMergeMode, String logDataBlockFormat) throws Exception {
    Map<String, String> writeConfigs = new HashMap<>(getCommonConfigs(recordMergeMode, true));
    writeConfigs.put(HoodieStorageConfig.LOGFILE_DATA_BLOCK_FORMAT.key(), logDataBlockFormat);
    // Use InMemoryIndex to generate log only mor table
    writeConfigs.put("hoodie.index.type", "INMEMORY");

    try (HoodieTestDataGenerator dataGen = new HoodieTestDataGenerator(0xDEEF)) {
      // One commit; reading one file group containing a log file only
      List<HoodieRecord> initialRecords = dataGen.generateInserts("001", 100);
      commitToTable(initialRecords, INSERT.value(), true, writeConfigs);
      validateOutputFromFileGroupReader(
          getStorageConf(), getBasePath(), false, 1, recordMergeMode,
          initialRecords, initialRecords, new String[]{ORDERING_FIELD_NAME});

      // Two commits; reading one file group containing two log files
      List<HoodieRecord> updates = dataGen.generateUniqueUpdates("002", 50);
      List<HoodieRecord> allRecords = mergeRecordLists(updates, initialRecords);
      commitToTable(updates, INSERT.value(), false, writeConfigs);
      validateOutputFromFileGroupReader(
          getStorageConf(), getBasePath(), false, 2, recordMergeMode,
          allRecords, CollectionUtils.combine(initialRecords, updates), new String[]{ORDERING_FIELD_NAME});
    }
  }

  protected static List<Pair<String, IndexedRecord>> hoodieRecordsToIndexedRecords(List<HoodieRecord> hoodieRecords, HoodieSchema schema) {
    return hoodieRecords.stream().map(r -> {
      try {
        Option<HoodieAvroIndexedRecord> avroIndexedRecordOption = r.toIndexedRecord(schema, CollectionUtils.emptyProps());
        if (avroIndexedRecordOption.isPresent()) {
          // eager deser
          avroIndexedRecordOption.get().getData().get(0);
        }
        return avroIndexedRecordOption;
      } catch (IOException e) {
        throw new RuntimeException(e);
      }
    }).filter(Option::isPresent).map(Option::get).map(r -> Pair.of(r.getRecordKey(), ((SerializableIndexedRecord) r.getData()).getData()))
        .collect(Collectors.toList());
  }

  /**
   * Write a base file with schema A, then write another base file with schema B.
   */
  @ParameterizedTest
  @MethodSource("supportedBaseFileFormatArgs")
  public void testSchemaEvolutionWhenBaseFilesWithDifferentSchema(HoodieFileFormat fileFormat) throws Exception {
    Map<String, String> writeConfigs = new HashMap<>(
        getCommonConfigs(RecordMergeMode.EVENT_TIME_ORDERING, true));
    HoodieTestDataGenerator.SchemaEvolutionConfigs schemaEvolutionConfigs = getSchemaEvolutionConfigs();
    writeConfigs.put(HoodieTableConfig.BASE_FILE_FORMAT.key(), fileFormat.name());
    if (fileFormat == HoodieFileFormat.ORC) {
      // ORC can support reading float as string, but it converts float to double to string causing differences in precision
      schemaEvolutionConfigs.floatToDoubleSupport = false;
      schemaEvolutionConfigs.floatToStringSupport = false;
    }

    try (HoodieTestDataGenerator dataGen = new HoodieTestDataGenerator(TRIP_EXAMPLE_SCHEMA, 0xDEEF)) {
      dataGen.extendSchemaBeforeEvolution(schemaEvolutionConfigs);

      // Write a base file with schema A
      List<HoodieRecord> firstRecords = dataGen.generateInsertsForPartition("001", 5, "any_partition");
      List<Pair<String, IndexedRecord>> firstIndexedRecords = hoodieRecordsToIndexedRecords(firstRecords, dataGen.getExtendedSchema());
      commitToTable(firstRecords, INSERT.value(), true, writeConfigs, dataGen.getExtendedSchema().toString());
      validateOutputFromFileGroupReaderWithNativeRecords(
          getStorageConf(), getBasePath(),
          true, 0, RecordMergeMode.EVENT_TIME_ORDERING,
          firstIndexedRecords);

      // Evolve schema
      dataGen.extendSchemaAfterEvolution(schemaEvolutionConfigs);

      // Write another base file with schema B
      List<HoodieRecord> secondRecords = dataGen.generateInsertsForPartition("002", 5, "new_partition");
      List<Pair<String, IndexedRecord>> secondIndexedRecords = hoodieRecordsToIndexedRecords(secondRecords, dataGen.getExtendedSchema());
      commitToTable(secondRecords, INSERT.value(), false, writeConfigs, dataGen.getExtendedSchema().toString());
      List<Pair<String, IndexedRecord>> mergedRecords = CollectionUtils.combine(firstIndexedRecords, secondIndexedRecords);
      validateOutputFromFileGroupReaderWithNativeRecords(
          getStorageConf(), getBasePath(),
          true, 0, RecordMergeMode.EVENT_TIME_ORDERING,
          mergedRecords);
    }
  }

  private static Stream<Arguments> testArgsForDifferentBaseAndLogFormats() {
    boolean supportsORC = supportedFileFormats.contains(HoodieFileFormat.ORC);
    boolean supportsLance = supportedFileFormats.contains(HoodieFileFormat.LANCE);
    List<Arguments> args = new ArrayList<>();

    if (supportsORC) {
      args.add(arguments(HoodieFileFormat.ORC, "avro"));
    }

    if (supportsLance) {
      args.add(arguments(HoodieFileFormat.LANCE, "avro"));
      args.add(arguments(HoodieFileFormat.LANCE, "parquet"));
    }
    args.add(arguments(HoodieFileFormat.PARQUET, "avro"));
    args.add(arguments(HoodieFileFormat.PARQUET, "parquet"));
    
    return args.stream();
  }
  
  /**
   * Write a base file with schema A, then write a log file with schema A, then write another base file with schema B.
   */
  @ParameterizedTest
  @MethodSource("testArgsForDifferentBaseAndLogFormats")
  public void testSchemaEvolutionWhenBaseFileHasDifferentSchemaThanLogFiles(HoodieFileFormat fileFormat, String logFileFormat) throws Exception {
    Map<String, String> writeConfigs = new HashMap<>(
        getCommonConfigs(RecordMergeMode.EVENT_TIME_ORDERING, true));
    writeConfigs.put(HoodieTableConfig.BASE_FILE_FORMAT.key(), fileFormat.name());
    writeConfigs.put(HoodieTableConfig.LOG_FILE_FORMAT.key(), logFileFormat);
    HoodieTestDataGenerator.SchemaEvolutionConfigs schemaEvolutionConfigs = getSchemaEvolutionConfigs();
    if (fileFormat == HoodieFileFormat.ORC) {
      // ORC can support reading float as string, but it converts float to double to string causing differences in precision
      schemaEvolutionConfigs.floatToDoubleSupport = false;
      schemaEvolutionConfigs.floatToStringSupport = false;
    }

    try (HoodieTestDataGenerator dataGen = new HoodieTestDataGenerator(TRIP_EXAMPLE_SCHEMA, 0xDEEF)) {
      dataGen.extendSchemaBeforeEvolution(schemaEvolutionConfigs);

      // Write a base file with schema A
      List<HoodieRecord> firstRecords = dataGen.generateInsertsForPartition("001", 10, "any_partition");
      List<Pair<String, IndexedRecord>> firstIndexedRecords = hoodieRecordsToIndexedRecords(firstRecords, dataGen.getExtendedSchema());
      commitToTable(firstRecords, INSERT.value(), true, writeConfigs, dataGen.getExtendedSchema().toString());
      validateOutputFromFileGroupReaderWithNativeRecords(
          getStorageConf(), getBasePath(),
          true, 0, RecordMergeMode.EVENT_TIME_ORDERING,
          firstIndexedRecords);

      // Write a log file with schema A
      List<HoodieRecord> secondRecords = dataGen.generateUniqueUpdates("002", 5);
      List<Pair<String, IndexedRecord>> secondIndexedRecords = hoodieRecordsToIndexedRecords(secondRecords, dataGen.getExtendedSchema());
      commitToTable(secondRecords, UPSERT.value(), false, writeConfigs, dataGen.getExtendedSchema().toString());
      List<Pair<String, IndexedRecord>> mergedRecords = mergeIndexedRecordLists(secondIndexedRecords, firstIndexedRecords);
      validateOutputFromFileGroupReaderWithNativeRecords(
          getStorageConf(), getBasePath(),
          true, 1, RecordMergeMode.EVENT_TIME_ORDERING,
          mergedRecords);

      // Evolve schema
      dataGen.extendSchemaAfterEvolution(schemaEvolutionConfigs);

      // Write another base file with schema B
      List<HoodieRecord> thirdRecords = dataGen.generateInsertsForPartition("003", 5, "new_partition");
      List<Pair<String, IndexedRecord>> thirdIndexedRecords = hoodieRecordsToIndexedRecords(thirdRecords, dataGen.getExtendedSchema());
      commitToTable(thirdRecords, INSERT.value(), false, writeConfigs, dataGen.getExtendedSchema().toString());
      mergedRecords = CollectionUtils.combine(mergedRecords, thirdIndexedRecords);
      validateOutputFromFileGroupReaderWithNativeRecords(
          getStorageConf(), getBasePath(),
          // use -1 to prevent validation of numlogfiles because one fg has a log file but the other doesn't
          true, -1, RecordMergeMode.EVENT_TIME_ORDERING,
          mergedRecords);
    }
  }

  /**
   * Write a base file with schema A, then write a log file with schema A, then write another log file with schema B.
   */
  @ParameterizedTest
  @MethodSource("supportedBaseFileFormatArgs")
  public void testSchemaEvolutionWhenLogFilesWithDifferentSchema(HoodieFileFormat fileFormat) throws Exception {
    Map<String, String> writeConfigs = new HashMap<>(
        getCommonConfigs(RecordMergeMode.EVENT_TIME_ORDERING, true));
    writeConfigs.put(HoodieTableConfig.BASE_FILE_FORMAT.key(), fileFormat.name());
    HoodieTestDataGenerator.SchemaEvolutionConfigs schemaEvolutionConfigs = getSchemaEvolutionConfigs();
    if (fileFormat == HoodieFileFormat.ORC) {
      // ORC can support reading float as string, but it converts float to double to string causing differences in precision
      schemaEvolutionConfigs.floatToDoubleSupport = false;
      schemaEvolutionConfigs.floatToStringSupport = false;
    }

    try (HoodieTestDataGenerator baseFileDataGen =
             new HoodieTestDataGenerator(TRIP_EXAMPLE_SCHEMA, 0xDEEF)) {
      baseFileDataGen.extendSchemaBeforeEvolution(schemaEvolutionConfigs);

      // Write base file with schema A
      List<HoodieRecord> firstRecords = baseFileDataGen.generateInserts("001", 100);
      List<Pair<String, IndexedRecord>> firstIndexedRecords = hoodieRecordsToIndexedRecords(firstRecords, baseFileDataGen.getExtendedSchema());
      commitToTable(firstRecords, INSERT.value(), true, writeConfigs, baseFileDataGen.getExtendedSchema().toString());
      validateOutputFromFileGroupReaderWithNativeRecords(
          getStorageConf(), getBasePath(),
          true, 0, RecordMergeMode.EVENT_TIME_ORDERING,
          firstIndexedRecords);

      // Write log file with schema A
      List<HoodieRecord> secondRecords = baseFileDataGen.generateUniqueUpdates("002", 50);
      List<Pair<String, IndexedRecord>> secondIndexedRecords = hoodieRecordsToIndexedRecords(secondRecords, baseFileDataGen.getExtendedSchema());
      commitToTable(secondRecords, UPSERT.value(), false, writeConfigs, baseFileDataGen.getExtendedSchema().toString());
      List<Pair<String, IndexedRecord>> mergedRecords = mergeIndexedRecordLists(secondIndexedRecords, firstIndexedRecords);
      validateOutputFromFileGroupReaderWithNativeRecords(
          getStorageConf(), getBasePath(),
          true, 1, RecordMergeMode.EVENT_TIME_ORDERING,
          mergedRecords);

      // Evolve schema
      baseFileDataGen.extendSchemaAfterEvolution(schemaEvolutionConfigs);

      // Write log file with schema B
      List<HoodieRecord> thirdRecords = baseFileDataGen.generateUniqueUpdates("003", 50);
      List<Pair<String, IndexedRecord>> thirdIndexedRecords = hoodieRecordsToIndexedRecords(thirdRecords, baseFileDataGen.getExtendedSchema());
      commitToTable(thirdRecords, UPSERT.value(), false, writeConfigs, baseFileDataGen.getExtendedSchema().toString());
      mergedRecords = mergeIndexedRecordLists(thirdIndexedRecords, mergedRecords);
      validateOutputFromFileGroupReaderWithNativeRecords(
          getStorageConf(), getBasePath(),
          true, 2, RecordMergeMode.EVENT_TIME_ORDERING,
          mergedRecords);
    }
  }

  /**
   * Write a base file with schema A, then write a log file with schema A, then write another log file with schema B. Then write a different base file with schema C.
   */
  @Test
  public void testSchemaEvolutionWhenLogFilesWithDifferentSchemaAndTableSchemaDiffers() throws Exception {
    Map<String, String> writeConfigs = new HashMap<>(
        getCommonConfigs(RecordMergeMode.EVENT_TIME_ORDERING, true));

    try (HoodieTestDataGenerator baseFileDataGen =
             new HoodieTestDataGenerator(TRIP_EXAMPLE_SCHEMA, 0xDEEF)) {
      baseFileDataGen.extendSchemaBeforeEvolution(getSchemaEvolutionConfigs());

      // Write base file with schema A
      List<HoodieRecord> firstRecords = baseFileDataGen.generateInserts("001", 100);
      List<Pair<String, IndexedRecord>> firstIndexedRecords = hoodieRecordsToIndexedRecords(firstRecords, baseFileDataGen.getExtendedSchema());
      commitToTable(firstRecords, INSERT.value(), true, writeConfigs, baseFileDataGen.getExtendedSchema().toString());
      validateOutputFromFileGroupReaderWithNativeRecords(
          getStorageConf(), getBasePath(),
          true, 0, RecordMergeMode.EVENT_TIME_ORDERING,
          firstIndexedRecords);

      // Write log file with schema A
      List<HoodieRecord> secondRecords = baseFileDataGen.generateUniqueUpdates("002", 50);
      List<Pair<String, IndexedRecord>> secondIndexedRecords = hoodieRecordsToIndexedRecords(secondRecords, baseFileDataGen.getExtendedSchema());
      commitToTable(secondRecords, UPSERT.value(), false, writeConfigs, baseFileDataGen.getExtendedSchema().toString());
      List<Pair<String, IndexedRecord>> mergedRecords = mergeIndexedRecordLists(secondIndexedRecords, firstIndexedRecords);
      validateOutputFromFileGroupReaderWithNativeRecords(
          getStorageConf(), getBasePath(),
          true, 1, RecordMergeMode.EVENT_TIME_ORDERING,
          mergedRecords);

      // Evolve schema
      HoodieTestDataGenerator.SchemaEvolutionConfigs schemaEvolutionConfigs = getSchemaEvolutionConfigs();
      boolean addNewFieldSupport = schemaEvolutionConfigs.addNewFieldSupport;
      schemaEvolutionConfigs.addNewFieldSupport = false;
      baseFileDataGen.extendSchemaAfterEvolution(schemaEvolutionConfigs);

      // Write log file with schema B
      List<HoodieRecord> thirdRecords = baseFileDataGen.generateUniqueUpdates("003", 50);
      List<Pair<String, IndexedRecord>> thirdIndexedRecords = hoodieRecordsToIndexedRecords(thirdRecords, baseFileDataGen.getExtendedSchema());
      commitToTable(thirdRecords, UPSERT.value(), false, writeConfigs, baseFileDataGen.getExtendedSchema().toString());
      mergedRecords = mergeIndexedRecordLists(thirdIndexedRecords, mergedRecords);
      validateOutputFromFileGroupReaderWithNativeRecords(
          getStorageConf(), getBasePath(),
          true, 2, RecordMergeMode.EVENT_TIME_ORDERING,
          mergedRecords);

      // Evolve schema again
      schemaEvolutionConfigs = getSchemaEvolutionConfigs();
      schemaEvolutionConfigs.addNewFieldSupport = addNewFieldSupport;
      baseFileDataGen.extendSchemaAfterEvolution(schemaEvolutionConfigs);

      // Write another base file with schema C
      List<HoodieRecord> fourthRecords = baseFileDataGen.generateInsertsForPartition("004", 5, "new_partition");
      List<Pair<String, IndexedRecord>> fourthIndexedRecords = hoodieRecordsToIndexedRecords(fourthRecords, baseFileDataGen.getExtendedSchema());
      commitToTable(fourthRecords, INSERT.value(), false, writeConfigs, baseFileDataGen.getExtendedSchema().toString());
      mergedRecords = CollectionUtils.combine(mergedRecords, fourthIndexedRecords);
      validateOutputFromFileGroupReaderWithNativeRecords(
          getStorageConf(), getBasePath(),
          // use -1 to prevent validation of numlogfiles because one fg has log files but the other doesn't
          true, -1, RecordMergeMode.EVENT_TIME_ORDERING,
          mergedRecords);
    }
  }

  /**
   * Write a base file with schema A, then write a log file with schema B
   */
  @Test
  public void testSchemaEvolutionWhenBaseFilesWithDifferentSchemaFromLogFiles() throws Exception {
    Map<String, String> writeConfigs = new HashMap<>(
        getCommonConfigs(RecordMergeMode.EVENT_TIME_ORDERING, true));

    try (HoodieTestDataGenerator baseFileDataGen =
             new HoodieTestDataGenerator(TRIP_EXAMPLE_SCHEMA, 0xDEEF)) {
      baseFileDataGen.extendSchemaBeforeEvolution(getSchemaEvolutionConfigs());

      // Write base file with schema A
      List<HoodieRecord> firstRecords = baseFileDataGen.generateInserts("001", 100);
      List<Pair<String, IndexedRecord>> firstIndexedRecords = hoodieRecordsToIndexedRecords(firstRecords, baseFileDataGen.getExtendedSchema());
      commitToTable(firstRecords, INSERT.value(), true, writeConfigs, baseFileDataGen.getExtendedSchema().toString());
      validateOutputFromFileGroupReaderWithNativeRecords(
          getStorageConf(), getBasePath(),
          true, 0, RecordMergeMode.EVENT_TIME_ORDERING,
          firstIndexedRecords);

      //Evolve schema
      baseFileDataGen.extendSchemaAfterEvolution(getSchemaEvolutionConfigs());

      // Write log file with schema B
      List<HoodieRecord> secondRecords = baseFileDataGen.generateUniqueUpdates("002", 50);
      List<Pair<String, IndexedRecord>> secondIndexedRecords = hoodieRecordsToIndexedRecords(secondRecords, baseFileDataGen.getExtendedSchema());
      commitToTable(secondRecords, UPSERT.value(), false, writeConfigs, baseFileDataGen.getExtendedSchema().toString());
      List<Pair<String, IndexedRecord>> mergedRecords = mergeIndexedRecordLists(secondIndexedRecords, firstIndexedRecords);
      validateOutputFromFileGroupReaderWithNativeRecords(
          getStorageConf(), getBasePath(),
          true, 1, RecordMergeMode.EVENT_TIME_ORDERING,
          mergedRecords);
    }
  }

  @Test
  public void testReadFileGroupInBootstrapMergeOnReadTable() throws Exception {
    Path zipOutput = Paths.get(new URI(getBasePath()));
    HoodieTestUtils.extractZipToDirectory("file-group-reader/bootstrap_data.zip", zipOutput, getClass());
    ObjectMapper objectMapper = new ObjectMapper();
    Path basePath = zipOutput.resolve("bootstrap_data");
    List<HoodieTestDataGenerator.RecordIdentifier> expectedRecords = new ArrayList<>();
    objectMapper.reader().forType(HoodieTestDataGenerator.RecordIdentifier.class).<HoodieTestDataGenerator.RecordIdentifier>readValues(basePath.resolve("merged_records.json").toFile())
        .forEachRemaining(expectedRecords::add);
    List<HoodieTestDataGenerator.RecordIdentifier> expectedUnMergedRecords = new ArrayList<>();
    objectMapper.reader().forType(HoodieTestDataGenerator.RecordIdentifier.class).<HoodieTestDataGenerator.RecordIdentifier>readValues(basePath.resolve("unmerged_records.json").toFile())
        .forEachRemaining(expectedUnMergedRecords::add);
    expectedRecords = expectedRecords.stream()
        .map(recordIdentifier -> HoodieTestDataGenerator.RecordIdentifier.clone(recordIdentifier, recordIdentifier.getOrderingVal()))
        .collect(Collectors.toList());
    expectedUnMergedRecords = expectedUnMergedRecords.stream()
        .map(recordIdentifier -> HoodieTestDataGenerator.RecordIdentifier.clone(recordIdentifier, recordIdentifier.getOrderingVal()))
        .collect(Collectors.toList());
    validateOutputFromFileGroupReaderWithExistingRecords(getStorageConf(), basePath.toString(), true, 1, RecordMergeMode.EVENT_TIME_ORDERING,
        expectedRecords, expectedUnMergedRecords);
  }

  /**
   * Reads each file group with a deletion vector over positions of its base file, and checks that exactly the rows at
   * those positions are skipped, with and without log files to merge, and that the row index the reader adds to skip
   * them is not returned, also under schema-on-read. A reader without a Parquet row index applies the deletion vector if
   * it returns every row of the file in order, and refuses it otherwise.
   */
  @ParameterizedTest
  @MethodSource("deletionVectorCases")
  void testReadFileGroupWithDeletionVector(boolean withLogFiles, boolean shouldUseRecordPosition, boolean withInternalSchema) throws Exception {
    Map<String, String> writeConfigs = new HashMap<>(getCommonConfigs(RecordMergeMode.COMMIT_TIME_ORDERING, true));
    try (HoodieTestDataGenerator dataGen = new HoodieTestDataGenerator(0xDEEF)) {
      commitToTable(dataGen.generateInserts("001", 100), INSERT.value(), true, writeConfigs);
      if (withLogFiles) {
        commitToTable(dataGen.generateUniqueUpdates("002", 50), UPSERT.value(), false, writeConfigs);
      }
    }
    HoodieTableMetaClient metaClient = HoodieTestUtils.createMetaClient(getStorageConf(), getBasePath());
    HoodieSchema schema = new TableSchemaResolver(metaClient).getTableSchema();
    HoodieSchema projectedSchema = HoodieSchemaUtils.generateProjectionSchema(schema,
        Arrays.asList(KEY_FIELD_NAME, PARTITION_FIELD_NAME, ORDERING_FIELD_NAME, RIDER_FIELD_NAME));
    TypedProperties props = buildProperties(metaClient, RecordMergeMode.COMMIT_TIME_ORDERING);
    Option<InternalSchema> internalSchema = withInternalSchema ? Option.of(InternalSchemaConverter.convert(schema)) : Option.empty();
    HoodieReaderContext<T> context = getHoodieReaderContext(getBasePath(), schema, getStorageConf(), metaClient);
    boolean supportsRowIndex = context.getRecordContext().supportsParquetRowIndex();
    List<FileSlice> fileSlices = getFileSlicesToRead(getStorageConf(), getBasePath(), metaClient, true, withLogFiles ? 1 : 0);
    for (FileSlice fileSlice : fileSlices) {
      FileSlice baseFileOnly = new FileSlice(fileSlice.getFileGroupId(), fileSlice.getBaseInstantTime(), fileSlice.getBaseFile().get(), Collections.emptyList());
      List<HoodieTestDataGenerator.RecordIdentifier> baseFileRows = readWithDeletionVector(metaClient, schema, projectedSchema, props, baseFileOnly, Option.empty(), false);
      Set<Long> deletedPositions = new HashSet<>(Arrays.asList(0L, 2L, (long) baseFileRows.size() / 2, (long) baseFileRows.size() - 1));
      if (withLogFiles) {
        // Rows with and without a log update, whichever the other positions hold
        Set<String> keysInLog = getLogRecordKeys(metaClient, schema, projectedSchema, props, fileSlice);
        for (boolean inLog : new boolean[] {true, false}) {
          deletedPositions.add(LongStream.range(0, baseFileRows.size())
              .filter(position -> keysInLog.contains(baseFileRows.get((int) position).getRecordKey()) == inLog).findFirst().getAsLong());
        }
      }
      Set<String> deletedKeys = new HashSet<>();
      deletedPositions.forEach(position -> deletedKeys.add(baseFileRows.get(position.intValue()).getRecordKey()));
      Option<DeletionVectorRef> ref = Option.of(new TestDeletionVectorRef(deletedPositions, false));
      if (!supportsRowIndex) {
        // The ordinal of a row is not its position when the read starts within the file
        IllegalArgumentException partOfFile = assertThrows(IllegalArgumentException.class, () -> deletionVectorReaderBuilder(
            getHoodieReaderContext(getBasePath(), schema, getStorageConf(), metaClient), metaClient, schema, projectedSchema, props,
            baseFileOnly.getBaseFile(), baseFileOnly, ref, new TestDeletionVectorSupport(), false, Option.empty()).withStart(4L).build());
        assertTrue(partOfFile.getMessage().contains("Parquet row index"), partOfFile.getMessage());
        // Nor when a filter in the configuration skips rows
        for (String filterKey : new String[] {ParquetInputFormat.FILTER_PREDICATE, ParquetInputFormat.UNBOUND_RECORD_FILTER}) {
          StorageConfiguration<?> withFilter = getStorageConf().newInstance();
          withFilter.set(filterKey, "filter");
          IllegalArgumentException filtered = assertThrows(IllegalArgumentException.class, () -> newDeletionVectorReader(
              getHoodieReaderContext(getBasePath(), schema, withFilter, metaClient), metaClient, schema, projectedSchema, props,
              baseFileOnly.getBaseFile(), baseFileOnly, ref, new TestDeletionVectorSupport(), false, Option.empty()));
          assertTrue(filtered.getMessage().contains("Parquet row index"), filtered.getMessage());
        }
      }
      if (!supportsRowIndex && !context.returnsAllRowsInFileOrder()) {
        IllegalArgumentException noRowIndex = assertThrows(IllegalArgumentException.class,
            () -> readWithDeletionVector(metaClient, schema, projectedSchema, props, fileSlice, ref, shouldUseRecordPosition, internalSchema));
        assertTrue(noRowIndex.getMessage().contains("Parquet row index"), noRowIndex.getMessage());
        continue;
      }

      List<HoodieTestDataGenerator.RecordIdentifier> actual = readWithDeletionVector(metaClient, schema, projectedSchema, props, fileSlice, ref, shouldUseRecordPosition,
          internalSchema);
      // The batch read leaves the deleted rows out of the base file batches where it can tell the position of a row
      assertEquals(new HashSet<>(actual), new HashSet<>(readBatchesWithDeletionVector(metaClient, schema, projectedSchema, props, fileSlice, ref,
          shouldUseRecordPosition, internalSchema, supportsRowIndex && !withInternalSchema)));
      if (withLogFiles) {
        // Too many log records for the batch merge fall back to the row-based one
        TypedProperties rowMergeProps = TypedProperties.copy(props);
        rowMergeProps.setProperty(HoodieReaderConfig.VECTORIZED_MOR_READ_MAX_LOG_RECORDS.key(), "0");
        assertEquals(new HashSet<>(actual), new HashSet<>(readBatchesWithDeletionVector(metaClient, schema, projectedSchema, rowMergeProps, fileSlice, ref,
            shouldUseRecordPosition, internalSchema, false)));
      }
      // The deletion vector is read before the base file is opened, so a failed read leaves no open file behind
      FileSlice withMissingBaseFile = new FileSlice(fileSlice.getFileGroupId(), fileSlice.getBaseInstantTime(),
          new HoodieBaseFile(getBasePath() + "/missing/" + fileSlice.getBaseFile().get().getFileName()), fileSlice.getLogFiles().collect(Collectors.toList()));
      HoodieException failedRead = assertThrows(HoodieException.class, () -> {
        try (HoodieFileGroupReader<T> reader = newDeletionVectorReader(metaClient, schema, projectedSchema, props, withMissingBaseFile.getBaseFile(),
            withMissingBaseFile, ref, new FailingDeletionVectorSupport(), shouldUseRecordPosition);
             ClosableIterator<T> iterator = reader.getClosableIterator()) {
          iterator.hasNext();
        }
      });
      assertEquals(FailingDeletionVectorSupport.MESSAGE, failedRead.getMessage());
      // A caller that merges the log records into base rows itself would not skip the deleted rows
      try (HoodieFileGroupReader<T> reader = newDeletionVectorReader(metaClient, schema, projectedSchema, props, fileSlice.getBaseFile(), fileSlice, ref,
          new TestDeletionVectorSupport(), shouldUseRecordPosition)) {
        IllegalArgumentException logRecords = assertThrows(IllegalArgumentException.class, reader::getLogRecordsByPositionOrKey);
        assertTrue(logRecords.getMessage().contains("deletion vector"), logRecords.getMessage());
      }
      if (withLogFiles) {
        // A key the log updates is merged into nothing once its base row is skipped, so the log version comes back
        Set<String> updatedKeys = getLogRecordKeys(metaClient, schema, projectedSchema, props, fileSlice);
        assertTrue(deletedKeys.stream().anyMatch(key -> !updatedKeys.contains(key)), "A deleted row without a log update checks the skip");
        assertTrue(deletedKeys.stream().anyMatch(updatedKeys::contains), "A deleted row with a log update checks the merge");
        List<HoodieTestDataGenerator.RecordIdentifier> expected = readWithDeletionVector(metaClient, schema, projectedSchema, props, fileSlice, Option.empty(), false)
            .stream()
            .filter(row -> !deletedKeys.contains(row.getRecordKey()) || updatedKeys.contains(row.getRecordKey()))
            .collect(Collectors.toList());
        assertEquals(new HashSet<>(expected), new HashSet<>(actual));
        assertEquals(expected.size(), actual.size());
      } else {
        List<HoodieTestDataGenerator.RecordIdentifier> expected = new ArrayList<>();
        for (int i = 0; i < baseFileRows.size(); i++) {
          if (!deletedPositions.contains((long) i)) {
            expected.add(baseFileRows.get(i));
          }
        }
        assertEquals(expected, actual);
      }
      Map<Long, String> keysByPosition = new HashMap<>();
      LongStream.range(0, baseFileRows.size()).filter(position -> !deletedPositions.contains(position))
          .forEach(position -> keysByPosition.put(position, baseFileRows.get((int) position).getRecordKey()));
      assertEquals(keysByPosition, keysByCountedPosition(metaClient, schema, projectedSchema, props, fileSlice, ref, shouldUseRecordPosition));
    }
  }

  /**
   * Returns the record key of each base file row the reader returns, merged with the log files, by its position counted
   * from the rows returned and the rows the reader reports to have skipped before it.
   */
  private Map<Long, String> keysByCountedPosition(HoodieTableMetaClient metaClient, HoodieSchema dataSchema, HoodieSchema requestedSchema, TypedProperties props,
                                                  FileSlice fileSlice, Option<DeletionVectorRef> deletionVector, boolean shouldUseRecordPosition) throws IOException {
    HoodieReaderContext<T> readerContext = getHoodieReaderContext(getBasePath(), dataSchema, getStorageConf(), metaClient);
    AtomicLong nextPosition = new AtomicLong();
    AtomicBoolean onlyInLog = new AtomicBoolean();
    BaseFileUpdateCallback<T> callback = mock(BaseFileUpdateCallback.class);
    doAnswer(invocation -> nextPosition.getAndIncrement()).when(callback).onDeletedByDeletionVector();
    doAnswer(invocation -> {
      onlyInLog.set(true);
      return null;
    }).when(callback).onInsert(any(), any());
    Map<Long, String> keysByPosition = new HashMap<>();
    try (HoodieFileGroupReader<T> reader = deletionVectorReaderBuilder(getHoodieReaderContext(getBasePath(), dataSchema, getStorageConf(), metaClient), metaClient,
        dataSchema, requestedSchema, props, fileSlice.getBaseFile(), fileSlice, deletionVector, new TestDeletionVectorSupport(), shouldUseRecordPosition, Option.empty())
        .withFileGroupUpdateCallback(Option.of(callback)).build();
         ClosableIterator<T> iterator = reader.getClosableIterator()) {
      while (iterator.hasNext()) {
        T record = iterator.next();
        if (!onlyInLog.getAndSet(false)) {
          keysByPosition.put(nextPosition.getAndIncrement(), convertEngineRecords(Collections.singletonList(record), requestedSchema, readerContext,
              Collections.singletonList(ORDERING_FIELD_NAME)).get(0).getRecordKey());
        }
      }
    }
    return keysByPosition;
  }

  private static Stream<Arguments> deletionVectorCases() {
    return Stream.of(arguments(false, false, false), arguments(true, false, false), arguments(true, true, false), arguments(false, false, true));
  }

  /**
   * A deletion vector that deletes every row of the base file skips the base file without reading the deletion vector
   * or opening the file, on any reader, and the log records of the file group are still returned.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testReadFileGroupWithDeletionVectorDeletingAllRows(boolean withLogFiles) throws Exception {
    Map<String, String> writeConfigs = new HashMap<>(getCommonConfigs(RecordMergeMode.COMMIT_TIME_ORDERING, true));
    try (HoodieTestDataGenerator dataGen = new HoodieTestDataGenerator(0xDEEF)) {
      commitToTable(dataGen.generateInserts("001", 100), INSERT.value(), true, writeConfigs);
      if (withLogFiles) {
        commitToTable(dataGen.generateUniqueUpdates("002", 50), UPSERT.value(), false, writeConfigs);
      }
    }
    HoodieTableMetaClient metaClient = HoodieTestUtils.createMetaClient(getStorageConf(), getBasePath());
    HoodieSchema schema = new TableSchemaResolver(metaClient).getTableSchema();
    TypedProperties props = buildProperties(metaClient, RecordMergeMode.COMMIT_TIME_ORDERING);
    for (FileSlice fileSlice : getFileSlicesToRead(getStorageConf(), getBasePath(), metaClient, true, withLogFiles ? 1 : 0)) {
      HoodieBaseFile missingBaseFile = new HoodieBaseFile(getBasePath() + "/missing/" + fileSlice.getBaseFile().get().getFileName());
      FileSlice withMissingBaseFile = new FileSlice(fileSlice.getFileGroupId(), fileSlice.getBaseInstantTime(), missingBaseFile,
          fileSlice.getLogFiles().collect(Collectors.toList()));
      Set<String> logKeys = withLogFiles ? getLogRecordKeys(metaClient, schema, schema, props, fileSlice) : Collections.emptySet();
      List<HoodieTestDataGenerator.RecordIdentifier> actual = readWithDeletionVector(metaClient, schema, schema, props, withMissingBaseFile,
          Option.of(new TestDeletionVectorRef(Collections.emptySet(), true)), false);
      assertEquals(logKeys, actual.stream().map(HoodieTestDataGenerator.RecordIdentifier::getRecordKey).collect(Collectors.toSet()));
      assertEquals(logKeys.size(), actual.size());
      assertEquals(new HashSet<>(actual), new HashSet<>(readBatchesWithDeletionVector(metaClient, schema, schema, props, withMissingBaseFile,
          Option.of(new TestDeletionVectorRef(Collections.emptySet(), true)), false, Option.empty(), false)));
    }
  }

  /**
   * A deletion vector the reader cannot apply fails the read instead of returning deleted rows: without the deletion
   * vector support to read it, on a bootstrap base file, or without a Parquet row index to skip the deleted rows by.
   */
  @Test
  void testRefuseDeletionVectorThatCannotBeApplied() throws Exception {
    Map<String, String> writeConfigs = new HashMap<>(getCommonConfigs(RecordMergeMode.COMMIT_TIME_ORDERING, true));
    // An ORC base file has no Parquet row index on any reader; an engine that writes only Parquet has no row index reader
    boolean writesOrc = supportedFileFormats.contains(HoodieFileFormat.ORC);
    writeConfigs.put(HoodieTableConfig.BASE_FILE_FORMAT.key(), (writesOrc ? HoodieFileFormat.ORC : HoodieFileFormat.PARQUET).name());
    try (HoodieTestDataGenerator dataGen = new HoodieTestDataGenerator(0xDEEF)) {
      commitToTable(dataGen.generateInserts("001", 100), INSERT.value(), true, writeConfigs);
    }
    HoodieTableMetaClient metaClient = HoodieTestUtils.createMetaClient(getStorageConf(), getBasePath());
    HoodieSchema schema = new TableSchemaResolver(metaClient).getTableSchema();
    TypedProperties props = buildProperties(metaClient, RecordMergeMode.COMMIT_TIME_ORDERING);
    FileSlice fileSlice = getFileSlicesToRead(getStorageConf(), getBasePath(), metaClient, true, 0).get(0);
    Option<DeletionVectorRef> ref = Option.of(new TestDeletionVectorRef(Collections.singleton(1L), false));

    IllegalArgumentException noBaseFile = assertThrows(IllegalArgumentException.class, () -> newDeletionVectorReader(
        metaClient, schema, schema, props, Option.empty(), fileSlice, ref, new TestDeletionVectorSupport(), false));
    assertTrue(noBaseFile.getMessage().contains("needs the base file"), noBaseFile.getMessage());

    IllegalArgumentException noSupport = assertThrows(IllegalArgumentException.class, () -> newDeletionVectorReader(
        metaClient, schema, schema, props, fileSlice.getBaseFile(), fileSlice, ref, null, false));
    assertTrue(noSupport.getMessage().contains("deletion vector support"), noSupport.getMessage());

    HoodieBaseFile bootstrapped = new HoodieBaseFile(fileSlice.getBaseFile().get());
    bootstrapped.setBootstrapBaseFile(new BaseFile(fileSlice.getBaseFile().get().getPath()));
    IllegalArgumentException bootstrap = assertThrows(IllegalArgumentException.class, () -> newDeletionVectorReader(
        metaClient, schema, schema, props, Option.of(bootstrapped), fileSlice, ref, new TestDeletionVectorSupport(), false));
    assertTrue(bootstrap.getMessage().contains("bootstrap base file"), bootstrap.getMessage());

    IllegalArgumentException noRowIndex = assertThrows(IllegalArgumentException.class, () -> newDeletionVectorReader(
        metaClient, schema, schema, props, fileSlice.getBaseFile(), fileSlice, ref, new TestDeletionVectorSupport(), false));
    assertTrue(noRowIndex.getMessage().contains("Parquet row index"), noRowIndex.getMessage());
  }

  /**
   * On a table with deletion vectors a slice whose deletion vector was not resolved is refused, as its deletes may live
   * only there; a slice resolved to no deletion vector reads in full, as does an unresolved slice of any other table.
   */
  @Test
  void testRefuseUnresolvedDeletionVectorOnTableWithDeletionVectors() throws Exception {
    Map<String, String> writeConfigs = new HashMap<>(getCommonConfigs(RecordMergeMode.COMMIT_TIME_ORDERING, true));
    try (HoodieTestDataGenerator dataGen = new HoodieTestDataGenerator(0xDEEF)) {
      commitToTable(dataGen.generateInserts("001", 100), INSERT.value(), true, writeConfigs);
    }
    HoodieTableMetaClient metaClient = HoodieTestUtils.createMetaClient(getStorageConf(), getBasePath());
    HoodieSchema schema = new TableSchemaResolver(metaClient).getTableSchema();
    TypedProperties props = buildProperties(metaClient, RecordMergeMode.COMMIT_TIME_ORDERING);
    FileSlice fileSlice = getFileSlicesToRead(getStorageConf(), getBasePath(), metaClient, true, 0).get(0);
    List<HoodieTestDataGenerator.RecordIdentifier> allRows = readWithDeletionVector(metaClient, schema, schema, props, fileSlice, null, false);
    assertFalse(allRows.isEmpty());

    // The table format that holds the deletion vectors is not on the classpath here, so only the reader sees the property
    metaClient.getTableConfig().setValue(HoodieTableConfig.DELETION_VECTORS_ENABLE, "true");
    HoodieNotSupportedException unresolved = assertThrows(HoodieNotSupportedException.class, () -> newDeletionVectorReader(
        metaClient, schema, schema, props, fileSlice.getBaseFile(), fileSlice, null, new TestDeletionVectorSupport(), false));
    assertTrue(unresolved.getMessage().contains("without resolving its deletion vector"), unresolved.getMessage());
    // A slice without a base file has no deletion vector to resolve
    newDeletionVectorReader(metaClient, schema, schema, props, Option.empty(), fileSlice, null, new TestDeletionVectorSupport(), false).close();
    assertEquals(allRows, readWithDeletionVector(metaClient, schema, schema, props, fileSlice, Option.empty(), false));
  }

  private List<HoodieTestDataGenerator.RecordIdentifier> readWithDeletionVector(HoodieTableMetaClient metaClient, HoodieSchema dataSchema, HoodieSchema requestedSchema,
                                                                                TypedProperties props, FileSlice fileSlice, Option<DeletionVectorRef> deletionVector,
                                                                                boolean shouldUseRecordPosition) throws IOException {
    return readWithDeletionVector(metaClient, dataSchema, requestedSchema, props, fileSlice, deletionVector, shouldUseRecordPosition, Option.empty());
  }

  private List<HoodieTestDataGenerator.RecordIdentifier> readWithDeletionVector(HoodieTableMetaClient metaClient, HoodieSchema dataSchema, HoodieSchema requestedSchema,
                                                                                TypedProperties props, FileSlice fileSlice, Option<DeletionVectorRef> deletionVector,
                                                                                boolean shouldUseRecordPosition, Option<InternalSchema> internalSchema) throws IOException {
    HoodieReaderContext<T> readerContext = getHoodieReaderContext(getBasePath(), dataSchema, getStorageConf(), metaClient);
    List<HoodieTestDataGenerator.RecordIdentifier> rows = new ArrayList<>();
    try (HoodieFileGroupReader<T> reader = newDeletionVectorReader(getHoodieReaderContext(getBasePath(), dataSchema, getStorageConf(), metaClient), metaClient,
        dataSchema, requestedSchema, props, fileSlice.getBaseFile(), fileSlice, deletionVector, new TestDeletionVectorSupport(), shouldUseRecordPosition,
        internalSchema);
         ClosableIterator<T> iterator = reader.getClosableIterator()) {
      while (iterator.hasNext()) {
        T record = iterator.next();
        if (deletionVector != null && deletionVector.isPresent()) {
          assertEquals(requestedSchema.getFields().size(), getFieldCount(record), "The row index read to skip deleted rows is not returned");
        }
        // Converted at once, as an engine can reuse the record object for the next record
        rows.addAll(convertEngineRecords(Collections.singletonList(record), requestedSchema, readerContext, Collections.singletonList(ORDERING_FIELD_NAME)));
      }
    }
    return rows;
  }

  private List<HoodieTestDataGenerator.RecordIdentifier> readBatchesWithDeletionVector(HoodieTableMetaClient metaClient, HoodieSchema dataSchema,
                                                                                       HoodieSchema requestedSchema, TypedProperties props, FileSlice fileSlice,
                                                                                       Option<DeletionVectorRef> deletionVector,
                                                                                       boolean shouldUseRecordPosition,
                                                                                       Option<InternalSchema> internalSchema,
                                                                                       boolean readsBaseFileBatches) throws IOException {
    HoodieReaderContext<T> readerContext = getHoodieReaderContext(getBasePath(), dataSchema, getStorageConf(), metaClient);
    RowListBatchSupport<T> batchSupport = new RowListBatchSupport<>(readerContext, metaClient.getStorage(), dataSchema, requestedSchema);
    readerContext.setBatchSupport(Option.of(batchSupport));
    List<HoodieTestDataGenerator.RecordIdentifier> rows = new ArrayList<>();
    try (HoodieFileGroupReader<T> reader = newDeletionVectorReader(readerContext, metaClient, dataSchema, requestedSchema, props, fileSlice.getBaseFile(),
        fileSlice, deletionVector, new TestDeletionVectorSupport(), shouldUseRecordPosition, internalSchema);
         ClosableIterator<List<T>> batches = reader.getClosableBatchIterator()) {
      while (batches.hasNext()) {
        rows.addAll(convertEngineRecords(batches.next(), requestedSchema, readerContext, Collections.singletonList(ORDERING_FIELD_NAME)));
      }
    }
    assertEquals(readsBaseFileBatches, batchSupport.readSchema != null);
    assertEquals(rows.size(), new HashSet<>(rows).size());
    return rows;
  }

  private Set<String> getLogRecordKeys(HoodieTableMetaClient metaClient, HoodieSchema dataSchema, HoodieSchema requestedSchema, TypedProperties props,
                                       FileSlice fileSlice) throws IOException {
    FileSlice logsOnly = new FileSlice(fileSlice.getFileGroupId(), fileSlice.getBaseInstantTime(), null, fileSlice.getLogFiles().collect(Collectors.toList()));
    return readWithDeletionVector(metaClient, dataSchema, requestedSchema, props, logsOnly, Option.empty(), false).stream()
        .map(HoodieTestDataGenerator.RecordIdentifier::getRecordKey).collect(Collectors.toSet());
  }

  private HoodieFileGroupReader<T> newDeletionVectorReader(HoodieTableMetaClient metaClient, HoodieSchema dataSchema, HoodieSchema requestedSchema,
                                                           TypedProperties props, Option<HoodieBaseFile> baseFile, FileSlice fileSlice,
                                                           Option<DeletionVectorRef> deletionVector, DeletionVectorSupport deletionVectorSupport,
                                                           boolean shouldUseRecordPosition) {
    return newDeletionVectorReader(getHoodieReaderContext(getBasePath(), dataSchema, getStorageConf(), metaClient), metaClient, dataSchema, requestedSchema,
        props, baseFile, fileSlice, deletionVector, deletionVectorSupport, shouldUseRecordPosition, Option.empty());
  }

  private HoodieFileGroupReader<T> newDeletionVectorReader(HoodieReaderContext<T> readerContext, HoodieTableMetaClient metaClient, HoodieSchema dataSchema,
                                                           HoodieSchema requestedSchema, TypedProperties props, Option<HoodieBaseFile> baseFile,
                                                           FileSlice fileSlice, Option<DeletionVectorRef> deletionVector,
                                                           DeletionVectorSupport deletionVectorSupport, boolean shouldUseRecordPosition,
                                                           Option<InternalSchema> internalSchema) {
    return deletionVectorReaderBuilder(readerContext, metaClient, dataSchema, requestedSchema, props, baseFile, fileSlice, deletionVector, deletionVectorSupport,
        shouldUseRecordPosition, internalSchema).build();
  }

  private HoodieFileGroupReader.HoodieFileGroupReaderBuilder<T> deletionVectorReaderBuilder(
      HoodieReaderContext<T> readerContext, HoodieTableMetaClient metaClient, HoodieSchema dataSchema,
      HoodieSchema requestedSchema, TypedProperties props, Option<HoodieBaseFile> baseFile,
      FileSlice fileSlice, Option<DeletionVectorRef> deletionVector,
      DeletionVectorSupport deletionVectorSupport, boolean shouldUseRecordPosition,
      Option<InternalSchema> internalSchema) {
    return HoodieFileGroupReader.<T>builder()
        .withReaderContext(readerContext)
        .withInternalSchemaOpt(internalSchema)
        .withHoodieTableMetaClient(metaClient)
        .withLatestCommitTime(metaClient.getActiveTimeline().lastInstant().get().requestedTime())
        .withBaseFileOption(baseFile)
        .withLogFiles(fileSlice.getLogFiles())
        .withPartitionPath(fileSlice.getPartitionPath())
        .withDataSchema(dataSchema)
        .withRequestedSchema(requestedSchema)
        .withProps(props)
        .withLength(fileSlice.getTotalFileSize())
        .withShouldUseRecordPosition(shouldUseRecordPosition)
        .withDeletionVector(deletionVector)
        .withDeletionVectorSupport(deletionVectorSupport);
  }

  /**
   * Returns the number of fields of a record the reader returned.
   */
  protected abstract int getFieldCount(T record);

  /**
   * Batches that are lists of sealed rows, which records whether the base file was read as batches.
   */
  private static final class RowListBatchSupport<T> implements BatchSupport<T, List<T>> {
    private static final int ROWS_PER_BATCH = 7;

    private final HoodieReaderContext<T> readerContext;
    private final HoodieStorage storage;
    private final HoodieSchema dataSchema;
    private final HoodieSchema outputSchema;
    // The schema the base file was read with, or null if it was not read as batches
    private HoodieSchema readSchema;

    private RowListBatchSupport(HoodieReaderContext<T> readerContext, HoodieStorage storage, HoodieSchema dataSchema, HoodieSchema outputSchema) {
      this.readerContext = readerContext;
      this.storage = storage;
      this.dataSchema = dataSchema;
      this.outputSchema = outputSchema;
    }

    @Override
    public ClosableIterator<List<T>> readBaseFile(HoodieBaseFile baseFile, HoodieSchema readSchema, boolean applyFilters) throws IOException {
      this.readSchema = readSchema;
      ClosableIterator<T> rows = readerContext.getFileRecordIterator(baseFile.getStoragePath(), 0, storage.getPathInfo(baseFile.getStoragePath()).getLength(),
          dataSchema, readSchema, storage);
      return new ClosableIterator<List<T>>() {
        @Override
        public boolean hasNext() {
          return rows.hasNext();
        }

        @Override
        public List<T> next() {
          List<T> batch = new ArrayList<>();
          while (rows.hasNext() && batch.size() < ROWS_PER_BATCH) {
            batch.add(readerContext.getRecordContext().seal(readSchema, rows.next()));
          }
          return batch;
        }

        @Override
        public void close() {
          rows.close();
        }
      };
    }

    private Object getValue(List<T> batch, int column, int row) {
      return readerContext.getRecordContext().getValue(batch.get(row), readSchema, readSchema.getFields().get(column).name());
    }

    @Override
    public int numRows(List<T> batch) {
      return batch.size();
    }

    @Override
    public boolean isNullAt(List<T> batch, int column, int row) {
      return getValue(batch, column, row) == null;
    }

    @Override
    public long getLong(List<T> batch, int column, int row) {
      return (Long) getValue(batch, column, row);
    }

    @Override
    public Object getEngineKey(List<T> batch, int column, int row) {
      return getValue(batch, column, row).toString();
    }

    @Override
    public Object toEngineKey(String recordKey) {
      return recordKey;
    }

    @Override
    public T getRow(List<T> batch, int row) {
      return batch.get(row);
    }

    @Override
    public List<T> select(List<T> batch, int numOutputColumns, int numReadColumns, int[] rowIds, int numRows) {
      UnaryOperator<T> projection = readerContext.getRecordContext().projectRecord(readSchema, outputSchema);
      return IntStream.range(0, numRows)
          .mapToObj(i -> readerContext.getRecordContext().seal(outputSchema, projection.apply(batch.get(rowIds == null ? i : rowIds[i]))))
          .collect(Collectors.toList());
    }

    @Override
    public List<T> toBatch(List<T> rows) {
      return rows;
    }
  }

  /**
   * Deletion vector support whose read of a deletion vector fails.
   */
  private static final class FailingDeletionVectorSupport implements DeletionVectorSupport {
    private static final String MESSAGE = "The deletion vector could not be read";

    @Override
    public ResolvedDeletionVectors resolve(String partition, Collection<HoodieBaseFile> baseFiles, HoodieInstant instant) {
      throw new UnsupportedOperationException();
    }

    @Override
    public DeletedPositions read(HoodieStorage storage, DeletionVectorRef ref) {
      throw new HoodieException(MESSAGE);
    }

    @Override
    public DeletionVectorWriter newWriter(HoodieStorage storage, StoragePath dvFile) {
      throw new UnsupportedOperationException("The file group reader does not write deletion vectors");
    }
  }

  /**
   * A deletion vector that holds its deleted positions in memory.
   */
  private static class TestDeletionVectorRef implements DeletionVectorRef {
    private final TreeSet<Long> positions;
    private final boolean deletesAllRows;

    TestDeletionVectorRef(Set<Long> positions, boolean deletesAllRows) {
      this.positions = new TreeSet<>(positions);
      this.deletesAllRows = deletesAllRows;
    }

    @Override
    public boolean deletesAllRows() {
      return deletesAllRows;
    }
  }

  /**
   * Reads the positions of a {@link TestDeletionVectorRef}, and fails to read one that deletes all rows, which the
   * reader must not read.
   */
  private static class TestDeletionVectorSupport implements DeletionVectorSupport {
    @Override
    public ResolvedDeletionVectors resolve(String partition, Collection<HoodieBaseFile> baseFiles, HoodieInstant instant) {
      throw new UnsupportedOperationException("The file group reader does not resolve deletion vectors");
    }

    @Override
    public DeletedPositions read(HoodieStorage storage, DeletionVectorRef ref) {
      TestDeletionVectorRef testRef = (TestDeletionVectorRef) ref;
      if (testRef.deletesAllRows()) {
        throw new IllegalStateException("A deletion vector that deletes all rows is not read");
      }
      return new DeletedPositions() {
        @Override
        public boolean isDeleted(long position) {
          return testRef.positions.contains(position);
        }
      };
    }

    @Override
    public DeletionVectorWriter newWriter(HoodieStorage storage, StoragePath dvFile) {
      throw new UnsupportedOperationException("The file group reader does not write deletion vectors");
    }
  }

  @ParameterizedTest
  @EnumSource(value = ExternalSpillableMap.DiskMapType.class)
  public void testSpillableMapUsage(ExternalSpillableMap.DiskMapType diskMapType) throws Exception {
    Map<String, String> writeConfigs = new HashMap<>(getCommonConfigs(RecordMergeMode.COMMIT_TIME_ORDERING, true));
    try (HoodieTestDataGenerator dataGen = new HoodieTestDataGenerator(0xDEEF)) {
      List<HoodieRecord> recordList = dataGen.generateInserts("001", 100);
      long timestamp = (long) ((GenericRecord) recordList.get(0).getData()).get("timestamp");
      commitToTable(recordList, INSERT.value(), true, writeConfigs);
      String baseMapPath = Files.createTempDirectory(null).toString();
      HoodieTableMetaClient metaClient = HoodieTestUtils.createMetaClient(getStorageConf(), getBasePath());
      HoodieSchema schema = new TableSchemaResolver(metaClient).getTableSchema();
      List<FileSlice> fileSlices = getFileSlicesToRead(getStorageConf(), getBasePath(), metaClient, true, 0);
      List<T> records = readRecordsFromFileGroup(getStorageConf(), getBasePath(), metaClient, fileSlices,
          schema, RecordMergeMode.COMMIT_TIME_ORDERING, false, false);
      HoodieReaderContext<T> readerContext = getHoodieReaderContext(getBasePath(), schema, getStorageConf(), metaClient);
      for (Boolean isCompressionEnabled : new boolean[] {true, false}) {
        try (ExternalSpillableMap<Serializable, BufferedRecord<T>> spillableMap =
                 new ExternalSpillableMap<>(16L, baseMapPath, new DefaultSizeEstimator(),
                     new HoodieRecordSizeEstimator(schema), diskMapType, new DefaultSerializer<>(), isCompressionEnabled, getClass().getSimpleName())) {
          Long position = 0L;
          for (T record : records) {
            String recordKey = readerContext.getRecordContext().getRecordKey(record, schema);
            //test key based
            BufferedRecord<T> bufferedRecord = BufferedRecords.fromEngineRecord(record, schema,
                readerContext.getRecordContext(), Collections.singletonList("timestamp"), false);
            spillableMap.put(recordKey, bufferedRecord.toBinary(readerContext.getRecordContext()));

            //test position based
            spillableMap.put(position++, bufferedRecord.toBinary(readerContext.getRecordContext()));
          }

          assertEquals(records.size() * 2, spillableMap.size());
          //Validate that everything is correct
          position = 0L;
          for (T record : records) {
            String recordKey = readerContext.getRecordContext().getRecordKey(record, schema);
            BufferedRecord<T> keyBased = spillableMap.get(recordKey);
            assertNotNull(keyBased);
            BufferedRecord<T> positionBased = spillableMap.get(position++);
            assertNotNull(positionBased);
            assertRecordsEqual(schema, record, keyBased.getRecord());
            assertRecordsEqual(schema, record, positionBased.getRecord());
            assertEquals(keyBased.getRecordKey(), recordKey);
            assertEquals(positionBased.getRecordKey(), recordKey);
            assertEquals(schema, readerContext.getRecordContext().getSchemaFromBufferRecord(keyBased));
            assertEquals(readerContext.getRecordContext().convertValueToEngineType(timestamp), positionBased.getOrderingValue());
          }
        }
      }
    }
  }

  protected Map<String, String> getCommonConfigs(RecordMergeMode recordMergeMode, boolean populateMetaFields) {
    Map<String, String> configMapping = new HashMap<>();
    configMapping.put(KeyGeneratorOptions.RECORDKEY_FIELD_NAME.key(), KEY_FIELD_NAME);
    configMapping.put(KeyGeneratorOptions.PARTITIONPATH_FIELD_NAME.key(), PARTITION_FIELD_NAME);
    configMapping.put(HoodieTableConfig.ORDERING_FIELDS.key(), recordMergeMode != RecordMergeMode.COMMIT_TIME_ORDERING ? ORDERING_FIELD_NAME : "");
    configMapping.put("hoodie.payload.ordering.field", ORDERING_FIELD_NAME);
    configMapping.put(HoodieTableConfig.HOODIE_TABLE_NAME_KEY, "hoodie_test");
    configMapping.put("hoodie.insert.shuffle.parallelism", "4");
    configMapping.put("hoodie.upsert.shuffle.parallelism", "4");
    configMapping.put("hoodie.bulkinsert.shuffle.parallelism", "2");
    configMapping.put("hoodie.delete.shuffle.parallelism", "1");
    configMapping.put("hoodie.merge.small.file.group.candidates.limit", "0");
    configMapping.put("hoodie.compact.inline", "false");
    configMapping.put("hoodie.write.record.merge.mode", recordMergeMode.name());
    if (recordMergeMode.equals(RecordMergeMode.CUSTOM)) {
      configMapping.put("hoodie.datasource.write.payload.class", getCustomPayload());
    }
    configMapping.put("hoodie.populate.meta.fields", Boolean.toString(populateMetaFields));
    return configMapping;
  }

  private void validateOutputFromFileGroupReaderWithNativeRecords(StorageConfiguration<?> storageConf,
                                                                    String tablePath,
                                                                    boolean containsBaseFile,
                                                                    int expectedLogFileNum,
                                                                    RecordMergeMode recordMergeMode,
                                                                    List<Pair<String, IndexedRecord>> expectedRecords) throws Exception {
    Set<String> metaCols = new HashSet<>(HoodieRecord.HOODIE_META_COLUMNS);
    HoodieTableMetaClient metaClient = HoodieTestUtils.createMetaClient(storageConf, tablePath);
    TableSchemaResolver resolver = new TableSchemaResolver(metaClient);
    HoodieSchema schema = resolver.getTableSchema();
    HoodieSchema schemaWithoutMeta = resolver.getTableSchema(false);
    // use reader context for conversion to engine specific objects
    HoodieReaderContext<T> readerContext = getHoodieReaderContext(tablePath, schema, getStorageConf(), metaClient);
    List<FileSlice> fileSlices = getFileSlicesToRead(storageConf, tablePath, metaClient, containsBaseFile, expectedLogFileNum);
    boolean sortOutput = !containsBaseFile;
    List<T> actualRecordList =
        readRecordsFromFileGroup(storageConf, tablePath, metaClient, fileSlices, schema, recordMergeMode, false, sortOutput);
    assertEquals(expectedRecords.size(), actualRecordList.size());
    actualRecordList.forEach(r -> assertRecordMatchesSchema(schema, r));
    Set<GenericRecord> actualRecordSet = actualRecordList.stream().map(r ->  readerContext.getRecordContext().convertToAvroRecord(r, schema))
        .map(r -> HoodieAvroUtils.removeFields(r, metaCols))
        .collect(Collectors.toSet());
    Set<GenericRecord> expectedRecordSet = expectedRecords.stream()
        .map(r -> resetByteBufferPosition((GenericRecord) r.getRight()))
        .map(r -> HoodieAvroUtils.rewriteRecordWithNewSchema(r, schemaWithoutMeta.toAvroSchema()))
        .collect(Collectors.toSet());
    compareRecordSets(expectedRecordSet, actualRecordSet);
  }

  private void compareRecordSets(Set<GenericRecord> expectedRecordSet, Set<GenericRecord> actualRecordSet) {
    Map<String, GenericRecord> expectedMap = new HashMap<>(expectedRecordSet.size());
    for (GenericRecord expectedRecord : expectedRecordSet) {
      expectedMap.put(expectedRecord.get("_row_key").toString(), expectedRecord);
    }
    Map<String, GenericRecord> actualMap = new HashMap<>(actualRecordSet.size());
    for (GenericRecord actualRecord : actualRecordSet) {
      actualMap.put(actualRecord.get("_row_key").toString(), actualRecord);
    }
    assertEquals(expectedMap.keySet(), actualMap.keySet());
    for (String key : actualMap.keySet()) {
      GenericRecord expectedRecord = expectedMap.get(key);
      GenericRecord actualRecord = actualMap.get(key);
      assertEquals(expectedRecord, actualRecord);
    }
  }

  protected void validateOutputFromFileGroupReader(StorageConfiguration<?> storageConf,
                                                   String tablePath,
                                                   boolean containsBaseFile,
                                                   int expectedLogFileNum,
                                                   RecordMergeMode recordMergeMode,
                                                   List<HoodieRecord> expectedHoodieRecords,
                                                   List<HoodieRecord> expectedHoodieUnmergedRecords,
                                                   String[] orderingFields) throws Exception {
    HoodieTableMetaClient metaClient = HoodieTestUtils.createMetaClient(storageConf, tablePath);
    HoodieSchema schema = new TableSchemaResolver(metaClient).getTableSchema();
    expectedHoodieRecords = getExpectedHoodieRecordsWithOrderingValue(expectedHoodieRecords, metaClient, schema);
    expectedHoodieUnmergedRecords = getExpectedHoodieRecordsWithOrderingValue(expectedHoodieUnmergedRecords, metaClient, schema);
    List<HoodieTestDataGenerator.RecordIdentifier> expectedRecords = convertHoodieRecords(expectedHoodieRecords, schema, orderingFields);
    List<HoodieTestDataGenerator.RecordIdentifier> expectedUnmergedRecords = convertHoodieRecords(expectedHoodieUnmergedRecords, schema, orderingFields);
    validateOutputFromFileGroupReaderWithExistingRecords(
        storageConf, tablePath, containsBaseFile, expectedLogFileNum, recordMergeMode,
        expectedRecords, expectedUnmergedRecords);
  }

  private static List<HoodieRecord> getExpectedHoodieRecordsWithOrderingValue(List<HoodieRecord> expectedHoodieRecords, HoodieTableMetaClient metaClient, HoodieSchema schema) {
    return expectedHoodieRecords.stream().map(rec -> {
      List<String> orderingFields = metaClient.getTableConfig().getOrderingFields();
      HoodieAvroIndexedRecord avroRecord = ((HoodieAvroIndexedRecord) rec);
      Comparable orderingValue = OrderingValues.create(orderingFields, field -> (Comparable) avroRecord.getColumnValueAsJava(schema, field, new TypedProperties()));
      return new HoodieAvroIndexedRecord(rec.getKey(), avroRecord.getData(), orderingValue);
    }).collect(Collectors.toList());
  }

  private void validateOutputFromFileGroupReaderWithExistingRecords(StorageConfiguration<?> storageConf,
                                                                    String tablePath,
                                                                    boolean containsBaseFile,
                                                                    int expectedLogFileNum,
                                                                    RecordMergeMode recordMergeMode,
                                                                    List<HoodieTestDataGenerator.RecordIdentifier> expectedRecords,
                                                                    List<HoodieTestDataGenerator.RecordIdentifier> expectedUnmergedRecords) throws Exception {
    HoodieTableMetaClient metaClient = HoodieTestUtils.createMetaClient(storageConf, tablePath);
    HoodieSchema schema = new TableSchemaResolver(metaClient).getTableSchema();
    // use reader context for conversion to engine specific objects
    HoodieReaderContext<T> readerContext = getHoodieReaderContext(tablePath, schema, getStorageConf(), metaClient);
    List<FileSlice> fileSlices = getFileSlicesToRead(storageConf, tablePath, metaClient, containsBaseFile, expectedLogFileNum);
    boolean sortOutput = !containsBaseFile;
    List<HoodieTestDataGenerator.RecordIdentifier> actualRecordList = convertEngineRecords(
        readRecordsFromFileGroup(storageConf, tablePath, metaClient, fileSlices, schema, recordMergeMode, false, sortOutput),
        schema, readerContext, metaClient.getTableConfig().getOrderingFields());
    // validate size is equivalent to ensure no duplicates are returned
    assertEquals(expectedRecords.size(), actualRecordList.size());
    assertEquals(new HashSet<>(expectedRecords), new HashSet<>(actualRecordList));
    // validate records can be read from file group as HoodieRecords
    actualRecordList = convertHoodieRecords(
        readHoodieRecordsFromFileGroup(storageConf, tablePath, metaClient, fileSlices, schema, recordMergeMode),
        schema, readerContext, metaClient.getTableConfig().getOrderingFields());
    assertEquals(expectedRecords.size(), actualRecordList.size());
    assertEquals(new HashSet<>(expectedRecords), new HashSet<>(actualRecordList));
    // validate unmerged records
    actualRecordList = convertEngineRecords(
        readRecordsFromFileGroup(storageConf, tablePath, metaClient, fileSlices, schema, recordMergeMode, true, false),
        schema, readerContext, metaClient.getTableConfig().getOrderingFields());
    assertEquals(expectedUnmergedRecords.size(), actualRecordList.size());
    assertEquals(new HashSet<>(expectedUnmergedRecords), new HashSet<>(actualRecordList));
  }

  private List<FileSlice> getFileSlicesToRead(StorageConfiguration<?> storageConf,
                                              String tablePath,
                                              HoodieTableMetaClient metaClient,
                                              boolean containsBaseFile,
                                              int expectedLogFileNum) {
    HoodieEngineContext engineContext = new HoodieLocalEngineContext(storageConf);
    HoodieMetadataConfig metadataConfig = HoodieMetadataConfig.newBuilder().build();
    FileSystemViewManager viewManager = FileSystemViewManager.createViewManager(
        engineContext,
        metadataConfig,
        FileSystemViewStorageConfig.newBuilder().build(),
        HoodieCommonConfig.newBuilder().build(),
        mc -> metaClient.getTableFormat().getMetadataFactory().create(
            engineContext, mc.getStorage(), metadataConfig, tablePath));
    HoodieTableFileSystemView fsView =
        (HoodieTableFileSystemView) viewManager.getFileSystemView(metaClient);
    List<String> relativePartitionPathList = FSUtils.getAllPartitionPaths(engineContext, metaClient, metadataConfig);
    List<FileSlice> fileSlices =
        relativePartitionPathList.stream().flatMap(fsView::getAllFileSlices)
            .collect(Collectors.toList());
    fileSlices.forEach(fileSlice -> {
      if (fileSlice.hasBootstrapBase()) {
        // bootstrap file points to an absolute path
        // Since the dataset is copied to a new tempDir for testing, we need to manipulate this path
        HoodieBaseFile baseFile = fileSlice.getBaseFile().get();
        String bootstrapPath = baseFile.getBootstrapBaseFile().get().getPath();
        String newBootstrapPath = tablePath + "/" + bootstrapPath.substring(bootstrapPath.indexOf("bootstrap_table"));
        baseFile.setBootstrapBaseFile(new BaseFile(newBootstrapPath));
      }
      List<String> logFilePathList = getLogFileListFromFileSlice(fileSlice);
      if (expectedLogFileNum >= 0) {
        assertEquals(expectedLogFileNum, logFilePathList.size());
      }
      assertEquals(containsBaseFile, fileSlice.getBaseFile().isPresent());
    });
    return fileSlices;
  }

  private List<T> readRecordsFromFileGroup(StorageConfiguration<?> storageConf,
                                           String tablePath,
                                           HoodieTableMetaClient metaClient,
                                           List<FileSlice> fileSlices,
                                           HoodieSchema schema,
                                           RecordMergeMode recordMergeMode,
                                           boolean isSkipMerge,
                                           boolean sortOutput) {

    List<T> actualRecordList = new ArrayList<>();
    TypedProperties props = buildProperties(metaClient, recordMergeMode);
    if (isSkipMerge) {
      props.setProperty(HoodieReaderConfig.MERGE_TYPE.key(), HoodieReaderConfig.REALTIME_SKIP_MERGE);
    }
    fileSlices.forEach(fileSlice -> {
      if (shouldValidatePartialRead(fileSlice, schema)) {
        assertThrows(IllegalArgumentException.class, () -> getHoodieFileGroupReader(storageConf, tablePath, metaClient, schema, fileSlice, 1, props, sortOutput));
      }
      try (HoodieFileGroupReader<T> fileGroupReader = getHoodieFileGroupReader(storageConf, tablePath, metaClient, schema, fileSlice, 0, props, sortOutput)) {
        readWithFileGroupReader(fileGroupReader, actualRecordList, schema, getHoodieReaderContext(tablePath, schema, storageConf, metaClient), sortOutput);
      } catch (Exception ex) {
        throw new RuntimeException(ex);
      }
    });
    return actualRecordList;
  }

  private HoodieFileGroupReader<T> getHoodieFileGroupReader(StorageConfiguration<?> storageConf,
                                                            String tablePath,
                                                            HoodieTableMetaClient metaClient,
                                                            HoodieSchema schema,
                                                            FileSlice fileSlice,
                                                            int start, TypedProperties props, boolean sortOutput) {
    return HoodieFileGroupReader.<T>builder()
        .withReaderContext(getHoodieReaderContext(tablePath, schema, storageConf, metaClient))
        .withHoodieTableMetaClient(metaClient)
        .withLatestCommitTime(metaClient.getActiveTimeline().lastInstant().get().requestedTime())
        .withBaseFileOption(fileSlice.getBaseFile())
        .withLogFiles(fileSlice.getLogFiles())
        .withPartitionPath(fileSlice.getPartitionPath())
        .withDataSchema(schema)
        .withRequestedSchema(schema)
        .withProps(props)
        .withStart((long) start)
        .withLength(fileSlice.getTotalFileSize())
        .withShouldUseRecordPosition(false)
        .withAllowInflightInstants(false)
        .withSortOutput(sortOutput)
        .build();
  }

  protected void readWithFileGroupReader(
      HoodieFileGroupReader<T> fileGroupReader,
      List<T> recordList,
      HoodieSchema schema,
      HoodieReaderContext<T> readerContext,
      boolean sortOutput) throws IOException {
    String lastKey = null;
    try (ClosableIterator<T> fileGroupReaderIterator = fileGroupReader.getClosableIterator()) {
      while (fileGroupReaderIterator.hasNext()) {
        T next = fileGroupReaderIterator.next();
        if (sortOutput) {
          String currentKey = readerContext.getRecordContext().getRecordKey(next, schema);
          assertTrue(lastKey == null || lastKey.compareTo(currentKey) < 0, "Record keys should be sorted within the file group");
          lastKey = currentKey;
        }
        recordList.add(next);
      }
    }
  }

  private List<HoodieRecord<T>> readHoodieRecordsFromFileGroup(StorageConfiguration<?> storageConf,
                                                               String tablePath,
                                                               HoodieTableMetaClient metaClient,
                                                               List<FileSlice> fileSlices,
                                                               HoodieSchema schema,
                                                               RecordMergeMode recordMergeMode) {

    List<HoodieRecord<T>> actualRecordList = new ArrayList<>();
    TypedProperties props = buildProperties(metaClient, recordMergeMode);
    fileSlices.forEach(fileSlice -> {
      try (HoodieFileGroupReader<T> fileGroupReader = getHoodieFileGroupReader(storageConf, tablePath, metaClient, schema, fileSlice, 0, props, false);
           ClosableIterator<HoodieRecord<T>> iter = fileGroupReader.getClosableHoodieRecordIterator()) {
        while (iter.hasNext()) {
          actualRecordList.add(iter.next());
        }
      } catch (IOException ex) {
        throw new UncheckedIOException(ex);
      }
    });
    return actualRecordList;
  }

  private TypedProperties buildProperties(HoodieTableMetaClient metaClient, RecordMergeMode recordMergeMode) {
    TypedProperties props = new TypedProperties();
    props.setProperty(HoodieTableConfig.ORDERING_FIELDS.key(), metaClient.getTableConfig().getOrderingFieldsStr().orElse(""));
    props.setProperty("hoodie.payload.ordering.field", metaClient.getTableConfig().getOrderingFieldsStr().orElse(""));
    props.setProperty(RECORD_MERGE_MODE.key(), recordMergeMode.name());
    if (recordMergeMode.equals(RecordMergeMode.CUSTOM)) {
      props.setProperty(RECORD_MERGE_STRATEGY_ID.key(), PAYLOAD_BASED_MERGE_STRATEGY_UUID);
      props.setProperty(PAYLOAD_CLASS_NAME.key(), getCustomPayload());
    }
    props.setProperty(HoodieMemoryConfig.MAX_MEMORY_FOR_MERGE.key(), String.valueOf(HoodieMemoryConfig.MAX_MEMORY_FOR_MERGE.defaultValue()));
    props.setProperty(HoodieMemoryConfig.SPILLABLE_MAP_BASE_PATH.key(), metaClient.getTempFolderPath());
    props.setProperty(HoodieCommonConfig.SPILLABLE_DISK_MAP_TYPE.key(), ExternalSpillableMap.DiskMapType.ROCKS_DB.name());
    props.setProperty(HoodieCommonConfig.DISK_MAP_BITCASK_COMPRESSION_ENABLED.key(), "false");
    if (metaClient.getTableConfig().contains(PARTITION_FIELDS)) {
      props.setProperty(PARTITION_FIELDS.key(), metaClient.getTableConfig().getString(PARTITION_FIELDS));
    }
    return props;
  }

  private boolean shouldValidatePartialRead(FileSlice fileSlice, HoodieSchema requestedSchema) {
    if (fileSlice.getLogFiles().findAny().isPresent()) {
      return true;
    }
    if (fileSlice.getBaseFile().get().getBootstrapBaseFile().isPresent()) {
      //TODO: [HUDI-8169] this code path will not hit until we implement bootstrap tests
      Pair<List<HoodieSchemaField>, List<HoodieSchemaField>> dataAndMetaCols = FileGroupReaderSchemaHandler.getDataAndMetaCols(requestedSchema);
      return !dataAndMetaCols.getLeft().isEmpty() && !dataAndMetaCols.getRight().isEmpty();
    }
    return false;
  }

  protected List<Pair<String, IndexedRecord>> mergeIndexedRecordLists(List<Pair<String, IndexedRecord>> updates, List<Pair<String, IndexedRecord>> existing) {
    Set<String> updatedKeys = updates.stream().map(Pair::getLeft).collect(Collectors.toSet());
    return Stream.concat(updates.stream(), existing.stream().filter(record -> !updatedKeys.contains(record.getLeft())))
        .collect(Collectors.toList());
  }

  protected List<HoodieRecord> mergeRecordLists(List<HoodieRecord> updates, List<HoodieRecord> existing) {
    Set<String> updatedKeys = updates.stream().map(HoodieRecord::getRecordKey).collect(Collectors.toSet());
    return Stream.concat(updates.stream(), existing.stream().filter(record -> !updatedKeys.contains(record.getRecordKey())))
            .collect(Collectors.toList());
  }

  private List<HoodieTestDataGenerator.RecordIdentifier> convertHoodieRecords(List<HoodieRecord> records, HoodieSchema schema, String[] orderingFields) {
    return records.stream().map(record -> HoodieTestDataGenerator.RecordIdentifier.fromTripTestPayload((HoodieAvroIndexedRecord) record, orderingFields)).collect(Collectors.toList());
  }

  private List<HoodieTestDataGenerator.RecordIdentifier> convertEngineRecords(List<T> records, HoodieSchema schema, HoodieReaderContext<T> readerContext, List<String> preCombineFields) {
    return records.stream()
        .map(record -> new HoodieTestDataGenerator.RecordIdentifier(
            readerContext.getRecordContext().getValue(record, schema, KEY_FIELD_NAME).toString(),
            readerContext.getRecordContext().getValue(record, schema, PARTITION_FIELD_NAME).toString(),
            OrderingValues.create(preCombineFields,
                    field -> (Comparable) readerContext.getRecordContext().getValue(record, schema, field))
                .toString(),
            readerContext.getRecordContext().getValue(record, schema, RIDER_FIELD_NAME).toString()))
        .collect(Collectors.toList());
  }

  private List<HoodieTestDataGenerator.RecordIdentifier> convertHoodieRecords(List<HoodieRecord<T>> records, HoodieSchema schema, HoodieReaderContext<T> readerContext,
                                                                              List<String> orderingFields) {
    TypedProperties props = new TypedProperties();
    props.setProperty(HoodieTableConfig.ORDERING_FIELDS.key(), String.join(",", orderingFields));
    return records.stream()
        .map(record -> {
          T data = readerContext.getRecordContext().extractDataFromRecord(record, schema, props);
          return new HoodieTestDataGenerator.RecordIdentifier(
              record.getRecordKey(),
              removeHiveStylePartition(record.getPartitionPath()),
              record.getOrderingValue(schema, props, orderingFields.toArray(new String[0])).toString(),
              readerContext.getRecordContext().getValue(data, schema, RIDER_FIELD_NAME).toString());
        })
        .collect(Collectors.toList());
  }

  private static String removeHiveStylePartition(String partitionPath) {
    int indexOf = partitionPath.indexOf("=");
    if (indexOf > 0) {
      return partitionPath.substring(indexOf + 1);
    }
    return partitionPath;
  }

  private static IndexedRecord resetByteBufferPosition(IndexedRecord record) {
    for (Schema.Field field : record.getSchema().getFields()) {
      Object value = record.get(field.pos());
      resetByteBufferField(value, field.schema());
    }
    return record;
  }

  private static void resetByteBufferField(Object value, Schema fieldSchema) {
    if (value == null) {
      return;
    }
    Schema.Type fieldType = HoodieAvroUtils.unwrapNullable(fieldSchema).getType();
    if (fieldType == Schema.Type.BYTES || fieldType == Schema.Type.FIXED) {
      // Reset position of ByteBuffer or Fixed type fields
      if (value instanceof ByteBuffer) {
        ((ByteBuffer) value).rewind();
      }
    } else if (fieldType == Schema.Type.RECORD) {
      resetByteBufferPosition((IndexedRecord) value);
    } else if (fieldType == Schema.Type.ARRAY) {
      ((List<Object>) value).forEach(element -> resetByteBufferField(element, fieldSchema.getElementType()));
    } else if (fieldType == Schema.Type.MAP) {
      ((Map<Object, Object>) value).values().forEach(element -> resetByteBufferField(element, fieldSchema.getValueType()));
    }
  }
}
