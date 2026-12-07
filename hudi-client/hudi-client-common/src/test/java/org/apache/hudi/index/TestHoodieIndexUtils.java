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

package org.apache.hudi.index;

import org.apache.hudi.common.config.RecordMergeMode;
import org.apache.hudi.common.data.HoodieData;
import org.apache.hudi.common.data.HoodieListData;
import org.apache.hudi.common.data.HoodieListPairData;
import org.apache.hudi.common.data.HoodiePairData;
import org.apache.hudi.common.engine.HoodieEngineContext;
import org.apache.hudi.common.engine.HoodieLocalEngineContext;
import org.apache.hudi.common.engine.LocalTaskContextSupplier;
import org.apache.hudi.common.engine.TaskContextSupplier;
import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.model.HoodieBaseFile;
import org.apache.hudi.common.model.HoodieEmptyRecord;
import org.apache.hudi.common.model.HoodieFileGroupId;
import org.apache.hudi.common.model.HoodieKey;
import org.apache.hudi.common.model.HoodieOperation;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieRecordGlobalLocation;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaField;
import org.apache.hudi.common.schema.HoodieSchemaType;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.TableSchemaResolver;
import org.apache.hudi.common.table.view.SyncableFileSystemView;
import org.apache.hudi.common.testutils.HoodieTestUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.exception.HoodieMetadataIndexException;
import org.apache.hudi.exception.HoodieMultipleMatchesException;
import org.apache.hudi.keygen.constant.KeyGeneratorOptions;
import org.apache.hudi.metadata.MetadataPartitionType;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.table.HoodieTable;
import org.apache.hudi.testutils.HoodieWriteableTestTable;

import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.IndexedRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.Mock;
import org.mockito.MockedConstruction;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;

import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.hudi.common.config.HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_ENABLE_PROP;
import static org.apache.hudi.common.testutils.HoodieTestUtils.createSimpleRecord;
import static org.apache.hudi.common.testutils.SchemaTestUtil.getSchemaFromResource;
import static org.apache.hudi.index.HoodieIndexUtils.isSecondaryIndexSupportedType;
import static org.apache.hudi.metadata.HoodieTableMetadataUtil.PARTITION_NAME_SECONDARY_INDEX;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Test cases for HoodieIndexUtils.
 */
public class TestHoodieIndexUtils {

  @Mock
  private HoodieTableMetaClient mockMetaClient;

  @Mock
  private HoodieTableConfig mockTableConfig;

  @BeforeEach
  public void setUp() {
    MockitoAnnotations.openMocks(this);
    when(mockMetaClient.getTableConfig()).thenReturn(mockTableConfig);
  }

  /**
   * Test eligibility check for secondary index with supported data types.
   * 
   * Given: A schema with supported data types (String/CHAR, Int, Long, Float, Double) and record index enabled
   * When: Checking eligibility for secondary index creation
   * Then: Should not throw exception as all data types are supported and record index requirement is met
   */
  @Test
  public void testIsEligibleForSecondaryIndexWithSupportedDataTypes() {
    // Given: A schema with supported data types for secondary index (String/CHAR, Int, Long, Float, Double)
    // Note: CHAR is represented as STRING in Avro schema
    HoodieSchema schema = HoodieSchema.createRecord("TestRecord", null, null, Arrays.asList(
        HoodieSchemaField.of("stringField", HoodieSchema.create(HoodieSchemaType.STRING)),
        HoodieSchemaField.of("charField", HoodieSchema.create(HoodieSchemaType.STRING)),
        HoodieSchemaField.of("intField", HoodieSchema.createNullable(HoodieSchemaType.INT)),
        HoodieSchemaField.of("longField", HoodieSchema.create(HoodieSchemaType.LONG)),
        HoodieSchemaField.of("doubleField", HoodieSchema.create(HoodieSchemaType.DOUBLE))
    ));

    // Mock the schema resolver
    try (MockedConstruction<TableSchemaResolver> mockedResolver = Mockito.mockConstruction(TableSchemaResolver.class,
        (mock, context) -> when(mock.getTableSchema()).thenReturn(schema))) {

      // Test case 1: Secondary index with record index already present
      // Given: Record index partition already exists
      Set<String> partitions = new HashSet<>();
      partitions.add(MetadataPartitionType.RECORD_INDEX.getPartitionPath());
      when(mockTableConfig.getMetadataPartitions()).thenReturn(partitions);

      Map<String, Map<String, String>> columns = new HashMap<>();
      columns.put("stringField", Collections.emptyMap());
      Map<String, String> options = new HashMap<>();

      // When: Checking eligibility for secondary index
      // Then: Should not throw exception because data type is supported and record index exists
      assertDoesNotThrow(() -> HoodieIndexUtils.validateEligibilityForSecondaryOrExpressionIndex(
          mockMetaClient, PARTITION_NAME_SECONDARY_INDEX, options, columns, "test_index"));

      // Test case 2: Secondary index with record index enabled in options
      // Given: No record index partition but enabled in options
      when(mockTableConfig.getMetadataPartitions()).thenReturn(Collections.emptySet());
      options.put(GLOBAL_RECORD_LEVEL_INDEX_ENABLE_PROP.key(), "true");

      // When: Checking eligibility for secondary index
      // Then: Should not throw exception because data type is supported and record index is enabled
      assertDoesNotThrow(() -> HoodieIndexUtils.validateEligibilityForSecondaryOrExpressionIndex(
          mockMetaClient, PARTITION_NAME_SECONDARY_INDEX, options, columns, "test_index"));

      // Test case 3: Secondary index with multiple supported fields (including float and double)
      // Given: Multiple columns with supported data types
      columns.clear();
      columns.put("stringField", Collections.emptyMap());
      columns.put("intField", Collections.emptyMap());
      columns.put("longField", Collections.emptyMap());
      columns.put("doubleField", Collections.emptyMap());

      // When: Checking eligibility for secondary index with multiple columns
      // Then: Should not throw exception because all data types are supported
      assertDoesNotThrow(() -> HoodieIndexUtils.validateEligibilityForSecondaryOrExpressionIndex(
          mockMetaClient, PARTITION_NAME_SECONDARY_INDEX, options, columns, "test_index"));
      // Test case 5: Secondary index with double field alone
      // Given: Column with double data type
      columns.clear();
      columns.put("doubleField", Collections.emptyMap());
      
      // When: Checking eligibility for secondary index with double field
      // Then: Should not throw exception because double is now supported
      assertDoesNotThrow(() -> HoodieIndexUtils.validateEligibilityForSecondaryOrExpressionIndex(
          mockMetaClient, PARTITION_NAME_SECONDARY_INDEX, options, columns, "test_index"));
    }
  }

  /**
   * Test validation of data types for secondary index.
   *
   * Given: A schema with various data types including supported (String/CHAR, Int, Long) and unsupported (Double, Boolean, Array, Map, Struct) types
   * When: Validating each data type for secondary index compatibility
   * Then: Should return true for supported types and false for unsupported types
   */
  @Test
  public void testValidateDataTypeForSecondaryIndex() {
    // Create a schema with various data types
    HoodieSchema schema = HoodieSchema.createRecord("TestRecord", null, null, Arrays.asList(
        HoodieSchemaField.of("stringField", HoodieSchema.create(HoodieSchemaType.STRING)),
        HoodieSchemaField.of("charField", HoodieSchema.create(HoodieSchemaType.STRING)), // CHAR is represented as STRING
        HoodieSchemaField.of("intField", HoodieSchema.createNullable(HoodieSchemaType.INT)),
        HoodieSchemaField.of("longField", HoodieSchema.create(HoodieSchemaType.LONG)),
        HoodieSchemaField.of("timestampField", HoodieSchema.create(HoodieSchemaType.LONG), null, 0L), // timestamp as long
        HoodieSchemaField.of("booleanField", HoodieSchema.create(HoodieSchemaType.BOOLEAN)),
        HoodieSchemaField.of("floatField", HoodieSchema.create(HoodieSchemaType.FLOAT)),
        HoodieSchemaField.of("doubleField", HoodieSchema.create(HoodieSchemaType.DOUBLE)),
        HoodieSchemaField.of("arrayField", HoodieSchema.createArray(HoodieSchema.create(HoodieSchemaType.STRING))),
        HoodieSchemaField.of("mapField", HoodieSchema.createMap(HoodieSchema.create(HoodieSchemaType.INT))),
        HoodieSchemaField.of("structField", HoodieSchema.createRecord("NestedRecord", null, null, Arrays.asList(
            HoodieSchemaField.of("nestedString", HoodieSchema.create(HoodieSchemaType.STRING))
        )))
    ));

    // Test supported types for secondary index
    assertTrue(isSecondaryIndexSupportedType(schema.getField("stringField").get().schema()));
    assertTrue(isSecondaryIndexSupportedType(schema.getField("charField").get().schema())); // CHAR as STRING
    assertTrue(isSecondaryIndexSupportedType(schema.getField("intField").get().schema()));
    assertTrue(isSecondaryIndexSupportedType(schema.getField("longField").get().schema()));
    assertTrue(isSecondaryIndexSupportedType(schema.getField("timestampField").get().schema()));
    assertTrue(isSecondaryIndexSupportedType(schema.getField("doubleField").get().schema()));

    // Test unsupported types for secondary index
    assertFalse(isSecondaryIndexSupportedType(schema.getField("booleanField").get().schema()));
    assertFalse(isSecondaryIndexSupportedType(schema.getField("arrayField").get().schema()));
    assertFalse(isSecondaryIndexSupportedType(schema.getField("mapField").get().schema()));
    assertFalse(isSecondaryIndexSupportedType(schema.getField("structField").get().schema()));
    assertTrue(isSecondaryIndexSupportedType(schema.getField("floatField").get().schema()));
  }

  /**
   * Test validation of logical types for secondary index.
   *
   * Given: A schema with all Avro logical types including supported (timestampMillis, timestampMicros, date, timeMillis, timeMicros) 
   *        and unsupported (decimal, uuid, duration, localTimestampMillis, localTimestampMicros)
   * When: Validating each logical type for secondary index compatibility
   * Then: Should return true only for timestamp and date/time logical types, false for others
   */
  @Test
  public void testValidateDataTypeForSecondaryIndexWithLogicalTypes() {
    // Supported logical types
    HoodieSchema timestampMillis = HoodieSchema.createTimestampMillis();
    HoodieSchema timestampMicros = HoodieSchema.createTimestampMicros();
    HoodieSchema date = HoodieSchema.createDate();
    HoodieSchema timeMillis = HoodieSchema.createTimeMillis();
    HoodieSchema timeMicros = HoodieSchema.createTimeMicros();

    // Unsupported logical types
    HoodieSchema decimalBytesBackedField = HoodieSchema.createDecimal(10, 2);
    HoodieSchema decimalFixedBackedField = HoodieSchema.createDecimal("decimal_fixed", null, null, 10, 2, 16);
    assertInstanceOf(HoodieSchema.Decimal.class, decimalBytesBackedField);
    assertInstanceOf(HoodieSchema.Decimal.class, decimalFixedBackedField);
    assertFalse(((HoodieSchema.Decimal) decimalBytesBackedField).isFixed());
    assertTrue(((HoodieSchema.Decimal) decimalFixedBackedField).isFixed());

    HoodieSchema uuid = HoodieSchema.createUUID();
    HoodieSchema localTimestampMillis = HoodieSchema.createLocalTimestampMillis();
    HoodieSchema localTimestampMicros = HoodieSchema.createLocalTimestampMicros();

    HoodieSchema schemaWithLogicalTypes = HoodieSchema.createRecord("TestRecord", null, null, Arrays.asList(
        HoodieSchemaField.of("timestampMillisField", timestampMillis),
        HoodieSchemaField.of("timestampMicrosField", timestampMicros),
        HoodieSchemaField.of("dateField", date),
        HoodieSchemaField.of("timeMillisField", timeMillis),
        HoodieSchemaField.of("timeMicrosField", timeMicros),
        HoodieSchemaField.of("decimalBytesBackedField", decimalBytesBackedField),
        HoodieSchemaField.of("decimalFixedBackedField", decimalFixedBackedField),
        HoodieSchemaField.of("uuidField", uuid),
        HoodieSchemaField.of("localTimestampMillisField", localTimestampMillis),
        HoodieSchemaField.of("localTimestampMicrosField", localTimestampMicros)
    ));

    // Test supported timestamp and date/time logical types
    assertTrue(isSecondaryIndexSupportedType(schemaWithLogicalTypes.getField("timestampMillisField").get().schema()));
    assertTrue(isSecondaryIndexSupportedType(schemaWithLogicalTypes.getField("timestampMicrosField").get().schema()));
    assertTrue(isSecondaryIndexSupportedType(schemaWithLogicalTypes.getField("dateField").get().schema()));
    assertTrue(isSecondaryIndexSupportedType(schemaWithLogicalTypes.getField("timeMillisField").get().schema()));
    assertTrue(isSecondaryIndexSupportedType(schemaWithLogicalTypes.getField("timeMicrosField").get().schema()));

    // Test unsupported logical types
    assertFalse(isSecondaryIndexSupportedType(schemaWithLogicalTypes.getField("decimalBytesBackedField").get().schema()));
    assertFalse(isSecondaryIndexSupportedType(schemaWithLogicalTypes.getField("decimalFixedBackedField").get().schema()));
    assertFalse(isSecondaryIndexSupportedType(schemaWithLogicalTypes.getField("uuidField").get().schema()));
    assertFalse(isSecondaryIndexSupportedType(schemaWithLogicalTypes.getField("localTimestampMillisField").get().schema()));
    assertFalse(isSecondaryIndexSupportedType(schemaWithLogicalTypes.getField("localTimestampMicrosField").get().schema()));
  }

  /**
   * Test eligibility check for secondary index with unsupported data types.
   * 
   * Given: A schema with unsupported data types (Boolean, Decimal) and record index enabled
   * When: Checking eligibility for secondary index creation
   * Then: Should throw HoodieMetadataIndexException as these data types are not supported for secondary index
   */
  @Test
  public void testIsEligibleForSecondaryIndexWithUnsupportedDataTypes() {
    // Given: A schema with unsupported data types for secondary index (Boolean, Decimal)
    // Note: Float and Double are now supported
    HoodieSchema decimalType = HoodieSchema.createDecimal(10, 2);
    HoodieSchema schema = HoodieSchema.createRecord("TestRecord", null, null, Arrays.asList(
        HoodieSchemaField.of("stringField", HoodieSchema.create(HoodieSchemaType.STRING)),
        HoodieSchemaField.of("floatField", HoodieSchema.create(HoodieSchemaType.FLOAT)),
        HoodieSchemaField.of("doubleField", HoodieSchema.create(HoodieSchemaType.DOUBLE)),
        HoodieSchemaField.of("booleanField", HoodieSchema.create(HoodieSchemaType.BOOLEAN)),
        HoodieSchemaField.of("decimalField", decimalType)
    ));

    // Mock the schema resolver
    try (MockedConstruction<TableSchemaResolver> mockedResolver = Mockito.mockConstruction(TableSchemaResolver.class,
        (mock, context) -> when(mock.getTableSchema()).thenReturn(schema))) {

      // Given: Record index partition exists
      Set<String> partitions = new HashSet<>();
      partitions.add(MetadataPartitionType.RECORD_INDEX.getPartitionPath());
      when(mockTableConfig.getMetadataPartitions()).thenReturn(partitions);

      Map<String, Map<String, String>> columns = new HashMap<>();
      Map<String, String> options = new HashMap<>();

      // Test case 1: Supported float field (now supported)
      // Given: Column with float data type
      columns.put("floatField", Collections.emptyMap());
      
      // When: Checking eligibility for secondary index
      // Then: Should not throw exception because float is now supported for secondary index
      assertDoesNotThrow(() -> HoodieIndexUtils.validateEligibilityForSecondaryOrExpressionIndex(
          mockMetaClient, PARTITION_NAME_SECONDARY_INDEX, options, columns, "test_index"));
      
      // Test case 2: Supported double field (now supported)
      // Given: Column with double data type
      columns.clear();
      columns.put("doubleField", Collections.emptyMap());
      
      // When: Checking eligibility for secondary index
      // Then: Should not throw exception because double is now supported for secondary index
      assertDoesNotThrow(() -> HoodieIndexUtils.validateEligibilityForSecondaryOrExpressionIndex(
          mockMetaClient, PARTITION_NAME_SECONDARY_INDEX, options, columns, "test_index"));
      
      // Test case 3: Unsupported boolean field
      // Given: Column with boolean data type
      columns.clear();
      columns.put("booleanField", Collections.emptyMap());
      
      // When: Checking eligibility for secondary index
      // Then: Should throw exception because boolean is not supported for secondary index
      HoodieMetadataIndexException ex3 = assertThrows(HoodieMetadataIndexException.class,
          () -> HoodieIndexUtils.validateEligibilityForSecondaryOrExpressionIndex(
              mockMetaClient, PARTITION_NAME_SECONDARY_INDEX, options, columns, "test_index"));
      assertTrue(ex3.getMessage().contains("unsupported data type"));
      assertTrue(ex3.getMessage().contains("BOOLEAN"));
      assertTrue(ex3.getMessage().contains("Secondary indexes only support"));
      
      // Test case 4: Unsupported decimal field
      // Given: Column with decimal data type
      columns.clear();
      columns.put("decimalField", Collections.emptyMap());
      
      // When: Checking eligibility for secondary index
      // Then: Should throw exception because decimal is not supported for secondary index
      HoodieMetadataIndexException ex4 = assertThrows(HoodieMetadataIndexException.class,
          () -> HoodieIndexUtils.validateEligibilityForSecondaryOrExpressionIndex(
              mockMetaClient, PARTITION_NAME_SECONDARY_INDEX, options, columns, "test_index"));
      assertTrue(ex4.getMessage().contains("unsupported data type"));
      assertTrue(ex4.getMessage().contains("DECIMAL"));
      assertTrue(ex4.getMessage().contains("Secondary indexes only support"));

      // Test case 5: Mix of supported fields (now including double)
      // Given: Columns with supported types (string and double)
      columns.clear();
      columns.put("stringField", Collections.emptyMap());
      columns.put("doubleField", Collections.emptyMap());
      
      // When: Checking eligibility for secondary index
      // Then: Should not throw exception because both field types are now supported
      assertDoesNotThrow(() -> HoodieIndexUtils.validateEligibilityForSecondaryOrExpressionIndex(
          mockMetaClient, PARTITION_NAME_SECONDARY_INDEX, options, columns, "test_index"));
    }
  }

  /**
   * Test eligibility check for secondary index with logical types.
   * 
   * Given: A schema with timestamp and date logical types and record index enabled
   * When: Checking eligibility for secondary index creation
   * Then: Should not throw exception as timestamp and date logical types are supported
   */
  @Test
  public void testIsEligibleForSecondaryIndexWithLogicalTypes() {
    // Given: A schema with timestamp and date logical types
    HoodieSchema timestampMillis = HoodieSchema.createTimestampMillis();
    HoodieSchema date = HoodieSchema.createDate();

    HoodieSchema schema = HoodieSchema.createRecord("TestRecord", null, null, Arrays.asList(
          HoodieSchemaField.of("timestampField", timestampMillis),
          HoodieSchemaField.of("dateField", date)
        ));
    // Mock the schema resolver
    try (MockedConstruction<TableSchemaResolver> mockedResolver = Mockito.mockConstruction(TableSchemaResolver.class,
        (mock, context) -> when(mock.getTableSchema()).thenReturn(schema))) {

      // Given: Record index partition exists
      Set<String> partitions = new HashSet<>();
      partitions.add(MetadataPartitionType.RECORD_INDEX.getPartitionPath());
      when(mockTableConfig.getMetadataPartitions()).thenReturn(partitions);

      Map<String, Map<String, String>> columns = new HashMap<>();
      columns.put("timestampField", Collections.emptyMap());
      columns.put("dateField", Collections.emptyMap());
      Map<String, String> options = new HashMap<>();

      // When: Checking eligibility for secondary index with logical types
      // Then: Should not throw exception because timestamp and date logical types are supported
      assertDoesNotThrow(() -> HoodieIndexUtils.validateEligibilityForSecondaryOrExpressionIndex(
          mockMetaClient, PARTITION_NAME_SECONDARY_INDEX, options, columns, "test_index"));
    }
  }

  /**
   * Test eligibility check for secondary index without record index.
   * 
   * Given: A schema with supported data types but no record index enabled
   * When: Checking eligibility for secondary index creation
   * Then: Should throw HoodieMetadataIndexException as record index is a prerequisite for secondary index
   */
  @Test
  public void testIsEligibleForSecondaryIndexWithoutRecordIndex() {
    // Given: A schema with supported data types
    HoodieSchema schema = HoodieSchema.createRecord("TestRecord", null, null, Collections.singletonList(
        HoodieSchemaField.of("stringField", HoodieSchema.create(HoodieSchemaType.STRING))
    ));

    // Mock the schema resolver
    try (MockedConstruction<TableSchemaResolver> mockedResolver = Mockito.mockConstruction(TableSchemaResolver.class,
        (mock, context) -> when(mock.getTableSchema()).thenReturn(schema))) {

      // Test case 1: No record index partition and not enabled in options
      // Given: No record index partition exists and not enabled in options
      when(mockTableConfig.getMetadataPartitions()).thenReturn(Collections.emptySet());

      Map<String, Map<String, String>> columns = new HashMap<>();
      columns.put("stringField", Collections.emptyMap());
      Map<String, String> options = new HashMap<>();

      // When: Checking eligibility for secondary index
      // Then: Should throw exception because record index is required for secondary index
      HoodieMetadataIndexException ex = assertThrows(HoodieMetadataIndexException.class,
          () -> HoodieIndexUtils.validateEligibilityForSecondaryOrExpressionIndex(
              mockMetaClient, PARTITION_NAME_SECONDARY_INDEX, options, columns, "test_index"));
      assertTrue(ex.getMessage().contains("Record index is required"));
      assertTrue(ex.getMessage().contains("not enabled"));

      // Test case 2: Record index explicitly disabled
      // Given: Record index is explicitly disabled in options
      options.put(GLOBAL_RECORD_LEVEL_INDEX_ENABLE_PROP.key(), "false");
      
      // When: Checking eligibility for secondary index
      // Then: Should throw exception because record index is disabled
      HoodieMetadataIndexException ex2 = assertThrows(HoodieMetadataIndexException.class,
          () -> HoodieIndexUtils.validateEligibilityForSecondaryOrExpressionIndex(
              mockMetaClient, PARTITION_NAME_SECONDARY_INDEX, options, columns, "test_index"));
      assertTrue(ex2.getMessage().contains("Record index is required"));
      assertTrue(ex2.getMessage().contains("not enabled"));
    }
  }

  /**
   * Test eligibility check for expression index with various data types.
   * 
   * Given: A schema with primitive and complex data types
   * When: Checking eligibility for expression index creation
   * Then: Should not throw exception for primitive types and throw for complex types
   */
  @Test
  public void testIsEligibleForExpressionIndex() {
    // Given: A schema with various data types including complex types
    HoodieSchema schema = HoodieSchema.createRecord("TestRecord", null, null, Arrays.asList(
        HoodieSchemaField.of("stringField", HoodieSchema.create(HoodieSchemaType.STRING)),
        HoodieSchemaField.of("floatField", HoodieSchema.create(HoodieSchemaType.FLOAT)),
        HoodieSchemaField.of("arrayField", HoodieSchema.createArray(HoodieSchema.create(HoodieSchemaType.STRING))),
        HoodieSchemaField.of("mapField", HoodieSchema.createMap(HoodieSchema.create(HoodieSchemaType.INT)))
    ));

    // Mock the schema resolver
    try (MockedConstruction<TableSchemaResolver> mockedResolver = Mockito.mockConstruction(TableSchemaResolver.class,
        (mock, context) -> when(mock.getTableSchema()).thenReturn(schema))) {

      Map<String, Map<String, String>> columns = new HashMap<>();
      Map<String, String> options = new HashMap<>();

      // Test case 1: Expression index with primitive string type
      // Given: Column with string data type
      columns.put("stringField", Collections.emptyMap());
      
      // When: Checking eligibility for expression index
      // Then: Should not throw exception because string is a primitive type
      assertDoesNotThrow(() -> HoodieIndexUtils.validateEligibilityForSecondaryOrExpressionIndex(
          mockMetaClient, "EXPRESSION_INDEX", options, columns, "test_index"));

      // Test case 2: Expression index with float type
      // Given: Column with float data type
      columns.clear();
      columns.put("floatField", Collections.emptyMap());
      
      // When: Checking eligibility for expression index
      // Then: Should not throw exception because float is a primitive type (allowed for expression index)
      assertDoesNotThrow(() -> HoodieIndexUtils.validateEligibilityForSecondaryOrExpressionIndex(
          mockMetaClient, "EXPRESSION_INDEX", options, columns, "test_index"));

      // Test case 3: Expression index with complex array type
      // Given: Column with array data type
      columns.clear();
      columns.put("arrayField", Collections.emptyMap());
      
      // When: Checking eligibility for expression index
      // Then: Should throw exception because array is a complex type
      HoodieMetadataIndexException ex = assertThrows(HoodieMetadataIndexException.class,
          () -> HoodieIndexUtils.validateEligibilityForSecondaryOrExpressionIndex(
              mockMetaClient, "EXPRESSION_INDEX", options, columns, "test_index"));
      assertTrue(ex.getMessage().contains("Complex types"));
      assertTrue(ex.getMessage().contains("ARRAY"));

      // Test case 4: Expression index with complex map type
      // Given: Column with map data type
      columns.clear();
      columns.put("mapField", Collections.emptyMap());
      
      // When: Checking eligibility for expression index
      // Then: Should throw exception because map is a complex type
      HoodieMetadataIndexException ex2 = assertThrows(HoodieMetadataIndexException.class,
          () -> HoodieIndexUtils.validateEligibilityForSecondaryOrExpressionIndex(
              mockMetaClient, "EXPRESSION_INDEX", options, columns, "test_index"));
      assertTrue(ex2.getMessage().contains("Complex types"));
      assertTrue(ex2.getMessage().contains("MAP"));
    }
  }

  /**
   * Test eligibility check for expression index with nullable fields.
   * 
   * Given: A schema with nullable primitive fields
   * When: Checking eligibility for expression index creation
   * Then: Should not throw exception as nullable primitive types are allowed
   */
  @Test
  public void testIsEligibleForExpressionIndexWithNullableFields() {
    // An int with default 0 must have the int type defined first.
    // If null is defined first, which HoodieSchema#createNullable does, an error will be thrown
    HoodieSchema nullableIntWithDefault = HoodieSchema.createUnion(HoodieSchema.create(HoodieSchemaType.INT), HoodieSchema.create(HoodieSchemaType.NULL));
    // Given: A schema with nullable fields (union types)
    HoodieSchema schema = HoodieSchema.createRecord("TestRecord", null, null, Arrays.asList(
        HoodieSchemaField.of("nullableStringField", HoodieSchema.create(HoodieSchemaType.STRING)),
        HoodieSchemaField.of("nullableIntField", nullableIntWithDefault, null, 0)
    ));
    // Mock the schema resolver
    try (MockedConstruction<TableSchemaResolver> mockedResolver = Mockito.mockConstruction(TableSchemaResolver.class,
        (mock, context) -> when(mock.getTableSchema()).thenReturn(schema))) {

      Map<String, Map<String, String>> columns = new HashMap<>();
      columns.put("nullableStringField", Collections.emptyMap());
      columns.put("nullableIntField", Collections.emptyMap());
      Map<String, String> options = new HashMap<>();

      // When: Checking eligibility for expression index with nullable fields
      // Then: Should not throw exception because nullable primitive types are allowed
      assertDoesNotThrow(() -> HoodieIndexUtils.validateEligibilityForSecondaryOrExpressionIndex(
          mockMetaClient, "EXPRESSION_INDEX", options, columns, "test_index"));
    }
  }

  /**
   * Test eligibility check for secondary index with nullable fields.
   * 
   * Given: A schema with nullable fields of supported types and record index enabled
   * When: Checking eligibility for secondary index creation
   * Then: Should not throw exception as nullable versions of supported types are allowed
   */
  @Test
  public void testIsEligibleForSecondaryIndexWithNullableFields() {
    HoodieSchema nullableIntWithDefault = HoodieSchema.createUnion(HoodieSchema.create(HoodieSchemaType.INT), HoodieSchema.create(HoodieSchemaType.NULL));
    HoodieSchema nullableLongWithDefault = HoodieSchema.createUnion(HoodieSchema.create(HoodieSchemaType.LONG), HoodieSchema.create(HoodieSchemaType.NULL));
    // Given: A schema with nullable fields that are supported for secondary index
    HoodieSchema schema = HoodieSchema.createRecord("TestRecord", null, null, Arrays.asList(
          HoodieSchemaField.of("nullableStringField", HoodieSchema.create(HoodieSchemaType.STRING)),
          HoodieSchemaField.of("nullableIntField", nullableIntWithDefault, null, 0),
          HoodieSchemaField.of("nullableLongField", nullableLongWithDefault, null, 0L)
        ));

    // Mock the schema resolver
    try (MockedConstruction<TableSchemaResolver> mockedResolver = Mockito.mockConstruction(TableSchemaResolver.class,
        (mock, context) -> when(mock.getTableSchema()).thenReturn(schema))) {

      // Given: Record index partition exists
      Set<String> partitions = new HashSet<>();
      partitions.add(MetadataPartitionType.RECORD_INDEX.getPartitionPath());
      when(mockTableConfig.getMetadataPartitions()).thenReturn(partitions);

      Map<String, Map<String, String>> columns = new HashMap<>();
      columns.put("nullableStringField", Collections.emptyMap());
      columns.put("nullableIntField", Collections.emptyMap());
      columns.put("nullableLongField", Collections.emptyMap());
      Map<String, String> options = new HashMap<>();

      // When: Checking eligibility for secondary index with nullable fields
      // Then: Should not throw exception because nullable versions of supported types are allowed
      assertDoesNotThrow(() -> HoodieIndexUtils.validateEligibilityForSecondaryOrExpressionIndex(
          mockMetaClient, PARTITION_NAME_SECONDARY_INDEX, options, columns, "test_index"));
    }
  }

  /**
   * Test eligibility check for secondary index with all supported logical types.
   * 
   * Given: A schema with all timestamp-related logical types and record index enabled
   * When: Checking eligibility for secondary index creation
   * Then: Should not throw exception as all timestamp-related logical types are supported
   */
  @Test
  public void testIsEligibleForSecondaryIndexWithAllLogicalTypes() {
    // Given: A schema with all supported timestamp logical types
    HoodieSchema timestampMillis = HoodieSchema.createTimestampMillis();
    HoodieSchema timestampMicros = HoodieSchema.createTimestampMicros();
    HoodieSchema date = HoodieSchema.createDate();
    HoodieSchema timeMillis = HoodieSchema.createTimeMillis();
    HoodieSchema timeMicros = HoodieSchema.createTimeMicros();

    HoodieSchema schema = HoodieSchema.createRecord("TestRecord", null, null, Arrays.asList(
        HoodieSchemaField.of("timestampMillisField", timestampMillis),
        HoodieSchemaField.of("timestampMicrosField", timestampMicros),
        HoodieSchemaField.of("dateField", date),
        HoodieSchemaField.of("timeMillisField", timeMillis),
        HoodieSchemaField.of("timeMicrosField", timeMicros)
        ));

    // Mock the schema resolver
    try (MockedConstruction<TableSchemaResolver> mockedResolver = Mockito.mockConstruction(TableSchemaResolver.class,
        (mock, context) -> when(mock.getTableSchema()).thenReturn(schema))) {

      // Given: Record index is enabled
      Set<String> partitions = new HashSet<>();
      partitions.add(MetadataPartitionType.RECORD_INDEX.getPartitionPath());
      when(mockTableConfig.getMetadataPartitions()).thenReturn(partitions);

      Map<String, Map<String, String>> columns = new HashMap<>();
      columns.put("timestampMillisField", Collections.emptyMap());
      columns.put("timestampMicrosField", Collections.emptyMap());
      columns.put("dateField", Collections.emptyMap());
      columns.put("timeMillisField", Collections.emptyMap());
      columns.put("timeMicrosField", Collections.emptyMap());
      Map<String, String> options = new HashMap<>();

      // When: Checking eligibility for secondary index with all logical types
      // Then: Should not throw exception because all timestamp-related logical types are supported
      assertDoesNotThrow(() -> HoodieIndexUtils.validateEligibilityForSecondaryOrExpressionIndex(
          mockMetaClient, PARTITION_NAME_SECONDARY_INDEX, options, columns, "test_index"));
    }
  }

  /**
   * Test eligibility check for secondary index with column not in schema.
   * 
   * Given: A schema without the requested column
   * When: Checking eligibility for secondary index creation
   * Then: Should throw HoodieMetadataIndexException with helpful error message
   */
  @Test
  public void testIsEligibleForSecondaryIndexWithColumnNotInSchema() {
    // Given: A schema without the requested column
    HoodieSchema schema = HoodieSchema.createRecord("TestRecord", null, null, Arrays.asList(
        HoodieSchemaField.of("existingField", HoodieSchema.create(HoodieSchemaType.STRING))
    ));

    // Mock the schema resolver
    try (MockedConstruction<TableSchemaResolver> mockedResolver = Mockito.mockConstruction(TableSchemaResolver.class,
        (mock, context) -> when(mock.getTableSchema()).thenReturn(schema))) {

      // Given: Record index is enabled
      Set<String> partitions = new HashSet<>();
      partitions.add(MetadataPartitionType.RECORD_INDEX.getPartitionPath());
      when(mockTableConfig.getMetadataPartitions()).thenReturn(partitions);

      Map<String, Map<String, String>> columns = new HashMap<>();
      columns.put("nonExistentField", Collections.emptyMap());
      Map<String, String> options = new HashMap<>();

      // When: Checking eligibility for secondary index with non-existent column
      // Then: Should throw exception with helpful error message
      HoodieMetadataIndexException ex = assertThrows(HoodieMetadataIndexException.class,
          () -> HoodieIndexUtils.validateEligibilityForSecondaryOrExpressionIndex(
              mockMetaClient, PARTITION_NAME_SECONDARY_INDEX, options, columns, "test_index"));
      assertTrue(ex.getMessage().contains("Column 'nonExistentField' does not exist"));
      assertTrue(ex.getMessage().contains("verify the column name"));
    }
  }

  /**
   * Test eligibility check for secondary index with String fields having logical types.
   * 
   * Given: A schema with String fields that have logical types (UUID)
   * When: Checking eligibility for secondary index creation
   * Then: Should throw HoodieMetadataIndexException as String with logical types is not supported
   */
  @Test
  public void testIsEligibleForSecondaryIndexWithStringLogicalTypes() {
    // Given: A schema with UUID logical type on string field
    HoodieSchema uuidSchema = HoodieSchema.createUUID();

    HoodieSchema schema = HoodieSchema.createRecord("TestRecord", null, null, Arrays.asList(
          HoodieSchemaField.of("uuidField", uuidSchema),
          HoodieSchemaField.of("regularStringField", HoodieSchema.create(HoodieSchemaType.STRING))
    ));

    // Mock the schema resolver
    try (MockedConstruction<TableSchemaResolver> mockedResolver = Mockito.mockConstruction(TableSchemaResolver.class,
        (mock, context) -> when(mock.getTableSchema()).thenReturn(schema))) {

      // Given: Record index is enabled
      Set<String> partitions = new HashSet<>();
      partitions.add(MetadataPartitionType.RECORD_INDEX.getPartitionPath());
      when(mockTableConfig.getMetadataPartitions()).thenReturn(partitions);

      Map<String, Map<String, String>> columns = new HashMap<>();
      Map<String, String> options = new HashMap<>();

      // Test case 1: UUID field should fail for secondary index
      columns.put("uuidField", Collections.emptyMap());
      
      // When: Checking eligibility for secondary index with UUID field
      // Then: Should throw exception because STRING with logical type UUID is not supported
      HoodieMetadataIndexException ex = assertThrows(HoodieMetadataIndexException.class,
          () -> HoodieIndexUtils.validateEligibilityForSecondaryOrExpressionIndex(
              mockMetaClient, PARTITION_NAME_SECONDARY_INDEX, options, columns, "test_index"));
      assertTrue(ex.getMessage().contains("unsupported data type"), 
          "Expected message to contain 'unsupported data type', but was: " + ex.getMessage());
      assertTrue(ex.getMessage().contains("STRING") && ex.getMessage().contains("uuid"), 
          "Expected message to mention STRING and uuid, but was: " + ex.getMessage());
      
      // Test case 2: Regular string field should succeed
      columns.clear();
      columns.put("regularStringField", Collections.emptyMap());
      
      // When: Checking eligibility for secondary index with regular string field
      // Then: Should not throw exception because regular string is supported
      assertDoesNotThrow(() -> HoodieIndexUtils.validateEligibilityForSecondaryOrExpressionIndex(
          mockMetaClient, PARTITION_NAME_SECONDARY_INDEX, options, columns, "test_index"));
    }
  }

  /**
   * Test eligibility check for expression index with column not in schema.
   * 
   * Given: A schema without the requested column
   * When: Checking eligibility for expression index creation
   * Then: Should throw HoodieMetadataIndexException with a helpful error message
   */
  @Test
  public void testIsEligibleForExpressionIndexWithColumnNotInSchema() {
    // Given: A schema without the requested column
    HoodieSchema schema = HoodieSchema.createRecord("TestRecord", null, null, Arrays.asList(
        HoodieSchemaField.of("existingField", HoodieSchema.create(HoodieSchemaType.STRING))
    ));

    // Mock the schema resolver
    try (MockedConstruction<TableSchemaResolver> mockedResolver = Mockito.mockConstruction(TableSchemaResolver.class,
        (mock, context) -> when(mock.getTableSchema()).thenReturn(schema))) {

      Map<String, Map<String, String>> columns = new HashMap<>();
      columns.put("nonExistentField", Collections.emptyMap());
      Map<String, String> options = new HashMap<>();

      // When: Checking eligibility for expression index with non-existent column
      // Then: Should throw exception with helpful error message
      HoodieMetadataIndexException ex = assertThrows(HoodieMetadataIndexException.class,
          () -> HoodieIndexUtils.validateEligibilityForSecondaryOrExpressionIndex(
              mockMetaClient, "EXPRESSION_INDEX", options, columns, "test_index"));
      assertTrue(ex.getMessage().contains("Column 'nonExistentField' does not exist"));
      assertTrue(ex.getMessage().contains("verify the column name"));
    }
  }

  /**
   * Regression test for issue 20941: partitioned (non-global) location tagging must join on
   * (partitionPath, recordKey) via HoodieKey so records sharing a key across partitions are tagged
   * only with their own partition's location and never cross-tagged or re-keyed.
   */
  @Test
  public void testTagLocationBackToRecordsJoinsOnHoodieKey(@TempDir Path tempDir) throws Exception {
    HoodieTableMetaClient metaClient = HoodieTestUtils.init(tempDir.toString(), HoodieTableType.COPY_ON_WRITE);
    HoodieSchema schema = getSchemaFromResource(TestHoodieIndexUtils.class, "/exampleSchema.avsc", true);
    HoodieWriteConfig config = HoodieWriteConfig.newBuilder()
        .withPath(tempDir.toString())
        .withSchema(schema.toString())
        .build();
    HoodieEngineContext context = new HoodieLocalEngineContext(metaClient.getStorageConf());
    HoodieTable table = mock(HoodieTable.class);
    when(table.getContext()).thenReturn(context);
    when(table.getMetaClient()).thenReturn(metaClient);
    when(table.getConfig()).thenReturn(config);

    HoodieRecord<IndexedRecord> recP1 = createSimpleRecord("k1", "2016-01-31T03:16:41.415Z", 10, Option.of("p1"));
    HoodieRecord<IndexedRecord> recP2 = createSimpleRecord("k1", "2016-01-31T03:16:41.415Z", 20, Option.of("p2"));
    HoodieRecord<IndexedRecord> recP3 = createSimpleRecord("k1", "2016-01-31T03:16:41.415Z", 30, Option.of("p3"));
    HoodieData<HoodieRecord<IndexedRecord>> incomingRecords = HoodieListData.eager(Arrays.asList(recP1, recP2, recP3));

    HoodiePairData<HoodieKey, HoodieRecordGlobalLocation> existingLocations = HoodieListPairData.eager(Arrays.asList(
        Pair.of(new HoodieKey("k1", "p1"), new HoodieRecordGlobalLocation("p1", "001", "file-p1")),
        Pair.of(new HoodieKey("k1", "p2"), new HoodieRecordGlobalLocation("p2", "001", "file-p2"))));

    List<HoodieRecord<IndexedRecord>> tagged = HoodieIndexUtils.tagLocationBackToRecords(
        incomingRecords, existingLocations, false, config, table).collectAsList();

    assertEquals(3, tagged.size());
    Map<String, HoodieRecord<IndexedRecord>> byPartition = tagged.stream()
        .collect(Collectors.toMap(HoodieRecord::getPartitionPath, r -> r));
    assertEquals(new HashSet<>(Arrays.asList("p1", "p2", "p3")), byPartition.keySet());

    assertTrue(byPartition.get("p1").isCurrentLocationKnown());
    assertEquals("file-p1", byPartition.get("p1").getCurrentLocation().getFileId());
    assertEquals(10, ((GenericRecord) byPartition.get("p1").getData()).get("number"));

    assertTrue(byPartition.get("p2").isCurrentLocationKnown());
    assertEquals("file-p2", byPartition.get("p2").getCurrentLocation().getFileId());
    assertEquals(20, ((GenericRecord) byPartition.get("p2").getData()).get("number"));

    assertFalse(byPartition.get("p3").isCurrentLocationKnown());
    assertEquals(30, ((GenericRecord) byPartition.get("p3").getData()).get("number"));
  }

  /**
   * Regression test for issue 20941 on HoodieIndexUtils#groupLocatedRecordsWithMultipleMatches when
   * globalIndex is false and UPSERT_FAIL_ON_MULTIPLE_MATCHES is enabled on a MOR EVENT_TIME_ORDERING table:
   * (a) same-key deletes waiting for merged lookup in different partitions are grouped per (partitionPath, recordKey)
   * without dropping either record or throwing HoodieMultipleMatchesException;
   * (b) multiple matches for the same key in the same partition throw HoodieMultipleMatchesException carrying
   * the recordKey extracted from the non-global identity pair.
   */
  @Test
  public void testTagLocationBackToRecordsMorFailOnMultipleMatchesNonGlobal(@TempDir Path tempDir) throws Exception {
    Properties tableProps = new Properties();
    tableProps.setProperty(HoodieTableConfig.RECORD_MERGE_MODE.key(), RecordMergeMode.EVENT_TIME_ORDERING.name());
    tableProps.setProperty(HoodieTableConfig.ORDERING_FIELDS.key(), "number");
    HoodieTableMetaClient metaClient = HoodieTestUtils.init(tempDir.toString(), HoodieTableType.MERGE_ON_READ, tableProps);
    HoodieSchema schema = getSchemaFromResource(TestHoodieIndexUtils.class, "/exampleSchema.avsc", true);
    Properties writeProps = new Properties();
    writeProps.setProperty(KeyGeneratorOptions.RECORDKEY_FIELD_NAME.key(), "_row_key");
    writeProps.setProperty(KeyGeneratorOptions.PARTITIONPATH_FIELD_NAME.key(), "time");
    writeProps.setProperty(HoodieTableConfig.ORDERING_FIELDS.key(), "number");
    writeProps.setProperty(HoodieWriteConfig.UPSERT_FAIL_ON_MULTIPLE_MATCHES.key(), "true");
    HoodieWriteConfig config = HoodieWriteConfig.newBuilder()
        .withPath(tempDir.toString())
        .withSchema(schema.toString())
        .withRecordMergeMode(RecordMergeMode.EVENT_TIME_ORDERING)
        .withProperties(writeProps)
        .build();

    HoodieEngineContext context = new HoodieLocalEngineContext(metaClient.getStorageConf());
    HoodieWriteableTestTable testTable = new HoodieWriteableTestTable(
        tempDir.toString(), metaClient.getStorage(), metaClient, schema, null, null, Option.of(context));
    String fileIdP1 = UUID.randomUUID().toString();
    String fileIdP2 = UUID.randomUUID().toString();
    TaskContextSupplier taskContextSupplier = new LocalTaskContextSupplier();
    HoodieRecord<IndexedRecord> existingP1 = createSimpleRecord("k1", "2016-01-31T03:16:41.415Z", 10, Option.of("p1"));
    HoodieRecord<IndexedRecord> existingP2 = createSimpleRecord("k1", "2016-01-31T03:16:41.415Z", 20, Option.of("p2"));
    StoragePath filePathP1 = testTable.addCommit("001").withInserts("p1", fileIdP1, Collections.singletonList(existingP1), taskContextSupplier);
    StoragePath filePathP2 = testTable.addCommit("002").withInserts("p2", fileIdP2, Collections.singletonList(existingP2), taskContextSupplier);
    String latestCommit = metaClient.reloadActiveTimeline().filterCompletedInstants().lastInstant().get().requestedTime();

    FileSlice sliceP1 = new FileSlice(new HoodieFileGroupId("p1", fileIdP1), "001",
        new HoodieBaseFile(metaClient.getStorage().getPathInfo(filePathP1)), Collections.emptyList());
    FileSlice sliceP2 = new FileSlice(new HoodieFileGroupId("p2", fileIdP2), "002",
        new HoodieBaseFile(metaClient.getStorage().getPathInfo(filePathP2)), Collections.emptyList());

    HoodieIndex mockIndex = mock(HoodieIndex.class);
    when(mockIndex.isGlobal()).thenReturn(false);
    when(mockIndex.locatesOnlyMatchingRecords()).thenReturn(true);
    SyncableFileSystemView mockView = mock(SyncableFileSystemView.class);
    when(mockView.getLatestMergedFileSlicesBeforeOrOn("p1", latestCommit)).thenAnswer(inv -> Stream.of(sliceP1));
    when(mockView.getLatestMergedFileSlicesBeforeOrOn("p2", latestCommit)).thenAnswer(inv -> Stream.of(sliceP2));
    HoodieTable table = mock(HoodieTable.class);
    when(table.getContext()).thenReturn(context);
    when(table.getMetaClient()).thenReturn(metaClient);
    when(table.getConfig()).thenReturn(config);
    when(table.getIndex()).thenReturn(mockIndex);
    when(table.getHoodieView()).thenReturn(mockView);

    HoodiePairData<HoodieKey, HoodieRecordGlobalLocation> existingLocations = HoodieListPairData.eager(Arrays.asList(
        Pair.of(new HoodieKey("k1", "p1"), new HoodieRecordGlobalLocation("p1", "001", fileIdP1)),
        Pair.of(new HoodieKey("k1", "p2"), new HoodieRecordGlobalLocation("p2", "002", fileIdP2))));

    // (a) Same-key deletes waiting for merged lookup in two different partitions are both preserved without error.
    HoodieRecord<IndexedRecord> delP1 = new HoodieEmptyRecord<>(
        new HoodieKey("k1", "p1"), HoodieOperation.DELETE, 100, HoodieRecord.HoodieRecordType.AVRO);
    HoodieRecord<IndexedRecord> delP2 = new HoodieEmptyRecord<>(
        new HoodieKey("k1", "p2"), HoodieOperation.DELETE, 100, HoodieRecord.HoodieRecordType.AVRO);
    List<HoodieRecord<IndexedRecord>> taggedDeletes = HoodieIndexUtils.tagLocationBackToRecords(
        HoodieListData.eager(Arrays.asList(delP1, delP2)), existingLocations, false, config, table).collectAsList();
    assertEquals(2, taggedDeletes.size());
    Map<String, String> partitionToFileId = taggedDeletes.stream()
        .collect(Collectors.toMap(HoodieRecord::getPartitionPath, r -> r.getCurrentLocation().getFileId()));
    assertEquals(fileIdP1, partitionToFileId.get("p1"));
    assertEquals(fileIdP2, partitionToFileId.get("p2"));

    // (b) Two already-tagged records matching the same key in the same partition fail immediately inside
    // groupLocatedRecordsWithMultipleMatches and report the extracted recordKey ("k1").
    HoodieRecord<IndexedRecord> updateP1First = createSimpleRecord("k1", "2016-01-31T03:16:41.415Z", 30, Option.of("p1"));
    HoodieRecord<IndexedRecord> updateP1Second = createSimpleRecord("k1", "2016-01-31T03:16:41.415Z", 40, Option.of("p1"));
    HoodieException directMatchWrapped = assertThrows(HoodieException.class,
        () -> HoodieIndexUtils.tagLocationBackToRecords(
            HoodieListData.eager(Arrays.asList(updateP1First, updateP1Second)), existingLocations, false, config, table)
            .collectAsList());
    HoodieMultipleMatchesException directMatchEx = unwrapMultipleMatchesException(directMatchWrapped);
    assertEquals("k1", directMatchEx.getRecordKey());
    assertTrue(directMatchEx.getMessage().contains("key k1 in partition p1 and file group " + fileIdP1),
        directMatchEx.getMessage());

    // Two deletes waiting for merged lookup for the same key in the same partition also fail with the right recordKey.
    HoodieRecord<IndexedRecord> delP1Second = new HoodieEmptyRecord<>(
        new HoodieKey("k1", "p1"), HoodieOperation.DELETE, 200, HoodieRecord.HoodieRecordType.AVRO);
    HoodieException mergedMatchWrapped = assertThrows(HoodieException.class,
        () -> HoodieIndexUtils.tagLocationBackToRecords(
            HoodieListData.eager(Arrays.asList(delP1, delP1Second)), existingLocations, false, config, table)
            .collectAsList());
    HoodieMultipleMatchesException mergedMatchEx = unwrapMultipleMatchesException(mergedMatchWrapped);
    assertEquals("k1", mergedMatchEx.getRecordKey());
    assertTrue(mergedMatchEx.getMessage().contains("key k1 in partition p1 and file group " + fileIdP1),
        mergedMatchEx.getMessage());
  }

  private static HoodieMultipleMatchesException unwrapMultipleMatchesException(Throwable thrown) {
    for (Throwable cause = thrown; cause != null; cause = cause.getCause()) {
      if (cause instanceof HoodieMultipleMatchesException) {
        return (HoodieMultipleMatchesException) cause;
      }
    }
    throw new AssertionError("Expected HoodieMultipleMatchesException in cause chain", thrown);
  }
}
