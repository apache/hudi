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

package org.apache.hudi.table;

import org.apache.hudi.common.config.HoodieCommonConfig;
import org.apache.hudi.common.config.RecordMergeMode;
import org.apache.hudi.common.engine.HoodieEngineContext;
import org.apache.hudi.common.model.DefaultHoodieRecordPayload;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.HoodieIndexDefinition;
import org.apache.hudi.common.model.HoodieIndexMetadata;
import org.apache.hudi.common.model.OverwriteWithLatestAvroPayload;
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.internal.InternalSchema;
import org.apache.hudi.common.schema.internal.convert.InternalSchemaConverter;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.HoodieTableVersion;
import org.apache.hudi.common.testutils.HoodieCommonTestHarness;
import org.apache.hudi.common.testutils.HoodieTestTable;
import org.apache.hudi.common.testutils.HoodieTestUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.exception.HoodieInsertException;
import org.apache.hudi.exception.HoodieUpsertException;
import org.apache.hudi.exception.MissingSchemaFieldException;
import org.apache.hudi.exception.SchemaCompatibilityException;
import org.apache.hudi.metadata.HoodieIndexVersion;
import org.apache.hudi.metadata.MetadataPartitionType;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Properties;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

/**
 * Tests for {@link HoodieTable#validateSecondaryIndexSchemaEvolution}, {@link HoodieTable#validateOrderingFieldSchemaEvolution}
 * and {@link HoodieTable#validateAlterSchema}.
 */
public class TestHoodieTableSchemaEvolution extends HoodieCommonTestHarness {

  private static final String TABLE_SCHEMA = "{"
      + "\"type\": \"record\","
      + "\"name\": \"test\","
      + "\"fields\": ["
      + "  {\"name\": \"id\", \"type\": \"int\"},"
      + "  {\"name\": \"name\", \"type\": \"string\"},"
      + "  {\"name\": \"age\", \"type\": \"int\"},"
      + "  {\"name\": \"salary\", \"type\": \"double\"},"
      + "  {\"name\": \"nullable_field\", \"type\": [\"null\", \"string\"], \"default\": null}"
      + "]}";

  @Test
  public void testNoSecondaryIndexes() {
    // When there are no secondary indexes, any schema evolution should be allowed
    HoodieSchema tableSchema = HoodieSchema.parse(TABLE_SCHEMA);
    HoodieSchema writerSchema = HoodieSchema.parse(TABLE_SCHEMA.replace("\"age\", \"type\": \"int\"", "\"age\", \"type\": \"long\""));
    
    HoodieIndexMetadata indexMetadata = new HoodieIndexMetadata(new HashMap<>());
    
    assertDoesNotThrow(() -> 
        HoodieTable.validateSecondaryIndexSchemaEvolution(tableSchema, writerSchema, indexMetadata));
  }

  @Test
  public void testNoSchemaChange() {
    // When schema doesn't change, validation should pass even with secondary indexes
    HoodieSchema tableSchema = HoodieSchema.parse(TABLE_SCHEMA);
    HoodieSchema writerSchema = HoodieSchema.parse(TABLE_SCHEMA);
    
    HoodieIndexDefinition indexDef = createSecondaryIndexDefinition("secondary_index_age", "age");
    HoodieIndexMetadata indexMetadata = createIndexMetadata(indexDef);
    
    assertDoesNotThrow(() -> 
        HoodieTable.validateSecondaryIndexSchemaEvolution(tableSchema, writerSchema, indexMetadata));
  }

  @Test
  public void testNonIndexedColumnEvolution() {
    // Evolution of non-indexed columns should be allowed
    HoodieSchema tableSchema = HoodieSchema.parse(TABLE_SCHEMA);
    HoodieSchema writerSchema = HoodieSchema.parse(TABLE_SCHEMA.replace("\"name\", \"type\": \"string\"", "\"name\", \"type\": [\"null\", \"string\"]"));
    
    HoodieIndexDefinition indexDef = createSecondaryIndexDefinition("secondary_index_age", "age");
    HoodieIndexMetadata indexMetadata = createIndexMetadata(indexDef);
    
    assertDoesNotThrow(() -> 
        HoodieTable.validateSecondaryIndexSchemaEvolution(tableSchema, writerSchema, indexMetadata));
  }

  @ParameterizedTest
  @MethodSource("provideInvalidSchemaEvolutions")
  public void testIndexedColumnTypeEvolution(String fieldName, String originalType, String evolvedType) {
    // Type evolution of indexed columns should fail
    String originalSchema = TABLE_SCHEMA;
    String evolvedSchema = TABLE_SCHEMA.replace("\"" + fieldName + "\", \"type\": \"" + originalType + "\"", 
                                                 "\"" + fieldName + "\", \"type\": \"" + evolvedType + "\"");
    
    HoodieSchema tableSchema = HoodieSchema.parse(originalSchema);
    HoodieSchema writerSchema = HoodieSchema.parse(evolvedSchema);
    
    HoodieIndexDefinition indexDef = createSecondaryIndexDefinition("secondary_index_" + fieldName, fieldName);
    HoodieIndexMetadata indexMetadata = createIndexMetadata(indexDef);
    
    SchemaCompatibilityException exception = assertThrows(SchemaCompatibilityException.class, () -> 
        HoodieTable.validateSecondaryIndexSchemaEvolution(tableSchema, writerSchema, indexMetadata));
    
    assertTrue(exception.getMessage().contains("secondary index"));
    assertTrue(exception.getMessage().contains(fieldName));
    assertTrue(exception.getMessage().contains("secondary_index_" + fieldName));
  }

  private static Stream<Arguments> provideInvalidSchemaEvolutions() {
    return Stream.of(
        Arguments.of("age", "int", "long"),       // int to long
        Arguments.of("age", "int", "double"),     // int to double
        Arguments.of("salary", "double", "float") // double to float
    );
  }

  @Test
  public void testMultipleIndexesOnSameColumn() {
    // When a column has multiple indexes, error should mention at least one
    HoodieSchema tableSchema = HoodieSchema.parse(TABLE_SCHEMA);
    HoodieSchema writerSchema = HoodieSchema.parse(TABLE_SCHEMA.replace("\"age\", \"type\": \"int\"", "\"age\", \"type\": \"long\""));
    
    HoodieIndexDefinition indexDef1 = createSecondaryIndexDefinition("secondary_index_age_1", "age");
    HoodieIndexDefinition indexDef2 = createSecondaryIndexDefinition("secondary_index_age_2", "age");
    
    Map<String, HoodieIndexDefinition> indexDefs = new HashMap<>();
    indexDefs.put("secondary_index_age_1", indexDef1);
    indexDefs.put("secondary_index_age_2", indexDef2);
    HoodieIndexMetadata indexMetadata = new HoodieIndexMetadata(indexDefs);
    
    SchemaCompatibilityException exception = assertThrows(SchemaCompatibilityException.class, () -> 
        HoodieTable.validateSecondaryIndexSchemaEvolution(tableSchema, writerSchema, indexMetadata));
    
    assertTrue(exception.getMessage().contains("age"));
    // Should contain at least one of the index names
    assertTrue(exception.getMessage().contains("secondary_index_age_1") || exception.getMessage().contains("secondary_index_age_2"));
  }

  @Test
  public void testCompoundIndex() {
    // Test index on multiple columns - if any column evolves, should fail
    HoodieSchema tableSchema = HoodieSchema.parse(TABLE_SCHEMA);
    HoodieSchema writerSchema = HoodieSchema.parse(TABLE_SCHEMA.replace("\"age\", \"type\": \"int\"", "\"age\", \"type\": \"long\""));
    
    HoodieIndexDefinition indexDef = createSecondaryIndexDefinition("secondary_index_compound", "name", "age");
    HoodieIndexMetadata indexMetadata = createIndexMetadata(indexDef);
    
    SchemaCompatibilityException exception = assertThrows(SchemaCompatibilityException.class, () -> 
        HoodieTable.validateSecondaryIndexSchemaEvolution(tableSchema, writerSchema, indexMetadata));
    
    assertTrue(exception.getMessage().contains("age"));
    assertTrue(exception.getMessage().contains("secondary_index_compound"));
  }

  @Test
  public void testFieldWithAlias() {
    // Test schema evolution with field aliases
    String tableSchemaStr = "{"
        + "\"type\": \"record\","
        + "\"name\": \"test\","
        + "\"fields\": ["
        + "  {\"name\": \"id\", \"type\": \"int\"},"
        + "  {\"name\": \"old_name\", \"type\": \"string\", \"aliases\": [\"new_name\"]}"
        + "]}";
    
    String writerSchemaStr = "{"
        + "\"type\": \"record\","
        + "\"name\": \"test\","
        + "\"fields\": ["
        + "  {\"name\": \"id\", \"type\": \"int\"},"
        + "  {\"name\": \"new_name\", \"type\": \"string\"}"  // Field renamed using alias
        + "]}";
    
    HoodieSchema tableSchema = HoodieSchema.parse(tableSchemaStr);
    HoodieSchema writerSchema = HoodieSchema.parse(writerSchemaStr);
    
    HoodieIndexDefinition indexDef = createSecondaryIndexDefinition("secondary_index_name", "old_name");
    HoodieIndexMetadata indexMetadata = createIndexMetadata(indexDef);
    
    // Should pass because the field is found via alias and type hasn't changed
    assertDoesNotThrow(() -> 
        HoodieTable.validateSecondaryIndexSchemaEvolution(tableSchema, writerSchema, indexMetadata));

    // The assertion above passes whether or not the alias resolves: an unresolved alias returns a null writer
    // field, which the writerField != null guard then skips. Changing the type behind the same alias is what
    // makes the lookup decide the outcome.
    String retypedWriterSchemaStr = writerSchemaStr.replace(
        "{\"name\": \"new_name\", \"type\": \"string\"}",
        "{\"name\": \"new_name\", \"type\": \"int\"}");
    HoodieSchema retypedWriterSchema = HoodieSchema.parse(retypedWriterSchemaStr);

    assertThrows(SchemaCompatibilityException.class, () ->
        HoodieTable.validateSecondaryIndexSchemaEvolution(tableSchema, retypedWriterSchema, indexMetadata));
  }

  @Test
  public void testNullableFieldEvolution() {
    // Test evolution from non-nullable to nullable
    String evolvedSchema = TABLE_SCHEMA.replace("\"name\", \"type\": \"string\"", 
                                                 "\"name\", \"type\": [\"null\", \"string\"], \"default\": null");
    
    HoodieSchema tableSchema = HoodieSchema.parse(TABLE_SCHEMA);
    HoodieSchema writerSchema = HoodieSchema.parse(evolvedSchema);
    
    HoodieIndexDefinition indexDef = createSecondaryIndexDefinition("secondary_index_name", "name");
    HoodieIndexMetadata indexMetadata = createIndexMetadata(indexDef);
    
    // Making a field nullable is a backward-compatible change and should be allowed
    assertDoesNotThrow(() -> 
        HoodieTable.validateSecondaryIndexSchemaEvolution(tableSchema, writerSchema, indexMetadata));
  }

  @Test
  public void testMissingIndexedColumnInTableSchema() {
    // Edge case: index references a column that doesn't exist in table schema
    HoodieSchema tableSchema = HoodieSchema.parse(TABLE_SCHEMA);
    HoodieSchema writerSchema = HoodieSchema.parse(TABLE_SCHEMA);
    
    HoodieIndexDefinition indexDef = createSecondaryIndexDefinition("secondary_index_nonexistent", "nonexistent_column");
    HoodieIndexMetadata indexMetadata = createIndexMetadata(indexDef);
    
    // Should handle gracefully (logs warning and continues)
    assertDoesNotThrow(() -> 
        HoodieTable.validateSecondaryIndexSchemaEvolution(tableSchema, writerSchema, indexMetadata));
  }

  @Test
  public void testNonSecondaryIndexDefinitions() {
    // Test that non-secondary index definitions are ignored
    HoodieSchema tableSchema = HoodieSchema.parse(TABLE_SCHEMA);
    HoodieSchema writerSchema = HoodieSchema.parse(TABLE_SCHEMA.replace("\"age\", \"type\": \"int\"", "\"age\", \"type\": \"long\""));
    
    // Create an expression index (not secondary index)
    HoodieIndexDefinition expressionIndexDef = HoodieIndexDefinition.newBuilder()
        .withIndexName(MetadataPartitionType.EXPRESSION_INDEX.getPartitionPath() + "_expr_idx")
        .withIndexType(MetadataPartitionType.EXPRESSION_INDEX.getPartitionPath())
        .withSourceFields(Collections.singletonList("age"))
        .build();
    
    HoodieIndexMetadata indexMetadata = createIndexMetadata(expressionIndexDef);
    
    // Should not throw because it's not a secondary index
    assertDoesNotThrow(() -> 
        HoodieTable.validateSecondaryIndexSchemaEvolution(tableSchema, writerSchema, indexMetadata));
  }

  @Test
  public void testFixedTypeEvolution() {
    // Test fixed type size changes
    String fixed8Schema = "{"
        + "\"type\": \"record\","
        + "\"name\": \"test\","
        + "\"fields\": ["
        + "  {\"name\": \"id\", \"type\": \"int\"},"
        + "  {\"name\": \"fixed_field\", \"type\": {\"type\": \"fixed\", \"name\": \"FixedField\", \"size\": 8}}"
        + "]}";
    
    String fixed16Schema = "{"
        + "\"type\": \"record\","
        + "\"name\": \"test\","
        + "\"fields\": ["
        + "  {\"name\": \"id\", \"type\": \"int\"},"
        + "  {\"name\": \"fixed_field\", \"type\": {\"type\": \"fixed\", \"name\": \"FixedField\", \"size\": 16}}"
        + "]}";
    
    HoodieSchema tableSchema = HoodieSchema.parse(fixed8Schema);
    HoodieSchema writerSchema = HoodieSchema.parse(fixed16Schema);
    
    HoodieIndexDefinition indexDef = createSecondaryIndexDefinition("secondary_index_fixed", "fixed_field");
    HoodieIndexMetadata indexMetadata = createIndexMetadata(indexDef);
    
    final HoodieSchema tableSchemaFixed1 = tableSchema;
    final HoodieSchema writerSchemaFixed1 = writerSchema;
    final HoodieIndexMetadata indexMetadataFixed = indexMetadata;
    SchemaCompatibilityException exception = assertThrows(SchemaCompatibilityException.class, () -> 
        HoodieTable.validateSecondaryIndexSchemaEvolution(tableSchemaFixed1, writerSchemaFixed1, indexMetadataFixed));
    
    assertTrue(exception.getMessage().contains("fixed_field"));
    assertTrue(exception.getMessage().contains("secondary index"));
    
    // Fixed size decrease
    tableSchema = HoodieSchema.parse(fixed16Schema);
    writerSchema = HoodieSchema.parse(fixed8Schema);
    
    final HoodieSchema tableSchemaFixed2 = tableSchema;
    final HoodieSchema writerSchemaFixed2 = writerSchema;
    exception = assertThrows(SchemaCompatibilityException.class, () -> 
        HoodieTable.validateSecondaryIndexSchemaEvolution(tableSchemaFixed2, writerSchemaFixed2, indexMetadataFixed));
    
    assertTrue(exception.getMessage().contains("fixed_field"));
    assertTrue(exception.getMessage().contains("secondary index"));
  }

  @Test
  public void testValidateAlterSchemaOnlyChecksSecondaryIndexColumns() throws Exception {
    initMetaClient();
    HoodieCommitMetadata commitMetadata = new HoodieCommitMetadata();
    commitMetadata.addMetadata(HoodieCommitMetadata.SCHEMA_KEY, TABLE_SCHEMA);
    HoodieTestTable.of(metaClient).addCommit("001", Option.of(commitMetadata));
    metaClient.reloadActiveTimeline();
    String indexName = MetadataPartitionType.SECONDARY_INDEX.getPartitionPath() + "idx_age";
    metaClient.buildIndexDefinition(HoodieIndexDefinition.newBuilder()
        .withIndexName(indexName)
        .withIndexType(MetadataPartitionType.SECONDARY_INDEX.getPartitionPath())
        .withVersion(HoodieIndexVersion.getCurrentVersion(HoodieTableVersion.current(), indexName))
        .withSourceFields(Collections.singletonList("age"))
        .build());

    // ALTER TABLE ... RENAME COLUMN name TO full_name, then DROP COLUMN salary, under default configs
    HoodieTable renameAndDrop = createTable(TABLE_SCHEMA
        .replace("{\"name\": \"name\",", "{\"name\": \"full_name\",")
        .replace("  {\"name\": \"salary\", \"type\": \"double\"},", ""), false);
    // The write path check sees both columns as missing from the incoming schema
    MissingSchemaFieldException missingFields = assertThrows(MissingSchemaFieldException.class, renameAndDrop::validateSchema);
    assertTrue(missingFields.getMessage().startsWith(
        "Schema validation failed due to missing field. Fields missing from incoming schema: {name, salary}"), missingFields.getMessage());
    assertDoesNotThrow(() -> renameAndDrop.validateAlterSchema());

    // ALTER TABLE ... ALTER COLUMN age TYPE long, with the column drop config on, which skips every check in validateSchema
    HoodieTable retypeIndexedColumn = createTable(TABLE_SCHEMA.replace("\"age\", \"type\": \"int\"", "\"age\", \"type\": \"long\""), true);
    assertDoesNotThrow(() -> retypeIndexedColumn.validateSchema());
    SchemaCompatibilityException exception = assertThrows(SchemaCompatibilityException.class, retypeIndexedColumn::validateAlterSchema);
    assertEquals("Column 'age' has secondary index 'secondary_index_idx_age' and cannot evolve from schema '\"int\"' to '\"long\"'. "
        + "Please drop the secondary index before changing the column type.", exception.getMessage());

    // ALTER TABLE ... RENAME COLUMN age TO years, and ALTER TABLE ... DROP COLUMN age, would leave the index on a missing column
    for (String alteredSchema : Arrays.asList(
        TABLE_SCHEMA.replace("{\"name\": \"age\",", "{\"name\": \"years\","),
        TABLE_SCHEMA.replace("  {\"name\": \"age\", \"type\": \"int\"},", ""))) {
      HoodieTable alterIndexedColumn = createTable(alteredSchema, true);
      exception = assertThrows(SchemaCompatibilityException.class, alterIndexedColumn::validateAlterSchema);
      assertEquals("Column 'age' has secondary index 'secondary_index_idx_age' and cannot be renamed or dropped. "
          + "Please drop the secondary index before renaming or dropping the column.", exception.getMessage());
    }
  }

  @Test
  public void testIndexedColumnMissingFromWriterSchema() {
    HoodieSchema tableSchema = HoodieSchema.parse(TABLE_SCHEMA);
    HoodieSchema writerSchema = HoodieSchema.parse(TABLE_SCHEMA.replace("  {\"name\": \"age\", \"type\": \"int\"},", ""));
    HoodieIndexMetadata indexMetadata = createIndexMetadata(createSecondaryIndexDefinition("secondary_index_age", "age"));

    // Allowed for validateSchema, where the column drop config decides whether a column may be missing
    assertDoesNotThrow(() ->
        HoodieTable.validateSecondaryIndexSchemaEvolution(tableSchema, writerSchema, indexMetadata));
    SchemaCompatibilityException exception = assertThrows(SchemaCompatibilityException.class, () ->
        HoodieTable.validateSecondaryIndexSchemaEvolution(tableSchema, writerSchema, indexMetadata, false));
    assertTrue(exception.getMessage().contains("cannot be renamed or dropped"));
  }

  @ParameterizedTest
  @MethodSource("provideOrderingFieldTypeChanges")
  public void testOrderingFieldTypeChangeRejected(String tableType, String writerType, String expectedMessage) {
    HoodieSchema tableSchema = HoodieSchema.parse(orderingFieldSchema(tableType));
    HoodieSchema writerSchema = HoodieSchema.parse(orderingFieldSchema(writerType));

    SchemaCompatibilityException exception = assertThrows(SchemaCompatibilityException.class, () ->
        HoodieTable.validateOrderingFieldSchemaEvolution(tableSchema, writerSchema, Collections.singletonList("ts")));
    assertEquals(expectedMessage, exception.getMessage());
  }

  private static Stream<Arguments> provideOrderingFieldTypeChanges() {
    return Stream.of(
        Arguments.of("\"int\"", "\"long\"", orderingFieldTypeChangeMessage("ts", "int", "long")),
        Arguments.of("\"long\"", "\"int\"", orderingFieldTypeChangeMessage("ts", "long", "int")),
        Arguments.of("[\"null\", \"int\"]", "[\"null\", \"double\"]", orderingFieldTypeChangeMessage("ts", "int", "double")),
        Arguments.of("{\"type\": \"long\", \"logicalType\": \"timestamp-millis\"}",
            "{\"type\": \"long\", \"logicalType\": \"timestamp-micros\"}",
            orderingFieldTypeChangeMessage("ts", "timestamp-millis", "timestamp-micros")),
        Arguments.of("{\"type\": \"bytes\", \"logicalType\": \"decimal\", \"precision\": 10, \"scale\": 2}",
            "{\"type\": \"bytes\", \"logicalType\": \"decimal\", \"precision\": 12, \"scale\": 4}",
            orderingFieldTypeChangeMessage("ts", "decimal(10,2)", "decimal(12,4)")),
        Arguments.of("{\"type\": \"int\", \"logicalType\": \"date\"}", "\"int\"", orderingFieldTypeChangeMessage("ts", "date", "int")),
        Arguments.of("{\"type\": \"fixed\", \"name\": \"ts_fixed\", \"size\": 8}",
            "{\"type\": \"fixed\", \"name\": \"ts_fixed\", \"size\": 16}",
            orderingFieldTypeChangeMessage("ts", "fixed(8)", "fixed(16)")),
        // A schema change stores an enum as a string
        Arguments.of("{\"type\": \"enum\", \"name\": \"ts_enum\", \"symbols\": [\"A\", \"B\"]}", "\"string\"",
            orderingFieldTypeChangeMessage("ts", "enum", "string"))
    );
  }

  @ParameterizedTest
  @MethodSource("provideOrderingFieldSameTypes")
  public void testOrderingFieldSameTypeAllowed(String tableType, String writerType) {
    HoodieSchema tableSchema = HoodieSchema.parse(orderingFieldSchema(tableType));
    HoodieSchema writerSchema = HoodieSchema.parse(orderingFieldSchema(writerType));

    assertDoesNotThrow(() ->
        HoodieTable.validateOrderingFieldSchemaEvolution(tableSchema, writerSchema, Collections.singletonList("ts")));
  }

  private static Stream<Arguments> provideOrderingFieldSameTypes() {
    return Stream.of(
        Arguments.of("\"long\"", "\"long\""),
        // Nullability changes in both directions
        Arguments.of("\"long\"", "[\"null\", \"long\"]"),
        Arguments.of("[\"null\", \"long\"]", "\"long\""),
        // Custom properties do not change the type
        Arguments.of("{\"type\": \"string\", \"avro.java.string\": \"String\"}", "\"string\""),
        // Neither does the name of a fixed type
        Arguments.of("{\"type\": \"fixed\", \"name\": \"ts_fixed\", \"size\": 8}",
            "{\"type\": \"fixed\", \"name\": \"fixed\", \"size\": 8}"),
        // Nor whether a decimal is stored as bytes or as fixed
        Arguments.of("{\"type\": \"bytes\", \"logicalType\": \"decimal\", \"precision\": 10, \"scale\": 2}",
            "{\"type\": \"fixed\", \"name\": \"ts_fixed\", \"size\": 5, \"logicalType\": \"decimal\", \"precision\": 10, \"scale\": 2}")
    );
  }

  /**
   * A schema change is applied through {@link InternalSchema}, which must not make an untouched ordering field look retyped.
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "\"int\"",
      "\"long\"",
      "\"float\"",
      "\"double\"",
      "\"string\"",
      "[\"null\", \"long\"]",
      "{\"type\": \"int\", \"logicalType\": \"date\"}",
      "{\"type\": \"long\", \"logicalType\": \"timestamp-millis\"}",
      "{\"type\": \"long\", \"logicalType\": \"timestamp-micros\"}",
      "{\"type\": \"long\", \"logicalType\": \"local-timestamp-millis\"}",
      "{\"type\": \"long\", \"logicalType\": \"local-timestamp-micros\"}",
      "{\"type\": \"bytes\", \"logicalType\": \"decimal\", \"precision\": 10, \"scale\": 2}",
      "{\"type\": \"fixed\", \"name\": \"ts_fixed\", \"size\": 5, \"logicalType\": \"decimal\", \"precision\": 10, \"scale\": 2}",
      "{\"type\": \"fixed\", \"name\": \"ts_fixed\", \"size\": 8}"
  })
  public void testOrderingFieldTypeKeptByInternalSchema(String orderingFieldType) {
    HoodieSchema tableSchema = HoodieSchema.parse(orderingFieldSchema(orderingFieldType));
    InternalSchema internalSchema = InternalSchemaConverter.convert(tableSchema);
    HoodieSchema alteredSchema = InternalSchemaConverter.convert(internalSchema, tableSchema.getFullName());

    assertDoesNotThrow(() ->
        HoodieTable.validateOrderingFieldSchemaEvolution(tableSchema, alteredSchema, Collections.singletonList("ts")));
  }

  @Test
  public void testOrderingFieldMissingFromEitherSchema() {
    HoodieSchema withOrderingField = HoodieSchema.parse(orderingFieldSchema("\"int\""));
    HoodieSchema withoutOrderingField = HoodieSchema.parse(TABLE_SCHEMA);

    // A writer may omit the ordering field, and dropping or renaming a column is not checked here
    assertDoesNotThrow(() ->
        HoodieTable.validateOrderingFieldSchemaEvolution(withOrderingField, withoutOrderingField, Collections.singletonList("ts")));
    assertDoesNotThrow(() ->
        HoodieTable.validateOrderingFieldSchemaEvolution(withoutOrderingField, withOrderingField, Collections.singletonList("ts")));
  }

  @Test
  public void testMultipleOrderingFields() {
    HoodieSchema tableSchema = HoodieSchema.parse(TABLE_SCHEMA);
    HoodieSchema writerSchema = HoodieSchema.parse(TABLE_SCHEMA.replace("\"salary\", \"type\": \"double\"", "\"salary\", \"type\": \"float\""));

    SchemaCompatibilityException exception = assertThrows(SchemaCompatibilityException.class, () ->
        HoodieTable.validateOrderingFieldSchemaEvolution(tableSchema, writerSchema, Arrays.asList("age", "salary")));
    assertEquals(orderingFieldTypeChangeMessage("salary", "double", "float"), exception.getMessage());
  }

  @Test
  public void testNestedOrderingField() {
    String nestedSchema = "{"
        + "\"type\": \"record\","
        + "\"name\": \"test\","
        + "\"fields\": ["
        + "  {\"name\": \"id\", \"type\": \"int\"},"
        + "  {\"name\": \"meta\", \"type\": [\"null\", {\"type\": \"record\", \"name\": \"meta_record\", \"fields\": ["
        + "    {\"name\": \"version\", \"type\": \"int\"}"
        + "  ]}], \"default\": null}"
        + "]}";
    HoodieSchema tableSchema = HoodieSchema.parse(nestedSchema);
    HoodieSchema writerSchema = HoodieSchema.parse(nestedSchema.replace("\"version\", \"type\": \"int\"", "\"version\", \"type\": \"long\""));

    SchemaCompatibilityException exception = assertThrows(SchemaCompatibilityException.class, () ->
        HoodieTable.validateOrderingFieldSchemaEvolution(tableSchema, writerSchema, Collections.singletonList("meta.version")));
    assertEquals(orderingFieldTypeChangeMessage("meta.version", "int", "long"), exception.getMessage());
  }

  @Test
  public void testNoOrderingFields() {
    HoodieSchema tableSchema = HoodieSchema.parse(orderingFieldSchema("\"int\""));
    HoodieSchema writerSchema = HoodieSchema.parse(orderingFieldSchema("\"long\""));

    assertDoesNotThrow(() ->
        HoodieTable.validateOrderingFieldSchemaEvolution(tableSchema, writerSchema, Collections.emptyList()));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testValidateSchemaRejectsOrderingFieldTypeChange(boolean allowAutoEvolutionColumnDrop) throws Exception {
    initMetaClientWithOrderingField("ts", orderingFieldSchema("\"int\""));

    HoodieTable promoteOrderingField = createTable(orderingFieldSchema("\"long\""), allowAutoEvolutionColumnDrop);
    SchemaCompatibilityException exception = assertThrows(SchemaCompatibilityException.class, promoteOrderingField::validateSchema);
    assertEquals(orderingFieldTypeChangeMessage("ts", "int", "long"), exception.getMessage());

    HoodieTable promoteOtherField = createTable(orderingFieldSchema("\"int\"")
        .replace("{\"name\": \"id\", \"type\": \"int\"}", "{\"name\": \"id\", \"type\": \"long\"}"), allowAutoEvolutionColumnDrop);
    assertDoesNotThrow(() -> promoteOtherField.validateSchema());
  }

  @Test
  public void testValidateAlterSchemaRejectsOrderingFieldTypeChange() throws Exception {
    initMetaClientWithOrderingField("ts", orderingFieldSchema("\"int\""));
    assertTrue(metaClient.getIndexMetadata().isEmpty());

    HoodieTable promoteOrderingField = createTable(orderingFieldSchema("\"long\""), false);
    SchemaCompatibilityException exception = assertThrows(SchemaCompatibilityException.class, promoteOrderingField::validateAlterSchema);
    assertEquals(orderingFieldTypeChangeMessage("ts", "int", "long"), exception.getMessage());

    // The new schema can also be passed in, without it being set on the write config
    HoodieTable table = createTable(orderingFieldSchema("\"int\""), false);
    exception = assertThrows(SchemaCompatibilityException.class, () -> table.validateAlterSchema(HoodieSchema.parse(orderingFieldSchema("\"long\""))));
    assertEquals(orderingFieldTypeChangeMessage("ts", "int", "long"), exception.getMessage());
    assertDoesNotThrow(() -> table.validateAlterSchema(HoodieSchema.parse(orderingFieldSchema("\"int\"")
        .replace("{\"name\": \"id\", \"type\": \"int\"}", "{\"name\": \"id\", \"type\": \"long\"}"))));
  }

  @Test
  public void testOrderingFieldTypeChangeAllowedUnderCommitTimeOrdering() throws Exception {
    initMetaClientWithOrderingField("ts", orderingFieldSchema("\"int\""), RecordMergeMode.COMMIT_TIME_ORDERING);
    assertEquals(Collections.singletonList("ts"), metaClient.getTableConfig().getOrderingFields());

    // Commit time ordering never compares ordering values
    HoodieTable promoteOrderingField = createTable(orderingFieldSchema("\"long\""), false);
    assertDoesNotThrow(() -> promoteOrderingField.validateSchema());
    assertDoesNotThrow(() -> promoteOrderingField.validateAlterSchema());
  }

  @Test
  public void testOrderingFieldRenamedOrDropped() throws Exception {
    HoodieSchema withOrderingField = HoodieSchema.parse(orderingFieldSchema("\"int\""));
    HoodieSchema withoutOrderingField = HoodieSchema.parse(TABLE_SCHEMA);
    SchemaCompatibilityException exception = assertThrows(SchemaCompatibilityException.class, () ->
        HoodieTable.validateOrderingFieldSchemaEvolution(withOrderingField, withoutOrderingField, Collections.singletonList("ts"), false));
    assertEquals("Ordering field 'ts' cannot be renamed or dropped.", exception.getMessage());
    // An ordering field missing from the table schema is still not checked
    assertDoesNotThrow(() ->
        HoodieTable.validateOrderingFieldSchemaEvolution(withoutOrderingField, withOrderingField, Collections.singletonList("ts"), false));

    initMetaClientWithOrderingField("ts", orderingFieldSchema("\"int\""));
    // ALTER TABLE ... DROP COLUMN ts, and ALTER TABLE ... RENAME COLUMN ts TO ts2
    for (String alteredSchema : Arrays.asList(
        orderingFieldSchema("\"int\"").replace(",  {\"name\": \"ts\", \"type\": \"int\"}", ""),
        orderingFieldSchema("\"int\"").replace("{\"name\": \"ts\",", "{\"name\": \"ts2\","))) {
      HoodieTable alterOrderingField = createTable(alteredSchema, true);
      exception = assertThrows(SchemaCompatibilityException.class, () -> alterOrderingField.validateAlterSchema());
      assertEquals("Ordering field 'ts' cannot be renamed or dropped.", exception.getMessage());
      // A writer may omit the ordering field when the column drop config allows it
      assertDoesNotThrow(() -> alterOrderingField.validateSchema());
    }
  }

  @ParameterizedTest
  @MethodSource("provideVersionSixPayloadClasses")
  public void testOrderingFieldTypeChangeOnVersionSixTable(String payloadClass, boolean typeChangeAllowed) throws Exception {
    initPath();
    Properties props = new Properties();
    props.setProperty(HoodieTableConfig.VERSION.key(), String.valueOf(HoodieTableVersion.SIX.versionCode()));
    props.setProperty(HoodieTableConfig.TIMELINE_LAYOUT_VERSION.key(), "1");
    props.setProperty(HoodieTableConfig.ORDERING_FIELDS.key(), "ts");
    props.setProperty(HoodieTableConfig.PAYLOAD_CLASS_NAME.key(), payloadClass);
    metaClient = HoodieTestUtils.init(basePath, getTableType(), props);
    // A table written by Hudi 0.x has no merge mode in its table config
    HoodieTableConfig.delete(metaClient.getStorage(), metaClient.getMetaPath(),
        new HashSet<>(Arrays.asList(HoodieTableConfig.RECORD_MERGE_MODE.key(), HoodieTableConfig.RECORD_MERGE_STRATEGY_ID.key())));
    metaClient = HoodieTableMetaClient.reload(metaClient);
    assertEquals(HoodieTableVersion.SIX, metaClient.getTableConfig().getTableVersion());
    assertFalse(metaClient.getTableConfig().contains(HoodieTableConfig.RECORD_MERGE_MODE));
    assertEquals(Collections.singletonList("ts"), metaClient.getTableConfig().getOrderingFields());
    assertEquals(payloadClass, metaClient.getTableConfig().getPayloadClass());
    addCommitWithSchema(orderingFieldSchema("\"int\""));

    HoodieTable promoteOrderingField = createTable(orderingFieldSchema("\"long\""), false);
    if (typeChangeAllowed) {
      assertDoesNotThrow(() -> promoteOrderingField.validateSchema());
      assertDoesNotThrow(() -> promoteOrderingField.validateAlterSchema());
    } else {
      SchemaCompatibilityException exception = assertThrows(SchemaCompatibilityException.class, promoteOrderingField::validateSchema);
      assertEquals(orderingFieldTypeChangeMessage("ts", "int", "long"), exception.getMessage());
      exception = assertThrows(SchemaCompatibilityException.class, () -> promoteOrderingField.validateAlterSchema());
      assertEquals(orderingFieldTypeChangeMessage("ts", "int", "long"), exception.getMessage());
    }
  }

  private static Stream<Arguments> provideVersionSixPayloadClasses() {
    return Stream.of(
        // Inferred as commit time ordering
        Arguments.of(OverwriteWithLatestAvroPayload.class.getName(), true),
        // Inferred as event time ordering
        Arguments.of(DefaultHoodieRecordPayload.class.getName(), false));
  }

  @Test
  public void testIndexedColumnCustomPropertiesIgnored() {
    String tableSchemaStr = TABLE_SCHEMA.replace("\"name\", \"type\": \"string\"",
        "\"name\", \"type\": {\"type\": \"string\", \"avro.java.string\": \"String\"}");
    HoodieSchema tableSchema = HoodieSchema.parse(tableSchemaStr);
    HoodieIndexMetadata indexMetadata = createIndexMetadata(createSecondaryIndexDefinition("secondary_index_name", "name"));

    // A schema change goes through InternalSchema, which drops custom properties
    HoodieSchema alteredSchema = InternalSchemaConverter.convert(InternalSchemaConverter.convert(tableSchema), tableSchema.getFullName());
    assertFalse(alteredSchema.getField("name").get().schema().getNonNullType().getAvroSchema().getObjectProps().containsKey("avro.java.string"));
    assertDoesNotThrow(() ->
        HoodieTable.validateSecondaryIndexSchemaEvolution(tableSchema, alteredSchema, indexMetadata, false));
    assertDoesNotThrow(() ->
        HoodieTable.validateSecondaryIndexSchemaEvolution(tableSchema, HoodieSchema.parse(TABLE_SCHEMA), indexMetadata, false));

    HoodieSchema retypedSchema = HoodieSchema.parse(TABLE_SCHEMA.replace("\"name\", \"type\": \"string\"", "\"name\", \"type\": \"int\""));
    SchemaCompatibilityException exception = assertThrows(SchemaCompatibilityException.class, () ->
        HoodieTable.validateSecondaryIndexSchemaEvolution(tableSchema, retypedSchema, indexMetadata, false));
    assertTrue(exception.getMessage().contains("cannot evolve from schema"), exception.getMessage());
  }

  /**
   * A schema change goes through {@link InternalSchema}, which must not make an untouched column of a type that
   * supports a secondary index look retyped.
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "\"string\"",
      "{\"type\": \"string\", \"avro.java.string\": \"String\"}",
      "\"int\"",
      "\"long\"",
      "\"double\"",
      "\"float\"",
      "[\"null\", \"long\"]",
      "{\"type\": \"int\", \"logicalType\": \"date\"}",
      "{\"type\": \"int\", \"logicalType\": \"time-millis\"}",
      "{\"type\": \"long\", \"logicalType\": \"time-micros\"}",
      "{\"type\": \"long\", \"logicalType\": \"timestamp-millis\"}",
      "{\"type\": \"long\", \"logicalType\": \"timestamp-micros\"}"
  })
  public void testIndexedColumnTypeKeptByInternalSchema(String indexedColumnType) {
    HoodieSchema tableSchema = HoodieSchema.parse(orderingFieldSchema(indexedColumnType));
    HoodieSchema alteredSchema = InternalSchemaConverter.convert(InternalSchemaConverter.convert(tableSchema), tableSchema.getFullName());
    HoodieIndexMetadata indexMetadata = createIndexMetadata(createSecondaryIndexDefinition("secondary_index_ts", "ts"));

    assertDoesNotThrow(() ->
        HoodieTable.validateSecondaryIndexSchemaEvolution(tableSchema, alteredSchema, indexMetadata, false));
  }

  @Test
  public void testValidateDeleteSchemaChecksOnlyOrderingFields() throws Exception {
    initMetaClientWithOrderingField("ts", orderingFieldSchema("\"int\""));

    HoodieTable promoteOrderingField = createTable(orderingFieldSchema("\"long\""), false);
    HoodieUpsertException exception = assertThrows(HoodieUpsertException.class, promoteOrderingField::validateDeleteSchema);
    assertEquals(orderingFieldTypeChangeMessage("ts", "int", "long"), exception.getCause().getMessage());

    // The compatibility check is not run for a delete, even though the column drop config would reject this schema
    HoodieTable dropColumn = createTable(orderingFieldSchema("\"int\"").replace("{\"name\": \"id\", \"type\": \"int\"},", ""), false);
    assertThrows(HoodieUpsertException.class, dropColumn::validateUpsertSchema);
    assertDoesNotThrow(() -> dropColumn.validateDeleteSchema());

    // Commit time ordering never compares ordering values
    initMetaClientWithOrderingField("ts", orderingFieldSchema("\"int\""), RecordMergeMode.COMMIT_TIME_ORDERING);
    assertDoesNotThrow(() -> createTable(orderingFieldSchema("\"long\""), false).validateDeleteSchema());
  }

  @Test
  public void testOrderingFieldCheckedAgainstWriteSchemaOverride() throws Exception {
    initMetaClientWithOrderingField("ts", orderingFieldSchema("\"int\""));

    // MERGE INTO commits the write schema override, the target table schema, rather than the source schema
    HoodieTable sameTypeOverride = createTable(orderingFieldSchema("\"long\""), false,
        HoodieWriteConfig.WRITE_SCHEMA_OVERRIDE.key(), orderingFieldSchema("\"int\""));
    assertDoesNotThrow(() -> sameTypeOverride.validateSchema());

    HoodieTable otherTypeOverride = createTable(orderingFieldSchema("\"int\""), false,
        HoodieWriteConfig.WRITE_SCHEMA_OVERRIDE.key(), orderingFieldSchema("\"long\""));
    SchemaCompatibilityException exception = assertThrows(SchemaCompatibilityException.class, otherTypeOverride::validateSchema);
    assertEquals(orderingFieldTypeChangeMessage("ts", "int", "long"), exception.getMessage());
  }

  @Test
  public void testOrderingFieldTimestampPrecisionChangeRejectedWithOverride() throws Exception {
    initMetaClientWithOrderingField("ts", orderingFieldSchema("{\"type\": \"long\", \"logicalType\": \"timestamp-millis\"}"));

    // The timestamp logical type override does not exempt an ordering field
    HoodieTable retypeOrderingField = createTable(orderingFieldSchema("{\"type\": \"long\", \"logicalType\": \"timestamp-micros\"}"), false,
        HoodieCommonConfig.TIMESTAMP_LOGICAL_TYPE_OVERRIDES.key(), "ts:timestamp-micros");
    SchemaCompatibilityException exception = assertThrows(SchemaCompatibilityException.class, retypeOrderingField::validateSchema);
    assertEquals(orderingFieldTypeChangeMessage("ts", "timestamp-millis", "timestamp-micros"), exception.getMessage());
  }

  @Test
  public void testOrderingFieldTypeChangeAllowedForInsertOverwriteTable() throws Exception {
    initMetaClientWithOrderingField("ts", orderingFieldSchema("\"int\""));

    // insert_overwrite_table replaces every file group
    HoodieTable promoteOrderingField = createTable(orderingFieldSchema("\"long\""), false);
    assertDoesNotThrow(() -> promoteOrderingField.validateInsertSchema(WriteOperationType.INSERT_OVERWRITE_TABLE));
    for (Executable validation : Arrays.<Executable>asList(
        () -> promoteOrderingField.validateInsertSchema(WriteOperationType.INSERT_OVERWRITE),
        promoteOrderingField::validateInsertSchema)) {
      HoodieInsertException exception = assertThrows(HoodieInsertException.class, validation);
      assertEquals(orderingFieldTypeChangeMessage("ts", "int", "long"), exception.getCause().getMessage());
    }

    // The other checks still apply
    HoodieTable dropColumn = createTable(orderingFieldSchema("\"long\"").replace("{\"name\": \"id\", \"type\": \"int\"},", ""), false);
    HoodieInsertException exception = assertThrows(HoodieInsertException.class,
        () -> dropColumn.validateInsertSchema(WriteOperationType.INSERT_OVERWRITE_TABLE));
    assertTrue(exception.getCause() instanceof MissingSchemaFieldException, exception.getCause().toString());
  }

  @Test
  public void testValidateAlterSchemaParsesOnlyWhenRequired() throws Exception {
    initMetaClientWithOrderingField("ts", orderingFieldSchema("\"int\""));
    assertThrows(SchemaCompatibilityException.class, () -> createTable("not a schema", false).validateAlterSchema());

    // Under commit time ordering and without secondary indexes there is nothing to check
    initMetaClientWithOrderingField("ts", orderingFieldSchema("\"int\""), RecordMergeMode.COMMIT_TIME_ORDERING);
    assertDoesNotThrow(() -> createTable("not a schema", false).validateAlterSchema());
  }

  private void initMetaClientWithOrderingField(String orderingField, String tableSchema) throws Exception {
    initMetaClientWithOrderingField(orderingField, tableSchema, null);
  }

  private void initMetaClientWithOrderingField(String orderingField, String tableSchema, RecordMergeMode recordMergeMode) throws Exception {
    initPath();
    Properties props = new Properties();
    props.setProperty(HoodieTableConfig.ORDERING_FIELDS.key(), orderingField);
    if (recordMergeMode != null) {
      props.setProperty(HoodieTableConfig.RECORD_MERGE_MODE.key(), recordMergeMode.name());
    }
    metaClient = HoodieTestUtils.init(basePath, getTableType(), props);
    addCommitWithSchema(tableSchema);
  }

  private void addCommitWithSchema(String tableSchema) throws Exception {
    HoodieCommitMetadata commitMetadata = new HoodieCommitMetadata();
    commitMetadata.addMetadata(HoodieCommitMetadata.SCHEMA_KEY, tableSchema);
    HoodieTestTable.of(metaClient).addCommit("001", Option.of(commitMetadata));
    metaClient.reloadActiveTimeline();
  }

  private static String orderingFieldSchema(String orderingFieldType) {
    return "{"
        + "\"type\": \"record\","
        + "\"name\": \"test\","
        + "\"fields\": ["
        + "  {\"name\": \"id\", \"type\": \"int\"},"
        + "  {\"name\": \"ts\", \"type\": " + orderingFieldType + "}"
        + "]}";
  }

  private static String orderingFieldTypeChangeMessage(String orderingField, String fromType, String toType) {
    return String.format("Ordering field '%s' cannot change type from '%s' to '%s'. "
        + "The type of an ordering field cannot be changed after the table is created.", orderingField, fromType, toType);
  }

  private HoodieTable createTable(String writerSchema, boolean allowAutoEvolutionColumnDrop) {
    return createTable(writerSchema, allowAutoEvolutionColumnDrop, new Properties());
  }

  private HoodieTable createTable(String writerSchema, boolean allowAutoEvolutionColumnDrop, String key, String value) {
    Properties props = new Properties();
    props.setProperty(key, value);
    return createTable(writerSchema, allowAutoEvolutionColumnDrop, props);
  }

  private HoodieTable createTable(String writerSchema, boolean allowAutoEvolutionColumnDrop, Properties props) {
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath(basePath)
        .withProperties(props)
        .withSchema(writerSchema)
        .withAllowAutoEvolutionColumnDrop(allowAutoEvolutionColumnDrop)
        .build();
    return new TestBaseHoodieTable(writeConfig, mock(HoodieEngineContext.class), metaClient);
  }

  private HoodieIndexDefinition createSecondaryIndexDefinition(String indexName, String... sourceFields) {
    return HoodieIndexDefinition.newBuilder()
        .withIndexName(MetadataPartitionType.SECONDARY_INDEX.getPartitionPath() + "_" + indexName)
        .withIndexType(MetadataPartitionType.SECONDARY_INDEX.getPartitionPath())
        .withSourceFields(Arrays.asList(sourceFields))
        .build();
  }

  private HoodieIndexMetadata createIndexMetadata(HoodieIndexDefinition... indexDefs) {
    Map<String, HoodieIndexDefinition> indexDefMap = new HashMap<>();
    for (HoodieIndexDefinition indexDef : indexDefs) {
      indexDefMap.put(indexDef.getIndexName(), indexDef);
    }
    return new HoodieIndexMetadata(indexDefMap);
  }
}