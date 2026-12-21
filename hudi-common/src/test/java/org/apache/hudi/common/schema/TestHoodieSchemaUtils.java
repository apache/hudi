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

package org.apache.hudi.common.schema;

import org.apache.hudi.common.BaseFileColumnResolver;
import org.apache.hudi.common.FormatMetaColumn;
import org.apache.hudi.common.model.HoodieBaseFile;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.schema.internal.HoodieSchemaException;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.testutils.HoodieTestDataGenerator;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.exception.HoodieNullSchemaTypeException;

import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigInteger;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests for {@link HoodieSchemaUtils}.
 */
public class TestHoodieSchemaUtils {

  static final String SIMPLE_SCHEMA = "{"
      + "\"type\":\"record\","
      + "\"name\":\"TestRecord\","
      + "\"fields\":["
      + "{\"name\":\"id\",\"type\":\"string\"},"
      + "{\"name\":\"name\",\"type\":\"string\"}"
      + "]}";

  static final String EVOLVED_SCHEMA = "{"
      + "\"type\":\"record\","
      + "\"name\":\"TestRecord\","
      + "\"fields\":["
      + "{\"name\":\"id\",\"type\":\"string\"},"
      + "{\"name\":\"name\",\"type\":\"string\"},"
      + "{\"name\":\"age\",\"type\":[\"null\",\"int\"],\"default\":null}"
      + "]}";

  private static final String EXAMPLE_SCHEMA = "{\"type\": \"record\",\"name\": \"testrec\",\"fields\": [ "
      + "{\"name\": \"timestamp\",\"type\": \"double\"},{\"name\": \"_row_key\", \"type\": \"string\"},"
      + "{\"name\": \"non_pii_col\", \"type\": \"string\"},"
      + "{\"name\": \"pii_col\", \"type\": \"string\", \"column_category\": \"user_profile\"}]}";

  private static final String SCHEMA_WITH_AVRO_TYPES_STR = "{\"name\":\"TestRecordAvroTypes\",\"type\":\"record\",\"fields\":["
      // Primitive types
      + "{\"name\":\"booleanField\",\"type\":\"boolean\"},"
      + "{\"name\":\"intField\",\"type\":\"int\"},"
      + "{\"name\":\"longField\",\"type\":\"long\"},"
      + "{\"name\":\"floatField\",\"type\":\"float\"},"
      + "{\"name\":\"doubleField\",\"type\":\"double\"},"
      + "{\"name\":\"bytesField\",\"type\":\"bytes\"},"
      + "{\"name\":\"stringField\",\"type\":\"string\"},"
      + "{\"name\":\"secondLevelField\",\"type\":[\"null\", {\"name\":\"secondLevelField\",\"type\":\"record\",\"fields\":["
      + "{\"name\":\"firstname\",\"type\":[\"null\",\"string\"],\"default\":null},"
      + "{\"name\":\"lastname\",\"type\":[\"null\",\"string\"],\"default\":null}"
      + "]}],\"default\":null},"
      // Logical types
      + "{\"name\":\"decimalField\",\"type\":\"bytes\",\"logicalType\":\"decimal\",\"precision\":20,\"scale\":5},"
      + "{\"name\":\"timeMillisField\",\"type\":\"int\",\"logicalType\":\"time-millis\"},"
      + "{\"name\":\"timeMicrosField\",\"type\":\"long\",\"logicalType\":\"time-micros\"},"
      + "{\"name\":\"timestampMillisField\",\"type\":\"long\",\"logicalType\":\"timestamp-millis\"},"
      + "{\"name\":\"timestampMicrosField\",\"type\":\"long\",\"logicalType\":\"timestamp-micros\"},"
      + "{\"name\":\"localTimestampMillisField\",\"type\":\"long\",\"logicalType\":\"local-timestamp-millis\"},"
      + "{\"name\":\"localTimestampMicrosField\",\"type\":\"long\",\"logicalType\":\"local-timestamp-micros\"}"
      + "]}";

  private static final String SCHEMA_WITH_NON_NULLABLE_FIELD =
      "{\"type\": \"record\",\"name\": \"testrec3\",\"fields\": [ "
          + "{\"name\": \"timestamp\",\"type\": \"double\"},{\"name\": \"_row_key\", \"type\": \"string\"},"
          + "{\"name\": \"non_pii_col\", \"type\": \"string\"},"
          + "{\"name\": \"pii_col\", \"type\": \"string\", \"column_category\": \"user_profile\"},"
          + "{\"name\": \"nullable_field\",\"type\": [\"null\" ,\"string\"],\"default\": null},"
          + "{\"name\": \"non_nullable_field_wo_default\",\"type\": \"string\"},"
          + "{\"name\": \"non_nullable_field_with_default\",\"type\": \"string\", \"default\": \"dummy\"}]}";

  private static String SCHEMA_WITH_NESTED_FIELD_LARGE_STR = "{\"name\":\"MyClass\",\"type\":\"record\",\"namespace\":\"com.acme.avro\",\"fields\":["
      + "{\"name\":\"firstname\",\"type\":\"string\"},"
      + "{\"name\":\"lastname\",\"type\":\"string\"},"
      + "{\"name\":\"nested_field\",\"type\":[\"null\"," + SCHEMA_WITH_AVRO_TYPES_STR + "],\"default\":null},"
      + "{\"name\":\"student\",\"type\":{\"name\":\"student\",\"type\":\"record\",\"fields\":["
      + "{\"name\":\"firstname\",\"type\":[\"null\" ,\"string\"],\"default\": null},{\"name\":\"lastname\",\"type\":[\"null\" ,\"string\"],\"default\": null}]}}]}";

  private static final String SCHEMA_WITH_DECIMAL_FIELD = "{\"type\":\"record\",\"name\":\"record\",\"fields\":["
      + "{\"name\":\"key_col\",\"type\":[\"null\",\"int\"],\"default\":null},"
      + "{\"name\":\"decimal_col\",\"type\":[\"null\","
      + "{\"type\":\"bytes\",\"logicalType\":\"decimal\",\"precision\":8,\"scale\":4}],\"default\":null}]}";

  private static final String EXAMPLE_SCHEMA_WITH_PROPS = "{\"type\": \"record\",\"name\": \"testrec\",\"fields\": [ "
      + "{\"name\": \"timestamp\",\"type\": \"double\", \"custom_field_property\":\"value\"},{\"name\": \"_row_key\", \"type\": \"string\"},"
      + "{\"name\": \"non_pii_col\", \"type\": \"string\"},"
      + "{\"name\": \"pii_col\", \"type\": \"string\", \"column_category\": \"user_profile\"}], "
      + "\"custom_schema_property\": \"custom_schema_property_value\"}";

  private static HoodieSchema SCHEMA_WITH_NESTED_FIELD_LARGE = HoodieSchema.parse(SCHEMA_WITH_NESTED_FIELD_LARGE_STR);

  @Test
  public void testCreateHoodieWriteSchema() {
    // Test with operation field
    HoodieSchema writeSchemaWithOp = HoodieSchemaUtils.createHoodieWriteSchema(SIMPLE_SCHEMA, true);

    assertNotNull(writeSchemaWithOp);
    assertEquals(HoodieSchemaType.RECORD, writeSchemaWithOp.getType());

    // Should have original fields plus metadata fields
    List<HoodieSchemaField> fields = writeSchemaWithOp.getFields();
    assertEquals(8, fields.size()); // Original 2 fields + metadata fields

    // Test without operation field
    HoodieSchema writeSchemaNoOp = HoodieSchemaUtils.createHoodieWriteSchema(SIMPLE_SCHEMA, false);

    assertNotNull(writeSchemaNoOp);
    assertEquals(HoodieSchemaType.RECORD, writeSchemaNoOp.getType());

    // Should have different number of fields
    assertEquals(7, writeSchemaNoOp.getFields().size());
  }

  @Test
  public void testCreateHoodieWriteSchemaValidation() {
    // Should throw on null schema
    assertThrows(IllegalArgumentException.class, () -> HoodieSchemaUtils.createHoodieWriteSchema((String) null, true));

    // Should throw on empty schema
    assertThrows(IllegalArgumentException.class, () -> HoodieSchemaUtils.createHoodieWriteSchema("", true));

    // Should throw on whitespace-only schema
    assertThrows(IllegalArgumentException.class, () -> HoodieSchemaUtils.createHoodieWriteSchema("   ", true));
  }

  @Test
  public void testAddMetadataFields() {
    HoodieSchema baseSchema = HoodieSchema.parse(SIMPLE_SCHEMA);

    // Test adding metadata fields with operation field
    HoodieSchema schemaWithMeta = HoodieSchemaUtils.addMetadataFields(baseSchema, true);

    assertNotNull(schemaWithMeta);
    assertEquals(schemaWithMeta.getFields().size(), baseSchema.getFields().size() + 6);

    // Test adding metadata fields without operation field
    HoodieSchema schemaWithMetaNoOp = HoodieSchemaUtils.addMetadataFields(baseSchema);

    assertNotNull(schemaWithMetaNoOp);
    assertEquals(schemaWithMetaNoOp.getFields().size(), baseSchema.getFields().size() + 5);
  }

  @Test
  public void testAddMetadataFieldsWithProps() {
    HoodieSchema baseSchema = HoodieSchema.parse(EXAMPLE_SCHEMA_WITH_PROPS);
    HoodieSchema schemaWithMetadata = HoodieSchemaUtils.addMetadataFields(baseSchema);
    List<HoodieSchemaField> updatedFields = schemaWithMetadata.getFields();
    // assert fields added in expected order
    assertEquals(HoodieRecord.COMMIT_TIME_METADATA_FIELD, updatedFields.get(0).name());
    assertEquals(HoodieRecord.COMMIT_SEQNO_METADATA_FIELD, updatedFields.get(1).name());
    assertEquals(HoodieRecord.RECORD_KEY_METADATA_FIELD, updatedFields.get(2).name());
    assertEquals(HoodieRecord.PARTITION_PATH_METADATA_FIELD, updatedFields.get(3).name());
    assertEquals(HoodieRecord.FILENAME_METADATA_FIELD, updatedFields.get(4).name());
    // assert original fields are copied over
    List<HoodieSchemaField> originalFieldsInUpdatedSchema = updatedFields.subList(5, updatedFields.size());
    assertEquals(baseSchema.getFields(), originalFieldsInUpdatedSchema);
    // validate properties are properly copied over
    assertEquals("custom_schema_property_value", schemaWithMetadata.getProp("custom_schema_property"));
    assertEquals("value", originalFieldsInUpdatedSchema.get(0).getProp("custom_field_property"));
  }

  @Test
  public void testAddMetadataFieldsValidation() {
    // Should throw on null schema
    assertThrows(IllegalArgumentException.class, () -> HoodieSchemaUtils.addMetadataFields(null, true));
  }

  @Test
  public void testPropsPresent() {
    HoodieSchema schema = HoodieSchemaUtils.addMetadataFields(HoodieSchema.parse(EXAMPLE_SCHEMA));
    boolean piiPresent = false;
    for (HoodieSchemaField field : schema.getFields()) {
      if (HoodieSchemaUtils.isMetadataField(field.name())) {
        continue;
      }

      assertNotNull(field.name(), "field name is null");
      Map<String, Object> props = field.getObjectProps();
      assertNotNull(props, "The property is null");

      if (field.name().equals("pii_col")) {
        piiPresent = true;
        assertTrue(props.containsKey("column_category"));
      } else {
        assertEquals(0, props.size(), "The property shows up but not set");
      }
    }
    assertTrue(piiPresent, "column pii_col doesn't show up");
  }

  @Test
  public void testRemoveMetadataFields() {
    HoodieSchema baseSchema = HoodieSchema.parse(SIMPLE_SCHEMA);
    HoodieSchema schemaWithMeta = HoodieSchemaUtils.addMetadataFields(baseSchema, true);

    // Remove metadata fields
    HoodieSchema schemaWithoutMeta = HoodieSchemaUtils.removeMetadataFields(schemaWithMeta);

    assertNotNull(schemaWithoutMeta);
    // Should have fewer fields after removing metadata
    assertTrue(schemaWithoutMeta.getFields().size() < schemaWithMeta.getFields().size());
  }

  @Test
  public void testRemoveMetadataFieldsValidation() {
    // Should throw on null schema
    assertThrows(IllegalArgumentException.class, () -> HoodieSchemaUtils.removeMetadataFields(null));
  }

  @Test
  public void testMergeSchemas() {
    HoodieSchema baseSchema = HoodieSchema.parse(SIMPLE_SCHEMA);
    HoodieSchema evolvedSchema = HoodieSchema.parse(EVOLVED_SCHEMA);

    // Merge schemas
    HoodieSchema mergedSchema = HoodieSchemaUtils.mergeSchemas(baseSchema, evolvedSchema);

    assertNotNull(mergedSchema);
    assertEquals(HoodieSchemaType.RECORD, mergedSchema.getType());

    // Merged schema should have fields from both schemas
    List<HoodieSchemaField> mergedFields = mergedSchema.getFields();
    assertTrue(mergedFields.size() >= evolvedSchema.getFields().size());
  }

  @Test
  public void testMergeSchemasValidation() {
    HoodieSchema schema = HoodieSchema.parse(SIMPLE_SCHEMA);

    // Should throw on null source schema
    assertThrows(IllegalArgumentException.class, () -> HoodieSchemaUtils.mergeSchemas(null, schema));

    // Should throw on null target schema
    assertThrows(IllegalArgumentException.class, () -> HoodieSchemaUtils.mergeSchemas(schema, null));
  }

  @Test
  public void testFindMissingFields() {
    HoodieSchema fullSchema = HoodieSchema.parse(EVOLVED_SCHEMA);
    HoodieSchema partialSchema = HoodieSchema.parse(SIMPLE_SCHEMA);

    // Find missing fields
    List<HoodieSchemaField> missingFields = HoodieSchemaUtils.findMissingFields(fullSchema, partialSchema);

    assertNotNull(missingFields);
    // Should find the 'age' field that's missing in partial schema
    assertEquals(1, missingFields.size());
    assertEquals("age", missingFields.get(0).name());
  }

  @Test
  public void testFindMissingFieldsWithExclusion() {
    HoodieSchema fullSchema = HoodieSchema.parse(EVOLVED_SCHEMA);
    HoodieSchema partialSchema = HoodieSchema.parse(SIMPLE_SCHEMA);

    // Find missing fields, excluding 'age' from check
    List<HoodieSchemaField> missingFields = HoodieSchemaUtils.findMissingFields(
        fullSchema, partialSchema, Collections.singleton("age"));

    assertNotNull(missingFields);
    // Should find no missing fields since 'age' is excluded
    assertEquals(0, missingFields.size());
  }

  @Test
  public void testFindMissingFieldsValidation() {
    HoodieSchema schema = HoodieSchema.parse(SIMPLE_SCHEMA);

    // Should throw on null table schema
    assertThrows(IllegalArgumentException.class, () -> HoodieSchemaUtils.findMissingFields(null, schema));

    // Should throw on null writer schema
    assertThrows(IllegalArgumentException.class, () -> HoodieSchemaUtils.findMissingFields(schema, null));
  }

  @Test
  public void testCreateNewSchemaField() {
    HoodieSchema stringSchema = HoodieSchema.create(HoodieSchemaType.STRING);

    // Create new field
    HoodieSchemaField newField = HoodieSchemaUtils.createNewSchemaField(
        "testField", stringSchema, "Test field documentation", "defaultValue");

    assertNotNull(newField);
    assertEquals("testField", newField.name());
    assertEquals(HoodieSchemaType.STRING, newField.schema().getType());
    assertEquals("Test field documentation", newField.doc().get());
    assertTrue(newField.hasDefaultValue());
    assertEquals("defaultValue", newField.defaultVal().get());
  }

  @Test
  public void testCreateNewSchemaFieldValidation() {
    HoodieSchema schema = HoodieSchema.create(HoodieSchemaType.STRING);

    // Should throw on null name
    assertThrows(IllegalArgumentException.class, () -> HoodieSchemaUtils.createNewSchemaField(null, schema, "doc", null));

    // Should throw on empty name
    assertThrows(IllegalArgumentException.class, () -> HoodieSchemaUtils.createNewSchemaField("", schema, "doc", null));

    // Should throw on null schema
    assertThrows(IllegalArgumentException.class, () -> HoodieSchemaUtils.createNewSchemaField("name", null, "doc", null));
  }

  @Test
  public void testGetNestedFieldTopLevel() {
    // Create simple schema
    HoodieSchema schema = HoodieSchema.createRecord(
        "TestRecord",
        null,
        null,
        Arrays.asList(
            HoodieSchemaField.of("id", HoodieSchema.create(HoodieSchemaType.STRING)),
            HoodieSchemaField.of("name", HoodieSchema.create(HoodieSchemaType.STRING))
        )
    );

    // Test getting top-level field
    Option<Pair<String, HoodieSchemaField>> result = HoodieSchemaUtils.getNestedField(schema, "id");

    assertTrue(result.isPresent());
    assertEquals("id", result.get().getLeft());
    assertEquals("id", result.get().getRight().name());
    assertEquals(HoodieSchemaType.STRING, result.get().getRight().schema().getType());
  }

  @Test
  public void testGetNestedFieldSingleLevel() {
    // Create schema with nested record
    HoodieSchema addressSchema = HoodieSchema.createRecord(
        "Address",
        null,
        null,
        Arrays.asList(
            HoodieSchemaField.of("street", HoodieSchema.create(HoodieSchemaType.STRING)),
            HoodieSchemaField.of("city", HoodieSchema.create(HoodieSchemaType.STRING))
        )
    );

    HoodieSchema schema = HoodieSchema.createRecord(
        "Person",
        null,
        null,
        Arrays.asList(
            HoodieSchemaField.of("name", HoodieSchema.create(HoodieSchemaType.STRING)),
            HoodieSchemaField.of("address", addressSchema)
        )
    );

    // Test getting nested field
    Option<Pair<String, HoodieSchemaField>> result = HoodieSchemaUtils.getNestedField(schema, "address.city");

    assertTrue(result.isPresent());
    assertEquals("address.city", result.get().getLeft());
    assertEquals("city", result.get().getRight().name());
    assertEquals(HoodieSchemaType.STRING, result.get().getRight().schema().getType());
  }

  @Test
  public void testGetNestedFieldMultiLevel() {
    // Create 3-level nested schema
    HoodieSchema profileSchema = HoodieSchema.createRecord(
        "Profile",
        null,
        null,
        Arrays.asList(
            HoodieSchemaField.of("bio", HoodieSchema.create(HoodieSchemaType.STRING)),
            HoodieSchemaField.of("ts_millis", HoodieSchema.createTimestampMillis())
        )
    );

    HoodieSchema userSchema = HoodieSchema.createRecord(
        "User",
        null,
        null,
        Arrays.asList(
            HoodieSchemaField.of("profile", profileSchema),
            HoodieSchemaField.of("age", HoodieSchema.create(HoodieSchemaType.INT))
        )
    );

    HoodieSchema rootSchema = HoodieSchema.createRecord(
        "Root",
        null,
        null,
        Arrays.asList(
            HoodieSchemaField.of("user", userSchema),
            HoodieSchemaField.of("event_id", HoodieSchema.create(HoodieSchemaType.STRING))
        )
    );

    // Test getting deeply nested field
    Option<Pair<String, HoodieSchemaField>> result = HoodieSchemaUtils.getNestedField(rootSchema, "user.profile.ts_millis");

    assertTrue(result.isPresent());
    assertEquals("user.profile.ts_millis", result.get().getLeft());
    assertEquals("ts_millis", result.get().getRight().name());
    assertEquals(HoodieSchemaType.TIMESTAMP, result.get().getRight().schema().getType());
  }

  @Test
  public void testGetNestedFieldWithTimestampTypes() {
    // Create schema with different timestamp types
    HoodieSchema schema = HoodieSchema.createRecord(
        "TimestampRecord",
        null,
        null,
        Arrays.asList(
            HoodieSchemaField.of("ts_millis", HoodieSchema.createTimestampMillis()),
            HoodieSchemaField.of("ts_micros", HoodieSchema.createTimestampMicros()),
            HoodieSchemaField.of("date_field", HoodieSchema.createDate())
        )
    );

    // Test timestamp-millis field
    Option<Pair<String, HoodieSchemaField>> millisResult = HoodieSchemaUtils.getNestedField(schema, "ts_millis");
    assertTrue(millisResult.isPresent());
    assertEquals("ts_millis", millisResult.get().getLeft());
    assertEquals("ts_millis", millisResult.get().getRight().name());
    assertEquals(HoodieSchemaType.TIMESTAMP, millisResult.get().getRight().schema().getType());

    // Test timestamp-micros field
    Option<Pair<String, HoodieSchemaField>> microsResult = HoodieSchemaUtils.getNestedField(schema, "ts_micros");
    assertTrue(microsResult.isPresent());
    assertEquals("ts_micros", microsResult.get().getLeft());
    assertEquals("ts_micros", microsResult.get().getRight().name());
    assertEquals(HoodieSchemaType.TIMESTAMP, microsResult.get().getRight().schema().getType());

    // Test date field
    Option<Pair<String, HoodieSchemaField>> dateResult = HoodieSchemaUtils.getNestedField(schema, "date_field");
    assertTrue(dateResult.isPresent());
    assertEquals("date_field", dateResult.get().getLeft());
    assertEquals("date_field", dateResult.get().getRight().name());
    assertEquals(HoodieSchemaType.DATE, dateResult.get().getRight().schema().getType());
  }

  @Test
  public void testGetNestedFieldNonExistent() {
    // Create simple schema
    HoodieSchema schema = HoodieSchema.createRecord(
        "TestRecord",
        null,
        null,
        Arrays.asList(
            HoodieSchemaField.of("id", HoodieSchema.create(HoodieSchemaType.STRING)),
            HoodieSchemaField.of("name", HoodieSchema.create(HoodieSchemaType.STRING))
        )
    );

    // Test getting non-existent field
    Option<Pair<String, HoodieSchemaField>> result = HoodieSchemaUtils.getNestedField(schema, "nonexistent");

    assertFalse(result.isPresent());
  }

  @Test
  public void testGetNestedFieldNonExistentNestedPath() {
    // Create schema with nested record
    HoodieSchema addressSchema = HoodieSchema.createRecord(
        "Address",
        null,
        null,
        Arrays.asList(
            HoodieSchemaField.of("street", HoodieSchema.create(HoodieSchemaType.STRING)),
            HoodieSchemaField.of("city", HoodieSchema.create(HoodieSchemaType.STRING))
        )
    );

    HoodieSchema schema = HoodieSchema.createRecord(
        "Person",
        null,
        null,
        Arrays.asList(
            HoodieSchemaField.of("name", HoodieSchema.create(HoodieSchemaType.STRING)),
            HoodieSchemaField.of("address", addressSchema)
        )
    );

    // Test getting non-existent nested field path
    Option<Pair<String, HoodieSchemaField>> result = HoodieSchemaUtils.getNestedField(schema, "address.country");

    assertFalse(result.isPresent());

    // Test getting field from non-existent parent
    result = HoodieSchemaUtils.getNestedField(schema, "contact.email");

    assertFalse(result.isPresent());
  }

  @Test
  public void testGetNestedFieldInvalidPathNonRecordType() {
    // Create schema where field is not a record type
    HoodieSchema schema = HoodieSchema.createRecord(
        "TestRecord",
        null,
        null,
        Arrays.asList(
            HoodieSchemaField.of("id", HoodieSchema.create(HoodieSchemaType.STRING)),
            HoodieSchemaField.of("count", HoodieSchema.create(HoodieSchemaType.INT))
        )
    );

    // Test trying to get nested field from non-record type
    Option<Pair<String, HoodieSchemaField>> result = HoodieSchemaUtils.getNestedField(schema, "count.nested");

    assertFalse(result.isPresent());
  }

  @Test
  public void testGetNestedFieldValidation() {
    HoodieSchema schema = HoodieSchema.createRecord(
        "TestRecord",
        null,
        null,
        Collections.singletonList(
            HoodieSchemaField.of("id", HoodieSchema.create(HoodieSchemaType.STRING))
        )
    );

    // Should throw on null schema
    assertThrows(IllegalArgumentException.class, () -> HoodieSchemaUtils.getNestedField(null, "id"));

    // Should throw on null field name
    assertThrows(IllegalArgumentException.class, () -> HoodieSchemaUtils.getNestedField(schema, null));

    // Should throw on empty field name
    assertThrows(IllegalArgumentException.class, () -> HoodieSchemaUtils.getNestedField(schema, ""));
  }

  @Test
  public void testGetNestedFieldWithNullableTypes() {
    // Create schema with nullable nested record
    HoodieSchema addressSchema = HoodieSchema.createRecord(
        "Address",
        null,
        null,
        Arrays.asList(
            HoodieSchemaField.of("street", HoodieSchema.create(HoodieSchemaType.STRING)),
            HoodieSchemaField.of("zipcode", HoodieSchema.createNullable(HoodieSchema.create(HoodieSchemaType.STRING)))
        )
    );

    HoodieSchema schema = HoodieSchema.createRecord(
        "Person",
        null,
        null,
        Arrays.asList(
            HoodieSchemaField.of("name", HoodieSchema.create(HoodieSchemaType.STRING)),
            HoodieSchemaField.of("address", HoodieSchema.createNullable(addressSchema))
        )
    );

    // Test getting nested field through nullable parent
    Option<Pair<String, HoodieSchemaField>> result = HoodieSchemaUtils.getNestedField(schema, "address.street");

    assertTrue(result.isPresent());
    assertEquals("address.street", result.get().getLeft());
    assertEquals("street", result.get().getRight().name());
    assertEquals(HoodieSchemaType.STRING, result.get().getRight().schema().getType());
  }

  @Test
  public void testRemoveFields() {
    // Create schema with multiple fields
    HoodieSchema schema = HoodieSchema.createRecord(
        "TestRecord",
        "org.apache.hudi.test",
        "Test record documentation",
        Arrays.asList(
            HoodieSchemaField.of("id", HoodieSchema.create(HoodieSchemaType.STRING)),
            HoodieSchemaField.of("name", HoodieSchema.create(HoodieSchemaType.STRING)),
            HoodieSchemaField.of("age", HoodieSchema.create(HoodieSchemaType.INT)),
            HoodieSchemaField.of("email", HoodieSchema.create(HoodieSchemaType.STRING))
        )
    );

    // Remove some fields
    Set<String> fieldsToRemove = Collections.singleton("age");
    HoodieSchema resultSchema = HoodieSchemaUtils.removeFields(schema, fieldsToRemove);

    assertNotNull(resultSchema);
    assertEquals(HoodieSchemaType.RECORD, resultSchema.getType());

    // Should have 3 fields remaining (id, name, email)
    List<HoodieSchemaField> fields = resultSchema.getFields();
    assertEquals(3, fields.size());

    // Verify correct fields are present
    assertTrue(resultSchema.getField("id").isPresent());
    assertTrue(resultSchema.getField("name").isPresent());
    assertTrue(resultSchema.getField("email").isPresent());

    // Verify removed field is not present
    assertFalse(resultSchema.getField("age").isPresent());

    // Verify schema metadata is preserved
    assertEquals("TestRecord", resultSchema.getName());
    assertEquals("Test record documentation", resultSchema.getDoc().get());
    assertEquals("org.apache.hudi.test", resultSchema.getNamespace().get());
  }

  @Test
  public void testRemoveMultipleFields() {
    // Create schema with multiple fields
    HoodieSchema schema = HoodieSchema.createRecord(
        "TestRecord",
        null,
        null,
        Arrays.asList(
            HoodieSchemaField.of("field1", HoodieSchema.create(HoodieSchemaType.STRING)),
            HoodieSchemaField.of("field2", HoodieSchema.create(HoodieSchemaType.INT)),
            HoodieSchemaField.of("field3", HoodieSchema.create(HoodieSchemaType.LONG)),
            HoodieSchemaField.of("field4", HoodieSchema.create(HoodieSchemaType.BOOLEAN)),
            HoodieSchemaField.of("field5", HoodieSchema.create(HoodieSchemaType.DOUBLE))
        )
    );

    // Remove multiple fields
    Set<String> fieldsToRemove = new HashSet<>(Arrays.asList("field2", "field4"));
    HoodieSchema resultSchema = HoodieSchemaUtils.removeFields(schema, fieldsToRemove);

    assertNotNull(resultSchema);

    // Should have 3 fields remaining (field1, field3, field5)
    List<HoodieSchemaField> fields = resultSchema.getFields();
    assertEquals(3, fields.size());

    // Verify correct fields are present
    assertTrue(resultSchema.getField("field1").isPresent());
    assertTrue(resultSchema.getField("field3").isPresent());
    assertTrue(resultSchema.getField("field5").isPresent());

    // Verify removed fields are not present
    assertFalse(resultSchema.getField("field2").isPresent());
    assertFalse(resultSchema.getField("field4").isPresent());
  }

  @Test
  public void testRemoveFieldsEmptySet() {
    // Create schema
    HoodieSchema schema = HoodieSchema.createRecord(
        "TestRecord",
        null,
        null,
        Arrays.asList(
            HoodieSchemaField.of("id", HoodieSchema.create(HoodieSchemaType.STRING)),
            HoodieSchemaField.of("name", HoodieSchema.create(HoodieSchemaType.STRING))
        )
    );

    // Remove no fields (empty set)
    HoodieSchema resultSchema = HoodieSchemaUtils.removeFields(schema, Collections.emptySet());

    assertNotNull(resultSchema);

    // Should have all original fields
    assertEquals(schema.getFields().size(), resultSchema.getFields().size());
    assertTrue(resultSchema.getField("id").isPresent());
    assertTrue(resultSchema.getField("name").isPresent());
  }

  @Test
  public void testRemoveFieldsNonExistentField() {
    // Create schema
    HoodieSchema schema = HoodieSchema.createRecord(
        "TestRecord",
        null,
        null,
        Arrays.asList(
            HoodieSchemaField.of("id", HoodieSchema.create(HoodieSchemaType.STRING)),
            HoodieSchemaField.of("name", HoodieSchema.create(HoodieSchemaType.STRING))
        )
    );

    // Try to remove non-existent field
    Set<String> fieldsToRemove = Collections.singleton("nonexistent");
    HoodieSchema resultSchema = HoodieSchemaUtils.removeFields(schema, fieldsToRemove);

    assertNotNull(resultSchema);

    // Should have all original fields
    assertEquals(schema.getFields().size(), resultSchema.getFields().size());
    assertTrue(resultSchema.getField("id").isPresent());
    assertTrue(resultSchema.getField("name").isPresent());
  }

  @Test
  public void testRemoveFieldsWithComplexTypes() {
    // Create schema with complex nested types
    HoodieSchema addressSchema = HoodieSchema.createRecord(
        "Address",
        null,
        null,
        Arrays.asList(
            HoodieSchemaField.of("street", HoodieSchema.create(HoodieSchemaType.STRING)),
            HoodieSchemaField.of("city", HoodieSchema.create(HoodieSchemaType.STRING))
        )
    );

    HoodieSchema schema = HoodieSchema.createRecord(
        "Person",
        null,
        null,
        Arrays.asList(
            HoodieSchemaField.of("id", HoodieSchema.create(HoodieSchemaType.STRING)),
            HoodieSchemaField.of("name", HoodieSchema.create(HoodieSchemaType.STRING)),
            HoodieSchemaField.of("address", addressSchema),
            HoodieSchemaField.of("age", HoodieSchema.create(HoodieSchemaType.INT))
        )
    );

    // Remove the complex nested field
    Set<String> fieldsToRemove = Collections.singleton("address");
    HoodieSchema resultSchema = HoodieSchemaUtils.removeFields(schema, fieldsToRemove);

    assertNotNull(resultSchema);

    // Should have 3 fields remaining (id, name, age)
    List<HoodieSchemaField> fields = resultSchema.getFields();
    assertEquals(3, fields.size());

    // Verify complex field is removed
    assertFalse(resultSchema.getField("address").isPresent());

    // Verify other fields are present
    assertTrue(resultSchema.getField("id").isPresent());
    assertTrue(resultSchema.getField("name").isPresent());
    assertTrue(resultSchema.getField("age").isPresent());
  }

  @Test
  public void testRemoveFieldsPreservesFieldOrder() {
    // Create schema with fields in specific order
    HoodieSchema schema = HoodieSchema.createRecord(
        "TestRecord",
        null,
        null,
        Arrays.asList(
            HoodieSchemaField.of("field1", HoodieSchema.create(HoodieSchemaType.STRING)),
            HoodieSchemaField.of("field2", HoodieSchema.create(HoodieSchemaType.INT)),
            HoodieSchemaField.of("field3", HoodieSchema.create(HoodieSchemaType.LONG)),
            HoodieSchemaField.of("field4", HoodieSchema.create(HoodieSchemaType.BOOLEAN))
        )
    );

    // Remove middle field
    Set<String> fieldsToRemove = Collections.singleton("field2");
    HoodieSchema resultSchema = HoodieSchemaUtils.removeFields(schema, fieldsToRemove);

    assertNotNull(resultSchema);

    // Verify field order is preserved (field1, field3, field4)
    List<HoodieSchemaField> fields = resultSchema.getFields();
    assertEquals(3, fields.size());
    assertEquals("field1", fields.get(0).name());
    assertEquals("field3", fields.get(1).name());
    assertEquals("field4", fields.get(2).name());
  }

  @Test
  public void testRemoveFieldsValidation() {
    HoodieSchema schema = HoodieSchema.createRecord(
        "TestRecord",
        null,
        null,
        Collections.singletonList(
            HoodieSchemaField.of("id", HoodieSchema.create(HoodieSchemaType.STRING))
        )
    );

    // Should throw on null schema
    assertThrows(IllegalArgumentException.class, () -> HoodieSchemaUtils.removeFields(null, Collections.emptySet()));

    // Null fieldsToRemove should return original schema unchanged
    assertSame(schema, HoodieSchemaUtils.removeFields(schema, null));
  }

  @Test
  void testPruneRecordFields() {
    String dataSchemaStr = "{ \"type\": \"record\", \"name\": \"Person\", \"fields\": ["
        + "{ \"name\": \"name\", \"type\": \"string\" },"
        + "{ \"name\": \"age\", \"type\": \"int\" },"
        + "{ \"name\": \"email\", \"type\": [\"null\", \"string\"], \"default\": null }"
        + "]}";

    String requiredSchemaStr = "{ \"type\": \"record\", \"name\": \"Person\", \"fields\": ["
        + "{ \"name\": \"name\", \"type\": \"string\" }"
        + "]}";

    HoodieSchema dataSchema = HoodieSchema.parse(dataSchemaStr);
    HoodieSchema requiredSchema = HoodieSchema.parse(requiredSchemaStr);

    HoodieSchema pruned = HoodieSchemaUtils.pruneDataSchema(dataSchema, requiredSchema, Collections.emptySet());

    assertEquals(1, pruned.getFields().size());
    assertEquals("name", pruned.getFields().get(0).name());
  }

  @Test
  void testPruningPreservesBlobWhenRequiredIsPlainRecord() {
    // Repro for nested-projection crash: when Spark prunes a nested field of a BLOB
    // column, the Spark-side required schema loses the `blob` logical type and
    // converts to a plain Avro RECORD. The data schema still carries
    // HoodieSchemaType.BLOB from the file's on-disk logical type. The pruner must
    // not throw "Data schema is not a record" on this mismatch; BLOB's inner layout
    // is fixed by its LogicalType contract, so pass the data schema through.
    HoodieSchema dataSchema = HoodieSchema.createRecord("test_record", null, null, Arrays.asList(
        HoodieSchemaField.of("id", HoodieSchema.create(HoodieSchemaType.LONG)),
        HoodieSchemaField.of("payload", HoodieSchema.createBlob())
    ));

    // Required schema projects only `payload.reference.external_path`, mimicking
    // what Spark's nested-schema pruning produces.
    String requiredSchemaStr = "{ \"type\": \"record\", \"name\": \"test_record\", \"fields\": ["
        + "{ \"name\": \"payload\", \"type\": { \"type\": \"record\", \"name\": \"payload\", \"fields\": ["
        + "  { \"name\": \"reference\", \"type\": [\"null\", { \"type\": \"record\", \"name\": \"reference\", \"fields\": ["
        + "    { \"name\": \"external_path\", \"type\": \"string\" }"
        + "  ]}], \"default\": null }"
        + "]}}"
        + "]}";

    HoodieSchema requiredSchema = HoodieSchema.parse(requiredSchemaStr);
    HoodieSchema pruned = HoodieSchemaUtils.pruneDataSchema(dataSchema, requiredSchema, Collections.emptySet());

    Option<HoodieSchemaField> prunedPayload = pruned.getField("payload");
    assertTrue(prunedPayload.isPresent());
    // BLOB's logical-type invariant forbids partial inner layouts, so the pruner
    // must return the full BLOB schema untouched.
    assertEquals(HoodieSchemaType.BLOB, prunedPayload.get().schema().getType());
    assertInstanceOf(HoodieSchema.Blob.class, prunedPayload.get().schema());
  }

  @Test
  void testPruningPreservesMultiBranchUnion() {
    // A field typed ["null", "string", "int"] reaches the pruner as a union even after the null branch
    // is stripped. A union branch is picked by type, so there is nothing to narrow: the pruner must pass
    // the data schema through rather than reject it (#19825).
    HoodieSchema unionSchema = HoodieSchema.createUnion(
        HoodieSchema.create(HoodieSchemaType.NULL),
        HoodieSchema.create(HoodieSchemaType.STRING),
        HoodieSchema.create(HoodieSchemaType.INT));
    HoodieSchema dataSchema = HoodieSchema.createRecord("test_record", null, null, Arrays.asList(
        HoodieSchemaField.of("id", HoodieSchema.create(HoodieSchemaType.LONG)),
        HoodieSchemaField.of("choice", unionSchema)
    ));
    HoodieSchema requiredSchema = HoodieSchema.createRecord("test_record", null, null, Collections.singletonList(
        HoodieSchemaField.of("choice", unionSchema)
    ));

    HoodieSchema pruned = HoodieSchemaUtils.pruneDataSchema(dataSchema, requiredSchema, Collections.emptySet());

    assertEquals(1, pruned.getFields().size());
    assertEquals(unionSchema, pruned.getFields().get(0).schema());
  }

  @Test
  void testPruningPreservesRecordWhenRequiredIsMemberUnion() {
    // HoodieSparkSchemaConverters reads a struct of nullable member0..memberN fields back as a union, so
    // the Spark-side required schema can be a union where the data schema still holds the record it was
    // written from. The pruner must pass the record through instead of rejecting the mismatch (#19825).
    HoodieSchema memberRecord = HoodieSchema.createRecord("choice", null, null, Arrays.asList(
        HoodieSchemaField.of("member0", HoodieSchema.createNullable(HoodieSchemaType.STRING), null, null),
        HoodieSchemaField.of("member1", HoodieSchema.createNullable(HoodieSchemaType.INT), null, null)
    ));
    HoodieSchema dataSchema = HoodieSchema.createRecord("test_record", null, null, Collections.singletonList(
        HoodieSchemaField.of("choice", memberRecord)
    ));
    HoodieSchema requiredSchema = HoodieSchema.createRecord("test_record", null, null, Collections.singletonList(
        HoodieSchemaField.of("choice", HoodieSchema.createUnion(
            HoodieSchema.create(HoodieSchemaType.STRING),
            HoodieSchema.create(HoodieSchemaType.INT)))
    ));

    HoodieSchema pruned = HoodieSchemaUtils.pruneDataSchema(dataSchema, requiredSchema, Collections.emptySet());

    assertEquals(memberRecord, pruned.getFields().get(0).schema());
  }

  @Test
  void testPruningPreservesMultiBranchUnionWhenRequiredIsOneMember() {
    // Spark's nested schema pruning can cut the member0..memberN struct a union is read as down to a
    // single member, and HoodieSparkSchemaConverters converts that one-member struct back to a union
    // over the member's own type. The required schema then presents as a record, array or map while the
    // data schema still holds the whole union, which used to be rejected as a type mismatch (#19825).
    HoodieSchema branchRecord = HoodieSchema.createRecord("branch_record", null, null, Arrays.asList(
        HoodieSchemaField.of("x", HoodieSchema.create(HoodieSchemaType.STRING), null, null),
        HoodieSchemaField.of("y", HoodieSchema.create(HoodieSchemaType.STRING), null, null)
    ));
    HoodieSchema prunedBranchRecord = HoodieSchema.createRecord("branch_record", null, null, Collections.singletonList(
        HoodieSchemaField.of("x", HoodieSchema.create(HoodieSchemaType.STRING), null, null)
    ));
    HoodieSchema branchArray = HoodieSchema.createArray(HoodieSchema.create(HoodieSchemaType.STRING));
    HoodieSchema branchMap = HoodieSchema.createMap(HoodieSchema.create(HoodieSchemaType.STRING));

    for (Pair<HoodieSchema, HoodieSchema> branchAndRequired : Arrays.asList(
        Pair.of(branchRecord, prunedBranchRecord), Pair.of(branchArray, branchArray), Pair.of(branchMap, branchMap))) {
      HoodieSchema dataUnion = HoodieSchema.createUnion(
          HoodieSchema.create(HoodieSchemaType.NULL),
          HoodieSchema.create(HoodieSchemaType.INT),
          branchAndRequired.getLeft());
      HoodieSchema dataSchema = HoodieSchema.createRecord("test_record", null, null, Collections.singletonList(
          HoodieSchemaField.of("choice", dataUnion, null, null)
      ));
      HoodieSchema requiredSchema = HoodieSchema.createRecord("test_record", null, null, Collections.singletonList(
          HoodieSchemaField.of("choice", HoodieSchema.createNullable(branchAndRequired.getRight()), null, null)
      ));

      HoodieSchema pruned = HoodieSchemaUtils.pruneDataSchema(dataSchema, requiredSchema, Collections.emptySet());

      assertEquals(dataUnion, pruned.getFields().get(0).schema());
    }
  }

  @Test
  void testPruningPreserveNullable() {
    String dataSchemaStr = "{"
        + "\"type\": \"record\","
        + "\"name\": \"Container\","
        + "\"fields\": ["
        + "  {"
        + "    \"name\": \"foo\","
        + "    \"type\": [\"null\", {"
        + "      \"type\": \"record\","
        + "      \"name\": \"Foo\","
        + "      \"fields\": ["
        + "        {\"name\": \"field1\", \"type\": \"string\"},"
        + "        {\"name\": \"field2\", \"type\": \"int\"}"
        + "      ]"
        + "    }],"
        + "    \"default\": null"
        + "  }"
        + "]"
        + "}";

    String requiredFooStr = "{"
        + "\"type\": \"record\","
        + "\"name\": \"Foo\","
        + "\"fields\": ["
        + "  {\"name\": \"field1\", \"type\": \"string\"}"
        + "]"
        + "}";

    HoodieSchema dataSchema = HoodieSchema.parse(dataSchemaStr);
    HoodieSchema requiredSchema = HoodieSchema.parse(requiredFooStr);

    HoodieSchema fooFieldSchema = dataSchema.getField("foo").get().schema();
    HoodieSchema pruned = HoodieSchemaUtils.pruneDataSchema(fooFieldSchema, requiredSchema, Collections.emptySet());

    assertEquals(HoodieSchemaType.UNION, pruned.getType());

    HoodieSchema prunedRecord = pruned.getTypes().stream()
        .filter(s -> s.getType() == HoodieSchemaType.RECORD)
        .collect(Collectors.toList()).get(0);
    assertTrue(prunedRecord.getField("field1").isPresent());
    assertTrue(prunedRecord.getField("field2").isEmpty());
  }

  @Test
  void testArrayElementPruning() {
    String dataSchemaStr = "{ \"type\": \"array\", \"items\": { \"type\": \"record\", \"name\": \"Item\", \"fields\": ["
        + "{\"name\": \"a\", \"type\": \"int\"}, {\"name\": \"b\", \"type\": \"string\"}"
        + "]}}";

    String requiredSchemaStr = "{ \"type\": \"array\", \"items\": { \"type\": \"record\", \"name\": \"Item\", \"fields\": ["
        + "{\"name\": \"b\", \"type\": \"string\"}"
        + "]}}";

    HoodieSchema dataSchema = HoodieSchema.parse(dataSchemaStr);
    HoodieSchema requiredSchema = HoodieSchema.parse(requiredSchemaStr);

    HoodieSchema pruned = HoodieSchemaUtils.pruneDataSchema(dataSchema, requiredSchema, Collections.emptySet());
    HoodieSchema itemSchema = pruned.getElementType();

    assertEquals(1, itemSchema.getFields().size());
    assertEquals("b", itemSchema.getFields().get(0).name());
  }

  @Test
  void testMapValuePruning() {
    String dataSchemaStr = "{ \"type\": \"map\", \"values\": { \"type\": \"record\", \"name\": \"Entry\", \"fields\": ["
        + "{\"name\": \"x\", \"type\": \"int\"}, {\"name\": \"y\", \"type\": \"string\"}"
        + "]}}";

    String requiredSchemaStr = "{ \"type\": \"map\", \"values\": { \"type\": \"record\", \"name\": \"Entry\", \"fields\": ["
        + "{\"name\": \"y\", \"type\": \"string\"}"
        + "]}}";

    HoodieSchema dataSchema = HoodieSchema.parse(dataSchemaStr);
    HoodieSchema requiredSchema = HoodieSchema.parse(requiredSchemaStr);

    HoodieSchema pruned = HoodieSchemaUtils.pruneDataSchema(dataSchema, requiredSchema, Collections.emptySet());
    HoodieSchema valueSchema = pruned.getValueType();

    assertEquals(1, valueSchema.getFields().size());
    assertEquals("y", valueSchema.getFields().get(0).name());
  }

  @Test
  void testPruningExcludedFieldIsPreservedIfMissingInDataSchema() {
    String dataSchemaStr = "{ \"type\": \"record\", \"name\": \"Rec\", \"fields\": ["
        + "{\"name\": \"existing\", \"type\": \"int\"}"
        + "]}";

    String requiredSchemaStr = "{ \"type\": \"record\", \"name\": \"Rec\", \"fields\": ["
        + "{\"name\": \"existing\", \"type\": \"int\"},"
        + "{\"name\": \"missing\", \"type\": \"string\", \"default\": \"default\"}"
        + "]}";

    HoodieSchema dataSchema = HoodieSchema.parse(dataSchemaStr);
    HoodieSchema requiredSchema = HoodieSchema.parse(requiredSchemaStr);

    Set<String> mandatoryFields = Collections.singleton("missing");

    HoodieSchema pruned = HoodieSchemaUtils.pruneDataSchema(dataSchema, requiredSchema, mandatoryFields);

    assertEquals(2, pruned.getFields().size());
    assertTrue(pruned.getField("missing").isPresent());
    assertEquals(HoodieSchemaType.STRING, pruned.getField("missing").get().schema().getType());
  }

  @Test
  void testPruningMandatoryFieldsOnlyApplyToTopLevel() {
    String dataSchemaStr = "{ \"type\": \"record\", \"name\": \"Rec\", \"fields\": ["
        + "{\"name\": \"existing\", \"type\": \"int\"},"
        + "{\"name\": \"nestedRecord\", \"type\": {"
        + "  \"type\": \"record\", \"name\": \"NestedRec\", \"fields\": ["
        + "    {\"name\": \"nestedField\", \"type\": \"string\"}"
        + "  ]"
        + "}}"
        + "]}";

    String requiredSchemaStr = "{ \"type\": \"record\", \"name\": \"Rec\", \"fields\": ["
        + "{\"name\": \"existing\", \"type\": \"int\"},"
        + "{\"name\": \"topLevelMissing\", \"type\": \"string\", \"default\": \"default\"},"
        + "{\"name\": \"nestedRecord\", \"type\": {"
        + "  \"type\": \"record\", \"name\": \"NestedRec\", \"fields\": ["
        + "    {\"name\": \"nestedField\", \"type\": \"string\"},"
        + "    {\"name\": \"nestedMissing\", \"type\": \"int\", \"default\": 0}"
        + "  ]"
        + "}}"
        + "]}";

    HoodieSchema dataSchema = HoodieSchema.parse(dataSchemaStr);
    HoodieSchema requiredSchema = HoodieSchema.parse(requiredSchemaStr);

    // Both "topLevelMissing" and "nestedMissing" are in mandatory fields
    // but only "topLevelMissing" should be preserved since mandatory fields
    // only apply to top-level fields
    Set<String> mandatoryFields = new HashSet<>(Arrays.asList("topLevelMissing", "nestedMissing"));

    HoodieSchema pruned = HoodieSchemaUtils.pruneDataSchema(dataSchema, requiredSchema, mandatoryFields);

    // Should have 3 top-level fields: existing, topLevelMissing, nestedRecord
    assertEquals(3, pruned.getFields().size());

    // Top-level mandatory field should be preserved even though missing from data schema
    assertTrue(pruned.getField("topLevelMissing").isPresent());
    assertEquals(HoodieSchemaType.STRING, pruned.getField("topLevelMissing").get().schema().getType());

    // Nested record should exist
    assertTrue(pruned.getField("nestedRecord").isPresent());
    HoodieSchema nestedSchema = pruned.getField("nestedRecord").get().schema();

    // Nested record should only have 1 field (nestedField) - nestedMissing should NOT be preserved
    // because mandatory fields only apply to top-level
    assertEquals(1, nestedSchema.getFields().size());
    assertTrue(nestedSchema.getField("nestedField").isPresent());
    assertTrue(nestedSchema.getField("nestedMissing").isEmpty()); // This should be empty - not preserved
  }

  @Test
  public void testGenerateProjectionSchema() {
    HoodieSchema originalSchema = HoodieSchemaUtils.addMetadataFields(HoodieSchema.parse(EXAMPLE_SCHEMA));

    HoodieSchema schema1 = HoodieSchemaUtils.generateProjectionSchema(originalSchema, Arrays.asList("_row_key", "timestamp"));
    assertEquals(2, schema1.getFields().size());
    List<String> fieldNames1 = schema1.getFields().stream().map(HoodieSchemaField::name).collect(Collectors.toList());
    assertTrue(fieldNames1.contains("_row_key"));
    assertTrue(fieldNames1.contains("timestamp"));

    // Field names are matched case-insensitively; HiveHoodieReaderContext lowercases names before calling this.
    HoodieSchema schema2 = HoodieSchemaUtils.generateProjectionSchema(originalSchema, Arrays.asList("PII_COL"));
    assertEquals(1, schema2.getFields().size());
    assertEquals("pii_col", schema2.getFields().get(0).name());

    Throwable caughtException = assertThrows(HoodieException.class, () ->
        HoodieSchemaUtils.generateProjectionSchema(originalSchema, Arrays.asList("_row_key", "timestamp", "fake_field")));
    assertTrue(caughtException.getMessage().contains("Field fake_field not found in log schema. Query cannot proceed!"));
  }

  @Test
  public void testGenerateProjectionSchemaIgnoresDefaultLocale() {
    // Under tr-TR, String#toLowerCase() maps an upper-case I to dotless-i (U+0131), so a default-locale lowercase
    // on one side of the lookup and Locale.ROOT on the other (HiveHoodieReaderContext) cannot match for any name
    // that contains an upper-case I. Surefire reuses one JVM across the module's tests, so the finally block below
    // is what keeps the toggle from reaching any test that runs after this one.
    Locale saved = Locale.getDefault();
    Locale.setDefault(Locale.forLanguageTag("tr-TR"));
    try {
      HoodieSchema originalSchema = HoodieSchema.parse(EXAMPLE_SCHEMA);
      // Request upper-cased, schema lower-cased.
      HoodieSchema projected = HoodieSchemaUtils.generateProjectionSchema(originalSchema, Arrays.asList("PII_COL"));
      assertEquals(1, projected.getFields().size());
      assertEquals("pii_col", projected.getFields().get(0).name());

      // Schema upper-cased, request pre-lowercased with Locale.ROOT the way HiveHoodieReaderContext does it.
      HoodieSchema upperCaseSchema = HoodieSchema.parse("{\"type\": \"record\",\"name\": \"rec\",\"fields\": ["
          + "{\"name\": \"ID\", \"type\": \"string\"},{\"name\": \"value\", \"type\": \"int\"}]}");
      HoodieSchema projectedUpper = HoodieSchemaUtils.generateProjectionSchema(upperCaseSchema, Arrays.asList("id"));
      assertEquals(1, projectedUpper.getFields().size());
      assertEquals("ID", projectedUpper.getFields().get(0).name());
    } finally {
      Locale.setDefault(saved);
    }
  }

  @Test
  public void testGenerateProjectionSchemaWithPrebuiltFieldMap() {
    HoodieSchema originalSchema = HoodieSchema.parse("{\"type\": \"record\",\"name\": \"rec\",\"fields\": ["
            + "{\"name\": \"ID\", \"type\": \"string\"},"
            + "{\"name\": \"Name\", \"type\": \"string\"},"
            + "{\"name\": \"value\", \"type\": \"int\"}]}");

    Map<String, HoodieSchemaField> schemaFieldsMap = originalSchema.getFields().stream()
            .collect(Collectors.toMap(
                    field -> field.name().toLowerCase(Locale.ROOT),
                    field -> field));

    HoodieSchema projected = HoodieSchemaUtils.generateProjectionSchema(
            originalSchema,
            schemaFieldsMap,
            Arrays.asList("name", "ID"));

    assertEquals(2, projected.getFields().size());
    assertEquals("Name", projected.getFields().get(0).name());
    assertEquals("ID", projected.getFields().get(1).name());
  }

  @Test
  public void testAppendFieldsToSchemaDedupNested() {
    HoodieSchema fullSchema = HoodieSchema.parse("{\n"
        + "  \"type\": \"record\",\n"
        + "  \"namespace\": \"example.schema\",\n"
        + "  \"name\": \"source\",\n"
        + "  \"fields\": [\n"
        + "    {\n"
        + "      \"name\": \"number\",\n"
        + "      \"type\": [\"null\", \"int\"]\n"
        + "    },\n"
        + "    {\n"
        + "      \"name\": \"nested_record\",\n"
        + "      \"type\": {\n"
        + "        \"name\": \"nested\",\n"
        + "        \"type\": \"record\",\n"
        + "        \"fields\": [\n"
        + "          {\n"
        + "            \"name\": \"string\",\n"
        + "            \"type\": [\"null\", \"string\"]\n"
        + "          },\n"
        + "          {\n"
        + "            \"name\": \"long\",\n"
        + "            \"type\": [\"null\", \"long\"]\n"
        + "          }\n"
        + "        ]\n"
        + "      }\n"
        + "    },\n"
        + "    {\n"
        + "      \"name\": \"other\",\n"
        + "      \"type\": [\"null\", \"int\"]\n"
        + "    }\n"
        + "  ]\n"
        + "}\n");

    HoodieSchema missingFieldSchema = HoodieSchema.parse("{\n"
        + "  \"type\": \"record\",\n"
        + "  \"namespace\": \"example.schema\",\n"
        + "  \"name\": \"source\",\n"
        + "  \"fields\": [\n"
        + "    {\n"
        + "      \"name\": \"number\",\n"
        + "      \"type\": [\"null\", \"int\"]\n"
        + "    },\n"
        + "    {\n"
        + "      \"name\": \"nested_record\",\n"
        + "      \"type\": {\n"
        + "        \"name\": \"nested\",\n"
        + "        \"type\": \"record\",\n"
        + "        \"fields\": [\n"
        + "          {\n"
        + "            \"name\": \"string\",\n"
        + "            \"type\": [\"null\", \"string\"]\n"
        + "          }\n"
        + "        ]\n"
        + "      }\n"
        + "    },\n"
        + "    {\n"
        + "      \"name\": \"other\",\n"
        + "      \"type\": [\"null\", \"int\"]\n"
        + "    }\n"
        + "  ]\n"
        + "}\n");

    Option<HoodieSchemaField> missingField = HoodieSchemaUtils.findNestedField(fullSchema, "nested_record.long");
    assertTrue(missingField.isPresent());
    HoodieSchema actual = HoodieSchemaUtils.appendFieldsToSchemaDedupNested(missingFieldSchema, Collections.singletonList(missingField.get()));
    assertEquals(fullSchema, actual);
  }

  @Test
  public void testFindNestedFieldThroughMultiBranchUnion() {
    // A field typed ["null", "string", "int"] has no record to descend into and used to recurse forever (#19825)
    HoodieSchema schema = HoodieSchema.createRecord("record", null, null, false,
        Collections.singletonList(
            HoodieSchemaField.of("u", HoodieSchema.createUnion(
                HoodieSchema.create(HoodieSchemaType.NULL),
                HoodieSchema.create(HoodieSchemaType.STRING),
                HoodieSchema.create(HoodieSchemaType.INT)), null, null)
        ));
    assertTrue(HoodieSchemaUtils.findNestedField(schema, "u").isPresent());
    assertFalse(HoodieSchemaUtils.findNestedField(schema, "u.x").isPresent());
  }

  @Test
  public void testCreateNewSchemaFromFieldsWithReference_NullSchema() {
    // This test should throw an IllegalArgumentException
    assertThrows(IllegalArgumentException.class, () -> HoodieSchemaUtils.createNewSchemaFromFieldsWithReference(null, Collections.emptyList()));
  }

  @Test
  public void testCreateNewSchemaFromFieldsWithReference_NullObjectProps() {
    // Create a schema without any object properties
    String schemaStr = "{ \"type\": \"record\", \"name\": \"TestRecord\", \"fields\": [] }";
    HoodieSchema schema = HoodieSchema.parse(schemaStr);

    // Ensure getObjectProps returns null by mocking or creating a schema without props
    HoodieSchema newSchema = HoodieSchemaUtils.createNewSchemaFromFieldsWithReference(schema, Collections.emptyList());

    // Validate the new schema
    assertEquals("TestRecord", newSchema.getName());
    assertEquals(0, newSchema.getFields().size());
  }

  @Test
  public void testCreateNewSchemaFromFieldsWithReference_WithObjectProps() {
    // Create a schema with object properties
    String schemaStr = "{ \"type\": \"record\", \"name\": \"TestRecord\", \"fields\": [], \"prop1\": \"value1\" }";
    HoodieSchema schema = HoodieSchema.parse(schemaStr);

    // Add an object property to the schema
    schema.addProp("prop1", "value1");

    // Create new fields to add
    HoodieSchemaField newField = HoodieSchemaField.of("newField", HoodieSchema.create(HoodieSchemaType.STRING), null, null);
    HoodieSchema newSchema = HoodieSchemaUtils.createNewSchemaFromFieldsWithReference(schema, Collections.singletonList(newField));

    // Validate the new schema
    assertEquals("TestRecord", newSchema.getName());
    assertEquals(1, newSchema.getFields().size());
    assertEquals("value1", newSchema.getProp("prop1"));
    assertEquals("newField", newSchema.getFields().get(0).name());
  }

  static Stream<Arguments> getExpectedSchemaForFields() {
    // Projection of two nested fields. secondLevelField is entirely projected since both its fields are included
    List<String> fields1 = Arrays.asList("nested_field.secondLevelField.firstname", "nested_field.secondLevelField.lastname");
    // Expected schema - top level field and one nested field
    String expectedSchema1 =
        "{\n"
            + "  \"type\": \"record\",\n"
            + "  \"name\": \"MyClass\",\n"
            + "  \"doc\": \"\",\n"
            + "  \"namespace\": \"com.acme.avro\",\n"
            + "  \"fields\": [\n"
            + "    { \"name\": \"nested_field\", \"type\": [\"null\", {\n"
            + "      \"type\": \"record\",\n"
            + "      \"name\": \"TestRecordAvroTypes\",\n"
            + "      \"fields\": [\n"
            + "        { \"name\": \"secondLevelField\", \"type\": [\"null\", {\n"
            + "          \"type\": \"record\",\n"
            + "          \"name\": \"secondLevelField\",\n"
            + "          \"fields\": [\n"
            + "            { \"name\": \"firstname\", \"type\": [\"null\", \"string\"], \"default\": null },\n"
            + "            { \"name\": \"lastname\", \"type\": [\"null\", \"string\"], \"default\": null }\n"
            + "          ]\n"
            + "        }], \"default\": null }\n"
            + "      ]\n"
            + "    }], \"default\": null }\n"
            + "  ]\n"
            + "}";

    // Projection of first level nested field and top level field which contains the nested field
    // Also include the nested field twice
    // Expected schema - top level field
    List<String> fields2 = Arrays.asList("nested_field.secondLevelField.lastname", "nested_field",
        "nested_field.secondLevelField.lastname");
    String expectedSchema2 =
        "{\n"
            + "  \"type\": \"record\",\n"
            + "  \"name\": \"MyClass\",\n"
            + "  \"doc\": \"\",\n"
            + "  \"namespace\": \"com.acme.avro\",\n"
            + "  \"fields\": [\n"
            + "    { \"name\": \"nested_field\", \"type\": [\"null\", " + SCHEMA_WITH_AVRO_TYPES_STR + "], \"default\": null }\n"
            + "  ]\n"
            + "}";

    // Projection of non overlapping nested field and top level field with nested fields
    // Expected schema - top level field and one nested field
    List<String> fields3 = Arrays.asList("student.lastname", "nested_field");
    String expectedSchema3 =
        "{\n"
            + "  \"type\": \"record\",\n"
            + "  \"name\": \"MyClass\",\n"
            + "  \"doc\": \"\",\n"
            + "  \"namespace\": \"com.acme.avro\",\n"
            + "  \"fields\": [\n"
            + "    { \"name\": \"nested_field\", \"type\": [\"null\", " + SCHEMA_WITH_AVRO_TYPES_STR + "], \"default\": null },\n"
            + "    { \"name\": \"student\", \"type\": {\n"
            + "      \"type\": \"record\",\n"
            + "      \"name\": \"student\",\n"
            + "      \"fields\": [\n"
            + "        { \"name\": \"lastname\", \"type\": [\"null\", \"string\"], \"default\": null }\n"
            + "      ]\n"
            + "    }}\n"
            + "  ]\n"
            + "}";

    // Projection of two nested fields
    // Expected schema - two nested fields
    List<String> fields4 = Arrays.asList("student.lastname", "nested_field.secondLevelField.lastname");
    String expectedSchema4 =
        "{\n"
            + "  \"type\": \"record\",\n"
            + "  \"name\": \"MyClass\",\n"
            + "  \"doc\": \"\",\n"
            + "  \"namespace\": \"com.acme.avro\",\n"
            + "  \"fields\": [\n"
            + "    { \"name\": \"nested_field\", \"type\": [\"null\", {\n"
            + "      \"type\": \"record\",\n"
            + "      \"name\": \"TestRecordAvroTypes\",\n"
            + "      \"fields\": [\n"
            + "        { \"name\": \"secondLevelField\", \"type\": [\"null\", {\n"
            + "          \"type\": \"record\",\n"
            + "          \"name\": \"secondLevelField\",\n"
            + "          \"fields\": [\n"
            + "            { \"name\": \"lastname\", \"type\": [\"null\", \"string\"], \"default\": null }\n"
            + "          ]\n"
            + "        }], \"default\": null }\n"
            + "      ]\n"
            + "    }], \"default\": null },\n"
            + "    { \"name\": \"student\", \"type\": {\n"
            + "      \"type\": \"record\",\n"
            + "      \"name\": \"student\",\n"
            + "      \"namespace\": \"com.acme.avro\","
            + "      \"fields\": [\n"
            + "        { \"name\": \"lastname\", \"type\": [\"null\", \"string\"], \"default\": null }\n"
            + "      ]\n"
            + "    }}\n"
            + "  ]\n"
            + "}";

    // Projection of top level field and nested field column
    List<String> fields5 = Arrays.asList("firstname", "nested_field.secondLevelField.lastname", "nested_field.longField");
    // Expected schema - top level field and one nested field
    String expectedSchema5 =
        "{\n"
            + "  \"type\": \"record\",\n"
            + "  \"name\": \"MyClass\",\n"
            + "  \"doc\": \"\",\n"
            + "  \"namespace\": \"com.acme.avro\",\n"
            + "  \"fields\": [\n"
            + "    { \"name\": \"firstname\", \"type\": \"string\" },\n"
            + "    { \"name\": \"nested_field\", \"type\": [\"null\", {\n"
            + "      \"type\": \"record\",\n"
            + "      \"name\": \"TestRecordAvroTypes\",\n"
            + "      \"fields\": [\n"
            + "        { \"name\": \"longField\", \"type\": \"long\" },\n"
            + "        { \"name\": \"secondLevelField\", \"type\": [\"null\", {\n"
            + "          \"type\": \"record\",\n"
            + "          \"name\": \"secondLevelField\",\n"
            + "          \"fields\": [\n"
            + "            { \"name\": \"lastname\", \"type\": [\"null\", \"string\"], \"default\": null }\n"
            + "          ]\n"
            + "        }], \"default\": null }\n"
            + "      ]\n"
            + "    }], \"default\": null }\n"
            + "  ]\n"
            + "}";

    return Stream.of(
        Arguments.of(fields1, expectedSchema1),
        Arguments.of(fields2, expectedSchema2),
        Arguments.of(fields3, expectedSchema3),
        Arguments.of(fields4, expectedSchema4),
        Arguments.of(fields5, expectedSchema5));
  }

  @ParameterizedTest
  @MethodSource("getExpectedSchemaForFields")
  void testProjectSchemaWithNullableAndNestedFields(List<String> projectedFields, String expectedSchemaStr) {
    HoodieSchema expectedSchema = HoodieSchema.parse(expectedSchemaStr);
    HoodieSchema projectedSchema = HoodieSchemaUtils.projectSchema(SCHEMA_WITH_NESTED_FIELD_LARGE, projectedFields);
    assertEquals(expectedSchema, projectedSchema);
    assertTrue(HoodieSchemaCompatibility.isSchemaCompatible(projectedSchema, expectedSchema, false));
  }

  @Test
  void testHasDecimalField() {
    assertTrue(HoodieSchemaUtils.hasDecimalField(HoodieSchema.parse(SCHEMA_WITH_DECIMAL_FIELD)));
    assertFalse(HoodieSchemaUtils.hasDecimalField(HoodieSchema.parse(EVOLVED_SCHEMA)));
    assertFalse(HoodieSchemaUtils.hasDecimalField(HoodieSchema.parse(SCHEMA_WITH_NON_NULLABLE_FIELD)));
    assertTrue(HoodieSchemaUtils.hasDecimalField(HoodieTestDataGenerator.HOODIE_SCHEMA));
    assertTrue(HoodieSchemaUtils.hasDecimalField(HoodieTestDataGenerator.HOODIE_TRIP_ENCODED_DECIMAL_SCHEMA));
    HoodieSchema recordWithMapAndArray = HoodieSchema.createRecord("recordWithMapAndArray", null, null, false,
        Arrays.asList(
            HoodieSchemaField.of("mapfield", HoodieSchema.createMap(HoodieSchema.create(HoodieSchemaType.INT)), null, null),
            HoodieSchemaField.of("arrayfield", HoodieSchema.createArray(HoodieSchema.create(HoodieSchemaType.INT)), null, null)
        ));
    assertFalse(HoodieSchemaUtils.hasDecimalField(recordWithMapAndArray));
    HoodieSchema recordWithDecMapAndArray = HoodieSchema.createRecord("recordWithDecMapAndArray", null, null, false,
        Arrays.asList(
            HoodieSchemaField.of("mapfield", HoodieSchema.createMap(HoodieSchema.createDecimal(10, 6)), null, null),
            HoodieSchemaField.of("arrayfield", HoodieSchema.createArray(HoodieSchema.create(HoodieSchemaType.INT)), null, null)
        ));
    assertTrue(HoodieSchemaUtils.hasDecimalField(recordWithDecMapAndArray));
    HoodieSchema recordWithMapAndDecArray = HoodieSchema.createRecord("recordWithMapAndDecArray", null, null, false,
        Arrays.asList(
            HoodieSchemaField.of("mapfield", HoodieSchema.createMap(HoodieSchema.create(HoodieSchemaType.INT)), null, null),
            HoodieSchemaField.of("arrayfield", HoodieSchema.createArray(HoodieSchema.createDecimal(10, 6)), null, null)
        ));
    assertTrue(HoodieSchemaUtils.hasDecimalField(recordWithMapAndDecArray));
    // Unions with two or more non-null branches used to recurse forever (#19825)
    HoodieSchema recordWithMultiBranchUnions = HoodieSchema.createRecord("recordWithMultiBranchUnions", null, null, false,
        Arrays.asList(
            HoodieSchemaField.of("nullableStringOrInt", HoodieSchema.createUnion(
                HoodieSchema.create(HoodieSchemaType.NULL),
                HoodieSchema.create(HoodieSchemaType.STRING),
                HoodieSchema.create(HoodieSchemaType.INT)), null, null),
            HoodieSchemaField.of("stringOrInt", HoodieSchema.createUnion(
                HoodieSchema.create(HoodieSchemaType.STRING),
                HoodieSchema.create(HoodieSchemaType.INT)), null, null)
        ));
    assertFalse(HoodieSchemaUtils.hasDecimalField(recordWithMultiBranchUnions));
    HoodieSchema recordWithDecimalInMultiBranchUnion = HoodieSchema.createRecord("recordWithDecimalInMultiBranchUnion", null, null, false,
        Collections.singletonList(
            HoodieSchemaField.of("nullableStringOrDecimal", HoodieSchema.createUnion(
                HoodieSchema.create(HoodieSchemaType.NULL),
                HoodieSchema.create(HoodieSchemaType.STRING),
                HoodieSchema.createDecimal(10, 6)), null, null)
        ));
    assertTrue(HoodieSchemaUtils.hasDecimalField(recordWithDecimalInMultiBranchUnion));
  }

  @Test
  void testResolveUnionSchemaWithNonUnionSchema() {
    // Non-union schemas should be returned as-is
    HoodieSchema stringSchema = HoodieSchema.create(HoodieSchemaType.STRING);
    HoodieSchema result = HoodieSchemaUtils.resolveUnionSchema(stringSchema, "any");

    assertSame(stringSchema, result);
  }

  @Test
  void testResolveUnionSchemaWithSimpleNullableUnion() {
    // Simple nullable union: ["null", "string"] should return the non-null type efficiently
    HoodieSchema nullableString = HoodieSchema.createNullable(HoodieSchema.create(HoodieSchemaType.STRING));
    HoodieSchema result = HoodieSchemaUtils.resolveUnionSchema(nullableString, "string");

    assertEquals(HoodieSchemaType.STRING, result.getType());
  }

  @Test
  void testResolveUnionSchemaWithSimpleNullableRecord() {
    // Test with nullable record type
    HoodieSchema personSchema = HoodieSchema.createRecord(
        "Person",
        null,
        null,
        Collections.singletonList(
            HoodieSchemaField.of("name", HoodieSchema.create(HoodieSchemaType.STRING))
        )
    );

    HoodieSchema nullablePerson = HoodieSchema.createNullable(personSchema);
    HoodieSchema result = HoodieSchemaUtils.resolveUnionSchema(nullablePerson, "Person");

    assertEquals(HoodieSchemaType.RECORD, result.getType());
    assertEquals("Person", result.getName());
    assertFalse(result.isNullable());
  }

  @Test
  void testResolveUnionSchemaWithComplexUnionMatchingFullName() {
    // Complex union with 3+ types, matching by fullName
    String unionSchemaJson = "{"
        + "\"type\":\"record\","
        + "\"name\":\"Container\","
        + "\"fields\":[{"
        + "  \"name\":\"data\","
        + "  \"type\":[\"null\","
        + "    {\"type\":\"record\",\"name\":\"PersonRecord\",\"fields\":[{\"name\":\"name\",\"type\":\"string\"}]},"
        + "    {\"type\":\"record\",\"name\":\"CompanyRecord\",\"fields\":[{\"name\":\"companyName\",\"type\":\"string\"}]}"
        + "  ]"
        + "}]}";

    HoodieSchema containerSchema = HoodieSchema.parse(unionSchemaJson);
    HoodieSchema dataFieldSchema = containerSchema.getField("data").get().schema();

    // Resolve to PersonRecord
    HoodieSchema personResult = HoodieSchemaUtils.resolveUnionSchema(dataFieldSchema, "PersonRecord");
    assertEquals(HoodieSchemaType.RECORD, personResult.getType());
    assertEquals("PersonRecord", personResult.getName());
    assertFalse(personResult.isNullable());
    assertTrue(personResult.getField("name").isPresent());

    // Resolve to CompanyRecord
    HoodieSchema companyResult = HoodieSchemaUtils.resolveUnionSchema(dataFieldSchema, "CompanyRecord");
    assertEquals(HoodieSchemaType.RECORD, companyResult.getType());
    assertEquals("CompanyRecord", companyResult.getName());
    assertFalse(companyResult.isNullable());
    assertTrue(companyResult.getField("companyName").isPresent());
  }

  @Test
  void testResolveUnionSchemaWithNonNullableTwoTypeUnion() {
    // Union of two non-nullable types should use the complex resolution path
    String unionSchemaJson = "{"
        + "\"type\":\"record\","
        + "\"name\":\"Container\","
        + "\"fields\":[{"
        + "  \"name\":\"data\","
        + "  \"type\":["
        + "    {\"type\":\"record\",\"name\":\"TypeA\",\"fields\":[{\"name\":\"fieldA\",\"type\":\"string\"}]},"
        + "    {\"type\":\"record\",\"name\":\"TypeB\",\"fields\":[{\"name\":\"fieldB\",\"type\":\"int\"}]}"
        + "  ]"
        + "}]}";

    HoodieSchema containerSchema = HoodieSchema.parse(unionSchemaJson);
    HoodieSchema dataFieldSchema = containerSchema.getField("data").get().schema();

    // Resolve to TypeA
    HoodieSchema typeAResult = HoodieSchemaUtils.resolveUnionSchema(dataFieldSchema, "TypeA");
    assertEquals(HoodieSchemaType.RECORD, typeAResult.getType());
    assertEquals("TypeA", typeAResult.getName());
    assertFalse(typeAResult.isNullable());

    // Resolve to TypeB
    HoodieSchema typeBResult = HoodieSchemaUtils.resolveUnionSchema(dataFieldSchema, "TypeB");
    assertEquals(HoodieSchemaType.RECORD, typeBResult.getType());
    assertEquals("TypeB", typeBResult.getName());
    assertFalse(typeAResult.isNullable());
  }

  @Test
  void testResolveUnionSchemaThrowsExceptionWhenNoMatch() {
    // Complex union where the requested fullName doesn't match any type
    String unionSchemaJson = "{"
        + "\"type\":\"record\","
        + "\"name\":\"Container\","
        + "\"fields\":[{"
        + "  \"name\":\"data\","
        + "  \"type\":[\"null\","
        + "    {\"type\":\"record\",\"name\":\"PersonRecord\",\"fields\":[{\"name\":\"name\",\"type\":\"string\"}]},"
        + "    {\"type\":\"record\",\"name\":\"CompanyRecord\",\"fields\":[{\"name\":\"companyName\",\"type\":\"string\"}]}"
        + "  ]"
        + "}]}";

    HoodieSchema containerSchema = HoodieSchema.parse(unionSchemaJson);
    HoodieSchema dataFieldSchema = containerSchema.getField("data").get().schema();

    // Try to resolve to a type that doesn't exist in the union
    HoodieSchemaException exception = assertThrows(
        HoodieSchemaException.class,
        () -> HoodieSchemaUtils.resolveUnionSchema(dataFieldSchema, "AnimalRecord")
    );

    assertTrue(exception.getMessage().contains("Unsupported UNION type"));
    assertTrue(exception.getMessage().contains("Only UNION of a null type and a non-null type is supported"));
  }

  @Test
  void testResolveUnionSchemaWithNamespacedRecords() {
    // Test with fully qualified names (with namespace)
    String unionSchemaJson = "{"
        + "\"type\":\"record\","
        + "\"name\":\"Container\","
        + "\"namespace\":\"com.example\","
        + "\"fields\":[{"
        + "  \"name\":\"data\","
        + "  \"type\":[\"null\","
        + "    {\"type\":\"record\",\"name\":\"Person\",\"namespace\":\"com.example.model\",\"fields\":[{\"name\":\"name\",\"type\":\"string\"}]},"
        + "    {\"type\":\"record\",\"name\":\"Company\",\"namespace\":\"com.example.model\",\"fields\":[{\"name\":\"name\",\"type\":\"string\"}]}"
        + "  ]"
        + "}]}";

    HoodieSchema containerSchema = HoodieSchema.parse(unionSchemaJson);
    HoodieSchema dataFieldSchema = containerSchema.getField("data").get().schema();

    // Resolve using fully qualified name
    HoodieSchema personResult = HoodieSchemaUtils.resolveUnionSchema(dataFieldSchema, "com.example.model.Person");
    assertEquals(HoodieSchemaType.RECORD, personResult.getType());
    assertEquals("Person", personResult.getName());
    assertFalse(personResult.isNullable());
    assertEquals("com.example.model", personResult.getNamespace().get());

    // Resolve Company
    HoodieSchema companyResult = HoodieSchemaUtils.resolveUnionSchema(dataFieldSchema, "com.example.model.Company");
    assertEquals(HoodieSchemaType.RECORD, companyResult.getType());
    assertEquals("Company", companyResult.getName());
    assertFalse(companyResult.isNullable());
  }

  @Test
  void testResolveUnionSchemaWithPrimitiveTypes() {
    // Test union containing primitive types (although less common)
    // Union of null and string, but passed through the full name matching path
    HoodieSchema nullableString = HoodieSchema.createNullable(HoodieSchema.create(HoodieSchemaType.STRING));

    // For simple 2-element nullable union, should use fast path
    HoodieSchema result = HoodieSchemaUtils.resolveUnionSchema(nullableString, "string");
    assertEquals(HoodieSchemaType.STRING, result.getType());
  }

  @Test
  public void testToJavaDefaultValueNull() {
    // Field with no default value
    HoodieSchemaField field = HoodieSchemaField.of("testField", HoodieSchema.create(HoodieSchemaType.STRING));
    Object result = HoodieSchemaUtils.toJavaDefaultValue(field);
    assertNull(result);
  }

  @Test
  public void testToJavaDefaultValueNullValue() {
    // Field with explicit NULL default value
    HoodieSchemaField field = HoodieSchemaField.of("testField",
        HoodieSchema.createNullable(HoodieSchema.create(HoodieSchemaType.STRING)),
        null,
        HoodieSchema.NULL_VALUE);
    Object result = HoodieSchemaUtils.toJavaDefaultValue(field);
    assertNull(result);
  }

  @Test
  public void testToJavaDefaultValueString() {
    String defaultVal = "defaultString";
    HoodieSchemaField field = HoodieSchemaField.of("stringField",
        HoodieSchema.create(HoodieSchemaType.STRING),
        null,
        defaultVal);
    Object result = HoodieSchemaUtils.toJavaDefaultValue(field);
    assertEquals(defaultVal, result);
  }

  @Test
  public void testToJavaDefaultValueInt() {
    int defaultVal = 42;
    HoodieSchemaField field = HoodieSchemaField.of("intField",
        HoodieSchema.create(HoodieSchemaType.INT),
        null,
        defaultVal);
    Object result = HoodieSchemaUtils.toJavaDefaultValue(field);
    assertEquals(defaultVal, result);
  }

  @Test
  public void testToJavaDefaultValueLong() {
    long defaultVal = 12345L;
    HoodieSchemaField field = HoodieSchemaField.of("longField",
        HoodieSchema.create(HoodieSchemaType.LONG),
        null,
        defaultVal);
    Object result = HoodieSchemaUtils.toJavaDefaultValue(field);
    assertEquals(defaultVal, result);
  }

  @Test
  public void testToJavaDefaultValueFloat() {
    float defaultVal = 3.14f;
    HoodieSchemaField field = HoodieSchemaField.of("floatField",
        HoodieSchema.create(HoodieSchemaType.FLOAT),
        null,
        defaultVal);
    Object result = HoodieSchemaUtils.toJavaDefaultValue(field);
    assertEquals(defaultVal, result);
  }

  @Test
  public void testToJavaDefaultValueDouble() {
    double defaultVal = 2.718;
    HoodieSchemaField field = HoodieSchemaField.of("doubleField",
        HoodieSchema.create(HoodieSchemaType.DOUBLE),
        null,
        defaultVal);
    Object result = HoodieSchemaUtils.toJavaDefaultValue(field);
    assertEquals(defaultVal, result);
  }

  @Test
  public void testToJavaDefaultValueBoolean() {
    HoodieSchemaField field = HoodieSchemaField.of("boolField",
        HoodieSchema.create(HoodieSchemaType.BOOLEAN),
        null,
        true);
    Object result = HoodieSchemaUtils.toJavaDefaultValue(field);
    assertEquals(true, result);
  }

  @Test
  public void testToJavaDefaultValueBytes() {
    byte[] defaultBytes = new byte[]{1, 2, 3, 4};
    HoodieSchemaField field = HoodieSchemaField.of("bytesField",
        HoodieSchema.create(HoodieSchemaType.BYTES),
        null,
        defaultBytes);
    Object result = HoodieSchemaUtils.toJavaDefaultValue(field);
    assertArrayEquals(defaultBytes, (byte[]) result);
  }

  @Test
  public void testToJavaDefaultValueEnum() {
    HoodieSchema enumSchema = HoodieSchema.createEnum("Status", null, null, Arrays.asList("ACTIVE", "INACTIVE", "PENDING"));
    HoodieSchemaField field = HoodieSchemaField.of("statusField",
        enumSchema,
        null,
        "ACTIVE");
    Object result = HoodieSchemaUtils.toJavaDefaultValue(field);
    assertEquals("ACTIVE", result);
  }

  @Test
  public void testToJavaDefaultValueArray() {
    // Create array schema with int elements
    HoodieSchema arraySchema = HoodieSchema.createArray(HoodieSchema.create(HoodieSchemaType.INT));

    // Default value as a list
    List<Integer> defaultList = Arrays.asList(1, 2, 3);
    HoodieSchemaField field = HoodieSchemaField.of("arrayField",
        arraySchema,
        null,
        defaultList);

    Object result = HoodieSchemaUtils.toJavaDefaultValue(field);
    assertNotNull(result);
    assertInstanceOf(Collection.class, result);
    assertArrayEquals(defaultList.toArray(), ((Collection<?>) result).toArray());
  }

  @Test
  public void testToJavaDefaultValueMap() {
    // Create map schema with string values
    HoodieSchema mapSchema = HoodieSchema.createMap(HoodieSchema.create(HoodieSchemaType.STRING));

    // Default value as a map
    Map<String, String> defaultMap = new HashMap<>();
    defaultMap.put("key1", "value1");
    defaultMap.put("key2", "value2");

    HoodieSchemaField field = HoodieSchemaField.of("mapField",
        mapSchema,
        null,
        defaultMap);

    Object result = HoodieSchemaUtils.toJavaDefaultValue(field);
    assertNotNull(result);
    // GenericData should return a map
    assertInstanceOf(Map.class, result);
  }

  @Test
  public void testToJavaDefaultValueRecord() {
    // Create nested record schema
    HoodieSchema nestedRecordSchema = HoodieSchema.createRecord(
        "NestedRecord",
        null,
        null,
        Arrays.asList(
            HoodieSchemaField.of("field1", HoodieSchema.create(HoodieSchemaType.STRING), null, "default1"),
            HoodieSchemaField.of("field2", HoodieSchema.create(HoodieSchemaType.INT), null, 10)
        )
    );

    // Create a default record value
    Map<String, Object> defaultRecord = new HashMap<>();
    defaultRecord.put("field1", "default1");
    defaultRecord.put("field2", 10);

    HoodieSchemaField field = HoodieSchemaField.of("recordField",
        nestedRecordSchema,
        null,
        defaultRecord);

    Object result = HoodieSchemaUtils.toJavaDefaultValue(field);
    assertNotNull(result);
    // GenericData should return a GenericRecord
    assertInstanceOf(GenericRecord.class, result);
  }

  @Test
  public void testToJavaDefaultValueNullableField() {
    // Create nullable string field with default value
    // With a non-null defaultValue, the union type must be ["string", null]
    HoodieSchema nullableStringSchema = HoodieSchema.createUnion(
        HoodieSchema.create(HoodieSchemaType.STRING), HoodieSchema.create(HoodieSchemaType.NULL));
    HoodieSchemaField field = HoodieSchemaField.of("nullableField",
        nullableStringSchema,
        null,
        "defaultValue");

    Object result = HoodieSchemaUtils.toJavaDefaultValue(field);
    assertEquals("defaultValue", result);
  }

  @SuppressWarnings("DataFlowIssue")
  @Test
  public void testToJavaDefaultValueNullFieldArgument() {
    // Should throw IllegalArgumentException for null field
    assertThrows(IllegalArgumentException.class, () -> HoodieSchemaUtils.toJavaDefaultValue(null));
  }

  @Test
  public void testToJavaDefaultValueFixed() {
    // Create a fixed schema with size 4
    HoodieSchema fixedSchema = HoodieSchema.createFixed("FixedType", null, null, 4);
    byte[] defaultBytes = new byte[]{1, 2, 3, 4};
    HoodieSchemaField field = HoodieSchemaField.of("fixedField",
        fixedSchema,
        null,
        defaultBytes);
    Object result = HoodieSchemaUtils.toJavaDefaultValue(field);
    assertArrayEquals(defaultBytes, (byte[]) result);
  }

  @Test
  public void testToJavaDefaultValueDecimal() {
    // Create a decimal schema with precision 10 and scale 2
    HoodieSchema decimalSchema = HoodieSchema.createDecimal(10, 2);
    byte[] decimalBytes = BigInteger.valueOf(12345).toByteArray();
    HoodieSchemaField field = HoodieSchemaField.of("decimalField",
        decimalSchema,
        null,
        decimalBytes);
    Object result = HoodieSchemaUtils.toJavaDefaultValue(field);
    assertArrayEquals(decimalBytes, (byte[]) result);
  }

  @Test
  public void testToJavaDefaultValueTimeMillis() {
    // Create time-millis schema
    HoodieSchema timeSchema = HoodieSchema.createTimeMillis();
    // Time is stored as milliseconds since midnight
    int defaultTime = 43200000; // 12:00:00 in millis
    HoodieSchemaField field = HoodieSchemaField.of("timeField",
        timeSchema,
        null,
        defaultTime);
    Object result = HoodieSchemaUtils.toJavaDefaultValue(field);
    assertEquals(defaultTime, result);
  }

  @Test
  public void testToJavaDefaultValueTimeMicros() {
    // Create time-micros schema
    HoodieSchema timeSchema = HoodieSchema.createTimeMicros();
    // Time is stored as microseconds since midnight
    long defaultTime = 43200000000L; // 12:00:00 in micros
    HoodieSchemaField field = HoodieSchemaField.of("timeField",
        timeSchema,
        null,
        defaultTime);
    Object result = HoodieSchemaUtils.toJavaDefaultValue(field);
    assertEquals(defaultTime, result);
  }

  @Test
  public void testToJavaDefaultValueTimestampMillis() {
    // Create timestamp-millis schema
    HoodieSchema timestampSchema = HoodieSchema.createTimestampMillis();
    // Timestamp as milliseconds since epoch
    long defaultTimestamp = 1609459200000L; // 2021-01-01 00:00:00 UTC
    HoodieSchemaField field = HoodieSchemaField.of("timestampField",
        timestampSchema,
        null,
        defaultTimestamp);
    Object result = HoodieSchemaUtils.toJavaDefaultValue(field);
    assertEquals(defaultTimestamp, result);
  }

  @Test
  public void testToJavaDefaultValueTimestampMicros() {
    // Create timestamp-micros schema
    HoodieSchema timestampSchema = HoodieSchema.createTimestampMicros();
    // Timestamp as microseconds since epoch
    long defaultTimestamp = 1609459200000000L; // 2021-01-01 00:00:00 UTC in micros
    HoodieSchemaField field = HoodieSchemaField.of("timestampField",
        timestampSchema,
        null,
        defaultTimestamp);
    Object result = HoodieSchemaUtils.toJavaDefaultValue(field);
    assertEquals(defaultTimestamp, result);
  }

  @Test
  public void testToJavaDefaultValueDate() {
    // Create date schema
    HoodieSchema dateSchema = HoodieSchema.createDate();
    // Date is stored as days since epoch
    int defaultDate = 18628; // 2021-01-01
    HoodieSchemaField field = HoodieSchemaField.of("dateField",
        dateSchema,
        null,
        defaultDate);
    Object result = HoodieSchemaUtils.toJavaDefaultValue(field);
    assertEquals(defaultDate, result);
  }

  @Test
  public void testToJavaDefaultValueUUID() {
    // Create UUID schema
    HoodieSchema uuidSchema = HoodieSchema.createUUID();
    long seed = 123456L;
    Random random = new Random(seed);
    long mostSigBits = random.nextLong();
    long leastSigBits = random.nextLong();
    String defaultUuid = new UUID(mostSigBits, leastSigBits).toString();
    HoodieSchemaField field = HoodieSchemaField.of("uuidField",
        uuidSchema,
        null,
        defaultUuid);
    Object result = HoodieSchemaUtils.toJavaDefaultValue(field);
    assertEquals(defaultUuid, result);
  }

  @Test
  public void testToJavaDefaultValueLocalTimestampMillis() {
    // Create local-timestamp-millis schema
    HoodieSchema localTimestampSchema = HoodieSchema.createLocalTimestampMillis();
    long defaultTimestamp = 1609459200000L;
    HoodieSchemaField field = HoodieSchemaField.of("localTimestampField",
        localTimestampSchema,
        null,
        defaultTimestamp);
    Object result = HoodieSchemaUtils.toJavaDefaultValue(field);
    assertEquals(defaultTimestamp, result);
  }

  @Test
  public void testToJavaDefaultValueLocalTimestampMicros() {
    // Create local-timestamp-micros schema
    HoodieSchema localTimestampSchema = HoodieSchema.createLocalTimestampMicros();
    long defaultTimestamp = 1609459200000000L;
    HoodieSchemaField field = HoodieSchemaField.of("localTimestampField",
        localTimestampSchema,
        null,
        defaultTimestamp);
    Object result = HoodieSchemaUtils.toJavaDefaultValue(field);
    assertEquals(defaultTimestamp, result);
  }

  @Test
  void testLogicalTypesRetainedAfterPruneWithNestedRecords() {
    final String logicalTypeKey = "logicalType";
    final String customLogicalTypeRoot = "CustomLogicalTypeRoot";
    final String customLogicalTypeNested = "CustomLogicalTypeNested";

    // Create a nested record with logical type
    HoodieSchema nestedRecord = HoodieSchema.createRecord("nested_record", "nested doc", null,
        Arrays.asList(HoodieSchemaField.of("nested_col_0", HoodieSchema.create(HoodieSchemaType.INT)),
        HoodieSchemaField.of("nested_col_1", HoodieSchema.create(HoodieSchemaType.STRING))));
    nestedRecord.addProp(logicalTypeKey, customLogicalTypeNested);

    // Create root record with timestamp-micros, uuid and nested record containing the nested record all with its own logical type
    HoodieSchema dataSchema = HoodieSchema.createRecord("test", "test", null,
        Arrays.asList(HoodieSchemaField.of("col_0", HoodieSchema.createTimestampMicros()),
        HoodieSchemaField.of("nested", nestedRecord),
        HoodieSchemaField.of("col_1", HoodieSchema.createUUID())));
    dataSchema.addProp(logicalTypeKey, customLogicalTypeRoot);

    Set<String> mandatoryFields = new HashSet<>(Collections.singleton("op"));

    // Verify logical types are set on both root and nested records
    assertEquals(customLogicalTypeRoot, dataSchema.getProp(logicalTypeKey));
    Option<HoodieSchemaField> nestedFieldSchemaOpt = dataSchema.getField("nested");
    assertTrue(nestedFieldSchemaOpt.isPresent());
    assertEquals(customLogicalTypeNested, nestedFieldSchemaOpt.get().schema().getProp(logicalTypeKey));

    // Prune the schema
    HoodieSchema prunedSchema = HoodieSchemaUtils.pruneDataSchema(dataSchema, dataSchema, mandatoryFields);

    // Verify logical types are retained on both root and nested records after pruning
    assertEquals(customLogicalTypeRoot, prunedSchema.getProp(logicalTypeKey));
    Option<HoodieSchemaField> prunedNestedFieldOpt = prunedSchema.getField("nested");
    assertTrue(prunedNestedFieldOpt.isPresent());
    assertEquals(customLogicalTypeNested, prunedNestedFieldOpt.get().schema().getProp(logicalTypeKey));

    // Check that the fields that are not nested retain their logical types
    Option<HoodieSchemaField> prunedCol0FieldOpt = prunedSchema.getField("col_0");
    Option<HoodieSchemaField> prunedCol1FieldOpt = prunedSchema.getField("col_1");
    assertTrue(prunedCol0FieldOpt.isPresent());
    assertTrue(prunedCol1FieldOpt.isPresent());
    assertEquals("timestamp-micros", prunedCol0FieldOpt.get().schema().getProp(logicalTypeKey));
    assertEquals("uuid", prunedCol1FieldOpt.get().schema().getProp(logicalTypeKey));
  }

  @Test
  public void testGetNestedFieldWithArrayListElement() {
    // Create schema with array field
    HoodieSchema schema = HoodieSchema.createRecord(
        "TestRecord",
        null,
        null,
        Arrays.asList(
            HoodieSchemaField.of("id", HoodieSchema.create(HoodieSchemaType.STRING)),
            HoodieSchemaField.of("items", HoodieSchema.createArray(HoodieSchema.create(HoodieSchemaType.STRING)))
        )
    );

    // Test: items.list.element should resolve to STRING
    Option<Pair<String, HoodieSchemaField>> result = HoodieSchemaUtils.getNestedField(schema, "items.list.element");
    assertTrue(result.isPresent());
    assertEquals("items.list.element", result.get().getLeft());
    assertEquals("element", result.get().getRight().name());
    assertEquals(HoodieSchemaType.STRING, result.get().getRight().schema().getType());
  }

  @Test
  public void testGetNestedFieldWithArrayListElementAndNesting() {
    // Create schema with array of records
    HoodieSchema nestedSchema = HoodieSchema.createRecord(
        "NestedRecord",
        null,
        null,
        Arrays.asList(
            HoodieSchemaField.of("nested_int", HoodieSchema.create(HoodieSchemaType.INT)),
            HoodieSchemaField.of("nested_string", HoodieSchema.create(HoodieSchemaType.STRING))
        )
    );

    HoodieSchema schema = HoodieSchema.createRecord(
        "TestRecord",
        null,
        null,
        Arrays.asList(
            HoodieSchemaField.of("id", HoodieSchema.create(HoodieSchemaType.STRING)),
            HoodieSchemaField.of("items", HoodieSchema.createArray(nestedSchema))
        )
    );

    // Test: items.list.element.nested_int should resolve to INT
    Option<Pair<String, HoodieSchemaField>> result = HoodieSchemaUtils.getNestedField(schema, "items.list.element.nested_int");
    assertTrue(result.isPresent());
    assertEquals("items.list.element.nested_int", result.get().getLeft());
    assertEquals("nested_int", result.get().getRight().name());
    assertEquals(HoodieSchemaType.INT, result.get().getRight().schema().getType());
  }

  @Test
  public void testGetNestedFieldWithMapKeyValueKey() {
    // Create schema with map field
    HoodieSchema schema = HoodieSchema.createRecord(
        "TestRecord",
        null,
        null,
        Arrays.asList(
            HoodieSchemaField.of("id", HoodieSchema.create(HoodieSchemaType.STRING)),
            HoodieSchemaField.of("metadata", HoodieSchema.createMap(HoodieSchema.create(HoodieSchemaType.INT)))
        )
    );

    // Test: metadata.key_value.key should resolve to STRING (MAP keys are always STRING)
    Option<Pair<String, HoodieSchemaField>> result = HoodieSchemaUtils.getNestedField(schema, "metadata.key_value.key");
    assertTrue(result.isPresent());
    assertEquals("metadata.key_value.key", result.get().getLeft());
    assertEquals("key", result.get().getRight().name());
    assertEquals(HoodieSchemaType.STRING, result.get().getRight().schema().getType());
  }

  @Test
  public void testGetNestedFieldWithMapKeyValueValue() {
    // Create schema with map field
    HoodieSchema schema = HoodieSchema.createRecord(
        "TestRecord",
        null,
        null,
        Arrays.asList(
            HoodieSchemaField.of("id", HoodieSchema.create(HoodieSchemaType.STRING)),
            HoodieSchemaField.of("metadata", HoodieSchema.createMap(HoodieSchema.create(HoodieSchemaType.INT)))
        )
    );

    // Test: metadata.key_value.value should resolve to INT
    Option<Pair<String, HoodieSchemaField>> result = HoodieSchemaUtils.getNestedField(schema, "metadata.key_value.value");
    assertTrue(result.isPresent());
    assertEquals("metadata.key_value.value", result.get().getLeft());
    assertEquals("value", result.get().getRight().name());
    assertEquals(HoodieSchemaType.INT, result.get().getRight().schema().getType());
  }

  @Test
  public void testGetNestedFieldWithMapKeyValueValueAndNesting() {
    // Create schema with map of records (like the original failing case)
    HoodieSchema nestedSchema = HoodieSchema.createRecord(
        "NestedRecord",
        null,
        null,
        Arrays.asList(
            HoodieSchemaField.of("nested_int", HoodieSchema.create(HoodieSchemaType.INT)),
            HoodieSchemaField.of("nested_string", HoodieSchema.create(HoodieSchemaType.STRING))
        )
    );

    HoodieSchema schema = HoodieSchema.createRecord(
        "TestRecord",
        null,
        null,
        Arrays.asList(
            HoodieSchemaField.of("id", HoodieSchema.create(HoodieSchemaType.STRING)),
            HoodieSchemaField.of("nested_map", HoodieSchema.createMap(nestedSchema))
        )
    );

    // Test: nested_map.key_value.value.nested_int should resolve to INT
    Option<Pair<String, HoodieSchemaField>> result = HoodieSchemaUtils.getNestedField(schema, "nested_map.key_value.value.nested_int");
    assertTrue(result.isPresent());
    assertEquals("nested_map.key_value.value.nested_int", result.get().getLeft());
    assertEquals("nested_int", result.get().getRight().name());
    assertEquals(HoodieSchemaType.INT, result.get().getRight().schema().getType());
  }

  @Test
  public void testGetNestedFieldWithInvalidArrayPath() {
    // Create schema with array field
    HoodieSchema schema = HoodieSchema.createRecord(
        "TestRecord",
        null,
        null,
        Arrays.asList(
            HoodieSchemaField.of("items", HoodieSchema.createArray(HoodieSchema.create(HoodieSchemaType.STRING)))
        )
    );

    // Test: Invalid array path should return Option.empty()
    Option<Pair<String, HoodieSchemaField>> result = HoodieSchemaUtils.getNestedField(schema, "items.wrong.path");
    assertFalse(result.isPresent());

    // Test: Missing "element" should return Option.empty()
    result = HoodieSchemaUtils.getNestedField(schema, "items.list.missing");
    assertFalse(result.isPresent());
  }

  @Test
  public void testGetNestedFieldWithInvalidMapPath() {
    // Create schema with map field
    HoodieSchema schema = HoodieSchema.createRecord(
        "TestRecord",
        null,
        null,
        Arrays.asList(
            HoodieSchemaField.of("metadata", HoodieSchema.createMap(HoodieSchema.create(HoodieSchemaType.INT)))
        )
    );

    // Test: Invalid map path should return Option.empty()
    Option<Pair<String, HoodieSchemaField>> result = HoodieSchemaUtils.getNestedField(schema, "metadata.wrong.path");
    assertFalse(result.isPresent());

    // Test: Missing "key" or "value" should return Option.empty()
    result = HoodieSchemaUtils.getNestedField(schema, "metadata.key_value.missing");
    assertFalse(result.isPresent());
  }

  @Test
  public void testGetNestedFieldComplexNestedMapAndArray() {
    // Create complex schema: record with map of arrays of records
    HoodieSchema innerRecord = HoodieSchema.createRecord(
        "InnerRecord",
        null,
        null,
        Arrays.asList(
            HoodieSchemaField.of("value", HoodieSchema.create(HoodieSchemaType.LONG))
        )
    );

    HoodieSchema arrayOfRecords = HoodieSchema.createArray(innerRecord);
    HoodieSchema mapOfArrays = HoodieSchema.createMap(arrayOfRecords);

    HoodieSchema schema = HoodieSchema.createRecord(
        "TestRecord",
        null,
        null,
        Arrays.asList(
            HoodieSchemaField.of("complex_field", mapOfArrays)
        )
    );

    // Test: complex_field.key_value.value.list.element.value should resolve to LONG
    Option<Pair<String, HoodieSchemaField>> result = HoodieSchemaUtils.getNestedField(
        schema, "complex_field.key_value.value.list.element.value");
    assertTrue(result.isPresent());
    assertEquals("complex_field.key_value.value.list.element.value", result.get().getLeft());
    assertEquals("value", result.get().getRight().name());
    assertEquals(HoodieSchemaType.LONG, result.get().getRight().schema().getType());
  }

  /**
   * Record with a namespace, a record-level doc, a custom record prop, per-field docs and a nested
   * record - all of its top-level fields required.
   */
  private static HoodieSchema allRequiredPersonSchema() {
    HoodieSchema address = HoodieSchema.createRecord(
        "Address",
        "ns.test",
        "the address record",
        Arrays.asList(
            HoodieSchemaField.of("city", HoodieSchema.create(HoodieSchemaType.STRING), "city doc", null),
            HoodieSchemaField.of("zip", HoodieSchema.create(HoodieSchemaType.INT), null, null)));
    HoodieSchema schema = HoodieSchema.createRecord(
        "Person",
        "ns.test",
        "the person record",
        Arrays.asList(
            HoodieSchemaField.of("id", HoodieSchema.create(HoodieSchemaType.INT), "id doc", null),
            HoodieSchemaField.of("name", HoodieSchema.create(HoodieSchemaType.STRING), null, null),
            HoodieSchemaField.of("address", address, "address doc", null)));
    schema.addProp("hoodie.custom.prop", "custom-value");
    return schema;
  }

  @Test
  public void testAsNullableMakesEveryTopLevelFieldNullable() {
    HoodieSchema schema = allRequiredPersonSchema();

    HoodieSchema nullable = HoodieSchemaUtils.asNullable(schema);

    assertNotSame(schema, nullable);
    assertEquals("Person", nullable.getName());
    assertEquals("ns.test", nullable.getNamespace().get());
    assertEquals("ns.test.Person", nullable.getFullName());
    assertEquals(Arrays.asList("id", "name", "address"),
        nullable.getFields().stream().map(HoodieSchemaField::name).collect(Collectors.toList()));

    for (HoodieSchemaField field : nullable.getFields()) {
      assertTrue(field.isNullable(), "Field " + field.name() + " should be nullable");
      assertEquals(HoodieSchema.NULL_VALUE, field.defaultVal().get());
    }
    assertEquals(HoodieSchemaType.INT, nullable.getField("id").get().getNonNullSchema().getType());
    assertEquals(HoodieSchemaType.STRING, nullable.getField("name").get().getNonNullSchema().getType());

    // Per-field docs survive the InternalSchema round trip.
    assertEquals("id doc", nullable.getField("id").get().doc().get());
    assertFalse(nullable.getField("name").get().doc().isPresent());
    assertEquals("address doc", nullable.getField("address").get().doc().get());

    // Only the top level changes: the nested record keeps its own required fields.
    HoodieSchema nestedAddress = nullable.getField("address").get().getNonNullSchema();
    assertEquals(HoodieSchemaType.RECORD, nestedAddress.getType());
    assertEquals("ns.test.Address", nestedAddress.getFullName());
    assertFalse(nestedAddress.getField("city").get().isNullable());
    assertFalse(nestedAddress.getField("zip").get().isNullable());
    assertEquals("city doc", nestedAddress.getField("city").get().doc().get());

    // The InternalSchema carries neither a record doc nor record props, so both are dropped. This is
    // the behaviour the Avro-typed implementation had as well, since it ran the same conversion.
    assertFalse(nullable.getDoc().isPresent());
    assertTrue(nullable.getObjectProps().isEmpty());

    // The input schema is left untouched.
    assertEquals("the person record", schema.getDoc().get());
    assertEquals("custom-value", schema.getObjectProps().get("hoodie.custom.prop"));
    assertFalse(schema.getField("id").get().isNullable());
  }

  @Test
  public void testAsNullableReturnsSameInstanceWhenAllFieldsAlreadyNullable() {
    HoodieSchema schema = HoodieSchema.createRecord(
        "AllNullable",
        "ns.test",
        null,
        Arrays.asList(
            HoodieSchemaField.of("id", HoodieSchema.createNullable(HoodieSchemaType.INT), null, HoodieSchema.NULL_VALUE),
            HoodieSchemaField.of("name", HoodieSchema.createNullable(HoodieSchemaType.STRING), "name doc", HoodieSchema.NULL_VALUE)));

    assertSame(schema, HoodieSchemaUtils.asNullable(schema));
  }

  @Test
  public void testAsNullableLeavesAlreadyNullableFieldsUntouched() {
    HoodieSchema nullableName = HoodieSchema.createNullable(HoodieSchemaType.STRING);
    HoodieSchema schema = HoodieSchema.createRecord(
        "Mixed",
        "ns.test",
        null,
        Arrays.asList(
            HoodieSchemaField.of("optional_name", nullableName, "name doc", HoodieSchema.NULL_VALUE),
            HoodieSchemaField.of("required_id", HoodieSchema.create(HoodieSchemaType.LONG), null, null)));

    HoodieSchema nullable = HoodieSchemaUtils.asNullable(schema);

    assertEquals(nullableName, nullable.getField("optional_name").get().schema());
    assertEquals("name doc", nullable.getField("optional_name").get().doc().get());

    HoodieSchemaField requiredId = nullable.getField("required_id").get();
    assertTrue(requiredId.isNullable());
    assertEquals(HoodieSchemaType.LONG, requiredId.getNonNullSchema().getType());
  }

  @Test
  public void testAsNullableTreatsBareNullFieldAsAlreadyNullable() {
    // Avro's Schema#isNullable is true for a bare NULL type while HoodieSchema#isNullable is not, so a
    // record made only of NULL-typed fields must still short-circuit rather than attempt a conversion.
    HoodieSchema schema = HoodieSchema.createRecord(
        "OnlyNull",
        "ns.test",
        null,
        Collections.singletonList(
            HoodieSchemaField.of("nothing", HoodieSchema.create(HoodieSchemaType.NULL), null, null)));

    assertSame(schema, HoodieSchemaUtils.asNullable(schema));
  }

  @Test
  public void testAsNullableRejectsBareNullFieldAlongsideARequiredField() {
    // A NULL-typed field is never added to the update list, but as soon as some other field does need
    // updating the InternalSchema conversion runs and rejects the NULL type outright. Pinned because it
    // is what the previous Avro-typed implementation did too.
    HoodieSchema schema = HoodieSchema.createRecord(
        "NullAndRequired",
        "ns.test",
        null,
        Arrays.asList(
            HoodieSchemaField.of("nothing", HoodieSchema.create(HoodieSchemaType.NULL), null, null),
            HoodieSchemaField.of("id", HoodieSchema.create(HoodieSchemaType.INT), null, null)));

    HoodieNullSchemaTypeException exception = assertThrows(HoodieNullSchemaTypeException.class,
        () -> HoodieSchemaUtils.asNullable(schema));
    assertTrue(exception.getMessage().contains("nothing"), exception.getMessage());
  }

  @Test
  public void testAsNullablePinsTheInternalSchemaRoundTripLosses() {
    // All three losses are what the previous Avro-typed implementation produced as well: the
    // InternalSchema has no field defaults, no ENUM type and no union branch order of its own.
    HoodieSchema schema = HoodieSchema.createRecord(
        "Lossy",
        "ns.test",
        null,
        Arrays.asList(
            HoodieSchemaField.of("count", HoodieSchema.create(HoodieSchemaType.INT), null, 0),
            HoodieSchemaField.of("kind", HoodieSchema.createEnum("Kind", "ns.test", null, Arrays.asList("A", "B")), null, null),
            HoodieSchemaField.of("null_last",
                HoodieSchema.createUnion(HoodieSchema.create(HoodieSchemaType.STRING), HoodieSchema.create(HoodieSchemaType.NULL)), null, null),
            HoodieSchemaField.of("embedding", HoodieSchema.createVector(3), null, null)));

    HoodieSchema nullable = HoodieSchemaUtils.asNullable(schema);

    // A non-null default is replaced by the null default of the new union.
    assertEquals(HoodieSchema.NULL_VALUE, nullable.getField("count").get().defaultVal().get());
    // ENUM is lowered to STRING.
    assertEquals(HoodieSchemaType.STRING, nullable.getField("kind").get().getNonNullSchema().getType());
    // An already-nullable null-last union comes back null-first.
    assertEquals(Arrays.asList(HoodieSchemaType.NULL, HoodieSchemaType.STRING),
        nullable.getField("null_last").get().schema().getTypes().stream().map(HoodieSchema::getType).collect(Collectors.toList()));
    // A VECTOR column, the Flink clustering case, survives with its logical type and dimension.
    HoodieSchema embedding = nullable.getField("embedding").get().getNonNullSchema();
    assertEquals(HoodieSchemaType.VECTOR, embedding.getType());
    assertEquals(3, ((HoodieSchema.Vector) embedding).getDimension());
  }

  @Test
  public void testAsNullableRejectsNonRecordSchema() {
    assertThrows(IllegalArgumentException.class,
        () -> HoodieSchemaUtils.asNullable(HoodieSchema.create(HoodieSchemaType.STRING)));
    assertThrows(IllegalArgumentException.class,
        () -> HoodieSchemaUtils.asNullable(HoodieSchema.createNullable(allRequiredPersonSchema())));
  }

  private static HoodieSchema deleteLogTableSchema() {
    return HoodieSchema.createRecord(
        "TestRecord",
        null,
        null,
        Arrays.asList(
            HoodieSchemaField.of("ts", HoodieSchema.create(HoodieSchemaType.LONG), "ordering field doc", null),
            HoodieSchemaField.of("name", HoodieSchema.create(HoodieSchemaType.STRING)),
            HoodieSchemaField.of("seq", HoodieSchema.create(HoodieSchemaType.STRING)),
            HoodieSchemaField.of("opt_ts", HoodieSchema.createUnion(
                HoodieSchema.create(HoodieSchemaType.LONG), HoodieSchema.create(HoodieSchemaType.NULL))),
            HoodieSchemaField.of("ts_ms", HoodieSchema.createTimestampMillis()),
            HoodieSchemaField.of("amount", HoodieSchema.createDecimal(10, 2))
        )
    );
  }

  @Test
  public void testCreateDeleteLogSchema() {
    HoodieSchema deleteLogSchema =
        HoodieSchemaUtils.createDeleteLogSchema(deleteLogTableSchema(), Collections.singletonList("ts"));

    assertEquals("hudi_delete_log_record", deleteLogSchema.getName());
    assertEquals(2, deleteLogSchema.getFields().size());

    // The record key is always present and never nullable.
    HoodieSchemaField recordKeyField = deleteLogSchema.getFields().get(0);
    assertEquals(HoodieRecord.RECORD_KEY_METADATA_FIELD, recordKeyField.name());
    assertEquals(HoodieSchemaType.STRING, recordKeyField.schema().getType());
    assertFalse(recordKeyField.isNullable());

    // The ordering field keeps its doc but is made nullable with a null default, even though
    // the table schema marks it required.
    HoodieSchemaField orderingField = deleteLogSchema.getFields().get(1);
    assertEquals("ts", orderingField.name());
    assertTrue(orderingField.isNullable());
    assertEquals(HoodieSchemaType.LONG, orderingField.getNonNullSchema().getType());
    assertEquals("ordering field doc", orderingField.doc().get());
    assertEquals(HoodieSchema.NULL_VALUE, orderingField.defaultVal().get());
  }

  @Test
  public void testCreateDeleteLogSchemaOrderingFieldVariants() {
    HoodieSchema tableSchema = deleteLogTableSchema();

    // Multiple ordering fields keep the caller's order and their own types.
    HoodieSchema multiOrderingSchema = HoodieSchemaUtils.createDeleteLogSchema(tableSchema, Arrays.asList("ts", "seq"));
    assertEquals(Arrays.asList(HoodieRecord.RECORD_KEY_METADATA_FIELD, "ts", "seq"),
        multiOrderingSchema.getFields().stream().map(HoodieSchemaField::name).collect(Collectors.toList()));
    HoodieSchemaField seqField = multiOrderingSchema.getFields().get(2);
    assertTrue(seqField.isNullable());
    assertEquals(HoodieSchemaType.STRING, seqField.getNonNullSchema().getType());
    assertEquals(HoodieSchema.NULL_VALUE, seqField.defaultVal().get());

    // No ordering fields leaves the record key alone.
    assertEquals(1, HoodieSchemaUtils.createDeleteLogSchema(tableSchema, Collections.emptyList()).getFields().size());

    // An already-nullable ordering field keeps its [long, null] branch order instead of being wrapped again.
    HoodieSchema optionalOrderingSchema =
        HoodieSchemaUtils.createDeleteLogSchema(tableSchema, Collections.singletonList("opt_ts"));
    HoodieSchemaField optTsField = optionalOrderingSchema.getFields().get(1);
    assertEquals(Arrays.asList(HoodieSchemaType.LONG, HoodieSchemaType.NULL),
        optTsField.schema().getTypes().stream().map(HoodieSchema::getType).collect(Collectors.toList()));
    assertTrue(optTsField.isNullable());
    assertEquals(HoodieSchemaType.LONG, optTsField.getNonNullSchema().getType());
    // Pins the current behaviour of HoodieSchemaField.of: it drops the NULL default for a non-null-first union.
    assertFalse(optTsField.defaultVal().isPresent());

    // Logical types survive the nullable wrapping.
    HoodieSchema logicalOrderingSchema = HoodieSchemaUtils.createDeleteLogSchema(tableSchema, Arrays.asList("ts_ms", "amount"));
    HoodieSchema tsMsSchema = logicalOrderingSchema.getFields().get(1).getNonNullSchema();
    assertEquals(HoodieSchemaType.TIMESTAMP, tsMsSchema.getType());
    assertEquals(HoodieSchema.TimePrecision.MILLIS, ((HoodieSchema.Timestamp) tsMsSchema).getPrecision());
    HoodieSchema.Decimal amountSchema = (HoodieSchema.Decimal) logicalOrderingSchema.getFields().get(2).getNonNullSchema();
    assertEquals(10, amountSchema.getPrecision());
    assertEquals(2, amountSchema.getScale());
  }

  @Test
  public void testCreateDeleteLogSchemaWithUnknownOrderingField() {
    HoodieSchema tableSchema = deleteLogTableSchema();
    IllegalArgumentException exception = assertThrows(IllegalArgumentException.class,
        () -> HoodieSchemaUtils.createDeleteLogSchema(tableSchema, Collections.singletonList("not_a_field")));
    assertEquals("Native delete log ordering field not_a_field must be a top-level table field",
        exception.getMessage());
  }

  @Test
  void testIsTimestampMillisField() {
    // Test timestamp-millis
    HoodieSchema timestampMillisSchema = HoodieSchema.createTimestampMillis();
    assertTrue(HoodieSchemaUtils.isTimestampMillisField(timestampMillisSchema),
        "Should return true for timestamp-millis");

    // Test nullable timestamp-millis
    HoodieSchema nullableTimestampMillisSchema = HoodieSchema.createNullable(HoodieSchema.createTimestampMillis());
    assertTrue(HoodieSchemaUtils.isTimestampMillisField(nullableTimestampMillisSchema),
        "Should return true for nullable timestamp-millis");

    // Test timestamp-micros (should return false)
    HoodieSchema timestampMicrosSchema = HoodieSchema.createTimestampMicros();
    assertFalse(HoodieSchemaUtils.isTimestampMillisField(timestampMicrosSchema),
        "Should return false for timestamp-micros");

    // Test regular long (should return false)
    HoodieSchema longSchema = HoodieSchema.create(HoodieSchemaType.LONG);
    assertFalse(HoodieSchemaUtils.isTimestampMillisField(longSchema),
        "Should return false for regular long");

    // Test string (should return false)
    HoodieSchema stringSchema = HoodieSchema.create(HoodieSchemaType.STRING);
    assertFalse(HoodieSchemaUtils.isTimestampMillisField(stringSchema),
        "Should return false for string");

    // Test local-timestamp-millis
    assertTrue(HoodieSchemaUtils.isTimestampMillisField(
                    HoodieSchema.createLocalTimestampMillis()),
            "Should return true for local-timestamp-millis");

    // Test local-timestamp-micros (should return false)
    assertFalse(HoodieSchemaUtils.isTimestampMillisField(
                    HoodieSchema.createLocalTimestampMicros()),
            "Should return false for local-timestamp-micros");
  }

  private static HoodieSchemaField nullableLongField(String name) {
    return HoodieSchemaField.of(name, HoodieSchema.createNullable(HoodieSchemaType.LONG), null, HoodieSchema.NULL_VALUE);
  }

  private static List<FormatMetaColumn> formatMetaColumns(HoodieSchemaField... fields) {
    return Arrays.stream(fields).map(field -> new FormatMetaColumn() {
      @Override
      public HoodieSchemaField field() {
        return field;
      }

      @Override
      public Object valueOnWrite(String instantTime) {
        return null;
      }

      @Override
      public BaseFileColumnResolver resolverFor(HoodieTableMetaClient metaClient, HoodieBaseFile baseFile) {
        throw new UnsupportedOperationException();
      }
    }).collect(Collectors.toList());
  }

  @Test
  void testAppendFormatMetaColumns() {
    HoodieSchema schema = HoodieSchema.createRecord("rec", "ns", "doc", Arrays.asList(
        HoodieSchemaField.of("key", HoodieSchema.create(HoodieSchemaType.STRING)),
        nullableLongField("ts")));
    assertSame(schema, HoodieSchemaUtils.appendFormatMetaColumns(schema, Collections.emptyList()));

    HoodieSchemaField rowIdField = nullableLongField("row_id");
    rowIdField.addProp("prop", "value");
    List<FormatMetaColumn> columns = formatMetaColumns(rowIdField, nullableLongField("seq"));
    HoodieSchema withColumns = HoodieSchemaUtils.appendFormatMetaColumns(schema, columns);
    assertEquals(Arrays.asList("key", "ts", "row_id", "seq"),
        withColumns.getFields().stream().map(HoodieSchemaField::name).collect(Collectors.toList()));
    assertEquals(schema.getFullName(), withColumns.getFullName());
    assertEquals(rowIdField, withColumns.getFields().get(2));
    assertEquals("value", withColumns.getFields().get(2).getProp("prop"));
    assertEquals(HoodieSchema.NULL_VALUE, withColumns.getFields().get(3).defaultVal().get());
    // The fields of the table format are copied, so they can be appended to any number of schemas
    assertEquals(withColumns, HoodieSchemaUtils.appendFormatMetaColumns(schema, columns));
    // A nullable int that defaults to null
    HoodieSchemaField intField = HoodieSchemaField.of("version", HoodieSchema.createNullable(HoodieSchemaType.INT), null, HoodieSchema.NULL_VALUE);
    assertEquals(intField, HoodieSchemaUtils.appendFormatMetaColumns(schema, formatMetaColumns(intField)).getFields().get(2));
  }

  @Test
  void testAppendInvalidFormatMetaColumns() {
    HoodieSchema schema = HoodieSchema.createRecord("rec", "ns", "doc", Arrays.asList(
        HoodieSchemaField.of("key", HoodieSchema.create(HoodieSchemaType.STRING)),
        nullableLongField("ts")));
    HoodieSchemaField rowIdField = nullableLongField("row_id");
    Stream.of(
        formatMetaColumns(rowIdField, nullableLongField("row_id")),
        formatMetaColumns(rowIdField, nullableLongField("ts")),
        formatMetaColumns(rowIdField, HoodieSchemaField.of("seq", HoodieSchema.create(HoodieSchemaType.LONG))),
        formatMetaColumns(rowIdField, HoodieSchemaField.of("seq", HoodieSchema.createNullable(HoodieSchemaType.LONG))))
        .forEach(columns -> assertThrows(IllegalArgumentException.class,
            () -> HoodieSchemaUtils.appendFormatMetaColumns(schema, columns), columns::toString));

    // The Hudi meta fields are reserved, also when the schema does not have them yet
    HoodieRecord.HOODIE_META_COLUMNS_WITH_OPERATION.forEach(name -> {
      List<FormatMetaColumn> columns = formatMetaColumns(rowIdField, nullableLongField(name));
      IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
          () -> HoodieSchemaUtils.appendFormatMetaColumns(schema, columns), name);
      assertEquals("The format meta column " + name + " has the name of a Hudi meta field", e.getMessage());
    });

    // Only long and int columns can be set in place in an engine row
    Stream.of(HoodieSchemaType.STRING, HoodieSchemaType.DOUBLE, HoodieSchemaType.BOOLEAN, HoodieSchemaType.BYTES)
        .forEach(type -> {
          List<FormatMetaColumn> columns = formatMetaColumns(
              HoodieSchemaField.of("tag", HoodieSchema.createNullable(type), null, HoodieSchema.NULL_VALUE));
          IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
              () -> HoodieSchemaUtils.appendFormatMetaColumns(schema, columns), type::toString);
          assertTrue(e.getMessage().startsWith("A format meta column has to be of type long or int"), e.getMessage());
        });
  }

  @Test
  public void testAsNullableKeepsColumnsBesideNullableBlob() {
    HoodieSchema schema = HoodieSchema.createRecord("blobRecord", null, null, false, Arrays.asList(
        HoodieSchemaField.of("id", HoodieSchema.create(HoodieSchemaType.INT), null, null),
        HoodieSchemaField.of("payload", HoodieSchema.createNullable(HoodieSchema.createBlob()), null, null)));

    HoodieSchema nullable = HoodieSchemaUtils.asNullable(schema);

    assertEquals(Arrays.asList("id", "payload"),
        nullable.getFields().stream().map(HoodieSchemaField::name).collect(Collectors.toList()));
    HoodieSchema idSchema = nullable.getFields().get(0).schema();
    assertTrue(idSchema.isNullable());
    assertEquals(HoodieSchemaType.INT, idSchema.getNonNullType().getType());
    assertEquals(HoodieSchemaType.BLOB, nullable.getFields().get(1).schema().getNonNullType().getType());
  }

  @Test
  public void testAsNullableMakesRequiredBlobNullable() {
    HoodieSchema schema = HoodieSchema.createRecord("blobRecord", null, null, false, Arrays.asList(
        HoodieSchemaField.of("id", HoodieSchema.create(HoodieSchemaType.INT), null, null),
        HoodieSchemaField.of("payload", HoodieSchema.createBlob(), null, null)));

    HoodieSchema nullable = HoodieSchemaUtils.asNullable(schema);

    assertEquals(Arrays.asList("id", "payload"),
        nullable.getFields().stream().map(HoodieSchemaField::name).collect(Collectors.toList()));
    assertTrue(nullable.getFields().get(0).schema().isNullable());
    HoodieSchema payloadSchema = nullable.getFields().get(1).schema();
    assertTrue(payloadSchema.isNullable());
    assertEquals(HoodieSchemaType.BLOB, payloadSchema.getNonNullType().getType());
  }
}
