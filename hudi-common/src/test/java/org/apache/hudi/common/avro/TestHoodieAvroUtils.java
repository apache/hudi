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

package org.apache.hudi.common.avro;

import org.apache.hudi.avro.model.BooleanWrapper;
import org.apache.hudi.avro.model.BytesWrapper;
import org.apache.hudi.avro.model.DateWrapper;
import org.apache.hudi.avro.model.DecimalWrapper;
import org.apache.hudi.avro.model.DoubleWrapper;
import org.apache.hudi.avro.model.FloatWrapper;
import org.apache.hudi.avro.model.HoodieActionInstant;
import org.apache.hudi.avro.model.HoodieBootstrapFilePartitionInfo;
import org.apache.hudi.avro.model.HoodieBootstrapIndexInfo;
import org.apache.hudi.avro.model.HoodieBootstrapPartitionMetadata;
import org.apache.hudi.avro.model.HoodieCleanFileInfo;
import org.apache.hudi.avro.model.HoodieCleanMetadata;
import org.apache.hudi.avro.model.HoodieCleanPartitionMetadata;
import org.apache.hudi.avro.model.HoodieCleanerPlan;
import org.apache.hudi.avro.model.HoodieCommitMetadata;
import org.apache.hudi.avro.model.HoodieCompactionOperation;
import org.apache.hudi.avro.model.HoodieCompactionPlan;
import org.apache.hudi.avro.model.HoodieCompactionStrategy;
import org.apache.hudi.avro.model.HoodieDeleteRecordList;
import org.apache.hudi.avro.model.HoodieFSPermission;
import org.apache.hudi.avro.model.HoodieFileStatus;
import org.apache.hudi.avro.model.HoodieIndexPlan;
import org.apache.hudi.avro.model.HoodieMergeArchiveFilePlan;
import org.apache.hudi.avro.model.HoodiePath;
import org.apache.hudi.avro.model.HoodieReplaceCommitMetadata;
import org.apache.hudi.avro.model.HoodieRequestedReplaceMetadata;
import org.apache.hudi.avro.model.HoodieRestoreMetadata;
import org.apache.hudi.avro.model.HoodieRestorePlan;
import org.apache.hudi.avro.model.HoodieRollbackMetadata;
import org.apache.hudi.avro.model.HoodieRollbackPartitionMetadata;
import org.apache.hudi.avro.model.HoodieRollbackPlan;
import org.apache.hudi.avro.model.HoodieSavepointMetadata;
import org.apache.hudi.avro.model.HoodieSavepointPartitionMetadata;
import org.apache.hudi.avro.model.HoodieWriteStat;
import org.apache.hudi.avro.model.IntWrapper;
import org.apache.hudi.avro.model.LocalDateWrapper;
import org.apache.hudi.avro.model.LongWrapper;
import org.apache.hudi.avro.model.StringWrapper;
import org.apache.hudi.avro.model.TimestampMicrosWrapper;
import org.apache.hudi.common.model.HoodieAvroRecord;
import org.apache.hudi.common.model.HoodieKey;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieRecordPayload;
import org.apache.hudi.common.model.OverwriteWithLatestAvroPayload;
import org.apache.hudi.common.model.RewriteAvroPayload;
import org.apache.hudi.common.schema.HoodieAvroSchemaCache;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaType;
import org.apache.hudi.common.schema.HoodieSchemaUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.StringUtils;
import org.apache.hudi.exception.HoodieAvroSchemaException;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.exception.SchemaCompatibilityException;

import org.apache.avro.AvroRuntimeException;
import org.apache.avro.AvroTypeException;
import org.apache.avro.Conversions;
import org.apache.avro.JsonProperties;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryDecoder;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.EncoderFactory;
import org.apache.avro.specific.SpecificData;
import org.apache.avro.specific.SpecificRecord;
import org.apache.avro.specific.SpecificRecordBase;
import org.apache.avro.util.Utf8;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.MathContext;
import java.math.RoundingMode;
import java.nio.ByteBuffer;
import java.sql.Date;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.hudi.common.avro.HoodieAvroUtils.getNonNullTypeFromUnion;
import static org.apache.hudi.common.avro.HoodieAvroWrapperUtils.unwrapAvroValueWrapper;
import static org.apache.hudi.common.avro.HoodieAvroWrapperUtils.wrapValueIntoAvro;
import static org.apache.hudi.common.schema.HoodieSchemaUtils.sanitizeName;
import static org.apache.hudi.common.util.StringUtils.getUTF8Bytes;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests hoodie avro utilities.
 */
public class TestHoodieAvroUtils {

  private static final String EVOLVED_SCHEMA = "{\"type\": \"record\",\"name\": \"testrec1\",\"fields\": [ "
      + "{\"name\": \"timestamp\",\"type\": \"double\"},{\"name\": \"_row_key\", \"type\": \"string\"},"
      + "{\"name\": \"non_pii_col\", \"type\": \"string\"},"
      + "{\"name\": \"pii_col\", \"type\": \"string\", \"column_category\": \"user_profile\"},"
      + "{\"name\": \"new_col_not_nullable_default_dummy_val\", \"type\": \"string\", \"default\": \"dummy_val\"},"
      + "{\"name\": \"new_col_nullable_wo_default\", \"type\": [\"int\", \"null\"]},"
      + "{\"name\": \"new_col_nullable_default_null\", \"type\": [\"null\" ,\"string\"],\"default\": null},"
      + "{\"name\": \"new_col_nullable_default_dummy_val\", \"type\": [\"string\" ,\"null\"],\"default\": \"dummy_val\"}]}";

  private static final String EXAMPLE_SCHEMA = "{\"type\": \"record\",\"name\": \"testrec\",\"fields\": [ "
      + "{\"name\": \"timestamp\",\"type\": \"double\"},{\"name\": \"_row_key\", \"type\": \"string\"},"
      + "{\"name\": \"non_pii_col\", \"type\": \"string\"},"
      + "{\"name\": \"pii_col\", \"type\": \"string\", \"column_category\": \"user_profile\"}]}";

  private static final String EXAMPLE_SCHEMA_WITH_META_FIELDS = "{\"type\": \"record\",\"name\": \"testrec\",\"fields\": [ "
      + "{\"name\": \"_hoodie_commit_time\",\"type\": \"string\"},"
      + "{\"name\": \"_hoodie_commit_seqno\",\"type\": \"string\"},"
      + "{\"name\": \"_hoodie_record_key\",\"type\": \"string\"},"
      + "{\"name\": \"_hoodie_partition_path\",\"type\": \"string\"},"
      + "{\"name\": \"_hoodie_file_name\",\"type\": \"string\"},"
      + "{\"name\": \"timestamp\",\"type\": \"double\"},"
      + "{\"name\": \"_row_key\", \"type\": \"string\"},"
      + "{\"name\": \"non_pii_col\", \"type\": \"string\"},"
      + "{\"name\": \"pii_col\", \"type\": \"string\", \"column_category\": \"user_profile\"}]}";

  private static final int NUM_FIELDS_IN_EXAMPLE_SCHEMA = 4;

  private static final String SCHEMA_WITH_METADATA_FIELD = "{\"type\": \"record\",\"name\": \"testrec2\",\"fields\": [ "
      + "{\"name\": \"timestamp\",\"type\": \"double\"},{\"name\": \"_row_key\", \"type\": \"string\"},"
      + "{\"name\": \"non_pii_col\", \"type\": \"string\"},"
      + "{\"name\": \"pii_col\", \"type\": \"string\", \"column_category\": \"user_profile\"},"
      + "{\"name\": \"_hoodie_commit_time\", \"type\": [\"null\", \"string\"]},"
      + "{\"name\": \"nullable_field\",\"type\": [\"null\" ,\"string\"],\"default\": null},"
      + "{\"name\": \"nullable_field_wo_default\",\"type\": [\"null\" ,\"string\"]}]}";

  private static final String SCHEMA_WITH_NON_NULLABLE_FIELD =
      "{\"type\": \"record\",\"name\": \"testrec3\",\"fields\": [ "
      + "{\"name\": \"timestamp\",\"type\": \"double\"},{\"name\": \"_row_key\", \"type\": \"string\"},"
      + "{\"name\": \"non_pii_col\", \"type\": \"string\"},"
      + "{\"name\": \"pii_col\", \"type\": \"string\", \"column_category\": \"user_profile\"},"
      + "{\"name\": \"nullable_field\",\"type\": [\"null\" ,\"string\"],\"default\": null},"
      + "{\"name\": \"non_nullable_field_wo_default\",\"type\": \"string\"},"
      + "{\"name\": \"non_nullable_field_with_default\",\"type\": \"string\", \"default\": \"dummy\"}]}";

  private static final String SCHEMA_WITH_NON_NULLABLE_FIELD_WITH_DEFAULT =
      "{\"type\": \"record\",\"name\": \"testrec4\",\"fields\": [ "
      + "{\"name\": \"timestamp\",\"type\": \"double\"},{\"name\": \"_row_key\", \"type\": \"string\"},"
      + "{\"name\": \"non_pii_col\", \"type\": \"string\"},"
      + "{\"name\": \"pii_col\", \"type\": \"string\", \"column_category\": \"user_profile\"},"
      + "{\"name\": \"nullable_field\",\"type\": [\"null\" ,\"string\"],\"default\": null},"
      + "{\"name\": \"non_nullable_field_with_default\",\"type\": \"string\", \"default\": \"dummy\"}]}";

  private static final String SCHEMA_WITH_DECIMAL_FIELD = "{\"type\":\"record\",\"name\":\"record\",\"fields\":["
      + "{\"name\":\"key_col\",\"type\":[\"null\",\"int\"],\"default\":null},"
      + "{\"name\":\"decimal_col\",\"type\":[\"null\","
      + "{\"type\":\"bytes\",\"logicalType\":\"decimal\",\"precision\":8,\"scale\":4}],\"default\":null}]}";

  public static String SCHEMA_WITH_NESTED_FIELD_STR = "{\"name\":\"MyClass\",\"type\":\"record\",\"namespace\":\"com.acme.avro\",\"fields\":["
      + "{\"name\":\"firstname\",\"type\":\"string\"},"
      + "{\"name\":\"lastname\",\"type\":\"string\"},"
      + "{\"name\":\"student\",\"type\":{\"name\":\"student\",\"type\":\"record\",\"fields\":["
      + "{\"name\":\"firstnameNested\",\"type\":[\"null\" ,\"string\"],\"default\": null},{\"name\":\"lastnameNested\",\"type\":[\"null\" ,\"string\"],\"default\": null}]}}]}";

  private static final String SCHEMA_WITH_NESTED_FIELD_RENAMED =
      "{\"name\":\"MyClass\",\"type\":\"record\",\"namespace\":\"com.acme.avro\",\"fields\":["
      + "{\"name\":\"fn\",\"type\":\"string\"},"
      + "{\"name\":\"ln\",\"type\":\"string\"},"
      + "{\"name\":\"ss\",\"type\":{\"name\":\"ss\",\"type\":\"record\",\"fields\":["
      + "{\"name\":\"fnn\",\"type\":[\"null\" ,\"string\"],\"default\": null},{\"name\":\"lnn\",\"type\":[\"null\" ,\"string\"],\"default\": null}]}}]}";

  public static final String SCHEMA_WITH_AVRO_TYPES_STR = "{\"name\":\"TestRecordAvroTypes\",\"type\":\"record\",\"fields\":["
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

  private static final Schema SCHEMA_WITH_AVRO_TYPES = new Schema.Parser().parse(SCHEMA_WITH_AVRO_TYPES_STR);

  public static String SCHEMA_WITH_NESTED_FIELD_LARGE_STR = "{\"name\":\"MyClass\",\"type\":\"record\",\"namespace\":\"com.acme.avro\",\"fields\":["
      + "{\"name\":\"firstname\",\"type\":\"string\"},"
      + "{\"name\":\"lastname\",\"type\":\"string\"},"
      + "{\"name\":\"nested_field\",\"type\":[\"null\"," + SCHEMA_WITH_AVRO_TYPES_STR + "],\"default\":null},"
      + "{\"name\":\"student\",\"type\":{\"name\":\"student\",\"type\":\"record\",\"fields\":["
      + "{\"name\":\"firstname\",\"type\":[\"null\" ,\"string\"],\"default\": null},{\"name\":\"lastname\",\"type\":[\"null\" ,\"string\"],\"default\": null}]}}]}";

  public static Schema SCHEMA_WITH_NESTED_FIELD_LARGE = new Schema.Parser().parse(SCHEMA_WITH_NESTED_FIELD_LARGE_STR);

  private static final Schema NULLABLE_STRING = Schema.createUnion(Schema.create(Schema.Type.NULL), Schema.create(Schema.Type.STRING));

  @Test
  public void testDefaultValue() {
    GenericRecord rec = new GenericData.Record(new Schema.Parser().parse(EXAMPLE_SCHEMA));
    rec.put("_row_key", "key1");
    rec.put("non_pii_col", "val1");
    rec.put("pii_col", "val2");
    rec.put("timestamp", 3.5);
    Schema schemaWithMetadata = HoodieSchemaUtils.addMetadataFields(HoodieSchema.parse(EVOLVED_SCHEMA)).toAvroSchema();
    GenericRecord rec1 = HoodieAvroUtils.rewriteRecord(rec, schemaWithMetadata);
    assertEquals("dummy_val", rec1.get("new_col_not_nullable_default_dummy_val"));
    assertNull(rec1.get("new_col_nullable_wo_default"));
    assertNull(rec1.get("new_col_nullable_default_null"));
    assertEquals("dummy_val", rec1.get("new_col_nullable_default_dummy_val"));
    assertNull(rec1.get(HoodieRecord.RECORD_KEY_METADATA_FIELD));
  }

  @Test
  public void testDefaultValueWithSchemaEvolution() {
    GenericRecord rec = new GenericData.Record(new Schema.Parser().parse(EXAMPLE_SCHEMA));
    rec.put("_row_key", "key1");
    rec.put("non_pii_col", "val1");
    rec.put("pii_col", "val2");
    rec.put("timestamp", 3.5);
    GenericRecord rec1 = HoodieAvroUtils.rewriteRecord(rec, new Schema.Parser().parse(EVOLVED_SCHEMA));
    assertEquals("dummy_val", rec1.get("new_col_not_nullable_default_dummy_val"));
    assertNull(rec1.get("new_col_nullable_wo_default"));
  }

  @Test
  public void testMetadataField() {
    GenericRecord rec = new GenericData.Record(new Schema.Parser().parse(EXAMPLE_SCHEMA));
    rec.put("_row_key", "key1");
    rec.put("non_pii_col", "val1");
    rec.put("pii_col", "val2");
    rec.put("timestamp", 3.5);
    GenericRecord rec1 = HoodieAvroUtils.rewriteRecord(rec, new Schema.Parser().parse(SCHEMA_WITH_METADATA_FIELD));
    assertNull(rec1.get("_hoodie_commit_time"));
    assertNull(rec1.get("nullable_field"));
    assertNull(rec1.get("nullable_field_wo_default"));
  }

  @Test
  public void testJoinedGenericRecord() {
    GenericRecord rec = new GenericData.Record(new Schema.Parser().parse(EXAMPLE_SCHEMA));
    rec.put("_row_key", "key1");
    rec.put("non_pii_col", "val1");
    rec.put("pii_col", "val2");
    rec.put("timestamp", 3.5);

    GenericRecord rec1 = new JoinedGenericRecord(rec, 5, new Schema.Parser().parse(EXAMPLE_SCHEMA_WITH_META_FIELDS));
    assertNull(rec1.get("_hoodie_commit_time"));
    assertNull(rec1.get("_hoodie_record_key"));

    assertEquals(rec.get("_row_key"), rec1.get("_row_key"));
    assertEquals(rec.get("_row_key"), rec1.get(6));
    assertEquals(rec.get("non_pii_col"), rec1.get("non_pii_col"));
    assertEquals(rec.get("non_pii_col"), rec1.get(7));
    assertEquals(rec.get("pii_col"), rec1.get("pii_col"));
    assertEquals(rec.get("pii_col"), rec1.get(8));
    assertEquals(rec.get("timestamp"), rec1.get("timestamp"));
    assertEquals(rec.get("timestamp"), rec1.get(5));

    // lets add meta field values and validate
    rec1.put(0, "commitTime1");
    rec1.put(1, "commitSecNo1");
    rec1.put(2, "recKey1");
    rec1.put(3, "pPath1");
    rec1.put(4, "fileName");

    assertEquals("commitTime1", rec1.get(0));
    assertEquals("commitTime1", rec1.get(HoodieRecord.COMMIT_TIME_METADATA_FIELD));
    assertEquals("commitSecNo1", rec1.get(1));
    assertEquals("commitSecNo1", rec1.get(HoodieRecord.COMMIT_SEQNO_METADATA_FIELD));
    assertEquals("recKey1", rec1.get(2));
    assertEquals("recKey1", rec1.get(HoodieRecord.RECORD_KEY_METADATA_FIELD));
    assertEquals("pPath1", rec1.get(3));
    assertEquals("pPath1", rec1.get(HoodieRecord.PARTITION_PATH_METADATA_FIELD));
    assertEquals("fileName", rec1.get(4));
    assertEquals("fileName", rec1.get(HoodieRecord.FILENAME_METADATA_FIELD));
  }

  @Test
  public void testNonNullableFieldWithoutDefault() {
    GenericRecord rec = new GenericData.Record(new Schema.Parser().parse(EXAMPLE_SCHEMA));
    rec.put("_row_key", "key1");
    rec.put("non_pii_col", "val1");
    rec.put("pii_col", "val2");
    rec.put("timestamp", 3.5);
    assertThrows(SchemaCompatibilityException.class, () -> HoodieAvroUtils.rewriteRecord(rec, new Schema.Parser().parse(SCHEMA_WITH_NON_NULLABLE_FIELD)));
  }

  @Test
  public void testNonNullableFieldWithDefault() {
    GenericRecord rec = new GenericData.Record(new Schema.Parser().parse(EXAMPLE_SCHEMA));
    rec.put("_row_key", "key1");
    rec.put("non_pii_col", "val1");
    rec.put("pii_col", "val2");
    rec.put("timestamp", 3.5);
    GenericRecord rec1 = HoodieAvroUtils.rewriteRecord(rec, new Schema.Parser().parse(SCHEMA_WITH_NON_NULLABLE_FIELD_WITH_DEFAULT));
    assertEquals("dummy", rec1.get("non_nullable_field_with_default"));
  }

  @Test
  public void testJsonNodeNullWithDefaultValues() {
    List<Schema.Field> fields = new ArrayList<>();
    Schema initialSchema = Schema.createRecord("test_record", "test record", "org.test.namespace", false);
    Schema.Field field1 = new Schema.Field("key", NULLABLE_STRING, "", JsonProperties.NULL_VALUE);
    Schema.Field field2 = new Schema.Field("key1", NULLABLE_STRING, "", JsonProperties.NULL_VALUE);
    Schema.Field field3 = new Schema.Field("key2", NULLABLE_STRING, "", JsonProperties.NULL_VALUE);
    fields.add(field1);
    fields.add(field2);
    fields.add(field3);
    initialSchema.setFields(fields);
    GenericRecord rec = new GenericData.Record(initialSchema);
    rec.put("key", "val");
    rec.put("key1", "val1");
    rec.put("key2", "val2");

    List<Schema.Field> evolvedFields = new ArrayList<>();
    Schema evolvedSchema = Schema.createRecord("evolved_record", "evolved record", "org.evolved.namespace", false);
    Schema.Field evolvedField1 = new Schema.Field("key", NULLABLE_STRING, "", JsonProperties.NULL_VALUE);
    Schema.Field evolvedField2 = new Schema.Field("key1", NULLABLE_STRING, "", JsonProperties.NULL_VALUE);
    Schema.Field evolvedField3 = new Schema.Field("key2", NULLABLE_STRING, "", JsonProperties.NULL_VALUE);
    Schema.Field evolvedField4 = new Schema.Field("evolved_field", NULLABLE_STRING, "", JsonProperties.NULL_VALUE);
    Schema.Field evolvedField5 = new Schema.Field("evolved_field1", NULLABLE_STRING, "", JsonProperties.NULL_VALUE);
    evolvedFields.add(evolvedField1);
    evolvedFields.add(evolvedField2);
    evolvedFields.add(evolvedField3);
    evolvedFields.add(evolvedField4);
    evolvedFields.add(evolvedField5);
    evolvedSchema.setFields(evolvedFields);

    GenericRecord rec1 = HoodieAvroUtils.rewriteRecord(rec, evolvedSchema);
    //evolvedField4.defaultVal() returns a JsonProperties.Null instance.
    assertNull(rec1.get("evolved_field"));
    //evolvedField5.defaultVal() returns null.
    assertNull(rec1.get("evolved_field1"));
  }

  @Test
  public void testRemoveFields() {
    // partitioned table test.
    String schemaStr = "{\"type\": \"record\",\"name\": \"testrec\",\"fields\": [ "
        + "{\"name\": \"timestamp\",\"type\": \"double\"},{\"name\": \"_row_key\", \"type\": \"string\"},"
        + "{\"name\": \"non_pii_col\", \"type\": \"string\"}]}";
    Schema expectedSchema = new Schema.Parser().parse(schemaStr);
    GenericRecord rec = new GenericData.Record(new Schema.Parser().parse(EXAMPLE_SCHEMA));
    rec.put("_row_key", "key1");
    rec.put("non_pii_col", "val1");
    rec.put("pii_col", "val2");
    rec.put("timestamp", 3.5);
    GenericRecord rec1 = HoodieAvroUtils.removeFields(rec, Collections.singleton("pii_col"));
    assertEquals("key1", rec1.get("_row_key"));
    assertEquals("val1", rec1.get("non_pii_col"));
    assertEquals(3.5, rec1.get("timestamp"));
    if (HoodieAvroUtils.gteqAvro1_10()) {
      GenericRecord finalRec1 = rec1;
      assertThrows(AvroRuntimeException.class, () -> finalRec1.get("pii_col"));
    } else {
      assertNull(rec1.get("pii_col"));
    }
    assertEquals(expectedSchema, rec1.getSchema());

    // non-partitioned table test with empty list of fields.
    schemaStr = "{\"type\": \"record\",\"name\": \"testrec\",\"fields\": [ "
        + "{\"name\": \"timestamp\",\"type\": \"double\"},{\"name\": \"_row_key\", \"type\": \"string\"},"
        + "{\"name\": \"non_pii_col\", \"type\": \"string\"},"
        + "{\"name\": \"pii_col\", \"type\": \"string\"}]}";
    expectedSchema = new Schema.Parser().parse(schemaStr);
    rec1 = HoodieAvroUtils.removeFields(rec, Collections.singleton(""));
    assertEquals(expectedSchema, rec1.getSchema());
  }

  @Test
  public void testGetRootLevelFieldName() {
    assertEquals("a", HoodieAvroUtils.getRootLevelFieldName("a.b.c"));
    assertEquals("a", HoodieAvroUtils.getRootLevelFieldName("a"));
    assertEquals("", HoodieAvroUtils.getRootLevelFieldName(""));
  }

  @Test
  public void testGetNestedFieldVal() {
    GenericRecord rec = new GenericData.Record(new Schema.Parser().parse(EXAMPLE_SCHEMA));
    rec.put("_row_key", "key1");
    rec.put("non_pii_col", "val1");
    rec.put("pii_col", "val2");

    Object rowKey = HoodieAvroUtils.getNestedFieldVal(rec, "_row_key", true, false);
    assertEquals("key1", rowKey);

    Object rowKeyNotExist = HoodieAvroUtils.getNestedFieldVal(rec, "fake_key", true, false);
    assertNull(rowKeyNotExist);

    // Field does not exist
    assertEquals("fake_key(Part -fake_key) field not found in record. Acceptable fields were :[timestamp, _row_key, non_pii_col, pii_col]",
        assertThrows(HoodieException.class, () ->
            HoodieAvroUtils.getNestedFieldVal(rec, "fake_key", false, false)).getMessage());

    // Field exists while value not
    assertNull(HoodieAvroUtils.getNestedFieldVal(rec, "timestamp", false, false));
  }

  @Test
  public void testGetNestedFieldValWithNestedField() {
    Schema nestedSchema = new Schema.Parser().parse(SCHEMA_WITH_NESTED_FIELD_STR);
    GenericRecord rec = new GenericData.Record(nestedSchema);

    // test get .
    assertEquals(". field not found in record. Acceptable fields were :[firstname, lastname, student]",
        assertThrows(HoodieException.class, () ->
            HoodieAvroUtils.getNestedFieldVal(rec, ".", false, false)).getMessage());

    // test get fake_key
    assertEquals("fake_key(Part -fake_key) field not found in record. Acceptable fields were :[firstname, lastname, student]",
        assertThrows(HoodieException.class, () ->
            HoodieAvroUtils.getNestedFieldVal(rec, "fake_key", false, false)).getMessage());

    // test get student(null)
    assertNull(HoodieAvroUtils.getNestedFieldVal(rec, "student", false, false));

    // test get student
    GenericRecord studentRecord = new GenericData.Record(rec.getSchema().getField("student").schema());
    studentRecord.put("firstnameNested", "person");
    rec.put("student", studentRecord);
    assertEquals(studentRecord, HoodieAvroUtils.getNestedFieldVal(rec, "student", false, false));

    // test get student.fake_key
    assertEquals("student.fake_key(Part -fake_key) field not found in record. Acceptable fields were :[firstnameNested, lastnameNested]",
        assertThrows(HoodieException.class, () ->
            HoodieAvroUtils.getNestedFieldVal(rec, "student.fake_key", false, false)).getMessage());

    // test get student.firstname
    assertEquals("person", HoodieAvroUtils.getNestedFieldVal(rec, "student.firstnameNested", false, false));

    // test get student.lastname(null)
    assertNull(HoodieAvroUtils.getNestedFieldVal(rec, "student.lastnameNested", false, false));

    // test get student.firstname.fake_key
    assertEquals("Cannot find a record at part value :firstnameNested",
        assertThrows(HoodieException.class, () ->
            HoodieAvroUtils.getNestedFieldVal(rec, "student.firstnameNested.fake_key", false, false)).getMessage());

    // test get student.lastname(null).fake_key
    assertEquals("Cannot find a record at part value :lastnameNested",
        assertThrows(HoodieException.class, () ->
            HoodieAvroUtils.getNestedFieldVal(rec, "student.lastnameNested.fake_key", false, false)).getMessage());
  }

  @Test
  public void testGetNestedFieldValWithDecimalField() {
    GenericRecord rec = new GenericData.Record(new Schema.Parser().parse(SCHEMA_WITH_DECIMAL_FIELD));
    rec.put("key_col", "key");
    BigDecimal bigDecimal = new BigDecimal("1234.5678");
    ByteBuffer byteBuffer = ByteBuffer.wrap(bigDecimal.unscaledValue().toByteArray());
    rec.put("decimal_col", byteBuffer);

    Object decimalCol = HoodieAvroUtils.getNestedFieldVal(rec, "decimal_col", true, false);
    assertEquals(bigDecimal, decimalCol);

    Object obj = rec.get(1);
    assertTrue(obj instanceof ByteBuffer);
    ByteBuffer buffer = (ByteBuffer) obj;
    assertEquals(0, buffer.position());
  }

  // Cross-Avro-version test fixtures: the same date / timestamp value expressed in both the Avro
  // primitive form (Integer / Long) — what GenericDatumReader returns under Avro 1.12.0 / 1.11.x —
  // and the java.time form (LocalDate / Instant / LocalDateTime) — what it returns under Avro
  // 1.12.1 with its default fastReaderEnabled=true. The contract under test is that both forms
  // produce identical downstream behavior in every Hudi read-side path that touches a logical-typed
  // field. Sharing these fixtures across tests pins the same exact value through every path.
  private static final long FIXTURE_EPOCH_MICROS = 1716163200_000000L + 123456L; // 2024-05-20T00:00:00.123456Z
  private static final long FIXTURE_EPOCH_MILLIS = 1716163200_000L + 123L;       // 2024-05-20T00:00:00.123Z
  private static final int FIXTURE_EPOCH_DAY = (int) LocalDate.of(2024, 5, 20).toEpochDay();
  private static final Instant FIXTURE_MILLIS_INSTANT = Instant.ofEpochMilli(FIXTURE_EPOCH_MILLIS);
  private static final Instant FIXTURE_MICROS_INSTANT = Instant.ofEpochSecond(
      FIXTURE_EPOCH_MICROS / 1_000_000L, (FIXTURE_EPOCH_MICROS % 1_000_000L) * 1000L);
  private static final LocalDate FIXTURE_LOCAL_DATE = LocalDate.ofEpochDay(FIXTURE_EPOCH_DAY);
  private static final LocalDateTime FIXTURE_LOCAL_DT_MILLIS =
      LocalDateTime.ofInstant(FIXTURE_MILLIS_INSTANT, ZoneOffset.UTC);
  private static final LocalDateTime FIXTURE_LOCAL_DT_MICROS =
      LocalDateTime.ofInstant(FIXTURE_MICROS_INSTANT, ZoneOffset.UTC);

  private static final Schema DATE_SCHEMA = LogicalTypes.date().addToSchema(Schema.create(Schema.Type.INT));
  private static final Schema TS_MILLIS_SCHEMA = LogicalTypes.timestampMillis().addToSchema(Schema.create(Schema.Type.LONG));
  private static final Schema TS_MICROS_SCHEMA = LogicalTypes.timestampMicros().addToSchema(Schema.create(Schema.Type.LONG));
  private static final Schema LOCAL_TS_MILLIS_SCHEMA = LogicalTypes.localTimestampMillis().addToSchema(Schema.create(Schema.Type.LONG));
  private static final Schema LOCAL_TS_MICROS_SCHEMA = LogicalTypes.localTimestampMicros().addToSchema(Schema.create(Schema.Type.LONG));

  /**
   * Cross-Avro-version invariant: {@link HoodieAvroUtils#convertValueForAvroLogicalTypes} must produce
   * the same canonical Java value whether the GenericRecord field holds the Avro primitive form
   * ({@code Long}/{@code Integer}, returned by Avro 1.12.0 and 1.11.x) or the java.time form
   * ({@code Instant}/{@code LocalDate}/{@code LocalDateTime}, returned by Avro 1.12.1 with its
   * default {@code fastReaderEnabled=true}). This is the contract that lets a Spark 4.1 reader
   * compare ordering values against records written by any earlier Spark profile without divergence.
   */
  @Test
  public void testConvertValueForAvroLogicalTypesCrossAvroVersion() {
    // date
    assertEquals(HoodieAvroUtils.convertValueForAvroLogicalTypes(DATE_SCHEMA, FIXTURE_EPOCH_DAY, false),
        HoodieAvroUtils.convertValueForAvroLogicalTypes(DATE_SCHEMA, FIXTURE_LOCAL_DATE, false));

    // timestamp-millis, consistent=false → epoch-millis Long
    assertEquals(FIXTURE_EPOCH_MILLIS, HoodieAvroUtils.convertValueForAvroLogicalTypes(TS_MILLIS_SCHEMA, FIXTURE_EPOCH_MILLIS, false));
    assertEquals(FIXTURE_EPOCH_MILLIS, HoodieAvroUtils.convertValueForAvroLogicalTypes(TS_MILLIS_SCHEMA, FIXTURE_MILLIS_INSTANT, false));

    // timestamp-millis, consistent=true → java.sql.Timestamp
    assertEquals(HoodieAvroUtils.convertValueForAvroLogicalTypes(TS_MILLIS_SCHEMA, FIXTURE_EPOCH_MILLIS, true),
        HoodieAvroUtils.convertValueForAvroLogicalTypes(TS_MILLIS_SCHEMA, FIXTURE_MILLIS_INSTANT, true));

    // timestamp-micros, consistent=false → epoch-micros Long
    assertEquals(FIXTURE_EPOCH_MICROS, HoodieAvroUtils.convertValueForAvroLogicalTypes(TS_MICROS_SCHEMA, FIXTURE_EPOCH_MICROS, false));
    assertEquals(FIXTURE_EPOCH_MICROS, HoodieAvroUtils.convertValueForAvroLogicalTypes(TS_MICROS_SCHEMA, FIXTURE_MICROS_INSTANT, false));

    // timestamp-micros, consistent=true → java.sql.Timestamp (millis precision, matches Avro 1.11 behavior)
    assertEquals(HoodieAvroUtils.convertValueForAvroLogicalTypes(TS_MICROS_SCHEMA, FIXTURE_EPOCH_MICROS, true),
        HoodieAvroUtils.convertValueForAvroLogicalTypes(TS_MICROS_SCHEMA, FIXTURE_MICROS_INSTANT, true));

    // local-timestamp-millis / local-timestamp-micros → Long
    assertEquals(FIXTURE_EPOCH_MILLIS, HoodieAvroUtils.convertValueForAvroLogicalTypes(LOCAL_TS_MILLIS_SCHEMA, FIXTURE_EPOCH_MILLIS, false));
    assertEquals(FIXTURE_EPOCH_MILLIS, HoodieAvroUtils.convertValueForAvroLogicalTypes(LOCAL_TS_MILLIS_SCHEMA, FIXTURE_LOCAL_DT_MILLIS, false));
    assertEquals(FIXTURE_EPOCH_MICROS, HoodieAvroUtils.convertValueForAvroLogicalTypes(LOCAL_TS_MICROS_SCHEMA, FIXTURE_EPOCH_MICROS, false));
    assertEquals(FIXTURE_EPOCH_MICROS, HoodieAvroUtils.convertValueForAvroLogicalTypes(LOCAL_TS_MICROS_SCHEMA, FIXTURE_LOCAL_DT_MICROS, false));
  }

  @Test
  public void testConvertValueForSpecificDataTypes_NullSchema() {
    // Test with null schema - should return value unchanged
    String testValue = "test_value";
    Object result = HoodieAvroUtils.convertValueForSpecificDataTypes(null, testValue, false);
    assertEquals(testValue, result);
  }

  @Test
  public void testConvertValueForSpecificDataTypes_NullValue_NullableSchema() {
    // Test with null value and nullable schema - should return null
    Schema nullableIntSchema = HoodieSchema.createNullable(HoodieSchema.create(HoodieSchemaType.INT)).toAvroSchema();
    Object result = HoodieAvroUtils.convertValueForSpecificDataTypes(nullableIntSchema, null, false);
    assertNull(result);
  }

  @Test
  public void testConvertValueForSpecificDataTypes_NullValue_NonNullableSchema() {
    // Test with null value and non-nullable schema - should throw exception
    Schema nonNullableSchema = Schema.create(Schema.Type.STRING);
    assertThrows(IllegalStateException.class, () ->
        HoodieAvroUtils.convertValueForSpecificDataTypes(nonNullableSchema, null, false));
  }

  @Test
  public void testConvertValueForSpecificDataTypes_DateLogicalType() {
    // Test value: epoch days for 2023-01-01
    int epochDays = 19358;
    Object result = HoodieAvroUtils.convertValueForSpecificDataTypes(DATE_SCHEMA, epochDays, false);
    assertNotNull(result);
    assertTrue(result instanceof LocalDate);
    assertEquals(LocalDate.of(2023, 1, 1), result);
  }

  @Test
  public void testConvertValueForSpecificDataTypes_TimestampMillis_Enabled() {
    // Test value: milliseconds for 2023-01-01 00:00:00
    long millis = 1672560000000L;
    Object result = HoodieAvroUtils.convertValueForSpecificDataTypes(TS_MILLIS_SCHEMA, millis, true);
    assertNotNull(result);
    assertTrue(result instanceof Timestamp);
    assertEquals(new Timestamp(millis), result);
  }

  @Test
  public void testConvertValueForSpecificDataTypes_TimestampMillis_Disabled() {
    long millis = 1672560000000L;
    Object result = HoodieAvroUtils.convertValueForSpecificDataTypes(TS_MILLIS_SCHEMA, millis, false);
    assertEquals(millis, result);
  }

  @Test
  public void testConvertValueForSpecificDataTypes_TimestampMicros_Enabled() {
    // Test value: microseconds for 2023-01-01 00:00:00
    long micros = 1672560000000000L;
    Object result = HoodieAvroUtils.convertValueForSpecificDataTypes(TS_MICROS_SCHEMA, micros, true);
    assertNotNull(result);
    assertTrue(result instanceof Timestamp);
    assertEquals(new Timestamp(micros / 1000), result);
  }

  @Test
  public void testConvertValueForSpecificDataTypes_DecimalBytes() {
    // Create decimal schema with precision=10, scale=2
    Schema decimalSchema = HoodieSchema.createDecimal(10, 2).toAvroSchema();

    // Create test value: 1234.56
    BigDecimal expectedDecimal = new BigDecimal("1234.56");
    ByteBuffer byteBuffer = ByteBuffer.wrap(expectedDecimal.unscaledValue().toByteArray());
    Object result = HoodieAvroUtils.convertValueForSpecificDataTypes(decimalSchema, byteBuffer, false);
    assertNotNull(result);
    assertTrue(result instanceof BigDecimal);
    assertEquals(expectedDecimal, result);
  }

  @Test
  public void testConvertValueForSpecificDataTypes_NonLogicalType() {
    // Test with non-logical type (plain string) - should return unchanged
    Schema stringSchema = Schema.create(Schema.Type.STRING);
    String testValue = "test_string";
    Object result = HoodieAvroUtils.convertValueForSpecificDataTypes(stringSchema, testValue, false);
    assertEquals(testValue, result);
  }

  @Test
  public void testConvertValueForSpecificDataTypes_UnionWithNull() {
    // Test with union type containing null
    Schema nullableDateSchema = HoodieSchema.createNullable(HoodieSchema.createDate()).toAvroSchema();

    // Test with non-null value
    int epochDays = 19358; // 2023-01-01
    Object result = HoodieAvroUtils.convertValueForSpecificDataTypes(nullableDateSchema, epochDays, false);
    assertNotNull(result);
    assertTrue(result instanceof LocalDate);
    assertEquals(LocalDate.of(2023, 1, 1), result);
  }

  @Test
  public void testConvertBytesToBigDecimalWithHoodieSchema() {
    HoodieSchema decimalSchema = HoodieSchema.createDecimal(10, 2);
    BigDecimal expected = new BigDecimal("1234.56");
    assertEquals(expected,
        HoodieAvroUtils.convertBytesToBigDecimal(expected.unscaledValue().toByteArray(), decimalSchema));
  }

  @Test
  public void testConvertBytesToBigDecimalWithNonDecimalHoodieSchema() {
    HoodieSchema stringSchema = HoodieSchema.create(HoodieSchemaType.STRING);
    assertThrows(IllegalArgumentException.class, () ->
        HoodieAvroUtils.convertBytesToBigDecimal(new byte[] {0x01}, stringSchema));
  }

  @Test
  public void testConvertBytesToBigDecimalWithNullHoodieSchema() {
    assertThrows(IllegalArgumentException.class, () ->
        HoodieAvroUtils.convertBytesToBigDecimal(new byte[] {0x01}, (HoodieSchema) null));
  }

  /**
   * Cross-Avro-version invariant for ordering-value extraction: a record whose timestamp/date field
   * holds the java.time form (Avro 1.12.1 fast reader) must yield the same comparable ordering value
   * as one holding the primitive form (Avro 1.12.0 / 1.11.x). Without this property,
   * {@code DefaultHoodieRecordPayload.compareOrderingVal} throws ClassCastException when one side of
   * the comparison was read via Avro 1.12.1 and the other built from a Long (which is what Hudi's
   * Spark→Avro serializer always produces).
   */
  @Test
  public void testGetNestedFieldValOrderingInvariantAcrossAvroVersions() {
    String schemaStr = "{\"type\":\"record\",\"name\":\"r\",\"fields\":["
        + "{\"name\":\"id\",\"type\":\"string\"},"
        + "{\"name\":\"ts\",\"type\":{\"type\":\"long\",\"logicalType\":\"timestamp-micros\"}},"
        + "{\"name\":\"d\",\"type\":{\"type\":\"int\",\"logicalType\":\"date\"}}]}";
    Schema schema = new Schema.Parser().parse(schemaStr);

    GenericRecord avro111Form = new GenericData.Record(schema);
    avro111Form.put("id", "k");
    avro111Form.put("ts", FIXTURE_EPOCH_MICROS);
    avro111Form.put("d", FIXTURE_EPOCH_DAY);

    GenericRecord avro112Form = new GenericData.Record(schema);
    avro112Form.put("id", "k");
    avro112Form.put("ts", FIXTURE_MICROS_INSTANT);
    avro112Form.put("d", FIXTURE_LOCAL_DATE);

    Object ts111 = HoodieAvroUtils.getNestedFieldVal(avro111Form, "ts", true, false);
    Object ts112 = HoodieAvroUtils.getNestedFieldVal(avro112Form, "ts", true, false);
    assertEquals(ts111, ts112);
    // ordering compareTo must be symmetric and produce 0 — this is exactly what
    // DefaultHoodieRecordPayload.compareOrderingVal relies on.
    assertEquals(0, ((Comparable<Object>) ts111).compareTo(ts112));
    assertEquals(0, ((Comparable<Object>) ts112).compareTo(ts111));

    Object d111 = HoodieAvroUtils.getNestedFieldVal(avro111Form, "d", true, false);
    Object d112 = HoodieAvroUtils.getNestedFieldVal(avro112Form, "d", true, false);
    assertEquals(d111, d112);
    assertEquals(0, ((Comparable<Object>) d111).compareTo(d112));
  }

  /**
   * Cross-Avro-version invariant for {@link HoodieAvroUtils#rewritePrimaryType}: schema-evolution
   * paths that legacy-cast {@code (Integer) oldValue} / {@code (Long) oldValue} (e.g. ALTER COLUMN
   * TYPE from date → string, or timestamp-millis → timestamp-micros) must accept the java.time
   * form (Avro 1.12.1 fast reader) as well as the primitive form (Avro 1.12.0 / 1.11.x), since the
   * on-disk byte format is identical and a Spark 4.1 reader can be evolving records written by any
   * version.
   */
  @Test
  public void testRewritePrimaryTypeCrossAvroVersion() {
    Schema stringSchema = Schema.create(Schema.Type.STRING);
    Schema longSchema = Schema.create(Schema.Type.LONG);
    Schema floatSchema = Schema.create(Schema.Type.FLOAT);
    Schema doubleSchema = Schema.create(Schema.Type.DOUBLE);

    // For each (oldSchema, target newSchema), both the primitive and java.time inputs must yield the
    // same rewritten value — same on-disk semantics, no divergence between Spark profiles.
    assertRewriteEquivalent(DATE_SCHEMA, stringSchema, FIXTURE_EPOCH_DAY, FIXTURE_LOCAL_DATE);
    assertRewriteEquivalent(DATE_SCHEMA, longSchema, FIXTURE_EPOCH_DAY, FIXTURE_LOCAL_DATE);
    assertRewriteEquivalent(DATE_SCHEMA, floatSchema, FIXTURE_EPOCH_DAY, FIXTURE_LOCAL_DATE);
    assertRewriteEquivalent(DATE_SCHEMA, doubleSchema, FIXTURE_EPOCH_DAY, FIXTURE_LOCAL_DATE);

    assertRewriteEquivalent(TS_MILLIS_SCHEMA, stringSchema, FIXTURE_EPOCH_MILLIS, FIXTURE_MILLIS_INSTANT);
    assertRewriteEquivalent(TS_MILLIS_SCHEMA, floatSchema, FIXTURE_EPOCH_MILLIS, FIXTURE_MILLIS_INSTANT);
    assertRewriteEquivalent(TS_MILLIS_SCHEMA, doubleSchema, FIXTURE_EPOCH_MILLIS, FIXTURE_MILLIS_INSTANT);

    // In-place logical-type changes: the LONG → LONG branches in rewritePrimaryType explicitly cast
    // to (Long) and would fail on Instant / LocalDateTime under Avro 1.12.1.
    assertRewriteEquivalent(TS_MILLIS_SCHEMA, TS_MICROS_SCHEMA, FIXTURE_EPOCH_MILLIS, FIXTURE_MILLIS_INSTANT);
    assertRewriteEquivalent(TS_MICROS_SCHEMA, TS_MILLIS_SCHEMA, FIXTURE_EPOCH_MICROS, FIXTURE_MICROS_INSTANT);
    assertRewriteEquivalent(LOCAL_TS_MILLIS_SCHEMA, LOCAL_TS_MICROS_SCHEMA, FIXTURE_EPOCH_MILLIS, FIXTURE_LOCAL_DT_MILLIS);
    assertRewriteEquivalent(LOCAL_TS_MICROS_SCHEMA, LOCAL_TS_MILLIS_SCHEMA, FIXTURE_EPOCH_MICROS, FIXTURE_LOCAL_DT_MICROS);
  }

  private static void assertRewriteEquivalent(Schema oldSchema, Schema newSchema,
                                              Object avro111Value, Object avro112Value) {
    assertEquals(HoodieAvroUtils.rewritePrimaryType(avro111Value, oldSchema, newSchema),
        HoodieAvroUtils.rewritePrimaryType(avro112Value, oldSchema, newSchema));
  }

  @Test
  public void testReWriteAvroRecordWithNewSchema() {
    Schema nestedSchema = new Schema.Parser().parse(SCHEMA_WITH_NESTED_FIELD_STR);
    GenericRecord rec3 = new GenericData.Record(nestedSchema);
    rec3.put("firstname", "person1");
    rec3.put("lastname", "person2");
    GenericRecord studentRecord = new GenericData.Record(rec3.getSchema().getField("student").schema());
    studentRecord.put("firstnameNested", "person3");
    studentRecord.put("lastnameNested", "person4");
    rec3.put("student", studentRecord);

    Schema nestedSchemaRename = new Schema.Parser().parse(SCHEMA_WITH_NESTED_FIELD_RENAMED);
    Map<String, String> colRenames = new HashMap<>();
    colRenames.put("fn", "firstname");
    colRenames.put("ln", "lastname");
    colRenames.put("ss", "student");
    colRenames.put("ss.fnn", "firstnameNested");
    colRenames.put("ss.lnn", "lastnameNested");
    GenericRecord studentRecordRename = HoodieAvroUtils.rewriteRecordWithNewSchema(rec3, nestedSchemaRename, colRenames);
    Assertions.assertTrue(GenericData.get().validate(nestedSchemaRename, studentRecordRename));
    Assertions.assertEquals("person1", studentRecordRename.get("fn"));
    Assertions.assertEquals("person2",  studentRecordRename.get("ln"));
    Assertions.assertEquals("person3", ((GenericRecord) studentRecordRename.get("ss")).get("fnn"));
    Assertions.assertEquals("person4",  ((GenericRecord) studentRecordRename.get("ss")).get("lnn"));
  }

  @Test
  public void testReWriteAvroRecordWithSwappedNames() {
    Schema origNestedSchema = new Schema.Parser().parse(SCHEMA_WITH_NESTED_FIELD_STR);
    GenericRecord rec = new GenericData.Record(origNestedSchema);
    rec.put("firstname", "John");
    rec.put("lastname",  "Doe");

    GenericRecord student = new GenericData.Record(
        origNestedSchema.getField("student").schema());
    student.put("firstnameNested", "Albert");
    student.put("lastnameNested",  "Einstein");
    rec.put("student", student);

    final String SCHEMA_WITH_SWAPPED_NAMES =
        "{\"name\":\"MyClass\",\"type\":\"record\",\"namespace\":\"com.acme.avro\",\"fields\":["
            +   "{\"name\":\"fn\",\"type\":\"string\"},"
            +   "{\"name\":\"firstname\",\"type\":\"string\"},"
            +   "{\"name\":\"student\",\"type\":{\"name\":\"student\",\"type\":\"record\",\"fields\":["
            +     "{\"name\":\"fnn\",\"type\":[\"null\",\"string\"],\"default\":null},"
            +     "{\"name\":\"firstnameNested\",\"type\":[\"null\",\"string\"],\"default\":null}]}}]}";

    Schema swappedSchema = new Schema.Parser().parse(SCHEMA_WITH_SWAPPED_NAMES);

    Map<String, String> renames = new HashMap<>();
    renames.put("fn", "firstname");
    renames.put("firstname", "lastname");
    renames.put("student.fnn", "firstnameNested");
    renames.put("student.firstnameNested", "lastnameNested");

    GenericRecord rewritten = HoodieAvroUtils.rewriteRecordWithNewSchema(rec, swappedSchema, renames);
    Assertions.assertTrue(GenericData.get().validate(swappedSchema, rewritten));
    Assertions.assertEquals("Albert", ((GenericRecord) rewritten.get("student")).get("fnn"));
    Assertions.assertEquals("Einstein",  ((GenericRecord) rewritten.get("student")).get("firstnameNested"));
    Assertions.assertEquals("John", rewritten.get("fn"));
    Assertions.assertEquals("Doe",  rewritten.get("firstname"));
  }

  @Test
  public void testConvertDaysToDate() {
    Date now = new Date(System.currentTimeMillis());
    int days = HoodieAvroUtils.fromJavaDate(now);
    assertEquals(now.toLocalDate(), HoodieAvroUtils.toJavaDate(days).toLocalDate());
  }

  @Test
  public void testSanitizeName() {
    assertEquals("__23456", sanitizeName("123456"));
    assertEquals("abcdef", sanitizeName("abcdef"));
    assertEquals("_1", sanitizeName("_1"));
    assertEquals("a*bc", sanitizeName("a.bc", "*"));
    assertEquals("abcdef___", sanitizeName("abcdef_."));
    assertEquals("__ab__cd__", sanitizeName("1ab*cd?"));
  }

  @Test
  public void testWrapAndUnwrapAvroValues() throws IOException {
    Schema schema = new Schema.Parser().parse(SCHEMA_WITH_AVRO_TYPES_STR);
    GenericRecord record = new GenericData.Record(schema);
    Map<String, Class> expectedWrapperClass = new HashMap<>();

    record.put("booleanField", true);
    expectedWrapperClass.put("booleanField", BooleanWrapper.class);
    record.put("intField", 698);
    expectedWrapperClass.put("intField", IntWrapper.class);
    record.put("longField", 192485030493L);
    expectedWrapperClass.put("longField", LongWrapper.class);
    record.put("floatField", 18.125f);
    expectedWrapperClass.put("floatField", FloatWrapper.class);
    record.put("doubleField", 94385932.342104);
    expectedWrapperClass.put("doubleField", DoubleWrapper.class);
    record.put("bytesField", ByteBuffer.wrap(new byte[] {1, 20, 0, 60, 2, 108}));
    expectedWrapperClass.put("bytesField", BytesWrapper.class);
    record.put("stringField", "abcdefghijk");
    expectedWrapperClass.put("stringField", StringWrapper.class);
    record.put("decimalField", ByteBuffer.wrap(getUTF8Bytes("9213032.4966")));
    expectedWrapperClass.put("decimalField", BytesWrapper.class);
    record.put("timeMillisField", 57996136);
    expectedWrapperClass.put("timeMillisField", IntWrapper.class);
    record.put("timeMicrosField", 57996136930L);
    expectedWrapperClass.put("timeMicrosField", LongWrapper.class);
    record.put("timestampMillisField", 1690828731156L);
    expectedWrapperClass.put("timestampMillisField", LongWrapper.class);
    record.put("timestampMicrosField", 1690828731156982L);
    expectedWrapperClass.put("timestampMicrosField", LongWrapper.class);
    record.put("localTimestampMillisField", 1690828731156L);
    expectedWrapperClass.put("localTimestampMillisField", LongWrapper.class);
    record.put("localTimestampMicrosField", 1690828731156982L);
    expectedWrapperClass.put("localTimestampMicrosField", LongWrapper.class);

    GenericDatumWriter<GenericRecord> writer = new GenericDatumWriter<>(schema);
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(baos, null);
    writer.write(record, encoder);
    encoder.flush();
    byte[] data = baos.toByteArray();

    GenericDatumReader<GenericRecord> reader = new GenericDatumReader<>(schema);
    BinaryDecoder decoder = DecoderFactory.get().binaryDecoder(data, 0, data.length, null);
    GenericRecord deserializedRecord = reader.read(null, decoder);
    Map<String, Object> fieldValueMapping = deserializedRecord.getSchema().getFields().stream()
        // filtering out nested record field
        .filter(field -> !field.schema().getType().equals(Schema.Type.UNION))
        .collect(Collectors.toMap(
            Schema.Field::name,
            field -> deserializedRecord.get(field.name())
        ));

    for (String fieldName : fieldValueMapping.keySet()) {
      Object value = fieldValueMapping.get(fieldName);
      Object wrapperValue = wrapValueIntoAvro((Comparable) value);
      assertTrue(expectedWrapperClass.get(fieldName).isInstance(wrapperValue));
      if (value instanceof Utf8) {
        assertEquals(value.toString(), ((GenericRecord) wrapperValue).get(0));
        assertEquals(value.toString(), unwrapAvroValueWrapper(wrapperValue));
      } else {
        assertEquals(value, ((GenericRecord) wrapperValue).get(0));
        assertEquals(value, unwrapAvroValueWrapper(wrapperValue));
      }
    }
  }

  @Test
  public void testConvertingGenericDataCompare() {
    Schema schema = new Schema.Parser().parse(SCHEMA_WITH_AVRO_TYPES_STR);
    // create two records with same values
    GenericRecord record1 = new GenericData.Record(schema);
    record1.put("booleanField", true);
    record1.put("intField", 698);
    record1.put("longField", 192485030493L);
    record1.put("floatField", 18.125f);
    record1.put("doubleField", 94385932.342104);
    record1.put("bytesField", new byte[] {1, 20, 0, 60, 2, 108});
    record1.put("stringField", "abcdefghijk");
    record1.put("decimalField", getUTF8Bytes("9213032.4966"));
    record1.put("timeMillisField", 57996136);
    record1.put("timeMicrosField", 57996136930L);
    record1.put("timestampMillisField", 1690828731156L);
    record1.put("timestampMicrosField", 1690828731156982L);
    record1.put("localTimestampMillisField", 1690828731156L);
    record1.put("localTimestampMicrosField", 1690828731156982L);

    GenericRecord record2 = new GenericData.Record(schema);
    record2.put("booleanField", true);
    record2.put("intField", 698);
    record2.put("longField", 192485030493L);
    record2.put("floatField", 18.125f);
    record2.put("doubleField", 94385932.342104);
    record2.put("bytesField", new byte[] {1, 20, 0, 60, 2, 108});
    record2.put("stringField", "abcdefghijk");
    record2.put("decimalField", getUTF8Bytes("9213032.4966"));
    record2.put("timeMillisField", 57996136);
    record2.put("timeMicrosField", 57996136930L);
    record2.put("timestampMillisField", 1690828731156L);
    record2.put("timestampMicrosField", 1690828731156982L);
    record2.put("localTimestampMillisField", 1690828731156L);
    record2.put("localTimestampMicrosField", 1690828731156982L);

    // get schema of each field in SCHEMA_WITH_AVRO_TYPES
    List<Schema> fieldSchemas = schema.getFields().stream().map(Schema.Field::schema).collect(Collectors.toList());
    // compare each field in SCHEMA_WITH_AVRO_TYPES
    for (int i = 0; i < fieldSchemas.size(); i++) {
      assertEquals(0, ConvertingGenericData.INSTANCE.compare(record1.get(i), record2.get(i), fieldSchemas.get(i)));
    }
  }

  public static Stream<Arguments> javaValueParams() {
    Object[][] data =
        new Object[][] {
            {new Timestamp(1690766971000L), TimestampMicrosWrapper.class},
            {new Date(1672560000000L), DateWrapper.class},
            {LocalDate.of(2023, 1, 1), LocalDateWrapper.class},
            {new BigDecimal("12345678901234.2948"), DecimalWrapper.class}
        };
    return Stream.of(data).map(Arguments::of);
  }

  @ParameterizedTest
  @MethodSource("javaValueParams")
  public void testWrapAndUnwrapJavaValues(Comparable value, Class expectedWrapper) {
    Object wrapperValue = wrapValueIntoAvro(value);
    assertTrue(expectedWrapper.isInstance(wrapperValue));
    if (value instanceof Timestamp) {
      assertEquals(((Timestamp) value).getTime() * 1000L,
          ((GenericRecord) wrapperValue).get(0));
      assertEquals(((Timestamp) value).getTime(),
          ((Timestamp) unwrapAvroValueWrapper(wrapperValue)).getTime());
    } else if (value instanceof Date) {
      assertEquals((int) ChronoUnit.DAYS.between(
              LocalDate.ofEpochDay(0), ((Date) value).toLocalDate()),
          ((GenericRecord) wrapperValue).get(0));
      assertEquals(((Date)value).toString(), ((Date)unwrapAvroValueWrapper(wrapperValue)).toString());
    } else if (value instanceof LocalDate) {
      assertEquals((int) ChronoUnit.DAYS.between(LocalDate.ofEpochDay(0), (LocalDate) value),
          ((GenericRecord) wrapperValue).get(0));
      assertEquals(value, unwrapAvroValueWrapper(wrapperValue));
    } else {
      assertEquals("0.000000000000000",
          ((BigDecimal) value)
              .subtract((BigDecimal) unwrapAvroValueWrapper(wrapperValue)).toPlainString());
    }
  }

  @Test
  void testSafeAvroToJsonStringMissingRequiredField() {
    Schema schema = new Schema.Parser().parse(EXAMPLE_SCHEMA);
    GenericRecord record = new GenericData.Record(schema);
    record.put("non_pii_col", "val1");
    record.put("pii_col", "val2");
    record.put("timestamp", 3.5);
    String jsonString = HoodieAvroUtils.safeAvroToJsonString(record);
    assertEquals("{\"timestamp\": 3.5, \"_row_key\": null, \"non_pii_col\": \"val1\", \"pii_col\": \"val2\"}", jsonString);
  }

  @Test
  void testSafeAvroToJsonStringBadDataType() {
    Schema schema = new Schema.Parser().parse(EXAMPLE_SCHEMA);
    GenericRecord record = new GenericData.Record(schema);
    record.put("non_pii_col", "val1");
    record.put("_row_key", "key");
    record.put("pii_col", "val2");
    record.put("timestamp", "foo");
    String jsonString = HoodieAvroUtils.safeAvroToJsonString(record);
    assertEquals("{\"timestamp\": \"foo\", \"_row_key\": \"key\", \"non_pii_col\": \"val1\", \"pii_col\": \"val2\"}", jsonString);
  }

  @Test
  void testConvertBytesToFixed() {
    Random rand = new Random();
    //size calculated using InternalSchemaConverter.computeMinBytesForPrecision
    testConverBytesToFixedHelper(rand.nextDouble(), 13, 7, 6);
    testConverBytesToFixedHelper(rand.nextDouble(), 4, 2, 2);
    testConverBytesToFixedHelper(rand.nextDouble(), 32, 12, 14);
  }

  private static void testConverBytesToFixedHelper(double value, int precision, int scale, int size) {
    BigDecimal decfield = BigDecimal.valueOf(value * Math.pow(10, precision - scale))
        .setScale(scale, RoundingMode.HALF_UP).round(new MathContext(precision, RoundingMode.HALF_UP));
    byte[] encodedDecimal = decfield.unscaledValue().toByteArray();
    Schema fixedSchema = new Schema.Parser().parse("{\"type\": \"record\",\"name\": \"testrec\",\"fields\": [{\"name\": \"decfield\", \"type\": {\"type\": \"fixed\", \"name\": \"idk\","
        + " \"logicalType\": \"decimal\", \"precision\": " + precision + ", \"scale\": " + scale + ", \"size\": " + size + "}}]}").getFields().get(0).schema();
    GenericData.Fixed fixed = (GenericData.Fixed) HoodieAvroUtils.convertBytesToFixed(encodedDecimal, fixedSchema);
    BigDecimal after = new Conversions.DecimalConversion().fromFixed(fixed, fixedSchema, fixedSchema.getLogicalType());
    assertEquals(decfield, after);
  }

  @Test
  void testCreateFullName() {
    String result = HoodieAvroUtils.createFullName(new ArrayDeque<>(Arrays.asList("a", "b", "c")));
    String resultSingle = HoodieAvroUtils.createFullName(new ArrayDeque<>(Collections.singletonList("a")));
    String resultEmpty = HoodieAvroUtils.createFullName(new ArrayDeque<>());
    assertEquals("c.b.a", result);
    assertEquals("a", resultSingle);
    assertEquals("", resultEmpty);
  }

  @Test
  public void testCreateNamePrefix() {
    assertNull(HoodieAvroUtils.createNamePrefix(true, new ArrayDeque<>(Collections.singletonList("field1"))));
    assertEquals("field1", HoodieAvroUtils.createNamePrefix(false, new ArrayDeque<>(Collections.singletonList("field1"))));
    assertNull(HoodieAvroUtils.createNamePrefix(false, new ArrayDeque<>()));
    assertEquals("parent.child", HoodieAvroUtils.createNamePrefix(false, new ArrayDeque<>(Arrays.asList("child", "parent"))));
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testGetSortColumnValuesWithPartitionPathAndRecordKey(boolean suffixRecordKey) {
    Schema schema = new Schema.Parser().parse(EXAMPLE_SCHEMA);
    GenericRecord record = new GenericData.Record(schema);
    record.put("non_pii_col", "val1");
    record.put("pii_col", "val2");
    record.put("timestamp", 3.5);
    HoodieRecordPayload avroPayload = new RewriteAvroPayload(record);
    HoodieAvroRecord avroRecord = new HoodieAvroRecord(new HoodieKey("record1", "partition1"), avroPayload);

    String[] userSortColumns = new String[] {"non_pii_col", "timestamp"};
    Object[] sortColumnValues = HoodieAvroUtils.getSortColumnValuesWithPartitionPathAndRecordKey(avroRecord, userSortColumns, HoodieSchema.parse(EXAMPLE_SCHEMA), suffixRecordKey, true);
    if (suffixRecordKey) {
      assertArrayEquals(new Object[] {"partition1", "val1", 3.5, "record1"}, sortColumnValues);
    } else {
      assertArrayEquals(new Object[] {"partition1", "val1", 3.5}, sortColumnValues);
    }
  }

  @Test
  void testGetRecordColumnValues() {
    Schema schema = new Schema.Parser().parse(SCHEMA_WITH_NESTED_FIELD_STR);
    GenericRecord student = new GenericData.Record(schema.getField("student").schema());
    student.put("lastnameNested", "nested-last");
    GenericRecord record = new GenericData.Record(schema);
    record.put("firstname", "first");
    record.put("lastname", "last");
    record.put("student", student);
    HoodieRecordPayload avroPayload = new RewriteAvroPayload(record);
    HoodieAvroRecord avroRecord = new HoodieAvroRecord(new HoodieKey("record1", "partition1"), avroPayload);
    HoodieSchema hoodieSchema = HoodieSchema.parse(SCHEMA_WITH_NESTED_FIELD_STR);

    // A nested column resolves through the intermediate record; a missing column yields null rather than
    // throwing because getRecordColumnValues hardcodes returnNullIfNotFound.
    assertArrayEquals(new Object[] {"first", "nested-last", null}, HoodieAvroUtils.getRecordColumnValues(
        avroRecord, new String[] {"firstname", "student.lastnameNested", "missing_col"}, hoodieSchema, false));

    // A null intermediate record and a non-record intermediate both yield null instead of throwing.
    record.put("student", null);
    assertArrayEquals(new Object[] {null, null}, HoodieAvroUtils.getRecordColumnValues(
        avroRecord, new String[] {"student.lastnameNested", "firstname.nested"}, hoodieSchema, false));
  }

  @Test
  void testGetRecordColumnValuesInternsSchema() {
    HoodieSchema interned = HoodieAvroSchemaCache.intern(new Schema.Parser().parse(EXAMPLE_SCHEMA));
    GenericRecord record = new GenericData.Record(interned.toAvroSchema());
    record.put("timestamp", 3.5);
    record.put("_row_key", "record1");
    record.put("non_pii_col", "val1");
    record.put("pii_col", "val2");
    HoodieAvroRecord avroRecord = new HoodieAvroRecord(
        new HoodieKey("record1", "partition1"), new OverwriteWithLatestAvroPayload(record, 0));

    // A freshly parsed, equal-but-distinct schema must resolve to the interned instance so the payload hands back
    // the record it holds; without the intern it re-serializes and the string comes back as Utf8, not String.
    Object[] columnValues = HoodieAvroUtils.getRecordColumnValues(
        avroRecord, new String[] {"non_pii_col"}, HoodieSchema.parse(EXAMPLE_SCHEMA), false);
    assertInstanceOf(String.class, columnValues[0]);
    assertEquals("val1", columnValues[0]);
  }

  private static Stream<Arguments> recordNeedsRewriteForExtendedAvroTypePromotion() {
    Schema decimal1 = LogicalTypes.decimal(12, 2).addToSchema(Schema.create(Schema.Type.BYTES));
    Schema decimal2 = LogicalTypes.decimal(10, 2).addToSchema(Schema.create(Schema.Type.BYTES));
    Schema dateSchema = LogicalTypes.date().addToSchema(Schema.create(Schema.Type.INT));
    Schema doubleSchema = Schema.create(Schema.Type.DOUBLE);
    Schema intSchema = Schema.create(Schema.Type.INT);
    Schema longSchema = Schema.create(Schema.Type.LONG);
    Schema floatSchema = Schema.create(Schema.Type.FLOAT);
    Schema stringSchema = Schema.create(Schema.Type.STRING);

    Schema recordSchema1 = Schema.createRecord("record1", null, "com.example", false,
        Arrays.asList(new Schema.Field("decimalField", decimal1, null, null),
            new Schema.Field("doubleField", doubleSchema, null, null)));

    Schema recordSchema2 = Schema.createRecord("record2", null, "com.example2", false,
        Arrays.asList(new Schema.Field("decimalField", decimal1, null, null),
            new Schema.Field("doubleField", doubleSchema, null, null)));

    return Stream.of(
        Arguments.of(intSchema, longSchema, false),
        Arguments.of(intSchema, floatSchema, false),
        Arguments.of(longSchema, intSchema, true),
        Arguments.of(longSchema, floatSchema, false),
        Arguments.of(decimal1, decimal2, true),
        // a decimal of the same precision and scale that is stored differently
        Arguments.of(bytesDecimal(10, 2), fixedDecimal(10, 2, 5), true),
        Arguments.of(fixedDecimal(10, 2, 5), bytesDecimal(10, 2), true),
        Arguments.of(fixedDecimal(10, 2, 5), fixedDecimal(10, 2, 8), true),
        Arguments.of(decimalRecordSchema(bytesDecimal(10, 2)), decimalRecordSchema(fixedDecimal(10, 2, 5)), true),
        Arguments.of(decimalRecordSchema(fixedDecimal(10, 2, 5)), decimalRecordSchema(fixedDecimal(10, 2, 5)), false),
        Arguments.of(doubleSchema, decimal1, true),
        Arguments.of(decimal1, doubleSchema, true),
        Arguments.of(intSchema, stringSchema, true),
        Arguments.of(longSchema, doubleSchema, false),
        Arguments.of(intSchema, doubleSchema, false),
        Arguments.of(longSchema, stringSchema, true),
        Arguments.of(floatSchema, stringSchema, true),
        Arguments.of(doubleSchema, stringSchema, true),
        Arguments.of(decimal1, stringSchema, true),
        Arguments.of(stringSchema, decimal2, true),
        Arguments.of(stringSchema, intSchema, true),
        Arguments.of(floatSchema, doubleSchema, true),
        Arguments.of(doubleSchema, floatSchema, true),
        Arguments.of(recordSchema1, recordSchema2, false),
        Arguments.of(dateSchema, stringSchema, true)
    );
  }

  @ParameterizedTest
  @MethodSource
  void recordNeedsRewriteForExtendedAvroTypePromotion(Schema writerSchema, Schema readerSchema, boolean expected) {
    boolean result = HoodieAvroUtils.recordNeedsRewriteForExtendedAvroTypePromotion(writerSchema, readerSchema);
    assertEquals(expected, result);
  }

  /**
   * Utility class for generating random GenericRecord instances.
   */
  private static class AvroTestUtils {
    private static final Random RANDOM = new Random(42);

    /**
     * Generate a list of random GenericRecord instances
     */
    public static List<GenericRecord> generateRandomRecords(Schema schema, int count) {
      List<GenericRecord> records = new ArrayList<>();
      for (int i = 0; i < count; i++) {
        records.add(generateRandomRecord(schema));
      }
      return records;
    }

    /**
     * Generate a random GenericRecord for the given schema
     */
    public static GenericRecord generateRandomRecord(Schema schema) {
      GenericRecord record = new GenericData.Record(schema);
      for (Schema.Field field : schema.getFields()) {
        Object value = generateRandomValue(field.schema(), field.defaultVal());
        record.put(field.pos(), value);
      }
      return record;
    }

    /**
     * Generate a random value for the given schema type
     */
    private static Object generateRandomValue(Schema schema, Object defaultValue) {
      // CASE 1: Handle default value
      if (defaultValue != null
          && !(defaultValue instanceof JsonProperties.Null)
          && RANDOM.nextBoolean()) {
        return defaultValue;
      }
      // Handle Union type.
      Schema actualSchema = schema;
      try {
        actualSchema = getNonNullTypeFromUnion(schema);
      } catch (Exception e) {
        // If we can't resolve the schema, just use the original
        // Op.
      }
      // CASE 2: Handle different types
      switch (actualSchema.getType()) {
        case NULL:
          return null;
        case BOOLEAN:
          return RANDOM.nextBoolean();
        case INT:
          return RANDOM.nextInt(1000);
        case LONG:
          return RANDOM.nextLong() % 1000000L;
        case FLOAT:
          return RANDOM.nextFloat() * 100f;
        case DOUBLE:
          return RANDOM.nextDouble() * 1000.0;
        case STRING:
          return "test_string_" + RANDOM.nextInt(1000);
        case BYTES:
          byte[] bytes = new byte[RANDOM.nextInt(10) + 1];
          RANDOM.nextBytes(bytes);
          return ByteBuffer.wrap(bytes);
        case RECORD:
          return generateRandomRecord(actualSchema);
        case ENUM:
          List<String> symbols = actualSchema.getEnumSymbols();
          return new GenericData.EnumSymbol(actualSchema, symbols.get(RANDOM.nextInt(symbols.size())));
        case ARRAY:
          List<Object> array = new ArrayList<>();
          int arraySize = RANDOM.nextInt(3) + 1;
          for (int i = 0; i < arraySize; i++) {
            array.add(generateRandomValue(actualSchema.getElementType(), null));
          }
          return array;
        case MAP:
          Map<String, Object> map = new HashMap<>();
          int mapSize = RANDOM.nextInt(3) + 1;
          for (int i = 0; i < mapSize; i++) {
            map.put("key_" + i, generateRandomValue(actualSchema.getValueType(), null));
          }
          return map;
        case FIXED:
          byte[] fixedBytes = new byte[actualSchema.getFixedSize()];
          RANDOM.nextBytes(fixedBytes);
          return new GenericData.Fixed(actualSchema, fixedBytes);
        default:
          return null;
      }
    }
  }

  /**
   * Test convertToSpecificRecord with multiple random records for each type
   */
  @ParameterizedTest
  @MethodSource("provideAvroModelClasses")
  void testConvertToSpecificRecordMultipleRecords(Class<? extends SpecificRecord> recordClass) {
    Schema schema = SpecificData.get().getSchema(recordClass);
    List<GenericRecord> genericRecords = AvroTestUtils.generateRandomRecords(schema, 3);
    for (GenericRecord genericRecord : genericRecords) {
      Class<? extends SpecificRecordBase> specificRecordBaseClass
          = (Class<? extends SpecificRecordBase>) recordClass;
      SpecificRecord specificRecord =
          HoodieAvroUtils.convertToSpecificRecord(specificRecordBaseClass, genericRecord);
      assertEquals(recordClass, specificRecord.getClass());
      GenericRecord copied = (GenericRecord) GenericData.get().deepCopy(schema, specificRecord);
      assertEquals(genericRecord, copied);
    }
  }

  /**
   * Provide all the Avro model classes to test
   */
  static Stream<Arguments> provideAvroModelClasses() {
    return Stream.of(
        Arguments.of(HoodieRollbackPartitionMetadata.class),
        Arguments.of(HoodieSavepointPartitionMetadata.class),
        Arguments.of(HoodieWriteStat.class),
        Arguments.of(HoodieCleanPartitionMetadata.class),
        Arguments.of(HoodieCleanFileInfo.class),
        Arguments.of(HoodieActionInstant.class),
        Arguments.of(HoodieCompactionStrategy.class),
        Arguments.of(HoodieCompactionOperation.class),
        Arguments.of(HoodieFSPermission.class),
        Arguments.of(HoodiePath.class),
        Arguments.of(HoodieFileStatus.class),
        Arguments.of(HoodieBootstrapFilePartitionInfo.class),
        Arguments.of(HoodieCompactionPlan.class),
        Arguments.of(HoodieCleanerPlan.class),
        Arguments.of(HoodieCleanMetadata.class),
        Arguments.of(HoodieReplaceCommitMetadata.class),
        Arguments.of(HoodieSavepointMetadata.class),
        Arguments.of(HoodieMergeArchiveFilePlan.class),
        Arguments.of(HoodieRollbackMetadata.class),
        Arguments.of(HoodieBootstrapPartitionMetadata.class),
        Arguments.of(HoodieBootstrapIndexInfo.class),
        Arguments.of(HoodieIndexPlan.class),
        Arguments.of(HoodieRequestedReplaceMetadata.class),
        Arguments.of(HoodieRestoreMetadata.class),
        Arguments.of(HoodieRestorePlan.class),
        Arguments.of(HoodieRollbackPlan.class),
        Arguments.of(HoodieDeleteRecordList.class),
        Arguments.of(HoodieCommitMetadata.class)
    );
  }

  /**
   * Verifies convertToRecord: key/partition extraction from meta fields, ordering value from the
   * preCombine field, explicit partition-name override, and meta-field stripping via
   * schemaWithoutMetaFields.
   */
  @Test
  public void testConvertToRecord() throws IOException {
    Schema schema = new Schema.Parser().parse(EXAMPLE_SCHEMA_WITH_META_FIELDS);
    GenericRecord rec = new GenericData.Record(schema);
    rec.put("_hoodie_commit_time", "001");
    rec.put("_hoodie_commit_seqno", "001_1_1");
    rec.put("_hoodie_record_key", "key1");
    rec.put("_hoodie_partition_path", "2024/01/01");
    rec.put("_hoodie_file_name", "f1");
    rec.put("timestamp", 3.5);
    rec.put("_row_key", "key1");
    rec.put("non_pii_col", "val1");
    rec.put("pii_col", "val2");

    // key and partition come from the meta fields; ordering value from the preCombine field
    HoodieRecord<OverwriteWithLatestAvroPayload> record = HoodieAvroUtils.convertToRecord(
        rec, OverwriteWithLatestAvroPayload.class.getName(), new String[] {"timestamp"}, false);
    assertEquals(new HoodieKey("key1", "2024/01/01"), record.getKey());
    assertNull(record.getOperation());
    assertEquals(3.5, ((Double) record.getData().getOrderingValue()).doubleValue());

    // explicit partition name wins over the meta field; meta fields stripped from the payload
    HoodieSchema schemaWithoutMetaFields = HoodieSchema.parse(EXAMPLE_SCHEMA);
    HoodieRecord<OverwriteWithLatestAvroPayload> overridden = HoodieAvroUtils.convertToRecord(
        rec, OverwriteWithLatestAvroPayload.class.getName(), new String[] {"timestamp"}, false,
        Option.of("override_partition"), Option.of(schemaWithoutMetaFields));
    assertEquals(new HoodieKey("key1", "override_partition"), overridden.getKey());
    GenericRecord stripped =
        (GenericRecord) overridden.getData().getInsertValue(schemaWithoutMetaFields.toAvroSchema()).get();
    assertEquals(NUM_FIELDS_IN_EXAMPLE_SCHEMA, stripped.getSchema().getFields().size());
    assertEquals("key1", stripped.get("_row_key").toString());
  }

  /**
   * Verifies whether loaded avro version from pom.properties matches with implementation version from manifest
   */
  @Test
  void testAvroVersionMatchesLoadedAvroJar() {
    assertNotNull(HoodieAvroUtils.AVRO_VERSION);
    // the pom.properties lookup must agree with the jar that actually defines Schema
    assertEquals(Schema.class.getPackage().getImplementationVersion(), HoodieAvroUtils.AVRO_VERSION);
  }

  @Test
  void testAvroVersionChecksMatchLoadedAvroVersion() {
    assertTrue(HoodieAvroUtils.gteqAvro1_9());
    assertEquals(StringUtils.compareVersions(HoodieAvroUtils.AVRO_VERSION, "1.10") >= 0, HoodieAvroUtils.gteqAvro1_10());
    assertEquals(StringUtils.compareVersions(HoodieAvroUtils.AVRO_VERSION, "1.12") >= 0, HoodieAvroUtils.gteqAvro1_12());
  }

  @Test
  public void testCreateNewSchemaFromFieldsWithReference_NullSchema() {
    // This test should throw an IllegalArgumentException
    assertThrows(IllegalArgumentException.class, () -> HoodieAvroUtils.createNewSchemaFromFieldsWithReference(null, Collections.emptyList()));
  }

  @Test
  public void testCreateNewSchemaFromFieldsWithReference_NullObjectProps() {
    // Create a schema without any object properties
    String schemaStr = "{ \"type\": \"record\", \"name\": \"TestRecord\", \"fields\": [] }";
    Schema schema = new Schema.Parser().parse(schemaStr);

    // Ensure getObjectProps returns null by mocking or creating a schema without props
    Schema newSchema = HoodieAvroUtils.createNewSchemaFromFieldsWithReference(schema, Collections.emptyList());

    // Validate the new schema
    assertEquals("TestRecord", newSchema.getName());
    assertEquals(0, newSchema.getFields().size());
  }

  @Test
  public void testCreateNewSchemaFromFieldsWithReference_WithObjectProps() {
    // Create a schema with object properties
    String schemaStr = "{ \"type\": \"record\", \"name\": \"TestRecord\", \"fields\": [], \"prop1\": \"value1\" }";
    Schema schema = new Schema.Parser().parse(schemaStr);

    // Add an object property to the schema
    schema.addProp("prop1", "value1");

    // Create new fields to add
    Schema.Field newField = new Schema.Field("newField", Schema.create(Schema.Type.STRING), null, (Object) null);
    Schema newSchema = HoodieAvroUtils.createNewSchemaFromFieldsWithReference(schema, Collections.singletonList(newField));

    // Validate the new schema
    assertEquals("TestRecord", newSchema.getName());
    assertEquals(1, newSchema.getFields().size());
    assertEquals("value1", newSchema.getProp("prop1"));
    assertEquals("newField", newSchema.getFields().get(0).name());
  }

  private static Schema bytesDecimal(int precision, int scale) {
    return LogicalTypes.decimal(precision, scale).addToSchema(Schema.create(Schema.Type.BYTES));
  }

  private static Schema fixedDecimal(int precision, int scale, int size) {
    return LogicalTypes.decimal(precision, scale).addToSchema(Schema.createFixed("amount_fixed", null, "hudi", size));
  }

  private static Schema decimalRecordSchema(Schema decimalSchema) {
    return Schema.createRecord("decimal_record", null, "hudi", false, Arrays.asList(
        new Schema.Field("amount", decimalSchema, null, null),
        new Schema.Field("nullable_amount", Schema.createUnion(Schema.create(Schema.Type.NULL), decimalSchema), null, JsonProperties.NULL_VALUE)));
  }

  private static Object toAvroDecimal(BigDecimal value, Schema decimalSchema) {
    Conversions.DecimalConversion conversion = new Conversions.DecimalConversion();
    return decimalSchema.getType() == Schema.Type.FIXED
        ? conversion.toFixed(value, decimalSchema, decimalSchema.getLogicalType())
        : conversion.toBytes(value, decimalSchema, decimalSchema.getLogicalType());
  }

  private static BigDecimal fromAvroDecimal(Object value, Schema decimalSchema) {
    Conversions.DecimalConversion conversion = new Conversions.DecimalConversion();
    return decimalSchema.getType() == Schema.Type.FIXED
        ? conversion.fromFixed((GenericData.Fixed) value, decimalSchema, decimalSchema.getLogicalType())
        : conversion.fromBytes(((ByteBuffer) value).duplicate(), decimalSchema, decimalSchema.getLogicalType());
  }

  private static Stream<Arguments> decimalRewrites() {
    return Stream.of(
        Arguments.of("bytes, scale widened", bytesDecimal(10, 2), bytesDecimal(12, 4)),
        Arguments.of("bytes, precision widened", bytesDecimal(10, 2), bytesDecimal(12, 2)),
        Arguments.of("fixed, scale and size widened", fixedDecimal(10, 2, 5), fixedDecimal(12, 4, 6)),
        Arguments.of("fixed, scale widened at the same size", fixedDecimal(10, 2, 5), fixedDecimal(11, 3, 5)),
        Arguments.of("fixed, size widened at the same scale", fixedDecimal(10, 2, 5), fixedDecimal(12, 2, 6)),
        Arguments.of("fixed to bytes, scale widened", fixedDecimal(10, 2, 5), bytesDecimal(12, 4)),
        Arguments.of("bytes to fixed, scale widened", bytesDecimal(10, 2), fixedDecimal(12, 4, 6)),
        Arguments.of("bytes to fixed at the same scale", bytesDecimal(10, 2), fixedDecimal(10, 2, 5)));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("decimalRewrites")
  public void testRewriteDecimalKeepsValue(String name, Schema oldDecimal, Schema newDecimal) {
    // the bytes of a decimal hold its unscaled value, so a record written with another scale has to be rescaled
    Schema oldSchema = decimalRecordSchema(oldDecimal);
    Schema newSchema = decimalRecordSchema(newDecimal);
    int newScale = ((LogicalTypes.Decimal) newDecimal.getLogicalType()).getScale();

    for (String value : Arrays.asList("11.25", "-11.25", "0.00", "12345678.91", "-12345678.91")) {
      BigDecimal decimal = new BigDecimal(value);
      GenericRecord record = new GenericData.Record(oldSchema);
      record.put("amount", toAvroDecimal(decimal, oldDecimal));
      record.put("nullable_amount", toAvroDecimal(decimal, oldDecimal));

      GenericRecord rewritten = HoodieAvroUtils.rewriteRecordWithNewSchema(record, newSchema);

      assertTrue(GenericData.get().validate(newSchema, rewritten));
      assertEquals(decimal.setScale(newScale), fromAvroDecimal(rewritten.get("amount"), newDecimal));
      assertEquals(decimal.setScale(newScale), fromAvroDecimal(rewritten.get("nullable_amount"), newDecimal));
    }

    GenericRecord record = new GenericData.Record(oldSchema);
    record.put("amount", toAvroDecimal(new BigDecimal("1.25"), oldDecimal));
    assertNull(HoodieAvroUtils.rewriteRecordWithNewSchema(record, newSchema).get("nullable_amount"));
  }

  @Test
  public void testRewriteBytesDecimalKeepsBufferPosition() {
    Schema oldDecimal = bytesDecimal(10, 2);
    Schema newDecimal = bytesDecimal(12, 4);
    // The unscaled value 1125 sits between other non-zero bytes of the backing array.
    // A read that ignores the position, the limit or the array offset of the buffer gives another value.
    byte[] unscaled = new BigDecimal("11.25").unscaledValue().toByteArray();
    byte[] backing = new byte[unscaled.length + 3];
    Arrays.fill(backing, (byte) 0x7F);
    System.arraycopy(unscaled, 0, backing, 2, unscaled.length);

    // the first buffer starts at position 2 of the array, the second is a slice with an array offset of 2
    ByteBuffer positioned = ByteBuffer.wrap(backing, 2, unscaled.length);
    ByteBuffer sliced = positioned.slice();
    assertEquals(2, sliced.arrayOffset());

    for (ByteBuffer buffer : Arrays.asList(positioned, sliced)) {
      int position = buffer.position();
      // rewrite twice, the second rewrite only gives the same value when the first one kept the position
      for (int i = 0; i < 2; i++) {
        Object rewritten = HoodieAvroUtils.rewritePrimaryType(buffer, oldDecimal, newDecimal);
        assertEquals(new BigDecimal("11.2500"), fromAvroDecimal(rewritten, newDecimal));
        assertEquals(position, buffer.position());
        assertEquals(unscaled.length, buffer.remaining());
      }
    }
  }

  @Test
  public void testRewriteDecimalFailsWhenValueDoesNotFit() {
    // 11.25 has no exact value at scale 1
    assertThrows(ArithmeticException.class, () -> HoodieAvroUtils.rewritePrimaryType(
        toAvroDecimal(new BigDecimal("11.25"), bytesDecimal(10, 2)), bytesDecimal(10, 2), bytesDecimal(10, 1)));
    assertThrows(ArithmeticException.class, () -> HoodieAvroUtils.rewritePrimaryType(
        toAvroDecimal(new BigDecimal("11.25"), fixedDecimal(10, 2, 5)), fixedDecimal(10, 2, 5), fixedDecimal(10, 1, 5)));
    // 12345678.91 has more digits than precision 6 holds
    assertThrows(AvroTypeException.class, () -> HoodieAvroUtils.rewritePrimaryType(
        toAvroDecimal(new BigDecimal("12345678.91"), bytesDecimal(10, 2)), bytesDecimal(10, 2), bytesDecimal(6, 3)));
    assertThrows(AvroTypeException.class, () -> HoodieAvroUtils.rewritePrimaryType(
        toAvroDecimal(new BigDecimal("12345678.91"), fixedDecimal(10, 2, 5)), fixedDecimal(10, 2, 5), fixedDecimal(6, 3, 3)));
  }

  @Test
  public void testRewriteFixedFailsOnSizeChangeOfNonDecimal() {
    Schema oldFixed = Schema.createFixed("f", null, "hudi", 4);
    Schema newFixed = Schema.createFixed("f", null, "hudi", 8);
    assertThrows(HoodieAvroSchemaException.class,
        () -> HoodieAvroUtils.rewritePrimaryType(new GenericData.Fixed(oldFixed, new byte[4]), oldFixed, newFixed));
  }

  @Test
  public void testGetNonNullTypeFromUnionReturnsNonUnionAsIs() {
    Schema intSchema = Schema.create(Schema.Type.INT);
    assertSame(intSchema, getNonNullTypeFromUnion(intSchema));
  }

  @Test
  public void testGetNonNullTypeFromUnionUnwrapsBothBranchOrders() {
    Schema intSchema = Schema.create(Schema.Type.INT);
    Schema nullSchema = Schema.create(Schema.Type.NULL);
    assertSame(intSchema, getNonNullTypeFromUnion(Schema.createUnion(nullSchema, intSchema)));
    assertSame(intSchema, getNonNullTypeFromUnion(Schema.createUnion(intSchema, nullSchema)));
  }

  @Test
  public void testGetNonNullTypeFromUnionRejectsUnsupportedUnions() {
    List<Schema> unsupported = Arrays.asList(
        // more than two branches, even with a null one
        Schema.createUnion(Schema.create(Schema.Type.NULL), Schema.create(Schema.Type.INT), Schema.create(Schema.Type.STRING)),
        // exactly two branches, but neither of them is null
        Schema.createUnion(Schema.create(Schema.Type.INT), Schema.create(Schema.Type.STRING)),
        // a single branch is not a nullable union either
        Schema.createUnion(Schema.create(Schema.Type.INT)));
    for (Schema schema : unsupported) {
      HoodieAvroSchemaException e =
          assertThrows(HoodieAvroSchemaException.class, () -> getNonNullTypeFromUnion(schema));
      assertTrue(e.getMessage().contains("Only UNION of a null type and a non-null type"), e.getMessage());
    }
  }
}
