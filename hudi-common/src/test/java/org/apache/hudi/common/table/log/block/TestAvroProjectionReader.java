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

package org.apache.hudi.common.table.log.block;

import org.apache.avro.AvroTypeException;
import org.apache.avro.Conversions;
import org.apache.avro.Schema;
import org.apache.avro.SystemLimitException;
import org.apache.avro.data.TimeConversions;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.IndexedRecord;
import org.apache.avro.io.BinaryDecoder;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.Encoder;
import org.apache.avro.io.EncoderFactory;
import org.apache.avro.specific.SpecificData;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Compares {@link AvroProjectionReader} with Avro's resolving reader, field by field, on projections of a schema with
 * every Avro type.
 */
class TestAvroProjectionReader {

  private static final Schema WRITER_SCHEMA = new Schema.Parser().parse("{\"type\": \"record\", \"name\": \"row\", \"fields\": ["
      + "{\"name\": \"key\", \"type\": \"string\"},"
      + "{\"name\": \"c_boolean\", \"type\": \"boolean\"},"
      + "{\"name\": \"c_int\", \"type\": \"int\"},"
      + "{\"name\": \"c_long\", \"type\": [\"null\", \"long\"]},"
      + "{\"name\": \"c_long_null_last\", \"type\": [\"long\", \"null\"]},"
      + "{\"name\": \"c_float\", \"type\": \"float\"},"
      + "{\"name\": \"c_double\", \"type\": [\"null\", \"double\"]},"
      + "{\"name\": \"c_string\", \"type\": [\"null\", \"string\"]},"
      + "{\"name\": \"c_java_string\", \"type\": {\"type\": \"string\", \"avro.java.string\": \"String\"}},"
      + "{\"name\": \"c_java_string_union\", \"type\": [{\"type\": \"string\", \"avro.java.string\": \"String\"}, \"null\"]},"
      + "{\"name\": \"c_utf8_string\", \"type\": {\"type\": \"string\", \"avro.java.string\": \"Utf8\"}},"
      + "{\"name\": \"c_bytes\", \"type\": [\"null\", \"bytes\"]},"
      + "{\"name\": \"c_fixed\", \"type\": {\"type\": \"fixed\", \"name\": \"f4\", \"size\": 4}},"
      + "{\"name\": \"c_enum\", \"type\": {\"type\": \"enum\", \"name\": \"color\", \"symbols\": [\"RED\", \"GREEN\", \"BLUE\"]}},"
      + "{\"name\": \"c_enum_union\", \"type\": [\"null\", \"color\"]},"
      + "{\"name\": \"c_date\", \"type\": [\"null\", {\"type\": \"int\", \"logicalType\": \"date\"}]},"
      + "{\"name\": \"c_timestamp\", \"type\": [\"null\", {\"type\": \"long\", \"logicalType\": \"timestamp-micros\"}]},"
      + "{\"name\": \"c_timestamp_millis\", \"type\": [{\"type\": \"long\", \"logicalType\": \"timestamp-millis\"}, \"null\"]},"
      + "{\"name\": \"c_uuid\", \"type\": {\"type\": \"string\", \"logicalType\": \"uuid\"}},"
      + "{\"name\": \"c_decimal_fixed\", \"type\": [\"null\", {\"type\": \"fixed\", \"name\": \"d72\", \"size\": 4, \"logicalType\": \"decimal\", \"precision\": 7, \"scale\": 2}]},"
      + "{\"name\": \"c_decimal_bytes\", \"type\": [\"null\", {\"type\": \"bytes\", \"logicalType\": \"decimal\", \"precision\": 20, \"scale\": 4}]},"
      + "{\"name\": \"c_record\", \"type\": [\"null\", {\"type\": \"record\", \"name\": \"nested\", \"fields\": ["
      + "  {\"name\": \"n_string\", \"type\": [\"null\", \"string\"]}, {\"name\": \"n_longs\", \"type\": {\"type\": \"array\", \"items\": \"long\"}}]}]},"
      + "{\"name\": \"c_array\", \"type\": {\"type\": \"array\", \"items\": [\"null\", \"string\"]}},"
      + "{\"name\": \"c_map\", \"type\": [\"null\", {\"type\": \"map\", \"values\": \"nested\"}]},"
      + "{\"name\": \"c_last\", \"type\": \"long\"}"
      + "]}");

  private static final Schema TREE_SCHEMA = new Schema.Parser().parse("{\"type\": \"record\", \"name\": \"row\", \"fields\": ["
      + "{\"name\": \"key\", \"type\": \"string\"},"
      + "{\"name\": \"tree\", \"type\": {\"type\": \"record\", \"name\": \"node\", \"fields\": ["
      + "  {\"name\": \"value\", \"type\": \"long\"}, {\"name\": \"next\", \"type\": [\"null\", \"node\"]}]}},"
      + "{\"name\": \"c_last\", \"type\": \"long\"}"
      + "]}");

  @Test
  void testProjectionsReadTheRecordsOfAvrosResolvingReader() throws IOException {
    List<GenericRecord> records = randomRecords(200);
    List<byte[]> encoded = encode(WRITER_SCHEMA, records, false);
    // Arrays and maps written in blocks prefixed with their byte size, which skipArray and skipMap jump over
    List<byte[]> blockEncoded = encode(WRITER_SCHEMA, records, true);
    assertFalse(Arrays.equals(encoded.get(29), blockEncoded.get(29)), "the blocking encoder writes byte-sized blocks");

    GenericData withConversions = new GenericData();
    withConversions.addLogicalTypeConversion(new Conversions.DecimalConversion());
    withConversions.addLogicalTypeConversion(new Conversions.UUIDConversion());
    withConversions.addLogicalTypeConversion(new TimeConversions.DateConversion());
    withConversions.addLogicalTypeConversion(new TimeConversions.TimestampMillisConversion());
    withConversions.addLogicalTypeConversion(new TimeConversions.TimestampMicrosConversion());

    List<Schema> projections = Arrays.asList(
        // Drops every nested, array and map field
        project(WRITER_SCHEMA, "row", "key", "c_long", "c_last"),
        project(WRITER_SCHEMA, "row", "c_string", "c_java_string", "c_java_string_union", "c_utf8_string", "c_bytes", "c_fixed", "c_enum",
            "c_enum_union"),
        project(WRITER_SCHEMA, "row", "c_date", "c_timestamp", "c_timestamp_millis", "c_uuid", "c_decimal_fixed", "c_decimal_bytes",
            "c_boolean", "c_float", "c_double", "c_int", "c_long_null_last"),
        // Keeps nested, array and map fields, read through Avro's own reader
        project(WRITER_SCHEMA, "row", "c_last", "c_record", "c_array", "c_map"),
        // Reader order differs from writer order, under another record name
        project(WRITER_SCHEMA, "renamed_row", "c_last", "c_double", "key"));
    for (Schema readerSchema : projections) {
      for (GenericData data : Arrays.asList(GenericData.get(), withConversions)) {
        assertReadsLikeAvro(WRITER_SCHEMA, readerSchema, data, encoded);
        assertReadsLikeAvro(WRITER_SCHEMA, readerSchema, data, blockEncoded);
      }
    }
  }

  @Test
  void testKeptRecursiveTypeReadsTheRecordsOfAvrosResolvingReader() throws IOException {
    Schema nodeSchema = TREE_SCHEMA.getField("tree").schema();
    List<GenericRecord> records = new ArrayList<>();
    for (int i = 0; i < 5; i++) {
      GenericData.Record tree = null;
      for (int depth = 0; depth <= i; depth++) {
        GenericData.Record node = new GenericData.Record(nodeSchema);
        node.put("value", (long) depth);
        node.put("next", tree);
        tree = node;
      }
      GenericData.Record record = new GenericData.Record(TREE_SCHEMA);
      record.put("key", "key" + i);
      record.put("tree", tree);
      record.put("c_last", (long) i);
      records.add(record);
    }
    assertReadsLikeAvro(TREE_SCHEMA, project(TREE_SCHEMA, "row", "tree", "c_last"), GenericData.get(), encode(TREE_SCHEMA, records, false));
  }

  /**
   * A dropped field whose record types each reuse the type below them twice: the skip plan is built once per record
   * type, not once per path to it.
   */
  @Test
  void testDroppedReusedRecordTypesReadTheRecordsOfAvrosResolvingReader() throws IOException {
    Schema level = Schema.createRecord("level0", null, null, false,
        Collections.singletonList(new Schema.Field("value", Schema.create(Schema.Type.LONG))));
    for (int depth = 1; depth <= 40; depth++) {
      Schema child = Schema.createUnion(Schema.create(Schema.Type.NULL), level);
      level = Schema.createRecord("level" + depth, null, null, false, Arrays.asList(
          new Schema.Field("left", child), new Schema.Field("right", child)));
    }
    Schema writerSchema = new Schema.Parser().parse(Schema.createRecord("row", null, null, false, Arrays.asList(
        new Schema.Field("key", Schema.create(Schema.Type.STRING)),
        new Schema.Field("deep", level),
        new Schema.Field("c_last", Schema.create(Schema.Type.LONG)))).toString());
    List<GenericRecord> records = new ArrayList<>();
    for (int i = 0; i < 3; i++) {
      Schema levelSchema = writerSchema.getField("deep").schema();
      GenericData.Record deep = new GenericData.Record(levelSchema);
      GenericData.Record node = deep;
      while (node.getSchema().getField("value") == null) {
        levelSchema = node.getSchema().getField("left").schema().getTypes().get(1);
        GenericData.Record next = new GenericData.Record(levelSchema);
        node.put(i % 2 == 0 ? "left" : "right", next);
        node = next;
      }
      node.put("value", (long) i);
      GenericData.Record record = new GenericData.Record(writerSchema);
      record.put("key", "key" + i);
      record.put("deep", deep);
      record.put("c_last", (long) i);
      records.add(record);
    }
    assertReadsLikeAvro(writerSchema, project(writerSchema, "row", "key", "c_last"), GenericData.get(), encode(writerSchema, records, false));
  }

  /**
   * Strings naming a class in {@code java-class}, which Avro's fast reader instantiates in the specific data model.
   */
  @Test
  void testKeptStringsWithJavaClassReadTheRecordsOfAvrosResolvingReader() throws IOException {
    Schema writerSchema = parseRow("{\"name\": \"key\", \"type\": \"string\"}, "
        + "{\"name\": \"c_class\", \"type\": {\"type\": \"string\", \"avro.java.string\": \"String\", \"java-class\": \"java.math.BigDecimal\"}}, "
        + "{\"name\": \"c_class_union\", \"type\": [\"null\", {\"type\": \"string\", \"avro.java.string\": \"String\", \"java-class\": \"java.math.BigDecimal\"}]}, "
        + "{\"name\": \"c_class_utf8\", \"type\": {\"type\": \"string\", \"java-class\": \"java.math.BigDecimal\"}}, "
        + "{\"name\": \"c_last\", \"type\": \"long\"}");
    List<GenericRecord> records = new ArrayList<>();
    for (int i = 0; i < 4; i++) {
      GenericData.Record record = new GenericData.Record(writerSchema);
      record.put("key", "key" + i);
      record.put("c_class", i + ".5");
      record.put("c_class_union", i % 2 == 0 ? null : "-" + i + ".25");
      record.put("c_class_utf8", "1" + i);
      record.put("c_last", (long) i);
      records.add(record);
    }
    for (GenericData data : Arrays.asList(GenericData.get(), SpecificData.get())) {
      assertReadsLikeAvro(writerSchema, project(writerSchema, "row", "c_class", "c_class_union"), data, encode(writerSchema, records, false));
      // Avro 1.12.1 fails to read a Utf8 string as its class
      assertReadsOrFailsLikeAvro(writerSchema, project(writerSchema, "row", "c_class_utf8"), data, encode(writerSchema, records, false));
    }
  }

  /**
   * Dropped and kept collections in several blocks and fields, read under small Avro collection limits: the reader
   * fails, or reads the same record, as Avro's resolving reader does with the Avro version on the classpath.
   */
  @Test
  void testCollectionsUnderAvroLimitsReadOrFailLikeAvrosResolvingReader() throws Exception {
    Schema writerSchema = parseRow("{\"name\": \"key\", \"type\": \"long\"}, "
        + "{\"name\": \"c_longs\", \"type\": {\"type\": \"array\", \"items\": \"long\"}}, "
        + "{\"name\": \"c_map\", \"type\": {\"type\": \"map\", \"values\": \"long\"}}, "
        + "{\"name\": \"c_nulls\", \"type\": {\"type\": \"array\", \"items\": \"null\"}}, "
        + "{\"name\": \"c_nulls_2\", \"type\": {\"type\": \"array\", \"items\": \"null\"}}, "
        + "{\"name\": \"c_last\", \"type\": \"long\"}");
    // Block item counts of c_longs, c_map, c_nulls and c_nulls_2, each block under the limit of 10
    List<byte[]> encoded = Arrays.asList(
        encodeBlocks(new long[] {4, 4}, new long[] {4, 4}, new long[] {4}, new long[] {4}),
        encodeBlocks(new long[] {4, 4, 4}, new long[] {}, new long[] {}, new long[] {}),
        encodeBlocks(new long[] {}, new long[] {4, 4, 4}, new long[] {}, new long[] {}),
        encodeBlocks(new long[] {}, new long[] {}, new long[] {6, 6}, new long[] {}),
        encodeBlocks(new long[] {}, new long[] {}, new long[] {6}, new long[] {6}),
        encodeBlocks(new long[] {6}, new long[] {6}, new long[] {}, new long[] {}));
    List<Schema> projections = Arrays.asList(
        project(writerSchema, "row", "key", "c_last"),
        project(writerSchema, "row", "key", "c_nulls_2"),
        project(writerSchema, "row", "c_longs", "c_last"));
    Method resetLimits = SystemLimitException.class.getDeclaredMethod("resetLimits");
    resetLimits.setAccessible(true);
    String[] limits = {"org.apache.avro.limits.collectionItems.maxLength", "org.apache.avro.limits.collectionItems.maxAllocation"};
    String[] previous = new String[limits.length];
    GenericData slowReader = new GenericData();
    slowReader.setFastReaderEnabled(false);
    List<GenericData> models = Arrays.asList(GenericData.get(), slowReader);
    int[][] failures = new int[models.size()][projections.size()];
    try {
      for (int i = 0; i < limits.length; i++) {
        previous[i] = System.setProperty(limits[i], "10");
      }
      resetLimits.invoke(null);
      for (int m = 0; m < models.size(); m++) {
        for (int i = 0; i < projections.size(); i++) {
          failures[m][i] = assertReadsOrFailsLikeAvro(writerSchema, projections.get(i), models.get(m), encoded);
        }
      }
    } finally {
      for (int i = 0; i < limits.length; i++) {
        if (previous[i] == null) {
          System.clearProperty(limits[i]);
        } else {
          System.setProperty(limits[i], previous[i]);
        }
      }
      resetLimits.invoke(null);
    }
    // The fast reader of Avro 1.12.2 and later bounds the items of a skipped collection, and zero-byte elements across a datum
    boolean boundedSkips = Arrays.stream(SystemLimitException.class.getMethods()).anyMatch(m -> m.getName().equals("beginCollectionAllocationScope"));
    for (int m = 0; m < models.size(); m++) {
      for (int failed : failures[m]) {
        assertTrue(failed < encoded.size(), "some records are read");
      }
      assertEquals(boundedSkips && models.get(m).isFastReaderEnabled() ? 4 : 0, failures[m][0], "records over the limits whose collections are all dropped");
    }
  }

  @Test
  void testSchemaResolutionKeepsTheResolvingReader() {
    // Every field kept: nothing to skip
    assertFalse(AvroProjectionReader.create(WRITER_SCHEMA, WRITER_SCHEMA).isPresent());
    // A reader field the writer lacks takes its default
    assertFalse(AvroProjectionReader.create(WRITER_SCHEMA, parseRow("{\"name\": \"key\", \"type\": \"string\"}, "
        + "{\"name\": \"added\", \"type\": [\"null\", \"long\"], \"default\": null}")).isPresent());
    // A promoted field: int read as long
    assertFalse(AvroProjectionReader.create(WRITER_SCHEMA, parseRow("{\"name\": \"c_int\", \"type\": \"long\"}")).isPresent());
    // A field renamed through an alias, and a kept field whose alias names another writer field
    assertFalse(AvroProjectionReader.create(WRITER_SCHEMA, parseRow("{\"name\": \"renamed\", \"aliases\": [\"c_int\"], \"type\": \"int\"}")).isPresent());
    assertFalse(AvroProjectionReader.create(WRITER_SCHEMA, parseRow("{\"name\": \"c_int\", \"aliases\": [\"c_boolean\"], \"type\": \"int\"}")).isPresent());
    // A union with its branches in another order
    assertFalse(AvroProjectionReader.create(WRITER_SCHEMA, parseRow("{\"name\": \"c_long\", \"type\": [\"long\", \"null\"]}")).isPresent());
    // Another string type
    assertFalse(AvroProjectionReader.create(WRITER_SCHEMA,
        parseRow("{\"name\": \"c_string\", \"type\": [\"null\", {\"type\": \"string\", \"avro.java.string\": \"String\"}]}")).isPresent());
    // A logical type the reader drops
    assertFalse(AvroProjectionReader.create(WRITER_SCHEMA, parseRow("{\"name\": \"c_date\", \"type\": [\"null\", \"int\"]}")).isPresent());
    // A dropped recursive type
    assertFalse(AvroProjectionReader.create(TREE_SCHEMA, project(TREE_SCHEMA, "row", "key", "c_last")).isPresent());
    assertTrue(AvroProjectionReader.create(WRITER_SCHEMA, project(WRITER_SCHEMA, "row", "key")).isPresent());
  }

  @Test
  void testDroppedEnumOutOfRangeFails() {
    Schema writerSchema = parseRow("{\"name\": \"e\", \"type\": {\"type\": \"enum\", \"name\": \"e2\", \"symbols\": [\"A\", \"B\"]}}, "
        + "{\"name\": \"b\", \"type\": \"long\"}");
    AvroProjectionReader projectionReader = AvroProjectionReader.create(writerSchema, project(writerSchema, "row", "b")).get();
    // Enum ordinal 5 (zig-zag 0x0a), then b = 3
    assertThrows(AvroTypeException.class, () -> projectionReader.read(DecoderFactory.get().binaryDecoder(new byte[] {0x0a, 0x06}, null)));
  }

  private static void assertReadsLikeAvro(Schema writerSchema, Schema readerSchema, GenericData data, List<byte[]> encoded) throws IOException {
    assertEquals(0, assertReadsOrFailsLikeAvro(writerSchema, readerSchema, data, encoded), "records Avro fails to read");
  }

  /**
   * Returns the number of records that both readers fail to read, with the same exception class.
   */
  private static int assertReadsOrFailsLikeAvro(Schema writerSchema, Schema readerSchema, GenericData data, List<byte[]> encoded)
      throws IOException {
    int failures = 0;
    AvroProjectionReader projectionReader = AvroProjectionReader.create(writerSchema, readerSchema, data).get();
    GenericDatumReader<IndexedRecord> stockReader = new GenericDatumReader<>(writerSchema, readerSchema, data);
    for (byte[] bytes : encoded) {
      Object expectedOrFailure = readOrFailure(() -> stockReader.read(null, DecoderFactory.get().binaryDecoder(bytes, null)));
      BinaryDecoder decoder = DecoderFactory.get().binaryDecoder(bytes, null);
      if (expectedOrFailure instanceof Exception) {
        assertEquals(expectedOrFailure.getClass(), assertThrows(Exception.class, () -> projectionReader.read(decoder)).getClass());
        failures++;
        continue;
      }
      IndexedRecord expected = (IndexedRecord) expectedOrFailure;
      IndexedRecord actual = projectionReader.read(decoder);
      assertTrue(decoder.isEnd(), "the whole record is consumed");
      assertEquals(readerSchema, actual.getSchema());
      for (Schema.Field field : readerSchema.getFields()) {
        Object expectedValue = expected.get(field.pos());
        Object actualValue = actual.get(field.pos());
        assertEquals(expectedValue, actualValue, field.name());
        assertEquals(expectedValue == null ? null : expectedValue.getClass(), actualValue == null ? null : actualValue.getClass(), field.name());
      }
    }
    return failures;
  }

  private interface RecordRead {
    IndexedRecord read() throws IOException;
  }

  private static Object readOrFailure(RecordRead read) {
    try {
      return read.read();
    } catch (Exception e) {
      return e;
    }
  }

  /**
   * A record of the limits test schema with each collection written in blocks of the given item counts.
   */
  private static byte[] encodeBlocks(long[] longs, long[] map, long[] nulls, long[] nulls2) throws IOException {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(out, null);
    encoder.writeLong(1);
    for (long items : longs) {
      encoder.writeLong(items);
      for (long item = 0; item < items; item++) {
        encoder.writeLong(item);
      }
    }
    encoder.writeLong(0);
    int key = 0;
    for (long entries : map) {
      encoder.writeLong(entries);
      for (long entry = 0; entry < entries; entry++) {
        encoder.writeString("k" + key++);
        encoder.writeLong(entry);
      }
    }
    encoder.writeLong(0);
    for (long[] blocks : new long[][] {nulls, nulls2}) {
      for (long items : blocks) {
        encoder.writeLong(items);
      }
      encoder.writeLong(0);
    }
    encoder.writeLong(2);
    encoder.flush();
    return out.toByteArray();
  }

  private static Schema parseRow(String fields) {
    return new Schema.Parser().parse("{\"type\": \"record\", \"name\": \"row\", \"fields\": [" + fields + "]}");
  }

  private static Schema project(Schema writerSchema, String recordName, String... fieldNames) {
    List<Schema.Field> fields = Arrays.stream(fieldNames)
        .map(name -> {
          Schema.Field field = writerSchema.getField(name);
          return new Schema.Field(field.name(), field.schema(), field.doc(), field.defaultVal());
        })
        .collect(Collectors.toList());
    // Parsed again, so the reader's field schemas are equal to the writer's but not the same instances
    return new Schema.Parser().parse(Schema.createRecord(recordName, null, null, false, fields).toString());
  }

  private static List<GenericRecord> randomRecords(int count) {
    Random random = new Random(7);
    Schema colorSchema = WRITER_SCHEMA.getField("c_enum").schema();
    Schema decimalFixed = WRITER_SCHEMA.getField("c_decimal_fixed").schema().getTypes().get(1);
    Schema nestedSchema = WRITER_SCHEMA.getField("c_record").schema().getTypes().get(1);
    List<GenericRecord> records = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      boolean nulls = i % 5 == 0;
      GenericData.Record record = new GenericData.Record(WRITER_SCHEMA);
      record.put("key", "key" + i);
      record.put("c_boolean", random.nextBoolean());
      record.put("c_int", random.nextInt());
      record.put("c_long", nulls ? null : random.nextLong());
      record.put("c_long_null_last", nulls ? null : random.nextLong());
      record.put("c_float", random.nextFloat());
      record.put("c_double", nulls ? null : random.nextDouble());
      record.put("c_string", nulls ? null : "string-" + random.nextInt(1000));
      record.put("c_java_string", "java-" + i);
      record.put("c_java_string_union", nulls ? null : "java-union-" + i);
      record.put("c_utf8_string", "utf8-" + i);
      record.put("c_bytes", nulls ? null : ByteBuffer.wrap(new byte[] {(byte) i, 1, 2}));
      record.put("c_fixed", new GenericData.Fixed(WRITER_SCHEMA.getField("c_fixed").schema(), new byte[] {(byte) i, 0, 0, 7}));
      record.put("c_enum", new GenericData.EnumSymbol(colorSchema, "GREEN"));
      record.put("c_enum_union", nulls ? null : new GenericData.EnumSymbol(colorSchema, colorSchema.getEnumSymbols().get(i % 3)));
      record.put("c_date", nulls ? null : 18000 + i);
      record.put("c_timestamp", nulls ? null : 1_600_000_000_000_000L + i);
      record.put("c_timestamp_millis", nulls ? null : 1_600_000_000_000L + i);
      record.put("c_uuid", new UUID(random.nextLong(), random.nextLong()).toString());
      record.put("c_decimal_fixed", nulls ? null : new GenericData.Fixed(decimalFixed, new byte[] {0, 0, (byte) i, 9}));
      record.put("c_decimal_bytes", nulls ? null : ByteBuffer.wrap(new byte[] {(byte) -i, 3}));
      GenericData.Record nested = new GenericData.Record(nestedSchema);
      nested.put("n_string", nulls ? null : "nested-" + i);
      nested.put("n_longs", Collections.nCopies(i % 40, (long) i));
      record.put("c_record", nulls ? null : nested);
      List<String> array = new ArrayList<>();
      for (int j = 0; j < i % 30; j++) {
        array.add(j % 4 == 0 ? null : "a" + j);
      }
      record.put("c_array", array);
      Map<String, Object> map = new HashMap<>();
      for (int j = 0; j < i % 6; j++) {
        map.put("m" + j, nested);
      }
      record.put("c_map", nulls ? null : map);
      record.put("c_last", (long) i);
      records.add(record);
    }
    return records;
  }

  private static List<byte[]> encode(Schema schema, List<GenericRecord> records, boolean blocking) throws IOException {
    GenericDatumWriter<GenericRecord> writer = new GenericDatumWriter<>(schema);
    EncoderFactory blockingFactory = new EncoderFactory().configureBlockSize(64);
    List<byte[]> encoded = new ArrayList<>();
    for (GenericRecord record : records) {
      ByteArrayOutputStream out = new ByteArrayOutputStream();
      Encoder encoder = blocking ? blockingFactory.blockingBinaryEncoder(out, null) : EncoderFactory.get().binaryEncoder(out, null);
      writer.write(record, encoder);
      encoder.flush();
      encoded.add(out.toByteArray());
    }
    return encoded;
  }
}
