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

package org.apache.hudi.metadata;

import org.apache.hudi.avro.model.HoodieMetadataBloomFilter;
import org.apache.hudi.avro.model.HoodieMetadataRecord;
import org.apache.hudi.common.avro.HoodieAvroUtils;
import org.apache.hudi.common.bloom.BloomFilter;
import org.apache.hudi.common.bloom.BloomFilterFactory;
import org.apache.hudi.common.bloom.BloomFilterTypeCode;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaUtils;
import org.apache.hudi.common.util.Option;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.DecoderFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Stream;

import static org.apache.hudi.metadata.HoodieMetadataPayload.SCHEMA_FIELD_ID_BLOOM_FILTER;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests {@link BloomFilterValueDecoder} against the bloom filter a record reader and
 * {@link HoodieMetadataPayload} give for the same bytes.
 */
class TestBloomFilterValueDecoder {

  private static final Schema METADATA_SCHEMA = HoodieMetadataRecord.getClassSchema();
  private static final Schema ENTRY_SCHEMA =
      HoodieAvroUtils.unwrapNullable(METADATA_SCHEMA.getField(SCHEMA_FIELD_ID_BLOOM_FILTER).schema());

  /** The writer schemas an entry can be stored with, each with the name of the case. */
  static Stream<Object[]> writerSchemas() {
    return Stream.of(
        new Object[] {"current", METADATA_SCHEMA},
        new Object[] {"with meta fields", HoodieSchemaUtils.addMetadataFields(HoodieSchema.fromAvroSchema(METADATA_SCHEMA)).toAvroSchema()},
        new Object[] {"newer, with unknown fields", newerSchema()});
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("writerSchemas")
  void testDecodesTheBloomFilterARecordReaderGives(String name, Schema writerSchema) throws IOException {
    BloomFilterValueDecoder decoder = new BloomFilterValueDecoder(HoodieSchema.fromAvroSchema(writerSchema));
    BloomFilter simple = BloomFilterFactory.createBloomFilter(1000, 0.01, -1, BloomFilterTypeCode.SIMPLE.name());
    simple.add("key-1");
    BloomFilter dynamic = BloomFilterFactory.createBloomFilter(10, 0.01, 1000, BloomFilterTypeCode.DYNAMIC_V0.name());
    for (int i = 0; i < 100; i++) {
      dynamic.add("key-" + i);
    }
    // The larger filter comes after a smaller one, and a smaller one after it: the decoder reuses its buffer
    List<GenericRecord> entries = Arrays.asList(
        entry(writerSchema, simple, false), entry(writerSchema, dynamic, false), entry(writerSchema, simple, true), entry(writerSchema, simple, false));
    for (GenericRecord entry : entries) {
      byte[] value = HoodieAvroUtils.avroToBytes(entry);
      // The value is a range of a longer array, as it is in a block of an HFile
      byte[] block = new byte[value.length + 11];
      Arrays.fill(block, (byte) 0x7f);
      System.arraycopy(value, 0, block, 5, value.length);

      List<Object> decoded = new ArrayList<>();
      assertTrue(decoder.decode(block, 5, value.length, (type, bloomFilter, isDeleted) -> decoded.addAll(Arrays.asList(type.toString(),
          new String(bloomFilter.array(), bloomFilter.arrayOffset() + bloomFilter.position(), bloomFilter.remaining(), StandardCharsets.UTF_8), isDeleted))));

      GenericRecord read = new GenericDatumReader<GenericRecord>(writerSchema, METADATA_SCHEMA)
          .read(null, DecoderFactory.get().binaryDecoder(value, null));
      HoodieMetadataBloomFilter expected = new HoodieMetadataPayload(Option.of(read)).getBloomFilterMetadata().get();
      assertEquals(Arrays.asList(expected.getType(), StandardCharsets.UTF_8.decode(expected.getBloomFilter().duplicate()).toString(), expected.getIsDeleted()),
          decoded);
    }
  }

  @Test
  void testDecodesNothingOfAMetadataRecordOfAnotherPartition() throws IOException {
    BloomFilterValueDecoder decoder = new BloomFilterValueDecoder(HoodieSchema.fromAvroSchema(METADATA_SCHEMA));
    GenericRecord files = new GenericData.Record(METADATA_SCHEMA);
    files.put("key", "__all_partitions__");
    files.put("type", MetadataPartitionType.ALL_PARTITIONS.getRecordType());
    byte[] value = HoodieAvroUtils.avroToBytes(files);
    List<Object> decoded = new ArrayList<>();
    assertFalse(decoder.decode(value, 0, value.length, (type, bloomFilter, isDeleted) -> decoded.add(type)));
    assertTrue(decoded.isEmpty());
  }

  private static GenericRecord entry(Schema writerSchema, BloomFilter filter, boolean isDeleted) {
    Schema entrySchema = HoodieAvroUtils.unwrapNullable(writerSchema.getField(SCHEMA_FIELD_ID_BLOOM_FILTER).schema());
    GenericRecord info = new GenericData.Record(entrySchema);
    info.put(HoodieMetadataPayload.BLOOM_FILTER_FIELD_TYPE, filter.getBloomFilterTypeCode().name());
    info.put(HoodieMetadataPayload.BLOOM_FILTER_FIELD_TIMESTAMP, "20240229120000000");
    info.put(HoodieMetadataPayload.BLOOM_FILTER_FIELD_BLOOM_FILTER, ByteBuffer.wrap(filter.serializeToString().getBytes(StandardCharsets.UTF_8)));
    info.put(HoodieMetadataPayload.BLOOM_FILTER_FIELD_IS_DELETED, isDeleted);
    if (entrySchema.getField("unknownInEntry") != null) {
      info.put("unknownInEntry", "skipped");
    }
    GenericRecord record = new GenericData.Record(writerSchema);
    // An HFile stores the key of a record as the key of its entry, and an empty key in its value
    record.put("key", "");
    record.put("type", MetadataPartitionType.BLOOM_FILTERS.getRecordType());
    record.put(SCHEMA_FIELD_ID_BLOOM_FILTER, info);
    if (writerSchema.getField("unknownInRecord") != null) {
      record.put("unknownInRecord", Arrays.asList(1L, 2L));
    }
    return record;
  }

  /** The metadata schema with a field ahead of the bloom filter entry and one within it that this reader does not know. */
  private static Schema newerSchema() {
    List<Schema.Field> entryFields = new ArrayList<>();
    for (Schema.Field field : ENTRY_SCHEMA.getFields()) {
      entryFields.add(new Schema.Field(field, field.schema()));
      if (field.name().equals(HoodieMetadataPayload.BLOOM_FILTER_FIELD_TYPE)) {
        entryFields.add(new Schema.Field("unknownInEntry", Schema.create(Schema.Type.STRING), null, ""));
      }
    }
    Schema entry = Schema.createRecord(ENTRY_SCHEMA.getName(), null, ENTRY_SCHEMA.getNamespace(), false, entryFields);
    List<Schema.Field> fields = new ArrayList<>();
    for (Schema.Field field : METADATA_SCHEMA.getFields()) {
      if (field.name().equals(SCHEMA_FIELD_ID_BLOOM_FILTER)) {
        fields.add(new Schema.Field("unknownInRecord", Schema.createArray(Schema.create(Schema.Type.LONG)), null, null));
        fields.add(new Schema.Field(field.name(), Schema.createUnion(Schema.create(Schema.Type.NULL), entry), null, Schema.Field.NULL_DEFAULT_VALUE));
      } else {
        fields.add(new Schema.Field(field, field.schema()));
      }
    }
    return Schema.createRecord(METADATA_SCHEMA.getName(), null, METADATA_SCHEMA.getNamespace(), false, fields);
  }
}
