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

import org.apache.hudi.avro.model.HoodieMetadataRecord;
import org.apache.hudi.common.avro.HoodieAvroUtils;
import org.apache.hudi.common.model.HoodieRecordGlobalLocation;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.exception.HoodieMetadataException;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.DecoderFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.hudi.metadata.HoodieMetadataPayload.SCHEMA_FIELD_ID_RECORD_INDEX;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests {@link RecordIndexValueDecoder} against the location a record reader and
 * {@link HoodieMetadataPayload} give for the same bytes.
 */
class TestRecordIndexValueDecoder {

  private static final Schema METADATA_SCHEMA = HoodieMetadataRecord.getClassSchema();
  private static final Schema ENTRY_SCHEMA =
      HoodieAvroUtils.unwrapNullable(METADATA_SCHEMA.getField(SCHEMA_FIELD_ID_RECORD_INDEX).schema());
  private static final long INSTANT_MILLIS = 1709210096789L;

  /** The writer schemas an entry can be stored with, each with the name of the case. */
  static Stream<Object[]> writerSchemas() {
    return Stream.of(
        new Object[] {"current", METADATA_SCHEMA},
        new Object[] {"with meta fields", HoodieSchemaUtils.addMetadataFields(HoodieSchema.fromAvroSchema(METADATA_SCHEMA)).toAvroSchema()},
        new Object[] {"older, without position and secondary index", olderSchema()},
        new Object[] {"newer, with unknown fields", newerSchema()});
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("writerSchemas")
  void testDecodesTheLocationARecordReaderGives(String name, Schema writerSchema) throws IOException {
    RecordIndexValueDecoder decoder = new RecordIndexValueDecoder(HoodieSchema.fromAvroSchema(writerSchema));
    List<GenericRecord> entries = Arrays.asList(
        // A file id stored as the bits of its UUID and its file index
        entry(writerSchema, "2024/02/29", 0x0123456789abcdefL, 0xfedcba9876543210L, 7, "", INSTANT_MILLIS, 0),
        // One without a file index
        entry(writerSchema, "", -2L, 3L, HoodieMetadataPayload.RECORD_INDEX_MISSING_FILEINDEX_FALLBACK, "", INSTANT_MILLIS + 1, 0),
        // One stored as it is
        entry(writerSchema, "pé😀", -1L, -1L, -1, "file-ü-1", INSTANT_MILLIS + 2, 1));
    // The decoder is reused from one entry to the next
    for (GenericRecord entry : entries) {
      byte[] value = HoodieAvroUtils.avroToBytes(entry);
      // The value is a range of a longer array, as it is in a block of an HFile
      byte[] block = new byte[value.length + 11];
      Arrays.fill(block, (byte) 0x7f);
      System.arraycopy(value, 0, block, 5, value.length);

      List<HoodieRecordGlobalLocation> decoded = new ArrayList<>();
      decoder.decode(block, 5, value.length, (partitionName, fileIdEncoding, fileIdHighBits, fileIdLowBits, fileIndex, fileId, instantTime) ->
          decoded.add(HoodieTableMetadataUtil.getLocationFromRecordIndexInfo(partitionName.toString(), fileIdEncoding,
              fileIdHighBits, fileIdLowBits, fileIndex, fileId.toString(), instantTime)));

      GenericRecord read = new GenericDatumReader<GenericRecord>(writerSchema, METADATA_SCHEMA)
          .read(null, DecoderFactory.get().binaryDecoder(value, null));
      assertEquals(Arrays.asList(new HoodieMetadataPayload(Option.of(read)).getRecordGlobalLocation()), decoded);
    }
  }

  @Test
  void testFailsOnAnEntryWithoutAFieldOfItsLocation() {
    RecordIndexValueDecoder decoder = new RecordIndexValueDecoder(HoodieSchema.fromAvroSchema(METADATA_SCHEMA));
    GenericRecord entry = entry(METADATA_SCHEMA, "p1", 1L, 2L, 3, "", INSTANT_MILLIS, 0);
    ((GenericRecord) entry.get(SCHEMA_FIELD_ID_RECORD_INDEX)).put(HoodieMetadataPayload.RECORD_INDEX_FIELD_FILEID_LOW_BITS, null);
    byte[] value = HoodieAvroUtils.avroToBytes(entry);
    HoodieMetadataException e = assertThrows(HoodieMetadataException.class,
        () -> decoder.decode(value, 0, value.length, (partitionName, fileIdEncoding, fileIdHighBits, fileIdLowBits, fileIndex, fileId, instantTime) -> { }));
    assertTrue(e.getMessage().contains(HoodieMetadataPayload.RECORD_INDEX_FIELD_FILEID_LOW_BITS), e.getMessage());
  }

  @Test
  void testFailsOnAMetadataRecordOfAnotherPartition() {
    RecordIndexValueDecoder decoder = new RecordIndexValueDecoder(HoodieSchema.fromAvroSchema(METADATA_SCHEMA));
    GenericRecord files = new GenericData.Record(METADATA_SCHEMA);
    files.put("key", "__all_partitions__");
    files.put("type", MetadataPartitionType.ALL_PARTITIONS.getRecordType());
    byte[] value = HoodieAvroUtils.avroToBytes(files);
    assertThrows(HoodieMetadataException.class,
        () -> decoder.decode(value, 0, value.length, (partitionName, fileIdEncoding, fileIdHighBits, fileIdLowBits, fileIndex, fileId, instantTime) -> { }));
  }

  private static GenericRecord entry(Schema writerSchema, String partitionName, long fileIdHighBits, long fileIdLowBits,
                                     int fileIndex, String fileId, long instantTime, int fileIdEncoding) {
    Schema entrySchema = HoodieAvroUtils.unwrapNullable(writerSchema.getField(SCHEMA_FIELD_ID_RECORD_INDEX).schema());
    GenericRecord info = new GenericData.Record(entrySchema);
    info.put(HoodieMetadataPayload.RECORD_INDEX_FIELD_PARTITION, partitionName);
    info.put(HoodieMetadataPayload.RECORD_INDEX_FIELD_FILEID_HIGH_BITS, fileIdHighBits);
    info.put(HoodieMetadataPayload.RECORD_INDEX_FIELD_FILEID_LOW_BITS, fileIdLowBits);
    info.put(HoodieMetadataPayload.RECORD_INDEX_FIELD_FILE_INDEX, fileIndex);
    info.put(HoodieMetadataPayload.RECORD_INDEX_FIELD_FILEID, fileId);
    info.put(HoodieMetadataPayload.RECORD_INDEX_FIELD_INSTANT_TIME, instantTime);
    info.put(HoodieMetadataPayload.RECORD_INDEX_FIELD_FILEID_ENCODING, fileIdEncoding);
    if (entrySchema.getField("unknownInEntry") != null) {
      info.put("unknownInEntry", "skipped");
    }
    GenericRecord record = new GenericData.Record(writerSchema);
    // An HFile stores the key of a record as the key of its entry, and an empty key in its value
    record.put("key", "");
    record.put("type", MetadataPartitionType.RECORD_INDEX.getRecordType());
    record.put(SCHEMA_FIELD_ID_RECORD_INDEX, info);
    if (writerSchema.getField("unknownInRecord") != null) {
      record.put("unknownInRecord", Arrays.asList(1L, 2L));
    }
    return record;
  }

  /** The metadata schema before the position of a row and the secondary index were added to it. */
  private static Schema olderSchema() {
    List<String> fields = METADATA_SCHEMA.getFields().stream().map(Schema.Field::name)
        .filter(field -> !field.equals(SCHEMA_FIELD_ID_RECORD_INDEX) && !field.equals("SecondaryIndexMetadata"))
        .collect(Collectors.toList());
    ENTRY_SCHEMA.getFields().stream().map(Schema.Field::name)
        .filter(field -> !field.equals(HoodieMetadataPayload.RECORD_INDEX_FIELD_POSITION))
        .forEach(field -> fields.add(SCHEMA_FIELD_ID_RECORD_INDEX + "." + field));
    return HoodieAvroUtils.projectSchema(METADATA_SCHEMA, fields);
  }

  /** The metadata schema with a field ahead of the record index entry and one within it that this reader does not know. */
  private static Schema newerSchema() {
    List<Schema.Field> entryFields = new ArrayList<>();
    for (Schema.Field field : ENTRY_SCHEMA.getFields()) {
      entryFields.add(new Schema.Field(field, field.schema()));
      if (field.name().equals(HoodieMetadataPayload.RECORD_INDEX_FIELD_PARTITION)) {
        entryFields.add(new Schema.Field("unknownInEntry", Schema.create(Schema.Type.STRING), null, ""));
      }
    }
    Schema entry = Schema.createRecord(ENTRY_SCHEMA.getName(), null, ENTRY_SCHEMA.getNamespace(), false, entryFields);
    List<Schema.Field> fields = new ArrayList<>();
    for (Schema.Field field : METADATA_SCHEMA.getFields()) {
      if (field.name().equals(SCHEMA_FIELD_ID_RECORD_INDEX)) {
        fields.add(new Schema.Field("unknownInRecord", Schema.createArray(Schema.create(Schema.Type.LONG)), null, null));
        fields.add(new Schema.Field(field.name(), Schema.createUnion(Schema.create(Schema.Type.NULL), entry), null, Schema.Field.NULL_DEFAULT_VALUE));
      } else {
        fields.add(new Schema.Field(field, field.schema()));
      }
    }
    return Schema.createRecord(METADATA_SCHEMA.getName(), null, METADATA_SCHEMA.getNamespace(), false, fields);
  }
}
