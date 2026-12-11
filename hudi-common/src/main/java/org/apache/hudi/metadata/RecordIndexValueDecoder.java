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
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaUtils;
import org.apache.hudi.exception.HoodieMetadataException;

import org.apache.avro.Schema;
import org.apache.avro.io.BinaryDecoder;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.ResolvingDecoder;
import org.apache.avro.util.Utf8;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

import static org.apache.hudi.metadata.HoodieMetadataPayload.RECORD_INDEX_FIELD_FILEID;
import static org.apache.hudi.metadata.HoodieMetadataPayload.RECORD_INDEX_FIELD_FILEID_ENCODING;
import static org.apache.hudi.metadata.HoodieMetadataPayload.RECORD_INDEX_FIELD_FILEID_HIGH_BITS;
import static org.apache.hudi.metadata.HoodieMetadataPayload.RECORD_INDEX_FIELD_FILEID_LOW_BITS;
import static org.apache.hudi.metadata.HoodieMetadataPayload.RECORD_INDEX_FIELD_FILE_INDEX;
import static org.apache.hudi.metadata.HoodieMetadataPayload.RECORD_INDEX_FIELD_INSTANT_TIME;
import static org.apache.hudi.metadata.HoodieMetadataPayload.RECORD_INDEX_FIELD_PARTITION;
import static org.apache.hudi.metadata.HoodieMetadataPayload.SCHEMA_FIELD_ID_RECORD_INDEX;

/**
 * Decodes the stored bytes of record index entries into a {@link Sink}, without building a record
 * per entry. An entry is read by resolving the schema it was written with against the record
 * index fields of the metadata record schema, the way a record reader given both schemas resolves
 * them: fields the entry was written with and the record index does not read are skipped, and
 * fields it was written without take their defaults.
 *
 * <p>A decoder serves one writer schema and is not thread-safe.
 */
public final class RecordIndexValueDecoder {

  /**
   * Takes the fields of a record index entry. The location they stand for is the one
   * {@link HoodieTableMetadataUtil#getLocationFromRecordIndexInfo(String, int, long, long, int, String, Long)}
   * returns for them.
   */
  public interface Sink {

    /**
     * @param partitionName the partition of the row the entry locates. The decoder reuses the
     *                      object for the next entry.
     * @param fileId        the file id for the encoding that stores it as it is. The decoder
     *                      reuses the object for the next entry.
     * @param instantTime   the instant of the row in epoch milliseconds, which
     *                      {@link HoodieMetadataPayload#formatRecordIndexInstantTime(long)} formats.
     */
    void accept(Utf8 partitionName, int fileIdEncoding, long fileIdHighBits, long fileIdLowBits,
                int fileIndex, Utf8 fileId, long instantTime);
  }

  private static final List<String> ENTRY_FIELDS = Arrays.asList(
      RECORD_INDEX_FIELD_PARTITION, RECORD_INDEX_FIELD_FILEID_HIGH_BITS, RECORD_INDEX_FIELD_FILEID_LOW_BITS,
      RECORD_INDEX_FIELD_FILE_INDEX, RECORD_INDEX_FIELD_FILEID, RECORD_INDEX_FIELD_INSTANT_TIME,
      RECORD_INDEX_FIELD_FILEID_ENCODING);
  // The metadata record with only the fields of its record index entry that make up a location
  private static final Schema READER_SCHEMA = HoodieSchemaUtils.projectSchema(
      HoodieSchema.fromAvroSchema(HoodieMetadataRecord.getClassSchema()),
      ENTRY_FIELDS.stream().map(field -> SCHEMA_FIELD_ID_RECORD_INDEX + "." + field).collect(Collectors.toList()))
      .toAvroSchema();
  private static final Schema ENTRY_OR_NULL_SCHEMA = READER_SCHEMA.getField(SCHEMA_FIELD_ID_RECORD_INDEX).schema();
  private static final Schema ENTRY_SCHEMA = HoodieAvroUtils.unwrapNullable(ENTRY_OR_NULL_SCHEMA);
  private static final int PARTITION_NAME = ENTRY_SCHEMA.getField(RECORD_INDEX_FIELD_PARTITION).pos();
  private static final int FILE_ID_HIGH_BITS = ENTRY_SCHEMA.getField(RECORD_INDEX_FIELD_FILEID_HIGH_BITS).pos();
  private static final int FILE_ID_LOW_BITS = ENTRY_SCHEMA.getField(RECORD_INDEX_FIELD_FILEID_LOW_BITS).pos();
  private static final int FILE_INDEX = ENTRY_SCHEMA.getField(RECORD_INDEX_FIELD_FILE_INDEX).pos();
  private static final int FILE_ID = ENTRY_SCHEMA.getField(RECORD_INDEX_FIELD_FILEID).pos();
  private static final int INSTANT_TIME = ENTRY_SCHEMA.getField(RECORD_INDEX_FIELD_INSTANT_TIME).pos();
  private static final int FILE_ID_ENCODING = ENTRY_SCHEMA.getField(RECORD_INDEX_FIELD_FILEID_ENCODING).pos();

  private final ResolvingDecoder resolver;
  private final Utf8 reusedPartitionName = new Utf8();
  private final Utf8 reusedFileId = new Utf8();
  private BinaryDecoder bytesDecoder;

  /**
   * @param writerSchema the schema the entries were written with: the one stored with their base
   *                     file or log block.
   */
  public RecordIndexValueDecoder(HoodieSchema writerSchema) {
    try {
      this.resolver = DecoderFactory.get().resolvingDecoder(writerSchema.toAvroSchema(), READER_SCHEMA, null);
    } catch (IOException e) {
      throw new HoodieMetadataException("Cannot read record index entries written with schema " + writerSchema, e);
    }
  }

  /**
   * Decodes the entry stored in {@code length} bytes of {@code bytes} from {@code offset} and
   * hands its fields to the sink.
   */
  public void decode(byte[] bytes, int offset, int length, Sink sink) throws IOException {
    bytesDecoder = DecoderFactory.get().binaryDecoder(bytes, offset, length, bytesDecoder);
    resolver.configure(bytesDecoder);
    // The record index entry is the only field read of the metadata record
    resolver.readFieldOrder();
    if (!hasValue(ENTRY_OR_NULL_SCHEMA)) {
      throw new HoodieMetadataException("The metadata record is not a record index entry");
    }
    Utf8 partitionName = null;
    long fileIdHighBits = 0;
    long fileIdLowBits = 0;
    int fileIndex = 0;
    Utf8 fileId = null;
    long instantTime = 0;
    int fileIdEncoding = 0;
    for (Schema.Field field : resolver.readFieldOrder()) {
      if (!hasValue(field.schema())) {
        throw new HoodieMetadataException("The record index entry has no " + field.name());
      }
      int position = field.pos();
      if (position == PARTITION_NAME) {
        partitionName = resolver.readString(reusedPartitionName);
      } else if (position == FILE_ID_HIGH_BITS) {
        fileIdHighBits = resolver.readLong();
      } else if (position == FILE_ID_LOW_BITS) {
        fileIdLowBits = resolver.readLong();
      } else if (position == FILE_INDEX) {
        fileIndex = resolver.readInt();
      } else if (position == FILE_ID) {
        fileId = resolver.readString(reusedFileId);
      } else if (position == INSTANT_TIME) {
        instantTime = resolver.readLong();
      } else if (position == FILE_ID_ENCODING) {
        fileIdEncoding = resolver.readInt();
      }
    }
    resolver.drain();
    sink.accept(partitionName, fileIdEncoding, fileIdHighBits, fileIdLowBits, fileIndex, fileId, instantTime);
  }

  /** Reads which branch of a field that can be null the entry has, and returns whether the field has a value. */
  private boolean hasValue(Schema schema) throws IOException {
    if (schema.getType() == Schema.Type.UNION && schema.getTypes().get(resolver.readIndex()).getType() == Schema.Type.NULL) {
      resolver.readNull();
      return false;
    }
    return true;
  }
}
