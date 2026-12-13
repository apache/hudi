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
import java.nio.ByteBuffer;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.hudi.metadata.HoodieMetadataPayload.BLOOM_FILTER_FIELD_BLOOM_FILTER;
import static org.apache.hudi.metadata.HoodieMetadataPayload.BLOOM_FILTER_FIELD_IS_DELETED;
import static org.apache.hudi.metadata.HoodieMetadataPayload.BLOOM_FILTER_FIELD_TYPE;
import static org.apache.hudi.metadata.HoodieMetadataPayload.SCHEMA_FIELD_ID_BLOOM_FILTER;

/**
 * Decodes the stored bytes of bloom filter entries into a {@link Sink}, without building a record
 * per entry, as {@link RecordIndexValueDecoder} decodes record index entries: by resolving the
 * schema an entry was written with against the bloom filter fields of the metadata record schema.
 *
 * <p>A decoder serves one writer schema and is not thread-safe.
 */
public final class BloomFilterValueDecoder {

  /** Takes the fields of a bloom filter entry. */
  public interface Sink {

    /**
     * @param type        the type code of the filter. The decoder reuses the object for the next entry.
     * @param bloomFilter the serialized filter, from its position to its limit. The decoder reuses
     *                    the buffer for the next entry.
     */
    void accept(Utf8 type, ByteBuffer bloomFilter, boolean isDeleted);
  }

  // The metadata record with only the fields of its bloom filter entry that make up a filter
  private static final Schema READER_SCHEMA = HoodieSchemaUtils.projectSchema(
      HoodieSchema.fromAvroSchema(HoodieMetadataRecord.getClassSchema()),
      Stream.of(BLOOM_FILTER_FIELD_TYPE, BLOOM_FILTER_FIELD_BLOOM_FILTER, BLOOM_FILTER_FIELD_IS_DELETED)
          .map(field -> SCHEMA_FIELD_ID_BLOOM_FILTER + "." + field).collect(Collectors.toList()))
      .toAvroSchema();
  private static final Schema ENTRY_OR_NULL_SCHEMA = READER_SCHEMA.getField(SCHEMA_FIELD_ID_BLOOM_FILTER).schema();
  private static final Schema ENTRY_SCHEMA = HoodieAvroUtils.unwrapNullable(ENTRY_OR_NULL_SCHEMA);
  private static final int TYPE = ENTRY_SCHEMA.getField(BLOOM_FILTER_FIELD_TYPE).pos();
  private static final int BLOOM_FILTER = ENTRY_SCHEMA.getField(BLOOM_FILTER_FIELD_BLOOM_FILTER).pos();
  private static final int IS_DELETED = ENTRY_SCHEMA.getField(BLOOM_FILTER_FIELD_IS_DELETED).pos();

  private final ResolvingDecoder resolver;
  private final Utf8 reusedType = new Utf8();
  private ByteBuffer reusedBloomFilter;
  private BinaryDecoder bytesDecoder;

  /**
   * @param writerSchema the schema the entries were written with: the one stored with their base
   *                     file or log block.
   */
  public BloomFilterValueDecoder(HoodieSchema writerSchema) {
    try {
      this.resolver = DecoderFactory.get().resolvingDecoder(writerSchema.toAvroSchema(), READER_SCHEMA, null);
    } catch (IOException e) {
      throw new HoodieMetadataException("Cannot read bloom filter entries written with schema " + writerSchema, e);
    }
  }

  /**
   * Decodes the entry stored in {@code length} bytes of {@code bytes} from {@code offset} and hands
   * its fields to the sink.
   *
   * @return whether the entry holds a bloom filter: false, and the sink is not called, for an entry without one.
   */
  public boolean decode(byte[] bytes, int offset, int length, Sink sink) throws IOException {
    bytesDecoder = DecoderFactory.get().binaryDecoder(bytes, offset, length, bytesDecoder);
    resolver.configure(bytesDecoder);
    // The bloom filter entry is the only field read of the metadata record
    resolver.readFieldOrder();
    if (ENTRY_OR_NULL_SCHEMA.getTypes().get(resolver.readIndex()).getType() == Schema.Type.NULL) {
      resolver.readNull();
      resolver.drain();
      return false;
    }
    Utf8 type = null;
    boolean isDeleted = false;
    for (Schema.Field field : resolver.readFieldOrder()) {
      int position = field.pos();
      if (position == TYPE) {
        type = resolver.readString(reusedType);
      } else if (position == BLOOM_FILTER) {
        reusedBloomFilter = resolver.readBytes(reusedBloomFilter);
      } else if (position == IS_DELETED) {
        isDeleted = resolver.readBoolean();
      }
    }
    resolver.drain();
    sink.accept(type, reusedBloomFilter, isDeleted);
    return true;
  }
}
