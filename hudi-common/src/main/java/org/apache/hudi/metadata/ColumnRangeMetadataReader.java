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

import org.apache.hudi.avro.model.HoodieMetadataColumnStats;
import org.apache.hudi.avro.model.HoodieValueTypeInfo;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.util.hash.FileIndexID;
import org.apache.hudi.exception.HoodieMetadataException;
import org.apache.hudi.metadata.stats.HoodieColumnRangeMetadata;
import org.apache.hudi.metadata.stats.ValueMetadata;

import org.apache.avro.Schema;
import org.apache.avro.generic.IndexedRecord;
import org.apache.avro.io.BinaryDecoder;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.ResolvingDecoder;
import org.apache.avro.specific.SpecificData;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import static org.apache.hudi.common.util.StringUtils.getUTF8Bytes;

/**
 * Reads the column ranges of the column stats entries of a prefix scan of the metadata table, from
 * the stored bytes of the entries, as {@link HoodieColumnRangeMetadata#fromColumnStats} gives them for
 * the records of the entries. With file names, it reads only the entries of those files, and skips the
 * keys of other files by the hash of the file name the key ends with, without reading their versions.
 *
 * <p>An entry decodes into the range with the minimum and the maximum unwrapped from a wrapper of the
 * class the payload of the index wraps them in, so a bound is the value the record reader gives.
 *
 * <p>A reader is not thread-safe.
 */
public class ColumnRangeMetadataReader extends ColumnStatsKeyReader<HoodieColumnRangeMetadata<Comparable>> {

  private final Set<String> fileNames;
  // The hash each key of a file of the file names ends with
  private final Set<ByteBuffer> fileKeySuffixes;
  private final int fileKeySuffixLength;
  private final Map<HoodieSchema, EntryDecoder> decoders = new IdentityHashMap<>();
  // The range last decoded from stored bytes, and whether its entry decides the merge with older versions alone
  private HoodieColumnRangeMetadata<Comparable> lastDecoded;
  private boolean lastDecidesAlone;
  private long keysSkipped;

  /**
   * @param fileNames the names of the files whose entries are read, or null for all.
   */
  public ColumnRangeMetadataReader(Set<String> fileNames) {
    this.fileNames = fileNames;
    this.fileKeySuffixes = new HashSet<>();
    // A key of column stats ends with the file index ID of the file name the entry holds (see HoodieMetadataPayload#getColumnStatsIndexKey),
    // whose encoding has the same length for every file name
    this.fileKeySuffixLength = getUTF8Bytes(new FileIndexID("").asBase64EncodedString()).length;
    if (fileNames != null) {
      for (String fileName : fileNames) {
        fileKeySuffixes.add(ByteBuffer.wrap(getUTF8Bytes(new FileIndexID(fileName).asBase64EncodedString())));
      }
    }
  }

  /** The keys skipped by the hash of their file. */
  protected long getKeysSkipped() {
    return keysSkipped;
  }

  @Override
  protected boolean readsKey(MetadataKeyedLookup lookup) {
    if (fileNames == null) {
      return true;
    }
    int length = lookup.getKeyLength();
    // A key too short to end with a file index ID is read, and its entry kept by its file name
    boolean read = length < fileKeySuffixLength || fileKeySuffixes.contains(
        ByteBuffer.wrap(lookup.getKeyBytes(), lookup.getKeyOffset() + length - fileKeySuffixLength, fileKeySuffixLength));
    if (!read) {
      keysSkipped++;
    }
    return read;
  }

  @Override
  protected boolean keeps(HoodieColumnRangeMetadata<Comparable> range) {
    return fileNames == null || fileNames.contains(range.getFilePath());
  }

  @Override
  protected HoodieColumnRangeMetadata<Comparable> decode(MetadataKeyedLookup lookup) throws IOException {
    EntryDecoder decoder = decoders.computeIfAbsent(lookup.getValueSchema(), EntryDecoder::new);
    lastDecoded = decoder.decode(lookup.getValueBytes(), lookup.getValueOffset(), lookup.getValueLength());
    lastDecidesAlone = lastDecoded != null && HoodieTableMetadataUtil.newerColumnStatsDecideAlone(decoder.isDeleted, decoder.isTightBound);
    return lastDecoded;
  }

  @Override
  protected boolean decidesAlone(HoodieColumnRangeMetadata<Comparable> range) {
    // A range has no flags of its own: those of the entry it was last decoded from. A range of a record merges with the older versions
    return range == lastDecoded && lastDecidesAlone;
  }

  @Override
  protected HoodieColumnRangeMetadata<Comparable> fromColumnStats(HoodieMetadataColumnStats columnStats) {
    return HoodieColumnRangeMetadata.fromColumnStats(columnStats);
  }

  /**
   * Decodes the stored bytes of the entries written with one schema into ranges, through the layout of
   * {@link ColumnStatsEntryLayout}.
   */
  private static final class EntryDecoder {

    private final ResolvingDecoder resolver;
    private BinaryDecoder bytesDecoder;
    // A wrapper of each branch, reused for the minimum and for the maximum
    private final IndexedRecord[] minWrappers = new IndexedRecord[ColumnStatsEntryLayout.wrapperCount()];
    private final IndexedRecord[] maxWrappers = new IndexedRecord[ColumnStatsEntryLayout.wrapperCount()];
    // The value type of the last entry decoded with one, and its metadata
    private int lastTypeOrdinal = -1;
    private String lastAdditionalInfo;
    private ValueMetadata lastValueMetadata;
    // The fields of the entry being decoded
    private String fileName;
    private String columnName;
    private int minWrapper;
    private int maxWrapper;
    private Long valueCount;
    private Long nullCount;
    private Long totalSize;
    private Long totalUncompressedSize;
    private boolean isDeleted;
    private boolean isTightBound;
    private boolean valueTypeSet;
    private int typeOrdinal;
    private String additionalInfo;

    EntryDecoder(HoodieSchema writerSchema) {
      try {
        this.resolver = DecoderFactory.get().resolvingDecoder(writerSchema.toAvroSchema(), ColumnStatsEntryLayout.READER_SCHEMA, null);
      } catch (IOException e) {
        throw new HoodieMetadataException("Cannot resolve the column stats entries of the schema " + writerSchema, e);
      }
    }

    /** The range of the entry stored in the bytes, or null if the payload of the index reads it back into another shape. */
    HoodieColumnRangeMetadata<Comparable> decode(byte[] bytes, int offset, int length) throws IOException {
      bytesDecoder = DecoderFactory.get().binaryDecoder(bytes, offset, length, bytesDecoder);
      resolver.configure(bytesDecoder);
      // The column stats entry is the only field read of the metadata record
      resolver.readFieldOrder();
      if (ColumnStatsEntryLayout.ENTRY_OR_NULL_SCHEMA.getTypes().get(resolver.readIndex()).getType() == Schema.Type.NULL) {
        throw new HoodieMetadataException("The metadata record is not a column stats entry");
      }
      valueTypeSet = false;
      additionalInfo = null;
      for (Schema.Field field : resolver.readFieldOrder()) {
        int position = field.pos();
        if (position == ColumnStatsEntryLayout.FILE_NAME) {
          fileName = readNullableString(field);
        } else if (position == ColumnStatsEntryLayout.COLUMN_NAME) {
          columnName = readNullableString(field);
        } else if (position == ColumnStatsEntryLayout.MIN_VALUE) {
          minWrapper = readBound(minWrappers);
          if (minWrapper == Integer.MIN_VALUE) {
            return null;
          }
        } else if (position == ColumnStatsEntryLayout.MAX_VALUE) {
          maxWrapper = readBound(maxWrappers);
          if (maxWrapper == Integer.MIN_VALUE) {
            return null;
          }
        } else if (position == ColumnStatsEntryLayout.VALUE_COUNT) {
          valueCount = readNullableLong(field);
        } else if (position == ColumnStatsEntryLayout.NULL_COUNT) {
          nullCount = readNullableLong(field);
        } else if (position == ColumnStatsEntryLayout.TOTAL_SIZE) {
          totalSize = readNullableLong(field);
        } else if (position == ColumnStatsEntryLayout.TOTAL_UNCOMPRESSED_SIZE) {
          totalUncompressedSize = readNullableLong(field);
        } else if (position == ColumnStatsEntryLayout.IS_DELETED) {
          isDeleted = resolver.readBoolean();
        } else if (position == ColumnStatsEntryLayout.IS_TIGHT_BOUND) {
          isTightBound = resolver.readBoolean();
        } else if (position == ColumnStatsEntryLayout.VALUE_TYPE) {
          readValueType(field);
        } else {
          throw new HoodieMetadataException("Unknown field of a column stats entry: " + field);
        }
      }
      resolver.drain();
      Object minValue = minWrapper < 0 ? null : minWrappers[minWrapper].get(0);
      Object maxValue = maxWrapper < 0 ? null : maxWrappers[maxWrapper].get(0);
      if (!ColumnStatsEntryLayout.readsAsStored(fileName != null && columnName != null, valueTypeSet, typeOrdinal, additionalInfo,
          minWrapper, minValue, maxWrapper, maxValue)) {
        return null;
      }
      return HoodieColumnRangeMetadata.fromStoredStats(fileName, columnName, minWrapper < 0 ? null : minWrappers[minWrapper],
          maxWrapper < 0 ? null : maxWrappers[maxWrapper], nullCount, valueCount, totalSize, totalUncompressedSize, valueMetadata());
    }

    private ValueMetadata valueMetadata() {
      if (!valueTypeSet) {
        return ValueMetadata.getValueMetadata((HoodieValueTypeInfo) null);
      }
      if (typeOrdinal != lastTypeOrdinal || !Objects.equals(additionalInfo, lastAdditionalInfo)) {
        lastValueMetadata = ValueMetadata.getValueMetadata(new HoodieValueTypeInfo(typeOrdinal, additionalInfo));
        lastTypeOrdinal = typeOrdinal;
        lastAdditionalInfo = additionalInfo;
      }
      return lastValueMetadata;
    }

    /**
     * Reads a minimum or a maximum into the reused wrapper of its branch, and returns its wrapper, -1
     * for none, or {@link Integer#MIN_VALUE} for a wrapper no entry the payload reads back as stored has.
     */
    private int readBound(IndexedRecord[] wrappers) throws IOException {
      int wrapper = ColumnStatsEntryLayout.wrapperOfBranch(resolver.readIndex());
      if (wrapper < 0) {
        resolver.readNull();
        return -1;
      }
      if (!ColumnStatsEntryLayout.mayReadAsStored(wrapper)) {
        return Integer.MIN_VALUE;
      }
      Schema wrapperSchema = ColumnStatsEntryLayout.wrapperSchema(wrapper);
      if (wrappers[wrapper] == null) {
        wrappers[wrapper] = (IndexedRecord) SpecificData.get().newRecord(null, wrapperSchema);
      }
      // A wrapper has one field, its value
      resolver.readFieldOrder();
      wrappers[wrapper].put(0, readPrimitive(wrapperSchema.getFields().get(0).schema()));
      return wrapper;
    }

    private Object readPrimitive(Schema schema) throws IOException {
      switch (schema.getType()) {
        case BOOLEAN:
          return resolver.readBoolean();
        case INT:
          return resolver.readInt();
        case LONG:
          return resolver.readLong();
        case FLOAT:
          return resolver.readFloat();
        case DOUBLE:
          return resolver.readDouble();
        case STRING:
          return resolver.readString();
        case BYTES:
          return resolver.readBytes(null);
        default:
          throw new HoodieMetadataException("Cannot decode a column stats value of the schema " + schema);
      }
    }

    private void readValueType(Schema.Field field) throws IOException {
      if (isNullBranch(field.schema(), resolver.readIndex())) {
        resolver.readNull();
        return;
      }
      valueTypeSet = true;
      for (Schema.Field valueTypeField : resolver.readFieldOrder()) {
        if (valueTypeField.pos() == ColumnStatsEntryLayout.VALUE_TYPE_ORDINAL) {
          typeOrdinal = resolver.readInt();
        } else {
          additionalInfo = readNullableString(valueTypeField);
        }
      }
    }

    private String readNullableString(Schema.Field field) throws IOException {
      if (isNullBranch(field.schema(), resolver.readIndex())) {
        resolver.readNull();
        return null;
      }
      return resolver.readString();
    }

    private Long readNullableLong(Schema.Field field) throws IOException {
      if (isNullBranch(field.schema(), resolver.readIndex())) {
        resolver.readNull();
        return null;
      }
      return resolver.readLong();
    }

    private static boolean isNullBranch(Schema union, int branch) {
      return union.getTypes().get(branch).getType() == Schema.Type.NULL;
    }
  }
}
