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

import org.apache.hudi.avro.model.BooleanWrapper;
import org.apache.hudi.avro.model.BytesWrapper;
import org.apache.hudi.avro.model.DateWrapper;
import org.apache.hudi.avro.model.DecimalWrapper;
import org.apache.hudi.avro.model.DoubleWrapper;
import org.apache.hudi.avro.model.FloatWrapper;
import org.apache.hudi.avro.model.HoodieMetadataColumnStats;
import org.apache.hudi.avro.model.HoodieMetadataRecord;
import org.apache.hudi.avro.model.HoodieValueTypeInfo;
import org.apache.hudi.avro.model.IntWrapper;
import org.apache.hudi.avro.model.LocalDateWrapper;
import org.apache.hudi.avro.model.LongWrapper;
import org.apache.hudi.avro.model.StringWrapper;
import org.apache.hudi.avro.model.TimeMicrosWrapper;
import org.apache.hudi.avro.model.TimestampMicrosWrapper;
import org.apache.hudi.common.avro.HoodieAvroUtils;
import org.apache.hudi.common.avro.HoodieAvroWrapperUtils;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.metadata.stats.HoodieColumnRangeMetadata;
import org.apache.hudi.metadata.stats.ValueMetadata;
import org.apache.hudi.metadata.stats.ValueType;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.IndexedRecord;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.EncoderFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Tests that {@link ColumnRangeMetadataReader} reads the column ranges of column stats entries from their stored bytes
 * as {@link HoodieColumnRangeMetadata#fromColumnStats} gives them for the statistics the payload of the index reads
 * from the same bytes, for every wrapper of a minimum and a maximum, and reads the entries the payload reads into
 * another shape as records.
 */
class TestColumnRangeMetadataReader {

  private static final Schema METADATA_SCHEMA = HoodieMetadataRecord.getClassSchema();
  private static final String FILE_NAME = "2024/01/01/file-é_1-0-1_20240101000000000.parquet";

  static Stream<Arguments> writerSchemas() {
    return Stream.of(
        Arguments.of("current", METADATA_SCHEMA),
        Arguments.of("with meta fields", HoodieSchemaUtils.addMetadataFields(HoodieSchema.fromAvroSchema(METADATA_SCHEMA)).toAvroSchema()),
        Arguments.of("older, without a tight bound and a value type", olderSchema()));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("writerSchemas")
  void testReadsTheRangesThePayloadGives(String name, Schema writerSchema) throws IOException {
    boolean olderWriter = name.startsWith("older");
    int readAsStoredCount = 0;
    for (Entry entry : entries(olderWriter)) {
      byte[] bytes = store(writerSchema, entry.stats);
      ColumnRangeMetadataReader reader = new ColumnRangeMetadataReader(null);
      // The value is a range of a longer array, as it is in a block of an HFile
      assertEquals(Collections.singletonList(rangeOf(HoodieColumnRangeMetadata.fromColumnStats(statsThePayloadGives(writerSchema, bytes)))),
          readRanges(reader, lookupOf(writerSchema, Arrays.asList(bytes), false, key(FILE_NAME), 6)), entry.name);
      assertEquals(entry.readAsStored ? 0 : 1, reader.getRecordsRead(), "records read for " + entry.name);
      readAsStoredCount += entry.readAsStored ? 1 : 0;
    }
    assertEquals(olderWriter ? 15 : 36, readAsStoredCount);
  }

  /**
   * Tests that the newest of two versions of a key is read alone where its statistics decide the merge with the older
   * version, whether its bytes are read as stored or as a record, and that the two are merged as records where not.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("writerSchemas")
  void testReadsTheNewestVersionAloneWhereItDecides(String name, Schema writerSchema) throws IOException {
    boolean olderWriter = name.startsWith("older");
    int decided = 0;
    for (boolean deleted : new boolean[] {false, true}) {
      for (boolean tightBound : new boolean[] {false, true}) {
        for (Entry entry : entries(olderWriter)) {
          String description = entry.name + ", deleted: " + deleted + ", tight bound: " + tightBound;
          byte[] newest = store(writerSchema, HoodieMetadataColumnStats.newBuilder(entry.stats).setIsDeleted(deleted).setIsTightBound(tightBound).build());
          byte[] older = store(writerSchema, HoodieMetadataColumnStats.newBuilder(entry.stats).setValueCount(1L).build());
          Option<IndexedRecord> merged = payloadOf(writerSchema, newest).combineAndGetUpdateValue(payloadOf(writerSchema, older).getInsertValue(null, null).get(), null);
          List<String> expected = merged.isPresent()
              ? Collections.singletonList(rangeOf(HoodieColumnRangeMetadata.fromColumnStats(((HoodieMetadataRecord) merged.get()).getColumnStatsMetadata())))
              : Collections.emptyList();
          ColumnRangeMetadataReader reader = new ColumnRangeMetadataReader(null);
          assertEquals(expected, readRanges(reader, lookupOf(writerSchema, Arrays.asList(newest, older), true, key(FILE_NAME), 0)), description);
          // An older writer stores no tight bound
          boolean decides = !deleted && tightBound && !olderWriter;
          int newestAsRecord = entry.readAsStored ? 0 : 1;
          assertEquals(decides ? newestAsRecord : newestAsRecord + 2, reader.getRecordsRead(), "records read for " + description);
          decided += decides ? 1 : 0;
        }
      }
    }
    assertEquals(olderWriter ? 0 : entries(false).size(), decided);
  }

  /**
   * Tests that a key of two versions is read as the record reader reads it, by the payload merge of the versions: an
   * older stored entry merges with the newest one, and a delete leaves the newest one as it is.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("writerSchemas")
  void testReadsAKeyOfTwoVersionsAsThePayloadMergesThem(String name, Schema writerSchema) throws IOException {
    int read = 0;
    int kept = 0;
    for (Entry entry : entries(name.startsWith("older"))) {
      if (entry.stats.getIsDeleted() || entry.stats.getIsTightBound()) {
        continue;
      }
      for (boolean newestDeleted : new boolean[] {false, true}) {
        for (String older : Arrays.asList("stored in the base file", "stored in a log file", "a delete")) {
          String description = entry.name + ", newest deleted: " + newestDeleted + ", older version " + older;
          byte[] newest = store(writerSchema, HoodieMetadataColumnStats.newBuilder(entry.stats).setIsDeleted(newestDeleted).build());
          // The older version counts other values, so a merge of the two gives another range than either
          byte[] olderBytes = older.equals("a delete") ? null : store(writerSchema, HoodieMetadataColumnStats.newBuilder(entry.stats).setValueCount(1L).build());
          Option<IndexedRecord> merged = olderBytes == null
              ? payloadOf(writerSchema, newest).getInsertValue(null, null)
              : payloadOf(writerSchema, newest).combineAndGetUpdateValue(payloadOf(writerSchema, olderBytes).getInsertValue(null, null).get(), null);
          List<String> expected = merged.isPresent()
              ? Collections.singletonList(rangeOf(HoodieColumnRangeMetadata.fromColumnStats(((HoodieMetadataRecord) merged.get()).getColumnStatsMetadata())))
              : Collections.emptyList();
          ColumnRangeMetadataReader reader = new ColumnRangeMetadataReader(null);
          assertEquals(expected, readRanges(reader, lookupOf(writerSchema, Arrays.asList(newest, olderBytes), older.equals("stored in the base file"),
              key(FILE_NAME), 0)), description);
          // Neither version decides the key alone, so each stored one is read as a record, and the newest one also before,
          // where its bytes do not decode as stored
          assertEquals(1 + (olderBytes == null ? 0 : 1) + (entry.readAsStored ? 0 : 1), reader.getRecordsRead(), "records read for " + description);
          read++;
          kept += expected.size();
        }
      }
    }
    // A deleted newest entry is dropped where it is merged with an older entry, and kept after a delete
    assertEquals(read / 2 + read / 6, kept);
  }

  /**
   * Tests that the reader of the column ranges of some files reads a key of one of them, skips the key of another file
   * by the hash of its file name without reading a version of it, and leaves out an entry whose file name is not one of
   * them although its key ends with the hash of one of them.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("writerSchemas")
  void testReadsTheRangesOfTheFilesOnly(String name, Schema writerSchema) throws IOException {
    HoodieMetadataColumnStats entry = stats(new IntWrapper(1), new IntWrapper(2), null, false, false, 3L);
    byte[] bytes = store(writerSchema, entry);
    List<String> expected = Collections.singletonList(rangeOf(HoodieColumnRangeMetadata.fromColumnStats(statsThePayloadGives(writerSchema, bytes))));
    String otherFile = "2024/01/01/other_1-0-1_20240101000000000.parquet";
    Object[][] cases = {
        {set(FILE_NAME), FILE_NAME, true},
        {set(FILE_NAME, otherFile), FILE_NAME, true},
        {set(otherFile), FILE_NAME, false},
        {set(), FILE_NAME, false},
        // The key of the other file holding the entry of the file: the key is read, the entry left out
        {set(otherFile), otherFile, false}};
    for (Object[] testCase : cases) {
      @SuppressWarnings("unchecked")
      Set<String> files = (Set<String>) testCase[0];
      String keyFile = (String) testCase[1];
      String description = "the entry of a key of " + keyFile + ", read for " + files;
      MetadataKeyedLookup lookup = lookupOf(writerSchema, Collections.singletonList(bytes), false, key(keyFile), 0);
      ColumnRangeMetadataReader reader = new ColumnRangeMetadataReader(files);
      assertEquals((boolean) testCase[2] ? expected : Collections.emptyList(), readRanges(reader, lookup), description);
      boolean skipped = !files.contains(keyFile);
      assertEquals(skipped ? 1 : 0, reader.getKeysSkipped(), description);
      verify(lookup, skipped ? never() : times(1)).readVersion(anyInt());
    }
    // Without file names, every key is read
    assertEquals(expected, readRanges(new ColumnRangeMetadataReader(null),
        lookupOf(writerSchema, Collections.singletonList(bytes), false, key(otherFile), 0)));
  }

  /**
   * Tests that the key the writer of the column stats gives an entry of a file ends with the file suffix of the name of
   * the file, which has the same length for every name, as the reader of the ranges of some files takes it.
   */
  @Test
  void testTheColumnStatsKeyOfAFileEndsWithItsFileSuffix() {
    int suffixLength = HoodieMetadataPayload.getColumnStatsIndexKeyFileSuffix("").length();
    for (String fileName : Arrays.asList("a.parquet", "file-é_1-0-1_20240101000000000.parquet", "x", ".abc.log.1_0-1-2")) {
      String suffix = HoodieMetadataPayload.getColumnStatsIndexKeyFileSuffix(fileName);
      assertEquals(suffixLength, suffix.length(), fileName);
      for (String partition : Arrays.asList("", "2024/01/01")) {
        HoodieColumnRangeMetadata<Comparable> range = HoodieColumnRangeMetadata.<Comparable>create(partition.isEmpty() ? fileName : partition + "/" + fileName,
            "c", 1, 2, 0, 1, 1, 1, ValueMetadata.V1EmptyMetadata.get());
        String key = HoodieMetadataPayload.getColumnStatsIndexKey(partition, range);
        assertTrue(key.endsWith(suffix), key + " of " + fileName);
        assertTrue(new ColumnStatsIndexRawKey(partition, fileName, "c").encode().endsWith(suffix), fileName);
      }
    }
  }

  /**
   * Tests that the wrappers the payload keeps for an entry without a value type are those a generic record of the
   * wrapper is wrapped into again, with the same value, by unwrapping its value and wrapping it.
   */
  @Test
  void testTheWrappersKeptByRewrapAreThoseWrappedIntoThemselves() throws IOException {
    List<String> kept = new ArrayList<>();
    for (int wrapper = 0; wrapper < ColumnStatsEntryLayout.wrapperCount(); wrapper++) {
      Schema schema = ColumnStatsEntryLayout.wrapperSchema(wrapper);
      GenericRecord generic = new GenericData.Record(schema);
      generic.put(0, sampleValue(schema.getFields().get(0).schema()));
      Object rewrapped;
      try {
        rewrapped = HoodieAvroWrapperUtils.wrapValueIntoAvro(HoodieAvroWrapperUtils.unwrapAvroValueWrapper(generic));
      } catch (RuntimeException e) {
        rewrapped = null;
      }
      boolean keeps = rewrapped instanceof GenericRecord && ((GenericRecord) rewrapped).getSchema().getName().equals(schema.getName())
          && Arrays.equals(HoodieAvroUtils.avroToBytes(generic), HoodieAvroUtils.avroToBytes((GenericRecord) rewrapped));
      assertEquals(keeps, HoodieAvroWrapperUtils.isKeptByRewrap(schema.getName()), schema.getName());
      if (keeps) {
        kept.add(schema.getName());
      }
    }
    assertEquals(11, kept.size(), kept.toString());
  }

  /** A value of a primitive schema, as a generic record of it holds one, and null for others. */
  private static Object sampleValue(Schema schema) {
    switch (schema.getType()) {
      case BOOLEAN:
        return true;
      case INT:
        return 19000;
      case LONG:
        return 1709210096789123L;
      case FLOAT:
        return 1.5f;
      case DOUBLE:
        return 2.5d;
      case STRING:
        return new org.apache.avro.util.Utf8("a");
      case BYTES:
        return ByteBuffer.wrap(BigInteger.valueOf(-12345).toByteArray());
      default:
        return null;
    }
  }

  private static Set<String> set(String... names) {
    return new HashSet<>(Arrays.asList(names));
  }

  private static byte[] key(String fileName) {
    return new ColumnStatsIndexRawKey("2024/01/01", fileName, "cé").encode().getBytes(StandardCharsets.UTF_8);
  }

  @SuppressWarnings({"rawtypes", "unchecked"})
  private static List<String> readRanges(ColumnRangeMetadataReader reader, MetadataKeyedLookup lookup) throws IOException {
    List<HoodieColumnRangeMetadata<Comparable>> ranges = new ArrayList<>();
    reader.read(lookup, ranges);
    return ranges.stream().map(TestColumnRangeMetadataReader::rangeOf).collect(Collectors.toList());
  }

  /** The fields of a range, with the class of its minimum and maximum, and the content of bytes. */
  static String rangeOf(HoodieColumnRangeMetadata<?> range) {
    return Stream.of(range.getFilePath(), range.getColumnName(), value(range.getMinValue()), value(range.getMaxValue()), range.getNullCount(),
            range.getValueCount(), range.getTotalSize(), range.getTotalUncompressedSize(), range.getValueMetadata().getValueType(),
            range.getValueMetadata().getValueTypeInfo())
        .map(String::valueOf).collect(Collectors.joining("|"));
  }

  private static String value(Object bound) {
    if (bound == null) {
      return "null";
    } else if (bound instanceof ByteBuffer) {
      ByteBuffer buffer = ((ByteBuffer) bound).duplicate();
      byte[] bytes = new byte[buffer.remaining()];
      buffer.get(bytes);
      return "bytes" + Arrays.toString(bytes);
    }
    return bound + ":" + bound.getClass().getName();
  }

  /**
   * A lookup at a key whose versions, from the newest, hold the given entries, null for a delete, the oldest in the base
   * file with {@code oldestInBaseFile}. The value of a version sits at {@code offset} of a longer array.
   */
  private static MetadataKeyedLookup lookupOf(Schema writerSchema, List<byte[]> versions, boolean oldestInBaseFile, byte[] key, int offset)
      throws IOException {
    MetadataKeyedLookup lookup = mock(MetadataKeyedLookup.class);
    HoodieSchema valueSchema = HoodieSchema.fromAvroSchema(writerSchema);
    List<byte[]> blocks = versions.stream().map(bytes -> {
      if (bytes == null) {
        return null;
      }
      byte[] block = new byte[bytes.length + offset + 7];
      Arrays.fill(block, (byte) 0x7f);
      System.arraycopy(bytes, 0, block, offset, bytes.length);
      return block;
    }).collect(Collectors.toList());
    int[] current = {0};
    when(lookup.getVersionCount()).thenReturn(versions.size());
    when(lookup.isDelete(anyInt())).thenAnswer(invocation -> versions.get(invocation.<Integer>getArgument(0)) == null);
    when(lookup.isInBaseFile(anyInt())).thenAnswer(invocation -> oldestInBaseFile && invocation.<Integer>getArgument(0) == versions.size() - 1);
    when(lookup.readVersion(anyInt())).thenAnswer(invocation -> {
      current[0] = invocation.getArgument(0);
      return versions.get(current[0]) != null;
    });
    when(lookup.getValueSchema()).thenReturn(valueSchema);
    when(lookup.getValueBytes()).thenAnswer(invocation -> blocks.get(current[0]));
    when(lookup.getValueOffset()).thenReturn(offset);
    when(lookup.getValueLength()).thenAnswer(invocation -> versions.get(current[0]).length);
    when(lookup.getKeyBytes()).thenReturn(key);
    when(lookup.getKeyOffset()).thenReturn(0);
    when(lookup.getKeyLength()).thenReturn(key.length);
    return lookup;
  }

  private static final class Entry {
    private final String name;
    private final HoodieMetadataColumnStats stats;
    // Whether the payload reads the entry as it is stored
    private final boolean readAsStored;

    private Entry(String name, HoodieMetadataColumnStats stats, boolean readAsStored) {
      this.name = name;
      this.stats = stats;
      this.readAsStored = readAsStored;
    }
  }

  /** The entries of each kind, without those of a value type for an older writer, which stores none. */
  private static List<Entry> entries(boolean olderWriter) {
    BigDecimal decimal = new BigDecimal("-12345678901234.123456789012345");
    BigDecimal v2Decimal = new BigDecimal("1234567.89");
    List<Entry> entries = new ArrayList<>(Arrays.asList(
        // Entries written without a value type, with the wrapper of each type of value
        untyped("boolean", new BooleanWrapper(false), new BooleanWrapper(true)),
        untyped("int", new IntWrapper(Integer.MIN_VALUE), new IntWrapper(7)),
        untyped("long", new LongWrapper(Long.MIN_VALUE), new LongWrapper(Long.MAX_VALUE)),
        untyped("float", new FloatWrapper(-0.5f), new FloatWrapper(Float.NaN)),
        untyped("double", new DoubleWrapper(Double.NEGATIVE_INFINITY), new DoubleWrapper(1.5)),
        untyped("bytes", new BytesWrapper(ByteBuffer.wrap(new byte[] {0, -1, 7})), new BytesWrapper(ByteBuffer.wrap(new byte[] {1}))),
        untyped("string", new StringWrapper(""), new StringWrapper("été 😀")),
        untyped("date", new DateWrapper(-719162), new DateWrapper(19000)),
        untyped("decimal", new DecimalWrapper(ByteBuffer.wrap(decimal.unscaledValue().toByteArray())),
            new DecimalWrapper(ByteBuffer.wrap(BigDecimal.ONE.setScale(15).unscaledValue().toByteArray()))),
        untyped("timestamp", new TimestampMicrosWrapper(-62135596800000000L), new TimestampMicrosWrapper(1709210096789123L)),
        untyped("local date", new LocalDateWrapper(0), new LocalDateWrapper(2932896)),
        // The payload turns the minimum and the maximum of a time into longs
        new Entry("time", stats(new TimeMicrosWrapper(LocalTime.ofNanoOfDay(1000L)), new TimeMicrosWrapper(LocalTime.of(23, 59, 59, 999999000)),
            null, false, false, 3L), false),
        // No minimum and maximum: a column of nulls, or a tombstone
        new Entry("nulls", stats(null, null, null, false, false, 3L), true),
        new Entry("tombstone", stats(null, null, null, true, false, 3L), true),
        new Entry("tight bound", stats(new IntWrapper(1), new IntWrapper(2), null, false, true, 3L), true),
        new Entry("unknown null count", stats(new IntWrapper(1), new IntWrapper(2), null, false, false, null), true)));
    if (olderWriter) {
      return entries;
    }
    entries.addAll(Arrays.asList(
        // Entries with a value type, each with the wrapper of its primitive
        typed("typed boolean", ValueType.BOOLEAN, new BooleanWrapper(false), new BooleanWrapper(true)),
        typed("typed int", ValueType.INT, new IntWrapper(-3), new IntWrapper(3)),
        typed("typed long", ValueType.LONG, new LongWrapper(-3L), new LongWrapper(3L)),
        typed("typed float", ValueType.FLOAT, new FloatWrapper(-3f), new FloatWrapper(Float.NaN)),
        typed("typed double", ValueType.DOUBLE, new DoubleWrapper(-3d), new DoubleWrapper(3d)),
        typed("typed string", ValueType.STRING, new StringWrapper("a"), new StringWrapper("￿😀")),
        typed("typed bytes", ValueType.BYTES, new BytesWrapper(ByteBuffer.wrap(new byte[0])), new BytesWrapper(ByteBuffer.wrap(new byte[] {-128}))),
        typed("typed fixed", ValueType.FIXED, new BytesWrapper(ByteBuffer.wrap(new byte[] {1, 2})), new BytesWrapper(ByteBuffer.wrap(new byte[] {3, 4}))),
        typed("typed decimal", ValueType.DECIMAL, new BytesWrapper(ByteBuffer.wrap(v2Decimal.negate().unscaledValue().toByteArray())),
            new BytesWrapper(ByteBuffer.wrap(v2Decimal.unscaledValue().toByteArray())), true, "9,2"),
        typed("typed date", ValueType.DATE, new IntWrapper(-1), new IntWrapper(20000)),
        typed("typed time millis", ValueType.TIME_MILLIS, new IntWrapper(0), new IntWrapper(86399999)),
        typed("typed time micros", ValueType.TIME_MICROS, new LongWrapper(0L), new LongWrapper(86399999999L)),
        typed("typed timestamp millis", ValueType.TIMESTAMP_MILLIS, new LongWrapper(-1L), new LongWrapper(1709210096789L)),
        typed("typed timestamp micros", ValueType.TIMESTAMP_MICROS, new LongWrapper(-1L), new LongWrapper(1709210096789123L)),
        typed("typed timestamp nanos", ValueType.TIMESTAMP_NANOS, new LongWrapper(-1L), new LongWrapper(1709210096789123456L)),
        typed("typed local timestamp millis", ValueType.LOCAL_TIMESTAMP_MILLIS, new LongWrapper(0L), new LongWrapper(1709210096789L)),
        typed("typed local timestamp micros", ValueType.LOCAL_TIMESTAMP_MICROS, new LongWrapper(0L), new LongWrapper(1709210096789123L)),
        typed("typed local timestamp nanos", ValueType.LOCAL_TIMESTAMP_NANOS, new LongWrapper(0L), new LongWrapper(1709210096789123456L)),
        typed("typed uuid", ValueType.UUID, new StringWrapper("00000000-0000-0001-0000-000000000002"),
            new StringWrapper("f81d4fae-7dec-11d0-a765-00a0c91e6bf6")),
        typed("typed nulls", ValueType.NULL, null, null),
        typed("typed tombstone", ValueType.INT, null, null),
        // Entries the payload reads into another shape: a value of another wrapper than that of its type, the bytes of a
        // decimal not in their shortest form, a UUID not in its canonical form, a decimal type stated in another form,
        // an additional info for a type without one, and a value type of no stored entry
        typed("typed int stored as a long", ValueType.INT, new LongWrapper(1L), new LongWrapper(2L), false, null),
        typed("typed decimal of padded bytes", ValueType.DECIMAL, new BytesWrapper(ByteBuffer.wrap(new byte[] {0, 5})),
            new BytesWrapper(ByteBuffer.wrap(new byte[] {6})), false, "9,2"),
        typed("typed uuid in upper case", ValueType.UUID, new StringWrapper("F81D4FAE-7DEC-11D0-A765-00A0C91E6BF6"),
            new StringWrapper("f81d4fae-7dec-11d0-a765-00a0c91e6bf6"), false, null),
        typed("typed decimal of another info", ValueType.DECIMAL, new BytesWrapper(ByteBuffer.wrap(new byte[] {5})),
            new BytesWrapper(ByteBuffer.wrap(new byte[] {6})), false, "09,2"),
        typed("typed int with an info", ValueType.INT, new IntWrapper(1), new IntWrapper(2), false, "1,1")));
    return entries;
  }

  private static Entry untyped(String name, Object min, Object max) {
    return new Entry(name, stats(min, max, null, false, false, 3L), true);
  }

  private static Entry typed(String name, ValueType valueType, Object min, Object max) {
    return typed(name, valueType, min, max, true, null);
  }

  private static Entry typed(String name, ValueType valueType, Object min, Object max, boolean readAsStored, String info) {
    return new Entry(name, stats(min, max, new HoodieValueTypeInfo(valueType.ordinal(), info), false, false, 3L), readAsStored);
  }

  private static HoodieMetadataColumnStats stats(Object min, Object max, HoodieValueTypeInfo valueType, boolean deleted, boolean tightBound,
                                                 Long nullCount) {
    return new HoodieMetadataColumnStats(FILE_NAME, "cé", min, max, 10L, nullCount, 1234L, 5678L, deleted, tightBound, valueType);
  }

  /** The bytes an HFile stores for the entry: the metadata record with an empty key, written with the given schema. */
  private static byte[] store(Schema writerSchema, HoodieMetadataColumnStats stats) throws IOException {
    HoodieMetadataRecord record = new HoodieMetadataRecord("", MetadataPartitionType.COLUMN_STATS.getRecordType(), null, null, stats, null, null);
    byte[] current = HoodieAvroUtils.avroToBytes(record);
    if (writerSchema == METADATA_SCHEMA) {
      return current;
    }
    GenericRecord rewritten = new GenericDatumReader<GenericRecord>(METADATA_SCHEMA, writerSchema)
        .read(null, DecoderFactory.get().binaryDecoder(current, null));
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(out, null);
    new GenericDatumWriter<GenericRecord>(writerSchema).write(rewritten, encoder);
    encoder.flush();
    return out.toByteArray();
  }

  /** The statistics the payload of the record a record reader reads from the entry holds. */
  private static HoodieMetadataColumnStats statsThePayloadGives(Schema writerSchema, byte[] bytes) throws IOException {
    return ((HoodieMetadataRecord) payloadOf(writerSchema, bytes).getInsertValue(null, null).get()).getColumnStatsMetadata();
  }

  /** The payload of the record a record reader reads from the entry. */
  private static HoodieMetadataPayload payloadOf(Schema writerSchema, byte[] bytes) throws IOException {
    GenericRecord read = new GenericDatumReader<GenericRecord>(writerSchema, METADATA_SCHEMA).read(null, DecoderFactory.get().binaryDecoder(bytes, null));
    read.put(HoodieMetadataPayload.KEY_FIELD_NAME, "key");
    return new HoodieMetadataPayload(Option.of(read));
  }

  /** The metadata schema before the tight bound and the value type of column stats were added to it. */
  private static Schema olderSchema() {
    List<String> fields = METADATA_SCHEMA.getFields().stream().map(Schema.Field::name)
        .filter(field -> !field.equals(HoodieMetadataPayload.SCHEMA_FIELD_ID_COLUMN_STATS)).collect(Collectors.toList());
    HoodieMetadataColumnStats.SCHEMA$.getFields().stream().map(Schema.Field::name)
        .filter(field -> !field.equals(HoodieMetadataPayload.COLUMN_STATS_FIELD_IS_TIGHT_BOUND) && !field.equals(HoodieMetadataPayload.COLUMN_STATS_FIELD_VALUE_TYPE))
        .forEach(field -> fields.add(HoodieMetadataPayload.SCHEMA_FIELD_ID_COLUMN_STATS + "." + field));
    return HoodieAvroUtils.projectSchema(METADATA_SCHEMA, fields);
  }
}
