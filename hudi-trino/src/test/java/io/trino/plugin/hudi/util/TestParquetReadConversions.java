/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.plugin.hudi.util;

import io.trino.plugin.hive.coercions.TypeCoercer;
import io.trino.spi.TrinoException;
import io.trino.spi.block.ArrayBlockBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.ColumnarArray;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.MapBlockBuilder;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RowBlockBuilder;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.spi.type.UuidType;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaField;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation.TimeUnit;
import org.apache.parquet.schema.Types;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.ObjLongConsumer;

import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.slice.Slices.wrappedBuffer;
import static io.trino.plugin.hudi.HudiErrorCode.HUDI_BAD_DATA;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.TimeType.TIME_MICROS;
import static io.trino.spi.type.TimeType.TIME_MILLIS;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MICROS;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MILLIS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MICROS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.parquet.schema.LogicalTypeAnnotation.listType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.mapType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.stringType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.timeType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.timestampType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.uuidType;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FLOAT;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT96;
import static org.apache.parquet.schema.Type.Repetition.OPTIONAL;
import static org.apache.parquet.schema.Type.Repetition.REPEATED;
import static org.apache.parquet.schema.Type.Repetition.REQUIRED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestParquetReadConversions
{
    private static final TypeOperators TYPE_OPERATORS = new TypeOperators();
    private static final UUID SAMPLE_UUID = UUID.fromString("123e4567-e89b-12d3-a456-426614174000");
    private static final UUID OTHER_UUID = UUID.fromString("00000000-0000-0000-0000-000000000001");
    private static final long EPOCH_MILLIS = 1_700_000_000_123L;

    private static final org.apache.parquet.schema.Type STRING_UUID = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("id");
    private static final org.apache.parquet.schema.Type FIXED_UUID = Types.primitive(FIXED_LEN_BYTE_ARRAY, OPTIONAL).length(16).as(uuidType()).named("id");

    @Test
    void testUuidFromAString()
    {
        TypeCoercer<?, ?> conversion = forColumn(UuidType.UUID, STRING_UUID).orElseThrow();
        assertThat(conversion.getFromType()).isEqualTo(VARBINARY);
        Block converted = conversion.apply(varbinary(SAMPLE_UUID.toString().getBytes(UTF_8), null, OTHER_UUID.toString().getBytes(UTF_8)));
        assertThat(objectValues(UuidType.UUID, converted)).containsExactly(SAMPLE_UUID.toString(), null, OTHER_UUID.toString());
    }

    @Test
    void testFixedUuidNeedsNoConversion()
    {
        // The reader decodes a uuid from a fixed layout itself, annotated or not, at the top level and nested
        org.apache.parquet.schema.Type bareFixed = Types.primitive(FIXED_LEN_BYTE_ARRAY, OPTIONAL).length(16).named("id");
        for (org.apache.parquet.schema.Type fixed : List.of(FIXED_UUID, bareFixed)) {
            assertThat(forColumn(UuidType.UUID, fixed)).isEmpty();
            assertThat(forColumn(new ArrayType(UuidType.UUID), threeLevelList("ids", fixed))).isEmpty();
        }
    }

    @Test
    void testMalformedUuidIsRejected()
    {
        TypeCoercer<?, ?> conversion = forColumn(UuidType.UUID, STRING_UUID).orElseThrow();
        assertThatThrownBy(() -> conversion.apply(varbinary(new byte[10])))
                .isInstanceOf(TrinoException.class)
                .hasMessageContaining("found 10 bytes");
        byte[] notAUuid = "123e4567-e89b-12d3-a456-42661417400z".getBytes();
        assertThatThrownBy(() -> conversion.apply(varbinary(notAUuid)))
                .isInstanceOf(TrinoException.class)
                .hasMessageContaining("Invalid UUID");
    }

    @Test
    void testVectors()
    {
        org.apache.parquet.schema.Type floats = Types.primitive(FIXED_LEN_BYTE_ARRAY, OPTIONAL).length(8).named("v");
        assertVector(REAL, floats,
                ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putFloat(1.5f).putFloat(-2.0f).array(),
                List.of(1.5f, -2.0f));
        org.apache.parquet.schema.Type doubles = Types.primitive(FIXED_LEN_BYTE_ARRAY, REQUIRED).length(16).named("v");
        assertVector(DOUBLE, doubles,
                ByteBuffer.allocate(16).order(ByteOrder.LITTLE_ENDIAN).putDouble(0.25).putDouble(-8.0).array(),
                List.of(0.25, -8.0));
        org.apache.parquet.schema.Type bytes = Types.primitive(FIXED_LEN_BYTE_ARRAY, OPTIONAL).length(3).named("v");
        assertVector(TINYINT, bytes, new byte[] {1, -2, 127}, List.of((byte) 1, (byte) -2, (byte) 127));
    }

    @Test
    void testMalformedVectorIsRejected()
    {
        org.apache.parquet.schema.Type floats = Types.primitive(FIXED_LEN_BYTE_ARRAY, OPTIONAL).length(8).named("v");
        TypeCoercer<?, ?> conversion = forColumn(new ArrayType(REAL), floats).orElseThrow();
        assertThatThrownBy(() -> conversion.apply(varbinary(new byte[6])))
                .isInstanceOf(TrinoException.class)
                .hasMessageContaining("needs a multiple of 4 bytes");
    }

    @Test
    void testVectorOfAnotherLengthThanDeclaredIsRejected()
    {
        org.apache.parquet.schema.Type twoFloats = Types.primitive(FIXED_LEN_BYTE_ARRAY, OPTIONAL).length(8).named("v");
        ArrayType columnType = new ArrayType(REAL);
        // The file column is as long as the declared vector, nullable or not
        assertThat(ParquetReadConversions.forColumn(columnType, twoFloats, HoodieSchema.createVector(2))).isPresent();
        assertThat(ParquetReadConversions.forColumn(columnType, twoFloats, HoodieSchema.createNullable(HoodieSchema.createVector(2)))).isPresent();
        // Three floats declared, two stored: a base read would return arrays of two elements
        assertThatThrownBy(() -> ParquetReadConversions.forColumn(columnType, twoFloats, HoodieSchema.createNullable(HoodieSchema.createVector(3))))
                .isInstanceOf(TrinoException.class)
                .hasMessage("Vector column v has dimension 3 but the file stores 8 bytes, not 12");
    }

    @Test
    void testTypesThatCanNeedAConversion()
    {
        RowType plainRow = RowType.from(List.of(RowType.field("a", BIGINT), RowType.field("b", VARCHAR)));
        RowType rowWithUuid = RowType.from(List.of(RowType.field("a", BIGINT), RowType.field("id", UuidType.UUID)));
        // The types forColumn converts, and containers that hold one at any depth
        for (Type type : List.of(
                UuidType.UUID,
                TIME_MILLIS,
                TIME_MICROS,
                TIMESTAMP_MILLIS,
                TIMESTAMP_TZ_MICROS,
                // A vector reads as an array of its element type
                new ArrayType(REAL),
                new ArrayType(DOUBLE),
                new ArrayType(TINYINT),
                new ArrayType(UuidType.UUID),
                new MapType(VARCHAR, TIMESTAMP_TZ_MILLIS, TYPE_OPERATORS),
                rowWithUuid,
                new ArrayType(new MapType(VARCHAR, rowWithUuid, TYPE_OPERATORS)))) {
            assertThat(ParquetReadConversions.canNeedConversion(type)).as("%s", type).isTrue();
        }
        // No file column gives these a conversion, so a read skips resolving theirs
        for (Type type : List.of(
                BIGINT,
                INTEGER,
                REAL,
                DOUBLE,
                VARCHAR,
                VARBINARY,
                new ArrayType(BIGINT),
                new MapType(VARCHAR, BIGINT, TYPE_OPERATORS),
                plainRow,
                new ArrayType(plainRow))) {
            assertThat(ParquetReadConversions.canNeedConversion(type)).as("%s", type).isFalse();
        }
    }

    @Test
    void testColumnsTheReaderDecodesNeedNoConversion()
    {
        // A real parquet list of floats, as a metastore array<float> column has, and a uuid column the reader cannot
        // decode anyway: both are left to the reader as they are
        org.apache.parquet.schema.Type floatList = Types.optionalGroup().as(listType())
                .addField(Types.repeatedGroup().addField(Types.primitive(FLOAT, OPTIONAL).named("element")).named("list"))
                .named("v");
        assertThat(forColumn(new ArrayType(REAL), floatList)).isEmpty();
        assertThat(forColumn(new ArrayType(REAL), Types.primitive(FLOAT, REPEATED).named("v"))).isEmpty();
        assertThat(forColumn(BIGINT, Types.primitive(INT64, OPTIONAL).named("v"))).isEmpty();
        assertThat(forColumn(UuidType.UUID, Types.optionalGroup().addField(STRING_UUID).named("v"))).isEmpty();
        // A row without UUID or VECTOR fields passes through untouched
        RowType plainRow = RowType.from(List.of(RowType.field("a", BIGINT), RowType.field("b", VARCHAR)));
        org.apache.parquet.schema.Type plainGroup = Types.optionalGroup()
                .addField(Types.primitive(INT64, OPTIONAL).named("a"))
                .addField(Types.primitive(BINARY, OPTIONAL).as(stringType()).named("b"))
                .named("r");
        assertThat(forColumn(plainRow, plainGroup)).isEmpty();
    }

    @Test
    void testRowWithAUuidField()
    {
        RowType rowType = RowType.from(List.of(RowType.field("id", UuidType.UUID), RowType.field("name", VARCHAR)));
        // Parquet field names resolve case-insensitively, as the parquet reader resolves them
        org.apache.parquet.schema.Type group = Types.optionalGroup()
                .addField(Types.primitive(BINARY, OPTIONAL).as(stringType()).named("ID"))
                .addField(Types.primitive(BINARY, OPTIONAL).as(stringType()).named("name"))
                .named("r");

        TypeCoercer<?, ?> conversion = forColumn(rowType, group).orElseThrow();
        assertThat(conversion.getFromType()).isEqualTo(RowType.from(List.of(RowType.field("id", VARBINARY), RowType.field("name", VARCHAR))));

        RowType readType = (RowType) conversion.getFromType();
        Block read = build(readType, 3, builder -> {
            RowBlockBuilder rows = (RowBlockBuilder) builder;
            rows.buildEntry(fields -> {
                VARBINARY.writeSlice(fields.get(0), utf8Slice(SAMPLE_UUID.toString()));
                VARCHAR.writeSlice(fields.get(1), utf8Slice("a"));
            });
            rows.appendNull();
            rows.buildEntry(fields -> {
                fields.get(0).appendNull();
                VARCHAR.writeSlice(fields.get(1), utf8Slice("c"));
            });
        });
        Block converted = conversion.apply(read);
        assertThat(objectValues(rowType, converted)).containsExactly(
                List.of(SAMPLE_UUID.toString(), "a"),
                null,
                Arrays.asList(null, "c"));
    }

    @Test
    void testThreeLevelListOfUuids()
    {
        ArrayType columnType = new ArrayType(UuidType.UUID);
        TypeCoercer<?, ?> conversion = forColumn(columnType, threeLevelList("ids", Types.primitive(BINARY, OPTIONAL).as(stringType()).named("element"))).orElseThrow();
        assertThat(conversion.getFromType()).isEqualTo(new ArrayType(VARBINARY));

        Block read = build(conversion.getFromType(), 3, builder -> {
            ArrayBlockBuilder arrays = (ArrayBlockBuilder) builder;
            arrays.buildEntry(elements -> {
                VARBINARY.writeSlice(elements, utf8Slice(SAMPLE_UUID.toString()));
                elements.appendNull();
            });
            arrays.appendNull();
            arrays.buildEntry(elements -> VARBINARY.writeSlice(elements, utf8Slice(OTHER_UUID.toString())));
        });
        assertThat(objectValues(columnType, conversion.apply(read))).containsExactly(
                Arrays.asList(SAMPLE_UUID.toString(), null),
                null,
                List.of(OTHER_UUID.toString()));
    }

    @Test
    void testMapOfUuids()
    {
        MapType columnType = new MapType(VARCHAR, UuidType.UUID, TYPE_OPERATORS);
        org.apache.parquet.schema.Type map = Types.optionalGroup().as(mapType())
                .addField(Types.repeatedGroup()
                        .addField(Types.primitive(BINARY, REQUIRED).as(stringType()).named("key"))
                        .addField(Types.primitive(BINARY, OPTIONAL).as(stringType()).named("value"))
                        .named("key_value"))
                .named("m");

        TypeCoercer<?, ?> conversion = forColumn(columnType, map).orElseThrow();
        assertThat(conversion.getFromType()).isEqualTo(new MapType(VARCHAR, VARBINARY, TYPE_OPERATORS));

        Block read = build(conversion.getFromType(), 2, builder -> {
            MapBlockBuilder maps = (MapBlockBuilder) builder;
            maps.buildEntry((keys, values) -> {
                VARCHAR.writeSlice(keys, utf8Slice("k"));
                VARBINARY.writeSlice(values, utf8Slice(SAMPLE_UUID.toString()));
            });
            maps.appendNull();
        });
        Block converted = conversion.apply(read);
        assertThat(objectValues(columnType, converted)).containsExactly(Map.of("k", SAMPLE_UUID.toString()), null);
    }

    @Test
    void testTwoLevelListOfUuids()
    {
        // parquet-avro's default (write-old-list-structure) list: the repeated field named "array" is the element
        ArrayType columnType = new ArrayType(UuidType.UUID);
        org.apache.parquet.schema.Type list = Types.optionalGroup().as(listType())
                .addField(Types.primitive(BINARY, REPEATED).as(stringType()).named("array"))
                .named("ids");

        TypeCoercer<?, ?> conversion = forColumn(columnType, list).orElseThrow();
        assertThat(conversion.getFromType()).isEqualTo(new ArrayType(VARBINARY));

        Block read = build(conversion.getFromType(), 2, builder -> {
            ((ArrayBlockBuilder) builder).buildEntry(elements -> VARBINARY.writeSlice(elements, utf8Slice(SAMPLE_UUID.toString())));
            builder.appendNull();
        });
        Block converted = conversion.apply(read);
        assertThat(objectValues(columnType, converted)).containsExactly(List.of(SAMPLE_UUID.toString()), null);
    }

    @Test
    void testNestedTwoLevelLists()
    {
        // parquet-avro's default layout of an array in an array: the inner list group is the outer list's repeated field
        ArrayType uuids = new ArrayType(new ArrayType(UuidType.UUID));
        TypeCoercer<?, ?> uuidConversion = forColumn(uuids, nestedTwoLevelList(Types.primitive(BINARY, REPEATED).as(stringType()).named("array"))).orElseThrow();
        assertThat(uuidConversion.getFromType()).isEqualTo(new ArrayType(new ArrayType(VARBINARY)));
        Block readUuids = build(uuidConversion.getFromType(), 1, builder -> ((ArrayBlockBuilder) builder).buildEntry(
                inner -> ((ArrayBlockBuilder) inner).buildEntry(elements -> VARBINARY.writeSlice(elements, utf8Slice(SAMPLE_UUID.toString())))));
        assertThat(objectValues(uuids, uuidConversion.apply(readUuids))).containsExactly(List.of(List.of(SAMPLE_UUID.toString())));

        ArrayType timestamps = new ArrayType(new ArrayType(TIMESTAMP_TZ_MILLIS));
        TypeCoercer<?, ?> timestampConversion = ParquetReadConversions.forColumn(
                timestamps,
                nestedTwoLevelList(Types.primitive(INT64, REPEATED).as(timestampType(true, TimeUnit.MICROS)).named("array")),
                HoodieSchema.createArray(HoodieSchema.createArray(HoodieSchema.createTimestampMillis()))).orElseThrow();
        assertThat(timestampConversion.getFromType()).isEqualTo(new ArrayType(new ArrayType(BIGINT)));
        assertThat(objectValues(timestamps, timestampConversion.apply(nestedLongs(timestampConversion.getFromType(), BIGINT, EPOCH_MILLIS))))
                .isEqualTo(objectValues(timestamps, nestedLongs(timestamps, TIMESTAMP_TZ_MILLIS, packDateTimeWithZone(EPOCH_MILLIS, UTC_KEY))));
    }

    @Test
    void testRepeatedGroupNamedArray()
    {
        // A repeated group named "array" with one field is the element when the elements are rows, and wraps the element
        // otherwise, as a single-field group can only be read as a row
        GroupType list = Types.optionalGroup().as(listType())
                .addField(Types.repeatedGroup().addField(Types.primitive(BINARY, OPTIONAL).as(stringType()).named("id")).named("array"))
                .named("ids");
        RowType rowType = RowType.from(List.of(RowType.field("id", UuidType.UUID)));
        assertThat(forColumn(new ArrayType(rowType), list).orElseThrow().getFromType())
                .isEqualTo(new ArrayType(RowType.from(List.of(RowType.field("id", VARBINARY)))));
        assertThat(forColumn(new ArrayType(UuidType.UUID), list).orElseThrow().getFromType())
                .isEqualTo(new ArrayType(VARBINARY));
    }

    @Test
    void testEncodedBlocksConvertEachValueOnce()
    {
        TypeCoercer<?, ?> conversion = forColumn(UuidType.UUID, STRING_UUID).orElseThrow();
        // The last entry is malformed, but no position refers to it
        Block dictionary = varbinary(SAMPLE_UUID.toString().getBytes(UTF_8), null, OTHER_UUID.toString().getBytes(UTF_8), new byte[10]);
        Block converted = conversion.apply(DictionaryBlock.create(6, dictionary, new int[] {2, 0, 0, 1, 2, 0}));
        assertThat(converted).isInstanceOfSatisfying(DictionaryBlock.class, block -> assertThat(block.getDictionary().getPositionCount()).isEqualTo(3));
        assertThat(objectValues(UuidType.UUID, converted)).containsExactly(
                OTHER_UUID.toString(), SAMPLE_UUID.toString(), SAMPLE_UUID.toString(), null, OTHER_UUID.toString(), SAMPLE_UUID.toString());
        // A region of a dictionary block refers to its own positions only
        Block region = DictionaryBlock.create(6, dictionary, new int[] {3, 0, 0, 1, 2, 3}).getRegion(1, 4);
        assertThat(objectValues(UuidType.UUID, conversion.apply(region))).containsExactly(
                SAMPLE_UUID.toString(), SAMPLE_UUID.toString(), null, OTHER_UUID.toString());

        Block repeated = conversion.apply(RunLengthEncodedBlock.create(varbinary(SAMPLE_UUID.toString().getBytes(UTF_8)), 3));
        assertThat(repeated).isInstanceOf(RunLengthEncodedBlock.class);
        assertThat(objectValues(UuidType.UUID, repeated)).containsOnly(SAMPLE_UUID.toString()).hasSize(3);
    }

    @Test
    void testMisstatedTimestampsReadInTheTableUnit()
    {
        long epochMillis = EPOCH_MILLIS;
        org.apache.parquet.schema.Type microsUtc = Types.primitive(INT64, OPTIONAL).as(timestampType(true, TimeUnit.MICROS)).named("ts");
        org.apache.parquet.schema.Type bareLong = Types.primitive(INT64, OPTIONAL).named("ts");
        HoodieSchema millisField = HoodieSchema.createNullable(HoodieSchema.createTimestampMillis());

        // A field the table declares millis whose file says MICROS holds millis (#14161)
        TypeCoercer<?, ?> utcMillis = ParquetReadConversions.forColumn(TIMESTAMP_TZ_MILLIS, microsUtc, millisField).orElseThrow();
        assertThat(utcMillis.getFromType()).isEqualTo(BIGINT);
        Block converted = utcMillis.apply(bigints(epochMillis, null));
        assertThat(TIMESTAMP_TZ_MILLIS.getLong(converted, 0)).isEqualTo(packDateTimeWithZone(epochMillis, UTC_KEY));
        assertThat(converted.isNull(1)).isTrue();

        // A bare long under a local timestamp holds the table's unit; Trino holds a short timestamp as micros
        Block localMillis = ParquetReadConversions.forColumn(TIMESTAMP_MILLIS, bareLong, HoodieSchema.createLocalTimestampMillis()).orElseThrow()
                .apply(bigints(epochMillis));
        assertThat(TIMESTAMP_MILLIS.getLong(localMillis, 0)).isEqualTo(epochMillis * 1000);
        Block localMicros = ParquetReadConversions.forColumn(TIMESTAMP_MICROS, bareLong, HoodieSchema.createLocalTimestampMicros()).orElseThrow()
                .apply(bigints(epochMillis * 1000 + 456));
        assertThat(TIMESTAMP_MICROS.getLong(localMicros, 0)).isEqualTo(epochMillis * 1000 + 456);

        // A bare long under a UTC timestamp: a long column promoted under timestamp.logical.type.overrides (#19384)
        Block promotedMillis = ParquetReadConversions.forColumn(TIMESTAMP_TZ_MILLIS, bareLong, HoodieSchema.createTimestampMillis()).orElseThrow()
                .apply(bigints(epochMillis));
        assertThat(TIMESTAMP_TZ_MILLIS.getLong(promotedMillis, 0)).isEqualTo(packDateTimeWithZone(epochMillis, UTC_KEY));
        Block promotedMicros = ParquetReadConversions.forColumn(TIMESTAMP_TZ_MICROS, bareLong, HoodieSchema.createTimestampMicros()).orElseThrow()
                .apply(bigints(epochMillis * 1000 + 456));
        assertThat(TIMESTAMP_TZ_MICROS.getObject(promotedMicros, 0)).isEqualTo(LongTimestampWithTimeZone.fromEpochMillisAndFraction(epochMillis, 456_000_000, UTC_KEY));
        // Before 1970 the fraction still counts up from the millisecond below: -1 micro is 999 micros into milli -1
        Block beforeEpoch = ParquetReadConversions.forColumn(TIMESTAMP_TZ_MICROS, bareLong, HoodieSchema.createTimestampMicros()).orElseThrow()
                .apply(bigints(-1L));
        assertThat(TIMESTAMP_TZ_MICROS.getObject(beforeEpoch, 0)).isEqualTo(LongTimestampWithTimeZone.fromEpochMillisAndFraction(-1, 999_000_000, UTC_KEY));
    }

    @Test
    void testRealMicrosUnderAMillisFieldFail()
    {
        // Spark's row writer wrote real micros for a timestamp-millis field before 1.1.0, under the annotation that
        // otherwise marks mislabelled millis
        org.apache.parquet.schema.Type microsUtc = Types.primitive(INT64, OPTIONAL).as(timestampType(true, TimeUnit.MICROS)).named("ts");
        HoodieSchema millis = HoodieSchema.createTimestampMillis();
        TypeCoercer<?, ?> conversion = ParquetReadConversions.forColumn(TIMESTAMP_TZ_MILLIS, microsUtc, millis).orElseThrow();
        assertOutOfRangeForMillis(() -> conversion.apply(bigints(EPOCH_MILLIS, EPOCH_MILLIS * 1000)), "ts", EPOCH_MILLIS * 1000);

        // The years 1 to 9999 are read, as 9999-12-31 is a common placeholder
        long firstMillis = Instant.parse("0001-01-01T00:00:00Z").toEpochMilli();
        long lastMillis = Instant.parse("9999-12-31T23:59:59.999Z").toEpochMilli();
        Block converted = conversion.apply(bigints(firstMillis, null, lastMillis));
        assertThat(TIMESTAMP_TZ_MILLIS.getLong(converted, 0)).isEqualTo(packDateTimeWithZone(firstMillis, UTC_KEY));
        assertThat(converted.isNull(1)).isTrue();
        assertThat(TIMESTAMP_TZ_MILLIS.getLong(converted, 2)).isEqualTo(packDateTimeWithZone(lastMillis, UTC_KEY));
        assertOutOfRangeForMillis(() -> conversion.apply(bigints(firstMillis - 1)), "ts", firstMillis - 1);
        assertOutOfRangeForMillis(() -> conversion.apply(bigints(lastMillis + 1)), "ts", lastMillis + 1);

        // Nested, the message names the column's path
        ArrayType listType = new ArrayType(TIMESTAMP_TZ_MILLIS);
        TypeCoercer<?, ?> listConversion = ParquetReadConversions.forColumn(listType, threeLevelList("tss", microsUtc), HoodieSchema.createArray(millis)).orElseThrow();
        Block list = build(listConversion.getFromType(), 1, builder -> ((ArrayBlockBuilder) builder).buildEntry(elements -> BIGINT.writeLong(elements, EPOCH_MILLIS * 1000)));
        assertOutOfRangeForMillis(() -> listConversion.apply(list), "tss.list.ts", EPOCH_MILLIS * 1000);

        // A bare INT64 has no annotation that could be right after all: its unit is the one the table declares
        Block bare = ParquetReadConversions.forColumn(TIMESTAMP_TZ_MILLIS, Types.primitive(INT64, OPTIONAL).named("ts"), millis).orElseThrow()
                .apply(bigints(lastMillis + 1));
        assertThat(TIMESTAMP_TZ_MILLIS.getLong(bare, 0)).isEqualTo(packDateTimeWithZone(lastMillis + 1, UTC_KEY));
    }

    @Test
    void testMisstatedTimestampsInNullableContainers()
    {
        long epochMillis = EPOCH_MILLIS;
        org.apache.parquet.schema.Type microsUtc = Types.primitive(INT64, OPTIONAL).as(timestampType(true, TimeUnit.MICROS)).named("ts");
        HoodieSchema millisField = HoodieSchema.createNullable(HoodieSchema.createTimestampMillis());

        org.apache.parquet.schema.Type list = threeLevelList("tss", microsUtc);
        TypeCoercer<?, ?> listConversion = ParquetReadConversions.forColumn(new ArrayType(TIMESTAMP_TZ_MILLIS), list, HoodieSchema.createNullable(HoodieSchema.createArray(millisField))).orElseThrow();
        assertThat(listConversion.getFromType()).isEqualTo(new ArrayType(BIGINT));
        Block readList = build(listConversion.getFromType(), 1, builder -> ((ArrayBlockBuilder) builder).buildEntry(elements -> BIGINT.writeLong(elements, epochMillis)));
        Block convertedElements = ColumnarArray.toColumnarArray(listConversion.apply(readList)).getElementsBlock();
        assertThat(TIMESTAMP_TZ_MILLIS.getLong(convertedElements, 0)).isEqualTo(packDateTimeWithZone(epochMillis, UTC_KEY));

        // The field is matched case-insensitively
        RowType rowType = RowType.from(List.of(RowType.field("ts", TIMESTAMP_TZ_MILLIS)));
        HoodieSchema record = HoodieSchema.createRecord("r", null, null, List.of(HoodieSchemaField.of("TS", millisField, null, HoodieSchema.NULL_VALUE)));
        TypeCoercer<?, ?> rowConversion = ParquetReadConversions.forColumn(rowType, Types.optionalGroup().addField(microsUtc).named("r"), HoodieSchema.createNullable(record)).orElseThrow();
        assertThat(rowConversion.getFromType()).isEqualTo(RowType.from(List.of(RowType.field("ts", BIGINT))));
        Block readRow = build(rowConversion.getFromType(), 1, builder -> ((RowBlockBuilder) builder).buildEntry(fields -> BIGINT.writeLong(fields.getFirst(), epochMillis)));
        Block convertedField = RowBlock.getRowFieldsFromBlock(rowConversion.apply(readRow)).getFirst();
        assertThat(TIMESTAMP_TZ_MILLIS.getLong(convertedField, 0)).isEqualTo(packDateTimeWithZone(epochMillis, UTC_KEY));

        // Several entries in several maps, so each map has to keep its own
        MapType mapType = new MapType(VARCHAR, TIMESTAMP_TZ_MILLIS, TYPE_OPERATORS);
        org.apache.parquet.schema.Type map = Types.optionalGroup().as(mapType())
                .addField(Types.repeatedGroup()
                        .addField(Types.primitive(BINARY, REQUIRED).as(stringType()).named("key"))
                        .addField(microsUtc)
                        .named("key_value"))
                .named("m");
        TypeCoercer<?, ?> mapConversion = ParquetReadConversions.forColumn(mapType, map, HoodieSchema.createNullable(HoodieSchema.createMap(millisField))).orElseThrow();
        assertThat(mapConversion.getFromType()).isEqualTo(new MapType(VARCHAR, BIGINT, TYPE_OPERATORS));
        Block readMaps = timestampMaps(mapConversion.getFromType(), (values, millis) -> BIGINT.writeLong(values, millis));
        Block expectedMaps = timestampMaps(mapType, (values, millis) -> TIMESTAMP_TZ_MILLIS.writeLong(values, packDateTimeWithZone(millis, UTC_KEY)));
        assertThat(objectValues(mapType, mapConversion.apply(readMaps))).isEqualTo(objectValues(mapType, expectedMaps));
    }

    @Test
    void testBareRepeatedPrimitives()
    {
        // A repeated primitive outside any list group is a list of its own values
        ArrayType uuids = new ArrayType(UuidType.UUID);
        TypeCoercer<?, ?> uuidConversion = forColumn(uuids, Types.primitive(BINARY, REPEATED).as(stringType()).named("ids")).orElseThrow();
        assertThat(uuidConversion.getFromType()).isEqualTo(new ArrayType(VARBINARY));
        Block readUuids = build(uuidConversion.getFromType(), 1, builder -> ((ArrayBlockBuilder) builder).buildEntry(elements -> {
            VARBINARY.writeSlice(elements, utf8Slice(SAMPLE_UUID.toString()));
            VARBINARY.writeSlice(elements, utf8Slice(OTHER_UUID.toString()));
        }));
        assertThat(objectValues(uuids, uuidConversion.apply(readUuids))).containsExactly(List.of(SAMPLE_UUID.toString(), OTHER_UUID.toString()));

        ArrayType timestamps = new ArrayType(TIMESTAMP_TZ_MILLIS);
        HoodieSchema schema = HoodieSchema.createArray(HoodieSchema.createTimestampMillis());
        for (org.apache.parquet.schema.Type repeated : List.of(
                Types.primitive(INT64, REPEATED).as(timestampType(true, TimeUnit.MICROS)).named("tss"),
                Types.primitive(INT64, REPEATED).named("tss"))) {
            TypeCoercer<?, ?> conversion = ParquetReadConversions.forColumn(timestamps, repeated, schema).orElseThrow();
            assertThat(conversion.getFromType()).isEqualTo(new ArrayType(BIGINT));
            Block read = build(conversion.getFromType(), 1, builder -> ((ArrayBlockBuilder) builder).buildEntry(elements -> BIGINT.writeLong(elements, EPOCH_MILLIS)));
            Block expected = build(timestamps, 1, builder -> ((ArrayBlockBuilder) builder).buildEntry(
                    elements -> TIMESTAMP_TZ_MILLIS.writeLong(elements, packDateTimeWithZone(EPOCH_MILLIS, UTC_KEY))));
            assertThat(objectValues(timestamps, conversion.apply(read))).isEqualTo(objectValues(timestamps, expected));
        }
    }

    @Test
    void testMisstatedTimestampsInAShreddedVariant()
    {
        // A VARIANT is a row to Trino, and its typed_value carries a schema like any other field
        HoodieSchema variant = HoodieSchema.createNullable(HoodieSchema.createVariantShredded(HoodieSchema.createTimestampMillis()));
        RowType rowType = (RowType) new TrinoTypeMapper(TYPE_OPERATORS).toTypeSystem(variant);
        for (org.apache.parquet.schema.Type typedValue : List.of(
                Types.primitive(INT64, OPTIONAL).as(timestampType(true, TimeUnit.MICROS)).named("typed_value"),
                Types.primitive(INT64, OPTIONAL).named("typed_value"))) {
            GroupType group = Types.optionalGroup()
                    .addField(Types.primitive(BINARY, REQUIRED).named("metadata"))
                    .addField(Types.primitive(BINARY, OPTIONAL).named("value"))
                    .addField(typedValue)
                    .named("v");
            TypeCoercer<?, ?> conversion = ParquetReadConversions.forColumn(rowType, group, variant).orElseThrow();
            assertThat(conversion.getFromType()).isEqualTo(RowType.from(List.of(
                    RowType.field("metadata", VARBINARY), RowType.field("value", VARBINARY), RowType.field("typed_value", BIGINT))));
            Block read = build(conversion.getFromType(), 1, builder -> ((RowBlockBuilder) builder).buildEntry(fields -> {
                VARBINARY.writeSlice(fields.get(0), utf8Slice("m"));
                fields.get(1).appendNull();
                BIGINT.writeLong(fields.get(2), EPOCH_MILLIS);
            }));
            Block converted = RowBlock.getRowFieldsFromBlock(conversion.apply(read)).get(2);
            assertThat(TIMESTAMP_TZ_MILLIS.getLong(converted, 0)).isEqualTo(packDateTimeWithZone(EPOCH_MILLIS, UTC_KEY));
        }
    }

    @Test
    void testFieldsThatDifferOnlyByCase()
    {
        HoodieSchema millis = HoodieSchema.createTimestampMillis();
        HoodieSchema micros = HoodieSchema.createTimestampMicros();
        HoodieSchema record = HoodieSchema.createRecord("r", null, null, List.of(
                HoodieSchemaField.of("TS", millis, null, null),
                HoodieSchemaField.of("ts", micros, null, null)));
        assertThat(ParquetReadConversions.fieldSchema(record, "ts")).isEqualTo(micros);
        assertThat(ParquetReadConversions.fieldSchema(record, "TS")).isEqualTo(millis);
        assertThat(ParquetReadConversions.fieldSchema(record, "Ts")).isEqualTo(millis);
        assertThat(ParquetReadConversions.fieldSchema(record, "other")).isNull();

        // The reader picks the "ts" column, which holds the micros its own field declares. "TS" would need a repair, as
        // its annotation misstates the millis its field declares
        org.apache.parquet.schema.Type lowerCase = Types.primitive(INT64, OPTIONAL).as(timestampType(true, TimeUnit.MICROS)).named("ts");
        org.apache.parquet.schema.Type upperCase = Types.primitive(INT64, OPTIONAL).as(timestampType(true, TimeUnit.MICROS)).named("TS");
        GroupType group = Types.optionalGroup().addField(upperCase).addField(lowerCase).named("r");
        assertThat(ParquetReadConversions.forColumn(RowType.from(List.of(RowType.field("ts", TIMESTAMP_TZ_MICROS))), group, record)).isEmpty();
        // It picks "ts" for a row field named "TS" as well, as it lowercases the name first
        assertThat(ParquetReadConversions.forColumn(RowType.from(List.of(RowType.field("TS", TIMESTAMP_TZ_MILLIS))), group, record)).isEmpty();
    }

    @Test
    void testTimestampOverflowIsBadData()
    {
        org.apache.parquet.schema.Type bareLong = Types.primitive(INT64, OPTIONAL).named("ts");
        TypeCoercer<?, ?> local = ParquetReadConversions.forColumn(TIMESTAMP_MILLIS, bareLong, HoodieSchema.createLocalTimestampMillis()).orElseThrow();
        assertBadData(() -> local.apply(bigints(Long.MAX_VALUE)), "Timestamp out of range: 9223372036854775807 MILLIS");
        // Fits a long as micros, but not the bits a timestamp with time zone has for its millis
        TypeCoercer<?, ?> utc = ParquetReadConversions.forColumn(TIMESTAMP_TZ_MILLIS, bareLong, HoodieSchema.createTimestampMillis()).orElseThrow();
        assertBadData(() -> utc.apply(bigints(9_000_000_000_000_000L)), "Timestamp out of range: 9000000000000000 MILLIS");
    }

    @Test
    void testTimesWithoutAnAnnotation()
    {
        // 01:02:03.004 and 01:02:03.004005, as the Spark row writer stores them
        org.apache.parquet.schema.Type bareInt = Types.primitive(INT32, OPTIONAL).named("t");
        TypeCoercer<?, ?> millis = forColumn(TIME_MILLIS, bareInt).orElseThrow();
        assertThat(millis.getFromType()).isEqualTo(INTEGER);
        Block convertedMillis = millis.apply(integers(3_723_004, null, 0, 86_399_999));
        assertThat(TIME_MILLIS.getLong(convertedMillis, 0)).isEqualTo(3_723_004_000_000_000L);
        assertThat(convertedMillis.isNull(1)).isTrue();
        assertThat(TIME_MILLIS.getLong(convertedMillis, 2)).isZero();
        assertThat(TIME_MILLIS.getLong(convertedMillis, 3)).isEqualTo(86_399_999_000_000_000L);

        org.apache.parquet.schema.Type bareLong = Types.primitive(INT64, OPTIONAL).named("t");
        TypeCoercer<?, ?> micros = forColumn(TIME_MICROS, bareLong).orElseThrow();
        assertThat(micros.getFromType()).isEqualTo(BIGINT);
        assertThat(TIME_MICROS.getLong(micros.apply(bigints(3_723_004_005L)), 0)).isEqualTo(3_723_004_005_000_000L);

        // A day has 86,400,000 milliseconds, counted from 0
        assertBadData(() -> millis.apply(integers(86_400_000)), "out of range for time(3)");
        assertBadData(() -> millis.apply(integers(-1)), "out of range for time(3)");
        assertBadData(() -> micros.apply(bigints(86_400_000_000L)), "out of range for time(6)");

        // Nested
        assertThat(forColumn(new ArrayType(TIME_MILLIS), threeLevelList("ts", bareInt)).orElseThrow().getFromType()).isEqualTo(new ArrayType(INTEGER));
        // The reader decodes annotated columns itself, and a width of the other unit is no layout Hudi writes
        assertThat(forColumn(TIME_MILLIS, Types.primitive(INT32, OPTIONAL).as(timeType(true, TimeUnit.MILLIS)).named("t"))).isEmpty();
        assertThat(forColumn(TIME_MICROS, Types.primitive(INT64, OPTIONAL).as(timeType(true, TimeUnit.MICROS)).named("t"))).isEmpty();
        assertThat(forColumn(TIME_MILLIS, bareLong)).isEmpty();
        assertThat(forColumn(TIME_MICROS, bareInt)).isEmpty();
    }

    @Test
    void testTrustedTimestampAnnotationsNeedNoConversion()
    {
        org.apache.parquet.schema.Type millisUtc = Types.primitive(INT64, OPTIONAL).as(timestampType(true, TimeUnit.MILLIS)).named("ts");
        org.apache.parquet.schema.Type microsUtc = Types.primitive(INT64, OPTIONAL).as(timestampType(true, TimeUnit.MICROS)).named("ts");
        org.apache.parquet.schema.Type bareLong = Types.primitive(INT64, OPTIONAL).named("ts");
        assertThat(ParquetReadConversions.forColumn(TIMESTAMP_TZ_MILLIS, millisUtc, HoodieSchema.createTimestampMillis())).isEmpty();
        assertThat(ParquetReadConversions.forColumn(TIMESTAMP_TZ_MICROS, microsUtc, HoodieSchema.createTimestampMicros())).isEmpty();
        // A millis file under a micros field is a lossless widening the reader handles
        assertThat(ParquetReadConversions.forColumn(TIMESTAMP_TZ_MICROS, millisUtc, HoodieSchema.createTimestampMicros())).isEmpty();
        // A local MICROS under a local millis field holds real micros when the row writer annotated a timestamp_ntz,
        // so the base read follows the parquet readers' SchemaRepair, which leaves it alone
        org.apache.parquet.schema.Type microsLocal = Types.primitive(INT64, OPTIONAL).as(timestampType(false, TimeUnit.MICROS)).named("ts");
        assertThat(ParquetReadConversions.forColumn(TIMESTAMP_MILLIS, microsLocal, HoodieSchema.createLocalTimestampMillis())).isEmpty();
        // Nor a UTC MICROS under a local millis field, or the reverse
        assertThat(ParquetReadConversions.forColumn(TIMESTAMP_MILLIS, microsUtc, HoodieSchema.createLocalTimestampMillis())).isEmpty();
        assertThat(ParquetReadConversions.forColumn(TIMESTAMP_TZ_MILLIS, microsLocal, HoodieSchema.createTimestampMillis())).isEmpty();
        // An INT96 carries no annotation either, but is a timestamp of its own that the reader decodes
        assertThat(ParquetReadConversions.forColumn(TIMESTAMP_TZ_MICROS, Types.primitive(INT96, OPTIONAL).named("ts"), HoodieSchema.createTimestampMicros())).isEmpty();
        // Without the field's schema nothing says which unit the table declares, so the columns that convert with one
        // are left to the reader
        assertThat(forColumn(TIMESTAMP_TZ_MILLIS, microsUtc)).isEmpty();
        assertThat(forColumn(TIMESTAMP_TZ_MILLIS, bareLong)).isEmpty();
    }

    private static Optional<TypeCoercer<? extends Type, ? extends Type>> forColumn(Type columnType, org.apache.parquet.schema.Type parquetType)
    {
        return ParquetReadConversions.forColumn(columnType, parquetType, null);
    }

    private static GroupType threeLevelList(String name, org.apache.parquet.schema.Type element)
    {
        return Types.optionalGroup().as(listType())
                .addField(Types.repeatedGroup().addField(element).named("list"))
                .named(name);
    }

    private static GroupType nestedTwoLevelList(org.apache.parquet.schema.Type element)
    {
        return Types.optionalGroup().as(listType())
                .addField(Types.repeatedGroup().as(listType()).addField(element).named("array"))
                .named("v");
    }

    private static Block nestedLongs(Type type, Type elementType, long value)
    {
        return build(type, 1, builder -> ((ArrayBlockBuilder) builder).buildEntry(
                inner -> ((ArrayBlockBuilder) inner).buildEntry(elements -> elementType.writeLong(elements, value))));
    }

    private static Block timestampMaps(Type mapType, ObjLongConsumer<BlockBuilder> writeMillis)
    {
        return build(mapType, 3, builder -> {
            MapBlockBuilder maps = (MapBlockBuilder) builder;
            maps.buildEntry((keys, values) -> {
                VARCHAR.writeSlice(keys, utf8Slice("a"));
                writeMillis.accept(values, EPOCH_MILLIS);
                VARCHAR.writeSlice(keys, utf8Slice("b"));
                values.appendNull();
            });
            maps.appendNull();
            maps.buildEntry((keys, values) -> {
                VARCHAR.writeSlice(keys, utf8Slice("c"));
                writeMillis.accept(values, EPOCH_MILLIS + 1);
                VARCHAR.writeSlice(keys, utf8Slice("d"));
                writeMillis.accept(values, EPOCH_MILLIS + 2);
            });
        });
    }

    private static void assertOutOfRangeForMillis(ThrowingCallable read, String column, long value)
    {
        assertBadData(read, "Column '%s'".formatted(column), "value %s is out of range for milliseconds".formatted(value));
    }

    private static void assertBadData(ThrowingCallable read, String... messageParts)
    {
        assertThatThrownBy(read)
                .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(HUDI_BAD_DATA.toErrorCode()))
                .hasMessageContainingAll(messageParts);
    }

    private static Block integers(Integer... values)
    {
        return build(INTEGER, values.length, builder -> {
            for (Integer value : values) {
                if (value == null) {
                    builder.appendNull();
                }
                else {
                    INTEGER.writeLong(builder, value);
                }
            }
        });
    }

    private static Block bigints(Long... values)
    {
        return build(BIGINT, values.length, builder -> {
            for (Long value : values) {
                if (value == null) {
                    builder.appendNull();
                }
                else {
                    BIGINT.writeLong(builder, value);
                }
            }
        });
    }

    private static void assertVector(Type elementType, org.apache.parquet.schema.Type parquetType, byte[] littleEndianBytes, List<Object> expectedElements)
    {
        ArrayType columnType = new ArrayType(elementType);
        TypeCoercer<?, ?> conversion = forColumn(columnType, parquetType).orElseThrow();
        assertThat(conversion.getFromType()).isEqualTo(VARBINARY);
        Block converted = conversion.apply(varbinary(littleEndianBytes, null));
        assertThat(objectValues(columnType, converted)).containsExactly(expectedElements, null);
    }

    private static Block varbinary(byte[]... values)
    {
        return build(VARBINARY, values.length, builder -> {
            for (byte[] value : values) {
                if (value == null) {
                    builder.appendNull();
                }
                else {
                    VARBINARY.writeSlice(builder, wrappedBuffer(value));
                }
            }
        });
    }

    private static Block build(Type type, int expectedEntries, Consumer<BlockBuilder> writer)
    {
        BlockBuilder builder = type.createBlockBuilder(null, expectedEntries);
        writer.accept(builder);
        return builder.build();
    }

    private static List<Object> objectValues(Type type, Block block)
    {
        List<Object> values = new ArrayList<>(block.getPositionCount());
        for (int position = 0; position < block.getPositionCount(); position++) {
            values.add(type.getObjectValue(block, position));
        }
        return values;
    }
}
