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

import io.trino.metastore.HiveType;
import io.trino.plugin.hive.HiveColumnHandle;
import io.trino.plugin.hive.HivePartitionKey;
import io.trino.plugin.hudi.HudiSplit;
import io.trino.plugin.hudi.file.HudiBaseFile;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.SplitWeight;
import io.trino.spi.TrinoException;
import io.trino.spi.block.ArrayBlockBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.MapBlockBuilder;
import io.trino.spi.block.RowBlockBuilder;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.SqlDecimal;
import io.trino.spi.type.SqlTimestamp;
import io.trino.spi.type.SqlTimestampWithTimeZone;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.spi.type.UuidType;
import org.apache.avro.Conversions;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.IndexedRecord;
import org.apache.avro.util.Utf8;
import org.apache.hudi.common.avro.AvroOrderingValueConverter;
import org.apache.hudi.common.avro.AvroRecordContext;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaField;
import org.apache.hudi.common.schema.HoodieSchemaType;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneId;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TimeZone;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.ObjLongConsumer;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.slice.Slices.wrappedBuffer;
import static io.trino.plugin.hudi.HudiErrorCode.HUDI_BAD_DATA;
import static io.trino.plugin.hudi.util.HoodieSchemaAvroSerializer.rowFieldIndex;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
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
import static io.trino.spi.type.UuidType.javaUuidToTrinoUuid;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.lang.Float.floatToRawIntBits;
import static java.lang.Math.floorDiv;
import static java.lang.Math.floorMod;
import static java.time.ZoneOffset.UTC;
import static org.apache.hudi.common.avro.HoodieAvroUtils.avroToBytes;
import static org.apache.hudi.common.avro.HoodieAvroUtils.bytesToAvro;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestHoodieSchemaAvroSerializer
{
    private static final TrinoTypeMapper TYPE_MAPPER = new TrinoTypeMapper(new TypeOperators());

    private static final UUID SAMPLE_UUID = UUID.fromString("123e4567-e89b-12d3-a456-426614174000");
    // 2023-11-14T22:13:20.123456Z
    private static final long EPOCH_MILLIS = 1_700_000_000_123L;
    private static final long EPOCH_MICROS = 1_700_000_000_123_456L;
    // 12:34:56.789123
    private static final long MICROS_OF_DAY = 45_296_789_123L;
    private static final int MILLIS_OF_DAY = 45_296_789;

    /**
     * One case per Hudi type: how to write a value of the mapper's Trino type, and the Avro-native value serialize()
     * must turn it into.
     */
    record TypeCase(String description, HoodieSchema fieldSchema, Consumer<BlockBuilder> writer, Object expectedAvro)
    {
        @Override
        public String toString()
        {
            return description;
        }
    }

    static Stream<TypeCase> typeCases()
    {
        HoodieSchema enumSchema = HoodieSchema.createEnum("color", null, null, List.of("RED", "GREEN"));
        HoodieSchema fixedSchema = HoodieSchema.createFixed("md5", null, null, 4);
        HoodieSchema fixedUuidSchema = HoodieSchema.fromAvroSchema(LogicalTypes.uuid().addToSchema(Schema.createFixed("uuid_fixed", null, null, 16)));
        HoodieSchema bytesDecimalSchema = HoodieSchema.createDecimal(10, 2);
        HoodieSchema longBytesDecimalSchema = HoodieSchema.createDecimal(20, 4);
        HoodieSchema fixedDecimalSchema = HoodieSchema.createDecimal("amount", null, null, 20, 4, 9);
        HoodieSchema pointSchema = HoodieSchema.createRecord("point", null, null, List.of(
                HoodieSchemaField.of("name", HoodieSchema.create(HoodieSchemaType.STRING)),
                HoodieSchemaField.of("at", HoodieSchema.createNullable(HoodieSchema.createLocalTimestampMicros()), null, HoodieSchema.NULL_VALUE)));
        HoodieSchema keyedSchema = HoodieSchema.createRecord("keyed", null, null, List.of(
                HoodieSchemaField.of("id", HoodieSchema.createUUID()),
                HoodieSchemaField.of("tags", HoodieSchema.createArray(HoodieSchema.create(HoodieSchemaType.STRING)))));
        HoodieSchema blobSchema = HoodieSchema.createBlob();
        HoodieSchema variantSchema = HoodieSchema.createVariant();

        return Stream.of(
                new TypeCase("boolean", HoodieSchema.create(HoodieSchemaType.BOOLEAN), output -> BOOLEAN.writeBoolean(output, true), true),
                new TypeCase("int", HoodieSchema.create(HoodieSchemaType.INT), output -> INTEGER.writeLong(output, -42), -42),
                new TypeCase("long", HoodieSchema.create(HoodieSchemaType.LONG), output -> BIGINT.writeLong(output, 1L << 40), 1L << 40),
                new TypeCase("float", HoodieSchema.create(HoodieSchemaType.FLOAT), output -> REAL.writeLong(output, floatToRawIntBits(1.5f)), 1.5f),
                new TypeCase("double", HoodieSchema.create(HoodieSchemaType.DOUBLE), output -> DOUBLE.writeDouble(output, 2.25), 2.25),
                new TypeCase("string", HoodieSchema.create(HoodieSchemaType.STRING), output -> VARCHAR.writeSlice(output, utf8Slice("h\u00e9llo")), new Utf8("h\u00e9llo")),
                new TypeCase("enum", enumSchema, output -> VARCHAR.writeSlice(output, utf8Slice("GREEN")),
                        new GenericData.EnumSymbol(enumSchema.toAvroSchema(), "GREEN")),
                new TypeCase("bytes", HoodieSchema.create(HoodieSchemaType.BYTES), output -> VARBINARY.writeSlice(output, wrappedBuffer(new byte[] {1, 2, 3})),
                        ByteBuffer.wrap(new byte[] {1, 2, 3})),
                new TypeCase("fixed", fixedSchema, output -> VARBINARY.writeSlice(output, wrappedBuffer(new byte[] {1, 2, 3, 4})),
                        new GenericData.Fixed(fixedSchema.toAvroSchema(), new byte[] {1, 2, 3, 4})),
                new TypeCase("uuid over string", HoodieSchema.createUUID(), output -> UuidType.UUID.writeSlice(output, javaUuidToTrinoUuid(SAMPLE_UUID)),
                        new Utf8(SAMPLE_UUID.toString())),
                new TypeCase("uuid over fixed(16)", fixedUuidSchema, output -> UuidType.UUID.writeSlice(output, javaUuidToTrinoUuid(SAMPLE_UUID)),
                        new GenericData.Fixed(fixedUuidSchema.toAvroSchema(), uuidBytes(SAMPLE_UUID))),
                new TypeCase("decimal over bytes", bytesDecimalSchema, output -> TYPE_MAPPER.toTypeSystem(bytesDecimalSchema).writeLong(output, -12345),
                        ByteBuffer.wrap(BigInteger.valueOf(-12345).toByteArray())),
                new TypeCase("long decimal over bytes", longBytesDecimalSchema,
                        output -> TYPE_MAPPER.toTypeSystem(longBytesDecimalSchema).writeObject(output, Int128.valueOf(-123_456_789L)),
                        ByteBuffer.wrap(BigInteger.valueOf(-123_456_789L).toByteArray())),
                // A long decimal, padded to its fixed size with the sign byte the way Avro's own conversion pads it
                new TypeCase("decimal over fixed", fixedDecimalSchema,
                        output -> TYPE_MAPPER.toTypeSystem(fixedDecimalSchema).writeObject(output, Int128.valueOf(-123_456_789L)),
                        new Conversions.DecimalConversion().toFixed(new BigDecimal("-12345.6789"), fixedDecimalSchema.toAvroSchema(), fixedDecimalSchema.toAvroSchema().getLogicalType())),
                new TypeCase("date", HoodieSchema.createDate(), output -> DATE.writeLong(output, 19_000), 19_000),
                new TypeCase("time-millis", HoodieSchema.createTimeMillis(), output -> TIME_MILLIS.writeLong(output, MILLIS_OF_DAY * 1_000_000_000L), MILLIS_OF_DAY),
                new TypeCase("time-micros", HoodieSchema.createTimeMicros(), output -> TIME_MICROS.writeLong(output, MICROS_OF_DAY * 1_000_000L), MICROS_OF_DAY),
                new TypeCase("timestamp-millis", HoodieSchema.createTimestampMillis(),
                        output -> TIMESTAMP_TZ_MILLIS.writeLong(output, packDateTimeWithZone(EPOCH_MILLIS, UTC_KEY)), EPOCH_MILLIS),
                new TypeCase("timestamp-micros", HoodieSchema.createTimestampMicros(),
                        output -> TIMESTAMP_TZ_MICROS.writeObject(output, LongTimestampWithTimeZone.fromEpochMillisAndFraction(EPOCH_MILLIS, 456_000_000, UTC_KEY)), EPOCH_MICROS),
                new TypeCase("local-timestamp-millis", HoodieSchema.createLocalTimestampMillis(), output -> TIMESTAMP_MILLIS.writeLong(output, EPOCH_MILLIS * 1000), EPOCH_MILLIS),
                new TypeCase("local-timestamp-micros", HoodieSchema.createLocalTimestampMicros(), output -> TIMESTAMP_MICROS.writeLong(output, EPOCH_MICROS), EPOCH_MICROS),
                new TypeCase("array", HoodieSchema.createArray(HoodieSchema.createNullable(HoodieSchema.create(HoodieSchemaType.LONG))),
                        output -> ((ArrayBlockBuilder) output).buildEntry(elements -> {
                            BIGINT.writeLong(elements, 1);
                            elements.appendNull();
                            BIGINT.writeLong(elements, 3);
                        }),
                        Arrays.asList(1L, null, 3L)),
                new TypeCase("map", HoodieSchema.createMap(HoodieSchema.createNullable(HoodieSchema.createDate())),
                        output -> ((MapBlockBuilder) output).buildEntry((keys, values) -> {
                            VARCHAR.writeSlice(keys, utf8Slice("a"));
                            DATE.writeLong(values, 19_000);
                            VARCHAR.writeSlice(keys, utf8Slice("b"));
                            values.appendNull();
                        }),
                        mapOf("a", 19_000, "b", null)),
                new TypeCase("record", pointSchema,
                        output -> ((RowBlockBuilder) output).buildEntry(fields -> {
                            VARCHAR.writeSlice(fields.get(0), utf8Slice("p"));
                            fields.get(1).appendNull();
                        }),
                        record(pointSchema, "p", null)),
                new TypeCase("array of records nesting a uuid and an array", HoodieSchema.createArray(keyedSchema),
                        output -> ((ArrayBlockBuilder) output).buildEntry(elements -> ((RowBlockBuilder) elements).buildEntry(fields -> {
                            UuidType.UUID.writeSlice(fields.get(0), javaUuidToTrinoUuid(SAMPLE_UUID));
                            ((ArrayBlockBuilder) fields.get(1)).buildEntry(tags -> VARCHAR.writeSlice(tags, utf8Slice("t")));
                        })),
                        List.of(record(keyedSchema, SAMPLE_UUID.toString(), List.of("t")))),
                new TypeCase("blob", blobSchema,
                        output -> ((RowBlockBuilder) output).buildEntry(fields -> {
                            VARCHAR.writeSlice(fields.get(0), utf8Slice("OUT_OF_LINE"));
                            fields.get(1).appendNull();
                            ((RowBlockBuilder) fields.get(2)).buildEntry(reference -> {
                                VARCHAR.writeSlice(reference.get(0), utf8Slice("s3://bucket/blob"));
                                BIGINT.writeLong(reference.get(1), 10);
                                reference.get(2).appendNull();
                                BOOLEAN.writeBoolean(reference.get(3), true);
                            });
                        }),
                        blobRecord(blobSchema)),
                new TypeCase("variant", variantSchema,
                        output -> ((RowBlockBuilder) output).buildEntry(fields -> {
                            VARBINARY.writeSlice(fields.get(0), wrappedBuffer(new byte[] {1}));
                            VARBINARY.writeSlice(fields.get(1), wrappedBuffer(new byte[] {12, 5}));
                        }),
                        record(variantSchema, ByteBuffer.wrap(new byte[] {1}), ByteBuffer.wrap(new byte[] {12, 5}))),
                vectorCase(HoodieSchema.Vector.VectorElementType.FLOAT, output -> {
                    REAL.writeLong(output, floatToRawIntBits(1.0f));
                    REAL.writeLong(output, floatToRawIntBits(-2.5f));
                    REAL.writeLong(output, floatToRawIntBits(3.25f));
                }, ByteBuffer.allocate(12).order(ByteOrder.LITTLE_ENDIAN).putFloat(1.0f).putFloat(-2.5f).putFloat(3.25f).array()),
                vectorCase(HoodieSchema.Vector.VectorElementType.DOUBLE, output -> {
                    DOUBLE.writeDouble(output, 1.0);
                    DOUBLE.writeDouble(output, -2.5);
                    DOUBLE.writeDouble(output, 3.25);
                }, ByteBuffer.allocate(24).order(ByteOrder.LITTLE_ENDIAN).putDouble(1.0).putDouble(-2.5).putDouble(3.25).array()),
                vectorCase(HoodieSchema.Vector.VectorElementType.INT8, output -> {
                    TINYINT.writeLong(output, 1);
                    TINYINT.writeLong(output, -2);
                    TINYINT.writeLong(output, 127);
                }, new byte[] {1, -2, 127}));
    }

    private static TypeCase vectorCase(HoodieSchema.Vector.VectorElementType elementType, Consumer<BlockBuilder> elementWriter, byte[] littleEndianBytes)
    {
        HoodieSchema vectorSchema = HoodieSchema.createVector(3, elementType);
        return new TypeCase(
                "vector of " + elementType,
                vectorSchema,
                output -> ((ArrayBlockBuilder) output).buildEntry(elementWriter::accept),
                new GenericData.Fixed(vectorSchema.toAvroSchema(), littleEndianBytes));
    }

    /**
     * Pins every type through the full merge-path cycle: page to an Avro-native record, through the Avro binary
     * round trip payload-based merging applies, and back to a page equal to the input. The nullable wrapper is how
     * nearly every Hudi column is declared, and is where a null value travels.
     */
    @ParameterizedTest
    @MethodSource("typeCases")
    void testRoundTrip(TypeCase typeCase)
            throws IOException
    {
        assertRoundTrip(typeCase, typeCase.fieldSchema(), false);
        assertRoundTrip(typeCase, HoodieSchema.createNullable(typeCase.fieldSchema()), true);
    }

    private static void assertRoundTrip(TypeCase typeCase, HoodieSchema fieldSchema, boolean withNullRow)
            throws IOException
    {
        Schema recordSchema = HoodieSchema.createRecord("rec", null, null, List.of(
                HoodieSchemaField.of("id", HoodieSchema.create(HoodieSchemaType.LONG)),
                HoodieSchemaField.of("value", fieldSchema))).toAvroSchema();
        Type type = TYPE_MAPPER.toTypeSystem(fieldSchema);
        List<Type> types = List.of(BIGINT, type);
        List<HiveColumnHandle> columns = List.of(dataColumn("id", BIGINT), dataColumn("value", type));

        PageBuilder inputBuilder = new PageBuilder(types);
        inputBuilder.declarePosition();
        BIGINT.writeLong(inputBuilder.getBlockBuilder(0), 1);
        typeCase.writer().accept(inputBuilder.getBlockBuilder(1));
        if (withNullRow) {
            inputBuilder.declarePosition();
            BIGINT.writeLong(inputBuilder.getBlockBuilder(0), 2);
            inputBuilder.getBlockBuilder(1).appendNull();
        }
        Page input = inputBuilder.build();

        HoodieSchemaAvroSerializer serializer = new HoodieSchemaAvroSerializer(columns, prefilledValues(), recordSchema);
        PageBuilder fromRecords = new PageBuilder(types);
        PageBuilder fromDecodedRecords = new PageBuilder(types);
        for (int position = 0; position < input.getPositionCount(); position++) {
            IndexedRecord record = serializer.serialize(input, position);
            assertThat(record.getSchema()).isSameAs(recordSchema);
            assertThat(record.get(1)).isEqualTo(position == 0 ? typeCase.expectedAvro() : null);

            byte[] bytes = avroToBytes(record);
            GenericRecord decoded = bytesToAvro(bytes, recordSchema);
            // Re-encoding what was decoded gives the same bytes: the record survived the binary round trip intact
            assertThat(avroToBytes(decoded)).isEqualTo(bytes);

            serializer.buildRecordInPage(fromRecords, record);
            serializer.buildRecordInPage(fromDecodedRecords, decoded);
        }
        assertPageEquals(types, fromRecords.build(), input);
        assertPageEquals(types, fromDecodedRecords.build(), input);
    }

    /**
     * The logical types, whose Avro value differs from Trino's, keep their value at any depth: through the same cycle
     * as {@link #testRoundTrip}, inside a row, as an array element and as a map value. VECTOR is left out: HoodieSchema
     * allows it only as a top-level field.
     */
    @ParameterizedTest
    @MethodSource("nestedTypeCases")
    void testNestedRoundTrip(TypeCase typeCase)
            throws IOException
    {
        assertRoundTrip(typeCase, typeCase.fieldSchema(), false);
        assertRoundTrip(typeCase, HoodieSchema.createNullable(typeCase.fieldSchema()), true);
    }

    static Stream<TypeCase> nestedTypeCases()
    {
        Set<String> logicalTypes = Set.of(
                "decimal over bytes",
                "long decimal over bytes",
                "decimal over fixed",
                "timestamp-millis",
                "timestamp-micros",
                "local-timestamp-millis",
                "local-timestamp-micros",
                "time-millis",
                "time-micros",
                "uuid over string",
                "uuid over fixed(16)");
        List<TypeCase> cases = typeCases().filter(typeCase -> logicalTypes.contains(typeCase.description())).toList();
        assertThat(cases).hasSize(logicalTypes.size());
        return cases.stream().flatMap(typeCase -> {
            HoodieSchema rowSchema = HoodieSchema.createRecord("holder", null, null, List.of(HoodieSchemaField.of("v", typeCase.fieldSchema())));
            return Stream.of(
                    new TypeCase(typeCase + " in a row", rowSchema,
                            output -> ((RowBlockBuilder) output).buildEntry(fields -> typeCase.writer().accept(fields.get(0))),
                            record(rowSchema, typeCase.expectedAvro())),
                    new TypeCase(typeCase + " in an array", HoodieSchema.createArray(typeCase.fieldSchema()),
                            output -> ((ArrayBlockBuilder) output).buildEntry(elements -> typeCase.writer().accept(elements)),
                            List.of(typeCase.expectedAvro())),
                    new TypeCase(typeCase + " as a map value", HoodieSchema.createMap(typeCase.fieldSchema()),
                            output -> ((MapBlockBuilder) output).buildEntry((keys, values) -> {
                                VARCHAR.writeSlice(keys, utf8Slice("k"));
                                typeCase.writer().accept(values);
                            }),
                            mapOf("k", typeCase.expectedAvro())));
        });
    }

    /**
     * A timestamp kind under the column type {@link TrinoTypeMapper} gives it, and how to write a value counted in the
     * field's own unit (epoch micros or millis) to that column.
     */
    record TimestampKind(String description, HoodieSchema fieldSchema, ChronoUnit unit, ObjLongConsumer<BlockBuilder> writer)
    {
        long fromEpochMicros(long epochMicros)
        {
            return floorDiv(epochMicros, unit.getDuration().toNanos() / 1000);
        }

        String fieldName()
        {
            return description.replace('-', '_');
        }

        @Override
        public String toString()
        {
            return description;
        }
    }

    private static final List<TimestampKind> TIMESTAMP_KINDS = List.of(
            new TimestampKind("local-timestamp-micros", HoodieSchema.createLocalTimestampMicros(), ChronoUnit.MICROS,
                    (output, micros) -> TIMESTAMP_MICROS.writeLong(output, micros)),
            new TimestampKind("timestamp-micros", HoodieSchema.createTimestampMicros(), ChronoUnit.MICROS,
                    (output, micros) -> TIMESTAMP_TZ_MICROS.writeObject(output,
                            LongTimestampWithTimeZone.fromEpochMillisAndFraction(floorDiv(micros, 1000), floorMod(micros, 1000) * 1_000_000, UTC_KEY))),
            new TimestampKind("local-timestamp-millis", HoodieSchema.createLocalTimestampMillis(), ChronoUnit.MILLIS,
                    (output, millis) -> TIMESTAMP_MILLIS.writeLong(output, millis * 1000)),
            new TimestampKind("timestamp-millis", HoodieSchema.createTimestampMillis(), ChronoUnit.MILLIS,
                    (output, millis) -> TIMESTAMP_TZ_MILLIS.writeLong(output, packDateTimeWithZone(millis, UTC_KEY))));

    /**
     * Values just before and after the epoch, where flooring and truncating division part ways, keep their value
     * through the same cycle as {@link #testRoundTrip}. Each value counts the field's own unit, so the millis kinds see
     * the same pattern in whole millis.
     */
    @ParameterizedTest
    @MethodSource("timestampsAroundEpoch")
    void testTimestampAroundEpoch(TypeCase typeCase)
            throws IOException
    {
        assertRoundTrip(typeCase, typeCase.fieldSchema(), false);
        assertRoundTrip(typeCase, HoodieSchema.createNullable(typeCase.fieldSchema()), true);
    }

    static Stream<TypeCase> timestampsAroundEpoch()
    {
        return TIMESTAMP_KINDS.stream().flatMap(kind -> LongStream.of(-1, -999_999, -1_000_000, -1_000_001, 0, 1)
                .mapToObj(value -> new TypeCase(kind + " " + value, kind.fieldSchema(), output -> kind.writer().accept(output, value), value)));
    }

    /**
     * Timestamps must not pass through the JVM default time zone (apache/hudi#20640). Changing it is global, so these
     * tests run isolated; JUnit applies the lock to the whole top-level class.
     */
    @Nested
    @Isolated("Changes the JVM default time zone")
    class JvmDefaultTimeZone
    {
        /**
         * Winter and summer values, DST gaps and overlaps (Europe/Belgrade and America/Los_Angeles) and values just
         * before and after the epoch keep their value from page to record to page, and a raw Long, as an Avro log block
         * carries it, reads as the same timestamp, whatever the default zone.
         */
        @ParameterizedTest
        @ValueSource(strings = {"UTC", "Europe/Belgrade", "America/Los_Angeles", "Asia/Kathmandu"})
        void testTimestampRoundTripIgnoresJvmTimeZone(String timeZone)
        {
            TimeZone original = TimeZone.getDefault();
            try {
                TimeZone.setDefault(TimeZone.getTimeZone(timeZone));
                assertThat(ZoneId.systemDefault()).isEqualTo(ZoneId.of(timeZone));
                Schema recordSchema = HoodieSchema.createRecord("rec", null, null, TIMESTAMP_KINDS.stream()
                        .map(kind -> HoodieSchemaField.of(kind.fieldName(), kind.fieldSchema()))
                        .toList()).toAvroSchema();
                List<HiveColumnHandle> columns = TIMESTAMP_KINDS.stream()
                        .map(kind -> dataColumn(kind.fieldName(), TYPE_MAPPER.toTypeSystem(kind.fieldSchema())))
                        .toList();
                List<Type> types = columns.stream().map(HiveColumnHandle::getType).toList();
                HoodieSchemaAvroSerializer serializer = new HoodieSchemaAvroSerializer(columns, prefilledValues(), recordSchema);

                for (String value : List.of(
                        "1969-12-31T23:59:59", "1970-01-01T00:00:01",
                        "2026-01-15T12:00:00", "2026-07-15T12:00:00",
                        "2026-03-29T02:30:00", "2026-10-25T02:30:00",
                        "2026-03-08T02:30:00", "2026-11-01T01:30:00")) {
                    // A fraction, so the sub-second part is checked too
                    LocalDateTime wallClock = LocalDateTime.parse(value).plusNanos(123_456_000);
                    long epochMicros = wallClock.toEpochSecond(UTC) * 1_000_000 + wallClock.getNano() / 1000;

                    PageBuilder inputBuilder = new PageBuilder(types);
                    inputBuilder.declarePosition();
                    GenericData.Record logRecord = new GenericData.Record(recordSchema);
                    for (int channel = 0; channel < TIMESTAMP_KINDS.size(); channel++) {
                        TimestampKind kind = TIMESTAMP_KINDS.get(channel);
                        kind.writer().accept(inputBuilder.getBlockBuilder(channel), kind.fromEpochMicros(epochMicros));
                        logRecord.put(channel, kind.fromEpochMicros(epochMicros));
                    }
                    Page input = inputBuilder.build();

                    IndexedRecord record = serializer.serialize(input, 0);
                    PageBuilder fromRecord = new PageBuilder(types);
                    serializer.buildRecordInPage(fromRecord, record);
                    assertPageEquals(types, fromRecord.build(), input);

                    PageBuilder fromLogRecord = new PageBuilder(types);
                    serializer.buildRecordInPage(fromLogRecord, logRecord);
                    Page logPage = fromLogRecord.build();
                    for (int channel = 0; channel < TIMESTAMP_KINDS.size(); channel++) {
                        TimestampKind kind = TIMESTAMP_KINDS.get(channel);
                        assertThat(record.get(channel)).as("%s %s", kind, value).isEqualTo(kind.fromEpochMicros(epochMicros));
                        assertThat(wallClockAtUtc(types.get(channel), logPage.getBlock(channel)))
                                .as("%s %s", kind, value)
                                .isEqualTo(wallClock.truncatedTo(kind.unit()));
                    }
                }
            }
            finally {
                TimeZone.setDefault(original);
            }
        }
    }

    /**
     * The wall-clock time of a timestamp, or of a timestamp with time zone at UTC, read without the JVM default zone.
     */
    private static LocalDateTime wallClockAtUtc(Type type, Block block)
    {
        return switch (type.getObjectValue(block, 0)) {
            case SqlTimestamp timestamp -> timestamp.toLocalDateTime();
            case SqlTimestampWithTimeZone timestamp -> timestamp.toZonedDateTime().withZoneSameInstant(UTC).toLocalDateTime();
            default -> throw new AssertionError("Not a timestamp type: " + type);
        };
    }

    /**
     * Records that come out of a classic Avro log block carry Avro-native values: Utf8 strings, raw logical-type
     * numbers, ByteBuffer and GenericFixed binaries. A record decoded with logical-type conversions carries
     * java.time, BigDecimal and UUID values instead. Both must build the same page, and the record may be wider than
     * the projection and in a different field order.
     */
    @Test
    void testBuildRecordInPageFromAvroLogBlockShapes()
    {
        HoodieSchema decimalSchema = HoodieSchema.createDecimal(10, 2);
        HoodieSchema enumSchema = HoodieSchema.createEnum("color", null, null, List.of("RED", "GREEN"));
        Schema recordSchema = HoodieSchema.createRecord("log_record", null, null, List.of(
                HoodieSchemaField.of("unprojected", HoodieSchema.create(HoodieSchemaType.STRING)),
                HoodieSchemaField.of("ts", HoodieSchema.createNullable(HoodieSchema.createTimestampMicros()), null, HoodieSchema.NULL_VALUE),
                HoodieSchemaField.of("local_ts", HoodieSchema.createNullable(HoodieSchema.createLocalTimestampMillis()), null, HoodieSchema.NULL_VALUE),
                HoodieSchemaField.of("day", HoodieSchema.createNullable(HoodieSchema.createDate()), null, HoodieSchema.NULL_VALUE),
                HoodieSchemaField.of("t", HoodieSchema.createNullable(HoodieSchema.createTimeMicros()), null, HoodieSchema.NULL_VALUE),
                HoodieSchemaField.of("amount", HoodieSchema.createNullable(decimalSchema), null, HoodieSchema.NULL_VALUE),
                HoodieSchemaField.of("id", HoodieSchema.createNullable(HoodieSchema.createUUID()), null, HoodieSchema.NULL_VALUE),
                HoodieSchemaField.of("name", HoodieSchema.createNullable(HoodieSchemaType.STRING), null, HoodieSchema.NULL_VALUE),
                HoodieSchemaField.of("color", HoodieSchema.createNullable(enumSchema), null, HoodieSchema.NULL_VALUE),
                HoodieSchemaField.of("tags", HoodieSchema.createNullable(HoodieSchema.createMap(HoodieSchema.create(HoodieSchemaType.STRING))), null, HoodieSchema.NULL_VALUE)))
                .toAvroSchema();
        List<HiveColumnHandle> columns = List.of(
                dataColumn("name", VARCHAR),
                dataColumn("ts", TIMESTAMP_TZ_MICROS),
                dataColumn("local_ts", TIMESTAMP_MILLIS),
                dataColumn("day", DATE),
                dataColumn("t", TIME_MICROS),
                dataColumn("amount", TYPE_MAPPER.toTypeSystem(decimalSchema)),
                dataColumn("id", UuidType.UUID),
                dataColumn("color", VARCHAR),
                dataColumn("tags", TYPE_MAPPER.toTypeSystem(HoodieSchema.createMap(HoodieSchema.create(HoodieSchemaType.STRING)))),
                HiveColumnHandle.createBaseColumn("pk_int", -1, HiveType.HIVE_INT, INTEGER, HiveColumnHandle.ColumnType.PARTITION_KEY, Optional.empty()));
        List<Type> types = columns.stream().map(HiveColumnHandle::getType).toList();

        GenericData.Record avroNative = new GenericData.Record(recordSchema);
        avroNative.put("unprojected", new Utf8("ignored"));
        avroNative.put("ts", EPOCH_MICROS);
        avroNative.put("local_ts", EPOCH_MILLIS);
        avroNative.put("day", 19_000);
        avroNative.put("t", MICROS_OF_DAY);
        avroNative.put("amount", ByteBuffer.wrap(BigInteger.valueOf(12_345).toByteArray()));
        avroNative.put("id", new Utf8(SAMPLE_UUID.toString()));
        avroNative.put("name", new Utf8("n\u00e4me"));
        avroNative.put("color", new GenericData.EnumSymbol(enumSchema.toAvroSchema(), "RED"));
        avroNative.put("tags", mapOf(new Utf8("k"), new Utf8("v")));

        GenericData.Record converted = new GenericData.Record(recordSchema);
        converted.put("unprojected", "ignored");
        converted.put("ts", Instant.ofEpochSecond(0, EPOCH_MICROS * 1000));
        converted.put("local_ts", LocalDateTime.ofEpochSecond(0, 0, UTC).plusNanos(EPOCH_MILLIS * 1_000_000));
        converted.put("day", LocalDate.ofEpochDay(19_000));
        converted.put("t", LocalTime.ofNanoOfDay(MICROS_OF_DAY * 1000));
        converted.put("amount", new BigDecimal("123.45"));
        converted.put("id", SAMPLE_UUID);
        converted.put("name", "n\u00e4me");
        converted.put("color", "RED");
        converted.put("tags", mapOf("k", "v"));

        HoodieSchemaAvroSerializer serializer = new HoodieSchemaAvroSerializer(columns, prefilledValues());
        PageBuilder pageBuilder = new PageBuilder(types);
        serializer.buildRecordInPage(pageBuilder, avroNative);
        serializer.buildRecordInPage(pageBuilder, converted);
        Page page = pageBuilder.build();

        for (int position = 0; position < 2; position++) {
            assertThat(VARCHAR.getSlice(page.getBlock(0), position).toStringUtf8()).isEqualTo("n\u00e4me");
            LongTimestampWithTimeZone timestamp = (LongTimestampWithTimeZone) TIMESTAMP_TZ_MICROS.getObject(page.getBlock(1), position);
            assertThat(timestamp.getEpochMillis()).isEqualTo(EPOCH_MILLIS);
            assertThat(timestamp.getPicosOfMilli()).isEqualTo(456_000_000);
            assertThat(timestamp.getTimeZoneKey()).isEqualTo(UTC_KEY.getKey());
            assertThat(TIMESTAMP_MILLIS.getLong(page.getBlock(2), position)).isEqualTo(EPOCH_MILLIS * 1000);
            assertThat(DATE.getLong(page.getBlock(3), position)).isEqualTo(19_000);
            assertThat(TIME_MICROS.getLong(page.getBlock(4), position)).isEqualTo(MICROS_OF_DAY * 1_000_000L);
            assertThat(types.get(5).getLong(page.getBlock(5), position)).isEqualTo(12_345);
            assertThat(UuidType.UUID.getObjectValue(page.getBlock(6), position)).isEqualTo(SAMPLE_UUID.toString());
            assertThat(VARCHAR.getSlice(page.getBlock(7), position).toStringUtf8()).isEqualTo("RED");
            assertThat(types.get(8).getObjectValue(page.getBlock(8), position)).isEqualTo(Map.of("k", "v"));
            assertThat(INTEGER.getInt(page.getBlock(9), position)).isEqualTo(42);
        }
    }

    @Test
    void testDateOrderingValueComparesWithDeleteRecordOrderingValue()
    {
        HoodieSchema schema = HoodieSchema.createRecord("rec", null, null, List.of(
                HoodieSchemaField.of("day", HoodieSchema.createDate())));
        PageBuilder pageBuilder = new PageBuilder(List.of(DATE));
        pageBuilder.declarePosition();
        DATE.writeLong(pageBuilder.getBlockBuilder(0), 10);
        IndexedRecord baseRow = new HoodieSchemaAvroSerializer(List.of(dataColumn("day", DATE)), schema.toAvroSchema())
                .serialize(pageBuilder.build(), 0);

        Comparable baseOrderingValue = (Comparable) AvroRecordContext.getOrderingValueFromIndexedRecord(baseRow, "day", false);
        AvroOrderingValueConverter converter = AvroOrderingValueConverter.create(schema, List.of("day"), false);
        assertThat(baseOrderingValue.compareTo(converter.convert(9))).isPositive();
        assertThat(baseOrderingValue.compareTo(converter.convert(10))).isZero();
        assertThat(baseOrderingValue.compareTo(converter.convert(11))).isNegative();
    }

    /**
     * hudi-common compares the ordering value of a serialized base row with those of Avro log rows and delete records,
     * which are Utf8 (AvroOrderingValueConverter turns a delete record's String into Utf8), so a string ordering field
     * must serialize as Utf8: String and Utf8 do not compare.
     */
    @Test
    void testStringOrderingValueComparesWithDeleteRecordOrderingValue()
    {
        HoodieSchema schema = HoodieSchema.createRecord("rec", null, null, List.of(
                HoodieSchemaField.of("ts", HoodieSchema.create(HoodieSchemaType.STRING))));
        PageBuilder pageBuilder = new PageBuilder(List.of(VARCHAR));
        pageBuilder.declarePosition();
        VARCHAR.writeSlice(pageBuilder.getBlockBuilder(0), utf8Slice("b"));
        IndexedRecord baseRow = new HoodieSchemaAvroSerializer(List.of(dataColumn("ts", VARCHAR)), prefilledValues(), schema.toAvroSchema())
                .serialize(pageBuilder.build(), 0);

        Comparable baseOrderingValue = (Comparable) AvroRecordContext.getOrderingValueFromIndexedRecord(baseRow, "ts", false);
        Comparable deleteOrderingValue = AvroOrderingValueConverter.create(schema, List.of("ts"), false).convert("a");
        assertThat(baseOrderingValue.compareTo(deleteOrderingValue)).isPositive();
        assertThat(deleteOrderingValue.compareTo(baseOrderingValue)).isNegative();
    }

    /**
     * A record written in an older schema, such as a payload's result, can hold a decimal at another scale than the
     * column's; its value is rescaled to the column's, or rejected when that loses digits or overflows.
     */
    @Test
    void testDecimalIsRescaledToTheColumnScale()
    {
        Schema recordSchema = HoodieSchema.createRecord("rec", null, null, List.of(
                HoodieSchemaField.of("d", HoodieSchema.createDecimal(10, 2)),
                HoodieSchemaField.of("f", HoodieSchema.createDecimal("f", null, null, 10, 4, 5)))).toAvroSchema();
        GenericData.Record record = new GenericData.Record(recordSchema);
        record.put("d", ByteBuffer.wrap(BigInteger.valueOf(125).toByteArray()));
        Schema fixedSchema = recordSchema.getField("f").schema();
        record.put("f", new Conversions.DecimalConversion().toFixed(new BigDecimal("-1.2300"), fixedSchema, fixedSchema.getLogicalType()));

        DecimalType shortDecimal = createDecimalType(10, 3);
        DecimalType longDecimal = createDecimalType(30, 3);
        PageBuilder pageBuilder = new PageBuilder(List.of(shortDecimal, longDecimal));
        new HoodieSchemaAvroSerializer(List.of(dataColumn("d", shortDecimal), dataColumn("f", longDecimal)), prefilledValues())
                .buildRecordInPage(pageBuilder, record);
        Page page = pageBuilder.build();
        assertThat(shortDecimal.getObjectValue(page.getBlock(0), 0)).hasToString("1.250");
        assertThat(longDecimal.getObjectValue(page.getBlock(1), 0)).hasToString("-1.230");

        record.put("f", new Conversions.DecimalConversion().toFixed(new BigDecimal("1.2345"), fixedSchema, fixedSchema.getLogicalType()));
        assertThatThrownBy(() -> new HoodieSchemaAvroSerializer(List.of(dataColumn("d", shortDecimal), dataColumn("f", longDecimal)), prefilledValues())
                .buildRecordInPage(new PageBuilder(List.of(shortDecimal, longDecimal)), record))
                .isInstanceOf(TrinoException.class)
                .hasMessageContaining("does not have scale 3");

        DecimalType narrow = createDecimalType(3, 2);
        record.put("d", ByteBuffer.wrap(BigInteger.valueOf(12345).toByteArray()));
        assertThatThrownBy(() -> new HoodieSchemaAvroSerializer(List.of(dataColumn("d", narrow)), prefilledValues())
                .buildRecordInPage(new PageBuilder(List.of(narrow)), record))
                .isInstanceOf(TrinoException.class)
                .hasMessageContaining("does not fit decimal(3,2)");
    }

    /**
     * A string field reads as an unbounded varchar, so its value reaches the page unchanged: leading and trailing
     * whitespace, tabs and supplementary characters included (apache/hudi#20638), whichever CharSequence shape the
     * record carries it in.
     */
    @ParameterizedTest
    @MethodSource("stringValues")
    void testStringKeepsItsValue(String value)
    {
        Schema recordSchema = HoodieSchema.createRecord("rec", null, null, List.of(
                HoodieSchemaField.of("s", HoodieSchema.create(HoodieSchemaType.STRING)))).toAvroSchema();
        HoodieSchemaAvroSerializer serializer = new HoodieSchemaAvroSerializer(List.of(dataColumn("s", VARCHAR)), prefilledValues(), recordSchema);
        for (Object recordValue : List.of(value, new Utf8(value), new StringBuilder(value))) {
            GenericData.Record record = new GenericData.Record(recordSchema);
            record.put("s", recordValue);
            PageBuilder pageBuilder = new PageBuilder(List.of(VARCHAR));
            serializer.buildRecordInPage(pageBuilder, record);
            Page page = pageBuilder.build();
            assertThat(VARCHAR.getSlice(page.getBlock(0), 0).toStringUtf8()).isEqualTo(value);
            assertThat(serializer.serialize(page, 0).get(0)).isEqualTo(new Utf8(value));
        }
    }

    static Stream<String> stringValues()
    {
        return Stream.of(
                " ab  ",
                "     ",
                "\tab\t ",
                " a\uD83D\uDE00\uD83D\uDE00\uD83D\uDE00x",
                " abcdef",
                " abcdef ",
                "");
    }

    /**
     * A short decimal is stored in Trino as the unscaled value, which is what Avro writes into the fixed bytes, so the
     * read is a big-endian two's complement decode. The cases pin sign extension across the fixed's padding for
     * negatives, scale 0, and the full-width value at the widest short-decimal precision.
     */
    @ParameterizedTest
    @MethodSource("shortDecimals")
    void testShortDecimalFromAvroFixed(int precision, int scale, String value, long expectedUnscaled)
    {
        HoodieSchema decimalSchema = HoodieSchema.createDecimal("fix", null, null, precision, scale, decimalFixedSize(precision));
        Schema fixedSchema = decimalSchema.toAvroSchema();
        Schema recordSchema = HoodieSchema.createRecord("rec", null, null, List.of(HoodieSchemaField.of("d", decimalSchema))).toAvroSchema();
        GenericData.Record record = new GenericData.Record(recordSchema);
        record.put("d", new Conversions.DecimalConversion().toFixed(new BigDecimal(value), fixedSchema, fixedSchema.getLogicalType()));

        DecimalType type = (DecimalType) TYPE_MAPPER.toTypeSystem(decimalSchema);
        PageBuilder pageBuilder = new PageBuilder(List.of(type));
        new HoodieSchemaAvroSerializer(List.of(dataColumn("d", type)), prefilledValues()).buildRecordInPage(pageBuilder, record);

        assertThat(type.getLong(pageBuilder.build().getBlock(0), 0)).isEqualTo(expectedUnscaled);
    }

    static Stream<Arguments> shortDecimals()
    {
        return Stream.of(
                Arguments.of(10, 2, "123.45", 12345L),
                Arguments.of(10, 2, "-0.07", -7L),
                Arguments.of(10, 2, "0.00", 0L),
                Arguments.of(10, 4, "123.4567", 1234567L),
                Arguments.of(5, 0, "42", 42L),
                Arguments.of(5, 0, "-42", -42L),
                // Widest short decimal: 18 digits, both signs
                Arguments.of(18, 2, "9999999999999999.99", 999999999999999999L),
                Arguments.of(18, 2, "-9999999999999999.99", -999999999999999999L));
    }

    /**
     * Field positions are resolved off each record's own schema and cached per schema instance: a projection in another
     * order than the schema reads by name, and a record of another schema instance with the opposite field order must
     * not reuse the cached positions, which would swap the values.
     */
    @Test
    void testBuildRecordInPageResolvesFieldsPerRecordSchema()
    {
        Schema schema = SchemaBuilder.record("rec1").fields()
                .name("b").type().stringType().noDefault()
                .name("a").type().longType().noDefault()
                .endRecord();
        Schema reversedSchema = SchemaBuilder.record("rec2").fields()
                .name("a").type().longType().noDefault()
                .name("b").type().stringType().noDefault()
                .endRecord();
        List<HiveColumnHandle> columns = List.of(
                dataColumn("a", BIGINT),
                dataColumn("b", VARCHAR),
                HiveColumnHandle.createBaseColumn("pk_int", -1, HiveType.HIVE_INT, INTEGER, HiveColumnHandle.ColumnType.PARTITION_KEY, Optional.empty()));
        HoodieSchemaAvroSerializer serializer = new HoodieSchemaAvroSerializer(columns, prefilledValues());
        PageBuilder pageBuilder = new PageBuilder(List.of(BIGINT, VARCHAR, INTEGER));

        serializer.buildRecordInPage(pageBuilder, abRecord(schema, 1L, "one"));
        serializer.buildRecordInPage(pageBuilder, abRecord(schema, 2L, "two"));
        serializer.buildRecordInPage(pageBuilder, abRecord(reversedSchema, 3L, "three"));

        Page page = pageBuilder.build();
        assertThat(page.getPositionCount()).isEqualTo(3);
        List<String> expectedStrings = List.of("one", "two", "three");
        for (int position = 0; position < 3; position++) {
            assertThat(BIGINT.getLong(page.getBlock(0), position)).isEqualTo(position + 1);
            assertThat(VARCHAR.getSlice(page.getBlock(1), position).toStringUtf8()).isEqualTo(expectedStrings.get(position));
            assertThat(INTEGER.getInt(page.getBlock(2), position)).isEqualTo(42);
        }
    }

    /**
     * A field under a column of another kind than the one {@link TrinoTypeMapper} gives it, such as time-millis under
     * the integer a metastore declares for it, is rejected when its converter is compiled, in both directions: each
     * converter reads and writes the column in its own kind's representation, so the value would be misread instead.
     */
    @ParameterizedTest
    @MethodSource("kindMismatches")
    void testColumnOfAnotherKindIsRejected(KindMismatch mismatch)
    {
        Schema recordSchema = HoodieSchema.createRecord("rec", null, null, List.of(HoodieSchemaField.of("f", mismatch.fieldSchema()))).toAvroSchema();
        List<HiveColumnHandle> columns = List.of(dataColumn("f", mismatch.type()));
        assertThatThrownBy(() -> new HoodieSchemaAvroSerializer(columns, recordSchema))
                .isInstanceOf(TrinoException.class)
                .hasMessage(mismatch.expectedMessage());

        GenericData.Record record = new GenericData.Record(recordSchema);
        record.put("f", mismatch.avroValue());
        HoodieSchemaAvroSerializer serializer = new HoodieSchemaAvroSerializer(columns, prefilledValues());
        assertThatThrownBy(() -> serializer.buildRecordInPage(new PageBuilder(List.of(mismatch.type())), record))
                .isInstanceOf(TrinoException.class)
                .hasMessage(mismatch.expectedMessage());
    }

    record KindMismatch(String description, HoodieSchema fieldSchema, Type type, Object avroValue, String expectedMessage)
    {
        @Override
        public String toString()
        {
            return description;
        }
    }

    static Stream<KindMismatch> kindMismatches()
    {
        HoodieSchema vectorSchema = HoodieSchema.createVector(2, HoodieSchema.Vector.VectorElementType.FLOAT);
        return Stream.of(
                new KindMismatch("time-millis under integer", HoodieSchema.createTimeMillis(), INTEGER, MILLIS_OF_DAY,
                        "Field f of Hudi type TIME cannot be held by Trino type integer"),
                new KindMismatch("time-micros under bigint", HoodieSchema.createTimeMicros(), BIGINT, MICROS_OF_DAY,
                        "Field f of Hudi type TIME cannot be held by Trino type bigint"),
                new KindMismatch("uuid under varbinary", HoodieSchema.createUUID(), VARBINARY, new Utf8(SAMPLE_UUID.toString()),
                        "Field f of Hudi type UUID cannot be held by Trino type varbinary"),
                new KindMismatch("int under bigint", HoodieSchema.create(HoodieSchemaType.INT), BIGINT, 7,
                        "Field f of Hudi type INT cannot be held by Trino type bigint"),
                new KindMismatch("string under varbinary", HoodieSchema.create(HoodieSchemaType.STRING), VARBINARY, new Utf8("s"),
                        "Field f of Hudi type STRING cannot be held by Trino type varbinary"),
                new KindMismatch("bytes under varchar", HoodieSchema.create(HoodieSchemaType.BYTES), VARCHAR, ByteBuffer.wrap(new byte[] {1}),
                        "Field f of Hudi type BYTES cannot be held by Trino type varchar"),
                new KindMismatch("float vector under array(double)", vectorSchema, new ArrayType(DOUBLE),
                        new GenericData.Fixed(vectorSchema.toAvroSchema(), new byte[8]),
                        "Field f of Hudi type VECTOR cannot be held by Trino type array(double)"),
                new KindMismatch("time-millis array element under integer", HoodieSchema.createArray(HoodieSchema.createTimeMillis()), new ArrayType(INTEGER),
                        List.of(MILLIS_OF_DAY),
                        "Field f[] of Hudi type TIME cannot be held by Trino type integer"));
    }

    /**
     * A record's number is not promoted to a wider column type: an INT field is not read into a real or double column,
     * a LONG into a double, a FLOAT into a double. Records reach the serializer in the reader schema, which hudi-common
     * resolves them into, as Spark's Avro-to-row conversion expects them; one in another type is rejected, not misread.
     */
    @ParameterizedTest
    @MethodSource("promotions")
    void testNumberIsNotPromoted(HoodieSchemaType fieldType, Object value, Type type)
    {
        Schema recordSchema = HoodieSchema.createRecord("rec", null, null, List.of(HoodieSchemaField.of("n", HoodieSchema.create(fieldType)))).toAvroSchema();
        GenericData.Record record = new GenericData.Record(recordSchema);
        record.put("n", value);
        HoodieSchemaAvroSerializer serializer = new HoodieSchemaAvroSerializer(List.of(dataColumn("n", type)), prefilledValues());
        assertThatThrownBy(() -> serializer.buildRecordInPage(new PageBuilder(List.of(type)), record))
                .isInstanceOf(TrinoException.class)
                .hasMessage("Field n of Hudi type %s cannot be held by Trino type %s".formatted(fieldType, type));
    }

    static Stream<Arguments> promotions()
    {
        return Stream.of(
                Arguments.of(HoodieSchemaType.INT, 7, REAL),
                Arguments.of(HoodieSchemaType.INT, 7, DOUBLE),
                Arguments.of(HoodieSchemaType.LONG, 7L, DOUBLE),
                Arguments.of(HoodieSchemaType.FLOAT, 0.5f, DOUBLE));
    }

    /**
     * A nested record can carry another schema than the one its field declares, such as a record written in an older
     * schema. Like the top-level record, it is read with converters compiled from its own schema, its fields resolved
     * by name: its decimal at scale 2 reads as the same number at the column's scale 4, whether the record is the
     * field's value, an array element or a map value. Records of the declared schema before and after it must keep
     * their own converters.
     */
    @Test
    void testNestedRecordOfAnotherSchemaIsReadWithItsOwnSchema()
    {
        HoodieSchema declaredSchema = nestedDeclaredSchema();
        // Reordered, wider, and with the decimal at another scale
        HoodieSchema olderSchema = HoodieSchema.createRecord("nested", null, null, List.of(
                HoodieSchemaField.of("s", HoodieSchema.create(HoodieSchemaType.STRING)),
                HoodieSchemaField.of("extra", HoodieSchema.create(HoodieSchemaType.INT)),
                HoodieSchemaField.of("d", HoodieSchema.createDecimal(10, 2))));
        GenericData.Record declared = record(declaredSchema, ByteBuffer.wrap(BigInteger.valueOf(15_000).toByteArray()), "declared");
        GenericData.Record older = record(olderSchema, "older", 7, ByteBuffer.wrap(BigInteger.valueOf(150).toByteArray()));

        List<HiveColumnHandle> columns = nestedColumns(declaredSchema);
        List<Type> types = columns.stream().map(HiveColumnHandle::getType).toList();
        HoodieSchemaAvroSerializer serializer = new HoodieSchemaAvroSerializer(columns, prefilledValues());
        PageBuilder pageBuilder = new PageBuilder(types);
        List<GenericData.Record> nestedRecords = List.of(declared, older, declared);
        for (GenericData.Record nested : nestedRecords) {
            serializer.buildRecordInPage(pageBuilder, nestingRecord(declaredSchema, nested));
        }
        Page page = pageBuilder.build();

        SqlDecimal expectedDecimal = new SqlDecimal(BigInteger.valueOf(15_000), 12, 4);
        for (int position = 0; position < nestedRecords.size(); position++) {
            List<Object> expectedRow = List.of(expectedDecimal, position == 1 ? "older" : "declared");
            assertThat(types.get(0).getObjectValue(page.getBlock(0), position)).isEqualTo(expectedRow);
            assertThat(types.get(1).getObjectValue(page.getBlock(1), position)).isEqualTo(List.of(expectedRow, expectedRow));
            assertThat(types.get(2).getObjectValue(page.getBlock(2), position)).isEqualTo(Map.of("k", expectedRow));
        }
    }

    /**
     * A nested record of another schema whose field cannot be held by the row field's type is rejected, as a top-level
     * field is, rather than read with the declared field's converter.
     */
    @Test
    void testNestedRecordOfAnotherKindIsRejected()
    {
        HoodieSchema declaredSchema = nestedDeclaredSchema();
        HoodieSchema otherSchema = HoodieSchema.createRecord("nested", null, null, List.of(
                HoodieSchemaField.of("d", HoodieSchema.create(HoodieSchemaType.STRING)),
                HoodieSchemaField.of("s", HoodieSchema.create(HoodieSchemaType.STRING))));
        GenericData.Record record = nestingRecord(declaredSchema, record(otherSchema, "1.50", "other"));

        List<HiveColumnHandle> columns = nestedColumns(declaredSchema);
        List<String> labels = List.of("n.d", "a[].d", "m{}.d");
        for (int channel = 0; channel < columns.size(); channel++) {
            HiveColumnHandle column = columns.get(channel);
            HoodieSchemaAvroSerializer serializer = new HoodieSchemaAvroSerializer(List.of(column), prefilledValues());
            assertThatThrownBy(() -> serializer.buildRecordInPage(new PageBuilder(List.of(column.getType())), record))
                    .isInstanceOf(TrinoException.class)
                    .hasMessage("Field %s of Hudi type STRING cannot be held by Trino type decimal(12,4)".formatted(labels.get(channel)));
        }
    }

    private static HoodieSchema nestedDeclaredSchema()
    {
        return HoodieSchema.createRecord("nested", null, null, List.of(
                HoodieSchemaField.of("d", HoodieSchema.createDecimal(12, 4)),
                HoodieSchemaField.of("s", HoodieSchema.create(HoodieSchemaType.STRING))));
    }

    /**
     * The columns of {@link #nestingRecord}: the nested record as a row, as an array element and as a map value.
     */
    private static List<HiveColumnHandle> nestedColumns(HoodieSchema declaredSchema)
    {
        RowType rowType = (RowType) TYPE_MAPPER.toTypeSystem(declaredSchema);
        return List.of(
                dataColumn("n", rowType),
                dataColumn("a", new ArrayType(rowType)),
                dataColumn("m", new MapType(VARCHAR, rowType, new TypeOperators())));
    }

    /**
     * A record whose fields declare {@code declaredSchema} but hold {@code nested}, which may be of another schema.
     */
    private static GenericData.Record nestingRecord(HoodieSchema declaredSchema, GenericData.Record nested)
    {
        Schema recordSchema = HoodieSchema.createRecord("rec", null, null, List.of(
                HoodieSchemaField.of("n", declaredSchema),
                HoodieSchemaField.of("a", HoodieSchema.createArray(declaredSchema)),
                HoodieSchemaField.of("m", HoodieSchema.createMap(declaredSchema)))).toAvroSchema();
        GenericData.Record record = new GenericData.Record(recordSchema);
        record.put("n", nested);
        record.put("a", List.of(nested, nested));
        record.put("m", Map.of("k", nested));
        return record;
    }

    @Test
    void testUnionFieldIsRejected()
    {
        Schema recordSchema = HoodieSchema.createRecord("rec", null, null, List.of(
                HoodieSchemaField.of("u", HoodieSchema.createUnion(HoodieSchema.create(HoodieSchemaType.INT), HoodieSchema.create(HoodieSchemaType.STRING)))))
                .toAvroSchema();
        assertThatThrownBy(() -> new HoodieSchemaAvroSerializer(List.of(dataColumn("u", VARCHAR)), prefilledValues(), recordSchema))
                .isInstanceOf(TrinoException.class)
                .hasMessageContaining("Trino has no union type");
    }

    @Test
    void testUnexpectedValueShapeNamesTheField()
    {
        Schema recordSchema = HoodieSchema.createRecord("rec", null, null, List.of(
                HoodieSchemaField.of("day", HoodieSchema.createDate()))).toAvroSchema();
        GenericData.Record record = new GenericData.Record(recordSchema);
        record.put("day", new Utf8("2024-01-01"));

        HoodieSchemaAvroSerializer serializer = new HoodieSchemaAvroSerializer(List.of(dataColumn("day", DATE)), prefilledValues());
        assertThatThrownBy(() -> serializer.buildRecordInPage(new PageBuilder(List.of(DATE)), record))
                .isInstanceOf(TrinoException.class)
                .hasMessageContaining("day")
                .hasMessageContaining("DATE")
                .hasMessageContaining(Utf8.class.getName());
    }

    @Test
    void testMalformedVectorIsRejected()
    {
        HoodieSchema vectorSchema = HoodieSchema.createVector(2);
        Schema recordSchema = HoodieSchema.createRecord("rec", null, null, List.of(HoodieSchemaField.of("v", vectorSchema))).toAvroSchema();
        Type type = TYPE_MAPPER.toTypeSystem(vectorSchema);
        GenericData.Record record = new GenericData.Record(recordSchema);
        record.put("v", ByteBuffer.wrap(new byte[7]));

        HoodieSchemaAvroSerializer serializer = new HoodieSchemaAvroSerializer(List.of(dataColumn("v", type)), prefilledValues(), recordSchema);
        assertThatThrownBy(() -> serializer.buildRecordInPage(new PageBuilder(List.of(type)), record))
                .isInstanceOf(TrinoException.class)
                .hasMessage("Vector field v has dimension 2 but holds 7 bytes, not 8");

        // A vector whose array does not hold exactly its dimension cannot be written as its fixed
        PageBuilder pageBuilder = new PageBuilder(List.of(type));
        pageBuilder.declarePosition();
        ((ArrayBlockBuilder) pageBuilder.getBlockBuilder(0)).buildEntry(elements -> REAL.writeLong(elements, floatToRawIntBits(1.0f)));
        Page page = pageBuilder.build();
        assertThatThrownBy(() -> serializer.serialize(page, 0))
                .isInstanceOf(TrinoException.class)
                .hasMessageContaining("dimension 2");
    }

    /**
     * A vector value of another byte length than its field's fixed is rejected, even when the length is a whole number
     * of elements: it would otherwise read as an array of another dimension.
     */
    @Test
    void testVectorOfAnotherSizeIsRejected()
    {
        HoodieSchema vectorSchema = HoodieSchema.createVector(2, HoodieSchema.Vector.VectorElementType.FLOAT);
        Schema recordSchema = HoodieSchema.createRecord("rec", null, null, List.of(HoodieSchemaField.of("v", vectorSchema))).toAvroSchema();
        Type type = TYPE_MAPPER.toTypeSystem(vectorSchema);
        GenericData.Record record = new GenericData.Record(recordSchema);
        // Three floats, in a fixed of another schema than the field's
        record.put("v", new GenericData.Fixed(Schema.createFixed("wider", null, null, 12), new byte[12]));

        HoodieSchemaAvroSerializer serializer = new HoodieSchemaAvroSerializer(List.of(dataColumn("v", type)), prefilledValues());
        assertThatThrownBy(() -> serializer.buildRecordInPage(new PageBuilder(List.of(type)), record))
                .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(HUDI_BAD_DATA.toErrorCode()))
                .hasMessage("Vector field v has dimension 2 but holds 12 bytes, not 8");
    }

    /**
     * A time is a time of day: a raw time-millis or time-micros outside [0, one day) is rejected, including one whose
     * scaling to picoseconds would overflow.
     */
    @ParameterizedTest
    @MethodSource("timesOutOfRange")
    void testTimeOutOfRangeIsRejected(HoodieSchema fieldSchema, Type type, Object value)
    {
        assertThatThrownBy(() -> buildSingleFieldRecordInPage(fieldSchema, type, value))
                .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(HUDI_BAD_DATA.toErrorCode()))
                .hasMessage("Time value %s of field f is out of range for a time of day".formatted(value));
    }

    static Stream<Arguments> timesOutOfRange()
    {
        return Stream.of(
                Arguments.of(HoodieSchema.createTimeMillis(), TIME_MILLIS, -1),
                Arguments.of(HoodieSchema.createTimeMillis(), TIME_MILLIS, 86_400_000),
                Arguments.of(HoodieSchema.createTimeMicros(), TIME_MICROS, -1L),
                Arguments.of(HoodieSchema.createTimeMicros(), TIME_MICROS, 86_400_000_000L),
                Arguments.of(HoodieSchema.createTimeMicros(), TIME_MICROS, Long.MAX_VALUE));
    }

    /**
     * A timestamp the column type cannot hold is rejected as bad data, whether it overflows on the way to microseconds
     * or its milliseconds do not fit a short timestamp with time zone.
     */
    @ParameterizedTest
    @MethodSource("timestampsOutOfRange")
    void testTimestampOutOfRangeIsRejected(HoodieSchema fieldSchema, Type type, Object value, Class<? extends Exception> cause)
    {
        assertThatThrownBy(() -> buildSingleFieldRecordInPage(fieldSchema, type, value))
                .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(HUDI_BAD_DATA.toErrorCode()))
                .hasMessage("Timestamp value %s of field f is out of range for %s".formatted(value, type))
                .hasCauseInstanceOf(cause);
    }

    static Stream<Arguments> timestampsOutOfRange()
    {
        return Stream.of(
                Arguments.of(HoodieSchema.createTimestampMillis(), TIMESTAMP_TZ_MILLIS, Long.MAX_VALUE, ArithmeticException.class),
                Arguments.of(HoodieSchema.createLocalTimestampMillis(), TIMESTAMP_MILLIS, Long.MAX_VALUE, ArithmeticException.class),
                Arguments.of(HoodieSchema.createTimestampMicros(), TIMESTAMP_TZ_MICROS, Instant.MAX, ArithmeticException.class),
                Arguments.of(HoodieSchema.createLocalTimestampMicros(), TIMESTAMP_MICROS, LocalDateTime.MAX, ArithmeticException.class),
                // Fits in microseconds, but a short timestamp with time zone packs its milliseconds into 52 bits
                Arguments.of(HoodieSchema.createTimestampMillis(), TIMESTAMP_TZ_MILLIS, 1L << 51, IllegalArgumentException.class));
    }

    private static void buildSingleFieldRecordInPage(HoodieSchema fieldSchema, Type type, Object value)
    {
        Schema recordSchema = HoodieSchema.createRecord("rec", null, null, List.of(HoodieSchemaField.of("f", fieldSchema))).toAvroSchema();
        GenericData.Record record = new GenericData.Record(recordSchema);
        record.put("f", value);
        new HoodieSchemaAvroSerializer(List.of(dataColumn("f", type)), prefilledValues())
                .buildRecordInPage(new PageBuilder(List.of(type)), record);
    }

    @Test
    void testRowFieldIndexPrefersTheExactName()
    {
        RowType rowType = RowType.rowType(RowType.field("foo", VARCHAR), RowType.field("FOO", BIGINT), RowType.field("Bar", BIGINT));
        assertThat(rowFieldIndex(rowType, "foo")).isEqualTo(0);
        assertThat(rowFieldIndex(rowType, "FOO")).isEqualTo(1);
        assertThat(rowFieldIndex(rowType, "Foo")).isEqualTo(0);
        assertThat(rowFieldIndex(rowType, "bar")).isEqualTo(2);
        assertThat(rowFieldIndex(rowType, "baz")).isEqualTo(-1);
    }

    /**
     * A nested record whose field names differ only in case keeps each field's value and type through the round trip.
     */
    @Test
    void testRecordWithFieldNamesDifferingInCaseRoundTrips()
            throws IOException
    {
        HoodieSchema casedSchema = HoodieSchema.createRecord("cased", null, null, List.of(
                HoodieSchemaField.of("foo", HoodieSchema.create(HoodieSchemaType.STRING)),
                HoodieSchemaField.of("FOO", HoodieSchema.create(HoodieSchemaType.LONG))));
        TypeCase typeCase = new TypeCase("record with fields foo and FOO", casedSchema,
                output -> ((RowBlockBuilder) output).buildEntry(fields -> {
                    VARCHAR.writeSlice(fields.get(0), utf8Slice("s"));
                    BIGINT.writeLong(fields.get(1), 7);
                }),
                record(casedSchema, "s", 7L));
        assertRoundTrip(typeCase, casedSchema, false);
    }

    private static void assertPageEquals(List<Type> types, Page actual, Page expected)
    {
        assertThat(actual.getPositionCount()).isEqualTo(expected.getPositionCount());
        for (int channel = 0; channel < types.size(); channel++) {
            Type type = types.get(channel);
            for (int position = 0; position < expected.getPositionCount(); position++) {
                assertThat(type.getObjectValue(actual.getBlock(channel), position))
                        .as("channel %s, position %s", channel, position)
                        .isEqualTo(type.getObjectValue(expected.getBlock(channel), position));
            }
        }
    }

    private static GenericData.Record record(HoodieSchema schema, Object... values)
    {
        GenericData.Record record = new GenericData.Record(schema.toAvroSchema());
        for (int field = 0; field < values.length; field++) {
            record.put(field, values[field]);
        }
        return record;
    }

    private static GenericData.Record blobRecord(HoodieSchema blobSchema)
    {
        Schema avroSchema = blobSchema.toAvroSchema();
        Schema typeSchema = avroSchema.getField("type").schema();
        Schema referenceSchema = HoodieSchema.fromAvroSchema(avroSchema.getField("reference").schema()).getNonNullType().toAvroSchema();
        GenericData.Record reference = new GenericData.Record(referenceSchema);
        reference.put("external_path", "s3://bucket/blob");
        reference.put("offset", 10L);
        reference.put("length", null);
        reference.put("managed", true);
        GenericData.Record blob = new GenericData.Record(avroSchema);
        blob.put("type", new GenericData.EnumSymbol(typeSchema, "OUT_OF_LINE"));
        blob.put("data", null);
        blob.put("reference", reference);
        return blob;
    }

    private static GenericData.Record abRecord(Schema schema, long a, String b)
    {
        GenericData.Record record = new GenericData.Record(schema);
        record.put("a", a);
        record.put("b", b);
        return record;
    }

    /** Bytes needed to hold the widest unscaled value at this precision, i.e. the fixed size Avro sizes a decimal to. */
    private static int decimalFixedSize(int precision)
    {
        return BigInteger.TEN.pow(precision).subtract(BigInteger.ONE).toByteArray().length;
    }

    private static byte[] uuidBytes(UUID uuid)
    {
        return ByteBuffer.allocate(16).putLong(uuid.getMostSignificantBits()).putLong(uuid.getLeastSignificantBits()).array();
    }

    private static <K, V> Map<K, V> mapOf(K firstKey, V firstValue)
    {
        Map<K, V> map = new HashMap<>();
        map.put(firstKey, firstValue);
        return map;
    }

    private static Map<String, Object> mapOf(String firstKey, Object firstValue, String secondKey, Object secondValue)
    {
        Map<String, Object> map = new HashMap<>();
        map.put(firstKey, firstValue);
        map.put(secondKey, secondValue);
        return map;
    }

    private static HiveColumnHandle dataColumn(String name, Type type)
    {
        // The Hive type is metadata only; the serializer reads the Trino type
        return HiveColumnHandle.createBaseColumn(name, 0, HiveType.HIVE_STRING, type, HiveColumnHandle.ColumnType.REGULAR, Optional.empty());
    }

    private static PrefilledColumnValues prefilledValues()
    {
        HudiBaseFile baseFile = new HudiBaseFile("s3://bucket/table/file1.parquet", "file1.parquet", 1234, 1700000000123L, 0, 1234);
        HudiSplit split = new HudiSplit(
                baseFile,
                List.of(),
                "001",
                TupleDomain.all(),
                List.of(new HivePartitionKey("pk_int", "42")),
                SplitWeight.standard());
        return PrefilledColumnValues.create(split);
    }
}
