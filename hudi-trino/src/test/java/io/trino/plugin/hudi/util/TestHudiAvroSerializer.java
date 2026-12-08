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
import io.trino.spi.TrinoException;
import io.trino.spi.SplitWeight;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.CharType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.LongTimestamp;
import io.trino.spi.type.SqlDate;
import io.trino.spi.type.SqlDecimal;
import io.trino.spi.type.SqlTimestamp;
import io.trino.spi.type.SqlVarbinary;
import io.trino.spi.type.VarcharType;
import org.apache.avro.Conversions;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.util.Utf8;
import org.apache.hudi.common.avro.HoodieAvroUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.TimeZone;
import java.util.stream.Stream;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.TimestampType.TIMESTAMP_NANOS;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Isolated("Changes the JVM default time zone")
class TestHudiAvroSerializer
{
    @ParameterizedTest
    @MethodSource("charValues")
    void testAppendChar(String input, String expected)
    {
        CharType type = CharType.createCharType(5);
        for (Object value : List.of(input, new Utf8(input))) {
            BlockBuilder builder = type.createBlockBuilder(null, 1);
            HudiAvroSerializer.appendTo(type, value, builder);
            assertThat(type.getSlice(builder.build(), 0).toStringUtf8()).isEqualTo(expected);
        }
    }

    private static Stream<Arguments> charValues()
    {
        return Stream.of(
                Arguments.of(" ab  ", " ab"),
                Arguments.of("     ", ""),
                Arguments.of("\tab\t ", "\tab\t"),
                Arguments.of(" a\uD83D\uDE00\uD83D\uDE00\uD83D\uDE00x", " a\uD83D\uDE00\uD83D\uDE00\uD83D\uDE00"),
                Arguments.of(" abcdef", " abcd"));
    }

    @ParameterizedTest
    @MethodSource("varcharValues")
    void testAppendVarchar(VarcharType type, String input, String expected)
    {
        for (Object value : List.of(input, new Utf8(input), new StringBuilder(input))) {
            BlockBuilder builder = type.createBlockBuilder(null, 1);
            HudiAvroSerializer.appendTo(type, value, builder);
            assertThat(type.getSlice(builder.build(), 0).toStringUtf8()).isEqualTo(expected);
        }
    }

    private static Stream<Arguments> varcharValues()
    {
        VarcharType boundedType = VarcharType.createVarcharType(5);
        return Stream.of(
                Arguments.of(boundedType, " ab  ", " ab  "),
                Arguments.of(boundedType, "\tab\t ", "\tab\t "),
                Arguments.of(boundedType, " abcdef", " abcd"),
                Arguments.of(boundedType, " a\uD83D\uDE00\uD83D\uDE00\uD83D\uDE00x", " a\uD83D\uDE00\uD83D\uDE00\uD83D\uDE00"),
                Arguments.of(boundedType, "", ""),
                Arguments.of(VARCHAR, " abcdef ", " abcdef "),
                Arguments.of(VARCHAR, " a\uD83D\uDE00\uD83D\uDE00\uD83D\uDE00x ", " a\uD83D\uDE00\uD83D\uDE00\uD83D\uDE00x "));
    }

    /**
     * A short decimal is stored in Trino as the unscaled value, which is exactly what Avro writes into the
     * fixed bytes, so the read is a plain big-endian two's complement decode. The cases below pin the parts
     * that decode gets wrong if it is ever rewritten: sign extension for negatives, scale 0, and the
     * full-width value at the maximum short-decimal precision.
     */
    @ParameterizedTest
    @MethodSource("shortDecimals")
    public void testAppendShortDecimalFromAvroFixed(int precision, int scale, String value, long expectedUnscaled)
    {
        DecimalType type = DecimalType.createDecimalType(precision, scale);

        BlockBuilder blockBuilder = type.createBlockBuilder(null, 1);
        HudiAvroSerializer.appendTo(type, avroDecimalFixed(precision, scale, value), blockBuilder);
        Block block = blockBuilder.build();

        assertThat(type.getLong(block, 0)).isEqualTo(expectedUnscaled);
    }

    private static Stream<Arguments> shortDecimals()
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

    @ParameterizedTest
    @ValueSource(longs = {-1, -999999, -1000000, -1000001, 0, 1})
    void testTimestampAroundEpoch(long epochMicros)
    {
        BlockBuilder builder = TIMESTAMP_NANOS.createBlockBuilder(null, 1);
        int picosOfMicro = 123000;
        HudiAvroSerializer.appendTo(TIMESTAMP_NANOS, SqlTimestamp.newInstance(9, epochMicros, picosOfMicro), builder);

        SqlTimestamp actual = (SqlTimestamp) TIMESTAMP_NANOS.getObjectValue(builder.build(), 0);
        assertThat(actual.getEpochMicros()).isEqualTo(epochMicros);
        assertThat(actual.getPicosOfMicros()).isEqualTo(picosOfMicro);
    }

    @ParameterizedTest
    @ValueSource(strings = {"UTC", "Europe/Belgrade", "America/Los_Angeles", "Asia/Kathmandu"})
    void testTimestampRoundTripIgnoresJvmTimeZone(String timeZone)
    {
        TimeZone original = TimeZone.getDefault();
        try {
            TimeZone.setDefault(TimeZone.getTimeZone(timeZone));
            HiveColumnHandle column = HiveColumnHandle.createBaseColumn("ts", 0, HiveType.HIVE_TIMESTAMP,
                    TIMESTAMP_NANOS, HiveColumnHandle.ColumnType.REGULAR, Optional.empty());
            Schema schema = SchemaBuilder.record("timestamps").fields().requiredLong("ts").endRecord();
            HudiAvroSerializer serializer = new HudiAvroSerializer(List.of(column), prefilledValues(), schema);
            for (String value : List.of(
                    "1969-12-31T23:59:59", "1970-01-01T00:00:01",
                    "2026-01-15T12:00:00", "2026-07-15T12:00:00",
                    "2026-03-29T02:30:00", "2026-10-25T02:30:00",
                    "2026-03-08T02:30:00", "2026-11-01T01:30:00")) {
                long epochMicros = LocalDateTime.parse(value).toEpochSecond(ZoneOffset.UTC) * 1_000_000;
                int picosOfMicro = 123000;
                BlockBuilder input = TIMESTAMP_NANOS.createBlockBuilder(null, 1);
                TIMESTAMP_NANOS.writeObject(input, new LongTimestamp(epochMicros, picosOfMicro));
                Page page = new Page(input.build());
                PageBuilder output = new PageBuilder(List.of(TIMESTAMP_NANOS));
                serializer.buildRecordInPage(output, serializer.serialize(page, 0));
                assertThat(TIMESTAMP_NANOS.getObjectValue(output.build().getBlock(0), 0))
                        .isEqualTo(TIMESTAMP_NANOS.getObjectValue(page.getBlock(0), 0));

                // Avro log blocks carry epoch microseconds directly, without a zone conversion either.
                BlockBuilder logOutput = TIMESTAMP_NANOS.createBlockBuilder(null, 1);
                HudiAvroSerializer.appendTo(TIMESTAMP_NANOS, epochMicros, logOutput);
                assertThat(TIMESTAMP_NANOS.getObjectValue(logOutput.build(), 0))
                        .isEqualTo(SqlTimestamp.newInstance(9, epochMicros, 0));
            }
        }
        finally {
            TimeZone.setDefault(original);
        }
    }

    /**
     * A record built from a Trino page carries the objects Type.getObjectValue produces. toAvroValue turns them into
     * the Avro values hudi-common reads, here checked through the normalization the ordering-value extraction applies.
     */
    @ParameterizedTest
    @MethodSource("trinoValues")
    public void testToAvroValueFeedsAvroOrderingValue(Schema fieldSchema, Object trinoValue, Object expectedOrderingValue)
    {
        Object avroValue = HudiAvroSerializer.toAvroValue(fieldSchema, trinoValue);

        assertThat(HoodieAvroUtils.convertValueForSpecificDataTypes(fieldSchema, avroValue, false)).isEqualTo(expectedOrderingValue);
    }

    private static Stream<Arguments> trinoValues()
    {
        Schema decimalFixed = nullable(LogicalTypes.decimal(18, 2).addToSchema(Schema.createFixed("dec", null, null, 8)));
        Schema decimalBytes = nullable(LogicalTypes.decimal(10, 2).addToSchema(Schema.create(Schema.Type.BYTES)));
        Schema date = nullable(LogicalTypes.date().addToSchema(Schema.create(Schema.Type.INT)));
        Schema timestampMicros = nullable(LogicalTypes.timestampMicros().addToSchema(Schema.create(Schema.Type.LONG)));
        Schema timestampMillis = nullable(LogicalTypes.timestampMillis().addToSchema(Schema.create(Schema.Type.LONG)));
        Schema string = nullable(Schema.create(Schema.Type.STRING));
        Schema bigint = nullable(Schema.create(Schema.Type.LONG));
        return Stream.of(
                Arguments.of(decimalFixed, SqlDecimal.of(12345, 18, 2), new BigDecimal("123.45")),
                Arguments.of(decimalFixed, SqlDecimal.of(-7, 18, 2), new BigDecimal("-0.07")),
                Arguments.of(decimalBytes, SqlDecimal.of(12345, 10, 2), new BigDecimal("123.45")),
                Arguments.of(date, new SqlDate(19723), LocalDate.ofEpochDay(19723)),
                Arguments.of(timestampMicros, SqlTimestamp.newInstance(6, 1_705_322_096_789_123L, 0), 1_705_322_096_789_123L),
                Arguments.of(timestampMillis, SqlTimestamp.newInstance(3, 1_705_322_096_789_000L, 0), 1_705_322_096_789L),
                Arguments.of(string, "abc", new Utf8("abc")),
                Arguments.of(bigint, 42L, 42L),
                // A SMALLINT column reaches the record as a Short, an Avro int field holds an Integer
                Arguments.of(nullable(Schema.create(Schema.Type.INT)), (short) 7, 7),
                Arguments.of(nullable(Schema.create(Schema.Type.INT)), 7, 7),
                Arguments.of(nullable(Schema.create(Schema.Type.DOUBLE)), 1.5d, 1.5d),
                Arguments.of(bigint, null, null));
    }

    private static Schema nullable(Schema schema)
    {
        return Schema.createUnion(Schema.create(Schema.Type.NULL), schema);
    }

    @Test
    public void testToAvroValueOfVarbinaryAndAvroValues()
    {
        Schema bytes = nullable(Schema.create(Schema.Type.BYTES));
        Schema fixedSchema = Schema.createFixed("ordering_fixed", null, null, 4);

        assertThat(HudiAvroSerializer.toAvroValue(bytes, new SqlVarbinary(new byte[] {1, 2, 3})))
                .isEqualTo(ByteBuffer.wrap(new byte[] {1, 2, 3}));
        // A fixed column reaches a page as VARBINARY too, and its bytes become the fixed value a log block carries
        assertThat(HudiAvroSerializer.toAvroValue(nullable(fixedSchema), new SqlVarbinary(new byte[] {1, 2, 3, 4})))
                .isEqualTo(new GenericData.Fixed(fixedSchema, new byte[] {1, 2, 3, 4}));
        // A value read from an Avro log block is already an Avro value and comes back as it is
        GenericData.Fixed avroFixed = avroDecimalFixed(18, 2, "123.45");
        assertThat(HudiAvroSerializer.toAvroValue(nullable(avroFixed.getSchema()), avroFixed)).isSameAs(avroFixed);
        assertThat(HudiAvroSerializer.toAvroValue(bytes, null)).isNull();
    }

    /**
     * An Avro reader rejects a fixed value whose size is not the size of its schema, and comparing such a value by
     * length would order rows wrongly, so the page value is rejected the same way.
     */
    @Test
    public void testToAvroValueRejectsFixedValueOfAnotherSize()
    {
        Schema fixed = nullable(Schema.createFixed("ordering_fixed", null, null, 4));

        assertThatThrownBy(() -> HudiAvroSerializer.toAvroValue(fixed, new SqlVarbinary(new byte[] {1, 2})))
                .isInstanceOf(TrinoException.class)
                .hasMessageContaining("2 bytes")
                .hasMessageContaining("requires 4");
    }

    @Test
    public void testBuildRecordInPage()
    {
        // Schema field order (b, a) deliberately differs from projection order (a, b, pk_int),
        // so correct output proves positions are resolved from the record's schema.
        Schema schema = recordSchema("rec1");
        HudiAvroSerializer serializer = new HudiAvroSerializer(projectedColumns(), prefilledValues());
        PageBuilder pageBuilder = new PageBuilder(List.of(BIGINT, VARCHAR, INTEGER));

        serializer.buildRecordInPage(pageBuilder, record(schema, 1L, "one"));
        // Second record with the same schema instance exercises the cached field positions
        serializer.buildRecordInPage(pageBuilder, record(schema, 2L, "two"));
        // A schema instance with the opposite field order must invalidate the cache; reusing the
        // stale positions would swap the a and b values
        serializer.buildRecordInPage(pageBuilder, record(reversedRecordSchema("rec2"), 3L, "three"));

        Page page = pageBuilder.build();
        assertThat(page.getPositionCount()).isEqualTo(3);
        for (int position = 0; position < 3; position++) {
            assertThat(BIGINT.getLong(page.getBlock(0), position)).isEqualTo(position + 1);
            assertThat(INTEGER.getInt(page.getBlock(2), position)).isEqualTo(42);
        }
        assertThat(VARCHAR.getSlice(page.getBlock(1), 0).toStringUtf8()).isEqualTo("one");
        assertThat(VARCHAR.getSlice(page.getBlock(1), 1).toStringUtf8()).isEqualTo("two");
        assertThat(VARCHAR.getSlice(page.getBlock(1), 2).toStringUtf8()).isEqualTo("three");
    }

    /**
     * Encodes the value the way an Avro writer does, via Avro's own conversion: a fixed sized from the
     * precision, holding the unscaled value left-padded to that width with the sign byte (0xFF for
     * negatives). Building the fixed from the minimal two's-complement encoding instead would leave the
     * padding bytes, and so sign extension across them, untested.
     */
    private static GenericData.Fixed avroDecimalFixed(int precision, int scale, String value)
    {
        LogicalTypes.Decimal decimalType = LogicalTypes.decimal(precision, scale);
        Schema fixedSchema = decimalType.addToSchema(
                Schema.createFixed("fix", null, null, decimalFixedSize(precision)));
        return (GenericData.Fixed) new Conversions.DecimalConversion()
                .toFixed(new BigDecimal(value), fixedSchema, decimalType);
    }

    /** Bytes needed to hold the widest unscaled value at this precision, i.e. the fixed size Avro sizes a decimal to. */
    private static int decimalFixedSize(int precision)
    {
        return BigInteger.TEN.pow(precision).subtract(BigInteger.ONE).toByteArray().length;
    }

    private static Schema recordSchema(String name)
    {
        return SchemaBuilder.record(name).fields()
                .name("b").type().stringType().noDefault()
                .name("a").type().longType().noDefault()
                .endRecord();
    }

    private static Schema reversedRecordSchema(String name)
    {
        return SchemaBuilder.record(name).fields()
                .name("a").type().longType().noDefault()
                .name("b").type().stringType().noDefault()
                .endRecord();
    }

    private static GenericData.Record record(Schema schema, long a, String b)
    {
        GenericData.Record record = new GenericData.Record(schema);
        record.put("a", a);
        record.put("b", b);
        return record;
    }

    private static List<HiveColumnHandle> projectedColumns()
    {
        return List.of(
                HiveColumnHandle.createBaseColumn("a", 0, HiveType.HIVE_LONG, BIGINT, HiveColumnHandle.ColumnType.REGULAR, Optional.empty()),
                HiveColumnHandle.createBaseColumn("b", 1, HiveType.HIVE_STRING, VARCHAR, HiveColumnHandle.ColumnType.REGULAR, Optional.empty()),
                HiveColumnHandle.createBaseColumn("pk_int", -1, HiveType.HIVE_INT, INTEGER, HiveColumnHandle.ColumnType.PARTITION_KEY, Optional.empty()));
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
