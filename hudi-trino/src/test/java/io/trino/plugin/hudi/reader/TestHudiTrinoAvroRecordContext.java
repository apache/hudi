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
package io.trino.plugin.hudi.reader;

import io.airlift.slice.Slices;
import io.trino.metastore.HiveType;
import io.trino.plugin.hive.HiveColumnHandle;
import io.trino.plugin.hudi.util.HudiAvroSerializer;
import io.trino.spi.Page;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.type.LongTimestamp;
import io.trino.spi.type.SqlDate;
import io.trino.spi.type.SqlDecimal;
import io.trino.spi.type.SqlTimestamp;
import io.trino.spi.type.SqlVarbinary;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.Type;
import org.apache.avro.Conversions;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.util.Utf8;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.util.OrderingValues;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import java.util.TimeZone;

import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static org.assertj.core.api.Assertions.assertThat;

class TestHudiTrinoAvroRecordContext
{
    private static final Schema DECIMAL_FIXED = LogicalTypes.decimal(18, 2).addToSchema(Schema.createFixed("dec", null, null, 8));

    private static final Schema NESTED = SchemaBuilder.record("nested").fields()
            .name("ts").type(nullable(LogicalTypes.timestampMicros().addToSchema(Schema.create(Schema.Type.LONG)))).noDefault()
            .name("dec").type(nullable(DECIMAL_FIXED)).noDefault()
            .endRecord();

    private final HudiTrinoAvroRecordContext recordContext = new HudiTrinoAvroRecordContext();

    private static GenericData.Fixed avroDecimal(String value)
    {
        return (GenericData.Fixed) new Conversions.DecimalConversion()
                .toFixed(new BigDecimal(value), DECIMAL_FIXED, (LogicalTypes.Decimal) DECIMAL_FIXED.getLogicalType());
    }

    /**
     * A record built from a Trino page carries Trino objects and a record read from an Avro log block carries Avro
     * values, and the file-group reader compares the ordering values of the two. Both have to yield the same
     * comparable, which is what a DECIMAL, DATE, TIMESTAMP or STRING ordering field needs (apache/hudi#21028).
     */
    @Test
    void testOrderingValueOfTrinoRecordMatchesLogRecord()
    {
        Schema schema = orderingSchema();
        HoodieSchema hoodieSchema = HoodieSchema.fromAvroSchema(schema);
        GenericData.Record fromTrino = trinoRecord(schema);
        GenericData.Record fromLog = logRecord(schema);

        for (String field : List.of("dec", "dt", "ts", "s", "n", "small")) {
            Comparable fromTrinoValue = recordContext.getOrderingValue(fromTrino, hoodieSchema, List.of(field));
            Comparable fromLogValue = recordContext.getOrderingValue(fromLog, hoodieSchema, List.of(field));

            assertThat(fromTrinoValue).isEqualTo(fromLogValue);
            assertThat(fromLogValue.compareTo(fromTrinoValue)).isZero();
        }
    }

    @Test
    void testOrderingValueOfTrinoRecord()
    {
        Schema schema = orderingSchema();
        HoodieSchema hoodieSchema = HoodieSchema.fromAvroSchema(schema);
        GenericData.Record record = trinoRecord(schema);

        assertThat(recordContext.getOrderingValue(record, hoodieSchema, List.of("dec"))).isEqualTo(new BigDecimal("123.45"));
        assertThat(recordContext.getOrderingValue(record, hoodieSchema, List.of("dt"))).isEqualTo(LocalDate.ofEpochDay(19723));
        assertThat(recordContext.getOrderingValue(record, hoodieSchema, List.of("ts"))).isEqualTo(1_705_322_096_789_123L);
        assertThat(recordContext.getOrderingValue(record, hoodieSchema, List.of("s"))).isEqualTo(new Utf8("abc"));
        assertThat(recordContext.getOrderingValue(record, hoodieSchema, List.of("n"))).isEqualTo(42L);
        // A SMALLINT column reaches the record as a Short, which the Avro int field holds as an Integer
        assertThat(recordContext.getOrderingValue(record, hoodieSchema, List.of("small"))).isEqualTo(7);
        assertThat(recordContext.getOrderingValue(record, hoodieSchema, new String[] {"n"})).isEqualTo(42L);
    }

    /**
     * An ordering field can be a nested path. A record read from a Trino page holds a row as the List that
     * RowType.getObjectValue returns, so the path has to be walked through it the way it is walked through the record
     * of a log block.
     */
    @Test
    void testNestedOrderingPathOfTrinoRecordMatchesLogRecord()
    {
        Schema schema = nestedSchema();
        HoodieSchema hoodieSchema = HoodieSchema.fromAvroSchema(schema);

        GenericData.Record fromTrino = new GenericData.Record(schema);
        fromTrino.put("nested", List.of(SqlTimestamp.newInstance(6, 1_705_322_096_789_123L, 0), SqlDecimal.of(12345, 18, 2)));
        fromTrino.put("id", 1L);

        GenericData.Record logNested = new GenericData.Record(NESTED);
        logNested.put("ts", 1_705_322_096_789_123L);
        logNested.put("dec", avroDecimal("123.45"));
        GenericData.Record fromLog = new GenericData.Record(schema);
        fromLog.put("nested", logNested);
        fromLog.put("id", 1L);

        for (String field : List.of("nested.ts", "nested.dec")) {
            Comparable fromTrinoValue = recordContext.getOrderingValue(fromTrino, hoodieSchema, List.of(field));
            Comparable fromLogValue = recordContext.getOrderingValue(fromLog, hoodieSchema, List.of(field));

            assertThat(fromTrinoValue).isEqualTo(fromLogValue);
            assertThat(fromLogValue.compareTo(fromTrinoValue)).isZero();
        }
        assertThat(recordContext.getOrderingValue(fromTrino, hoodieSchema, List.of("nested.ts"))).isEqualTo(1_705_322_096_789_123L);
        assertThat(recordContext.getOrderingValue(fromTrino, hoodieSchema, List.of("nested.dec"))).isEqualTo(new BigDecimal("123.45"));
    }

    /**
     * The record the connector builds from a base-file page holds the {@link SqlTimestamp} the block carries, which is
     * the epoch micros the parquet reader produced. Its ordering value has to be the Avro value a log block carries for
     * the same instant, whatever the JVM zone is, or a base-file record and a log record of the same instant would not
     * compare equal.
     */
    @Test
    void testOrderingValueOfPageBuiltTimestampMatchesLogRecord()
    {
        Schema schema = orderingSchema();
        HoodieSchema hoodieSchema = HoodieSchema.fromAvroSchema(schema);
        TimeZone originalZone = TimeZone.getDefault();
        // A zone with a non-zero offset, so a value the system zone shifted cannot pass by accident
        TimeZone.setDefault(TimeZone.getTimeZone("Asia/Yekaterinburg"));
        try {
            GenericData.Record fromPage = pageBuiltRecord(schema);
            GenericData.Record fromLog = logRecord(schema);

            assertThat(recordContext.getOrderingValue(fromPage, hoodieSchema, List.of("ts")))
                    .isEqualTo(recordContext.getOrderingValue(fromLog, hoodieSchema, List.of("ts")))
                    .isEqualTo(1_705_322_096_789_123L);
        }
        finally {
            TimeZone.setDefault(originalZone);
        }
    }

    /**
     * Trino exposes an Avro enum column as VARCHAR, so a record built from a page holds the symbol as a String, while
     * a record read from an Avro log block holds a {@link GenericData.EnumSymbol}. The two do not compare, so the
     * symbol has to be rebuilt against the enum schema of the field for both sides of a merge to be comparable.
     */
    @Test
    void testOrderingValueOfTrinoEnumMatchesLogRecord()
    {
        Schema enumSchema = SchemaBuilder.enumeration("ordering_enum").symbols("FIRST", "SECOND");
        Schema schema = SchemaBuilder.record("ordering_enum_record").fields()
                .name("enum").type(nullable(enumSchema)).noDefault()
                .endRecord();
        HoodieSchema hoodieSchema = HoodieSchema.fromAvroSchema(schema);

        GenericData.Record fromTrino = new GenericData.Record(schema);
        fromTrino.put("enum", "SECOND");
        GenericData.Record fromLog = new GenericData.Record(schema);
        fromLog.put("enum", new GenericData.EnumSymbol(enumSchema, "SECOND"));

        Comparable fromTrinoValue = recordContext.getOrderingValue(fromTrino, hoodieSchema, List.of("enum"));
        Comparable fromLogValue = recordContext.getOrderingValue(fromLog, hoodieSchema, List.of("enum"));

        assertThat(fromTrinoValue).isEqualTo(fromLogValue);
        assertThat(fromLogValue.compareTo(fromTrinoValue)).isZero();
    }

    /**
     * Trino exposes an Avro fixed column as VARBINARY, so a record built from a page holds its bytes as a
     * {@link SqlVarbinary}, while a record read from an Avro log block holds a {@link GenericData.Fixed}. A
     * ByteBuffer does not compare with a fixed value, so the bytes have to become the fixed value of the field schema
     * for both sides of a merge to yield the same comparable.
     */
    @Test
    void testOrderingValueOfTrinoFixedMatchesLogRecord()
    {
        Schema fixedSchema = Schema.createFixed("ordering_fixed", null, null, 4);
        Schema schema = SchemaBuilder.record("ordering_fixed_record").fields()
                .name("fixed").type(nullable(fixedSchema)).noDefault()
                .endRecord();
        HoodieSchema hoodieSchema = HoodieSchema.fromAvroSchema(schema);

        GenericData.Record fromTrino = pageBuiltFixedRecord(schema, new byte[] {1, 2, 3, 4});
        GenericData.Record fromLog = new GenericData.Record(schema);
        fromLog.put("fixed", new GenericData.Fixed(fixedSchema, new byte[] {1, 2, 3, 4}));

        Comparable fromTrinoValue = recordContext.getOrderingValue(fromTrino, hoodieSchema, List.of("fixed"));
        Comparable fromLogValue = recordContext.getOrderingValue(fromLog, hoodieSchema, List.of("fixed"));

        assertThat(fromTrinoValue).isEqualTo(fromLogValue);
        assertThat(fromLogValue.compareTo(fromTrinoValue)).isZero();

        // The merge compares the two ordering values, so a greater value of the same size has to order after it
        GenericData.Record greater = pageBuiltFixedRecord(schema, new byte[] {1, 2, 3, 5});
        assertThat(recordContext.getOrderingValue(greater, hoodieSchema, List.of("fixed")).compareTo(fromLogValue)).isPositive();
    }

    /**
     * The row type the connector types a nested column with leaves out the fields that can only hold null
     * (HudiUtil.withoutNullOnlyFields), so a row a Trino page hands back holds the typed fields only. A null-only
     * field before the ordering field therefore shifts the position of the ordering field in that row, and reading it
     * by its Avro position would yield the default ordering value for the page record only, which makes the merge
     * keep the wrong row.
     */
    @Test
    void testNestedOrderingPathOfPrunedTrinoRowMatchesLogRecord()
    {
        Schema nested = prunedNestedSchema();
        Schema schema = prunedSchema(nested);
        HoodieSchema hoodieSchema = HoodieSchema.fromAvroSchema(schema);

        // The row a page hands back holds the typed fields only, so ts is at position 0 of the row
        GenericData.Record fromTrino = new GenericData.Record(schema);
        fromTrino.put("nested", List.of(SqlTimestamp.newInstance(6, 1_705_322_096_789_123L, 0)));

        GenericData.Record logNested = new GenericData.Record(nested);
        logNested.put("dropped", null);
        logNested.put("ts", 1_705_322_096_789_123L);
        GenericData.Record fromLog = new GenericData.Record(schema);
        fromLog.put("nested", logNested);

        Comparable fromTrinoValue = recordContext.getOrderingValue(fromTrino, hoodieSchema, List.of("nested.ts"));
        Comparable fromLogValue = recordContext.getOrderingValue(fromLog, hoodieSchema, List.of("nested.ts"));

        assertThat(fromTrinoValue).isEqualTo(fromLogValue).isEqualTo(1_705_322_096_789_123L);
        assertThat(fromLogValue.compareTo(fromTrinoValue)).isZero();
    }

    /**
     * An ordering path that points at a field which can only hold null must yield the default ordering value for a
     * record built from a page as it does for a record read from an Avro log block, and never the value of the field
     * that follows it in the row.
     */
    @Test
    void testNullOnlyOrderingFieldIsTheDefault()
    {
        Schema nested = prunedNestedSchema();
        Schema schema = prunedSchema(nested);
        HoodieSchema hoodieSchema = HoodieSchema.fromAvroSchema(schema);

        // The row a page hands back holds the typed fields only, so the null-only field is not in it at all
        GenericData.Record fromTrino = new GenericData.Record(schema);
        fromTrino.put("nested", List.of(SqlTimestamp.newInstance(6, 1_705_322_096_789_123L, 0)));

        GenericData.Record logNested = new GenericData.Record(nested);
        logNested.put("dropped", null);
        logNested.put("ts", 1_705_322_096_789_123L);
        GenericData.Record fromLog = new GenericData.Record(schema);
        fromLog.put("nested", logNested);

        assertThat(recordContext.getOrderingValue(fromTrino, hoodieSchema, List.of("nested.dropped")))
                .isEqualTo(OrderingValues.getDefault());
        assertThat(recordContext.getOrderingValue(fromLog, hoodieSchema, List.of("nested.dropped")))
                .isEqualTo(OrderingValues.getDefault());
    }

    @Test
    void testNullOrderingValueIsTheDefault()
    {
        Schema schema = orderingSchema();
        GenericData.Record record = new GenericData.Record(schema);
        record.put("n", null);

        assertThat(recordContext.getOrderingValue(record, HoodieSchema.fromAvroSchema(schema), List.of("n")))
                .isEqualTo(OrderingValues.getDefault());
    }

    /**
     * A nested record that starts with a field which can only hold null: the shape that shifts the positions of the
     * row a Trino page hands back, since the row type of the column leaves that field out.
     */
    private static Schema prunedNestedSchema()
    {
        return SchemaBuilder.record("nested_pruned").fields()
                .name("dropped").type(Schema.create(Schema.Type.NULL)).withDefault(null)
                .name("ts").type(nullable(LogicalTypes.timestampMicros().addToSchema(Schema.create(Schema.Type.LONG)))).noDefault()
                .endRecord();
    }

    private static Schema prunedSchema(Schema nested)
    {
        return SchemaBuilder.record("ordering_pruned").fields()
                .name("nested").type(nullable(nested)).noDefault()
                .endRecord();
    }

    private static Schema nestedSchema()
    {
        SchemaBuilder.FieldAssembler<Schema> fields = SchemaBuilder.record("orderingNested").fields();
        fields = fields.name("nested").type(nullable(NESTED)).noDefault();
        fields = fields.name("id").type(nullable(Schema.create(Schema.Type.LONG))).noDefault();
        return fields.endRecord();
    }

    private static Schema orderingSchema()
    {
        SchemaBuilder.FieldAssembler<Schema> fields = SchemaBuilder.record("ordering").fields();
        fields = fields.name("dec").type(nullable(DECIMAL_FIXED)).noDefault();
        fields = fields.name("dt").type(nullable(LogicalTypes.date().addToSchema(Schema.create(Schema.Type.INT)))).noDefault();
        fields = fields.name("ts").type(nullable(LogicalTypes.timestampMicros().addToSchema(Schema.create(Schema.Type.LONG)))).noDefault();
        fields = fields.name("s").type(nullable(Schema.create(Schema.Type.STRING))).noDefault();
        fields = fields.name("n").type(nullable(Schema.create(Schema.Type.LONG))).noDefault();
        fields = fields.name("small").type(nullable(Schema.create(Schema.Type.INT))).noDefault();
        return fields.endRecord();
    }

    private static Schema nullable(Schema schema)
    {
        return Schema.createUnion(Schema.create(Schema.Type.NULL), schema);
    }

    /**
     * Builds a record the way {@code HudiAvroSerializer.serialize} does, from a page whose long-timestamp block holds
     * {@code 1_705_322_096_789_123} epoch micros: the record then carries the {@link SqlTimestamp} the block produced.
     */
    private static GenericData.Record pageBuiltRecord(Schema schema)
    {
        Type timestampType = TimestampType.createTimestampType(12);
        HiveColumnHandle handle = new HiveColumnHandle(
                "ts",
                0,
                HiveType.HIVE_TIMESTAMP,
                timestampType,
                Optional.empty(),
                HiveColumnHandle.ColumnType.REGULAR,
                Optional.empty());
        HudiAvroSerializer serializer = new HudiAvroSerializer(List.of(handle), null, schema);
        BlockBuilder blockBuilder = timestampType.createBlockBuilder(null, 1);
        timestampType.writeObject(blockBuilder, new LongTimestamp(1_705_322_096_789_123L, 0));
        return (GenericData.Record) serializer.serialize(new Page(blockBuilder.build()), 0);
    }

    /**
     * Builds a record the way {@code HudiAvroSerializer.serialize} does, from a page whose varbinary block holds the
     * bytes of a fixed column: the record then carries the {@link SqlVarbinary} the block produced.
     */
    private static GenericData.Record pageBuiltFixedRecord(Schema schema, byte[] bytes)
    {
        HiveColumnHandle handle = new HiveColumnHandle(
                "fixed",
                0,
                HiveType.HIVE_BINARY,
                VARBINARY,
                Optional.empty(),
                HiveColumnHandle.ColumnType.REGULAR,
                Optional.empty());
        HudiAvroSerializer serializer = new HudiAvroSerializer(List.of(handle), null, schema);
        BlockBuilder blockBuilder = VARBINARY.createBlockBuilder(null, 1);
        VARBINARY.writeSlice(blockBuilder, Slices.wrappedBuffer(bytes));
        return (GenericData.Record) serializer.serialize(new Page(blockBuilder.build()), 0);
    }

    private static GenericData.Record trinoRecord(Schema schema)
    {
        GenericData.Record record = new GenericData.Record(schema);
        record.put("dec", SqlDecimal.of(12345, 18, 2));
        record.put("dt", new SqlDate(19723));
        record.put("ts", SqlTimestamp.newInstance(6, 1_705_322_096_789_123L, 0));
        record.put("s", "abc");
        record.put("n", 42L);
        record.put("small", (short) 7);
        return record;
    }

    private static GenericData.Record logRecord(Schema schema)
    {
        GenericData.Record record = new GenericData.Record(schema);
        record.put("dec", avroDecimal("123.45"));
        record.put("dt", 19723);
        record.put("ts", 1_705_322_096_789_123L);
        record.put("s", new Utf8("abc"));
        record.put("n", 42L);
        record.put("small", 7);
        return record;
    }
}
