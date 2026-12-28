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

import io.airlift.slice.Slice;
import io.trino.plugin.hive.coercions.CoercionUtils.ListCoercer;
import io.trino.plugin.hive.coercions.CoercionUtils.MapCoercer;
import io.trino.plugin.hive.coercions.CoercionUtils.StructCoercer;
import io.trino.plugin.hive.coercions.TypeCoercer;
import io.trino.spi.TrinoException;
import io.trino.spi.block.ArrayBlockBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.LongTimestamp;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.TimeType;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.spi.type.UuidType;
import io.trino.spi.type.VarbinaryType;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaField;
import org.apache.hudi.common.schema.HoodieSchemaType;
import org.apache.hudi.common.util.Option;
import org.apache.parquet.io.ColumnIO;
import org.apache.parquet.io.GroupColumnIO;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.TimeUnit;
import org.apache.parquet.schema.LogicalTypeAnnotation.TimestampLogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static io.trino.parquet.ParquetTypeUtils.getArrayElementColumn;
import static io.trino.parquet.ParquetTypeUtils.getColumnIO;
import static io.trino.parquet.ParquetTypeUtils.getMapKeyValueColumn;
import static io.trino.parquet.ParquetTypeUtils.lookupColumnByName;
import static io.trino.plugin.hudi.HudiErrorCode.HUDI_BAD_DATA;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.TimeType.TIME_MICROS;
import static io.trino.spi.type.TimeType.TIME_MILLIS;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.Timestamps.MICROSECONDS_PER_MILLISECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_DAY;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_MICROSECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_MILLISECOND;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.UuidType.javaUuidToTrinoUuid;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static java.lang.Float.floatToRawIntBits;
import static java.lang.Math.floorDiv;
import static java.lang.Math.floorMod;
import static java.lang.Math.multiplyExact;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;
import static org.apache.parquet.schema.Type.Repetition.REPEATED;

/**
 * Converts blocks from the type the Trino parquet reader can decode a column as to the column's Trino type, for the
 * {@link TrinoTypeMapper} types the reader cannot produce from the layouts Hudi writes:
 * <ul>
 * <li>UUID stored as a string, Hudi's default: the reader decodes {@code uuid} from a FIXED_LEN_BYTE_ARRAY only, the
 * layout written under {@code parquet.avro.write-parquet-uuid=true}. Read as varbinary and converted.</li>
 * <li>VECTOR: written as a bare FIXED_LEN_BYTE_ARRAY of little-endian elements, which the reader cannot decode into an
 * array. Read as varbinary and decoded into an array of the element type.</li>
 * <li>TIMESTAMP whose file column misstates its unit: a field the table schema declares UTC timestamp-millis but the
 * file labels UTC MICROS (written by the releases #14161 repairs, whose values are millis), and a bare INT64 under any
 * timestamp (a local one, which the Spark readers repair too, or a long promoted to a timestamp). Read as bigint and
 * converted from the table schema's unit; see {@link #storedTimestampUnit}. A file labelled UTC MICROS that holds
 * micros after all fails the read, see {@link LongToTimestampCoercer}.</li>
 * <li>TIME without an annotation: the Spark row writer stores time-millis as a bare INT32 and time-micros as a bare
 * INT64, while the reader decodes {@code time} from an annotated column only. Read as integer or bigint and
 * converted.</li>
 * </ul>
 * UUID, VECTOR and TIME are detected from the column type and the file's parquet type alone: a {@code uuid} column over
 * a BINARY is a UUID stored as a string, an array of real, double or tinyint over a non-repeated FIXED_LEN_BYTE_ARRAY is
 * a VECTOR, and the width of a bare integer under a {@code time} column gives its unit. A misstated timestamp needs the
 * field's schema, as the column type does not say which unit the table declares; without one, nothing is repaired. The
 * field's schema also gives the length a VECTOR's file column must have, which fails the read when it differs. Rows,
 * arrays and maps are walked alongside their parquet columns, resolved with the helpers the reader itself uses, so
 * nested UUID, TIMESTAMP and TIME values convert too; subtrees that need no conversion pass through as they are. A
 * VECTOR is always a top-level column, as {@link HoodieSchema} rejects a nested one.
 * <p>
 * {@code HudiPageSourceProvider} applies these to every parquet file it reads, base files and native delta logs alike.
 */
public final class ParquetReadConversions
{
    // Builds the map read types below, whose operators the parquet reader never invokes
    private static final TypeOperators READ_TYPE_OPERATORS = new TypeOperators();

    private ParquetReadConversions() {}

    /**
     * Returns the conversion a column of {@code columnType} stored as {@code parquetType} needs, or empty when the
     * reader decodes it as the column type directly. The reader has to decode the column as the conversion's
     * {@link TypeCoercer#getFromType()}.
     *
     * @param fieldSchema the column's field in the table schema, or null when unknown, which repairs no timestamp
     */
    public static Optional<TypeCoercer<? extends Type, ? extends Type>> forColumn(Type columnType, org.apache.parquet.schema.Type parquetType, HoodieSchema fieldSchema)
    {
        MessageType columnSchema = new MessageType("column", parquetType);
        return forColumn(columnType, getColumnIO(columnSchema, columnSchema).getChild(0), fieldSchema);
    }

    /**
     * Whether a column of {@code columnType} can need a conversion, whatever its file column is: a type
     * {@link #forColumn} converts, or a row, array or map that holds one. A reader skips resolving the file column and
     * the field schema of the columns that cannot.
     */
    public static boolean canNeedConversion(Type columnType)
    {
        if (columnType instanceof TimestampType
                || columnType instanceof TimestampWithTimeZoneType
                || columnType instanceof TimeType
                || columnType instanceof UuidType) {
            return true;
        }
        if (columnType instanceof ArrayType arrayType) {
            return isVectorElementType(arrayType.getElementType()) || canNeedConversion(arrayType.getElementType());
        }
        if (columnType instanceof MapType mapType) {
            return canNeedConversion(mapType.getValueType());
        }
        if (columnType instanceof RowType rowType) {
            return rowType.getFields().stream().anyMatch(field -> canNeedConversion(field.getType()));
        }
        return false;
    }

    // Resolves nested columns as ParquetTypeUtils.constructField does, so a conversion is found for the columns it reads
    private static Optional<TypeCoercer<? extends Type, ? extends Type>> forColumn(Type columnType, ColumnIO column, HoodieSchema fieldSchema)
    {
        if (columnType instanceof TimestampType || columnType instanceof TimestampWithTimeZoneType) {
            if (!column.getType().isPrimitive()) {
                return Optional.empty();
            }
            PrimitiveType fileType = column.getType().asPrimitiveType();
            // Only a MICROS annotation over millis is ever overruled, and the file can turn out to hold micros after all
            Optional<String> overruledColumn = Optional.ofNullable(fileType.getLogicalTypeAnnotation())
                    .map(_ -> String.join(".", column.getFieldPath()));
            return storedTimestampUnit(fieldSchema, fileType)
                    .map(unit -> new LongToTimestampCoercer(columnType, unit, overruledColumn));
        }
        if (columnType instanceof TimeType timeType) {
            return timeConversion(timeType, column.getType());
        }
        if (columnType instanceof UuidType) {
            return isBinary(column.getType()) ? Optional.of(new StringToUuidCoercer()) : Optional.empty();
        }
        if (columnType instanceof ArrayType arrayType) {
            if (isVectorLayout(arrayType, column.getType())) {
                checkVectorLength(column, fieldSchema);
                return Optional.of(new BinaryToVectorCoercer(arrayType));
            }
            return arrayElementColumn(arrayType, column)
                    .flatMap(element -> forColumn(arrayType.getElementType(), element, childSchema(fieldSchema, HoodieSchemaType.ARRAY)))
                    .map(element -> new ListCoercer(new ArrayType(element.getFromType()), arrayType, element));
        }
        if (columnType instanceof MapType mapType) {
            // Map keys are always varchar (TrinoTypeMapper maps Avro's string keys), so only values can need a conversion
            return mapValueColumn(column)
                    .flatMap(value -> forColumn(mapType.getValueType(), value, childSchema(fieldSchema, HoodieSchemaType.MAP)))
                    .map(value -> new MapCoercer(
                            new MapType(mapType.getKeyType(), value.getFromType(), READ_TYPE_OPERATORS),
                            mapType,
                            Optional.empty(),
                            Optional.of(value)));
        }
        if (columnType instanceof RowType rowType && column instanceof GroupColumnIO group) {
            return rowConversion(rowType, group, fieldSchema);
        }
        return Optional.empty();
    }

    /**
     * The field of {@code recordSchema} named {@code name}, matched as the parquet reader matches columns (exactly, then
     * case-insensitively), or null when there is no such field or the schema has no fields. A VARIANT and a BLOB have
     * fields as a RECORD does.
     */
    public static HoodieSchema fieldSchema(HoodieSchema recordSchema, String name)
    {
        HoodieSchema record = nonNull(recordSchema);
        if (record == null || !record.hasFields()) {
            return null;
        }
        return record.getField(name)
                .or(() -> Option.fromJavaOptional(record.getFields().stream()
                        .filter(field -> field.name().equalsIgnoreCase(name))
                        .findFirst()))
                .map(HoodieSchemaField::schema)
                .orElse(null);
    }

    private static HoodieSchema childSchema(HoodieSchema schema, HoodieSchemaType containerType)
    {
        HoodieSchema container = nonNull(schema);
        if (container == null || container.getType() != containerType) {
            return null;
        }
        return containerType == HoodieSchemaType.ARRAY ? container.getElementType() : container.getValueType();
    }

    private static HoodieSchema nonNull(HoodieSchema schema)
    {
        return schema == null || schema.isComplexUnion() ? null : schema.getNonNullType();
    }

    private static Optional<TypeCoercer<? extends Type, ? extends Type>> rowConversion(RowType rowType, GroupColumnIO group, HoodieSchema recordSchema)
    {
        List<RowType.Field> readFields = new ArrayList<>(rowType.getFields().size());
        List<Optional<TypeCoercer<? extends Type, ? extends Type>>> conversions = new ArrayList<>(rowType.getFields().size());
        for (RowType.Field field : rowType.getFields()) {
            Optional<TypeCoercer<? extends Type, ? extends Type>> conversion = field.getName()
                    .flatMap(name -> Optional.ofNullable(lookupColumnByName(group, name.toLowerCase(ENGLISH)))
                            // By the column's own name, so the schema is the one of the column the reader picked
                            .flatMap(column -> forColumn(field.getType(), column, fieldSchema(recordSchema, column.getName()))));
            Type readType = conversion.<Type>map(TypeCoercer::getFromType).orElse(field.getType());
            readFields.add(new RowType.Field(field.getName(), readType));
            conversions.add(conversion);
        }
        if (conversions.stream().allMatch(Optional::isEmpty)) {
            return Optional.empty();
        }
        return Optional.of(new StructCoercer(RowType.from(readFields), rowType, conversions));
    }

    /**
     * The unit an INT64 timestamp column really stores its values in, when the file's annotation misstates the one the
     * field's table schema declares. The first two cases are the ones {@code org.apache.parquet.schema.SchemaRepair}
     * repairs for the Spark parquet readers:
     * <ul>
     * <li>a UTC-adjusted MICROS annotation under a field the table declares UTC-adjusted timestamp-millis holds millis,
     * as the releases #14161 repairs wrote it. The same pair can hold real micros: before 1.1.0 (#13882) the Spark row
     * writer, which clustering uses, wrote every timestamp as micros whatever unit the table declares. The schemas do
     * not tell the two apart, so {@link LongToTimestampCoercer} rejects values that cannot be millis</li>
     * <li>a bare INT64 under a local timestamp holds the table's unit</li>
     * <li>a bare INT64 under a UTC timestamp holds the table's unit too. This one departs from {@code SchemaRepair},
     * which leaves it alone, so that Spark reads the long as micros or as seconds, depending on the reader. A long
     * column promoted to a timestamp under {@code hoodie.write.timestamp.logical.type.overrides} (#19384) leaves the
     * files written before as bare INT64, and the override declares the unit their longs count in, which is also how
     * Hudi's Avro merge path reads them ({@code HoodieAvroUtils.rewritePrimaryType} keeps the long). A column promoted
     * before #19384, when the promotion needed no override, is read the same way, as its unit is the one its schema
     * declares.</li>
     * </ul>
     * {@code HoodieSchemaRepair}, which Avro log blocks and Hive's base-file reads go through, also repairs a local
     * MICROS under a local millis field. A base file can hold real micros there (before #13882 the row writer annotated
     * every Spark timestamp_ntz as local MICROS), so the base read follows {@code SchemaRepair} and leaves it alone.
     * Empty when the annotation can be trusted or the field's schema is unknown. The parquet reader decodes a misstated
     * column by its annotation (a thousand times off) or, for the bare INT64, refuses it, and its statistics are misread
     * the same way, so {@link ParquetStatisticsDomains} drops a predicate on such a column.
     */
    public static Optional<TimeUnit> storedTimestampUnit(HoodieSchema fieldSchema, PrimitiveType fileType)
    {
        HoodieSchema schema = nonNull(fieldSchema);
        if (schema == null || schema.getType() != HoodieSchemaType.TIMESTAMP || fileType.getPrimitiveTypeName() != PrimitiveTypeName.INT64) {
            return Optional.empty();
        }
        HoodieSchema.Timestamp timestamp = (HoodieSchema.Timestamp) schema;
        TimeUnit tableUnit = timestamp.getPrecision() == HoodieSchema.TimePrecision.MILLIS ? TimeUnit.MILLIS : TimeUnit.MICROS;
        LogicalTypeAnnotation annotation = fileType.getLogicalTypeAnnotation();
        if (annotation == null) {
            return Optional.of(tableUnit);
        }
        if (annotation instanceof TimestampLogicalTypeAnnotation timestampAnnotation
                && timestampAnnotation.getUnit() == TimeUnit.MICROS
                && tableUnit == TimeUnit.MILLIS
                && timestampAnnotation.isAdjustedToUTC()
                && timestamp.isUtcAdjusted()) {
            return Optional.of(TimeUnit.MILLIS);
        }
        return Optional.empty();
    }

    /**
     * Converts single values. A dictionary-encoded block converts each entry it uses once and stays dictionary-encoded,
     * and a run-length-encoded one converts its value once.
     */
    private abstract static class ValueCoercer<F extends Type, T extends Type>
            extends TypeCoercer<F, T>
    {
        private ValueCoercer(F fromType, T toType)
        {
            super(fromType, toType);
        }

        @Override
        public Block apply(Block block)
        {
            if (block instanceof RunLengthEncodedBlock runLengthEncodedBlock) {
                return RunLengthEncodedBlock.create(super.apply(runLengthEncodedBlock.getValue()), block.getPositionCount());
            }
            // Compacted first, so an entry no position refers to is neither converted nor able to fail the read
            Block compacted = block instanceof DictionaryBlock dictionaryBlock ? dictionaryBlock.compact() : block;
            if (compacted instanceof DictionaryBlock dictionaryBlock) {
                return dictionaryBlock.createProjection(super.apply(dictionaryBlock.getDictionary()));
            }
            return super.apply(compacted);
        }
    }

    /**
     * A timestamp read as the bigint the file stores, counted in {@code unit} from the epoch.
     * <p>
     * A column whose MICROS annotation is overruled, as its values should be millis, can hold real micros, see
     * {@link #storedTimestampUnit}. Read as millis, micros of any time since 1978 fall after the year 9999, so a value
     * outside the years 1 to 9999 fails the read instead of returning a wrong time. Micros between 1968 and 1978 are
     * within those years and go unnoticed.
     */
    private static final class LongToTimestampCoercer
            extends ValueCoercer<BigintType, Type>
    {
        private static final long MIN_PLAUSIBLE_MILLIS = Instant.parse("0001-01-01T00:00:00Z").toEpochMilli();
        private static final long MAX_PLAUSIBLE_MILLIS = Instant.parse("9999-12-31T23:59:59.999Z").toEpochMilli();

        private final TimeUnit unit;
        private final Optional<String> overruledColumn;

        /**
         * @param overruledColumn the column's path in the file when its annotation is overruled, empty when it has none
         */
        private LongToTimestampCoercer(Type timestampType, TimeUnit unit, Optional<String> overruledColumn)
        {
            super(BIGINT, timestampType);
            this.unit = requireNonNull(unit, "unit is null");
            this.overruledColumn = requireNonNull(overruledColumn, "overruledColumn is null");
        }

        @Override
        protected void applyCoercedValue(BlockBuilder builder, Block block, int position)
        {
            long value = BIGINT.getLong(block, position);
            if (overruledColumn.isPresent() && (value < MIN_PLAUSIBLE_MILLIS || value > MAX_PLAUSIBLE_MILLIS)) {
                throw new TrinoException(HUDI_BAD_DATA, ("Column '%s' is timestamp-millis in the table schema and TIMESTAMP(MICROS) in the file, and its value %s is out of range for milliseconds. "
                        + "The file likely holds microseconds, as the Spark row writer wrote before Hudi 1.1.0").formatted(overruledColumn.get(), value));
            }
            try {
                writeTimestamp(builder, value);
            }
            catch (ArithmeticException | IllegalArgumentException e) {
                throw new TrinoException(HUDI_BAD_DATA, "Timestamp out of range: %s %s since the epoch".formatted(value, unit), e);
            }
        }

        private void writeTimestamp(BlockBuilder builder, long value)
        {
            long epochMicros = switch (unit) {
                case MILLIS -> multiplyExact(value, MICROSECONDS_PER_MILLISECOND);
                case MICROS -> value;
                case NANOS -> throw new IllegalStateException("Hudi stores no nanosecond timestamps");
            };
            long epochMillis = floorDiv(epochMicros, MICROSECONDS_PER_MILLISECOND);
            switch (toType) {
                case TimestampWithTimeZoneType withTimeZone when withTimeZone.isShort() -> toType.writeLong(builder, packDateTimeWithZone(epochMillis, UTC_KEY));
                case TimestampWithTimeZoneType _ -> toType.writeObject(builder, LongTimestampWithTimeZone.fromEpochMillisAndFraction(
                        epochMillis, floorMod(epochMicros, MICROSECONDS_PER_MILLISECOND) * PICOSECONDS_PER_MICROSECOND, UTC_KEY));
                case TimestampType timestampType when timestampType.isShort() -> toType.writeLong(builder, epochMicros);
                default -> toType.writeObject(builder, new LongTimestamp(epochMicros, 0));
            }
        }
    }

    private static Optional<TypeCoercer<? extends Type, ? extends Type>> timeConversion(TimeType timeType, org.apache.parquet.schema.Type parquetType)
    {
        if (!parquetType.isPrimitive() || parquetType.getLogicalTypeAnnotation() != null) {
            return Optional.empty();
        }
        PrimitiveTypeName primitiveType = parquetType.asPrimitiveType().getPrimitiveTypeName();
        if (timeType.equals(TIME_MILLIS) && primitiveType == PrimitiveTypeName.INT32) {
            return Optional.of(new IntegerToTimeCoercer(INTEGER, timeType, PICOSECONDS_PER_MILLISECOND));
        }
        if (timeType.equals(TIME_MICROS) && primitiveType == PrimitiveTypeName.INT64) {
            return Optional.of(new IntegerToTimeCoercer(BIGINT, timeType, PICOSECONDS_PER_MICROSECOND));
        }
        return Optional.empty();
    }

    /**
     * A time read as the integer or bigint the file stores, counted from midnight.
     */
    private static final class IntegerToTimeCoercer
            extends ValueCoercer<Type, TimeType>
    {
        private final long picosPerUnit;

        private IntegerToTimeCoercer(Type integerType, TimeType timeType, long picosPerUnit)
        {
            super(integerType, timeType);
            this.picosPerUnit = picosPerUnit;
        }

        @Override
        protected void applyCoercedValue(BlockBuilder builder, Block block, int position)
        {
            long value = fromType.getLong(block, position);
            if (value < 0 || value >= PICOSECONDS_PER_DAY / picosPerUnit) {
                throw new TrinoException(HUDI_BAD_DATA, "Value %s is out of range for %s".formatted(value, toType));
            }
            toType.writeLong(builder, value * picosPerUnit);
        }
    }

    private static boolean isBinary(org.apache.parquet.schema.Type parquetType)
    {
        return parquetType.isPrimitive() && parquetType.asPrimitiveType().getPrimitiveTypeName() == PrimitiveTypeName.BINARY;
    }

    /**
     * A VECTOR is an array of real, double or tinyint whose file column is a single FIXED_LEN_BYTE_ARRAY rather than a
     * repeated field, which no parquet list encoding can be.
     */
    private static boolean isVectorLayout(ArrayType arrayType, org.apache.parquet.schema.Type parquetType)
    {
        return isVectorElementType(arrayType.getElementType())
                && parquetType.isPrimitive()
                && !parquetType.isRepetition(REPEATED)
                && parquetType.asPrimitiveType().getPrimitiveTypeName() == PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY;
    }

    /**
     * Fails for a file column that is not as long as the vector the table declares, which would read as an array of
     * another dimension. {@code HoodieSchemaAvroSerializer} rejects such a value on the merge path. Without a field
     * schema the declared dimension is unknown, and nothing is checked.
     */
    private static void checkVectorLength(ColumnIO column, HoodieSchema fieldSchema)
    {
        if (!(nonNull(fieldSchema) instanceof HoodieSchema.Vector vector)) {
            return;
        }
        int fileLength = column.getType().asPrimitiveType().getTypeLength();
        if (fileLength != vector.getFixedSize()) {
            throw new TrinoException(HUDI_BAD_DATA, "Vector column %s has dimension %s but the file stores %s bytes, not %s"
                    .formatted(String.join(".", column.getFieldPath()), vector.getDimension(), fileLength, vector.getFixedSize()));
        }
    }

    private static boolean isVectorElementType(Type elementType)
    {
        return REAL.equals(elementType) || DOUBLE.equals(elementType) || TINYINT.equals(elementType);
    }

    private static Optional<ColumnIO> arrayElementColumn(ArrayType arrayType, ColumnIO column)
    {
        if (!(column instanceof GroupColumnIO list)) {
            // A bare repeated primitive is a required list of required elements of that type
            return column.getType().isRepetition(REPEATED) ? Optional.of(column) : Optional.empty();
        }
        if (list.getChildrenCount() != 1) {
            return Optional.empty();
        }
        // From the list's child: the list group of a nested two-level list is itself the repeated field of the outer one
        return Optional.of(getArrayElementColumn(arrayType.getElementType(), list.getChild(0)));
    }

    private static Optional<ColumnIO> mapValueColumn(ColumnIO column)
    {
        if (!(column instanceof GroupColumnIO map)) {
            return Optional.empty();
        }
        GroupColumnIO keyValue = getMapKeyValueColumn(map);
        return keyValue.getChildrenCount() == 2 ? Optional.of(keyValue.getChild(1)) : Optional.empty();
    }

    /**
     * A UUID read as varbinary from a string column: the 36 characters of its canonical text form.
     */
    private static final class StringToUuidCoercer
            extends ValueCoercer<VarbinaryType, UuidType>
    {
        private static final int TEXT_LENGTH = 36;

        private StringToUuidCoercer()
        {
            super(VARBINARY, UuidType.UUID);
        }

        @Override
        protected void applyCoercedValue(BlockBuilder builder, Block block, int position)
        {
            Slice value = VARBINARY.getSlice(block, position);
            if (value.length() != TEXT_LENGTH) {
                throw new TrinoException(HUDI_BAD_DATA, "Expected a UUID as its %s-character text form, but found %s bytes".formatted(TEXT_LENGTH, value.length()));
            }
            toType.writeSlice(builder, javaUuidToTrinoUuid(parseUuid(value)));
        }
    }

    private static UUID parseUuid(Slice value)
    {
        String text = value.toStringUtf8();
        try {
            return UUID.fromString(text);
        }
        catch (IllegalArgumentException e) {
            throw new TrinoException(HUDI_BAD_DATA, "Invalid UUID: " + text, e);
        }
    }

    /**
     * A VECTOR read as varbinary, see {@link #writeVector}.
     */
    private static final class BinaryToVectorCoercer
            extends ValueCoercer<VarbinaryType, ArrayType>
    {
        private BinaryToVectorCoercer(ArrayType vectorType)
        {
            super(VARBINARY, vectorType);
        }

        @Override
        protected void applyCoercedValue(BlockBuilder builder, Block block, int position)
        {
            writeVector(toType, VARBINARY.getSlice(block, position), builder);
        }
    }

    /**
     * Appends a VECTOR's bytes to {@code output} as one array of {@code arrayType}: the elements back to back in
     * little-endian order (HoodieSchema.VectorLogicalType.VECTOR_BYTE_ORDER), which is also the byte order of
     * {@link Slice}'s accessors.
     */
    static void writeVector(ArrayType arrayType, Slice value, BlockBuilder output)
    {
        Type elementType = arrayType.getElementType();
        int elementSize = vectorElementSize(elementType);
        if (value.length() % elementSize != 0) {
            throw new TrinoException(HUDI_BAD_DATA, "A vector of %s needs a multiple of %s bytes, but found %s bytes".formatted(elementType, elementSize, value.length()));
        }
        int elementCount = value.length() / elementSize;
        ((ArrayBlockBuilder) output).buildEntry(elementBuilder -> {
            for (int element = 0; element < elementCount; element++) {
                writeVectorElement(elementType, value, element * elementSize, elementBuilder);
            }
        });
    }

    private static int vectorElementSize(Type elementType)
    {
        if (REAL.equals(elementType)) {
            return Float.BYTES;
        }
        if (DOUBLE.equals(elementType)) {
            return Double.BYTES;
        }
        if (TINYINT.equals(elementType)) {
            return Byte.BYTES;
        }
        throw new IllegalArgumentException("Not a vector element type: " + elementType);
    }

    private static void writeVectorElement(Type elementType, Slice value, int offset, BlockBuilder elementBuilder)
    {
        if (REAL.equals(elementType)) {
            REAL.writeLong(elementBuilder, floatToRawIntBits(value.getFloat(offset)));
        }
        else if (DOUBLE.equals(elementType)) {
            DOUBLE.writeDouble(elementBuilder, value.getDouble(offset));
        }
        else {
            TINYINT.writeLong(elementBuilder, value.getByte(offset));
        }
    }
}
