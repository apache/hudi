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

import io.trino.plugin.hudi.HudiUtil;
import io.trino.plugin.hudi.util.HudiAvroSerializer;
import org.apache.avro.Schema;
import org.apache.avro.generic.IndexedRecord;
import org.apache.hudi.common.avro.AvroRecordContext;
import org.apache.hudi.common.avro.HoodieAvroUtils;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.util.ConfigUtils;
import org.apache.hudi.common.util.OrderingValues;

import java.util.List;

/**
 * Record context of the Trino connector.
 * <p>
 * A record built from a Trino page carries the objects {@code Type.getObjectValue} produces ({@code SqlDecimal},
 * {@code SqlDate}, {@code SqlTimestamp}, {@code String}), while hudi-common reads the ordering field of a record as
 * an Avro value ({@code GenericFixed}, {@code Integer} days, {@code Long} micros, {@code Utf8}). The ordering values
 * this context returns go through the same Avro normalization as the ones read from an Avro log block, so both sides
 * of a merge compare the same types.
 */
public class HudiTrinoAvroRecordContext
        extends AvroRecordContext
{
    private final boolean consistentLogicalTimestampEnabled;

    public HudiTrinoAvroRecordContext(HoodieTableConfig tableConfig, String payloadClass, TypedProperties props)
    {
        super(tableConfig, payloadClass, props);
        this.consistentLogicalTimestampEnabled = ConfigUtils.shouldKeepConsistentLogicalTimestamp(props);
    }

    public HudiTrinoAvroRecordContext()
    {
        super();
        this.consistentLogicalTimestampEnabled = false;
    }

    @Override
    public Comparable getOrderingValue(IndexedRecord record, HoodieSchema schema, List<String> orderingFieldNames)
    {
        return OrderingValues.create(orderingFieldNames, field -> orderingValue(record, schema, field));
    }

    @Override
    public Comparable getOrderingValue(IndexedRecord record, HoodieSchema schema, String[] orderingFieldNames)
    {
        return orderingFieldNames == null
                ? OrderingValues.getDefault()
                : OrderingValues.create(orderingFieldNames, field -> orderingValue(record, schema, field));
    }

    private Comparable orderingValue(IndexedRecord record, HoodieSchema schema, String fieldName)
    {
        // A field name may be a nested path, which hudi-common resolves through records only. A record read from a
        // Trino page holds a row as the List that RowType.getObjectValue returns, in the field order of the row type
        // the connector typed the column with, so the walk below reads it by position the way it reads an Avro record.
        String[] parts = fieldName.split("\\.");
        Schema currentSchema = record.getSchema();
        Object current = record;
        for (int i = 0; i < parts.length; i++) {
            Schema.Field field = current == null ? null : HudiUtil.findFieldInSchema(parts[i], currentSchema).orElse(null);
            if (field == null) {
                // A field the record does not carry, or a null on the way to it, is the default ordering value
                return OrderingValues.getDefault();
            }

            if (HudiUtil.isNullOnly(field.schema())) {
                // A field that can only hold null is left out of the row type of a column, so a row does not carry it
                // and its position among the typed fields would land on the field that follows it. A record read from
                // an Avro log block reads it as null, which is the default ordering value on both sides.
                return OrderingValues.getDefault();
            }
            Object value = fieldValue(current, currentSchema, field.pos());
            Schema fieldSchema = field.schema();
            if (i == parts.length - 1) {
                if (value == null) {
                    return OrderingValues.getDefault();
                }
                return ensureComparability(HoodieAvroUtils.convertValueForSpecificDataTypes(
                        fieldSchema,
                        HudiAvroSerializer.toAvroValue(fieldSchema, value),
                        consistentLogicalTimestampEnabled));
            }
            Schema nextSchema = HoodieAvroUtils.getNonNullTypeFromUnion(fieldSchema);
            if (nextSchema.getType() != Schema.Type.RECORD) {
                // A path through a map or an array does not resolve to a single value, as in hudi-common
                return OrderingValues.getDefault();
            }
            current = value;
            currentSchema = nextSchema;
        }
        return OrderingValues.getDefault();
    }

    private static Object fieldValue(Object node, Schema nodeSchema, int position)
    {
        if (node instanceof IndexedRecord record) {
            return record.get(position);
        }
        if (node instanceof List<?> row) {
            // The row type of a column leaves out the fields that can only hold null (HudiUtil.withoutNullOnlyFields),
            // so a row holds the typed fields only and the Avro position of a field is its position among them.
            int typedPosition = 0;
            List<Schema.Field> fields = nodeSchema.getFields();
            for (int i = 0; i < position && i < fields.size(); i++) {
                if (!HudiUtil.isNullOnly(fields.get(i).schema())) {
                    typedPosition++;
                }
            }
            return typedPosition < row.size() ? row.get(typedPosition) : null;
        }
        return null;
    }
}
