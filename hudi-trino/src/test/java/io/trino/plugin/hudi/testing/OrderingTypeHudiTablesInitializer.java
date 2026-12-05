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
package io.trino.plugin.hudi.testing;

import com.google.common.collect.ImmutableList;
import io.trino.metastore.Column;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.hudi.client.HoodieJavaWriteClient;
import org.apache.hudi.client.WriteStatus;
import org.apache.hudi.common.config.RecordMergeMode;
import org.apache.hudi.common.model.HoodieAvroPayload;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.config.HoodieIndexConfig;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.index.HoodieIndex;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static io.trino.metastore.HiveType.HIVE_LONG;
import static io.trino.metastore.HiveType.HIVE_STRING;

/**
 * A non-partitioned Merge-On-Read table in {@link RecordMergeMode#EVENT_TIME_ORDERING} whose ordering field
 * {@code ts} is a string, with log blocks that carry record positions. The ordering values are chosen so that string
 * order and numeric order disagree: {@code "10" < "9"}. A merge that compares the base row and its log record by
 * anything but the field's own type keeps the other row.
 * <p>
 * The base commit holds {@code k1} with {@code ts} 9 and {@code k2} with {@code ts} 10, {@code k3} untouched; the
 * log commit swaps them, so exactly one of {@code k1} and {@code k2} keeps its base row.
 */
public class OrderingTypeHudiTablesInitializer
        extends AbstractMergerHudiTablesInitializer
{
    public OrderingTypeHudiTablesInitializer(String tableName)
    {
        super(tableName);
    }

    @Override
    protected List<Column> dataColumns()
    {
        return ImmutableList.of(
                new Column(RECORD_KEY_FIELD, HIVE_STRING, Optional.empty(), Map.of()),
                new Column("name", HIVE_STRING, Optional.empty(), Map.of()),
                new Column("value", HIVE_LONG, Optional.empty(), Map.of()),
                new Column(ORDERING_FIELD, HIVE_STRING, Optional.empty(), Map.of()));
    }

    @Override
    protected Schema avroSchema()
    {
        List<Schema.Field> fields = ImmutableList.of(
                new Schema.Field(RECORD_KEY_FIELD, Schema.create(Schema.Type.STRING)),
                new Schema.Field("name", Schema.create(Schema.Type.STRING)),
                new Schema.Field("value", Schema.create(Schema.Type.LONG)),
                new Schema.Field(ORDERING_FIELD, Schema.create(Schema.Type.STRING)));
        return Schema.createRecord("ordering_type_mor", null, null, false, new ArrayList<>(fields));
    }

    @Override
    protected void configureTableConfig(HoodieTableMetaClient.TableBuilder tableBuilder)
    {
        tableBuilder.setRecordMergeMode(RecordMergeMode.EVENT_TIME_ORDERING);
    }

    @Override
    protected void configureWriteConfig(HoodieWriteConfig.Builder writeConfigBuilder)
    {
        writeConfigBuilder
                .withRecordMergeMode(RecordMergeMode.EVENT_TIME_ORDERING)
                .withIndexConfig(HoodieIndexConfig.newBuilder().withIndexType(HoodieIndex.IndexType.SIMPLE).build())
                .withWriteRecordPositionsEnabled(true);
    }

    @Override
    protected void writeInitialCommits(HoodieJavaWriteClient<HoodieAvroPayload> client)
    {
        Schema schema = avroSchema();
        String baseCommit = client.startCommit();
        List<WriteStatus> baseStatuses = client.bulkInsert(new ArrayList<>(List.of(
                record(schema, "k1", "k1_base", 10, "9"),
                record(schema, "k2", "k2_base", 20, "10"),
                record(schema, "k3", "k3_base", 30, "9"))), baseCommit);
        client.commit(baseCommit, baseStatuses);

        String updateCommit = client.startCommit();
        List<WriteStatus> updateStatuses = client.upsert(new ArrayList<>(List.of(
                record(schema, "k1", "k1_updated", 11, "10"),
                record(schema, "k2", "k2_updated", 22, "9"))), updateCommit);
        client.commit(updateCommit, updateStatuses);
    }

    private HoodieRecord<HoodieAvroPayload> record(Schema schema, String key, String name, long value, String ts)
    {
        GenericRecord record = new GenericData.Record(schema);
        record.put(RECORD_KEY_FIELD, key);
        record.put("name", name);
        record.put("value", value);
        record.put(ORDERING_FIELD, ts);
        return avroRecord(record, key);
    }
}
