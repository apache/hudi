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
package io.trino.plugin.hudi;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.trino.spi.predicate.TupleDomain;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.util.Lazy;
import org.junit.jupiter.api.Test;

import java.util.Optional;
import java.util.OptionalLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestHudiTableHandle
{
    // A long field with a string default: invalid, but HoodieLogBlock.getSchemaFromHeader accepts it by parsing without
    // default validation, and TableSchemaResolver falls back to a log block header when commit metadata has no schema
    private static final String LEGACY_SCHEMA = """
            {"type": "record", "name": "rec", "fields": [
                {"name": "id", "type": "string"},
                {"name": "note", "type": "long", "default": "0"}]}
            """;

    @Test
    public void testTableSchemaWithInvalidDefaultRoundTrips()
    {
        assertThatThrownBy(() -> HoodieSchema.parse(LEGACY_SCHEMA)).hasMessageContaining("note");
        HoodieSchema schema = HoodieSchema.parse(LEGACY_SCHEMA, false);

        HudiTableHandle coordinatorHandle = new HudiTableHandle(
                Optional.empty(),
                Optional.empty(),
                "test_schema",
                "test_table",
                "/test/path",
                HoodieTableType.MERGE_ON_READ,
                ImmutableList.of(),
                Lazy.eagerly(ImmutableList.of()),
                ImmutableSet.of(),
                TupleDomain.all(),
                TupleDomain.all(),
                OptionalLong.empty(),
                Optional.of(Lazy.eagerly(schema)),
                () -> "101");

        // What a worker builds from the serialized handle
        HudiTableHandle workerHandle = new HudiTableHandle(
                coordinatorHandle.getSchemaName(),
                coordinatorHandle.getTableName(),
                coordinatorHandle.getBasePath(),
                coordinatorHandle.getTableType(),
                coordinatorHandle.getPartitionColumns(),
                coordinatorHandle.getMergeRequiredColumns(),
                coordinatorHandle.getPartitionPredicates(),
                coordinatorHandle.getRegularPredicates(),
                coordinatorHandle.getLimit(),
                coordinatorHandle.getTableSchemaStr(),
                coordinatorHandle.getLatestCommitTime());

        assertThat(workerHandle.getTableSchema()).isEqualTo(schema);
    }
}
