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
package io.trino.plugin.hudi.query.index;

import com.google.common.collect.ImmutableMap;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import org.apache.hudi.common.model.HoodieIndexDefinition;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.plugin.hudi.query.index.HudiSecondaryIndexSupport.findFirstUsableSecondaryIndex;
import static io.trino.spi.predicate.Domain.singleValue;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MICROS;
import static io.trino.spi.type.UuidType.UUID;
import static io.trino.spi.type.UuidType.javaUuidToTrinoUuid;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.apache.hudi.metadata.HoodieTableMetadataUtil.PARTITION_NAME_COLUMN_STATS;
import static org.apache.hudi.metadata.HoodieTableMetadataUtil.PARTITION_NAME_SECONDARY_INDEX;
import static org.apache.hudi.metadata.HoodieTableMetadataUtil.PARTITION_NAME_SECONDARY_INDEX_PREFIX;
import static org.assertj.core.api.Assertions.assertThat;

final class TestHudiSecondaryIndexSupport
{
    private static final String TS_INDEX = PARTITION_NAME_SECONDARY_INDEX_PREFIX + "ts";
    private static final String UUID_INDEX = PARTITION_NAME_SECONDARY_INDEX_PREFIX + "id";
    private static final String NAME_INDEX = PARTITION_NAME_SECONDARY_INDEX_PREFIX + "name";

    // Ordered, so the indexes on the types without key text come first and would be picked if they were not skipped
    private static final Map<String, HoodieIndexDefinition> INDEX_DEFINITIONS = ImmutableMap.of(
            PARTITION_NAME_COLUMN_STATS, definition(PARTITION_NAME_COLUMN_STATS, PARTITION_NAME_COLUMN_STATS, "name"),
            TS_INDEX, definition(TS_INDEX, PARTITION_NAME_SECONDARY_INDEX, "ts"),
            UUID_INDEX, definition(UUID_INDEX, PARTITION_NAME_SECONDARY_INDEX, "id"),
            NAME_INDEX, definition(NAME_INDEX, PARTITION_NAME_SECONDARY_INDEX, "name"));

    private static final Domain TIMESTAMP_EQUALS = singleValue(TIMESTAMP_MICROS, 1_000_000L);
    private static final Domain UUID_EQUALS = singleValue(UUID, javaUuidToTrinoUuid(new java.util.UUID(1, 2)));
    private static final Domain NAME_EQUALS = singleValue(VARCHAR, utf8Slice("alice"));

    @Test
    void testIndexOnATypeWithoutKeyTextIsNotUsable()
    {
        // A timestamp or uuid value does not give the secondary key the writer stored: no index, so that canApply
        // turns the strategy down and the next one prunes
        assertThat(usableIndex(Map.of("ts", TIMESTAMP_EQUALS))).isNull();
        assertThat(usableIndex(Map.of("id", UUID_EQUALS))).isNull();
        assertThat(usableIndex(Map.of("ts", TIMESTAMP_EQUALS, "id", UUID_EQUALS))).isNull();
    }

    @Test
    void testFallsThroughToAnIndexThatCanBeLookedUp()
    {
        assertThat(usableIndex(Map.of("name", NAME_EQUALS))).isEqualTo(NAME_INDEX);
        // The indexes on ts and id are referenced too, and come first, but only the one on name can be looked up
        assertThat(usableIndex(Map.of("ts", TIMESTAMP_EQUALS, "id", UUID_EQUALS, "name", NAME_EQUALS))).isEqualTo(NAME_INDEX);
    }

    @Test
    void testIndexNeedsAnInOrEqualPredicateOnItsSourceField()
    {
        Domain range = Domain.create(ValueSet.ofRanges(Range.greaterThan(VARCHAR, utf8Slice("alice"))), false);
        assertThat(usableIndex(Map.of("name", range))).isNull();
        // A predicate on a column without a secondary index, even one the column stats index covers
        assertThat(usableIndex(Map.of("price", singleValue(BIGINT, 5L)))).isNull();
        assertThat(findFirstUsableSecondaryIndex(INDEX_DEFINITIONS, TupleDomain.all())).isEmpty();
        assertThat(findFirstUsableSecondaryIndex(Map.of(), TupleDomain.withColumnDomains(Map.of("name", NAME_EQUALS)))).isEmpty();
    }

    /** The metadata partition name of the index the lookup would use, or null when there is none. */
    private static String usableIndex(Map<String, Domain> domains)
    {
        return findFirstUsableSecondaryIndex(INDEX_DEFINITIONS, TupleDomain.withColumnDomains(domains))
                .map(Map.Entry::getKey)
                .orElse(null);
    }

    private static HoodieIndexDefinition definition(String indexName, String indexType, String sourceField)
    {
        return HoodieIndexDefinition.newBuilder()
                .withIndexName(indexName)
                .withIndexType(indexType)
                .withSourceFields(List.of(sourceField))
                .build();
    }
}
