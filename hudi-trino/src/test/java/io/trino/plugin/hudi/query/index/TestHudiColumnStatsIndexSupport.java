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

import io.airlift.log.Logger;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.CharType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Type;
import org.apache.hudi.avro.model.HoodieMetadataColumnStats;
import org.apache.hudi.avro.model.StringWrapper;
import org.apache.hudi.common.table.HoodieTableVersion;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.Map;
import java.util.stream.Stream;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.UuidType.UUID;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.assertj.core.api.Assertions.assertThat;

class TestHudiColumnStatsIndexSupport
{
    private static final Logger LOG = Logger.get(TestHudiColumnStatsIndexSupport.class);
    private static final Domain ALICE_TO_BOB = Domain.create(ValueSet.ofRanges(Range.range(VARCHAR, utf8Slice("alice"), true, utf8Slice("bob"), true)), false);

    @ParameterizedTest
    @MethodSource("columnStatsAndDomains")
    void testDomainFromColumnStats(String min, String max, Long nullCount, long valueCount, Domain expected)
    {
        HoodieMetadataColumnStats statistics = HoodieMetadataColumnStats.newBuilder()
                .setFileName("f.parquet")
                .setColumnName("s")
                .setMinValue(min == null ? null : StringWrapper.newBuilder().setValue(min).build())
                .setMaxValue(max == null ? null : StringWrapper.newBuilder().setValue(max).build())
                .setNullCount(nullCount)
                .setValueCount(valueCount)
                .setIsDeleted(false)
                .build();
        assertThat(HudiColumnStatsIndexSupport.getDomainFromColumnStats("s", VARCHAR, statistics)).isEqualTo(expected);
    }

    private static Stream<Arguments> columnStatsAndDomains()
    {
        return Stream.of(
                // A null null count marks a column the file holds no statistics for, for ex Parquet writes none for a
                // string chunk whose min and max reach 4 KB together
                Arguments.of(null, null, null, 2L, Domain.all(VARCHAR)),
                // Every value null: no bounds, the domain keeps every value
                Arguments.of(null, null, 2L, 2L, Domain.create(ValueSet.all(VARCHAR), true)),
                // No bounds for non-null values, for ex for a type without a column order: the values are unknown,
                // whatever the null count says
                Arguments.of(null, null, 0L, 2L, Domain.all(VARCHAR)),
                Arguments.of(null, null, 1L, 2L, Domain.all(VARCHAR)),
                Arguments.of("alice", "bob", 0L, 2L, ALICE_TO_BOB),
                Arguments.of("alice", "bob", 1L, 3L, ALICE_TO_BOB.union(Domain.onlyNull(VARCHAR))));
    }

    @Test
    void testUnreliableStatsColumnsByTableVersion()
    {
        // Writers below table version 10 can have stored wrong statistics for REAL, DOUBLE, string and binary columns,
        // while the meta columns hold commit times, record keys and partition paths
        Map<String, Type> columnTypes = Map.of("r", REAL, "d", DOUBLE, "s", VARCHAR, "c", CharType.createCharType(3), "b", VARBINARY,
                "u", UUID, "i", INTEGER, "dt", DATE, "dec", DecimalType.createDecimalType(10, 2), "_hoodie_record_key", VARCHAR);
        SchemaTableName table = new SchemaTableName("db", "t");
        assertThat(HudiColumnStatsIndexSupport.getUnreliableStatsColumns(LOG, table, HoodieTableVersion.NINE, columnTypes, "column_stats"))
                .containsExactlyInAnyOrder("r", "d", "s", "c", "b", "u");
        assertThat(HudiColumnStatsIndexSupport.getUnreliableStatsColumns(LOG, table, HoodieTableVersion.TEN, columnTypes, "column_stats")).isEmpty();
    }
}
