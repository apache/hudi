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

import io.trino.spi.predicate.Domain;
import org.apache.hudi.avro.model.HoodieMetadataColumnStats;
import org.junit.jupiter.api.Test;

import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.assertj.core.api.Assertions.assertThat;

class TestHudiColumnStatsIndexSupport
{
    @Test
    void testDomainOfColumnWithoutStatistics()
    {
        // A null null count marks a column the file holds no statistics for, for ex Parquet writes none for a
        // string chunk whose min and max reach 4 KB together
        HoodieMetadataColumnStats statistics = HoodieMetadataColumnStats.newBuilder()
                .setFileName("f.parquet")
                .setColumnName("s")
                .setValueCount(2L)
                .setIsDeleted(false)
                .build();
        assertThat(HudiColumnStatsIndexSupport.getDomainFromColumnStats("s", VARCHAR, statistics)).isEqualTo(Domain.all(VARCHAR));
    }
}
