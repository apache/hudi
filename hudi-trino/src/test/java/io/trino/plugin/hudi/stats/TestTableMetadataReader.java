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
package io.trino.plugin.hudi.stats;

import org.apache.hudi.avro.model.HoodieMetadataColumnStats;
import org.apache.hudi.metadata.stats.HoodieColumnRangeMetadata;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class TestTableMetadataReader
{
    @Test
    void testColumnRangeWithFileWithoutStatistics()
    {
        // A null null count marks a column the file holds no statistics for, for ex Parquet writes none for a
        // string chunk whose min and max reach 4 KB together
        HoodieColumnRangeMetadata range = TableMetadataReader.getColumnRange("s", List.of(
                columnStats("f1.parquet", 1L, 3L),
                columnStats("f2.parquet", null, 2L)));
        assertThat(range.getColumnName()).isEqualTo("s");
        assertThat(range.getNullCount()).isEqualTo(HoodieColumnRangeMetadata.UNKNOWN_NULL_COUNT);
        assertThat(range.getValueCount()).isEqualTo(5L);
        assertThat(range.getTotalSize()).isEqualTo(20L);
        assertThat(range.getTotalUncompressedSize()).isEqualTo(40L);

        HoodieColumnRangeMetadata bounded = TableMetadataReader.getColumnRange("s", List.of(
                columnStats("f1.parquet", 1L, 3L),
                columnStats("f2.parquet", 0L, 2L)));
        assertThat(bounded.getNullCount()).isEqualTo(1L);
        assertThat(bounded.getValueCount()).isEqualTo(5L);
    }

    private static HoodieMetadataColumnStats columnStats(String fileName, Long nullCount, long valueCount)
    {
        return HoodieMetadataColumnStats.newBuilder()
                .setFileName(fileName)
                .setColumnName("s")
                .setNullCount(nullCount)
                .setValueCount(valueCount)
                .setTotalSize(10L)
                .setTotalUncompressedSize(20L)
                .setIsDeleted(false)
                .build();
    }
}
