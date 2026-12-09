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
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.engine.HoodieEngineContext;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.exception.HoodieMetadataException;
import org.apache.hudi.metadata.HoodieBackedTableMetadata;
import org.apache.hudi.metadata.stats.HoodieColumnRangeMetadata;
import org.apache.hudi.metadata.stats.ValueMetadata;
import org.apache.hudi.storage.HoodieStorage;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Reads metadata efficiently from a Hudi metadata table.
 */
public class TableMetadataReader
        extends HoodieBackedTableMetadata
{
    TableMetadataReader(HoodieEngineContext engineContext, HoodieStorage storage,
                               HoodieMetadataConfig metadataConfig, String datasetBasePath, boolean reuse)
    {
        super(engineContext, storage, metadataConfig, datasetBasePath, reuse);
    }

    /**
     * Retrieves column statistics for the specified partition and file names.
     *
     * @param partitionNameFileNameList a list of partition and file name pairs for which column statistics are retrieved
     * @param columnNames a list of column names for which statistics are needed
     * @return a map from column name to their corresponding {@link HoodieColumnRangeMetadata}
     * @throws HoodieMetadataException if an error occurs while fetching the column statistics
     */
    Map<String, HoodieColumnRangeMetadata> getColumnRanges(List<Pair<String, String>> partitionNameFileNameList, List<String> columnNames)
            throws HoodieMetadataException
    {
        Map<Pair<String, String>, List<HoodieMetadataColumnStats>> columnStatsMap = getColumnStats(partitionNameFileNameList, columnNames);
        return columnStatsMap.values().stream()
                .flatMap(Collection::stream)
                .collect(Collectors.groupingBy(HoodieMetadataColumnStats::getColumnName, Collectors.toList()))
                .entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, e -> getColumnRange(e.getKey(), e.getValue())));
    }

    /**
     * Sums the counts and sizes of a column over the column stats of its files. The null count is
     * {@link HoodieColumnRangeMetadata#UNKNOWN_NULL_COUNT} if a file holds no statistics for the column.
     */
    static HoodieColumnRangeMetadata getColumnRange(String columnName, List<HoodieMetadataColumnStats> columnStats)
    {
        long valueCount = 0L;
        long nullCount = 0L;
        boolean nullCountKnown = true;
        long totalSize = 0L;
        long totalUncompressedSize = 0L;
        for (HoodieMetadataColumnStats stats : columnStats) {
            valueCount += stats.getValueCount();
            // A null null count marks a column the file holds no statistics for
            if (stats.getNullCount() == null) {
                nullCountKnown = false;
            }
            else {
                nullCount += stats.getNullCount();
            }
            totalSize += stats.getTotalSize();
            totalUncompressedSize += stats.getTotalUncompressedSize();
        }
        return HoodieColumnRangeMetadata.create(
                "", columnName, null, null, nullCountKnown ? nullCount : HoodieColumnRangeMetadata.UNKNOWN_NULL_COUNT, valueCount, totalSize, totalUncompressedSize, ValueMetadata.NULL_METADATA);
    }
}
