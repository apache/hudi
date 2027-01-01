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
import io.airlift.units.Duration;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.predicate.TupleDomain;
import org.apache.hudi.common.data.HoodieListData;
import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.model.HoodieIndexDefinition;
import org.apache.hudi.common.model.HoodieRecordGlobalLocation;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.util.HoodieDataUtils;
import org.apache.hudi.common.util.HoodieTimer;
import org.apache.hudi.metadata.HoodieTableMetadata;
import org.apache.hudi.metadata.HoodieTableMetadataUtil;
import org.apache.hudi.common.util.Lazy;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

import static io.trino.plugin.hudi.HudiSessionProperties.getSecondaryIndexWaitTimeout;
import static io.trino.plugin.hudi.query.index.HudiRecordLevelIndexSupport.KeyKind.SECONDARY_KEY;
import static io.trino.plugin.hudi.query.index.HudiRecordLevelIndexSupport.canLookUpKeys;
import static io.trino.plugin.hudi.query.index.HudiRecordLevelIndexSupport.constructRecordKeys;
import static io.trino.plugin.hudi.query.index.HudiRecordLevelIndexSupport.extractPredicatesForColumns;
import static java.util.concurrent.TimeUnit.MILLISECONDS;

public class HudiSecondaryIndexSupport
        extends HudiBaseIndexSupport
{
    private static final Logger log = Logger.get(HudiSecondaryIndexSupport.class);
    private final CompletableFuture<Optional<Set<String>>> relevantFileIdsFuture;
    private final Duration secondaryIndexWaitTimeout;
    private final long futureStartTimeMs;

    public HudiSecondaryIndexSupport(ConnectorSession session, SchemaTableName schemaTableName, Lazy<HoodieTableMetaClient> lazyMetaClient, Lazy<HoodieTableMetadata> lazyTableMetadata, TupleDomain<String> regularColumnPredicates)
    {
        super(log, schemaTableName, lazyMetaClient);
        this.secondaryIndexWaitTimeout = getSecondaryIndexWaitTimeout(session);
        this.relevantFileIdsFuture = CompletableFuture.supplyAsync(() -> {
            HoodieTimer timer = HoodieTimer.start();
            if (regularColumnPredicates.isAll() || lazyMetaClient.get().getIndexMetadata().isEmpty()) {
                log.debug("Predicates cover all data, skipping secondary index lookup.");
                return Optional.empty();
            }

            Optional<Map.Entry<String, HoodieIndexDefinition>> firstApplicableIndex = findFirstUsableSecondaryIndex(getAllIndexDefinitions(), regularColumnPredicates);
            if (firstApplicableIndex.isEmpty()) {
                log.debug("Took %s ms but no secondary index definition found that the query's predicates can be looked up in for table %s",
                        timer.endTimer(), schemaTableName);
                return Optional.empty();
            }

            Map.Entry<String, HoodieIndexDefinition> applicableIndexEntry = firstApplicableIndex.get();
            String indexName = applicableIndexEntry.getKey();
            // `indexedColumns` should only contain one element as secondary indices only support one column
            List<String> indexedColumns = applicableIndexEntry.getValue().getSourceFields();
            log.debug(String.format("Using secondary index '%s' on columns %s for pruning.", indexName, indexedColumns));
            TupleDomain<String> indexPredicates = extractPredicatesForColumns(regularColumnPredicates, indexedColumns);

            List<String> secondaryKeys = constructRecordKeys(indexPredicates, indexedColumns, SECONDARY_KEY);
            if (secondaryKeys.isEmpty()) {
                log.warn("Took %s ms, but could not construct secondary keys for index '%s' from predicates. Skipping pruning for table %s",
                        timer.endTimer(), indexName, schemaTableName);
                return Optional.empty();
            }
            log.debug(String.format("Constructed %d secondary keys for index lookup.", secondaryKeys.size()));

            // Perform index lookup in metadataTable
            // TODO: document here what this map is keyed by
            Map<String, HoodieRecordGlobalLocation> recordKeyLocationsMap = HoodieDataUtils.dedupeAndCollectAsMap(lazyTableMetadata.get().readSecondaryIndexLocationsWithKeys(HoodieListData.eager(secondaryKeys), indexName));
            if (recordKeyLocationsMap.isEmpty()) {
                log.debug("Took %s ms, but secondary index lookup returned no locations for the given keys for table %s", timer.endTimer(), schemaTableName);
                // Return all original fileSlices
                return Optional.empty();
            }

            // Collect fileIds for pruning
            Set<String> relevantFileIds = recordKeyLocationsMap.values().stream()
                    .map(HoodieRecordGlobalLocation::getFileId)
                    .collect(Collectors.toSet());
            log.debug(String.format("Secondary index lookup identified %d relevant file IDs.", relevantFileIds.size()));

            return Optional.of(relevantFileIds);
        });

        this.futureStartTimeMs = System.currentTimeMillis();
    }

    @Override
    public boolean shouldSkipFileSlice(FileSlice slice)
    {
        try {
            if (relevantFileIdsFuture.isDone()) {
                Optional<Set<String>> relevantFileIds = relevantFileIdsFuture.get();
                return relevantFileIds.map(fileIds -> !fileIds.contains(slice.getFileId())).orElse(false);
            }

            long elapsedMs = System.currentTimeMillis() - futureStartTimeMs;
            if (elapsedMs > secondaryIndexWaitTimeout.toMillis()) {
                // Took too long; skip decision
                return false;
            }

            long remainingMs = Math.max(0, secondaryIndexWaitTimeout.toMillis() - elapsedMs);
            Optional<Set<String>> relevantFileIds = relevantFileIdsFuture.get(remainingMs, MILLISECONDS);
            return relevantFileIds.map(fileIds -> !fileIds.contains(slice.getFileId())).orElse(false);
        }
        catch (TimeoutException | InterruptedException | ExecutionException e) {
            return false;
        }
    }

    /**
     * Whether a secondary index can be used for the predicates: the table has one whose source field the predicates
     * can be looked up by, see {@link #findFirstUsableSecondaryIndex}.
     *
     * @param tupleDomain the domain representing the constraints on the columns
     * @return {@code true} if at least one secondary index can be used based on the given tuple domain; otherwise,
     * {@code false}
     */
    @Override
    public boolean canApply(TupleDomain<String> tupleDomain)
    {
        Map<String, HoodieIndexDefinition> allDefinitions = getAllIndexDefinitions();
        if (allDefinitions.keySet().stream().noneMatch(HudiSecondaryIndexSupport::isSecondaryIndex)) {
            log.debug("Secondary Index partition is not enabled in metadata.");
            return false;
        }

        Optional<Map.Entry<String, HoodieIndexDefinition>> usableIndex = findFirstUsableSecondaryIndex(allDefinitions, tupleDomain);
        if (usableIndex.isEmpty()) {
            log.debug("Although secondary indexes exist, none match the required fields, predicate types (IN/EQUAL) and key types for the query.");
            return false;
        }
        log.debug("Secondary index '%s' on fields '%s' is usable for the query.", usableIndex.get().getValue().getIndexName(), usableIndex.get().getValue().getSourceFields());
        return true;
    }

    /**
     * The first secondary index among {@code indexDefinitions}, keyed by metadata partition name, that the predicates
     * can be looked up in: its source fields are all referenced with IN or EQUAL predicates, on values that give the
     * key text the writer stored (see {@link HudiRecordLevelIndexSupport#canLookUpKeys}). {@link #canApply} and the
     * lookup both choose with this, so the lookup never lands on an index {@code canApply} did not approve.
     */
    static Optional<Map.Entry<String, HoodieIndexDefinition>> findFirstUsableSecondaryIndex(Map<String, HoodieIndexDefinition> indexDefinitions, TupleDomain<String> tupleDomain)
    {
        return indexDefinitions.entrySet().stream()
                .filter(entry -> isSecondaryIndex(entry.getKey()))
                .filter(entry -> canLookUpKeys(tupleDomain, entry.getValue().getSourceFields(), SECONDARY_KEY))
                .findFirst();
    }

    private static boolean isSecondaryIndex(String metadataPartitionName)
    {
        return metadataPartitionName.contains(HoodieTableMetadataUtil.PARTITION_NAME_SECONDARY_INDEX);
    }
}
