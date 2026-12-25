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

import com.google.common.collect.ImmutableList;
import io.airlift.log.Logger;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.airlift.units.Duration;
import io.trino.parquet.predicate.TupleDomainParquetPredicate;
import io.trino.plugin.hudi.util.TupleDomainUtils;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.CharType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarbinaryType;
import io.trino.spi.type.VarcharType;
import org.apache.avro.generic.GenericRecord;
import org.apache.hudi.avro.model.HoodieMetadataColumnStats;
import org.apache.hudi.common.data.HoodieListData;
import org.apache.hudi.common.model.BaseFile;
import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.model.HoodieIndexDefinition;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.HoodieTableVersion;
import org.apache.hudi.common.util.HoodieTimer;
import org.apache.hudi.metadata.ColumnStatsIndexPrefixRawKey;
import org.apache.hudi.metadata.HoodieTableMetadata;
import org.apache.hudi.metadata.HoodieTableMetadataUtil;
import org.apache.hudi.common.util.Lazy;
import org.apache.hudi.metadata.stats.HoodieColumnRangeMetadata;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

import static io.trino.parquet.predicate.PredicateUtils.isStatisticsOverflow;
import static io.trino.plugin.hudi.HudiSessionProperties.getColumnStatsWaitTimeout;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.UuidType.UUID;
import static java.lang.Float.floatToRawIntBits;

public class HudiColumnStatsIndexSupport
        extends HudiBaseIndexSupport
{
    private static final Logger log = Logger.get(HudiColumnStatsIndexSupport.class);
    // file name -> column name -> domain with column stats
    private final CompletableFuture<Optional<Map<String, Map<String, Domain>>>> domainsWithStatsFuture = new CompletableFuture<>();
    private final Lazy<HoodieTableMetadata> lazyTableMetadata;
    protected final TupleDomain<String> regularColumnPredicates;
    private final List<String> regularColumns;
    private final Duration columnStatsWaitTimeout;
    private volatile long futureStartTimeMs;

    public HudiColumnStatsIndexSupport(ConnectorSession session, SchemaTableName schemaTableName, Lazy<HoodieTableMetaClient> lazyMetaClient, Lazy<HoodieTableMetadata> lazyTableMetadata, TupleDomain<String> regularColumnPredicates)
    {
        this(log, session, schemaTableName, lazyMetaClient, lazyTableMetadata, regularColumnPredicates);
    }

    public HudiColumnStatsIndexSupport(Logger log, ConnectorSession session, SchemaTableName schemaTableName, Lazy<HoodieTableMetaClient> lazyMetaClient, Lazy<HoodieTableMetadata> lazyTableMetadata, TupleDomain<String> regularColumnPredicates)
    {
        super(log, schemaTableName, lazyMetaClient);
        this.lazyTableMetadata = lazyTableMetadata;
        this.columnStatsWaitTimeout = getColumnStatsWaitTimeout(session);
        this.regularColumnPredicates = regularColumnPredicates;
        this.regularColumns = regularColumnPredicates.getDomains()
                .map(domains -> new ArrayList<>(domains.keySet()))
                .orElse(new ArrayList<>());
    }

    @Override
    public CompletableFuture<?> startLookup()
    {
        this.futureStartTimeMs = System.currentTimeMillis();
        if (regularColumnPredicates.isAll() || regularColumnPredicates.getDomains().isEmpty()) {
            domainsWithStatsFuture.complete(Optional.empty());
        }
        else {
            // Get filter columns
            List<ColumnStatsIndexPrefixRawKey> rawKeys = regularColumns
                    .stream()
                    .map(ColumnStatsIndexPrefixRawKey::new).toList();

            Map<String, Type> columnTypes = regularColumnPredicates.getDomains().get().entrySet().stream()
                    .collect(Collectors.toMap(Map.Entry::getKey, entry -> entry.getValue().getType()));

            domainsWithStatsFuture.completeAsync(() -> {
                HoodieTimer timer = HoodieTimer.start();
                if (!lazyMetaClient.get().getTableConfig().getMetadataPartitions()
                        .contains(HoodieTableMetadataUtil.PARTITION_NAME_COLUMN_STATS)) {
                    return Optional.empty();
                }
                Set<String> unreliableStatsColumns = getUnreliableStatsColumns(log, schemaTableName,
                        lazyMetaClient.get().getTableConfig().getTableVersion(), columnTypes, HoodieTableMetadataUtil.PARTITION_NAME_COLUMN_STATS);

                Map<String, Map<String, Domain>> domainsWithStats =
                        lazyTableMetadata.get().getRecordsByKeyPrefixes(
                                        HoodieListData.lazy(rawKeys),
                                        HoodieTableMetadataUtil.PARTITION_NAME_COLUMN_STATS, true)
                                .collectAsList()
                                .stream()
                                .filter(f -> f.getData().getColumnStatMetadata().isPresent())
                                .map(f -> f.getData().getColumnStatMetadata().get())
                                // Statistics that can be wrong are left out, so the file has none for the column
                                .filter(stats -> !unreliableStatsColumns.contains(stats.getColumnName()))
                                .collect(Collectors.groupingBy(
                                        HoodieMetadataColumnStats::getFileName,
                                        Collectors.toMap(
                                                HoodieMetadataColumnStats::getColumnName,
                                                // Pre-compute the Domain object for each HoodieMetadataColumnStats
                                                stats -> getDomainFromColumnStats(stats.getColumnName(), columnTypes.get(stats.getColumnName()), stats))));

                log.debug("Column stats lookup took %s ms and identified %d relevant file IDs.", timer.endTimer(), domainsWithStats.size());

                return Optional.of(domainsWithStats);
            });
        }
        return domainsWithStatsFuture;
    }

    @Override
    public boolean shouldSkipFileSlice(FileSlice slice)
    {
        try {
            if (domainsWithStatsFuture.isDone()) {
                Optional<Map<String, Map<String, Domain>>> domainsWithStatsOpt = domainsWithStatsFuture.get();
                return domainsWithStatsOpt
                        .map(domainsWithStats -> shouldSkipFileSlice(slice, domainsWithStats, regularColumnPredicates, regularColumns))
                        .orElse(false);
            }

            long elapsedMs = System.currentTimeMillis() - futureStartTimeMs;
            if (elapsedMs > columnStatsWaitTimeout.toMillis()) {
                // Took too long; skip decision
                return false;
            }

            // If still within the timeout window, wait up to the remaining time
            long remainingMs = Math.max(0, columnStatsWaitTimeout.toMillis() - elapsedMs);
            Optional<Map<String, Map<String, Domain>>> statsOpt =
                    domainsWithStatsFuture.get(remainingMs, TimeUnit.MILLISECONDS);

            return statsOpt
                    .map(stats -> shouldSkipFileSlice(slice, stats, regularColumnPredicates, regularColumns))
                    .orElse(false);
        }
        catch (TimeoutException | InterruptedException | ExecutionException e) {
            return false;
        }
    }

    @Override
    public boolean canApply(TupleDomain<String> tupleDomain)
    {
        boolean isIndexSupported = isIndexSupportAvailable();
        // indexDefinition is only available after table version EIGHT
        // For tables that have versions < EIGHT, column stats index is available as long as partition in metadata is available
        if (!isIndexSupported || lazyMetaClient.get().getTableConfig().getTableVersion().lesserThan(HoodieTableVersion.EIGHT)) {
            log.debug("Column Stats Index partition is not enabled in metadata.");
            return isIndexSupported;
        }

        Map<String, HoodieIndexDefinition> indexDefinitions = getAllIndexDefinitions();
        HoodieIndexDefinition colStatsDefinition = indexDefinitions.get(HoodieTableMetadataUtil.PARTITION_NAME_COLUMN_STATS);
        if (colStatsDefinition == null || colStatsDefinition.getSourceFields() == null || colStatsDefinition.getSourceFields().isEmpty()) {
            log.warn("Column stats index definition is missing or has no source fields defined");
            return false;
        }

        // Optimization applied: Only consider applicable if predicates reference indexed columns
        List<String> sourceFields = colStatsDefinition.getSourceFields();
        boolean applicable = TupleDomainUtils.areSomeFieldsReferenced(tupleDomain, sourceFields);

        if (applicable) {
            log.debug("Column Stats Index is available and applicable (predicates reference indexed columns).");
        }
        else {
            log.debug("Column Stats Index is available, but predicates do not reference any indexed columns.");
        }
        return applicable;
    }

    public boolean isIndexSupportAvailable()
    {
        return lazyMetaClient.get().getTableConfig().getMetadataPartitions()
                .contains(HoodieTableMetadataUtil.PARTITION_NAME_COLUMN_STATS);
    }

    // TODO: Move helper functions below to TupleDomain/DomainUtils
    private static boolean shouldSkipFileSlice(
            FileSlice fileSlice,
            Map<String, Map<String, Domain>> domainsWithStats,
            TupleDomain<String> regularColumnPredicates,
            List<String> regularColumns)
    {
        List<String> filesToLookUp = new ArrayList<>();
        fileSlice.getBaseFile()
                .map(BaseFile::getFileName)
                .ifPresent(filesToLookUp::add);

        if (fileSlice.hasLogFiles()) {
            fileSlice.getLogFiles().forEach(logFile -> filesToLookUp.add(logFile.getFileName()));
        }

        // if any log or base file in the file slice matches the predicate, all files in the file slice needs to be read
        return filesToLookUp.stream().allMatch(fileName -> {
            // If no stats exist for this specific file, we cannot prune it.
            if (!domainsWithStats.containsKey(fileName)) {
                return false;
            }
            Map<String, Domain> fileDomainsWithStats = domainsWithStats.get(fileName);
            return !evaluateStatisticPredicate(regularColumnPredicates, fileDomainsWithStats, regularColumns);
        });
    }

    protected static boolean evaluateStatisticPredicate(
            TupleDomain<String> regularColumnPredicates,
            Map<String, Domain> domainsWithStats,
            List<String> regularColumns)
    {
        if (regularColumnPredicates.isNone() || !regularColumnPredicates.getDomains().isPresent()) {
            return true;
        }
        for (String regularColumn : regularColumns) {
            Domain columnPredicate = regularColumnPredicates.getDomains().get().get(regularColumn);
            Optional<Domain> currentColumnStats = Optional.ofNullable(domainsWithStats.get(regularColumn));
            if (currentColumnStats.isEmpty()) {
                // No stats for column
            }
            else {
                Domain domain = currentColumnStats.get();
                if (columnPredicate.intersect(domain).isNone()) {
                    return false;
                }
            }
        }
        return true;
    }

    /**
     * Returns the given columns of the types writers below table version 10 can have stored wrong statistics for, if the
     * table is below version 10, see {@link HoodieColumnRangeMetadata#hasReliableStatsOfAllTypes}: their statistics are
     * left out.
     */
    static Set<String> getUnreliableStatsColumns(Logger log, SchemaTableName schemaTableName, HoodieTableVersion tableVersion,
            Map<String, Type> columnTypes, String indexName)
    {
        if (HoodieColumnRangeMetadata.hasReliableStatsOfAllTypes(tableVersion)) {
            return Set.of();
        }
        List<String> columns = columnTypes.entrySet().stream()
                .filter(entry -> isTypeWithUnreliableStats(entry.getKey(), entry.getValue()))
                .map(Map.Entry::getKey)
                .sorted()
                .toList();
        if (!columns.isEmpty()) {
            log.warn("Ignoring %s of columns %s of %s: the table is at version %s, whose writers may have stored wrong statistics for REAL, "
                    + "DOUBLE, string and binary columns. Upgrading the table to version 10 rebuilds column_stats and partition_stats and "
                    + "restores data skipping on these columns.",
                    indexName, columns, schemaTableName, tableVersion.versionCode());
        }
        return Set.copyOf(columns);
    }

    /**
     * Whether writers below table version 10 can have stored wrong statistics for the column, of the given type: REAL,
     * DOUBLE, string, binary and UUID columns other than those
     * {@link HoodieColumnRangeMetadata#isMetaColumnWithReliableStats} names.
     */
    static boolean isTypeWithUnreliableStats(String column, Type type)
    {
        return type != null && !HoodieColumnRangeMetadata.isMetaColumnWithReliableStats(column)
                && (type.equals(REAL) || type.equals(DOUBLE) || type instanceof VarcharType || type instanceof CharType
                        || type instanceof VarbinaryType || type.equals(UUID));
    }

    static Domain getDomainFromColumnStats(String colName, Type type, HoodieMetadataColumnStats statistics)
    {
        // A null null count, or no min / max for non-null values, marks a column the file holds no statistics for
        if (statistics == null || statistics.getNullCount() == null || statistics.getValueCount() == null
                || HoodieColumnRangeMetadata.hasUnknownValues(statistics)) {
            return Domain.all(type);
        }
        boolean hasNullValue = statistics.getNullCount() != 0L;
        boolean hasNonNullValue = statistics.getValueCount() - statistics.getNullCount() > 0;
        if (!hasNonNullValue || statistics.getMaxValue() == null || statistics.getMinValue() == null) {
            return Domain.create(ValueSet.all(type), hasNullValue);
        }
        if (!(statistics.getMinValue() instanceof GenericRecord) ||
                !(statistics.getMaxValue() instanceof GenericRecord)) {
            return Domain.all(type);
        }
        return getDomainFromColumnStats(colName, type, ((GenericRecord) statistics.getMinValue()).get(0),
                ((GenericRecord) statistics.getMaxValue()).get(0), hasNullValue);
    }

    /**
     * Get a domain for the ranges defined by each pair of elements from {@code minimums} and {@code maximums}.
     * Both arrays must have the same length.
     */
    private static Domain getDomainFromColumnStats(String colName, Type type, Object minimum, Object maximum, boolean hasNullValue)
    {
        try {
            if (type.equals(BOOLEAN)) {
                boolean hasTrueValue = (boolean) minimum || (boolean) maximum;
                boolean hasFalseValue = !(boolean) minimum || !(boolean) maximum;
                if (hasTrueValue && hasFalseValue) {
                    return Domain.all(type);
                }
                if (hasTrueValue) {
                    return Domain.create(ValueSet.of(type, true), hasNullValue);
                }
                if (hasFalseValue) {
                    return Domain.create(ValueSet.of(type, false), hasNullValue);
                }
                // No other case, since all null case is handled earlier.
            }

            if ((type.equals(BIGINT) || type.equals(TINYINT) || type.equals(SMALLINT)
                    || type.equals(INTEGER) || type.equals(DATE))) {
                long minValue = TupleDomainParquetPredicate.asLong(minimum);
                long maxValue = TupleDomainParquetPredicate.asLong(maximum);
                if (isStatisticsOverflow(type, minValue, maxValue)) {
                    return Domain.create(ValueSet.all(type), hasNullValue);
                }
                return ofMinMax(type, minValue, maxValue, hasNullValue);
            }

            if (type.equals(REAL)) {
                Float minValue = (Float) minimum;
                Float maxValue = (Float) maximum;
                if (minValue.isNaN() || maxValue.isNaN()) {
                    return Domain.create(ValueSet.all(type), hasNullValue);
                }
                return ofMinMax(type, (long) floatToRawIntBits(minValue), (long) floatToRawIntBits(maxValue), hasNullValue);
            }

            if (type.equals(DOUBLE)) {
                Double minValue = (Double) minimum;
                Double maxValue = (Double) maximum;
                if (minValue.isNaN() || maxValue.isNaN()) {
                    return Domain.create(ValueSet.all(type), hasNullValue);
                }
                return ofMinMax(type, minValue, maxValue, hasNullValue);
            }

            if (type.equals(VarcharType.VARCHAR)) {
                Slice min = Slices.utf8Slice((String) minimum);
                Slice max = Slices.utf8Slice((String) maximum);
                return ofMinMax(type, min, max, hasNullValue);
            }
            return Domain.create(ValueSet.all(type), hasNullValue);
        }
        catch (Exception e) {
            log.warn("failed to create Domain for column: %s which type is: %s", colName, type.toString());
            return Domain.create(ValueSet.all(type), hasNullValue);
        }
    }

    private static Domain ofMinMax(Type type, Object min, Object max, boolean hasNullValue)
    {
        Range range = Range.range(type, min, true, max, true);
        ValueSet vs = ValueSet.ofRanges(ImmutableList.of(range));
        return Domain.create(vs, hasNullValue);
    }
}
