/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hudi.source.stats;

import org.apache.hudi.avro.model.HoodieMetadataRecord;
import org.apache.hudi.client.common.HoodieFlinkEngineContext;
import org.apache.hudi.common.data.HoodieData;
import org.apache.hudi.common.data.HoodieListData;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.HoodieTableVersion;
import org.apache.hudi.common.util.ValidationUtils;
import org.apache.hudi.common.util.VisibleForTesting;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.metadata.ColumnStatsIndexPrefixRawKey;
import org.apache.hudi.metadata.HoodieIndexVersion;
import org.apache.hudi.metadata.HoodieMetadataPayload;
import org.apache.hudi.metadata.HoodieTableMetadata;
import org.apache.hudi.metadata.HoodieTableMetadataUtil;
import org.apache.hudi.metadata.stats.HoodieColumnRangeMetadata;
import org.apache.hudi.source.prune.ColumnStatsProbe;
import org.apache.hudi.util.AvroToRowDataConverters;
import org.apache.hudi.util.DataTypeUtils;
import org.apache.hudi.util.RowDataProjection;
import org.apache.hudi.util.StreamerUtil;

import lombok.extern.slf4j.Slf4j;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.utils.LogicalTypeChecks;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

import static org.apache.hudi.common.util.ValidationUtils.checkState;
import static org.apache.hudi.source.stats.ColumnStatsSchemas.COL_STATS_DATA_TYPE;
import static org.apache.hudi.source.stats.ColumnStatsSchemas.COL_STATS_TARGET_POS;
import static org.apache.hudi.source.stats.ColumnStatsSchemas.METADATA_SCHEMA;
import static org.apache.hudi.source.stats.ColumnStatsSchemas.ORD_COL_NAME;
import static org.apache.hudi.source.stats.ColumnStatsSchemas.ORD_FILE_NAME;
import static org.apache.hudi.source.stats.ColumnStatsSchemas.ORD_MAX_VAL;
import static org.apache.hudi.source.stats.ColumnStatsSchemas.ORD_MIN_VAL;
import static org.apache.hudi.source.stats.ColumnStatsSchemas.ORD_NULL_CNT;
import static org.apache.hudi.source.stats.ColumnStatsSchemas.ORD_VAL_CNT;

/**
 * An index support implementation that leverages Column Stats Index to prune files,
 * including utilities for abstracting away heavy-lifting of interactions with the index,
 * providing convenient interfaces to read it, transpose, etc.
 */
@Slf4j
public class FileStatsIndex implements ColumnStatsIndex {
  private static final long serialVersionUID = 1L;
  private final RowType rowType;
  private final String basePath;
  private final Configuration conf;
  protected HoodieTableMetaClient metaClient;
  private HoodieTableMetadata metadataTable;
  // Columns whose statistics are left out below table version 10 that a warning named already
  private final Set<String> loggedUnreliableStatsColumns = ConcurrentHashMap.newKeySet();

  public FileStatsIndex(
      String basePath,
      RowType rowType,
      Configuration conf,
      @Nullable HoodieTableMetaClient metaClient) {
    this.basePath = basePath;
    this.rowType = rowType;
    this.conf = conf;
    this.metaClient = metaClient;
  }

  @Override
  public String getIndexPartitionName() {
    return HoodieTableMetadataUtil.PARTITION_NAME_COLUMN_STATS;
  }

  @Override
  public boolean isIndexAvailable() {
    HoodieTableConfig tableConfig = getMetaClient().getTableConfig();
    return tableConfig.isMetadataTableAvailable()
        && tableConfig.getMetadataPartitions().contains(HoodieTableMetadataUtil.PARTITION_NAME_COLUMN_STATS);
  }

  /**
   * File-level column stats cannot safely prune slices with logs when merging MOR partial updates.
   * {@code FileIndex} drops a slice if every file's column stats rule out the full predicate.
   * A partial update can produce a matching row by combining values from different files in the slice.
   * Slices containing only a base file can still be pruned in both snapshot and read-optimized queries.
   *
   * <p>For example, two log files in a MOR slice may contain {@code (name, age)} values
   * {@code ('Danny', 10)} and {@code (NULL, 23)} for the same key. For the predicate
   * {@code name = 'Danny' AND age = 23}, the first file fails the age check and the second
   * fails the name check. With {@code IGNORE_DEFAULTS}, the reader keeps the earlier name and
   * updates the age to 23. Pruning the slice would lose the matching row {@code ('Danny', 23)}.
   */
  public boolean canPruneSlicesWithLogs() {
    HoodieTableConfig tableConfig = getMetaClient().getTableConfig();
    // Tables before version 9 identify partial updates by the payload class.
    return tableConfig.getTableType() != HoodieTableType.MERGE_ON_READ
        || (tableConfig.getPartialUpdateMode().isEmpty()
            && !HoodieTableConfig.isIgnoreDefaultsPayload(tableConfig.getPayloadClass())
            && !StreamerUtil.usesPartialUpdateMerger(tableConfig, conf));
  }

  public HoodieTableMetadata getMetadataTable() {
    // initialize the metadata table lazily
    if (this.metadataTable == null) {
      this.metadataTable = getMetaClient().getTableFormat().getMetadataFactory().create(
          HoodieFlinkEngineContext.DEFAULT,
          getMetaClient().getStorage(),
          StreamerUtil.metadataConfig(conf),
          basePath);
    }
    return this.metadataTable;
  }

  protected HoodieTableMetaClient getMetaClient() {
    if (this.metaClient == null) {
      this.metaClient = StreamerUtil.createMetaClient(conf);
    }
    return this.metaClient;
  }

  @Override
  public Set<String> computeCandidateFiles(ColumnStatsProbe probe, List<String> allFiles, List<String> candidatePartitions) {
    if (probe == null || !isIndexAvailable()) {
      return null;
    }
    try {
      String[] targetColumns = probe.getReferencedCols();
      final List<RowData> statsRows = readColumnStatsIndexByColumns(targetColumns, candidatePartitions);
      return candidatesInMetadataTable(probe, statsRows, allFiles);
    } catch (Throwable t) {
      log.error("Failed to read metadata index: {} for data skipping", getIndexPartitionName(), t);
      return null;
    }
  }

  @Override
  public Set<String> computeCandidatePartitions(ColumnStatsProbe probe, List<String> allPartitions) {
    throw new UnsupportedOperationException("This method is not supported by " + this.getClass().getSimpleName());
  }

  /**
   * Computes pruned list of candidates' names based on provided list of data filters.
   * conditions, by leveraging Metadata Table's Column Statistics index (hereon referred as ColStats for brevity)
   * bearing "min", "max", "num_nulls" statistics for all columns.
   *
   * <p>NOTE: This method has to return complete set of the candidates, since only provided candidates will
   * ultimately be scanned as part of query execution. Hence, this method has to maintain the
   * invariant of conservatively including every candidate's name, that is NOT referenced in its index.
   *
   * <p>The {@code filters} must all be simple.
   *
   * @param probe         The column stats probe built from push-down filters.
   * @param indexRows     The raw column stats records.
   * @param oriCandidates The original candidates to be pruned.
   *
   * @return set of pruned (data-skipped) candidate names
   */
  protected Set<String> candidatesInMetadataTable(
      @Nullable ColumnStatsProbe probe,
      List<RowData> indexRows,
      List<String> oriCandidates) {
    if (probe == null) {
      return null;
    }
    String[] referencedCols = probe.getReferencedCols();
    final Pair<List<RowData>, String[]> colStatsTable =
        transposeColumnStatsIndex(indexRows, referencedCols);
    List<RowData> transposedColStats = colStatsTable.getLeft();
    String[] queryCols = colStatsTable.getRight();
    if (queryCols.length == 0) {
      // the indexed columns have no intersection with the referenced columns, returns early
      return null;
    }
    RowType.RowField[] queryFields = DataTypeUtils.projectRowFields(rowType, queryCols);

    Set<String> allIndexedFiles = transposedColStats.stream().parallel()
        .map(row -> row.getString(0).toString())
        .collect(Collectors.toSet());
    Set<String> candidateFiles = transposedColStats.stream().parallel()
        .filter(row -> probe.test(row, queryFields))
        .map(row -> row.getString(0).toString())
        .collect(Collectors.toSet());

    // NOTE: Col-Stats Index isn't guaranteed to have complete set of statistics for every
    //       base-file: since it's bound to clustering, which could occur asynchronously
    //       at arbitrary point in time, and is not likely to be touching all the base files.
    //
    //       To close that gap, we manually compute the difference b/w all indexed (by col-stats-index)
    //       files and all outstanding base-files, and make sure that all base files not
    //       represented w/in the index are included in the output of this method
    oriCandidates.removeAll(allIndexedFiles);
    candidateFiles.addAll(oriCandidates);
    return candidateFiles;
  }

  private static List<RowData> projectNestedColStatsColumns(List<RowData> rows) {
    int pos = HoodieMetadataRecord.SCHEMA$.getField(HoodieMetadataPayload.SCHEMA_FIELD_ID_COLUMN_STATS).pos();
    RowDataProjection projection = RowDataProjection.instanceV2((RowType) COL_STATS_DATA_TYPE.getLogicalType(), COL_STATS_TARGET_POS);
    return rows.stream().parallel()
        .map(row -> {
          RowData columnStatsField = row.getRow(pos, 9);
          return projection.project(columnStatsField);
        }).collect(Collectors.toList());
  }

  /**
   * Transposes and converts the raw table format of the Column Stats Index representation,
   * where each row/record corresponds to individual (column, file) pair, into the table format
   * where each row corresponds to single file with statistic for individual columns collated
   * w/in such row:
   * <p>
   * Metadata Table Column Stats Index format:
   *
   * <pre>
   *  +---------------------------+------------+------------+------------+-------------+
   *  |        fileName           | columnName |  minValue  |  maxValue  |  num_nulls  |
   *  +---------------------------+------------+------------+------------+-------------+
   *  | one_base_file.parquet     |          A |          1 |         10 |           0 |
   *  | another_base_file.parquet |          A |        -10 |          0 |           5 |
   *  +---------------------------+------------+------------+------------+-------------+
   * </pre>
   * <p>
   * Returned table format
   *
   * <pre>
   *  +---------------------------+------------+------------+-------------+
   *  |          file             | A_minValue | A_maxValue | A_nullCount |
   *  +---------------------------+------------+------------+-------------+
   *  | one_base_file.parquet     |          1 |         10 |           0 |
   *  | another_base_file.parquet |        -10 |          0 |           5 |
   *  +---------------------------+------------+------------+-------------+
   * </pre>
   * <p>
   * NOTE: Column Stats Index might potentially contain statistics for many columns (if not all), while
   * query at hand might only be referencing a handful of those. As such, we collect all the
   * column references from the filtering expressions, and only transpose records corresponding to the
   * columns referenced in those
   *
   * @param colStats     RowData list bearing raw Column Stats Index table
   * @param queryColumns target columns to be included into the final table
   * @return reshaped table according to the format outlined above
   */
  @VisibleForTesting
  public Pair<List<RowData>, String[]> transposeColumnStatsIndex(List<RowData> colStats, String[] queryColumns) {

    Map<String, LogicalType> tableFieldTypeMap = rowType.getFields().stream()
        .collect(Collectors.toMap(RowType.RowField::getName, RowType.RowField::getType));

    // NOTE: We have to collect list of indexed columns to make sure we properly align the rows
    //       w/in the transposed dataset: since some files might not have all the columns indexed
    //       either due to the Column Stats Index config changes, schema evolution, etc. we have
    //       to make sure that all the rows w/in transposed data-frame are properly padded (with null
    //       values) for such file-column combinations
    Set<String> indexedColumns = colStats.stream().map(row -> row.getString(ORD_COL_NAME)
        .toString()).collect(Collectors.toSet());

    // Use the same sorted column positions for the output schema and every file.
    String[] sortedTargetColumns = Arrays.stream(queryColumns)
        .filter(indexedColumns::contains)
        .distinct().sorted().toArray(String[]::new);
    Map<String, Integer> columnPositions = new HashMap<>();
    for (int i = 0; i < sortedTargetColumns.length; i++) {
      columnPositions.put(sortedTargetColumns[i], i);
    }

    Set<String> unreliableStatsColumns = getUnreliableStatsColumns(Arrays.stream(sortedTargetColumns)
        .filter(column -> isTypeWithUnreliableStats(column, tableFieldTypeMap.get(column)))
        .collect(Collectors.toList()));
    unreliableStatsColumns.addAll(getMislabeledTimestampColumns(Arrays.stream(sortedTargetColumns)
        .filter(column -> isTimestampMillis(tableFieldTypeMap.get(column)))
        .collect(Collectors.toList())));

    final Map<LogicalType, AvroToRowDataConverters.AvroToRowDataConverter> converters = new ConcurrentHashMap<>();
    Map<StringData, List<RowData>> fileNameToRows = colStats.stream().parallel()
        .filter(row -> columnPositions.containsKey(row.getString(ORD_COL_NAME).toString()))
        // Statistics without min / max for non-null values, whose values are unknown, and those that can be wrong are
        // left out, so the file has none for the column
        .filter(row -> !hasUnknownValues(row) && !unreliableStatsColumns.contains(row.getString(ORD_COL_NAME).toString()))
        .map(row -> {
          if (row.isNullAt(ORD_MIN_VAL) && row.isNullAt(ORD_MAX_VAL)) {
            // Corresponding row could be null in either of the 2 cases
            //    - Column contains only null values (in that case both min/max have to be nulls)
            //    - This is a stubbed Column Stats record (used as a tombstone)
            return row;
          } else {
            String colName = row.getString(ORD_COL_NAME).toString();
            LogicalType colType = tableFieldTypeMap.get(colName);
            return unpackMinMaxVal(row, colType, converters);
          }
        }).collect(Collectors.groupingBy(rowData -> rowData.getString(ORD_FILE_NAME)));

    return Pair.of(foldRowsByFiles(columnPositions, fileNameToRows), sortedTargetColumns);
  }

  /**
   * Returns the given columns if the table is below version 10, whose writers can have stored wrong statistics for
   * them, see {@link HoodieColumnRangeMetadata#hasReliableStatsOfAllTypes}: their statistics are left out.
   */
  private Set<String> getUnreliableStatsColumns(List<String> columnsOfUnreliableTypes) {
    if (columnsOfUnreliableTypes.isEmpty()) {
      return new HashSet<>();
    }
    HoodieTableVersion tableVersion = getMetaClient().getTableConfig().getTableVersion();
    if (HoodieColumnRangeMetadata.hasReliableStatsOfAllTypes(tableVersion)) {
      return new HashSet<>();
    }
    List<String> newColumns = columnsOfUnreliableTypes.stream()
        .filter(column -> !loggedUnreliableStatsColumns.contains(column))
        .collect(Collectors.toList());
    if (!newColumns.isEmpty()) {
      log.warn("Ignoring {} of columns {} of {}: the table is at version {}, whose writers may have stored wrong statistics for FLOAT, "
          + "DOUBLE, string and binary columns. Upgrading the table to version 10 rebuilds column_stats and partition_stats and restores "
          + "data skipping on these columns.",
          getIndexPartitionName(), newColumns, basePath, tableVersion.versionCode());
      loggedUnreliableStatsColumns.addAll(newColumns);
    }
    return new HashSet<>(columnsOfUnreliableTypes);
  }

  /**
   * Returns the given timestamp-millis columns if their partition stats can be wrong: files of a table created below
   * version 9 can label the millis of such a column as micros, and an index from version V2 on converts the partition
   * bounds by that label. Column stats and an index of version V1 keep the values as they are in the files. See also
   * {@link HoodieTableMetadataUtil#getValidIndexedColumns}.
   */
  private List<String> getMislabeledTimestampColumns(List<String> timestampMillisColumns) {
    if (timestampMillisColumns.isEmpty()
        || !HoodieTableMetadataUtil.PARTITION_NAME_PARTITION_STATS.equals(getIndexPartitionName())
        || getMetaClient().getTableConfig().getTableInitialVersion().greaterThanOrEquals(HoodieTableVersion.NINE)
        || HoodieTableMetadataUtil.existingIndexVersionOrDefault(HoodieTableMetadataUtil.PARTITION_NAME_COLUMN_STATS, getMetaClient())
        == HoodieIndexVersion.V1) {
      return Collections.emptyList();
    }
    return timestampMillisColumns;
  }

  private static boolean isTimestampMillis(@Nullable LogicalType colType) {
    return colType != null
        && (colType.getTypeRoot() == LogicalTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE || colType.getTypeRoot() == LogicalTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE)
        && LogicalTypeChecks.getPrecision(colType) <= 3;
  }

  /**
   * Whether writers below table version 10 can have stored wrong statistics for the column, of the given type: FLOAT,
   * DOUBLE, string and binary columns other than those {@link HoodieColumnRangeMetadata#isMetaColumnWithReliableStats}
   * names.
   */
  @VisibleForTesting
  static boolean isTypeWithUnreliableStats(String column, @Nullable LogicalType colType) {
    if (colType == null || HoodieColumnRangeMetadata.isMetaColumnWithReliableStats(column)) {
      return false;
    }
    switch (colType.getTypeRoot()) {
      case FLOAT:
      case DOUBLE:
      case CHAR:
      case VARCHAR:
      case BINARY:
      case VARBINARY:
        return true;
      default:
        return false;
    }
  }

  /**
   * Whether the statistics hold no min / max for non-null values, see {@link HoodieColumnRangeMetadata#hasUnknownValues}.
   */
  private static boolean hasUnknownValues(RowData row) {
    return row.isNullAt(ORD_MIN_VAL) && row.isNullAt(ORD_MAX_VAL) && !row.isNullAt(ORD_NULL_CNT) && !row.isNullAt(ORD_VAL_CNT)
        && HoodieColumnRangeMetadata.hasUnknownValues(row.getLong(ORD_NULL_CNT), row.getLong(ORD_VAL_CNT));
  }

  private static List<RowData> foldRowsByFiles(
      Map<String, Integer> columnPositions,
      Map<StringData, List<RowData>> fileNameToRows) {
    int columnCount = columnPositions.size();
    return fileNameToRows.values().parallelStream().map(rows -> {
      RowData first = rows.get(0);
      GenericRowData foldedRow = new GenericRowData(2 + 3 * columnCount);
      foldedRow.setField(0, first.getString(ORD_FILE_NAME));
      foldedRow.setField(1, first.getLong(ORD_VAL_CNT));

      // Even a stats row with all three fields null counts as an entry for duplicate detection.
      boolean[] seen = new boolean[columnCount];
      for (RowData row : rows) {
        String column = row.getString(ORD_COL_NAME).toString();
        int position = columnPositions.get(column);
        if (seen[position]) {
          throw new IllegalStateException("Duplicate statistics for column " + column + " in " + first.getString(ORD_FILE_NAME));
        }
        seen[position] = true;

        // Leave missing columns unset. A known all-null column still has a null count.
        GenericRowData stats = (GenericRowData) row;
        int startPos = 2 + 3 * position;
        foldedRow.setField(startPos, stats.getField(ORD_MIN_VAL));
        foldedRow.setField(startPos + 1, stats.getField(ORD_MAX_VAL));
        foldedRow.setField(startPos + 2, stats.getField(ORD_NULL_CNT));
      }
      return foldedRow;
    }).collect(Collectors.toList());
  }

  private static RowData unpackMinMaxVal(
      RowData row,
      LogicalType colType,
      Map<LogicalType, AvroToRowDataConverters.AvroToRowDataConverter> converters) {

    RowData minValueStruct = row.getRow(ORD_MIN_VAL, 1);
    RowData maxValueStruct = row.getRow(ORD_MAX_VAL, 1);

    checkState(minValueStruct != null && maxValueStruct != null,
        "Invalid Column Stats record: either both min/max have to be null, or both have to be non-null");

    Object minValue = tryUnpackNonNullVal(minValueStruct, colType, converters);
    Object maxValue = tryUnpackNonNullVal(maxValueStruct, colType, converters);

    // the column schema:
    // |- file_name: string
    // |- min_val: row
    // |- max_val: row
    // |- null_cnt: long
    // |- val_cnt: long
    // |- column_name: string
    GenericRowData unpackedRow = new GenericRowData(row.getArity());
    unpackedRow.setField(0, row.getString(0));
    unpackedRow.setField(1, minValue);
    unpackedRow.setField(2, maxValue);
    unpackedRow.setField(3, row.getLong(3));
    unpackedRow.setField(4, row.getLong(4));
    unpackedRow.setField(5, row.getString(5));

    return unpackedRow;
  }

  private static Object tryUnpackNonNullVal(
      RowData rowData,
      LogicalType colType,
      Map<LogicalType, AvroToRowDataConverters.AvroToRowDataConverter> converters) {
    for (int i = 0; i < rowData.getArity(); i++) {
      // row data converted from avro is definitely generic.
      Object nested = ((GenericRowData) rowData).getField(i);
      if (nested != null) {
        return doUnpack(nested, colType, converters);
      }
    }
    return null;
  }

  private static Object doUnpack(
      Object rawVal,
      LogicalType logicalType,
      Map<LogicalType, AvroToRowDataConverters.AvroToRowDataConverter> converters) {
    AvroToRowDataConverters.AvroToRowDataConverter converter =
        converters.computeIfAbsent(logicalType, k -> AvroToRowDataConverters.createConverter(logicalType, true));
    return converter.convert(rawVal);
  }

  /**
   * Reads statistics for the requested columns and relative partition paths.
   * Column prefixes limit reads to the referenced columns; partition prefixes further restrict reads after partition pruning.
   * An empty partition list reads all partitions using column-only prefixes.
   */
  @VisibleForTesting
  public List<RowData> readColumnStatsIndexByColumns(String[] targetColumns, List<String> candidatePartitions) {
    ValidationUtils.checkArgument(targetColumns.length > 0,
        "Column stats is only valid when push down filters have referenced columns");

    // Read Metadata Table's column stats Flink's RowData list by
    //    - Fetching the records by key-prefixes (column names and candidate partitions, when provided)
    //    - Deserializing fetched records into [[RowData]]s
    List<ColumnStatsIndexPrefixRawKey> rawKeys;
    if (candidatePartitions.isEmpty()) {
      rawKeys = Arrays.stream(targetColumns).map(ColumnStatsIndexPrefixRawKey::new).collect(Collectors.toList());
    } else {
      rawKeys = candidatePartitions.stream().distinct()
          .flatMap(partition -> Arrays.stream(targetColumns).map(column -> new ColumnStatsIndexPrefixRawKey(column, partition)))
          .collect(Collectors.toList());
    }

    HoodieData<HoodieRecord<HoodieMetadataPayload>> records =
        getMetadataTable().getRecordsByKeyPrefixes(
            HoodieListData.lazy(rawKeys), getIndexPartitionName(), false);

    org.apache.hudi.util.AvroToRowDataConverters.AvroToRowDataConverter converter =
        AvroToRowDataConverters.createRowConverter(METADATA_SCHEMA);
    List<RowData> rows = records.collectAsList().stream().parallel().map(record -> {
          // schema and props are ignored for generating metadata record from the payload
          // instead, the underlying file system, or bloom filter, or columns stats metadata (part of payload) are directly used
          GenericRecord genericRecord;
          try {
            genericRecord = (GenericRecord) record.getData().getInsertValue(null, null).orElse(null);
          } catch (IOException e) {
            throw new HoodieException("Exception while getting insert value from metadata payload");
          }
          return (RowData) converter.convert(genericRecord);
        }
    ).collect(Collectors.toList());
    return projectNestedColStatsColumns(rows);
  }

  @Override
  public void close() {
    if (this.metadataTable == null) {
      return;
    }
    try {
      this.metadataTable.close();
    } catch (Exception e) {
      throw new HoodieException("Exception happened during close metadata table.", e);
    }
  }
}
