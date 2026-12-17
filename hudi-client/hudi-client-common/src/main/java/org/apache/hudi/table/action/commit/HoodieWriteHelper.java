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

package org.apache.hudi.table.action.commit;

import org.apache.hudi.client.WriteStatus;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.data.HoodieData;
import org.apache.hudi.common.data.HoodieData.HoodieDataCacheKey;
import org.apache.hudi.common.engine.HoodieEngineContext;
import org.apache.hudi.common.engine.HoodieReaderContext;
import org.apache.hudi.common.engine.RecordContext;
import org.apache.hudi.common.function.SerializableBiFunction;
import org.apache.hudi.common.model.HoodieAvroIndexedRecord;
import org.apache.hudi.common.model.HoodieKey;
import org.apache.hudi.common.model.HoodiePayloadProps;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieRecordLocation;
import org.apache.hudi.common.model.HoodieRecordPayload;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.table.read.BufferedRecordMerger;
import org.apache.hudi.common.table.read.DeleteContext;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.exception.HoodieDuplicateKeyException;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.index.HoodieIndex;
import org.apache.hudi.index.HoodieIndexUtils;
import org.apache.hudi.table.HoodieTable;

import org.apache.avro.generic.IndexedRecord;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

public class HoodieWriteHelper<T, R> extends BaseWriteHelper<T, HoodieData<HoodieRecord<T>>,
    HoodieData<HoodieKey>, HoodieData<WriteStatus>, R> {

  private static final String DUPLICATE_SQL_MERGE_INTO_INSERT_DETAIL = "More than one inserted record has this key. "
      + "Set hoodie.datasource.insert.dup.policy to none to keep the duplicates.";

  /**
   * The exception for more than one record with the given key that a Spark SQL MERGE INTO inserts, where it checks them.
   */
  public static HoodieDuplicateKeyException duplicateSqlMergeIntoInsertException(String recordKey) {
    return new HoodieDuplicateKeyException(recordKey, DUPLICATE_SQL_MERGE_INTO_INSERT_DETAIL);
  }

  private HoodieWriteHelper() {
    super(HoodieData::deduceNumPartitions);
  }

  private static class WriteHelperHolder {
    private static final HoodieWriteHelper HOODIE_WRITE_HELPER = new HoodieWriteHelper<>();
  }

  public static HoodieWriteHelper newInstance() {
    return WriteHelperHolder.HOODIE_WRITE_HELPER;
  }

  @Override
  protected HoodieData<HoodieRecord<T>> tag(HoodieData<HoodieRecord<T>> dedupedRecords, HoodieEngineContext context,
                                            HoodieTable<T, HoodieData<HoodieRecord<T>>, HoodieData<HoodieKey>, HoodieData<WriteStatus>> table) {
    return table.getIndex().tagLocation(dedupedRecords, context, table);
  }

  @Override
  protected HoodieData<HoodieRecord<T>> mergeLocatedSqlMergeIntoRecords(HoodieData<HoodieRecord<T>> taggedRecords,
                                                                        String instantTime,
                                                                        HoodieEngineContext context,
                                                                        HoodieTable<T, HoodieData<HoodieRecord<T>>, HoodieData<HoodieKey>, HoodieData<WriteStatus>> table,
                                                                        int configuredShuffleParallelism) {
    int parallelism = deduceShuffleParallelism(taggedRecords, configuredShuffleParallelism);
    // In the update-as-delete-insert mode only the latest location of a key holds a live copy, and the clauses of the
    // statement have to see that copy alone, or the deleted copies would take the not-matched clauses
    HoodieData<HoodieRecord<T>> recordsToMerge = table.getConfig().shouldWriteUpdatesAsDeletesAndInserts()
        ? keepLatestLocations(taggedRecords, parallelism) : taggedRecords;
    // The records are read more than once, and are tagged and may be computed from the source of the statement each time
    recordsToMerge.persist(table.getConfig().getTaggedRecordStorageLevel(), context,
        HoodieDataCacheKey.of(table.getConfig().getBasePath(), instantTime));
    // A key can still be located through a deleted copy in a base file. The record then keeps its location, as an
    // insert into another file group would leave the key in two of them
    return HoodieIndexUtils.mergeLocatedExpressionPayloadRecords(recordsToMerge, table.getConfig(), table, parallelism);
  }

  @Override
  protected HoodieData<HoodieRecord<T>> failOnDuplicateSqlMergeIntoInserts(HoodieData<HoodieRecord<T>> taggedRecords,
                                                                          String instantTime,
                                                                          HoodieEngineContext context,
                                                                          HoodieTable<T, HoodieData<HoodieRecord<T>>, HoodieData<HoodieKey>, HoodieData<WriteStatus>> table,
                                                                          int configuredShuffleParallelism) {
    HoodieWriteConfig config = table.getConfig();
    int parallelism = deduceShuffleParallelism(taggedRecords, configuredShuffleParallelism);
    // Both the check and the write read the tagged records
    taggedRecords.persist(config.getTaggedRecordStorageLevel(), context, HoodieDataCacheKey.of(config.getBasePath(), instantTime));
    HoodieSchema writeSchema = HoodieSchema.parse(config.getWriteSchema());
    TypedProperties props = config.getProps();
    // The records are keyed as the index keys them
    boolean globalIndex = table.getIndex().isGlobal();
    taggedRecords
        // The not-matched clauses are evaluated on the records that match no record of the table only
        .filter(record -> !record.isCurrentLocationKnown() && !record.shouldIgnore(writeSchema, props))
        .mapToPair(record -> Pair.of(globalIndex ? (Object) record.getRecordKey() : record.getKey(), record.getRecordKey()))
        .reduceByKey((first, second) -> {
          throw duplicateSqlMergeIntoInsertException(first);
        }, parallelism)
        .count();
    return taggedRecords;
  }

  private static <T> HoodieData<HoodieRecord<T>> keepLatestLocations(HoodieData<HoodieRecord<T>> taggedRecords, int parallelism) {
    return taggedRecords
        // NOTE: the incoming record may hold an instance of [[InternalRow]] pointing into a
        //       shared, mutable buffer, so it has to be copied before the shuffle
        .mapToPair(record -> Pair.of(record.getKey(), record.copy()))
        .reduceByKey(HoodieWriteHelper::latestLocation, parallelism)
        .map(Pair::getRight);
  }

  @Override
  protected HoodieData<HoodieRecord<T>> updatesAsDeletesAndInserts(HoodieData<HoodieRecord<T>> taggedRecords,
                                                                   String instantTime,
                                                                   HoodieEngineContext context,
                                                                   HoodieTable<T, HoodieData<HoodieRecord<T>>, HoodieData<HoodieKey>, HoodieData<WriteStatus>> table,
                                                                   int configuredShuffleParallelism) {
    int parallelism = deduceShuffleParallelism(taggedRecords, configuredShuffleParallelism);
    HoodieData<HoodieRecord<T>> latestRecords = keepLatestLocations(taggedRecords, parallelism);
    if (!ReplacedFormatMetaColumns.getFormatMetaColumns(table).isEmpty()) {
      // The values of the format meta columns are read at the position of each located record, which a record located
      // through its meta fields, as a Spark SQL MERGE INTO of a table without a primary key locates the rows it
      // matches, does not have yet
      latestRecords = HoodieIndexUtils.tagPositionsOfLocatedUpdates(latestRecords, table.getConfig(), table);
    }
    return splitLocatedRecords(latestRecords, instantTime, context, table);
  }

  @Override
  public HoodieData<HoodieRecord<T>> preppedUpdatesAsDeletesAndInserts(HoodieData<HoodieRecord<T>> positionedRecords,
                                                                       String instantTime,
                                                                       HoodieEngineContext context,
                                                                       HoodieTable<T, HoodieData<HoodieRecord<T>>, HoodieData<HoodieKey>, HoodieData<WriteStatus>> table) {
    return splitLocatedRecords(positionedRecords, instantTime, context, table);
  }

  /**
   * Rewrites each located record that is not a delete into a positional delete at its location plus an untagged
   * insert of its new version, see {@link #updatesAsDeletesAndInserts}.
   */
  private static <T> HoodieData<HoodieRecord<T>> splitLocatedRecords(HoodieData<HoodieRecord<T>> locatedRecords,
                                                                     String instantTime,
                                                                     HoodieEngineContext context,
                                                                     HoodieTable<T, HoodieData<HoodieRecord<T>>, HoodieData<HoodieKey>, HoodieData<WriteStatus>> table) {
    HoodieWriteConfig config = table.getConfig();
    TypedProperties props = config.getProps();
    final HoodieSchema schema = HoodieSchema.parse(config.getSchema());
    DeleteContext deleteContext = DeleteContext.fromRecordSchema(props, schema);
    // A located record is resolved the way the append handle resolves an update, where a Spark SQL MERGE INTO
    // record applies its matched clauses, so its new version is inserted as evaluated rather than re-evaluated
    // against the not-matched clauses on the insert path
    TypedProperties updateProps = TypedProperties.copy(props);
    updateProps.setProperty(HoodiePayloadProps.PAYLOAD_IS_UPDATE_RECORD_FOR_MOR, "true");
    // Whether a new version of the record goes to another file group is evaluated once per record, which evaluates the
    // clauses of a Spark SQL MERGE INTO record
    HoodieData<Pair<HoodieRecord<T>, Boolean>> recordsAndNewVersions = locatedRecords
        .map(record -> Pair.of(record, record.isCurrentLocationKnown() && !record.isDelete(deleteContext, updateProps)
            && !(isExpressionPayload(record) && record.shouldIgnore(schema, updateProps))));
    if (!ReplacedFormatMetaColumns.getFormatMetaColumns(table).isEmpty()) {
      // Setting the values of the format meta columns reads the records more than once
      recordsAndNewVersions.persist(config.getTaggedRecordStorageLevel(), context, HoodieDataCacheKey.of(config.getBasePath(), instantTime));
    }
    return ReplacedFormatMetaColumns.setOnMovedRecords(ReplacedFormatMetaColumns.set(recordsAndNewVersions, table), recordsAndNewVersions, table)
        .flatMap(recordAndNewVersion -> {
          HoodieRecord<T> record = recordAndNewVersion.getLeft();
          if (!recordAndNewVersion.getRight()) {
            return Collections.singletonList(record).iterator();
          }
          HoodieRecord<T> insertRecord = isExpressionPayload(record)
              ? evaluatedNewVersion(record, schema, updateProps) : record.newInstance(record.getKey());
          if (insertRecord != null) {
            insertRecord.setReplacedFormatMetaColumnValues(record.getReplacedFormatMetaColumnValues());
          }
          HoodieRecord<T> deleteRecord = HoodieDeleteHelper.createDeleteRecord(config, record.getKey());
          deleteRecord.setIgnoreIndexUpdate(insertRecord != null);
          HoodieIndexUtils.tagRecord(deleteRecord, record.getCurrentLocation());
          return insertRecord == null
              ? Collections.singletonList(deleteRecord).iterator()
              : Arrays.asList(deleteRecord, insertRecord).iterator();
        });
  }

  private static boolean isExpressionPayload(HoodieRecord<?> record) {
    return record.getData() instanceof HoodieRecordPayload
        && "org.apache.spark.sql.hudi.command.payload.ExpressionPayload".equals(record.getData().getClass().getName());
  }

  /**
   * Returns the new version of a located Spark SQL MERGE INTO record as its matched clauses evaluate it, or null
   * when they delete the record. The delete status a record caches may come from an evaluation outside an update,
   * such as the merged lookup of a global index, so it can miss such a delete.
   */
  private static <T> HoodieRecord<T> evaluatedNewVersion(HoodieRecord<T> record, HoodieSchema schema, TypedProperties updateProps)
      throws IOException {
    Option<IndexedRecord> newVersion = ((HoodieRecordPayload<?>) record.getData()).getInsertValue(schema.toAvroSchema(), updateProps);
    return newVersion.isPresent() ? (HoodieRecord<T>) new HoodieAvroIndexedRecord(record.getKey(), newVersion.get()) : null;
  }

  @Override
  public HoodieData<HoodieRecord<T>> deduplicateRecords(HoodieData<HoodieRecord<T>> records,
                                                        HoodieIndex<?, ?> index,
                                                        int parallelism,
                                                        String schemaStr,
                                                        TypedProperties props,
                                                        BufferedRecordMerger<T> recordMerger,
                                                        HoodieReaderContext<T> readerContext,
                                                        String[] orderingFieldNames) {
    boolean isIndexingGlobal = index.isGlobal();
    final HoodieSchema schema = HoodieSchema.parse(schemaStr);
    RecordContext<T> recordContext = readerContext.getRecordContext();
    DeleteContext deleteContext = DeleteContext.fromRecordSchema(props, schema);
    return records.mapToPair(record -> {
      HoodieKey hoodieKey = record.getKey();
      // If index used is global, then records are expected to differ in their partitionPath
      Object key = isIndexingGlobal ? hoodieKey.getRecordKey() : hoodieKey;
      // NOTE: PLEASE READ CAREFULLY BEFORE CHANGING
      //       Here we have to make a copy of the incoming record, since it might be holding
      //       an instance of [[InternalRow]] pointing into shared, mutable buffer
      return Pair.of(key, record.copy());
    }).reduceByKey(
        (previous, next) -> reduceRecords(props, recordMerger, orderingFieldNames, previous, next, schema, recordContext, deleteContext),
        parallelism).map(Pair::getRight);
  }

  @Override
  protected HoodieData<HoodieRecord<T>> failOnMultipleMatches(HoodieData<HoodieRecord<T>> taggedRecords, boolean combineNewKeys,
                                                              HoodieTable<T, HoodieData<HoodieRecord<T>>, HoodieData<HoodieKey>, HoodieData<WriteStatus>> table) {
    boolean isIndexingGlobal = table.getIndex().isGlobal();
    Option<SerializableBiFunction<HoodieRecord<T>, HoodieRecord<T>, HoodieRecord<T>>> newKeyCombiner =
        combineNewKeys ? Option.of(recordCombiner(table)) : Option.empty();
    HoodieSchema writeSchema = HoodieSchema.parse(table.getConfig().getWriteSchema());
    TypedProperties props = table.getConfig().getProps();
    return taggedRecords
        // NOTE: the incoming record may hold an instance of [[InternalRow]] pointing into a
        //       shared, mutable buffer, so it has to be copied before the shuffle
        .mapToPair(record -> Pair.of(isIndexingGlobal ? record.getRecordKey() : record.getKey(), record.copy()))
        .groupByKey()
        .values()
        .flatMap(records -> failOnMultipleMatches(records, newKeyCombiner, writeSchema, props).iterator());
  }

  /**
   * Fails when two of the records with one key are located at the same row, and combines the ones that are not
   * located with the given combiner, if any. One record can be located at more than one row, as a table can hold
   * rows with the same key in one file group or across file groups. Before combining, drops the records that the
   * write of an insert ignores, as a Spark SQL MERGE INTO record that no WHEN NOT MATCHED clause accepts, so that
   * such a record does not take the place of one that a clause accepts.
   */
  private static <T> List<HoodieRecord<T>> failOnMultipleMatches(
      Iterable<HoodieRecord<T>> records, Option<SerializableBiFunction<HoodieRecord<T>, HoodieRecord<T>, HoodieRecord<T>>> newKeyCombiner,
      HoodieSchema writeSchema, TypedProperties props) {
    List<HoodieRecord<T>> result = new ArrayList<>();
    Set<Pair<String, Long>> matchedRows = new HashSet<>();
    List<HoodieRecord<T>> newKeyRecords = new ArrayList<>();
    for (HoodieRecord<T> record : records) {
      if (record.isCurrentLocationKnown()) {
        HoodieRecordLocation location = record.getCurrentLocation();
        if (!matchedRows.add(Pair.of(location.getFileId(), location.getPosition()))) {
          throw multipleMatchesException(record.getRecordKey(), record.getPartitionPath(), location.getFileId());
        }
        result.add(record);
      } else if (newKeyCombiner.isPresent()) {
        newKeyRecords.add(record);
      } else {
        result.add(record);
      }
    }
    if (newKeyRecords.size() > 1) {
      newKeyRecords.removeIf(record -> shouldIgnore(record, writeSchema, props));
    }
    if (!newKeyRecords.isEmpty()) {
      result.add(newKeyRecords.stream().reduce(newKeyCombiner.get()::apply).get());
    }
    return result;
  }

  private static <T> boolean shouldIgnore(HoodieRecord<T> record, HoodieSchema writeSchema, TypedProperties props) {
    try {
      return record.shouldIgnore(writeSchema, props);
    } catch (IOException e) {
      throw new HoodieIOException("Failed to evaluate the record with key " + record.getRecordKey(), e);
    }
  }
}
