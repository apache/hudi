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
import org.apache.hudi.common.data.HoodieListData;
import org.apache.hudi.common.engine.HoodieEngineContext;
import org.apache.hudi.common.engine.HoodieReaderContext;
import org.apache.hudi.common.model.HoodieKey;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.table.read.BufferedRecordMerger;
import org.apache.hudi.common.table.read.DeleteContext;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.index.HoodieIndex;
import org.apache.hudi.index.HoodieIndexUtils;
import org.apache.hudi.table.HoodieTable;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class JavaWriteHelper<T,R> extends BaseWriteHelper<T, List<HoodieRecord<T>>,
    List<HoodieKey>, List<WriteStatus>, R> {

  private JavaWriteHelper() {
    super(ignored -> -1);
  }

  private static class WriteHelperHolder {
    private static final JavaWriteHelper JAVA_WRITE_HELPER = new JavaWriteHelper();
  }

  public static JavaWriteHelper newInstance() {
    return WriteHelperHolder.JAVA_WRITE_HELPER;
  }

  @Override
  protected List<HoodieRecord<T>> tag(List<HoodieRecord<T>> dedupedRecords, HoodieEngineContext context, HoodieTable<T, List<HoodieRecord<T>>, List<HoodieKey>, List<WriteStatus>> table) {
    return table.getIndex().tagLocation(HoodieListData.eager(dedupedRecords), context, table).collectAsList();
  }

  @Override
  protected List<HoodieRecord<T>> updatesAsDeletesAndInserts(List<HoodieRecord<T>> taggedRecords,
                                                             String instantTime,
                                                             HoodieEngineContext context,
                                                             HoodieTable<T, List<HoodieRecord<T>>, List<HoodieKey>, List<WriteStatus>> table,
                                                             int configuredShuffleParallelism) {
    HoodieWriteConfig config = table.getConfig();
    TypedProperties props = config.getProps();
    final HoodieSchema schema = HoodieSchema.parse(config.getSchema());
    DeleteContext deleteContext = DeleteContext.fromRecordSchema(props, schema);
    Map<HoodieKey, HoodieRecord<T>> latestByKey = new LinkedHashMap<>();
    taggedRecords.forEach(
        record -> latestByKey.merge(record.getKey(), record, JavaWriteHelper::latestLocation));
    // Whether a new version of the record goes to another file group is evaluated once per record
    List<Pair<HoodieRecord<T>, Boolean>> recordsAndNewVersions = latestByKey.values().stream()
        .map(record -> Pair.of(record, record.isCurrentLocationKnown() && !record.isDelete(deleteContext, props)))
        .collect(Collectors.toList());
    return ReplacedFormatMetaColumns.set(HoodieListData.eager(recordsAndNewVersions), table).collectAsList().stream().flatMap(recordAndNewVersion -> {
      HoodieRecord<T> record = recordAndNewVersion.getLeft();
      if (!recordAndNewVersion.getRight()) {
        return Stream.of(record);
      }
      HoodieRecord<T> deleteRecord = HoodieDeleteHelper.createDeleteRecord(config, record.getKey());
      deleteRecord.setIgnoreIndexUpdate(true);
      HoodieIndexUtils.tagRecord(deleteRecord, record.getCurrentLocation());
      HoodieRecord<T> insertRecord = record.newInstance(record.getKey());
      insertRecord.setReplacedFormatMetaColumnValues(record.getReplacedFormatMetaColumnValues());
      return Stream.of(deleteRecord, insertRecord);
    }).collect(Collectors.toList());
  }

  @Override
  public List<HoodieRecord<T>> deduplicateRecords(List<HoodieRecord<T>> records,
                                                  HoodieIndex<?, ?> index,
                                                  int parallelism,
                                                  String schemaStr,
                                                  TypedProperties props,
                                                  BufferedRecordMerger<T> recordMerger,
                                                  HoodieReaderContext<T> readerContext,
                                                  String[] orderingFieldNames) {
    boolean isIndexingGlobal = index.isGlobal();
    Map<Object, List<Pair<Object, HoodieRecord<T>>>> keyedRecords = records.stream().map(record -> {
      HoodieKey hoodieKey = record.getKey();
      // If index used is global, then records are expected to differ in their partitionPath
      Object key = isIndexingGlobal ? hoodieKey.getRecordKey() : hoodieKey;
      return Pair.of(key, record);
    }).collect(Collectors.groupingBy(Pair::getLeft));

    final HoodieSchema schema = HoodieSchema.parse(schemaStr);
    DeleteContext deleteContext = DeleteContext.fromRecordSchema(props, schema);
    return keyedRecords.values().stream().map(x -> x.stream().map(Pair::getRight).reduce((previous, next) ->
        reduceRecords(props, recordMerger, orderingFieldNames, previous, next, schema, readerContext.getRecordContext(), deleteContext)
    ).orElse(null)).filter(Objects::nonNull).collect(Collectors.toList());
  }
}
