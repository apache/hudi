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
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.table.read.BufferedRecordMerger;
import org.apache.hudi.common.table.read.DeleteContext;
import org.apache.hudi.common.util.CollectionUtils;
import org.apache.hudi.common.util.collection.MappingIterator;
import org.apache.hudi.exception.HoodieUpsertException;
import org.apache.hudi.index.HoodieIndex;
import org.apache.hudi.table.HoodieTable;
import org.apache.hudi.table.action.HoodieWriteMetadata;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;

/**
 * Overrides the {@link #write} method to not look up index and partition the records, because
 * with {@code org.apache.hudi.operator.partitioner.BucketAssigner}, each hoodie record
 * is tagged with a bucket ID (partition path + fileID) in streaming way. The FlinkWriteHelper only hands over
 * the records to the action executor {@link BaseCommitActionExecutor} to execute.
 *
 * <p>Computing the records batch locations all at a time is a pressure to the engine,
 * we should avoid that in streaming system.
 */
public class FlinkWriteHelper<T, R> extends BaseWriteHelper<T, Iterator<HoodieRecord<T>>,
    List<HoodieKey>, List<WriteStatus>, R> {

  private FlinkWriteHelper() {
    super(ignored -> -1);
  }

  private static class WriteHelperHolder {
    private static final FlinkWriteHelper FLINK_WRITE_HELPER = new FlinkWriteHelper();
  }

  public static FlinkWriteHelper newInstance() {
    return WriteHelperHolder.FLINK_WRITE_HELPER;
  }

  @Override
  public HoodieWriteMetadata<List<WriteStatus>> write(String instantTime, Iterator<HoodieRecord<T>> inputRecords, HoodieEngineContext context,
                                                      HoodieTable<T, Iterator<HoodieRecord<T>>, List<HoodieKey>, List<WriteStatus>> table, boolean shouldCombine, int configuredShuffleParallelism,
                                                      BaseCommitActionExecutor<T, Iterator<HoodieRecord<T>>, List<HoodieKey>, List<WriteStatus>, R> executor, WriteOperationType operationType) {
    try {
      HoodieWriteMetadata<List<WriteStatus>> result = executor.execute(inputRecords);
      result.setIndexLookupDuration(Duration.ZERO);
      return result;
    } catch (Throwable e) {
      if (e instanceof HoodieUpsertException) {
        throw (HoodieUpsertException) e;
      }
      throw new HoodieUpsertException("Failed to upsert for commit time " + instantTime, e);
    }
  }

  @Override
  protected Iterator<HoodieRecord<T>> tag(Iterator<HoodieRecord<T>> dedupedRecords, HoodieEngineContext context, HoodieTable<T, Iterator<HoodieRecord<T>>, List<HoodieKey>, List<WriteStatus>> table) {
    return table.getIndex()
        .tagLocation(HoodieListData.eager(CollectionUtils.toList(dedupedRecords)), context, table)
        .collectAsList().iterator();
  }

  @Override
  public Iterator<HoodieRecord<T>> deduplicateRecords(Iterator<HoodieRecord<T>> records,
                                                      HoodieIndex<?, ?> index,
                                                      int parallelism,
                                                      String schemaStr,
                                                      TypedProperties props,
                                                      BufferedRecordMerger<T> recordMerger,
                                                      HoodieReaderContext<T> readerContext,
                                                      String[] orderingFieldNames) {
    Map<String, RecordGroup<T>> groups = new LinkedHashMap<>();
    records.forEachRemaining(record -> {
      String key = Objects.requireNonNull(record.getKey().getRecordKey());
      groups.computeIfAbsent(key, ignored -> new RecordGroup<>()).add(record);
    });

    // caution that the avro schema is not serializable
    final HoodieSchema schema = HoodieSchema.parse(schemaStr);
    DeleteContext deleteContext = DeleteContext.fromRecordSchema(props, schema);
    return new MappingIterator<>(groups.values().iterator(), group -> {
      HoodieRecord<T> reduced = group.first;
      if (group.duplicates != null) {
        for (HoodieRecord<T> next : group.duplicates) {
          reduced = reduceRecords(props, recordMerger, orderingFieldNames, reduced, next, schema, readerContext.getRecordContext(), deleteContext);
        }
      }
      return reduced;
    });
  }

  private static final class RecordGroup<T> {
    private HoodieRecord<T> first;
    private List<HoodieRecord<T>> duplicates;

    private void add(HoodieRecord<T> record) {
      if (first == null) {
        first = record;
        return;
      }
      if (duplicates == null) {
        duplicates = new ArrayList<>();
      }
      duplicates.add(record);
    }
  }

  /**
   * Deduplicates records using streaming reduction when {@code isSortedByRecordKey} is true,
   * otherwise delegates to {@link #deduplicateRecords}. For sorted input, equal record keys must
   * be contiguous, and records must remain valid after advancing the input iterator.
   *
   * <p>For sorted input, uses the same left-to-right reduction as {@link #deduplicateRecords},
   * retaining only the current reduction and one record from the next key group.
   */
  public Iterator<HoodieRecord<T>> deduplicateSortedRecords(Iterator<HoodieRecord<T>> records,
                                                          boolean isSortedByRecordKey,
                                                          String schemaStr,
                                                          TypedProperties props,
                                                          BufferedRecordMerger<T> recordMerger,
                                                          HoodieReaderContext<T> readerContext,
                                                          String[] orderingFieldNames) {
    if (!isSortedByRecordKey) {
      return deduplicateRecords(records, null, -1, schemaStr, props, recordMerger, readerContext, orderingFieldNames);
    }
    final HoodieSchema schema = HoodieSchema.parse(schemaStr);
    final DeleteContext deleteContext = DeleteContext.fromRecordSchema(props, schema);
    return new Iterator<HoodieRecord<T>>() {
      private HoodieRecord<T> pending;

      @Override
      public boolean hasNext() {
        return pending != null || records.hasNext();
      }

      @Override
      public HoodieRecord<T> next() {
        if (!hasNext()) {
          throw new NoSuchElementException();
        }
        HoodieRecord<T> reduced = pending != null ? pending : records.next();
        pending = null;
        String recordKey = reduced.getKey().getRecordKey();
        while (records.hasNext()) {
          HoodieRecord<T> next = records.next();
          if (!recordKey.equals(next.getKey().getRecordKey())) {
            pending = next;
            break;
          }
          reduced = reduceRecords(props, recordMerger, orderingFieldNames, reduced, next,
              schema, readerContext.getRecordContext(), deleteContext);
        }
        return reduced;
      }
    };
  }
}
