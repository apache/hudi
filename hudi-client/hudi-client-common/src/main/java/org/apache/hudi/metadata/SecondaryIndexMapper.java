/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.hudi.metadata;

import org.apache.hudi.client.IndexStats;
import org.apache.hudi.client.SecondaryIndexStats;
import org.apache.hudi.client.WriteStatus;
import org.apache.hudi.common.data.HoodieData;
import org.apache.hudi.common.engine.HoodieEngineContext;
import org.apache.hudi.common.engine.ReaderContextFactory;
import org.apache.hudi.common.model.HoodieFileGroupId;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieWriteStat;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.common.util.collection.FlatteningIterator;
import org.apache.hudi.common.util.collection.LazyConcatenatingIterator;
import org.apache.hudi.common.util.collection.MappingIterator;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.config.HoodieWriteConfig;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;

import static org.apache.hudi.metadata.HoodieTableMetadataUtil.reduceByKeys;

public class SecondaryIndexMapper extends MetadataIndexMapper {
  private final HoodieTableMetaClient dataMetaClient;
  // the secondary index partitions the commit updates
  private final Set<String> secondaryIndexPartitions;
  private final String instantTime;
  // the reader of the engine and the schema to read the files of a write status with, when its handle did not track
  // the stats of an index: resolved on the driver, since the executors have neither the engine context nor the schema
  // of a table without a completed commit
  private final ReaderContextFactory<?> readerContextFactory;
  private final HoodieSchema tableSchema;

  public SecondaryIndexMapper(HoodieWriteConfig dataWriteConfig, HoodieTableMetaClient dataMetaClient, Set<String> secondaryIndexPartitions,
                              String instantTime, HoodieEngineContext engineContext) {
    super(dataWriteConfig);
    this.dataMetaClient = dataMetaClient;
    this.secondaryIndexPartitions = secondaryIndexPartitions;
    this.instantTime = instantTime;
    this.tableSchema = SecondaryIndexRecordGenerationUtils.resolveTableSchemaWithMetaFields(dataMetaClient, dataWriteConfig);
    // the first commit of the table has no schema in the table yet, which a reader of ORC files needs
    this.readerContextFactory = engineContext.getReaderContextFactory(dataMetaClient, tableSchema);
  }

  /**
   * Generates the records of the secondary indexes that the commit updates from the stats the handle of one write status
   * tracked. The handle may track an index that the commit does not update, e.g. one whose definition is registered
   * while its metadata partition is still being built, which gets no records. The records of an index the handle did
   * not track are read from the files of the write by {@link #generate}.
   */
  @Override
  protected List<HoodieRecord> generateRecords(WriteStatus writeStatus) {
    IndexStats indexStats = writeStatus.getIndexStats();
    List<HoodieRecord> secondaryIndexRecords = new ArrayList<>(indexStats.getSecondaryIndexStats().size());
    for (Map.Entry<String, List<SecondaryIndexStats>> entry : indexStats.getSecondaryIndexStats().entrySet()) {
      String indexPartitionName = entry.getKey();
      if (!secondaryIndexPartitions.contains(indexPartitionName)) {
        continue;
      }
      List<SecondaryIndexStats> secondaryIndexStats = entry.getValue();
      for (SecondaryIndexStats stat : secondaryIndexStats) {
        secondaryIndexRecords.add(HoodieMetadataPayload.createSecondaryIndexRecord(stat.getRecordKey(), stat.getSecondaryKeyValue(), indexPartitionName, stat.isDeleted()));
      }
    }
    return secondaryIndexRecords;
  }

  /**
   * Generates the records of the secondary indexes that the commit updates, from the stats the handles tracked, and
   * for a write status whose handle did not track the stats of an index, from the files the write wrote and the file
   * slices before it, the same way as without streaming metadata writes. The handle did not track an index when the
   * write started before the index was created, or when the handle tracks no secondary index stats.
   *
   * <p>The files are read once per file group: an append handle that rolls over to a new log file reports each log
   * file in its own write status, and a key written to two of them must be compared with the file slice that has both.
   * A handle runs in one task and its write statuses stay in the partition of the task, so each task groups the write
   * stats it reads by file group, without a shuffle.
   */
  @Override
  public HoodieData<HoodieRecord> generate(HoodieData<WriteStatus> writeStatuses) {
    return postProcess(writeStatuses.mapPartitions(this::generateRecordsOfTask, true));
  }

  private Iterator<HoodieRecord> generateRecordsOfTask(Iterator<WriteStatus> writeStatuses) {
    // the write stats of the writes whose handle did not track an index, by index partition and file group
    Map<Pair<String, HoodieFileGroupId>, List<HoodieWriteStat>> uncoveredWriteStats = new LinkedHashMap<>();
    Iterator<HoodieRecord> trackedRecords = new FlatteningIterator<HoodieRecord, Iterator<HoodieRecord>>(
        new MappingIterator<WriteStatus, Iterator<HoodieRecord>>(writeStatuses, writeStatus -> {
          addUncoveredWriteStats(writeStatus, uncoveredWriteStats);
          return generateRecords(writeStatus).iterator();
        }));
    // the files are read once the write statuses of the task are consumed
    return new LazyConcatenatingIterator<>(Arrays.<Supplier<ClosableIterator<HoodieRecord>>>asList(
        () -> ClosableIterator.wrap(trackedRecords),
        () -> ClosableIterator.wrap(SecondaryIndexRecordGenerationUtils.convertWriteStatsByFileGroupToSecondaryIndexRecords(uncoveredWriteStats,
            instantTime, dataMetaClient, dataWriteConfig, readerContextFactory, tableSchema).iterator())));
  }

  private void addUncoveredWriteStats(WriteStatus writeStatus, Map<Pair<String, HoodieFileGroupId>, List<HoodieWriteStat>> uncoveredWriteStats) {
    HoodieWriteStat writeStat = writeStatus.getStat();
    // a write stat without a path has a deletion vector if it has deletes, and changed nothing otherwise
    if (writeStat == null || (writeStat.getPath() == null && writeStat.getNumDeletes() == 0)) {
      return;
    }
    for (String indexPartitionName : secondaryIndexPartitions) {
      if (!writeStatus.getIndexStats().coversSecondaryIndex(indexPartitionName)) {
        uncoveredWriteStats.computeIfAbsent(Pair.of(indexPartitionName, new HoodieFileGroupId(writeStat.getPartitionPath(), writeStat.getFileId())),
            k -> new ArrayList<>()).add(writeStat);
      }
    }
  }

  /**
   * Post-processes secondary index records by deduplicating records with the same metadata record key.
   * This handles partition path updates where the same record generates both DELETE and INSERT.
   * Note that unlike record index, the record may have both partition path update and secondary key
   * update; in this case, the delete record to the secondary index has to be honored. This is
   * guaranteed as part of the reduceByKeys operation as in such a case, the DELETE and INSERT
   * to the secondary index have different metadata record key.
   */
  @Override
  public HoodieData<HoodieRecord> postProcess(HoodieData<HoodieRecord> records) {
    // Deduplicate by metadata record key (secondaryKey$recordKey)
    // usePartitionInKey = false because SI keys are globally unique
    int parallelism = Math.max(
        records.getNumPartitions(), dataWriteConfig.getMetadataConfig().getSecondaryIndexParallelism());
    return reduceByKeys(records, parallelism, false);
  }
}
