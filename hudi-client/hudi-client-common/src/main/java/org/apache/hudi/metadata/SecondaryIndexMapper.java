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
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.config.HoodieWriteConfig;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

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
   * Generates the records of the secondary indexes that the commit updates from one write status: from the stats the
   * handle tracked, or by reading the file of the write status when the handle did not track the stats of an index.
   * The handle may track an index that the commit does not update, e.g. one whose definition is registered while its
   * metadata partition is still being built, which gets no records.
   *
   * <p>An append handle that rolls over to a new log file reports each log file in its own write status. The file of a
   * write status read for an index the handle did not track is compared with the file slice before the commit only,
   * see {@link SecondaryIndexRecordGenerationUtils#convertWriteStatToSecondaryIndexRecords}, which matters only when
   * the same key is written to two log files of one commit.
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
    // The handle did not track the stats of an index of the commit when the write started before the index was created,
    // e.g. a concurrent writer, or when the handle tracks no secondary index stats. The changes the write made are then
    // read from the file it wrote and the file slice before it, the same way as without streaming metadata writes.
    for (String indexPartitionName : secondaryIndexPartitions) {
      if (!indexStats.coversSecondaryIndex(indexPartitionName) && writeStatus.getStat() != null && writeStatus.getStat().getPath() != null) {
        secondaryIndexRecords.addAll(SecondaryIndexRecordGenerationUtils.convertWriteStatToSecondaryIndexRecords(writeStatus.getStat(), instantTime,
            HoodieTableMetadataUtil.getHoodieIndexDefinition(indexPartitionName, dataMetaClient), dataMetaClient, dataWriteConfig, readerContextFactory, tableSchema));
      }
    }
    return secondaryIndexRecords;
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
