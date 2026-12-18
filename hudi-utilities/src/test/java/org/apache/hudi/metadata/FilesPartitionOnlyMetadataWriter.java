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

package org.apache.hudi.metadata;

import org.apache.hudi.common.engine.HoodieEngineContext;
import org.apache.hudi.common.model.HoodieFailedWritesCleaningPolicy;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.metadata.index.model.IndexPartitionAndRecords;
import org.apache.hudi.storage.StorageConfiguration;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * Commits hand-built FILES partition records to the metadata table as one deltacommit, through the
 * writer's real tagging and upsert path, and touches no other metadata partition.
 */
public class FilesPartitionOnlyMetadataWriter extends SparkHoodieBackedTableMetadataWriter {

  public FilesPartitionOnlyMetadataWriter(StorageConfiguration<?> storageConf, HoodieWriteConfig writeConfig,
                                          HoodieEngineContext engineContext) {
    super(storageConf, writeConfig, HoodieFailedWritesCleaningPolicy.EAGER, engineContext, Option.empty());
  }

  /**
   * @param instantTime the deltacommit's instant; the data instant of the same time must complete
   *                    afterwards, or readers ignore the block
   * @param added       per data partition, the file names added, with their sizes
   * @param deleted     per data partition, the file names deleted
   */
  public void commitFilesChanges(String instantTime, Map<String, Map<String, Long>> added, Map<String, List<String>> deleted) {
    List<HoodieRecord> records = new ArrayList<>();
    Set<String> partitions = new TreeSet<>(added.keySet());
    partitions.addAll(deleted.keySet());
    for (String partition : partitions) {
      records.add(HoodieMetadataPayload.createPartitionFilesRecord(partition,
          added.getOrDefault(partition, Collections.emptyMap()), deleted.getOrDefault(partition, Collections.emptyList())));
    }
    commit(instantTime, Collections.singletonList(
        IndexPartitionAndRecords.of(MetadataPartitionType.FILES.getPartitionPath(), engineContext.parallelize(records, 1))));
  }
}
