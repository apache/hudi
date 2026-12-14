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

package org.apache.hudi.source;

import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.schema.internal.io.FileBasedInternalSchemaStorageManager;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.HoodieTableVersion;
import org.apache.hudi.common.table.read.CommittedInstants;
import org.apache.hudi.common.table.read.TableState;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.configuration.HadoopConfigurations;
import org.apache.hudi.configuration.OptionsResolver;
import org.apache.hudi.source.prune.ColumnStatsProbe;
import org.apache.hudi.source.prune.PartitionPruners;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.util.StreamerUtil;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import org.apache.flink.annotation.Internal;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.types.logical.RowType;

import java.io.Serializable;
import java.time.Duration;
import java.util.function.Function;

/**
 * Hudi source scan context for finding completed commits for streaming and incremental read.
 */
@Internal
@Getter
@Builder
@AllArgsConstructor
public class HoodieScanContext implements Serializable {
  private final Configuration conf;
  private final StoragePath path;
  private final RowType rowType;
  private final String startInstant;
  private final String endInstant;
  private final long maxCompactionMemoryInBytes;
  // max pending splits that are not assigned in split provider
  private final long maxPendingSplits;
  // skip compaction
  private final boolean skipCompaction;
  // skip clustering
  private final boolean skipClustering;
  // skip insert overwrite
  private final boolean skipInsertOverwrite;
  // cdc enabled
  private final boolean cdcEnabled;
  // With schema-on-read enabled, DataStream readers may need history. SQL can rule it out from the query schema.
  @Builder.Default
  private final boolean resolvesSchemaVersions = true;
  // is streaming mode
  private final boolean isStreaming;
  // Partition pruner
  private final PartitionPruners.PartitionPruner partitionPruner;
  // Column stats probe
  private final ColumnStatsProbe columnStatsProbe;
  // Partition bucket id function for bucket pruning
  private final Function<String, Integer> partitionBucketIdFunc;
  private final long limit;

  public Duration getScanInterval() {
    return Duration.ofSeconds(conf.get(FlinkOptions.READ_STREAMING_CHECK_INTERVAL));
  }

  /** A restored reader may own splits even when discovery has no new work or the enumerator's pool is empty. */
  public TableState loadCurrentReaderTableState() {
    return captureReaderTableState(StreamerUtil.createMetaClient(path.toString(), HadoopConfigurations.getHadoopConf(conf)));
  }

  public TableState captureReaderTableState(HoodieTableMetaClient metaClient) {
    return captureReaderTableState(metaClient, cdcEnabled, resolvesSchemaVersions && OptionsResolver.isSchemaEvolutionEnabled(conf));
  }

  /** Captures the table metadata needed by the readers of a single planning round. */
  public static TableState captureReaderTableState(HoodieTableMetaClient metaClient, boolean cdcEnabled, boolean captureSchemaHistory) {
    // A refresh can serve earlier pending or restored log splits as well as the batch just discovered.
    boolean needsCommittedInstants = metaClient.getTableConfig().getTableVersion().lesserThan(HoodieTableVersion.EIGHT)
        && (metaClient.getTableType() == HoodieTableType.MERGE_ON_READ || cdcEnabled);
    // Commit visibility is independent of the incremental range and skip filters on the splits.
    Option<CommittedInstants> committed = needsCommittedInstants
        ? Option.of(CommittedInstants.fromCommitsTimeline(metaClient.getCommitsTimeline())) : Option.empty();
    Option<String> schemaHistory = captureSchemaHistory
        ? Option.of(new FileBasedInternalSchemaStorageManager(metaClient).getHistorySchemaStr()) : Option.empty();
    return TableState.of(metaClient.getBasePath(), metaClient.getTableConfig(), committed, schemaHistory);
  }

}
