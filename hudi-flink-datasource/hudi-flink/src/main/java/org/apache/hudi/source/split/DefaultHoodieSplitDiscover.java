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

package org.apache.hudi.source.split;

import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.util.VisibleForTesting;
import org.apache.hudi.configuration.HadoopConfigurations;
import org.apache.hudi.source.HoodieScanContext;
import org.apache.hudi.source.IncrementalInputSplits;
import org.apache.hudi.util.StreamerUtil;

import org.apache.flink.core.fs.Path;
import org.apache.hadoop.conf.Configuration;

import javax.annotation.Nullable;

import java.time.Instant;
import java.util.Collection;
import java.util.Collections;
import java.util.Map;

/**
 * Default implementation of HoodieContinuousSplitDiscover.
 */
public class DefaultHoodieSplitDiscover implements HoodieContinuousSplitDiscover {
  private final HoodieScanContext scanContext;
  private final IncrementalInputSplits incrementalInputSplits;
  private final Configuration hadoopConf;
  private HoodieTableMetaClient metaClient;

  public DefaultHoodieSplitDiscover(
      HoodieScanContext scanContext) {
    this.scanContext = scanContext;
    this.hadoopConf = HadoopConfigurations.getHadoopConf(scanContext.getConf());
    this.incrementalInputSplits = IncrementalInputSplits.builder()
        .conf(scanContext.getConf())
        .path(new Path(scanContext.getPath().toUri()))
        .rowType(scanContext.getRowType())
        .maxCompactionMemoryInBytes(scanContext.getMaxCompactionMemoryInBytes())
        .skipCompaction(scanContext.isSkipCompaction())
        .skipClustering(scanContext.isSkipClustering())
        .skipInsertOverwrite(scanContext.isSkipInsertOverwrite())
        .partitionPruner(scanContext.getPartitionPruner()).build();
  }

  @Override
  public synchronized HoodieContinuousSplitBatch discoverSplits(String lastInstant) {
    if (metaClient != null) {
      // Reload before planning: even the timeline layout used for discovery comes from these properties.
      // The first poll that sees a table loads them in getOrCreateMetaClient instead.
      metaClient.reloadTableConfig();
    }
    HoodieTableMetaClient client = getOrCreateMetaClient();
    if (client == null) {
      return HoodieContinuousSplitBatch.EMPTY;
    }

    // inputHoodieSourceSplits reloads the client's timeline. Keep it pinned through capture, even if
    // an asynchronous read-lag calculation from a previous (paused) poll wants to refresh it.
    HoodieContinuousSplitBatch batch = incrementalInputSplits.inputHoodieSourceSplits(
        client, lastInstant, scanContext.isCdcEnabled());
    if (!batch.getSplits().isEmpty()) {
      batch.setReaderTableState(scanContext.captureReaderTableState(client, batch.getSplits()));
    }
    return batch;
  }

  @Override
  @Nullable
  public synchronized Instant getOldestUndiscovered(@Nullable String offset, boolean reloadTimeline) {
    HoodieTableMetaClient client = getOrCreateMetaClient();
    if (client == null || offset == null) {
      return null;
    }
    if (reloadTimeline) {
      client.reloadActiveTimeline();
    }
    return SplitReadLagUtils.getOldestUndiscovered(client, scanContext, offset);
  }

  @Override
  public synchronized Map<String, Instant> getSplitCompletionTimes(Collection<HoodieSourceSplit> splits) {
    HoodieTableMetaClient client = getOrCreateMetaClient();
    if (client == null || splits.isEmpty()) {
      return Collections.emptyMap();
    }
    return SplitReadLagUtils.getSplitCompletionTimes(client, splits);
  }

  @VisibleForTesting
  @Nullable
  HoodieTableMetaClient getOrCreateMetaClient() {
    if (metaClient == null && StreamerUtil.tableExists(scanContext.getPath().toString(), hadoopConf)) {
      metaClient = StreamerUtil.createMetaClient(scanContext.getPath().toString(), hadoopConf);
    }
    return metaClient;
  }
}
