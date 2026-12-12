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

package org.apache.hudi.utilities.util.recordindex;

import org.apache.hudi.client.SparkRDDWriteClient;
import org.apache.hudi.client.WriteStatus;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.HoodieTableVersion;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.metadata.HoodieTableMetadata;
import org.apache.hudi.metadata.HoodieTableMetadataUtil;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.testutils.HoodieSparkClientTestBase;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.hudi.testutils.Assertions.assertNoWriteErrors;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TestRecordIndexValidInstants extends HoodieSparkClientTestBase {

  private HoodieWriteConfig config(boolean metadata, boolean recordIndex, int tableVersion) {
    return getConfigBuilder()
        .withWriteTableVersion(tableVersion)
        .withMetadataConfig(HoodieMetadataConfig.newBuilder()
            .enable(metadata)
            .withEnableGlobalRecordLevelIndex(recordIndex)
            .build())
        .build();
  }

  private HoodieWriteConfig rliConfig() {
    return config(true, true, HoodieTableVersion.current().versionCode());
  }

  private String commit(HoodieWriteConfig cfg) {
    try (SparkRDDWriteClient client = getHoodieWriteClient(cfg)) {
      String instant = client.startCommit();
      List<HoodieRecord> records = dataGen.generateInserts(instant, 10);
      List<WriteStatus> statuses = client.insert(jsc.parallelize(records, 1), instant).collect();
      assertNoWriteErrors(statuses);
      client.commit(instant, jsc.parallelize(statuses));
      return instant;
    }
  }

  private HoodieTableMetaClient metadataMetaClient() {
    return HoodieTableMetaClient.builder()
        .setConf(metaClient.getStorageConf().newInstance())
        .setBasePath(HoodieTableMetadata.getMetadataTableBasePath(metaClient.getBasePath()))
        .build();
  }

  private Set<String> completedMdtDeltaCommits() {
    return metadataMetaClient().getActiveTimeline().getDeltaCommitTimeline().filterCompletedInstants()
        .getInstantsAsStream().map(HoodieInstant::requestedTime).collect(Collectors.toSet());
  }

  @Test
  void excludesDeltacommitOfWriteRequestedAfterPin() {
    String beforePin = commit(rliConfig());
    HoodieTimeline pin = metaClient.reloadActiveTimeline();
    String afterPin = commit(rliConfig());
    metaClient.reloadActiveTimeline();
    HoodieTableMetaClient mdt = metadataMetaClient();

    assertTrue(completedMdtDeltaCommits().contains(afterPin));
    assertTrue(HoodieTableMetadataUtil.getValidInstantTimestamps(metaClient, mdt).contains(afterPin),
        "the stock utility admits the post-pin write; that is the gap this set closes");
    Set<String> valid = RecordIndexValidInstants.forPinnedDataTimeline(pin, metaClient, mdt);
    assertTrue(valid.contains(beforePin));
    assertFalse(valid.contains(afterPin));
  }

  @Test
  void excludesInflightDataInstant() throws Exception {
    commit(rliConfig());
    String failed = commit(rliConfig());
    // Leave the MDT deltacommit complete while the data instant reads as inflight.
    HoodieInstant completed = metaClient.reloadActiveTimeline().filterCompletedInstants()
        .filter(i -> i.requestedTime().equals(failed)).firstInstant().get();
    metaClient.getStorage().deleteFile(new StoragePath(metaClient.getTimelinePath(),
        metaClient.getInstantFileNameGenerator().getFileName(completed)));
    HoodieTimeline pin = metaClient.reloadActiveTimeline();
    assertTrue(pin.filterInflightsAndRequested().containsInstant(failed));
    assertTrue(completedMdtDeltaCommits().contains(failed));

    assertFalse(RecordIndexValidInstants.forPinnedDataTimeline(pin, metaClient, metadataMetaClient()).contains(failed));
  }

  @Test
  void includesInitialisationDeltacommits() throws Exception {
    HoodieTableConfig tableConfig = metaClient.getTableConfig();
    tableConfig.setTableVersion(HoodieTableVersion.SIX);
    initMetaClient(HoodieTableType.COPY_ON_WRITE, tableConfig.getProps());
    String noMdt = commit(config(false, false, HoodieTableVersion.SIX.versionCode()));
    // Enabling FILES and RLI together on an existing table initialises them at <noMdt>010 and <noMdt>011.
    commit(config(true, true, HoodieTableVersion.SIX.versionCode()));
    HoodieTimeline pin = metaClient.reloadActiveTimeline();
    String rliInit = noMdt + "011";
    assertTrue(completedMdtDeltaCommits().contains(rliInit), "MDT deltacommits: " + completedMdtDeltaCommits());
    assertFalse(pin.containsInstant(rliInit));

    Set<String> valid = RecordIndexValidInstants.forPinnedDataTimeline(pin, metaClient, metadataMetaClient());
    assertTrue(valid.contains(rliInit));
    assertTrue(valid.containsAll(completedMdtDeltaCommits()));
  }

  @Test
  void includesDeltacommitOfInstantArchivedBeforePin() {
    String archived = commit(rliConfig());
    String active = commit(rliConfig());
    // A pin that starts after the first commit stands in for one taken once that commit was archived.
    HoodieTimeline pin = metaClient.reloadActiveTimeline().findInstantsAfter(archived);
    assertFalse(pin.containsInstant(archived));
    assertTrue(pin.isBeforeTimelineStarts(archived));

    Set<String> valid = RecordIndexValidInstants.forPinnedDataTimeline(pin, metaClient, metadataMetaClient());
    assertTrue(valid.contains(archived));
    assertTrue(valid.contains(active));
  }

  @Test
  void excludesPendingInstantOlderThanEveryCompletedInstant() throws Exception {
    String pending = commit(rliConfig());
    commit(rliConfig());
    HoodieInstant completed = metaClient.reloadActiveTimeline().filterCompletedInstants()
        .filter(i -> i.requestedTime().equals(pending)).firstInstant().get();
    metaClient.getStorage().deleteFile(new StoragePath(metaClient.getTimelinePath(),
        metaClient.getInstantFileNameGenerator().getFileName(completed)));
    HoodieTimeline pin = metaClient.reloadActiveTimeline();
    // Older than the first completed instant, yet a pending instant still marks the timeline start.
    assertTrue(pin.filterCompletedInstants().isBeforeTimelineStarts(pending));
    assertFalse(pin.isBeforeTimelineStarts(pending));
    assertTrue(completedMdtDeltaCommits().contains(pending));

    assertFalse(RecordIndexValidInstants.forPinnedDataTimeline(pin, metaClient, metadataMetaClient()).contains(pending));
  }

  @Test
  void matchesUtilityWhenTimelineStable() throws Exception {
    commit(rliConfig());
    commit(rliConfig());
    HoodieWriteConfig cfg = rliConfig();
    try (SparkRDDWriteClient client = getHoodieWriteClient(cfg)) {
      String rolledBack = client.startCommit();
      List<WriteStatus> statuses = client.insert(jsc.parallelize(dataGen.generateInserts(rolledBack, 10), 1), rolledBack).collect();
      assertNoWriteErrors(statuses);
      client.rollback(rolledBack);
    }
    commit(rliConfig());
    HoodieTimeline pin = metaClient.reloadActiveTimeline();
    assertFalse(pin.getRollbackTimeline().filterCompletedInstants().empty());
    HoodieTableMetaClient mdt = metadataMetaClient();

    assertEquals(HoodieTableMetadataUtil.getValidInstantTimestamps(metaClient, mdt),
        RecordIndexValidInstants.forPinnedDataTimeline(pin, metaClient, mdt));
  }
}
