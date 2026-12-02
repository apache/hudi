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

package org.apache.hudi.common.table.view;

import org.apache.hudi.common.config.HoodieCommonConfig;
import org.apache.hudi.common.model.HoodieFileGroupId;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.util.collection.ExternalSpillableMap;
import org.apache.hudi.metadata.FileSystemBackedTableMetadata;
import org.apache.hudi.metadata.HoodieTableMetadata;

import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.apache.hudi.common.testutils.HoodieTestUtils.INSTANT_GENERATOR;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests spillable map based file system view {@link SpillableMapBasedFileSystemView}.
 */
public class TestSpillableMapBasedFileSystemView extends TestHoodieTableFileSystemView {

  @Override
  protected SyncableFileSystemView getFileSystemView(HoodieTimeline timeline) {
    HoodieTableMetadata tableMetadata = new FileSystemBackedTableMetadata(getEngineContext(), metaClient.getTableConfig(), metaClient.getStorage(),
        metaClient.getBasePath().toString());
    return new SpillableMapBasedFileSystemView(tableMetadata, metaClient, timeline, FileSystemViewStorageConfig.newBuilder()
        // pure disk base View
        .withStorageType(FileSystemViewStorageType.SPILLABLE_DISK).withMaxMemoryForView(0L).build(),
        HoodieCommonConfig.newBuilder().build());
  }

  @Test
  public void testReplacedFileGroupsTrackedPerPartitionWhenSpilled() throws Exception {
    SpillableMapBasedFileSystemView fsView = (SpillableMapBasedFileSystemView) getFileSystemView(metaClient.getActiveTimeline());
    HoodieInstant replace1 = INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.REPLACE_COMMIT_ACTION, "001");
    HoodieInstant replace2 = INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.REPLACE_COMMIT_ACTION, "002");
    HoodieFileGroupId fileGroup1 = new HoodieFileGroupId("p1", "fg1");
    HoodieFileGroupId fileGroup2 = new HoodieFileGroupId("p1", "fg2");
    HoodieFileGroupId fileGroup3 = new HoodieFileGroupId("p2", "fg3");
    Map<HoodieFileGroupId, HoodieInstant> replacedAtInstant1 = new HashMap<>();
    replacedAtInstant1.put(fileGroup1, replace1);
    replacedAtInstant1.put(fileGroup2, replace1);

    fsView.resetReplacedFileGroups(replacedAtInstant1);
    assertTrue(fsView.hasReplacedFilesInPartition("p1"));
    assertFalse(fsView.hasReplacedFilesInPartition("p2"));

    // Re-adding fileGroup1 must not count it twice.
    Map<HoodieFileGroupId, HoodieInstant> replacedAtInstant2 = new HashMap<>();
    replacedAtInstant2.put(fileGroup3, replace2);
    replacedAtInstant2.put(fileGroup1, replace1);
    fsView.addReplacedFileGroups(replacedAtInstant2);
    assertEquals(3, ((ExternalSpillableMap<?, ?>) fsView.fgIdToReplaceInstants).getDiskBasedMapNumEntries());
    assertTrue(fsView.hasReplacedFilesInPartition("p2"));

    fsView.removeReplacedFileIdsAtInstants(Collections.singleton("001"));
    assertFalse(fsView.hasReplacedFilesInPartition("p1"));
    assertTrue(fsView.hasReplacedFilesInPartition("p2"));
    assertFalse(fsView.getReplaceInstant(fileGroup1).isPresent());

    fsView.removeReplacedFileIdsAtInstants(Collections.singleton("002"));
    assertFalse(fsView.hasReplacedFilesInPartition("p2"));

    // A file group re-replaced at a later instant survives removal of the earlier one.
    fsView.resetReplacedFileGroups(replacedAtInstant1);
    fsView.addReplacedFileGroups(Collections.singletonMap(fileGroup1, replace2));
    fsView.removeReplacedFileIdsAtInstants(Collections.singleton("001"));
    assertTrue(fsView.hasReplacedFilesInPartition("p1"));
    assertTrue(fsView.getReplaceInstant(fileGroup1).isPresent());
    fsView.removeReplacedFileIdsAtInstants(Collections.singleton("002"));
    assertFalse(fsView.hasReplacedFilesInPartition("p1"));
    fsView.close();
  }
}
