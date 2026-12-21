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
import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.util.CompactionUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.collection.ExternalSpillableMap;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.metadata.FileSystemBackedTableMetadata;
import org.apache.hudi.metadata.HoodieTableMetadata;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Iterator;
import java.util.stream.Stream;

import static org.apache.hudi.common.testutils.HoodieTestUtils.INSTANT_GENERATOR;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Tests spillable map based file system view {@link SpillableMapBasedFileSystemView}.
 */
public class TestSpillableMapBasedFileSystemView extends TestHoodieTableFileSystemView {

  @Test
  void testFullSyncInterruptsPendingCompactionScan() {
    metaClient.getActiveTimeline().saveToCompactionRequested(INSTANT_GENERATOR.getCompactionRequestedInstant("002"),
        CompactionUtils.buildFromFileSlices(Arrays.asList(
            Pair.of("p", new FileSlice("p", "001", "file1")),
            Pair.of("p", new FileSlice("p", "001", "file2"))), Option.empty(), Option.empty()));
    HoodieTableMetadata metadata = new FileSystemBackedTableMetadata(getEngineContext(), metaClient.getTableConfig(),
        metaClient.getStorage(), metaClient.getBasePath().toString());
    FileSystemViewStorageConfig config = FileSystemViewStorageConfig.newBuilder()
        .withMaxMemoryForView(0L).withIncrementalTimelineSync(false).build();
    HoodieCommonConfig commonConfig = HoodieCommonConfig.newBuilder()
        .withSpillableDiskMapType(ExternalSpillableMap.DiskMapType.ROCKS_DB).build();
    try (SpillableMapBasedFileSystemView view = new SpillableMapBasedFileSystemView(metadata, metaClient,
        metaClient.reloadActiveTimeline().filterCompletedAndCompactionInstants(), config, commonConfig);
         Stream<?> scan = view.getPendingCompactionOperations()) {
      Iterator<?> iterator = scan.iterator();
      iterator.next();
      // Rebuild the view between reads without changing the timeline.
      view.sync();
      assertThrows(HoodieException.class, iterator::hasNext);
      assertEquals(2, view.getPendingCompactionOperations().count());
    }
  }

  @Override
  protected SyncableFileSystemView getFileSystemView(HoodieTimeline timeline) {
    HoodieTableMetadata tableMetadata = new FileSystemBackedTableMetadata(getEngineContext(), metaClient.getTableConfig(), metaClient.getStorage(),
        metaClient.getBasePath().toString());
    return new SpillableMapBasedFileSystemView(tableMetadata, metaClient, timeline, FileSystemViewStorageConfig.newBuilder()
        // pure disk base View
        .withStorageType(FileSystemViewStorageType.SPILLABLE_DISK).withMaxMemoryForView(0L).build(),
        HoodieCommonConfig.newBuilder().build());
  }
}
