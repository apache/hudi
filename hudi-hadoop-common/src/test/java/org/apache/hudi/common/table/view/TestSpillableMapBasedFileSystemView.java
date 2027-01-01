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
import org.apache.hudi.common.model.HoodieFileGroupId;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.testutils.CompactionTestUtils;
import org.apache.hudi.common.util.CompactionUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.collection.ExternalSpillableMap;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.metadata.FileSystemBackedTableMetadata;
import org.apache.hudi.metadata.HoodieTableMetadata;

import org.junit.jupiter.api.Test;
import org.rocksdb.RocksDB;

import java.lang.reflect.Field;
import java.util.Arrays;
import java.util.Iterator;
import java.util.stream.Stream;

import static org.apache.hudi.common.testutils.HoodieTestUtils.INSTANT_GENERATOR;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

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
    return getFileSystemView(timeline, HoodieCommonConfig.newBuilder().build());
  }

  private SpillableMapBasedFileSystemView getFileSystemView(HoodieTimeline timeline, HoodieCommonConfig commonConfig) {
    HoodieTableMetadata tableMetadata = new FileSystemBackedTableMetadata(getEngineContext(), metaClient.getTableConfig(), metaClient.getStorage(),
        metaClient.getBasePath().toString());
    return new SpillableMapBasedFileSystemView(tableMetadata, metaClient, timeline, FileSystemViewStorageConfig.newBuilder()
        .withStorageType(FileSystemViewStorageType.SPILLABLE_DISK).withMaxMemoryForView(0L).withIncrementalTimelineSync(false).build(), commonConfig);
  }

  @Test
  void testCloseReleasesPendingCompactionRocksDBAfterFullSync() throws Exception {
    CompactionTestUtils.scheduleCompaction(metaClient, "002",
        CompactionTestUtils.createCompactionPlan(metaClient, "001", "002", 1, false, false));
    HoodieCommonConfig config = HoodieCommonConfig.newBuilder()
        .withSpillableDiskMapType(ExternalSpillableMap.DiskMapType.ROCKS_DB).build();
    RocksDB replacement;
    try (SpillableMapBasedFileSystemView view = getFileSystemView(metaClient.reloadActiveTimeline(), config)) {
      RocksDB original = pendingCompactionDB(view);
      assertTrue(original.isOwningHandle());
      view.sync();
      assertFalse(original.isOwningHandle());
      replacement = pendingCompactionDB(view);
      assertTrue(replacement.isOwningHandle());
    }
    assertFalse(replacement.isOwningHandle(), "Closing the view must release the RocksDB opened by full sync");
  }

  @Test
  void testCloseContinuesAfterSpillableMapFailure() {
    SpillableMapBasedFileSystemView view = (SpillableMapBasedFileSystemView) fsView;
    ExternalSpillableMap<HoodieFileGroupId, HoodieInstant> clustering = mock();
    ExternalSpillableMap<HoodieFileGroupId, HoodieInstant> replaceInstants = mock();
    view.fgIdToPendingClustering = clustering;
    view.fgIdToReplaceInstants = replaceInstants;
    RuntimeException failure = new RuntimeException("Failed to close clustering map");
    doAnswer(invocation -> {
      assertTrue(view.writeLock.isHeldByCurrentThread());
      throw failure;
    }).when(clustering).close();

    HoodieException thrown = assertThrows(HoodieException.class, view::close);
    assertSame(failure, thrown.getCause());
    verify(replaceInstants).close();
    assertTrue(view.isClosed());
    assertNull(view.fgIdToReplaceInstants);
  }

  private static RocksDB pendingCompactionDB(SpillableMapBasedFileSystemView view) throws ReflectiveOperationException {
    Object diskMap = readField(view.fgIdToPendingCompaction, "diskBasedMap");
    Object dao = readField(diskMap, "rocksDb");
    return (RocksDB) readField(dao, "rocksDB");
  }

  private static Object readField(Object target, String name) throws ReflectiveOperationException {
    Field field = target.getClass().getDeclaredField(name);
    field.setAccessible(true);
    return field.get(target);
  }
}
