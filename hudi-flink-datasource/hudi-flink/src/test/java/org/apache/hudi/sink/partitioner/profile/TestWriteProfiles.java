/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hudi.sink.partitioner.profile;

import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.HoodieWriteStat;
import org.apache.hudi.common.util.HoodieStorageUtils;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.hadoop.fs.HadoopFSUtils;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.StoragePathFilter;
import org.apache.hudi.storage.StoragePathInfo;

import org.apache.flink.core.fs.Path;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.File;
import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * Tests for {@link WriteProfiles#getFilesFromMetadata}.
 */
public class TestWriteProfiles {

  @TempDir
  File tempDir;

  @ParameterizedTest
  @ValueSource(ints = {-1, 2})
  void testKeepsLatestVersionOfEachFile(int listThreshold) throws IOException {
    createFiles("par1/f1_1-0-1_001.parquet", "par1/f1_1-0-1_002.parquet", "par1/f2_1-0-1_001.parquet",
        "par2/f3_1-0-1_002.parquet");
    List<HoodieCommitMetadata> metadataList = Arrays.asList(
        commit(stat("par1", "f1", "f1_1-0-1_001.parquet"), stat("par1", "f2", "f2_1-0-1_001.parquet")),
        commit(stat("par1", "f1", "f1_1-0-1_002.parquet"), stat("par2", "f3", "f3_1-0-1_002.parquet")));

    List<StoragePathInfo> files = WriteProfiles.getFilesFromMetadata(
        new Path(tempDir.getAbsolutePath()), new Configuration(), metadataList,
        HoodieTableType.COPY_ON_WRITE, true, partition -> true, listThreshold, 2);

    assertEquals(Arrays.asList("par1/f1_1-0-1_002.parquet", "par1/f2_1-0-1_001.parquet", "par2/f3_1-0-1_002.parquet"),
        relativePaths(files));
  }

  @ParameterizedTest
  @ValueSource(ints = {-1, 2})
  void testPartitionFilterSkipsPrunedPartitionsBeforeExistenceCheck(int listThreshold) throws IOException {
    createFiles("par1/f1_1-0-1_001.parquet", "par1/f2_1-0-1_001.parquet");
    // par2 files are missing, but par2 is pruned by partitionFilter so bounded read must not return null.
    List<HoodieCommitMetadata> metadataList = Collections.singletonList(
        commit(
            stat("par1", "f1", "f1_1-0-1_001.parquet"),
            stat("par1", "f2", "f2_1-0-1_001.parquet"),
            stat("par2", "f3", "f3_1-0-1_001.parquet"),
            stat("par2", "f4", "f4_1-0-1_001.parquet")));

    List<StoragePathInfo> files = WriteProfiles.getFilesFromMetadata(
        new Path(tempDir.getAbsolutePath()), new Configuration(), metadataList,
        HoodieTableType.COPY_ON_WRITE, false, "par1"::equals, listThreshold, 2);

    assertEquals(Arrays.asList("par1/f1_1-0-1_001.parquet", "par1/f2_1-0-1_001.parquet"),
        relativePaths(files));
  }

  @ParameterizedTest
  @ValueSource(ints = {-1, 2})
  void testNewestPresentAndOlderMissingDoesNotTriggerFallback(int listThreshold) throws IOException {
    // Only the latest version of f1 exists; its older version was cleaned.
    createFiles("par1/f1_1-0-1_002.parquet", "par1/f2_1-0-1_002.parquet");
    List<HoodieCommitMetadata> metadataList = Arrays.asList(
        commit(stat("par1", "f1", "f1_1-0-1_001.parquet"), stat("par1", "f2", "f2_1-0-1_001.parquet")),
        commit(stat("par1", "f1", "f1_1-0-1_002.parquet"), stat("par1", "f2", "f2_1-0-1_002.parquet")));

    List<StoragePathInfo> streamingFiles = WriteProfiles.getFilesFromMetadata(
        new Path(tempDir.getAbsolutePath()), new Configuration(), metadataList,
        HoodieTableType.COPY_ON_WRITE, true, partition -> true, listThreshold, 2);
    List<StoragePathInfo> batchFiles = WriteProfiles.getFilesFromMetadata(
        new Path(tempDir.getAbsolutePath()), new Configuration(), metadataList,
        HoodieTableType.COPY_ON_WRITE, false, partition -> true, listThreshold, 2);

    List<String> expected = Arrays.asList("par1/f1_1-0-1_002.parquet", "par1/f2_1-0-1_002.parquet");
    assertEquals(expected, relativePaths(streamingFiles));
    assertEquals(expected, relativePaths(batchFiles));
  }

  @ParameterizedTest
  @ValueSource(ints = {-1, 2})
  void testNewestMissingAndOlderPresentRespectsIgnoreMissingFilesMode(int listThreshold) throws IOException {
    // f1_002 is missing while older f1_001 still exists; f2_002 exists so par1 meets listThreshold.
    createFiles("par1/f1_1-0-1_001.parquet", "par1/f2_1-0-1_002.parquet");
    List<HoodieCommitMetadata> metadataList = Arrays.asList(
        commit(stat("par1", "f1", "f1_1-0-1_001.parquet")),
        commit(stat("par1", "f1", "f1_1-0-1_002.parquet"), stat("par1", "f2", "f2_1-0-1_002.parquet")));

    List<StoragePathInfo> streamingFiles = WriteProfiles.getFilesFromMetadata(
        new Path(tempDir.getAbsolutePath()), new Configuration(), metadataList,
        HoodieTableType.COPY_ON_WRITE, true, partition -> true, listThreshold, 2);
    assertEquals(Arrays.asList("par1/f1_1-0-1_001.parquet", "par1/f2_1-0-1_002.parquet"),
        relativePaths(streamingFiles));

    List<StoragePathInfo> batchFiles = WriteProfiles.getFilesFromMetadata(
        new Path(tempDir.getAbsolutePath()), new Configuration(), metadataList,
        HoodieTableType.COPY_ON_WRITE, false, partition -> true, listThreshold, 2);
    assertNull(batchFiles);
  }

  @ParameterizedTest
  @ValueSource(ints = {-1, 2})
  void testRemovedDirectoryRespectsIgnoreMissingFilesMode(int listThreshold) throws IOException {
    // par1 does not exist at all; par2 exists.
    createFiles("par2/f3_1-0-1_001.parquet", "par2/f4_1-0-1_001.parquet");
    List<HoodieCommitMetadata> metadataList = Collections.singletonList(
        commit(
            stat("par1", "f1", "f1_1-0-1_001.parquet"),
            stat("par1", "f2", "f2_1-0-1_001.parquet"),
            stat("par2", "f3", "f3_1-0-1_001.parquet"),
            stat("par2", "f4", "f4_1-0-1_001.parquet")));

    List<StoragePathInfo> streamingFiles = WriteProfiles.getFilesFromMetadata(
        new Path(tempDir.getAbsolutePath()), new Configuration(), metadataList,
        HoodieTableType.COPY_ON_WRITE, true, partition -> true, listThreshold, 2);
    assertEquals(Arrays.asList("par2/f3_1-0-1_001.parquet", "par2/f4_1-0-1_001.parquet"),
        relativePaths(streamingFiles));

    List<StoragePathInfo> batchFiles = WriteProfiles.getFilesFromMetadata(
        new Path(tempDir.getAbsolutePath()), new Configuration(), metadataList,
        HoodieTableType.COPY_ON_WRITE, false, partition -> true, listThreshold, 2);
    assertNull(batchFiles);
  }

  @ParameterizedTest
  @ValueSource(ints = {-1, 2})
  void testMergeOnReadBaseAndLogFiles(int listThreshold) throws IOException {
    createFiles(
        "par1/f1_1-0-1_001.parquet",
        "par1/.f1_001.log.1_1-0-1",
        "par1/.f1_001.log.2_1-0-1");
    List<HoodieCommitMetadata> metadataList = Arrays.asList(
        commit(
            stat("par1", "f1", "f1_1-0-1_001.parquet"),
            stat("par1", "f1", ".f1_001.log.1_1-0-1")),
        commit(
            stat("par1", "f1", ".f1_001.log.2_1-0-1"),
            stat("par1", "f1", ".f1_001.log.3_1-0-1")));

    List<StoragePathInfo> streamingFiles = WriteProfiles.getFilesFromMetadata(
        new Path(tempDir.getAbsolutePath()), new Configuration(), metadataList,
        HoodieTableType.MERGE_ON_READ, true, partition -> true, listThreshold, 2);
    assertEquals(
        Arrays.asList("par1/.f1_001.log.1_1-0-1", "par1/.f1_001.log.2_1-0-1", "par1/f1_1-0-1_001.parquet"),
        relativePaths(streamingFiles));

    List<StoragePathInfo> batchFiles = WriteProfiles.getFilesFromMetadata(
        new Path(tempDir.getAbsolutePath()), new Configuration(), metadataList,
        HoodieTableType.MERGE_ON_READ, false, partition -> true, listThreshold, 2);
    assertNull(batchFiles);
  }

  @ParameterizedTest
  @EnumSource(HoodieTableType.class)
  void testListingThresholdCountsValidFilesAcrossCommits(HoodieTableType type) throws IOException {
    createFiles("p/a_1-0-1_001.parquet", "p/b_1-0-1_002.parquet");
    HoodieWriteStat invalid = stat("p", "z", "z_1-0-1_002.parquet");
    invalid.setFileSizeInBytes(0);
    List<HoodieCommitMetadata> commits = Arrays.asList(
        commit(stat("p", "a", "a_1-0-1_001.parquet")),
        commit(stat("p", "b", "b_1-0-1_002.parquet"), stat("p", "z", "z_1-0-1_002.parquet"), invalid));
    Path base = new Path(tempDir.getAbsolutePath());
    Configuration conf = new Configuration();
    HoodieStorage storage = Mockito.spy(
        HoodieStorageUtils.getStorage(base.toString(), HadoopFSUtils.getStorageConf(conf)));
    try (MockedStatic<HoodieStorageUtils> factory = mockStatic(HoodieStorageUtils.class)) {
      factory.when(() -> HoodieStorageUtils.getStorage(anyString(), any())).thenReturn(storage);
      for (int threshold : new int[] {2, 3}) {
        assertEquals(Arrays.asList("p/a_1-0-1_001.parquet", "p/b_1-0-1_002.parquet"),
            relativePaths(WriteProfiles.getFilesFromMetadata(base, conf, commits, type, false, p -> true, threshold, 1)));
      }
      // Threshold two lists once. Threshold three stats the two valid files individually.
      verify(storage).listDirectEntries(any(StoragePath.class), any(StoragePathFilter.class));
      verify(storage, times(2)).getPathInfo(any(StoragePath.class));
    }
  }

  @Test
  void testEmptyMetadataReturnsEmptyList() {
    List<StoragePathInfo> files = WriteProfiles.getFilesFromMetadata(
        new Path(tempDir.getAbsolutePath()), new Configuration(), Collections.emptyList(),
        HoodieTableType.COPY_ON_WRITE, true, partition -> true, 2, 2);
    assertEquals(Collections.emptyList(), files);
  }

  @Test
  void testDoesNotProbeObsoleteCowVersionWhenNewestExistsBelowThreshold() throws IOException {
    createFiles("par1/f1_1-0-1_002.parquet");
    List<HoodieCommitMetadata> metadataList = Arrays.asList(
        commit(stat("par1", "f1", "f1_1-0-1_001.parquet")),
        commit(stat("par1", "f1", "f1_1-0-1_002.parquet")));

    Configuration hadoopConf = new Configuration();
    HoodieStorage spyStorage = Mockito.spy(
        HoodieStorageUtils.getStorage(tempDir.getAbsolutePath(), HadoopFSUtils.getStorageConf(hadoopConf)));
    StoragePath obsoletePath = new StoragePath(
        new Path(tempDir.getAbsolutePath()).toString(), "par1/f1_1-0-1_001.parquet");
    doThrow(new IOException("I/O error on obsolete file")).when(spyStorage).getPathInfo(obsoletePath);

    try (MockedStatic<HoodieStorageUtils> storageUtils = mockStatic(HoodieStorageUtils.class)) {
      storageUtils.when(() -> HoodieStorageUtils.getStorage(anyString(), any())).thenReturn(spyStorage);
      List<StoragePathInfo> files = WriteProfiles.getFilesFromMetadata(
          new Path(tempDir.getAbsolutePath()), hadoopConf, metadataList,
          HoodieTableType.COPY_ON_WRITE, true, partition -> true, 5, 2);

      assertEquals(Collections.singletonList("par1/f1_1-0-1_002.parquet"), relativePaths(files));
      verify(spyStorage, never()).getPathInfo(obsoletePath);
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 5})
  void testBoundedReadProcessesMissingFileAndIOExceptionInCommitOrder(int listThreshold) throws IOException {
    // Commit 1 (older) has f2 in par2 whose check throws IOException; commit 2 (newer) has missing f1 in par1.
    List<HoodieCommitMetadata> missingFirstMetadata = Arrays.asList(
        commit(stat("par2", "f2", "f2_1-0-1_001.parquet")),
        commit(stat("par1", "f1", "f1_1-0-1_002.parquet")));
    // Reverse: commit 2 (newer) has failing f2 in par2; commit 1 (older) has missing f1 in par1.
    List<HoodieCommitMetadata> errorFirstMetadata = Arrays.asList(
        commit(stat("par1", "f1", "f1_1-0-1_001.parquet")),
        commit(stat("par2", "f2", "f2_1-0-1_002.parquet")));

    Configuration hadoopConf = new Configuration();
    HoodieStorage spyStorage = Mockito.spy(
        HoodieStorageUtils.getStorage(tempDir.getAbsolutePath(), HadoopFSUtils.getStorageConf(hadoopConf)));
    StoragePath par2Dir = new StoragePath(new Path(tempDir.getAbsolutePath()).toString(), "par2");
    StoragePath failingPath1 = new StoragePath(par2Dir, "f2_1-0-1_001.parquet");
    StoragePath failingPath2 = new StoragePath(par2Dir, "f2_1-0-1_002.parquet");
    doThrow(new IOException("Listing error")).when(spyStorage)
        .listDirectEntries(eq(par2Dir), any(StoragePathFilter.class));
    doThrow(new IOException("GetPathInfo error")).when(spyStorage).getPathInfo(failingPath1);
    doThrow(new IOException("GetPathInfo error")).when(spyStorage).getPathInfo(failingPath2);

    try (MockedStatic<HoodieStorageUtils> storageUtils = mockStatic(HoodieStorageUtils.class)) {
      storageUtils.when(() -> HoodieStorageUtils.getStorage(anyString(), any())).thenReturn(spyStorage);
      assertNull(WriteProfiles.getFilesFromMetadata(
          new Path(tempDir.getAbsolutePath()), hadoopConf, missingFirstMetadata,
          HoodieTableType.COPY_ON_WRITE, false, partition -> true, listThreshold, 2));
      assertThrows(HoodieException.class, () -> WriteProfiles.getFilesFromMetadata(
          new Path(tempDir.getAbsolutePath()), hadoopConf, errorFirstMetadata,
          HoodieTableType.COPY_ON_WRITE, false, partition -> true, listThreshold, 2));
    }
  }

  @Test
  void testBoundedReadStopsEarlyAfterFirstMissingCandidate() throws IOException {
    // Newest commit has a missing file; older commits have existing files across other directories.
    createFiles("par2/f2_1-0-1_001.parquet", "par3/f3_1-0-1_001.parquet", "par4/f4_1-0-1_001.parquet");
    List<HoodieCommitMetadata> metadataList = Arrays.asList(
        commit(stat("par4", "f4", "f4_1-0-1_001.parquet")),
        commit(stat("par3", "f3", "f3_1-0-1_001.parquet")),
        commit(stat("par2", "f2", "f2_1-0-1_001.parquet")),
        commit(stat("par1", "f1", "f1_1-0-1_002.parquet")));

    Configuration hadoopConf = new Configuration();
    HoodieStorage spyStorage = Mockito.spy(
        HoodieStorageUtils.getStorage(tempDir.getAbsolutePath(), HadoopFSUtils.getStorageConf(hadoopConf)));

    try (MockedStatic<HoodieStorageUtils> storageUtils = mockStatic(HoodieStorageUtils.class)) {
      storageUtils.when(() -> HoodieStorageUtils.getStorage(anyString(), any())).thenReturn(spyStorage);
      assertNull(WriteProfiles.getFilesFromMetadata(
          new Path(tempDir.getAbsolutePath()), hadoopConf, metadataList,
          HoodieTableType.COPY_ON_WRITE, false, partition -> true, 5, 1));
      verify(spyStorage, times(1)).getPathInfo(any(StoragePath.class));
      verify(spyStorage, never()).listDirectEntries(any(StoragePath.class), any(StoragePathFilter.class));
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {-1, 1, 5})
  void testBoundedMorDoesNotResolveOlderMountAfterNewerMiss(int threshold) {
    Configuration conf = new Configuration();
    Path base = new Path(tempDir.getAbsolutePath());
    HoodieStorage storage = Mockito.spy(
        HoodieStorageUtils.getStorage(base.toString(), HadoopFSUtils.getStorageConf(conf)));
    StoragePath older = new StoragePath(base.toString(), "old/a_1-0-1_001.parquet");
    doThrow(new IllegalArgumentException("Older mount unavailable")).when(storage).getDefaultBlockSize(older);
    List<HoodieCommitMetadata> commits = Arrays.asList(
        commit(stat("old", "a", older.getName())), commit(stat("new", "b", "b_1-0-1_002.parquet")));
    try (MockedStatic<HoodieStorageUtils> factory = mockStatic(HoodieStorageUtils.class)) {
      factory.when(() -> HoodieStorageUtils.getStorage(anyString(), any())).thenReturn(storage);
      assertNull(WriteProfiles.getFilesFromMetadata(
          base, conf, commits, HoodieTableType.MERGE_ON_READ, false, p -> true, threshold, 2));
      verify(storage, never()).getDefaultBlockSize(older);
    }
  }

  @Test
  void testStreamingMorChecksRepeatedMissingLogOnce() throws IOException {
    Configuration conf = new Configuration();
    Path base = new Path(tempDir.getAbsolutePath());
    HoodieStorage storage = Mockito.spy(
        HoodieStorageUtils.getStorage(base.toString(), HadoopFSUtils.getStorageConf(conf)));
    HoodieCommitMetadata commit = commit(stat("p", "f", ".f_001.log.1_1-0-1"));
    try (MockedStatic<HoodieStorageUtils> factory = mockStatic(HoodieStorageUtils.class)) {
      factory.when(() -> HoodieStorageUtils.getStorage(anyString(), any())).thenReturn(storage);
      assertEquals(Collections.emptyList(), WriteProfiles.getFilesFromMetadata(
          base, conf, Arrays.asList(commit, commit), HoodieTableType.MERGE_ON_READ, true, p -> true, 2, 2));
      verify(storage).getPathInfo(new StoragePath(base.toString(), "p/.f_001.log.1_1-0-1"));
    }
  }

  @Test
  void testStreamingCowMultipleMissingVersionsBelowThresholdFallsBackToOldest() throws IOException {
    createFiles("par1/f1_1-0-1_001.parquet");
    List<HoodieCommitMetadata> metadataList = Arrays.asList(
        commit(stat("par1", "f1", "f1_1-0-1_001.parquet")),
        commit(stat("par1", "f1", "f1_1-0-1_002.parquet")),
        commit(stat("par1", "f1", "f1_1-0-1_003.parquet")),
        commit(stat("par1", "f1", "f1_1-0-1_004.parquet")));

    Configuration hadoopConf = new Configuration();
    HoodieStorage spyStorage = Mockito.spy(
        HoodieStorageUtils.getStorage(tempDir.getAbsolutePath(), HadoopFSUtils.getStorageConf(hadoopConf)));

    try (MockedStatic<HoodieStorageUtils> storageUtils = mockStatic(HoodieStorageUtils.class)) {
      storageUtils.when(() -> HoodieStorageUtils.getStorage(anyString(), any())).thenReturn(spyStorage);
      List<StoragePathInfo> files = WriteProfiles.getFilesFromMetadata(
          new Path(tempDir.getAbsolutePath()), hadoopConf, metadataList,
          HoodieTableType.COPY_ON_WRITE, true, partition -> true, 2, 1);

      assertEquals(Collections.singletonList("par1/f1_1-0-1_001.parquet"), relativePaths(files));
      verify(spyStorage, never()).listDirectEntries(any(StoragePath.class), any(StoragePathFilter.class));
      verify(spyStorage, times(4)).getPathInfo(any(StoragePath.class));
    }
  }

  @Test
  void testStreamingCowFallbackListsDirectoryOnceAcrossRounds() throws IOException {
    // Only older versions exist in par1; both newest versions were cleaned.
    createFiles("par1/a_1-0-1_001.parquet", "par1/b_1-0-1_001.parquet");
    // par2 exists but all four versions were cleaned -> empty listing is cached too.
    new File(tempDir, "par2").mkdirs();

    List<HoodieCommitMetadata> metadataList = Arrays.asList(
        commit(
            stat("par1", "a", "a_1-0-1_001.parquet"),
            stat("par1", "b", "b_1-0-1_001.parquet"),
            stat("par2", "c", "c_1-0-1_001.parquet"),
            stat("par2", "d", "d_1-0-1_001.parquet")),
        commit(
            stat("par1", "a", "a_1-0-1_002.parquet"),
            stat("par1", "b", "b_1-0-1_002.parquet"),
            stat("par2", "c", "c_1-0-1_002.parquet"),
            stat("par2", "d", "d_1-0-1_002.parquet")));

    Configuration hadoopConf = new Configuration();
    HoodieStorage spyStorage = Mockito.spy(
        HoodieStorageUtils.getStorage(tempDir.getAbsolutePath(), HadoopFSUtils.getStorageConf(hadoopConf)));
    StoragePath par1Dir = new StoragePath(new Path(tempDir.getAbsolutePath()).toString(), "par1");
    StoragePath par2Dir = new StoragePath(new Path(tempDir.getAbsolutePath()).toString(), "par2");

    try (MockedStatic<HoodieStorageUtils> storageUtils = mockStatic(HoodieStorageUtils.class)) {
      storageUtils.when(() -> HoodieStorageUtils.getStorage(anyString(), any())).thenReturn(spyStorage);
      List<StoragePathInfo> files = WriteProfiles.getFilesFromMetadata(
          new Path(tempDir.getAbsolutePath()), hadoopConf, metadataList,
          HoodieTableType.COPY_ON_WRITE, true, partition -> true, 2, 2);

      assertEquals(Arrays.asList("par1/a_1-0-1_001.parquet", "par1/b_1-0-1_001.parquet"), relativePaths(files));
      verify(spyStorage, times(1)).listDirectEntries(eq(par1Dir), any(StoragePathFilter.class));
      verify(spyStorage, times(1)).listDirectEntries(eq(par2Dir), any(StoragePathFilter.class));
      verify(spyStorage, never()).getPathInfo(any(StoragePath.class));
    }
  }

  private void createFiles(String... relativePaths) throws IOException {
    for (String relativePath : relativePaths) {
      File file = new File(tempDir, relativePath);
      file.getParentFile().mkdirs();
      file.createNewFile();
    }
  }

  private static HoodieCommitMetadata commit(HoodieWriteStat... stats) {
    HoodieCommitMetadata metadata = new HoodieCommitMetadata();
    for (HoodieWriteStat stat : stats) {
      metadata.addWriteStat(stat.getPartitionPath(), stat);
    }
    return metadata;
  }

  private static HoodieWriteStat stat(String partition, String fileId, String fileName) {
    HoodieWriteStat stat = new HoodieWriteStat();
    stat.setPartitionPath(partition);
    stat.setFileId(fileId);
    stat.setPath(partition + "/" + fileName);
    stat.setFileSizeInBytes(100);
    return stat;
  }

  private List<String> relativePaths(List<StoragePathInfo> files) {
    String basePath = new Path(tempDir.getAbsolutePath()).toUri().getPath() + "/";
    return files.stream()
        .map(file -> file.getPath().toUri().getPath().substring(basePath.length()))
        .sorted()
        .collect(Collectors.toList());
  }
}
