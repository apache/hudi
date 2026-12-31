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

import org.apache.hudi.common.data.HoodieListData;
import org.apache.hudi.common.engine.HoodieLocalEngineContext;
import org.apache.hudi.common.model.HoodiePartitionMetadata;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.testutils.HoodieCommonTestHarness;
import org.apache.hudi.common.testutils.HoodieTestTable;
import org.apache.hudi.common.util.HoodieStorageUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.exception.HoodieMetadataException;
import org.apache.hudi.hadoop.fs.HadoopFSUtils;
import org.apache.hudi.hadoop.fs.RecordingLocalFileSystem;
import org.apache.hudi.hadoop.fs.RecordingLocalFileSystem.Call;
import org.apache.hudi.metadata.model.DirectoryInfo;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StorageConfiguration;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.StoragePathInfo;

import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.OutputStream;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests {@link FileSystemBackedTableMetadata}.
 */
public class TestFileSystemBackedTableMetadata extends HoodieCommonTestHarness {

  private static final String DEFAULT_PARTITION = "";
  private static final List<String> DATE_PARTITIONS = Arrays.asList("2019/01/01", "2020/01/02", "2021/03/01");
  private static final List<String> ONE_LEVEL_PARTITIONS = Arrays.asList("2019", "2020", "2021");
  private static final List<String> MULTI_LEVEL_PARTITIONS = Arrays.asList("2019/01", "2020/01", "2021/01");
  private static HoodieTestTable hoodieTestTable;

  @BeforeEach
  public void setUp() throws IOException {
    initMetaClient();
    hoodieTestTable = HoodieTestTable.of(metaClient);
  }

  @AfterEach
  public void tearDown() throws IOException {
    metaClient.getStorage().deleteDirectory(metaClient.getBasePath());
    cleanMetaClient();
  }

  /**
   * Test non partition hoodie table.
   * @throws Exception
   */
  @Test
  public void testNonPartitionedTable() throws Exception {
    // Generate 10 files under basepath
    hoodieTestTable.addCommit("100")
        .withBaseFilesInPartition(DEFAULT_PARTITION, IntStream.range(0, 10).toArray());
    HoodieLocalEngineContext localEngineContext =
        new HoodieLocalEngineContext(metaClient.getStorageConf());
    FileSystemBackedTableMetadata fileSystemBackedTableMetadata =
        new FileSystemBackedTableMetadata(localEngineContext,
            metaClient.getTableConfig(),
            metaClient.getStorage(), basePath);
    Assertions.assertEquals(0, fileSystemBackedTableMetadata.getAllPartitionPaths().size());
    Assertions.assertEquals(10,
        fileSystemBackedTableMetadata.getAllFilesInPartition(new StoragePath(basePath)).size());
    Assertions.assertEquals(10, fileSystemBackedTableMetadata.getAllFilesInPartitions(
        Collections.singletonList(basePath)).get(basePath).size());
  }

  /**
   * Test listing of partitions result for date based partitions with assumeDataPartitioning = false.
   * @throws Exception
   */
  @Test
  public void testDatePartitionedTableWithAssumeDateIsFalse() throws Exception {
    String instant = "100";
    hoodieTestTable = hoodieTestTable.addCommit(instant);
    // Generate 10 files under each partition
    DATE_PARTITIONS.stream().forEach(p -> {
      try {
        hoodieTestTable = hoodieTestTable
            .withPartitionMetaFiles(p)
            .withBaseFilesInPartition(p, IntStream.range(0, 10).toArray());
      } catch (Exception e) {
        throw new RuntimeException(e);
      }
    });
    HoodieLocalEngineContext localEngineContext =
        new HoodieLocalEngineContext(metaClient.getStorageConf());
    FileSystemBackedTableMetadata fileSystemBackedTableMetadata =
        new FileSystemBackedTableMetadata(localEngineContext, metaClient.getTableConfig(),
            metaClient.getStorage(), basePath);
    Assertions.assertEquals(3, fileSystemBackedTableMetadata.getAllPartitionPaths().size());

    List<String> fullPartitionPaths =
        DATE_PARTITIONS.stream().map(p -> basePath + "/" + p).collect(Collectors.toList());
    Map<String, List<StoragePathInfo>> partitionToFilesMap =
        fileSystemBackedTableMetadata.getAllFilesInPartitions(fullPartitionPaths);
    for (String p : fullPartitionPaths) {
      Assertions.assertEquals(10, partitionToFilesMap.get(p).size());
    }
  }

  @Test
  public void testOneLevelPartitionedTable() throws Exception {
    String instant = "100";
    hoodieTestTable = hoodieTestTable.addCommit(instant);
    // Generate 10 files under each partition
    ONE_LEVEL_PARTITIONS.stream().forEach(p -> {
      try {
        hoodieTestTable = hoodieTestTable.withPartitionMetaFiles(p)
            .withBaseFilesInPartition(p, IntStream.range(0, 10).toArray());
      } catch (Exception e) {
        throw new RuntimeException(e);
      }
    });
    HoodieLocalEngineContext localEngineContext =
        new HoodieLocalEngineContext(metaClient.getStorageConf());
    FileSystemBackedTableMetadata fileSystemBackedTableMetadata =
        new FileSystemBackedTableMetadata(localEngineContext, metaClient.getTableConfig(),
            metaClient.getStorage(), basePath);
    Assertions.assertEquals(3, fileSystemBackedTableMetadata.getAllPartitionPaths().size());
    Assertions.assertEquals(10, fileSystemBackedTableMetadata.getAllFilesInPartition(
        new StoragePath(basePath + "/" + ONE_LEVEL_PARTITIONS.get(0))).size());

    List<String> fullPartitionPaths =
        ONE_LEVEL_PARTITIONS.stream().map(p -> basePath + "/" + p).collect(Collectors.toList());
    Map<String, List<StoragePathInfo>> partitionToFilesMap =
        fileSystemBackedTableMetadata.getAllFilesInPartitions(fullPartitionPaths);
    for (String p : fullPartitionPaths) {
      Assertions.assertEquals(10, partitionToFilesMap.get(p).size());
    }
  }

  @Test
  public void testMultiLevelPartitionedTable() throws Exception {
    String instant = "100";
    hoodieTestTable = hoodieTestTable.addCommit(instant);
    // Generate 10 files under each partition
    MULTI_LEVEL_PARTITIONS.stream().forEach(p -> {
      try {
        hoodieTestTable = hoodieTestTable.withPartitionMetaFiles(p)
            .withBaseFilesInPartition(p, IntStream.range(0, 10).toArray());
      } catch (Exception e) {
        throw new RuntimeException(e);
      }
    });
    HoodieLocalEngineContext localEngineContext =
        new HoodieLocalEngineContext(metaClient.getStorageConf());
    FileSystemBackedTableMetadata fileSystemBackedTableMetadata =
        new FileSystemBackedTableMetadata(localEngineContext, metaClient.getTableConfig(),
            metaClient.getStorage(), basePath);
    Assertions.assertEquals(3, fileSystemBackedTableMetadata.getAllPartitionPaths().size());
    Assertions.assertEquals(10, fileSystemBackedTableMetadata.getAllFilesInPartition(
        new StoragePath(basePath + "/" + MULTI_LEVEL_PARTITIONS.get(0))).size());

    List<String> fullPartitionPaths =
        MULTI_LEVEL_PARTITIONS.stream().map(p -> basePath + "/" + p).collect(Collectors.toList());
    Map<String, List<StoragePathInfo>> partitionToFilesMap =
        fileSystemBackedTableMetadata.getAllFilesInPartitions(fullPartitionPaths);
    for (String p : fullPartitionPaths) {
      Assertions.assertEquals(10, partitionToFilesMap.get(p).size());
    }
  }

  /**
   * Test that non-conformant files (stray files that are not valid HUDI data or log files)
   * are filtered out when listing partition files.
   */
  @Test
  public void testStrayFilesAreFilteredOut() throws Exception {
    String partition = "2024/01/01";
    hoodieTestTable = hoodieTestTable.addCommit("100")
        .withPartitionMetaFiles(partition)
        .withBaseFilesInPartition(partition, IntStream.range(0, 5).toArray());

    // Create stray files that should be filtered out
    StoragePath partitionPath = new StoragePath(basePath + "/" + partition);
    String[] strayFileNames = {
        ".tmp_copy_file",           // hidden temp file
        "_temporary_data",          // underscore-prefixed temp file
        "random_file.txt",          // non-hudi file
        "corrupted_name",           // file with no valid extension
        ".crc"                      // checksum file
    };
    for (String strayFile : strayFileNames) {
      StoragePath strayPath = new StoragePath(partitionPath, strayFile);
      try (OutputStream out = metaClient.getStorage().create(strayPath)) {
        out.write("test".getBytes());
      }
    }

    HoodieLocalEngineContext localEngineContext =
        new HoodieLocalEngineContext(metaClient.getStorageConf());
    FileSystemBackedTableMetadata fileSystemBackedTableMetadata =
        new FileSystemBackedTableMetadata(localEngineContext, metaClient.getTableConfig(),
            metaClient.getStorage(), basePath);

    // getAllFilesInPartition should only return the 5 valid base files
    List<StoragePathInfo> files = fileSystemBackedTableMetadata.getAllFilesInPartition(partitionPath);
    Assertions.assertEquals(5, files.size(), "Stray files should be filtered out by getAllFilesInPartition");

    // listPartitions should also only return the 5 valid base files
    List<Pair<String, StoragePath>> partitionPathList = Collections.singletonList(
        Pair.of(partition, partitionPath));
    Map<Pair<String, StoragePath>, List<StoragePathInfo>> partitionFilesMap =
        fileSystemBackedTableMetadata.listPartitions(partitionPathList);
    Assertions.assertEquals(5, partitionFilesMap.get(partitionPathList.get(0)).size(),
        "Stray files should be filtered out by listPartitions");
  }

  /**
   * The meta folder and the folder of the deletion vector files are never partitions, so listing must neither probe the meta folder for partition metadata
   * nor list either as a partition, even when they hold a stray partition metafile.
   */
  @Test
  void testMetaFolderIsNotProbedForPartitionMetadata() throws Exception {
    hoodieTestTable = hoodieTestTable.addCommit("100");
    for (String partition : ONE_LEVEL_PARTITIONS) {
      hoodieTestTable = hoodieTestTable.withPartitionMetaFiles(partition)
          .withBaseFilesInPartition(partition, IntStream.range(0, 2).toArray());
    }
    try (OutputStream out = metaClient.getStorage().create(
        new StoragePath(metaClient.getMetaPath(), HoodiePartitionMetadata.HOODIE_PARTITION_METAFILE_PREFIX))) {
      out.write("stray".getBytes());
    }
    StoragePath deletionVectors = new StoragePath(basePath, HoodieTableMetaClient.DELETION_VECTORS_FOLDER_NAME);
    metaClient.getStorage().create(new StoragePath(deletionVectors, HoodiePartitionMetadata.HOODIE_PARTITION_METAFILE_PREFIX)).close();
    // The listing that initializes the metadata table skips both folders too
    assertEquals(ONE_LEVEL_PARTITIONS, new DirectoryInfo("", metaClient.getStorage().listDirectEntries(new StoragePath(basePath)), "100",
        Collections.emptySet(), true).getSubDirectories().stream().map(StoragePath::getName).sorted().collect(Collectors.toList()));

    StorageConfiguration<Configuration> conf = HadoopFSUtils.getStorageConfWithCopy(
        metaClient.getStorageConf().unwrapAs(Configuration.class));
    RecordingLocalFileSystem.register(conf.unwrap());
    RecordingLocalFileSystem.reset();
    HoodieStorage storage = HoodieStorageUtils.getStorage(basePath, conf);
    FileSystemBackedTableMetadata fileSystemBackedTableMetadata = new FileSystemBackedTableMetadata(
        new HoodieLocalEngineContext(conf), metaClient.getTableConfig(), storage, basePath);
    List<String> partitions = fileSystemBackedTableMetadata.getAllPartitionPaths();

    assertEquals(ONE_LEVEL_PARTITIONS, partitions.stream().sorted().collect(Collectors.toList()));
    Predicate<Call> partitionMetadataProbe = Call.pathContains(HoodiePartitionMetadata.HOODIE_PARTITION_METAFILE_PREFIX);
    assertTrue(RecordingLocalFileSystem.count(partitionMetadataProbe.and(Call.underMetaFolder().negate())) > 0,
        "The listing must probe the data partitions through the recording file system");
    assertEquals(0, RecordingLocalFileSystem.count(partitionMetadataProbe.and(Call.underMetaFolder())),
        () -> "The meta folder was probed for partition metadata: "
            + RecordingLocalFileSystem.describe(partitionMetadataProbe.and(Call.underMetaFolder())));
  }

  @Test
  public void testMultiLevelEmptyPartitionTable() throws Exception {
    String instant = "100";
    hoodieTestTable = hoodieTestTable.addCommit(instant);
    // Generate 10 files under each partition
    MULTI_LEVEL_PARTITIONS.stream().forEach(p -> {
      try {
        hoodieTestTable = hoodieTestTable.withPartitionMetaFiles(p);
      } catch (Exception e) {
        throw new RuntimeException(e);
      }
    });
    HoodieLocalEngineContext localEngineContext =
        new HoodieLocalEngineContext(metaClient.getStorageConf());
    FileSystemBackedTableMetadata fileSystemBackedTableMetadata =
        new FileSystemBackedTableMetadata(localEngineContext, metaClient.getTableConfig(),
            metaClient.getStorage(), basePath);
    Assertions.assertEquals(3, fileSystemBackedTableMetadata.getAllPartitionPaths().size());
    Assertions.assertEquals(0, fileSystemBackedTableMetadata.getAllFilesInPartition(
        new StoragePath(basePath + "/" + MULTI_LEVEL_PARTITIONS.get(0))).size());

    List<String> fullPartitionPaths =
        MULTI_LEVEL_PARTITIONS.stream().map(p -> basePath + "/" + p).collect(Collectors.toList());
    Map<String, List<StoragePathInfo>> partitionToFilesMap =
        fileSystemBackedTableMetadata.getAllFilesInPartitions(fullPartitionPaths);
    for (String p : fullPartitionPaths) {
      Assertions.assertEquals(0, partitionToFilesMap.get(p).size());
    }
  }

  @Test
  public void testMetadataIndexOperationsAreUnsupported() {
    HoodieLocalEngineContext localEngineContext =
        new HoodieLocalEngineContext(metaClient.getStorageConf());
    FileSystemBackedTableMetadata metadata = new FileSystemBackedTableMetadata(
        localEngineContext, metaClient.getTableConfig(), metaClient.getStorage(), basePath);

    Assertions.assertThrows(UnsupportedOperationException.class, metadata::getSyncedInstantTime);
    Assertions.assertThrows(UnsupportedOperationException.class, metadata::getLatestCompactionTime);
    Assertions.assertThrows(HoodieMetadataException.class,
        () -> metadata.getBloomFilter("", "file.parquet", MetadataPartitionType.BLOOM_FILTERS.getPartitionPath()));
    Assertions.assertThrows(HoodieMetadataException.class,
        () -> metadata.getBloomFilters(Collections.emptyList(), MetadataPartitionType.BLOOM_FILTERS.getPartitionPath()));
    Assertions.assertThrows(HoodieMetadataException.class,
        () -> metadata.getColumnStats(Collections.emptyList(), "column"));
    Assertions.assertThrows(HoodieMetadataException.class,
        () -> metadata.getColumnStats(Collections.emptyList(), Collections.singletonList("column")));
    Assertions.assertThrows(HoodieMetadataException.class,
        () -> metadata.getRecordsByKeyPrefixes(
            HoodieListData.eager(Collections.emptyList()), MetadataPartitionType.FILES.getPartitionPath(), false));
    Assertions.assertThrows(HoodieMetadataException.class,
        () -> metadata.readRecordIndexLocationsWithKeys(HoodieListData.eager(Collections.emptyList())));
    Assertions.assertThrows(HoodieMetadataException.class,
        () -> metadata.readRecordIndexLocationsWithKeys(HoodieListData.eager(Collections.emptyList()), Option.empty()));
    Assertions.assertThrows(HoodieMetadataException.class,
        () -> metadata.readSecondaryIndexLocationsWithKeys(
            HoodieListData.eager(Collections.emptyList()), MetadataPartitionType.SECONDARY_INDEX.getPartitionPath()));
    Assertions.assertThrows(HoodieMetadataException.class,
        () -> metadata.getNumFileGroupsForPartition(MetadataPartitionType.FILES));
    Assertions.assertThrows(HoodieMetadataException.class,
        () -> metadata.getBucketizedFileGroupsForPartitionedRLI(MetadataPartitionType.RECORD_INDEX));
  }

}
