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
import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.model.HoodieFileFormat;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.view.HoodieTableFileSystemView;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.core.io.storage.HoodieAvroFileReader;
import org.apache.hudi.core.io.storage.HoodieAvroHFileReaderImplBase;
import org.apache.hudi.core.io.storage.HoodieIOFactory;
import org.apache.hudi.metadata.HoodieIndexVersion;
import org.apache.hudi.metadata.HoodieTableMetadata;
import org.apache.hudi.metadata.HoodieTableMetadataUtil;
import org.apache.hudi.testutils.HoodieSparkClientTestBase;

import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.apache.hudi.common.util.ConfigUtils.DEFAULT_HUDI_CONFIG_FOR_READER;
import static org.apache.hudi.metadata.MetadataPartitionType.RECORD_INDEX;
import static org.apache.hudi.testutils.Assertions.assertNoWriteErrors;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TestRecordIndexLayout extends HoodieSparkClientTestBase {

  private static final String RLI = RECORD_INDEX.getPartitionPath();

  private static List<FileSlice> globalSlices(int n) {
    return IntStream.range(0, n)
        .mapToObj(i -> new FileSlice(RLI, "001",
            HoodieTableMetadataUtil.getFileIDForFileGroup(RECORD_INDEX, i, RLI, Option.empty())))
        .collect(Collectors.toList());
  }

  private static List<FileSlice> partitionedSlices(Map<String, Integer> countPerPartition) {
    List<FileSlice> slices = new ArrayList<>();
    countPerPartition.forEach((partition, n) -> IntStream.range(0, n).forEach(i -> slices.add(new FileSlice(RLI, "001",
        HoodieTableMetadataUtil.getFileIDForFileGroup(RECORD_INDEX, i, RLI, Option.of(partition))))));
    return slices;
  }

  // The expression the writer's record tagger evaluates: position in the file-id-sorted slices.
  private static String writerAssignment(List<FileSlice> sortedSlices, String key) {
    int index = RECORD_INDEX.getFileGroupMappingFunction(HoodieIndexVersion.V1).apply(key, sortedSlices.size());
    return sortedSlices.get(index).getFileId();
  }

  @Test
  void globalLayoutSpreadsKeysOverEveryFileGroup() {
    List<FileSlice> slices = globalSlices(7);
    Collections.shuffle(slices, new Random(1));
    RecordIndexLayout layout = RecordIndexLayout.of(slices);
    assertFalse(layout.isPartitioned());
    assertEquals(fileIds(slices), slotsOf(layout, ""));
    assertEquals(fileIds(slices), slotsOf(layout, "any/partition"));
  }

  @Test
  void partitionedLayoutSpreadsKeysOverItsPartitionsFileGroups() {
    Map<String, Integer> counts = new HashMap<>();
    counts.put("2016/03/15", 3);
    counts.put("2015/03/16", 1);
    counts.put("2015/03/17", 12);
    List<FileSlice> slices = partitionedSlices(counts);
    Collections.shuffle(slices, new Random(2));
    RecordIndexLayout layout = RecordIndexLayout.of(slices);
    assertTrue(layout.isPartitioned());
    counts.keySet().forEach(partition -> assertEquals(fileIds(slices.stream().filter(s ->
        HoodieTableMetadataUtil.getDataTablePartitionNameFromFileGroupName(s.getFileId()).equals(partition))
        .collect(Collectors.toList())), slotsOf(layout, partition), partition));
    assertNull(layout.expectedFileId("2099/01/01", "key"));
  }

  @Test
  void expectedFileIdMatchesWriterMapping() {
    Random random = new Random(3);
    List<FileSlice> global = globalSlices(10);
    List<FileSlice> sortedGlobal = new ArrayList<>(global);
    Collections.shuffle(global, random);
    RecordIndexLayout globalLayout = RecordIndexLayout.of(global);

    Map<String, Integer> counts = new HashMap<>();
    counts.put("2016/03/15", 4);
    counts.put("2015/03/16", 1);
    counts.put("2015/03/17", 11);
    List<FileSlice> partitioned = partitionedSlices(counts);
    Map<String, List<FileSlice>> sortedPerPartition = new HashMap<>();
    counts.keySet().forEach(p -> sortedPerPartition.put(p, partitioned.stream()
        .filter(s -> HoodieTableMetadataUtil.getDataTablePartitionNameFromFileGroupName(s.getFileId()).equals(p))
        .sorted((a, b) -> a.getFileId().compareTo(b.getFileId()))
        .collect(Collectors.toList())));
    Collections.shuffle(partitioned, random);
    RecordIndexLayout partitionedLayout = RecordIndexLayout.of(partitioned);
    List<String> partitions = new ArrayList<>(counts.keySet());

    for (int i = 0; i < 1000; i++) {
      String key = UUID.randomUUID().toString();
      assertEquals(writerAssignment(sortedGlobal, key), globalLayout.expectedFileId("ignored", key));
      String partition = partitions.get(random.nextInt(partitions.size()));
      assertEquals(writerAssignment(sortedPerPartition.get(partition), key), partitionedLayout.expectedFileId(partition, key));
    }
  }

  @Test
  void escapedPartitionRoundTrips() throws Exception {
    String partition = "region=us west/day=2024-01-01";
    List<FileSlice> slices = partitionedSlices(Collections.singletonMap(partition, 3));
    RecordIndexLayout layout = roundTripSerialize(RecordIndexLayout.of(slices));
    assertTrue(layout.isPartitioned());
    assertEquals(fileIds(slices), slotsOf(layout, partition));
  }

  /** A partitioned index on a non-partitioned table: the empty partition escapes to nothing. */
  @Test
  void partitionedLayoutOnNonPartitionedTable() {
    List<FileSlice> slices = partitionedSlices(Collections.singletonMap("", 3));
    assertEquals("record-index--0000-0", slices.get(0).getFileId());
    RecordIndexLayout layout = RecordIndexLayout.of(slices);
    assertTrue(layout.isPartitioned());
    assertEquals(fileIds(slices), slotsOf(layout, ""));
    List<FileSlice> sorted = new ArrayList<>(slices);
    sorted.sort((a, b) -> a.getFileId().compareTo(b.getFileId()));
    for (int i = 0; i < 100; i++) {
      String key = "key-" + i;
      assertEquals(writerAssignment(sorted, key), layout.expectedFileId("", key));
    }
  }

  @Test
  void rejectsMixedGlobalAndPartitionedIds() {
    List<FileSlice> slices = new ArrayList<>(globalSlices(2));
    slices.addAll(partitionedSlices(Collections.singletonMap("p1", 2)));
    assertThrows(IllegalArgumentException.class, () -> RecordIndexLayout.of(slices));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void expectedFileIdMatchesFileGroupsTheWriterWroteKeysTo(boolean partitionedRli) throws Exception {
    Map<String, String> keyToPartition = new HashMap<>();
    // The first commit has no metadata table, so the second bootstraps the RLI into base HFiles.
    commit(getConfigBuilder().withMetadataConfig(HoodieMetadataConfig.newBuilder().enable(false).build()).build(), keyToPartition);
    HoodieMetadataConfig.Builder mdt = HoodieMetadataConfig.newBuilder().enable(true);
    if (partitionedRli) {
      Properties props = new Properties();
      props.setProperty(HoodieMetadataConfig.RECORD_LEVEL_INDEX_MIN_FILE_GROUP_COUNT_PROP.key(), "3");
      mdt.withEnableRecordLevelIndex(true).withProperties(props);
    } else {
      mdt.withEnableGlobalRecordLevelIndex(true).withRecordIndexFileGroupCount(4, 4);
    }
    commit(getConfigBuilder().withMetadataConfig(mdt.build()).build(), new HashMap<>());

    HoodieTableMetaClient mdtClient = HoodieTableMetaClient.builder()
        .setConf(metaClient.getStorageConf().newInstance())
        .setBasePath(HoodieTableMetadata.getMetadataTableBasePath(metaClient.getBasePath()))
        .build();
    List<FileSlice> slices;
    try (HoodieTableFileSystemView fsView = HoodieTableMetadataUtil.getFileSystemViewForMetadataTable(mdtClient)) {
      slices = HoodieTableMetadataUtil.getPartitionLatestFileSlices(mdtClient, Option.of(fsView), RLI);
    }
    RecordIndexLayout layout = RecordIndexLayout.of(slices);
    assertEquals(partitionedRli, layout.isPartitioned());
    assertTrue(slices.size() > 1);

    Map<String, String> keyToFileId = new HashMap<>();
    for (FileSlice slice : slices) {
      if (!slice.getBaseFile().isPresent()) {
        continue;
      }
      try (HoodieAvroFileReader reader = (HoodieAvroFileReader) HoodieIOFactory.getIOFactory(mdtClient.getStorage())
          .getReaderFactory(HoodieRecord.HoodieRecordType.AVRO)
          .getFileReader(DEFAULT_HUDI_CONFIG_FOR_READER, slice.getBaseFile().get().getStoragePath(), HoodieFileFormat.HFILE)) {
        HoodieAvroHFileReaderImplBase.readAllRecords(reader).forEach(r -> keyToFileId.put(
            ((GenericRecord) r).get(HoodieAvroHFileReaderImplBase.KEY_FIELD_NAME).toString(), slice.getFileId()));
      }
    }
    assertEquals(keyToPartition.keySet(), keyToFileId.keySet());
    keyToFileId.forEach((key, fileId) -> {
      String partition = keyToPartition.get(key);
      assertEquals(fileId, layout.expectedFileId(partition, key));
    });
  }

  private void commit(HoodieWriteConfig cfg, Map<String, String> keyToPartition) {
    try (SparkRDDWriteClient client = getHoodieWriteClient(cfg)) {
      String instant = client.startCommit();
      List<HoodieRecord> records = dataGen.generateInserts(instant, 200);
      records.forEach(r -> keyToPartition.put(r.getRecordKey(), r.getPartitionPath()));
      List<WriteStatus> statuses = client.insert(jsc.parallelize(records, 2), instant).collect();
      assertNoWriteErrors(statuses);
      client.commit(instant, jsc.parallelize(statuses));
    }
  }

  private static Set<String> fileIds(List<FileSlice> slices) {
    return slices.stream().map(FileSlice::getFileId).collect(Collectors.toSet());
  }

  // The file groups keys of dataPartition are assigned to: every one of them, given enough keys.
  private static Set<String> slotsOf(RecordIndexLayout layout, String dataPartition) {
    return IntStream.range(0, 2000).mapToObj(i -> layout.expectedFileId(dataPartition, "key-" + i))
        .collect(Collectors.toSet());
  }

  private static RecordIndexLayout roundTripSerialize(RecordIndexLayout layout) throws Exception {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
      out.writeObject(layout);
    }
    try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
      return (RecordIndexLayout) in.readObject();
    }
  }
}
