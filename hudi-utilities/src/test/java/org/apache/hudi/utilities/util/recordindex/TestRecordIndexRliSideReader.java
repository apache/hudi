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

import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.metadata.HoodieMetadataPayload;
import org.apache.hudi.metadata.HoodieTableMetadataUtil;

import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.apache.hudi.metadata.MetadataPartitionType.RECORD_INDEX;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TestRecordIndexRliSideReader {

  private static final String RLI = RECORD_INDEX.getPartitionPath();
  private static final String DATA_FILE_ID = UUID.randomUUID() + "-0";

  private static GenericRecord entry(String key, String storedPartition) throws Exception {
    return (GenericRecord) HoodieMetadataPayload.createRecordIndexUpdate(key, storedPartition, DATA_FILE_ID, "20240101000000000", 0)
        .getData().getInsertValue(null).get();
  }

  private static List<FileSlice> slices(Option<String> partition, int n) {
    return IntStream.range(0, n).mapToObj(i -> new FileSlice(RLI, "001",
        HoodieTableMetadataUtil.getFileIDForFileGroup(RECORD_INDEX, i, RLI, partition))).collect(Collectors.toList());
  }

  @Test
  void globalEntryInItsSlotIsNotMisplaced() throws Exception {
    RecordIndexLayout layout = RecordIndexLayout.of(slices(Option.empty(), 4));
    String key = "key-1";
    RecordIndexRow row = RecordIndexRliSideReader.toRow(entry(key, "p1"), layout.expectedFileId("", key), layout);
    assertEquals(RecordIndexRow.rli("", key, "p1", DATA_FILE_ID, false), row);
  }

  @Test
  void globalEntryInAnotherSlotIsMisplaced() throws Exception {
    List<FileSlice> slices = slices(Option.empty(), 4);
    RecordIndexLayout layout = RecordIndexLayout.of(slices);
    String key = "key-1";
    String other = slices.stream().map(FileSlice::getFileId).filter(id -> !id.equals(layout.expectedFileId("", key))).findFirst().get();
    assertTrue(RecordIndexRliSideReader.toRow(entry(key, "p1"), other, layout).isMisplaced());
  }

  @Test
  void entryStoredForOnePartitionInAnotherPartitionsSlotIsMisplacedAndComparedUnderItsStoredPartition() throws Exception {
    List<FileSlice> slices = new ArrayList<>(slices(Option.of("P"), 2));
    slices.addAll(slices(Option.of("Q"), 2));
    RecordIndexLayout layout = RecordIndexLayout.of(slices);
    String key = "key-1";
    String slotInQ = layout.expectedFileId("Q", key);

    RecordIndexRow row = RecordIndexRliSideReader.toRow(entry(key, "P"), slotInQ, layout);
    assertTrue(row.isMisplaced());
    assertEquals("P", row.getKeyScopePartition());
    assertEquals("P", row.getPartition());

    RecordIndexRow inItsSlot = RecordIndexRliSideReader.toRow(entry(key, "P"), layout.expectedFileId("P", key), layout);
    assertFalse(inItsSlot.isMisplaced());
    assertEquals("P", inItsSlot.getKeyScopePartition());
  }

  @Test
  void entryStoredForPartitionWithoutFileGroupsIsMisplaced() throws Exception {
    List<FileSlice> slices = slices(Option.of("Q"), 2);
    RecordIndexLayout layout = RecordIndexLayout.of(slices);
    RecordIndexRow row = RecordIndexRliSideReader.toRow(entry("key-1", "P"), slices.get(0).getFileId(), layout);
    assertTrue(row.isMisplaced());
    assertEquals("P", row.getKeyScopePartition());
  }

  @Test
  void nonRecordIndexRecordIsSkipped() throws Exception {
    GenericRecord files = (GenericRecord) HoodieMetadataPayload.createPartitionListRecord(Collections.singletonList("p1"), false)
        .getData().getInsertValue(null).get();
    assertNull(RecordIndexRliSideReader.toRow(files, "any", RecordIndexLayout.of(slices(Option.empty(), 1))));
  }
}
