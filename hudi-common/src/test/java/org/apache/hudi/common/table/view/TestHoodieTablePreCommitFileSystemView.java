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

import org.apache.hudi.common.model.HoodieBaseFile;
import org.apache.hudi.common.model.HoodieWriteStat;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.storage.StoragePath;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Tests {@link HoodieTablePreCommitFileSystemView}.
 */
class TestHoodieTablePreCommitFileSystemView {

  @Test
  void testWriteStatWithoutPathKeepsCommittedBaseFile() {
    HoodieTableMetaClient metaClient = mock(HoodieTableMetaClient.class);
    when(metaClient.getBasePath()).thenReturn(new StoragePath("/table"));
    SyncableFileSystemView committedView = mock(SyncableFileSystemView.class);
    when(committedView.getLatestBaseFiles("p1")).thenReturn(Stream.of(
        new HoodieBaseFile("/table/p1/f1_1-0-1_001.parquet"), new HoodieBaseFile("/table/p1/f2_1-0-1_001.parquet")));

    HoodieTablePreCommitFileSystemView view = new HoodieTablePreCommitFileSystemView(metaClient, committedView,
        Arrays.asList(writeStat("f1", null), writeStat("f2", "p1/f2_1-0-1_002.parquet")), Collections.emptyMap(), "002");

    assertEquals(new HashSet<>(Arrays.asList("/table/p1/f1_1-0-1_001.parquet", "/table/p1/f2_1-0-1_002.parquet")),
        view.getLatestBaseFiles("p1").map(HoodieBaseFile::getPath).collect(Collectors.toSet()));
  }

  private static HoodieWriteStat writeStat(String fileId, String path) {
    HoodieWriteStat stat = new HoodieWriteStat();
    stat.setPartitionPath("p1");
    stat.setFileId(fileId);
    stat.setPath(path);
    return stat;
  }
}
