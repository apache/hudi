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

package org.apache.hudi.common.model;

import org.apache.hudi.common.DeletionVectorRef;
import org.apache.hudi.common.DeletionVectorWriteResult;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.table.timeline.TimelineMetadataUtils;
import org.apache.hudi.common.util.SerializationUtils;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.apache.hudi.common.testutils.HoodieTestUtils.COMMIT_METADATA_SER_DE;
import static org.apache.hudi.common.testutils.HoodieTestUtils.INSTANT_GENERATOR;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests hoodie delta write stat {@link HoodieDeltaWriteStat}.
 */
public class TestHoodieDeltaWriteStat {

  @Test
  public void testBaseFileAndLogFiles() {
    HoodieDeltaWriteStat writeStat = new HoodieDeltaWriteStat();
    String baseFile = "file1" + HoodieTableConfig.BASE_FILE_FORMAT.defaultValue().getFileExtension();
    String logFile1 = ".log1.log";
    String logFile2 = ".log2.log";

    writeStat.setBaseFile(baseFile);
    writeStat.addLogFiles(logFile1);
    writeStat.addLogFiles(logFile2);
    assertTrue(writeStat.getLogFiles().contains(logFile1));
    assertTrue(writeStat.getLogFiles().contains(logFile2));
    assertEquals(baseFile, writeStat.getBaseFile());

    writeStat.setLogFiles(new ArrayList<>());
    assertTrue(writeStat.getLogFiles().isEmpty());
  }

  @Test
  void testGetHoodieDeltaWriteStatFromPreviousStat() {
    HoodieDeltaWriteStat prevStat = createDeltaWriteStat("part", "fileId", "888",
        "base", Collections.singletonList("log1"));
    HoodieDeltaWriteStat stat = prevStat.copy();
    assertEquals(prevStat.getPartitionPath(), stat.getPartitionPath());
    assertEquals(prevStat.getFileId(), stat.getFileId());
    assertEquals(prevStat.getPrevCommit(), stat.getPrevCommit());
    assertEquals(prevStat.getBaseFile(), stat.getBaseFile());
    assertEquals(1, stat.getLogFiles().size());
    assertEquals(prevStat.getLogFiles().get(0), stat.getLogFiles().get(0));
  }

  /**
   * The deletion vectors reach the driver with the stat, and neither form of the commit metadata holds them.
   */
  @Test
  void testDeletionVectorsAreSentButNotPersisted() throws Exception {
    HoodieDeltaWriteStat stat = createDeltaWriteStat("part", "fileId", "888", "base", Collections.emptyList());
    stat.getDeletionVectors().add(new TestWriteResult());
    HoodieDeltaWriteStat received = SerializationUtils.deserialize(SerializationUtils.serialize(stat));
    assertEquals(1, received.getDeletionVectors().size());
    assertEquals("data-file", received.getDeletionVectors().get(0).dataFilePath());

    HoodieCommitMetadata metadata = new HoodieCommitMetadata();
    metadata.addWriteStat("part", stat);
    String json = metadata.toJsonString();
    assertTrue(json.contains("fileId"), json);
    assertFalse(json.contains("eletionVectors"), json);
    HoodieInstant instant = INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.DELTA_COMMIT_ACTION, "001", "002");
    HoodieCommitMetadata stored = COMMIT_METADATA_SER_DE.deserialize(instant,
        new ByteArrayInputStream(TimelineMetadataUtils.convertMetadataToByteArray(metadata, COMMIT_METADATA_SER_DE)), () -> false, HoodieCommitMetadata.class);
    assertEquals("fileId", stored.getWriteStats("part").get(0).getFileId());
  }

  private static class TestWriteResult implements DeletionVectorWriteResult {
    @Override
    public String dataFilePath() {
      return "data-file";
    }

    @Override
    public DeletionVectorRef ref() {
      return () -> false;
    }

    @Override
    public long sizeInBytes() {
      return 1;
    }
  }

  private HoodieDeltaWriteStat createDeltaWriteStat(String partition, String fileId, String prevCommit, String baseFile, List<String> logFiles) {
    HoodieDeltaWriteStat writeStat1 = new HoodieDeltaWriteStat();
    writeStat1.setPartitionPath(partition);
    writeStat1.setFileId(fileId);
    writeStat1.setPrevCommit(prevCommit);
    writeStat1.setBaseFile(baseFile);
    writeStat1.setLogFiles(logFiles);
    return writeStat1;
  }
}
