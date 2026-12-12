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

package org.apache.hudi.utilities.functional;

import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.config.HoodieReaderConfig;
import org.apache.hudi.common.config.HoodieStorageConfig;
import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableVersion;
import org.apache.hudi.common.table.TableSchemaResolver;
import org.apache.hudi.common.table.read.lsm.LsmReaderUtils;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.view.HoodieTableFileSystemView;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.utilities.util.ValidationMode;
import org.apache.hudi.utilities.util.recordindex.RecordIndexDataSideReader;
import org.apache.hudi.utilities.util.recordindex.RecordIndexDimension.Outcome;
import org.apache.hudi.utilities.util.recordindex.RecordIndexLayout;
import org.apache.hudi.utilities.util.recordindex.RecordIndexRow;
import org.apache.hudi.utilities.util.recordindex.RecordIndexVerdict;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The record index dimension over a MOR table with the LSM-tree storage layout, whose data side is read
 * through {@code HoodieLsmFileGroupReader}.
 */
class TestHoodieMetadataTableValidatorV2RecordIndexLsm extends ValidatorV2RecordIndexTestBase {

  private static final String LSM_TREE = HoodieTableConfig.TableStorageLayout.LSM_TREE.configValue();

  @Override
  protected void initMetaClient(HoodieTableType tableType, Properties properties) throws IOException {
    properties.setProperty(HoodieTableConfig.TABLE_STORAGE_LAYOUT.key(), LSM_TREE);
    super.initMetaClient(tableType, properties);
  }

  // The recipe of TestHoodieClientOnLsmStorage: LSM layout, parquet log blocks, writer version ten.
  @Override
  protected HoodieWriteConfig.Builder writeConfig(HoodieMetadataConfig.Builder metadata) {
    Properties lsm = new Properties();
    lsm.setProperty(HoodieTableConfig.TABLE_STORAGE_LAYOUT.key(), LSM_TREE);
    lsm.setProperty(HoodieStorageConfig.LOGFILE_DATA_BLOCK_FORMAT.key(), "parquet");
    return super.writeConfig(metadata).withProperties(lsm);
  }

  @Test
  void lsmMorTableWithGlobalIndexPasses() throws Exception {
    createTable(HoodieTableType.MERGE_ON_READ, false, HoodieTableVersion.TEN.versionCode());
    assertTrue(metaClient.getTableConfig().isLSMTreeStorageLayout());
    assertTrue(LsmReaderUtils.shouldUseLsmReader(metaClient.getTableConfig(), HoodieReaderConfig.REALTIME_PAYLOAD_COMBINE));
    assertEquals(190, live.size());

    Map<String, String> expected = live.values().stream()
        .collect(Collectors.toMap(r -> r.getRecordKey(), r -> r.getPartitionPath()));
    List<FileSlice> slices = latestMergedSlices();
    assertTrue(slices.stream().anyMatch(s -> s.getBaseFile().isPresent() && s.hasLogFiles()),
        "the updates and deletes must sit in log files over base files");
    Map<String, String> read = new HashMap<>();
    for (RecordIndexRow row : readDataSide(slices)) {
      assertTrue(row.isData());
      assertEquals("", row.getKeyScopePartition());
      assertNull(read.put(row.getRecordKey(), row.getPartition()), "key read twice: " + row);
    }
    assertEquals(expected, read);

    RliRun run = run(validator(ValidationMode.EXHAUSTIVE, false));
    run.assertOutcome(Outcome.PASS);
    assertTrue(run.passed);
    assertEquals(live.size(), run.result.getTally().count(RecordIndexVerdict.MATCH), run.result.getTally().toString());
    for (RecordIndexVerdict verdict : RecordIndexVerdict.values()) {
      if (verdict != RecordIndexVerdict.MATCH) {
        assertEquals(0, run.result.getTally().count(verdict), verdict + ": " + run.result.getTally());
      }
    }
  }

  private List<FileSlice> latestMergedSlices() {
    String latest = latestCompleted();
    try (HoodieTableFileSystemView view = HoodieTableFileSystemView.fileListingBasedFileSystemView(
        context, metaClient, metaClient.getActiveTimeline().filterCompletedAndCompactionInstants())) {
      List<FileSlice> slices = Stream.of(dataGen.getPartitionPaths())
          .flatMap(p -> view.getLatestMergedFileSlicesBeforeOrOn(p, latest)).collect(Collectors.toList());
      assertFalse(slices.isEmpty());
      return slices;
    }
  }

  private String latestCompleted() {
    return metaClient.reloadActiveTimeline().filterCompletedInstants().lastInstant().map(HoodieInstant::requestedTime).get();
  }

  private List<RecordIndexRow> readDataSide(List<FileSlice> slices) throws Exception {
    HoodieSchema tableSchema = new TableSchemaResolver(metaClient).getTableSchema();
    RecordIndexLayout global = RecordIndexLayout.of(Collections.emptyList());
    List<RecordIndexRow> rows = new ArrayList<>();
    for (FileSlice slice : slices) {
      try (ClosableIterator<RecordIndexRow> it = RecordIndexDataSideReader.read(slice, slice.getPartitionPath(), metaClient,
          context.getReaderContextFactory(metaClient), tableSchema, latestCompleted(), global, new Properties())) {
        it.forEachRemaining(rows::add);
      }
    }
    return rows;
  }
}
