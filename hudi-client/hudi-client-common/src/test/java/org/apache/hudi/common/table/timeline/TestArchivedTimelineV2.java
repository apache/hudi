/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.hudi.common.table.timeline;

import org.apache.hudi.DummyActiveAction;
import org.apache.hudi.client.timeline.LSMTimelineWriter;
import org.apache.hudi.common.engine.HoodieEngineContext;
import org.apache.hudi.common.engine.HoodieLocalEngineContext;
import org.apache.hudi.common.engine.LocalTaskContextSupplier;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.HoodieLSMTimelineManifest;
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.testutils.HoodieCommonTestHarness;
import org.apache.hudi.common.testutils.HoodieTestTable;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.ParquetUtils;
import org.apache.hudi.config.HoodieIndexConfig;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.index.HoodieIndex;
import org.apache.hudi.storage.StoragePath;

import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.stream.Collectors;

import static org.apache.hudi.common.testutils.HoodieTestUtils.INSTANT_GENERATOR;
import static org.apache.hudi.common.testutils.HoodieTestUtils.TIMELINE_FACTORY;
import static org.apache.hudi.common.testutils.HoodieTestUtils.convertMetadataToByteArray;
import static org.apache.hudi.common.testutils.HoodieTestUtils.getDefaultStorageConf;
import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Test cases for {@link org.apache.hudi.common.table.timeline.versioning.v2.ArchivedTimelineV2}.
 */
public class TestArchivedTimelineV2 extends HoodieCommonTestHarness {

  @BeforeEach
  public void setUp() throws Exception {
    initMetaClient();
  }

  @AfterEach
  public void tearDown() throws Exception {
    cleanMetaClient();
  }

  @Test
  public void testLoadingInstantsIncrementally() throws Exception {
    writeArchivedTimeline(10, 10000000);
    // now we got 500 instants spread in 5 parquets.
    HoodieArchivedTimeline archivedTimeline = metaClient.getArchivedTimeline("10000043");
    assertThat(archivedTimeline.firstInstant().map(HoodieInstant::requestedTime).orElse(""), is("10000043"));
    assertThat(archivedTimeline.lastInstant().map(HoodieInstant::requestedTime).orElse(""), is("10000050"));
    // load incrementally
    archivedTimeline.reload("10000034");
    assertThat(archivedTimeline.firstInstant().map(HoodieInstant::requestedTime).orElse(""), is("10000034"));
    archivedTimeline.reload("10000011");
    assertThat(archivedTimeline.firstInstant().map(HoodieInstant::requestedTime).orElse(""), is("10000011"));
  }

  @Test
  void testLoadCompactionDetailsForSingleInstant() {
    String instantTime = "10000001";
    byte[] compactionPlan = {1, 2, 3};
    HoodieInstant completed = INSTANT_GENERATOR.createNewInstant(
        HoodieInstant.State.COMPLETED, HoodieTimeline.COMMIT_ACTION, instantTime, "10000002");
    ActiveAction activeAction = new DummyActiveAction(completed, new byte[0]) {
      @Override
      public String getPendingAction() {
        return HoodieTimeline.COMPACTION_ACTION;
      }

      @Override
      public Option<byte[]> getCompactionPlan(HoodieTableMetaClient metaClient) {
        return Option.of(compactionPlan);
      }
    };
    createTimelineWriter().write(
        Collections.singletonList(activeAction), Option.empty(), Option.empty());

    HoodieArchivedTimeline archivedTimeline = metaClient.getArchivedTimeline();
    HoodieInstant archivedInstant = archivedTimeline.firstInstant().get();
    assertFalse(archivedTimeline.getInstantDetails(archivedInstant).isPresent());

    archivedTimeline.loadCompactionDetailsInMemory(instantTime);

    assertArrayEquals(compactionPlan, archivedTimeline.getInstantDetails(archivedInstant).get());
  }

  @Test
  void testLoadCompletedDetailsForSingleInstant() {
    String instantTime = "10000001";
    byte[] commitMetadata = {1, 2, 3};
    HoodieInstant completed = INSTANT_GENERATOR.createNewInstant(
        HoodieInstant.State.COMPLETED, HoodieTimeline.COMMIT_ACTION, instantTime, "10000002");
    createTimelineWriter().write(
        Collections.singletonList(new DummyActiveAction(completed, commitMetadata)),
        Option.empty(), Option.empty());

    HoodieArchivedTimeline archivedTimeline = metaClient.getArchivedTimeline();
    HoodieInstant archivedInstant = archivedTimeline.firstInstant().get();
    assertFalse(archivedTimeline.getInstantDetails(archivedInstant).isPresent());

    archivedTimeline.loadCompletedInstantDetailsInMemory(instantTime, instantTime);

    assertArrayEquals(commitMetadata, archivedTimeline.getInstantDetails(archivedInstant).get());
  }

  @Test
  void testTrimBeforePreservesBoundaryAndHistoricalSnapshot() throws Exception {
    long cutoff = 1700000000000L;
    List<ActiveAction> actions = new ArrayList<>();
    List<String> times = new ArrayList<>();
    String completion = HoodieInstantTimeGenerator.formatDateBasedOnTimeZone(new Date(cutoff + 10));
    for (int i = -2; i <= 2; i++) {
      String time = HoodieInstantTimeGenerator.formatDateBasedOnTimeZone(new Date(cutoff + i));
      times.add(time);
      HoodieInstant instant = INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, HoodieTimeline.COMMIT_ACTION, time, completion);
      actions.add(new DummyActiveAction(instant, new byte[] {(byte) i}));
    }
    LSMTimelineWriter writer = createTimelineWriter();
    // One fully expired file, one straddling the cutoff and one wholly retained file.
    writer.write(actions.subList(0, 1), Option.empty(), Option.empty());
    writer.write(actions.subList(1, 4), Option.empty(), Option.empty());
    writer.write(actions.subList(4, 5), Option.empty(), Option.empty());
    StoragePath archive = metaClient.getArchivePath();
    int original = LSMTimeline.latestSnapshotVersion(metaClient, archive);
    List<GenericRecord> before = readSnapshotRecords(original);
    assertThat(before.stream().map(r -> r.get("instantTime").toString()).collect(Collectors.toList()), is(times));

    writer.trimBefore(cutoff);
    int trimmed = LSMTimeline.latestSnapshotVersion(metaClient, archive);
    assertThat(trimmed, is(original + 1));
    List<GenericRecord> retained = before.subList(2, 5);
    assertThat(readSnapshotRecords(trimmed), is(retained));
    assertThat(readSnapshotRecords(original), is(before));

    writer.trimBefore(cutoff);
    assertThat(LSMTimeline.latestSnapshotVersion(metaClient, archive), is(trimmed));
    assertThat(readSnapshotRecords(trimmed), is(retained));
  }

  @Test
  void testTrimBeforeDropsBoundaryFileWhenAllRecordsExpire() throws Exception {
    long cutoff = 1700000000000L;
    String cutoffTime = HoodieInstantTimeGenerator.formatDateBasedOnTimeZone(new Date(cutoff));
    String beforeTime1 = HoodieInstantTimeGenerator.formatDateBasedOnTimeZone(new Date(cutoff - 2000));
    String beforeTime2 = HoodieInstantTimeGenerator.formatDateBasedOnTimeZone(new Date(cutoff - 1000));
    // A time >= cutoff encoded in the file name, while the actual records are all before cutoff.
    String fakeMaxTime = HoodieInstantTimeGenerator.formatDateBasedOnTimeZone(new Date(cutoff + 5000));

    List<ActiveAction> actions = new ArrayList<>();
    String completion = HoodieInstantTimeGenerator.formatDateBasedOnTimeZone(new Date(cutoff + 10000));
    for (String time : Arrays.asList(beforeTime1, beforeTime2)) {
      HoodieInstant instant = INSTANT_GENERATOR.createNewInstant(
          HoodieInstant.State.COMPLETED, HoodieTimeline.COMMIT_ACTION, time, completion);
      actions.add(new DummyActiveAction(instant, new byte[] {1}));
    }
    LSMTimelineWriter writer = createTimelineWriter();
    writer.write(actions, Option.empty(), Option.empty());

    // Rename the archive file so that its name advertises a max instant >= cutoff,
    // simulating a boundary file whose actual records have all expired.
    StoragePath archive = metaClient.getArchivePath();
    int version = LSMTimeline.latestSnapshotVersion(metaClient, archive);
    HoodieLSMTimelineManifest manifest = LSMTimeline.latestSnapshotManifest(metaClient, version, archive);
    assertThat(manifest.getFileNames().size(), is(1));
    String originalName = manifest.getFileNames().get(0);
    String renamed = LSMTimeline.getMinInstantTime(originalName) + "_" + fakeMaxTime + "_0.parquet";
    StoragePath originalPath = new StoragePath(archive, originalName);
    StoragePath renamedPath = new StoragePath(archive, renamed);
    assertTrue(metaClient.getStorage().rename(originalPath, renamedPath));
    writer.updateManifest(Collections.singletonList(originalName), renamed);

    // trimBefore should drop the boundary file entirely (min == null -> Option.empty()).
    writer.trimBefore(cutoff);
    int trimmedVersion = LSMTimeline.latestSnapshotVersion(metaClient, archive);
    HoodieLSMTimelineManifest trimmedManifest = LSMTimeline.latestSnapshotManifest(metaClient, trimmedVersion, archive);
    assertTrue(trimmedManifest.getFileNames().isEmpty());
    assertThat(LSMTimeline.latestSnapshotVersion(metaClient, archive), is(trimmedVersion));
  }

  private List<GenericRecord> readSnapshotRecords(int version) throws Exception {
    StoragePath archive = metaClient.getArchivePath();
    List<GenericRecord> records = new ArrayList<>();
    for (String name : LSMTimeline.latestSnapshotManifest(metaClient, version, archive).getFileNames()) {
      records.addAll(new ParquetUtils().readAvroRecords(metaClient.getStorage(), new StoragePath(archive, name)));
    }
    records.sort(java.util.Comparator.comparing(r -> r.get("instantTime").toString()));
    return records;
  }

  @Test
  void getInstantReaderReferencesSelf() {
    HoodieArchivedTimeline timeline = TIMELINE_FACTORY.createArchivedTimeline(metaClient);
    assertSame(timeline, timeline.getInstantReader());
  }
  // -------------------------------------------------------------------------
  //  Utilities
  // -------------------------------------------------------------------------

  private void writeArchivedTimeline(int batchSize, long startTs) throws Exception {
    HoodieTestTable testTable = HoodieTestTable.of(this.metaClient);
    LSMTimelineWriter writer = createTimelineWriter();
    HoodieEngineContext engineContext = new HoodieLocalEngineContext(getDefaultStorageConf());
    List<ActiveAction> instantBuffer = new ArrayList<>();
    for (int i = 1; i <= 50; i++) {
      long instantTimeTs = startTs + i;
      String instantTime = String.valueOf(instantTimeTs);
      String completionTime = String.valueOf(instantTimeTs + 10);
      HoodieInstant instant = INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, "commit", instantTime, completionTime);
      HoodieCommitMetadata metadata  = testTable.createCommitMetadata(instantTime, WriteOperationType.INSERT, Arrays.asList("par1", "par2"), 10, false);
      byte[] serializedMetadata = convertMetadataToByteArray(metadata);
      instantBuffer.add(new DummyActiveAction(instant, serializedMetadata));
      if (i % batchSize == 0) {
        // archive 10 instants each time
        writer.write(instantBuffer, Option.empty(), Option.empty());
        writer.compactAndClean(engineContext);
        instantBuffer.clear();
      }
    }
  }

  private LSMTimelineWriter createTimelineWriter() {
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder().withPath(this.metaClient.getBasePath())
        .withIndexConfig(HoodieIndexConfig.newBuilder().withIndexType(HoodieIndex.IndexType.INMEMORY).build())
        .withMarkersType("DIRECT")
        .build();
    return LSMTimelineWriter.getInstance(writeConfig, new LocalTaskContextSupplier(), metaClient);
  }
}
