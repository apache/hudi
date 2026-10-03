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

package org.apache.hudi.client.timeline;

import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.engine.HoodieEngineContext;
import org.apache.hudi.common.engine.HoodieLocalEngineContext;
import org.apache.hudi.common.model.MetaFieldsMode;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.timeline.versioning.v1.ActiveTimelineV1;
import org.apache.hudi.common.testutils.HoodieCommonTestHarness;
import org.apache.hudi.common.testutils.HoodieTestUtils;
import org.apache.hudi.common.testutils.InProcessTimeGenerator;
import org.apache.hudi.common.util.HoodieStorageUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.config.HoodieArchivalConfig;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.hadoop.fs.HadoopFSUtils;
import org.apache.hudi.hadoop.fs.RecordingLocalFileSystem;
import org.apache.hudi.hadoop.fs.RecordingLocalFileSystem.Call;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StorageConfiguration;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.table.HoodieTable;
import org.apache.hudi.testutils.HoodieWriteableTestTable;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.function.Predicate;

import static org.apache.hudi.common.testutils.SchemaTestUtil.getSchemaFromResource;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class TestHoodieTimelineArchiver extends HoodieCommonTestHarness {
  private static final HoodieSchema SCHEMA = getSchemaFromResource(TestHoodieTimelineArchiver.class, "/exampleSchema.avsc", true);

  @BeforeEach
  void setUp() throws Exception {
    initPath();
    initMetaClient();
  }

  @Test
  void archiveIfRequired_instantsAreArchived() throws Exception {
    TypedProperties advanceProperties = new TypedProperties();
    advanceProperties.put(TimelineArchiverV1.ARCHIVE_LIMIT_INSTANTS, 1L);
    HoodieWriteConfig writeConfig = HoodieWriteConfig
        .newBuilder()
        .withPath(tempDir.toString())
        .withArchivalConfig(HoodieArchivalConfig.newBuilder()
            .archiveCommitsWith(2, 3)
            .build())
        .withMarkersType("DIRECT")
        .withProperties(advanceProperties)
        .build();
    HoodieEngineContext context = new HoodieLocalEngineContext(metaClient.getStorageConf());
    HoodieStorage hoodieStorage = HoodieStorageUtils.getStorage(basePath, metaClient.getStorageConf());
    HoodieWriteableTestTable testTable = new HoodieWriteableTestTable(basePath, hoodieStorage, metaClient, SCHEMA, null, null, Option.of(context));
    testTable.addCommit(InProcessTimeGenerator.createNewInstantTime());
    testTable.addCommit(InProcessTimeGenerator.createNewInstantTime());
    testTable.addCommit(InProcessTimeGenerator.createNewInstantTime());
    testTable.addCommit(InProcessTimeGenerator.createNewInstantTime());
    testTable.addCommit(InProcessTimeGenerator.createNewInstantTime());
    HoodieTable hoodieTable = setupMockHoodieTable(context, writeConfig);

    TimelineArchiverV1 archiver = new TimelineArchiverV1<>(writeConfig, hoodieTable);
    archiver.archiveIfRequired(context);
    assertEquals(4, metaClient.reloadActiveTimeline().countInstants());
    // Run archive again with reloaded metaClient results.
    hoodieTable = setupMockHoodieTable(context, writeConfig);
    archiver = new TimelineArchiverV1<>(writeConfig, hoodieTable);
    archiver.archiveIfRequired(context);
    assertEquals(3, metaClient.reloadActiveTimeline().countInstants());
    // Run archive again with reloaded metaClient results but it's no op as timeline instants is not above max limit of 3.
    hoodieTable = setupMockHoodieTable(context, writeConfig);
    archiver = new TimelineArchiverV1<>(writeConfig, hoodieTable);
    archiver.archiveIfRequired(context);
    assertEquals(3, metaClient.reloadActiveTimeline().countInstants());

    ActiveTimelineV1 rawActiveTimeline = new ActiveTimelineV1(metaClient, false);
    assertEquals(9, rawActiveTimeline.countInstants());
  }

  /**
   * The archival lists the temporary folder once and deletes only the marker directories it finds there; when the
   * listing fails, it deletes the marker directory of every archived instant.
   */
  @ParameterizedTest
  @CsvSource({"true,false", "false,false", "true,true", "false,true"})
  void archiveIfRequired_onlyDeletesExistingMarkerDirs(boolean useLsmArchiver, boolean failTempFolderListing) throws Exception {
    HoodieWriteConfig writeConfig = HoodieWriteConfig
        .newBuilder()
        .withPath(tempDir.toString())
        .withArchivalConfig(HoodieArchivalConfig.newBuilder()
            .archiveCommitsWith(2, 3)
            .build())
        .withMarkersType("DIRECT")
        .build();
    StorageConfiguration<Configuration> conf = HadoopFSUtils.getStorageConfWithCopy(
        metaClient.getStorageConf().unwrapAs(Configuration.class));
    RecordingLocalFileSystem.register(conf.unwrap());
    if (failTempFolderListing) {
      conf.unwrap().setClass(RecordingLocalFileSystem.FILE_IMPL_KEY, TempFolderListingFailingFileSystem.class, FileSystem.class);
    }
    metaClient = HoodieTestUtils.createMetaClient(conf, basePath);
    HoodieEngineContext context = new HoodieLocalEngineContext(conf);
    HoodieStorage hoodieStorage = metaClient.getStorage();
    HoodieWriteableTestTable testTable = new HoodieWriteableTestTable(basePath, hoodieStorage, metaClient, SCHEMA, null, null, Option.of(context));
    List<String> instantTimes = new ArrayList<>();
    for (int i = 0; i < 5; i++) {
      instantTimes.add(InProcessTimeGenerator.createNewInstantTime());
      testTable.addCommit(instantTimes.get(i));
    }
    StoragePath leftOverMarkerDir = new StoragePath(metaClient.getMarkerFolderPath(instantTimes.get(1)));
    hoodieStorage.create(new StoragePath(leftOverMarkerDir, "MARKERS.type")).close();
    HoodieTable hoodieTable = setupMockHoodieTable(context, writeConfig);
    when(hoodieTable.getStorage()).thenReturn(hoodieStorage);
    HoodieTimelineArchiver archiver = useLsmArchiver
        ? new TimelineArchiverV2<>(writeConfig, hoodieTable) : new TimelineArchiverV1<>(writeConfig, hoodieTable);
    RecordingLocalFileSystem.reset();

    // three commits are archived, which the timeline-v1 archiver counts per instant state
    assertEquals(useLsmArchiver ? 3 : 9, archiver.archiveIfRequired(context));

    Predicate<Call> tempFolderListing = Call.operation("listStatus").and(Call.pathEndsWith(HoodieTableMetaClient.TEMPFOLDER_NAME));
    assertEquals(1, RecordingLocalFileSystem.count(tempFolderListing),
        () -> "Listings of the temporary folder: " + RecordingLocalFileSystem.describe(tempFolderListing));
    // without the listing, the marker directory of each archived instant is probed, per instant state for timeline v1
    long expectedCallsPerArchivedInstant = failTempFolderListing ? (useLsmArchiver ? 1 : 3) : 0;
    for (int i = 0; i < instantTimes.size(); i++) {
      Predicate<Call> markerDirCalls = Call.pathContains(HoodieTableMetaClient.TEMPFOLDER_NAME + "/" + instantTimes.get(i));
      if (i != 1) {
        assertEquals(i < 3 ? expectedCallsPerArchivedInstant : 0, RecordingLocalFileSystem.count(markerDirCalls),
            () -> "Calls on the marker directory of an instant without one: " + RecordingLocalFileSystem.describe(markerDirCalls));
      }
    }
    assertFalse(hoodieStorage.exists(leftOverMarkerDir));
    RecordingLocalFileSystem.reset();
  }

  /**
   * The LSM writer must build its config on a table upgraded to version 10.
   *
   * <p>{@code LSMTimelineWriter#getOrCreateWriterConfig} inherits the parent config's props and then
   * sets {@code metaFieldsMode=NONE} -- it writes timeline instants, not records. On an upgraded
   * table those inherited props carry {@code hoodie.meta.fields.mode=ALL}, written by
   * {@code NineToTenUpgradeHandler} for every version 9 table. If the builder treated that inherited
   * mode as authoritative over the writer's override, archival would use the wrong mode on every
   * upgraded table once it passed {@code hoodie.keep.min.commits} -- the default case.
   *
   * <p>This exercises the writer's own config construction rather than a full archival run, because
   * that construction is where the failure was: {@code getOrCreateWriterConfig} throws before any
   * instant is written.
   */
  @Test
  void lsmWriterConfigSurvivesAnUpgradedTablesInheritedMode() {
    // What an upgraded v9 -> v10 table hands down: the mode written by the upgrade handler.
    TypedProperties upgradedTableProps = new TypedProperties();
    upgradedTableProps.put(HoodieTableConfig.META_FIELDS_MODE.key(), MetaFieldsMode.ALL.name());

    HoodieWriteConfig parentConfig = HoodieWriteConfig.newBuilder()
        .withPath(tempDir.toString())
        .withProperties(upgradedTableProps)
        .build();
    assertEquals(MetaFieldsMode.ALL, parentConfig.getMetaFieldsMode(),
        "precondition: the parent config carries the upgraded table's ALL mode");

    // Exactly what LSMTimelineWriter#getOrCreateWriterConfig does.
    HoodieWriteConfig lsmConfig = HoodieWriteConfig.newBuilder()
        .withProperties(parentConfig.getProps())
        .withMetaFieldsMode(MetaFieldsMode.NONE)
        .build();

    assertEquals(MetaFieldsMode.NONE, lsmConfig.getMetaFieldsMode(),
        "the LSM writer's explicit NONE mode must win over the table's inherited ALL");
    assertFalse(lsmConfig.populateMetaFields());
  }

  /**
   * Recording file system whose listings of the temporary folder fail after they are recorded.
   */
  private static class TempFolderListingFailingFileSystem extends RecordingLocalFileSystem {
    @Override
    public FileStatus[] listStatus(Path f) throws IOException {
      FileStatus[] statuses = super.listStatus(f);
      if (f.toString().endsWith(HoodieTableMetaClient.TEMPFOLDER_NAME)) {
        throw new IOException("Simulated failure to list " + f);
      }
      return statuses;
    }
  }

  private HoodieTable setupMockHoodieTable(HoodieEngineContext context, HoodieWriteConfig writeConfig) {
    HoodieTable hoodieTable = mock(HoodieTable.class, RETURNS_DEEP_STUBS);
    when(hoodieTable.getContext()).thenReturn(context);
    when(hoodieTable.getConfig()).thenReturn(writeConfig);
    when(hoodieTable.getMetaClient()).thenReturn(metaClient);
    when(hoodieTable.getActiveTimeline()).thenReturn(metaClient.getActiveTimeline());
    when(hoodieTable.getCompletedCommitsTimeline()).thenReturn(metaClient.getCommitsTimeline().filterCompletedInstants());
    when(hoodieTable.getCompletedCleanTimeline()).thenReturn(metaClient.getActiveTimeline().getCleanerTimeline().filterCompletedInstants());
    when(hoodieTable.getCompletedSavepointTimeline()).thenReturn(metaClient.getActiveTimeline().getSavePointTimeline().filterCompletedInstants());
    when(hoodieTable.getSavepointTimestamps()).thenReturn(Collections.emptySet());
    return hoodieTable;
  }
}
