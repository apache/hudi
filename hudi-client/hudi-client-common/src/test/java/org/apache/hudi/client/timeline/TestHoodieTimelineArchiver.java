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
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.versioning.v1.ActiveTimelineV1;
import org.apache.hudi.common.testutils.HoodieCommonTestHarness;
import org.apache.hudi.common.testutils.InProcessTimeGenerator;
import org.apache.hudi.common.util.HoodieStorageUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.config.HoodieArchivalConfig;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.exception.HoodieRemoteException;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.table.HoodieTable;
import org.apache.hudi.table.marker.WriteMarkers;
import org.apache.hudi.table.marker.WriteMarkersFactory;
import org.apache.hudi.testutils.HoodieWriteableTestTable;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.MockedStatic;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.hudi.common.testutils.SchemaTestUtil.getSchemaFromResource;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;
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
   * Leftover markers of an archived instant are garbage: failing to delete them must neither fail
   * the archival round nor drop the instant from the archived timeline.
   */
  @ParameterizedTest
  @CsvSource({"true,true", "true,false", "false,true", "false,false"})
  void archiveIfRequired_failedLeftOverMarkerDeleteStillArchives(boolean preTableVersion8, boolean failOnArchiving) throws Exception {
    initPath(preTableVersion8 ? "table_v6" : "table_current");
    initMetaClient(preTableVersion8);
    TypedProperties props = new TypedProperties();
    props.put(HoodieWriteConfig.FAIL_ON_TIMELINE_ARCHIVING_ENABLE.key(), String.valueOf(failOnArchiving));
    HoodieWriteConfig writeConfig = HoodieWriteConfig
        .newBuilder()
        .withPath(basePath)
        .withArchivalConfig(HoodieArchivalConfig.newBuilder()
            .archiveCommitsWith(2, 3)
            .build())
        .withMarkersType("TIMELINE_SERVER_BASED")
        .withProperties(props)
        .build();
    HoodieEngineContext context = new HoodieLocalEngineContext(metaClient.getStorageConf());
    HoodieStorage hoodieStorage = HoodieStorageUtils.getStorage(basePath, metaClient.getStorageConf());
    HoodieWriteableTestTable testTable = new HoodieWriteableTestTable(basePath, hoodieStorage, metaClient, SCHEMA, null, null, Option.of(context));
    for (int i = 0; i < 5; i++) {
      testTable.addCommit(InProcessTimeGenerator.createNewInstantTime());
    }
    Set<String> activeBefore = requestedTimes(metaClient.reloadActiveTimeline().getInstants());

    WriteMarkers failingMarkers = mock(WriteMarkers.class);
    when(failingMarkers.deleteMarkerDir(any(), anyInt()))
        .thenThrow(new HoodieRemoteException(new IOException("Injected marker delete failure")));
    Set<String> removedFromActive;
    try (MockedStatic<WriteMarkersFactory> factory = mockStatic(WriteMarkersFactory.class)) {
      factory.when(() -> WriteMarkersFactory.get(any(), any(), anyString())).thenReturn(failingMarkers);
      HoodieTimelineArchiver archiver = TimelineArchivers.getInstance(
          metaClient.getTimelineLayoutVersion(), writeConfig, setupMockHoodieTable(context, writeConfig));
      assertEquals(preTableVersion8 ? TimelineArchiverV1.class : TimelineArchiverV2.class, archiver.getClass());
      archiver.archiveIfRequired(context);

      Set<String> activeAfter = requestedTimes(metaClient.reloadActiveTimeline().getInstants());
      removedFromActive = activeBefore.stream()
          .filter(t -> !activeAfter.contains(t))
          .collect(Collectors.toSet());
      assertTrue(removedFromActive.size() >= 2, "archival must remove several instants from the active timeline");
      // Every archived instant attempts its own marker delete, even after an earlier one failed.
      for (String requestedTime : removedFromActive) {
        factory.verify(() -> WriteMarkersFactory.get(any(), any(), eq(requestedTime)), atLeastOnce());
      }
      verify(failingMarkers, atLeast(removedFromActive.size())).deleteMarkerDir(any(), anyInt());
    }

    Set<String> archived = requestedTimes(metaClient.getArchivedTimeline().reload().getInstants());
    assertTrue(archived.containsAll(removedFromActive),
        "every instant removed from the active timeline must be in the archived timeline: archived=" + archived
            + ", removed=" + removedFromActive);
  }

  private static Set<String> requestedTimes(List<HoodieInstant> instants) {
    return instants.stream().map(HoodieInstant::requestedTime).collect(Collectors.toSet());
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
