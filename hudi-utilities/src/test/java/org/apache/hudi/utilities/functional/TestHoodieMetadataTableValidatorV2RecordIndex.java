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

import org.apache.hudi.avro.model.HoodieInstantInfo;
import org.apache.hudi.avro.model.HoodieRollbackPlan;
import org.apache.hudi.client.SparkRDDWriteClient;
import org.apache.hudi.client.WriteStatus;
import org.apache.hudi.client.transaction.lock.InProcessLockProvider;
import org.apache.hudi.common.config.HoodieCommonConfig;
import org.apache.hudi.common.config.HoodieMemoryConfig;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.fs.FSUtils;
import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.model.HoodieAvroIndexedRecord;
import org.apache.hudi.common.model.HoodieBaseFile;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.HoodieFailedWritesCleaningPolicy;
import org.apache.hudi.common.model.HoodieKey;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.WriteConcurrencyMode;
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.marker.MarkerType;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieInstantTimeGenerator;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.testutils.HoodieTestDataGenerator;
import org.apache.hudi.common.testutils.HoodieTestTable;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.config.HoodieCleanConfig;
import org.apache.hudi.config.HoodieLockConfig;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.exception.HoodieValidationException;
import org.apache.hudi.metadata.HoodieTableMetadata;
import org.apache.hudi.metadata.MetadataPartitionType;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.StoragePathInfo;
import org.apache.hudi.utilities.HoodieMetadataTableValidator;
import org.apache.hudi.utilities.HoodieMetadataTableValidatorV2;
import org.apache.hudi.utilities.util.InconclusiveCause;
import org.apache.hudi.utilities.util.MismatchReportWriter;
import org.apache.hudi.utilities.util.ValidationMode;
import org.apache.hudi.utilities.util.recordindex.RecordIndexDimension;
import org.apache.hudi.utilities.util.recordindex.RecordIndexDimension.Outcome;
import org.apache.hudi.utilities.util.recordindex.RecordIndexReportWriter;
import org.apache.hudi.utilities.util.recordindex.RecordIndexTally;
import org.apache.hudi.utilities.util.recordindex.RecordIndexValidInstants;
import org.apache.hudi.utilities.util.recordindex.RecordIndexVerdict;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.hudi.testutils.Assertions.assertNoWriteErrors;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The record index dimension of the v2 validator over real tables: global and partitioned record
 * index, COW and MOR, with table activity injected at the dimension's seams.
 */
class TestHoodieMetadataTableValidatorV2RecordIndex extends ValidatorV2RecordIndexTestBase {

  static Stream<Arguments> morShapes() {
    return Stream.of(Arguments.of(HoodieTableType.MERGE_ON_READ, false), Arguments.of(HoodieTableType.MERGE_ON_READ, true));
  }

  static Stream<Arguments> globalShapes() {
    return shapes().filter(a -> !((Boolean) a.get()[1]));
  }

  // Every shape on the current version, plus global RLI on table version 6 (partitioned RLI is 1.x only).
  static Stream<Arguments> versionedShapes() {
    return Stream.concat(
        shapes().map(a -> Arguments.of(a.get()[0], a.get()[1], CURRENT_TABLE_VERSION)),
        Stream.of(Arguments.of(HoodieTableType.COPY_ON_WRITE, false, V6), Arguments.of(HoodieTableType.MERGE_ON_READ, false, V6)));
  }

  static Stream<Arguments> versionedMorShapes() {
    return versionedShapes().filter(a -> a.get()[0] == HoodieTableType.MERGE_ON_READ);
  }

  // ------------------------------------------------------------------ healthy tables and findings

  @ParameterizedTest
  @MethodSource("versionedShapes")
  void healthyTablePasses(HoodieTableType type, boolean partitioned, int version) throws Exception {
    createTable(type, partitioned, version);
    metaClient.reloadTableConfig();
    assertEquals(version, metaClient.getTableConfig().getTableVersion().versionCode());
    if (type == HoodieTableType.MERGE_ON_READ) {
      assertTrue(anyLatestSliceHasLogFiles(), "the deletes must sit in log files");
    }
    RliRun run = run(validator(ValidationMode.EXHAUSTIVE, false));
    run.assertOutcome(Outcome.PASS);
    assertTrue(run.passed);
    assertEquals(live.size(), run.result.getTally().count(RecordIndexVerdict.MATCH));
    assertEquals(0, run.result.getTally().findingCount());
    assertFalse(run.result.getReportDir().isPresent());
  }

  @ParameterizedTest
  @MethodSource("shapes")
  void copiedBaseFileFails(HoodieTableType type, boolean partitioned) throws Exception {
    createTable(type, partitioned);
    List<HoodieBaseFile> sameGroup = twoLatestBaseFilesInOnePartition();
    int copiedKeys = keysIn(sameGroup.get(0).getStoragePath()).size();
    int overwrittenKeys = keysIn(sameGroup.get(1).getStoragePath()).size();
    copyFile(sameGroup.get(0).getStoragePath(), sameGroup.get(1).getStoragePath());

    HoodieMetadataTableValidatorV2 validator = validator(ValidationMode.EXHAUSTIVE, false);
    RliRun run = run(validator);
    run.assertOutcome(Outcome.FAIL);
    assertFalse(run.passed);
    RecordIndexTally tally = run.result.getTally();
    assertTrue(tally.count(RecordIndexVerdict.DUPLICATE_KEY) > 0, tally.toString());
    if (type == HoodieTableType.COPY_ON_WRITE) {
      // No log files, so each file's keys are exactly what the file holds.
      assertEquals(copiedKeys, tally.count(RecordIndexVerdict.DUPLICATE_KEY), tally.toString());
      assertEquals(overwrittenKeys, tally.count(RecordIndexVerdict.STALE_ENTRY), tally.toString());
    }
    assertTrue(validator.hasValidationFailure());
    assertTrue(validator.getThrowables().get(0) instanceof HoodieValidationException);
    assertTrue(validator.getThrowables().get(0).getMessage().contains("DUPLICATE_KEY="),
        validator.getThrowables().get(0).getMessage());

    String reportDir = run.result.getReportDir().get();
    Map<String, Long> written = verdictsWritten(reportDir);
    for (RecordIndexVerdict verdict : RecordIndexVerdict.values()) {
      if (verdict != RecordIndexVerdict.MATCH) {
        assertEquals(tally.count(verdict), written.getOrDefault(verdict.name(), 0L).longValue(), verdict.name());
      }
    }
    assertEquals(String.valueOf(tally.findingCount()), new String(readAll(
        new StoragePath(reportDir, MismatchReportWriter.COMPLETE_MARKER)), StandardCharsets.UTF_8));
    assertTrue(reportDir.endsWith("/" + RecordIndexReportWriter.LEAF_DIR), reportDir);
  }

  @Test
  void copiedBaseFileFailsFastWithoutReport() throws Exception {
    createTable(HoodieTableType.COPY_ON_WRITE, false);
    List<HoodieBaseFile> sameGroup = twoLatestBaseFilesInOnePartition();
    copyFile(sameGroup.get(0).getStoragePath(), sameGroup.get(1).getStoragePath());

    HoodieMetadataTableValidator.Config config = rliConfig(ValidationMode.FAIL_FAST, false);
    config.ignoreFailed = false;
    RliRun run = run(new HoodieMetadataTableValidatorV2(jsc, config, new Properties()));
    run.assertOutcome(Outcome.FAIL);
    assertTrue(run.thrown instanceof HoodieValidationException, String.valueOf(run.thrown));
    assertFalse(run.result.getReportDir().isPresent());
    assertFalse(storage.exists(new StoragePath(basePath, OUTPUT_DIR)));
  }

  // ------------------------------------------------------------------ activity after the pin

  @ParameterizedTest
  @MethodSource("shapes")
  void commitAfterPinPasses(HoodieTableType type, boolean partitioned) throws Exception {
    createTable(type, partitioned);
    int atPin = live.size();
    RliRun run = runWith(afterPin(tPrev -> {
      List<HoodieRecord> records = new ArrayList<>(dataGen.generateInserts("010", 20));
      records.addAll(dataGen.generateUpdates("010", new ArrayList<>(live.values()).subList(0, 20)));
      upsert(rliWriteConfig().build(), records);
    }));
    run.assertOutcome(Outcome.PASS);
    assertEquals(atPin, run.result.getTally().count(RecordIndexVerdict.MATCH));
    assertEquals(atPin + 20, live.size());
  }

  @ParameterizedTest
  @MethodSource("shapes")
  void clusteringAfterPinPasses(HoodieTableType type, boolean partitioned) throws Exception {
    createTable(type, partitioned);
    int atPin = live.size();
    boolean[] clustered = {false};
    RliRun run = runWith(afterPin(tPrev -> {
      try (SparkRDDWriteClient client = getHoodieWriteClient(rliWriteConfig().build())) {
        Option<String> instant = client.scheduleClustering(Option.empty());
        assertTrue(instant.isPresent(), "clustering must be scheduled");
        client.cluster(instant.get(), true);
        clustered[0] = true;
      }
    }));
    assertTrue(clustered[0]);
    run.assertOutcome(Outcome.PASS);
    assertEquals(atPin, run.result.getTally().count(RecordIndexVerdict.MATCH));
  }

  @ParameterizedTest
  @MethodSource("morShapes")
  void compactionAfterPinPasses(HoodieTableType type, boolean partitioned) throws Exception {
    createTable(type, partitioned);
    int atPin = live.size();
    boolean[] compacted = {false};
    RliRun run = runWith(afterPin(tPrev -> {
      try (SparkRDDWriteClient client = getHoodieWriteClient(rliWriteConfig().build())) {
        Option<String> instant = client.scheduleCompaction(Option.empty());
        assertTrue(instant.isPresent(), "compaction must be scheduled");
        client.compact(instant.get(), true);
        compacted[0] = true;
      }
    }));
    assertTrue(compacted[0]);
    run.assertOutcome(Outcome.PASS);
    assertEquals(atPin, run.result.getTally().count(RecordIndexVerdict.MATCH));
  }

  /** A write inflight at the pin that completes before either side is read is seen by neither. */
  @ParameterizedTest
  @MethodSource("versionedShapes")
  void inflightWriteAcrossPinPasses(HoodieTableType type, boolean partitioned, int version) throws Exception {
    createTable(type, partitioned, version);
    int atPin = live.size();
    try (SparkRDDWriteClient client = getHoodieWriteClient(rliWriteConfig().build())) {
      String instant = client.startCommit();
      List<WriteStatus> statuses;
      if (type == HoodieTableType.MERGE_ON_READ) {
        // Log delete blocks: leaked to the data side they would read as STALE entries.
        List<HoodieKey> keys = new ArrayList<>(live.values()).subList(0, 15).stream()
            .map(HoodieRecord::getKey).collect(Collectors.toList());
        statuses = client.delete(jsc.parallelize(keys, 2), instant).collect();
      } else {
        // New base files: leaked to the data side they would read as MISSING keys.
        statuses = client.insert(jsc.parallelize(dataGen.generateInserts(instant, 20), 2), instant).collect();
      }
      assertNoWriteErrors(statuses);
      RliRun run = runWith(afterPin(tPrev -> {
        assertTrue(tPrev.filterInflightsAndRequested().containsInstant(instant));
        client.commit(instant, jsc.parallelize(statuses));
      }));
      assertTrue(metaClient.reloadActiveTimeline().filterCompletedInstants().containsInstant(instant));
      run.assertOutcome(Outcome.PASS);
      assertEquals(atPin, run.result.getTally().count(RecordIndexVerdict.MATCH));
    }
  }

  /**
   * A write inflight at the pin and older than a completed one: the pinned timeline, not the latest
   * completed instant, is what keeps its log blocks out of the data side.
   */
  @ParameterizedTest
  @MethodSource("versionedMorShapes")
  void olderInflightWriteAcrossPinPasses(HoodieTableType type, boolean partitioned, int version) throws Exception {
    createTable(type, partitioned, version);
    HoodieWriteConfig multiWriter = multiWriterConfig();
    SparkRDDWriteClient older = getHoodieWriteClient(multiWriter, false);
    try {
      String olderInstant = older.startCommit();
      List<HoodieKey> keys = new ArrayList<>(live.values()).subList(0, 15).stream()
          .map(HoodieRecord::getKey).collect(Collectors.toList());
      List<WriteStatus> statuses = older.delete(jsc.parallelize(keys, 2), olderInstant).collect();
      assertNoWriteErrors(statuses);
      String newerInstant;
      try (SparkRDDWriteClient newer = getHoodieWriteClient(multiWriter, false)) {
        newerInstant = newer.startCommit();
        List<HoodieRecord> records = dataGen.generateInserts(newerInstant, 20);
        List<WriteStatus> newerStatuses = newer.insert(jsc.parallelize(records, 2), newerInstant).collect();
        assertNoWriteErrors(newerStatuses);
        assertTrue(newer.commit(newerInstant, jsc.parallelize(newerStatuses)));
        records.forEach(r -> live.put(r.getRecordKey(), r));
      }
      int atPin = live.size();
      RliRun run = runWith(afterPin(tPrev -> {
        assertTrue(tPrev.filterInflightsAndRequested().containsInstant(olderInstant));
        assertTrue(tPrev.filterCompletedInstants().containsInstant(newerInstant));
        assertTrue(compare(olderInstant, newerInstant) < 0);
        assertTrue(older.commit(olderInstant, jsc.parallelize(statuses)));
      }));
      assertNull(run.thrown, String.valueOf(run.thrown));
      assertTrue(metaClient.reloadActiveTimeline().filterCompletedInstants().containsInstant(olderInstant));
      run.assertOutcome(Outcome.PASS);
      assertEquals(atPin, run.result.getTally().count(RecordIndexVerdict.MATCH));
    } finally {
      older.close();
    }
  }

  /** A data compaction pending at the pin: the merged slice spans the plan's base and the newer logs. */
  @ParameterizedTest
  @MethodSource("morShapes")
  void pendingCompactionAtPinPasses(HoodieTableType type, boolean partitioned) throws Exception {
    createTable(type, partitioned);
    String compaction;
    try (SparkRDDWriteClient client = getHoodieWriteClient(rliWriteConfig().build())) {
      Option<String> scheduled = client.scheduleCompaction(Option.empty());
      compaction = scheduled.get();
    }
    List<HoodieRecord> records = new ArrayList<>(dataGen.generateInserts("030", 20));
    records.addAll(dataGen.generateUpdates("030", new ArrayList<>(live.values()).subList(0, 20)));
    upsert(rliWriteConfig().build(), records);
    delete(rliWriteConfig().build(), new ArrayList<>(live.values()).subList(20, 25));
    assertTrue(metaClient.reloadActiveTimeline().filterPendingCompactionTimeline().containsInstant(compaction));

    RliRun run = run(validator(ValidationMode.EXHAUSTIVE, false));
    run.assertOutcome(Outcome.PASS);
    assertEquals(live.size(), run.result.getTally().count(RecordIndexVerdict.MATCH));
  }

  /**
   * A metadata table compaction pending at the pin. Induced by removing a completed compaction's
   * commit file, which leaves it exactly as an in-progress one: plan and new base files on storage.
   */
  @ParameterizedTest
  @MethodSource("shapes")
  void pendingMetadataCompactionAtPinPasses(HoodieTableType type, boolean partitioned) throws Exception {
    createTable(type, partitioned);
    String before = latestMetadataCompaction();
    upsert(rliWriteConfig(HoodieMetadataConfig.newBuilder().withMaxNumDeltaCommitsBeforeCompaction(1)).build(),
        dataGen.generateInserts("040", 10));
    HoodieTableMetaClient mdt = metadataMetaClient();
    HoodieInstant compaction = mdt.getActiveTimeline().getCommitTimeline().filterCompletedInstants().lastInstant().get();
    assertTrue(compare(compaction.requestedTime(), before) > 0, "the metadata table must have compacted");
    deleteFromStorage(new StoragePath(mdt.getTimelinePath(), mdt.getInstantFileNameGenerator().getFileName(compaction)));
    assertTrue(metadataMetaClient().getActiveTimeline().filterPendingCompactionTimeline()
        .containsInstant(compaction.requestedTime()), "the metadata compaction must read as pending");

    RliRun run = run(validator(ValidationMode.EXHAUSTIVE, false));
    run.assertOutcome(Outcome.PASS);
    assertEquals(live.size(), run.result.getTally().count(RecordIndexVerdict.MATCH));
  }

  /** {@code _hoodie_is_deleted=true} upserts drop keys on both sides. */
  @ParameterizedTest
  @MethodSource("shapes")
  void softDeletesPass(HoodieTableType type, boolean partitioned) throws Exception {
    createTable(type, partitioned);
    List<HoodieRecord> deleted = new ArrayList<>(live.values()).subList(0, 12);
    softDelete(rliWriteConfig().build(), deleted);
    RliRun run = run(validator(ValidationMode.EXHAUSTIVE, false));
    run.assertOutcome(Outcome.PASS);
    assertEquals(live.size(), run.result.getTally().count(RecordIndexVerdict.MATCH));
    assertEquals(0, run.result.getTally().findingCount());
  }

  /** A data commit plus a metadata compaction inside the bracket is refused by the pin. */
  @ParameterizedTest
  @MethodSource("shapes")
  void commitAndMetadataCompactionInsideBracketIsRefusedByPin(HoodieTableType type, boolean partitioned)
      throws Exception {
    createTable(type, partitioned);
    String mdtCompactionBefore = latestMetadataCompaction();
    int[] attempts = {0};
    HoodieMetadataTableValidatorV2 validator = new HoodieMetadataTableValidatorV2(jsc,
        rliConfig(ValidationMode.FAIL_FAST, false), new Properties()) {
      @Override
      protected PinResult pinMetadataSnapshot(SnapshotAttempt attempt) throws IOException {
        return super.pinMetadataSnapshot(new SnapshotAttempt() {
          @Override
          public HoodieTimeline buildSnapshot() throws IOException {
            HoodieTimeline tPrev = attempt.buildSnapshot();
            if (attempts[0]++ == 0) {
              HoodieWriteConfig compacting = rliWriteConfig(HoodieMetadataConfig.newBuilder()
                  .withMaxNumDeltaCommitsBeforeCompaction(1)).build();
              upsert(compacting, dataGen.generateInserts("020", 10));
              upsert(compacting, dataGen.generateInserts("021", 10));
            }
            return tPrev;
          }

          @Override
          public HoodieTimeline reReadTimeline() {
            return attempt.reReadTimeline();
          }

          @Override
          public void discardSnapshot() throws IOException {
            attempt.discardSnapshot();
          }
        });
      }
    };
    RliRun run = run(validator);
    assertTrue(compare(latestMetadataCompaction(), mdtCompactionBefore) > 0, "the metadata table must have compacted");
    assertTrue(attempts[0] >= 2, "the first attempt must be refused");
    assertTrue(run.result.getOutcome() == Outcome.PASS || (run.result.getOutcome() == Outcome.INCONCLUSIVE
        && run.result.getInconclusive().get().getCause() == InconclusiveCause.RLI_PINNING_SKIPPED), run.result.toString());
    assertTrue(run.passed);
    assertEquals(0, run.result.getTally().findingCount());
  }

  // ------------------------------------------------------------------ inconclusive runs

  /** A record index file the metadata table still lists, gone from storage: storage lost it, no retry helps. */
  @ParameterizedTest
  @MethodSource("shapes")
  void deletedListedRecordIndexFileIsInconclusiveAsLost(HoodieTableType type, boolean partitioned) throws Exception {
    createTable(type, partitioned);
    RliRun run = runWith(afterPin(tPrev -> deleteFromStorage(anyRecordIndexFile(partitioned ? ".log." : ".hfile"))));
    assertInconclusiveOnALostListedFile(run, "record index file slice");
  }

  @ParameterizedTest
  @MethodSource("globalShapes")
  void deletedListedDataFileIsInconclusiveAsLost(HoodieTableType type, boolean partitioned) throws Exception {
    createTable(type, partitioned);
    RliRun run = runWith(afterPin(tPrev -> deleteFromStorage(twoLatestBaseFilesInOnePartition().get(0).getStoragePath())));
    assertInconclusiveOnALostListedFile(run, "data file slice");
  }

  /** A data file whose slice a later commit superseded, then removed: the scan outlasted retention. */
  @Test
  void removedSupersededDataFileIsInconclusiveAsOutlastedRetention() throws Exception {
    createTable(HoodieTableType.COPY_ON_WRITE, false);
    Properties props = new Properties();
    props.setProperty(HoodieCleanConfig.CLEANER_COMMITS_RETAINED.key(), "7");
    HoodieMetadataTableValidatorV2 validator =
        new HoodieMetadataTableValidatorV2(jsc, rliConfig(ValidationMode.FAIL_FAST, false), props);
    validator.setPhaseObserver(afterPin(tPrev -> {
      HoodieBaseFile pinned = twoLatestBaseFilesInOnePartition().get(0);
      List<HoodieRecord> inIt = keysIn(pinned.getStoragePath()).stream().map(live::get).collect(Collectors.toList());
      upsert(rliWriteConfig().build(), dataGen.generateUpdates("030", inIt));
      String partition = FSUtils.getRelativePartitionPath(metaClient.getBasePath(), pinned.getStoragePath().getParent());
      assertFalse(latestSlices(partition).stream()
          .anyMatch(s -> s.getBaseFile().isPresent() && s.getBaseFile().get().getFileName().equals(pinned.getFileName())),
          "the upsert must supersede the pinned slice");
      deleteFromStorage(pinned.getStoragePath());
    }));
    RliRun run = run(validator);
    String reason = assertInconclusiveOnARetiredFile(run);
    assertTrue(reason.contains(HoodieCleanConfig.CLEANER_COMMITS_RETAINED.key() + " (validator config: 7)"), reason);
  }

  /** A record index file a metadata table compaction superseded, then removed: the scan outlasted retention. */
  @Test
  void removedSupersededRecordIndexFileIsInconclusiveAsOutlastedRetention() throws Exception {
    createTable(HoodieTableType.COPY_ON_WRITE, false);
    String mdtCompactionBefore = latestMetadataCompaction();
    RliRun run = runWith(afterPin(tPrev -> {
      StoragePath pinned = anyRecordIndexFile(".hfile");
      HoodieWriteConfig compacting = rliWriteConfig(HoodieMetadataConfig.newBuilder()
          .withMaxNumDeltaCommitsBeforeCompaction(1)).build();
      upsert(compacting, dataGen.generateInserts("031", 10));
      upsert(compacting, dataGen.generateInserts("032", 10));
      assertTrue(compare(latestMetadataCompaction(), mdtCompactionBefore) > 0, "the metadata table must have compacted");
      deleteFromStorage(pinned);
    }));
    String reason = assertInconclusiveOnARetiredFile(run);
    assertFalse(reason.contains("(validator config"), reason);
  }

  private static void assertInconclusiveOnALostListedFile(RliRun run, String side) {
    String reason = run.assertInconclusive(InconclusiveCause.RLI_LISTED_FILE_MISSING);
    assertTrue(run.passed);
    assertTrue(reason.contains("could not read"), reason);
    assertTrue(reason.contains("FileNotFoundException") || reason.contains("NoSuchFileException"), reason);
    assertTrue(reason.contains("still listed: [" + side), reason);
    assertTrue(reason.contains("storage lost a file the table depends on"), reason);
    assertTrue(reason.contains("--validate-fs-mdt-diff"), reason);
    assertFalse(reason.contains("retry in a quieter window"), reason);
    assertTrue(run.logged(InconclusiveCause.RLI_LISTED_FILE_MISSING.marker()));
    assertFalse(run.logged(InconclusiveCause.RLI_PINNED_FILE_MISSING.marker()));
  }

  private static String assertInconclusiveOnARetiredFile(RliRun run) {
    String reason = run.assertInconclusive(InconclusiveCause.RLI_PINNED_FILE_MISSING);
    assertTrue(run.passed);
    assertTrue(reason.contains("could not read"), reason);
    assertTrue(reason.contains("FileNotFoundException") || reason.contains("NoSuchFileException"), reason);
    assertTrue(reason.contains("no longer lists the slice as latest, so the scan outlasted cleaner retention"), reason);
    assertTrue(reason.contains("retry in a quieter window"), reason);
    assertTrue(run.logged(InconclusiveCause.RLI_PINNED_FILE_MISSING.marker()));
    assertFalse(run.logged(InconclusiveCause.RLI_LISTED_FILE_MISSING.marker()));
    return reason;
  }

  @ParameterizedTest
  @MethodSource("shapes")
  void rollbackOfCompletedInstantIsInconclusive(HoodieTableType type, boolean partitioned) throws Exception {
    createTable(type, partitioned);
    String latest = metaClient.reloadActiveTimeline().getCommitsTimeline().filterCompletedInstants().lastInstant()
        .get().requestedTime();
    HoodieMetadataTableValidatorV2 validator = validator(ValidationMode.FAIL_FAST, false);
    validator.setPhaseObserver(new HoodieMetadataTableValidatorV2.PhaseObserver() {
      @Override
      public void beforeRecordIndexPostScanTimelineRead() {
        try (SparkRDDWriteClient client = getHoodieWriteClient(rliWriteConfig().build())) {
          assertTrue(client.rollback(latest));
        }
      }
    });
    RliRun run = run(validator);
    String reason = run.assertInconclusive(InconclusiveCause.RLI_REVERTED_DURING_SCAN);
    assertTrue(run.passed);
    assertTrue(reason.contains(latest), reason);
    assertTrue(run.logged(InconclusiveCause.RLI_REVERTED_DURING_SCAN.marker()));
  }

  /**
   * A rollback after the pin and before the reads removes the rolled-back deltacommit's log files
   * while their slice stays latest. The missing file is the revert's doing, not lost storage.
   */
  @ParameterizedTest
  @MethodSource("morShapes")
  void rollbackThatRemovesAPinnedLogFileIsARevertNotLostStorage(HoodieTableType type, boolean partitioned)
      throws Exception {
    createTable(type, partitioned);
    String latest = latestCompletedCommit();
    RliRun run = runWith(afterPin(tPrev -> {
      try (SparkRDDWriteClient client = getHoodieWriteClient(rliWriteConfig().build())) {
        assertTrue(client.rollback(latest));
      }
    }));
    String reason = run.assertInconclusive(InconclusiveCause.RLI_REVERTED_DURING_SCAN);
    assertTrue(run.passed);
    assertTrue(reason.contains("reverts " + latest), reason);
    assertTrue(run.logged(InconclusiveCause.RLI_REVERTED_DURING_SCAN.marker()));
    assertFalse(run.logged(InconclusiveCause.RLI_LISTED_FILE_MISSING.marker()), "a revert is not lost storage");
  }

  /**
   * A write whose metadata deltacommit completed but whose data commit did not, rolled back during the
   * scan: the rollback removes record index log files of an instant outside the pinned valid set, which
   * is a revert, not lost storage.
   */
  @Test
  void rollbackOfAFailedWriteWithACompletedMetadataDeltacommitIsARevert() throws Exception {
    createTable(HoodieTableType.COPY_ON_WRITE, false);
    // New keys, so the failed write's metadata deltacommit writes record index log files.
    insert(rliWriteConfig().build(), 20);
    String failed = latestCompletedCommit();
    HoodieInstant completed = metaClient.reloadActiveTimeline().getCommitsTimeline().filterCompletedInstants()
        .lastInstant().get();
    deleteFromStorage(new StoragePath(metaClient.getTimelinePath(),
        metaClient.getInstantFileNameGenerator().getFileName(completed)));
    assertTrue(metaClient.reloadActiveTimeline().filterInflights().containsInstant(failed));
    assertTrue(metadataMetaClient().getActiveTimeline().filterCompletedInstants().containsInstant(failed),
        "the metadata deltacommit of the failed write must be complete");
    RliRun run = runWith(afterPin(tPrev -> {
      try (SparkRDDWriteClient client = getHoodieWriteClient(rliWriteConfig().build())) {
        assertTrue(client.rollback(failed));
      }
    }));
    String reason = run.assertInconclusive(InconclusiveCause.RLI_REVERTED_DURING_SCAN);
    assertTrue(run.passed);
    assertTrue(reason.contains("files of instant(s) [" + failed + "]"), reason);
    assertTrue(reason.contains("reverts [" + failed + "]"), reason);
    assertFalse(run.logged(InconclusiveCause.RLI_LISTED_FILE_MISSING.marker()), "a revert is not lost storage");
  }

  /**
   * A rollback inside the pin bracket removes the commit the capture resolves the schema from. The
   * capture fails while the timeline moved, so the attempt is retried rather than failing the run.
   */
  @Test
  void captureFailingWhileTheTimelineMovesIsRetried() throws Exception {
    createTable(HoodieTableType.COPY_ON_WRITE, false);
    insert(rliWriteConfig().build(), 20);
    String latest = latestCompletedCommit();
    int[] captures = {0};
    HoodieMetadataTableValidatorV2 validator = validator(ValidationMode.EXHAUSTIVE, false);
    validator.setPhaseObserver(new HoodieMetadataTableValidatorV2.PhaseObserver() {
      @Override
      public void beforeRecordIndexPinCapture(HoodieTimeline tPrev) {
        if (captures[0]++ == 0) {
          assertTrue(tPrev.filterCompletedInstants().containsInstant(latest));
          try (SparkRDDWriteClient client = getHoodieWriteClient(rliWriteConfig().build())) {
            assertTrue(client.rollback(latest));
          }
        }
      }
    });
    RliRun run = run(validator);
    assertEquals(2, captures[0]);
    assertNull(run.thrown, String.valueOf(run.thrown));
    run.assertOutcome(Outcome.PASS);
    assertTrue(run.passed);
    assertTrue(run.log.stream().anyMatch(l -> l.contains("failed while the active timeline moved; the attempt is retried")),
        String.valueOf(run.log));
  }

  /** A capture that fails on a stable timeline is a real error, not an unstable attempt. */
  @Test
  void captureFailingOnAStableTimelineIsAnError() throws Exception {
    createTable(HoodieTableType.COPY_ON_WRITE, false);
    HoodieInstant latest = metaClient.reloadActiveTimeline().getCommitsTimeline().filterCompletedInstants()
        .lastInstant().get();
    int[] captures = {0};
    HoodieMetadataTableValidatorV2 validator = validator(ValidationMode.EXHAUSTIVE, false);
    validator.setPhaseObserver(new HoodieMetadataTableValidatorV2.PhaseObserver() {
      @Override
      public void beforeRecordIndexPinCapture(HoodieTimeline tPrev) {
        captures[0]++;
        // Corrupts the commit the schema is read from without changing the timeline.
        try (OutputStream out = metaClient.getStorage().create(new StoragePath(metaClient.getTimelinePath(),
            metaClient.getInstantFileNameGenerator().getFileName(latest)), true)) {
          out.write("not commit metadata".getBytes(StandardCharsets.UTF_8));
        } catch (IOException e) {
          throw new UncheckedIOException(e);
        }
      }
    });
    RliRun run = run(validator);
    assertEquals(1, captures[0]);
    assertNull(run.result);
    assertTrue(run.thrown instanceof HoodieException && !(run.thrown instanceof HoodieValidationException),
        String.valueOf(run.thrown));
    assertFalse(run.log.stream().anyMatch(l -> l.contains("the attempt is retried")), String.valueOf(run.log));
  }

  /** A rollback of a pinned completed instant that is still requested or inflight at T_aft. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void pendingRollbackOfCompletedInstantIsInconclusive(boolean inflight) throws Exception {
    createTable(HoodieTableType.COPY_ON_WRITE, false);
    String latest = latestCompletedCommit();
    HoodieMetadataTableValidatorV2 validator = validator(ValidationMode.FAIL_FAST, false);
    String[] rollback = {null};
    validator.setPhaseObserver(new HoodieMetadataTableValidatorV2.PhaseObserver() {
      @Override
      public void beforeRecordIndexPostScanTimelineRead() {
        rollback[0] = addPendingRollback(latest, inflight);
      }
    });
    RliRun run = run(validator);
    String reason = run.assertInconclusive(InconclusiveCause.RLI_REVERTED_DURING_SCAN);
    assertTrue(run.passed);
    assertTrue(reason.startsWith("rollback " + rollback[0] + " started during the scan and reverts " + latest), reason);
    assertTrue(reason.contains((inflight ? "INFLIGHT" : "REQUESTED") + " at the post-scan timeline"), reason);
  }

  /** A rollback already pending at the pin is not reported as having started during the scan. */
  @Test
  void rollbackPendingBeforeThePinIsInconclusiveAndSaysSo() throws Exception {
    createTable(HoodieTableType.COPY_ON_WRITE, false);
    String latest = latestCompletedCommit();
    String rollback = addPendingRollback(latest, false);
    RliRun run = run(validator(ValidationMode.FAIL_FAST, false));
    String reason = run.assertInconclusive(InconclusiveCause.RLI_REVERTED_DURING_SCAN);
    assertTrue(reason.startsWith("rollback " + rollback + " was already pending at the pinned timeline and reverts "
        + latest), reason);
    assertFalse(reason.contains("started during the scan"), reason);
  }

  /** A restore that runs during the scan leaves the run without a verdict. */
  @Test
  void restoreDuringTheScanIsInconclusive() throws Exception {
    createTable(HoodieTableType.COPY_ON_WRITE, false);
    List<String> completed = metaClient.reloadActiveTimeline().getCommitsTimeline().filterCompletedInstants()
        .getInstantsAsStream().map(HoodieInstant::requestedTime).collect(Collectors.toList());
    String target = completed.get(completed.size() - 2);
    HoodieMetadataTableValidatorV2 validator = validator(ValidationMode.FAIL_FAST, false);
    validator.setPhaseObserver(new HoodieMetadataTableValidatorV2.PhaseObserver() {
      @Override
      public void beforeRecordIndexPostScanTimelineRead() {
        try (SparkRDDWriteClient client = getHoodieWriteClient(rliWriteConfig().build())) {
          client.restoreToInstant(target, true);
        }
      }
    });
    RliRun run = run(validator);
    String reason = run.assertInconclusive(InconclusiveCause.RLI_REVERTED_DURING_SCAN);
    assertTrue(run.passed);
    assertTrue(reason.matches("restore \\d+ started during the scan \\(COMPLETED at the post-scan timeline\\)"), reason);
  }

  private String latestCompletedCommit() {
    return metaClient.reloadActiveTimeline().getCommitsTimeline().filterCompletedInstants().lastInstant().get()
        .requestedTime();
  }

  /** Writes a requested (and, if asked, inflight) rollback of {@code target}; returns its instant. */
  private String addPendingRollback(String target, boolean inflight) {
    try {
      String rollback = HoodieInstantTimeGenerator.formatDate(new Date(System.currentTimeMillis() + 1000));
      HoodieRollbackPlan plan = new HoodieRollbackPlan();
      plan.setInstantToRollback(new HoodieInstantInfo(target, HoodieTimeline.COMMIT_ACTION));
      plan.setRollbackRequests(Collections.emptyList());
      HoodieTestTable table = HoodieTestTable.of(HoodieTableMetaClient.reload(metaClient)).addRequestedRollback(rollback, plan);
      if (inflight) {
        table.addInflightRollback(rollback);
      }
      return rollback;
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
  }

  /**
   * Metadata log compaction rewrites a slice's blocks into one under its own deltacommit, which the
   * pinned valid set leaves out. The original blocks are still read, so each key matches exactly
   * once, and a post-pin write folded into a later log compaction stays out.
   */
  @Test
  void metadataLogCompactionIsReadThroughTheOriginalBlocks() throws Exception {
    createTable(HoodieTableType.COPY_ON_WRITE, false);
    HoodieWriteConfig logCompacting = rliWriteConfig(HoodieMetadataConfig.newBuilder()
        .withLogCompactionEnabled(true).withLogCompactBlocksThreshold(2).withMaxNumDeltaCommitsBeforeCompaction(50))
        .build();
    upsert(logCompacting, dataGen.generateUpdates("040", new ArrayList<>(live.values()).subList(0, 20)));
    upsert(logCompacting, dataGen.generateUpdates("041", new ArrayList<>(live.values()).subList(20, 40)));
    upsert(logCompacting, dataGen.generateInserts("042", 10));
    Set<String> beforePin = completedRecordIndexLogCompactions();
    assertFalse(beforePin.isEmpty(), "the record index must have been log-compacted before the pin");
    int keysAtPin = live.size();
    HoodieMetadataTableValidatorV2 validator = validator(ValidationMode.EXHAUSTIVE, false);
    validator.setPhaseObserver(afterPin(tPrev -> {
      Set<String> valid = RecordIndexValidInstants.forPinnedDataTimeline(tPrev, HoodieTableMetaClient.reload(metaClient),
          metadataMetaClient());
      assertTrue(Collections.disjoint(valid, beforePin), "log compactions are outside the valid set: " + valid);
      upsert(logCompacting, dataGen.generateInserts("043", 10));
      upsert(logCompacting, dataGen.generateInserts("044", 10));
      assertTrue(completedRecordIndexLogCompactions().size() > beforePin.size(),
          "a post-pin log compaction of the record index must run");
    }));
    RliRun run = run(validator);
    run.assertOutcome(Outcome.PASS);
    assertEquals(keysAtPin, run.result.getTally().count(RecordIndexVerdict.MATCH));
    assertEquals(0, run.result.getTally().findingCount());
  }

  /**
   * The executors read through the meta client frozen at the pin, not the validator's shared one. An
   * older write completing after the pin lands inside the pinned bound, so a shared client reloaded
   * after the pin would leak its delete blocks to the data side as STALE entries.
   */
  @Test
  void reloadingTheSharedMetaClientAfterThePinDoesNotMoveTheDataSide() throws Exception {
    createTable(HoodieTableType.MERGE_ON_READ, false);
    HoodieWriteConfig multiWriter = multiWriterConfig();
    try (SparkRDDWriteClient older = getHoodieWriteClient(multiWriter, false)) {
      String olderInstant = older.startCommit();
      List<HoodieKey> keys = new ArrayList<>(live.values()).subList(0, 15).stream()
          .map(HoodieRecord::getKey).collect(Collectors.toList());
      List<WriteStatus> statuses = older.delete(jsc.parallelize(keys, 2), olderInstant).collect();
      assertNoWriteErrors(statuses);
      insert(multiWriter, 20);
      int keysAtPin = live.size();
      HoodieTableMetaClient sharedClient = HoodieTableMetaClient.reload(metaClient);
      HoodieMetadataTableValidatorV2 validator = new HoodieMetadataTableValidatorV2(jsc,
          rliConfig(ValidationMode.EXHAUSTIVE, false), new Properties(), Option.of(sharedClient));
      validator.setPhaseObserver(afterPin(tPrev -> {
        assertTrue(tPrev.filterInflightsAndRequested().containsInstant(olderInstant));
        assertTrue(compare(olderInstant, tPrev.filterCompletedInstants().lastInstant().get().requestedTime()) < 0);
        assertTrue(older.commit(olderInstant, jsc.parallelize(statuses)));
        assertTrue(sharedClient.reloadActiveTimeline().filterCompletedInstants().containsInstant(olderInstant),
            "the shared client must have moved");
      }));
      RliRun run = run(validator);
      run.assertOutcome(Outcome.PASS);
      assertEquals(keysAtPin, run.result.getTally().count(RecordIndexVerdict.MATCH));
      assertEquals(0, run.result.getTally().findingCount());
      assertFalse(validator.getRunReports().get().isUsable(), "an RLI-only run publishes no file-slice findings");
    }
  }

  /** Completed metadata log compactions whose write stats include the record_index partition. */
  private Set<String> completedRecordIndexLogCompactions() throws IOException {
    HoodieTableMetaClient mdt = metadataMetaClient();
    HoodieTimeline deltaCommits = mdt.getActiveTimeline().getDeltaCommitTimeline().filterCompletedInstants();
    Set<String> logCompactions = new HashSet<>();
    for (HoodieInstant instant : deltaCommits.getInstants()) {
      HoodieCommitMetadata metadata = deltaCommits.readCommitMetadata(instant);
      if (metadata.getOperationType() == WriteOperationType.LOG_COMPACT
          && !metadata.getPartitionToWriteStats().getOrDefault(MetadataPartitionType.RECORD_INDEX.getPartitionPath(),
              Collections.emptyList()).isEmpty()) {
        logCompactions.add(instant.requestedTime());
      }
    }
    return logCompactions;
  }

  // ------------------------------------------------------------------ applicability and isolation

  /**
   * A record_index partition being built or rebuilt is a busy table, not an unindexed one: no
   * verdict, under the mode contract. Fail-fast passes with the marker, exhaustive fails.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void recordIndexBeingRebuiltIsInconclusive(boolean exhaustive) throws Exception {
    createTable(HoodieTableType.COPY_ON_WRITE, false);
    Properties inflight = new Properties();
    inflight.setProperty(HoodieTableConfig.TABLE_METADATA_PARTITIONS_INFLIGHT.key(), RLI_DIR);
    HoodieTableConfig.update(storage, metaClient.getMetaPath(), inflight);
    assertTrue(RecordIndexDimension.isApplicable(HoodieTableMetaClient.reload(metaClient).getTableConfig()));
    HoodieMetadataTableValidator.Config config = rliConfig(exhaustive ? ValidationMode.EXHAUSTIVE : ValidationMode.FAIL_FAST, false);
    config.ignoreFailed = false;
    RliRun run = run(new HoodieMetadataTableValidatorV2(jsc, config, new Properties()));
    String reason = run.assertInconclusive(InconclusiveCause.RLI_BEING_BUILT);
    assertTrue(reason.contains("being built or rebuilt"), reason);
    assertTrue(reason.contains("rebuild or drop the index"), reason);
    assertEquals(0, run.result.getTally().count(RecordIndexVerdict.MATCH));
    if (exhaustive) {
      assertFalse(run.passed);
      assertSame(run.result.getFailure().get(), run.thrown);
      assertTrue(run.thrown.getMessage().startsWith(InconclusiveCause.RLI_BEING_BUILT.messagePrefix()),
          run.thrown.getMessage());
    } else {
      assertTrue(run.passed);
      assertFalse(run.result.getFailure().isPresent());
      assertTrue(run.logged(InconclusiveCause.RLI_BEING_BUILT.marker()));
    }
  }

  /** The first build of the index, listed only as inflight, is the same busy table. */
  @Test
  void recordIndexBeingBuiltForTheFirstTimeIsInconclusive() throws Exception {
    createTable(HoodieTableType.COPY_ON_WRITE, false);
    Properties firstBuild = new Properties();
    firstBuild.setProperty(HoodieTableConfig.TABLE_METADATA_PARTITIONS.key(), "files");
    firstBuild.setProperty(HoodieTableConfig.TABLE_METADATA_PARTITIONS_INFLIGHT.key(), RLI_DIR);
    HoodieTableConfig.update(storage, metaClient.getMetaPath(), firstBuild);
    RliRun run = run(validator(ValidationMode.FAIL_FAST, false));
    run.assertInconclusive(InconclusiveCause.RLI_BEING_BUILT);
    assertTrue(run.passed);
    assertTrue(run.logged(InconclusiveCause.RLI_BEING_BUILT.marker()));
  }

  @Test
  void virtualKeyTableIsNotApplicable() throws Exception {
    createTable(HoodieTableType.COPY_ON_WRITE, false);
    Properties virtualKeys = new Properties();
    virtualKeys.setProperty(HoodieTableConfig.POPULATE_META_FIELDS.key(), "false");
    // The mode supersedes the legacy flag once set, and a table created here has it set to ALL.
    virtualKeys.setProperty(HoodieTableConfig.META_FIELDS_MODE.key(), "NONE");
    HoodieTableConfig.update(storage, metaClient.getMetaPath(), virtualKeys);
    RliRun run = run(validator(ValidationMode.EXHAUSTIVE, false));
    run.assertOutcome(Outcome.NOT_APPLICABLE);
    assertTrue(run.passed);
    assertEquals("table does not populate meta fields", run.result.getReason().get());
  }

  @Test
  void unpinnableRecordIndexIsPinningSkipped() throws Exception {
    createTable(HoodieTableType.COPY_ON_WRITE, false);
    HoodieMetadataTableValidatorV2 validator = new HoodieMetadataTableValidatorV2(jsc,
        rliConfig(ValidationMode.FAIL_FAST, false), new Properties()) {
      @Override
      protected PinResult pinMetadataSnapshot(SnapshotAttempt attempt) throws IOException {
        return super.pinMetadataSnapshot(neverStable(attempt));
      }
    };
    RliRun run = run(validator);
    String reason = run.assertInconclusive(InconclusiveCause.RLI_PINNING_SKIPPED);
    assertTrue(run.passed);
    assertTrue(reason.contains("every one of the 3 attempts"), reason);
    assertTrue(run.logged(InconclusiveCause.RLI_PINNING_SKIPPED.marker()));
    assertTrue(validator.getThrowables().isEmpty(), String.valueOf(validator.getThrowables()));
  }

  /**
   * Exhaustive: a record index dimension that never pinned fails the run rather than reading as clean,
   * and the handle tells that failure from a corruption one. With --ignore-failed it returns false.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void exhaustiveUnpinnableRecordIndexFails(boolean ignoreFailed) throws Exception {
    createTable(HoodieTableType.COPY_ON_WRITE, false);
    HoodieMetadataTableValidator.Config config = rliConfig(ValidationMode.EXHAUSTIVE, false);
    config.ignoreFailed = ignoreFailed;
    HoodieMetadataTableValidatorV2 validator = new HoodieMetadataTableValidatorV2(jsc, config, new Properties()) {
      @Override
      protected PinResult pinMetadataSnapshot(SnapshotAttempt attempt) throws IOException {
        return super.pinMetadataSnapshot(neverStable(attempt));
      }
    };
    RliRun run = run(validator);
    assertFalse(run.passed);
    String reason = run.assertInconclusive(InconclusiveCause.RLI_PINNING_SKIPPED);
    assertTrue(reason.contains("every one of the 3 attempts"), reason);
    HoodieValidationException failure = run.result.getFailure().get();
    assertTrue(failure.getMessage().startsWith(InconclusiveCause.RLI_PINNING_SKIPPED.messagePrefix()), failure.getMessage());
    assertTrue(validator.getThrowables().contains(failure), String.valueOf(validator.getThrowables()));
    if (ignoreFailed) {
      assertNull(run.thrown, String.valueOf(run.thrown));
    } else {
      assertSame(failure, run.thrown);
    }
    assertFalse(run.logged(InconclusiveCause.RLI_PINNING_SKIPPED.marker()), "exhaustive raises instead of skipping");
  }

  /** Exhaustive: a record index scan that lost a pinned file fails the run rather than reading as clean. */
  @Test
  void exhaustiveDeletedPinnedFileFails() throws Exception {
    createTable(HoodieTableType.COPY_ON_WRITE, false);
    HoodieMetadataTableValidator.Config config = rliConfig(ValidationMode.EXHAUSTIVE, false);
    config.ignoreFailed = false;
    HoodieMetadataTableValidatorV2 validator = new HoodieMetadataTableValidatorV2(jsc, config, new Properties());
    validator.setPhaseObserver(afterPin(tPrev -> deleteFromStorage(twoLatestBaseFilesInOnePartition().get(0).getStoragePath())));
    RliRun run = run(validator);
    assertFalse(run.passed);
    assertTrue(run.thrown instanceof HoodieValidationException, String.valueOf(run.thrown));
    String reason = run.assertInconclusive(InconclusiveCause.RLI_LISTED_FILE_MISSING);
    assertTrue(reason.contains("could not read"), reason);
    assertSame(run.result.getFailure().get(), run.thrown);
    assertTrue(run.thrown.getMessage().startsWith(InconclusiveCause.RLI_LISTED_FILE_MISSING.messagePrefix()),
        run.thrown.getMessage());
    assertFalse(run.result.getReportDir().isPresent());
  }

  /** Exhaustive: a file-slice dimension that raises a real finding still lets the RLI dimension run. */
  @Test
  void exhaustiveFileDimensionFailureStillValidatesRli() throws Exception {
    createTable(HoodieTableType.COPY_ON_WRITE, false);
    List<HoodieBaseFile> sameGroup = twoLatestBaseFilesInOnePartition();
    duplicateOf(sameGroup.get(0).getStoragePath());
    copyFile(sameGroup.get(0).getStoragePath(), sameGroup.get(1).getStoragePath());

    HoodieMetadataTableValidator.Config config = rliConfig(ValidationMode.EXHAUSTIVE, true);
    config.ignoreFailed = false;
    HoodieMetadataTableValidatorV2 validator = new HoodieMetadataTableValidatorV2(jsc, config, new Properties());
    RliRun run = run(validator);
    run.assertOutcome(Outcome.FAIL);
    assertTrue(run.thrown instanceof HoodieValidationException, String.valueOf(run.thrown));
    assertFalse(run.thrown.getMessage().startsWith("Record index validation (v2) failed"), run.thrown.getMessage());
    assertTrue(validator.getThrowables().stream().anyMatch(t -> t.getMessage().contains("DUPLICATE_KEY=")),
        String.valueOf(validator.getThrowables()));
    assertTrue(run.result.getReportDir().isPresent());
  }

  /** Exhaustive: an unpinnable FS-MDT comparison raises, after the RLI dimension has run. */
  @Test
  void exhaustiveUnpinnedFileDimensionsStillValidateRli() throws Exception {
    createTable(HoodieTableType.COPY_ON_WRITE, false);
    int[] pins = {0};
    HoodieMetadataTableValidatorV2 validator = new HoodieMetadataTableValidatorV2(jsc,
        rliConfig(ValidationMode.EXHAUSTIVE, true), new Properties()) {
      @Override
      protected PinResult pinMetadataSnapshot(SnapshotAttempt attempt) throws IOException {
        // The first pin is the FS-MDT comparison's; the record index dimension pins after it.
        return super.pinMetadataSnapshot(pins[0]++ == 0 ? neverStable(attempt) : attempt);
      }
    };
    RliRun run = run(validator);
    assertEquals(2, pins[0]);
    run.assertOutcome(Outcome.PASS);
    assertFalse(run.passed);
    assertEquals(live.size(), run.result.getTally().count(RecordIndexVerdict.MATCH));
    assertTrue(validator.getThrowables().stream().anyMatch(t -> t.getMessage().contains("Could not pin the metadata snapshot")),
        String.valueOf(validator.getThrowables()));
  }

  /**
   * A finding a file-slice dimension raises from inside a Spark job, behind a teardown, is still a
   * finding: --ignore-failed collects it and the record index dimension still runs.
   */
  @Test
  void ignoredFindingRaisedFromASparkJobIsCollected() throws Exception {
    createTable(HoodieTableType.COPY_ON_WRITE, false);
    HoodieValidationException divergence = new HoodieValidationException("simulated divergence");
    int[] pins = {0};
    HoodieMetadataTableValidatorV2 validator = new HoodieMetadataTableValidatorV2(jsc,
        rliConfig(ValidationMode.FAIL_FAST, true), new Properties()) {
      @Override
      protected PinResult pinMetadataSnapshot(SnapshotAttempt attempt) throws IOException {
        if (pins[0]++ == 0) {
          throw new HoodieException("Job aborted due to stage failure: ExecutorLostFailure (executor 2 exited)",
              divergence);
        }
        return super.pinMetadataSnapshot(attempt);
      }
    };
    RliRun run = run(validator);
    assertNull(run.thrown);
    assertFalse(run.passed);
    assertEquals(Collections.singletonList(divergence), validator.getThrowables());
    assertTrue(validator.hasValidationFailure());
    run.assertOutcome(Outcome.PASS);
  }

  /** The record index dimension reports findings in its result, so a validation exception it throws is an error. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void recordIndexThrowingAValidationExceptionIsAnError(boolean ignoreFailed) throws Exception {
    createTable(HoodieTableType.COPY_ON_WRITE, false);
    HoodieMetadataTableValidator.Config config = rliConfig(ValidationMode.FAIL_FAST, false);
    config.ignoreFailed = ignoreFailed;
    HoodieValidationException thrownByTheDimension = new HoodieValidationException("simulated internal check");
    HoodieMetadataTableValidatorV2 validator = new HoodieMetadataTableValidatorV2(jsc, config, new Properties()) {
      @Override
      protected PinResult pinMetadataSnapshot(SnapshotAttempt attempt) {
        throw thrownByTheDimension;
      }
    };
    RliRun run = run(validator);
    assertTrue(run.thrown instanceof HoodieException && !(run.thrown instanceof HoodieValidationException),
        String.valueOf(run.thrown));
    assertSame(thrownByTheDimension, run.thrown.getCause().getCause(), String.valueOf(run.thrown));
    assertTrue(validator.getThrowables().isEmpty(), String.valueOf(validator.getThrowables()));
    assertFalse(validator.hasValidationFailure());
    assertFalse(run.logged("Metadata table validation (v2) failed"));
  }

  /**
   * --ignore-failed collects an exhaustive no-verdict, and the record index error still fails the run:
   * the collected failure is raised, carrying the error.
   */
  @Test
  void ignoredNoVerdictDoesNotHideARecordIndexError() throws Exception {
    createTable(HoodieTableType.COPY_ON_WRITE, false);
    int[] pins = {0};
    HoodieMetadataTableValidatorV2 validator = new HoodieMetadataTableValidatorV2(jsc,
        rliConfig(ValidationMode.EXHAUSTIVE, true), new Properties()) {
      @Override
      protected PinResult pinMetadataSnapshot(SnapshotAttempt attempt) throws IOException {
        if (pins[0]++ == 0) {
          return super.pinMetadataSnapshot(neverStable(attempt));
        }
        throw new IOException("simulated record index pin failure");
      }
    };
    RliRun run = run(validator);
    assertEquals(2, pins[0]);
    assertNull(run.result);
    assertEquals(1, validator.getThrowables().size(), String.valueOf(validator.getThrowables()));
    assertSame(validator.getThrowables().get(0), run.thrown);
    assertTrue(run.thrown.getMessage().contains("Could not pin the metadata snapshot"), run.thrown.getMessage());
    assertEquals(1, run.thrown.getSuppressed().length, Arrays.toString(run.thrown.getSuppressed()));
    assertEquals("simulated record index pin failure", run.thrown.getSuppressed()[0].getMessage());
  }

  /**
   * --ignore-failed with real findings and a record index error that looks like infrastructure: the
   * findings are raised and kept, and the run never claims the table was found consistent. Run through
   * the v1 entry point, which must keep v2's collected findings when v2 throws.
   */
  @Test
  void ignoredFindingsAreRaisedAheadOfARecordIndexError() throws Exception {
    plantDuplicateKeyAndDuplicateBaseFile();
    HoodieMetadataTableValidator.Config config = rliConfig(ValidationMode.FAIL_FAST, true);
    config.ignoreFailed = true;
    HoodieMetadataTableValidator validator = new HoodieMetadataTableValidator(jsc, config);
    validator.setV2PhaseObserver(afterPin(tPrev -> {
      throw new HoodieException("Job aborted due to stage failure: ExecutorLostFailure (executor 2 exited)");
    }));
    List<String> logged = new ArrayList<>();
    Throwable[] raised = {null};
    runCapturingValidatorLogs(() -> {
      try {
        validator.run();
      } catch (Throwable t) {
        raised[0] = t;
      }
    }, logged);
    assertTrue(raised[0] instanceof HoodieValidationException, String.valueOf(raised[0]));
    assertTrue(raised[0].getMessage().startsWith("Validation of duplicate base files (v2) failed"),
        raised[0].getMessage());
    assertEquals(1, raised[0].getSuppressed().length, Arrays.toString(raised[0].getSuppressed()));
    assertTrue(raised[0].getSuppressed()[0].getCause().getMessage().contains("ExecutorLostFailure"),
        String.valueOf(raised[0].getSuppressed()[0]));
    assertTrue(validator.hasValidationFailure(), "the v1 entry point must keep the findings v2 collected");
    assertFalse(logged.stream().anyMatch(l -> l.contains("MDT_VALIDATOR_INFRA_FAILURE")), String.valueOf(logged));
  }

  /** A raised file-slice failure carries the record index failure, so the operator reads both. */
  @Test
  void raisedFileSliceFailureCarriesTheRecordIndexFailure() throws Exception {
    plantDuplicateKeyAndDuplicateBaseFile();
    HoodieMetadataTableValidator.Config config = rliConfig(ValidationMode.EXHAUSTIVE, true);
    config.ignoreFailed = false;
    HoodieMetadataTableValidatorV2 validator = new HoodieMetadataTableValidatorV2(jsc, config, new Properties());
    RliRun run = run(validator);
    run.assertOutcome(Outcome.FAIL);
    assertTrue(run.thrown instanceof HoodieValidationException, String.valueOf(run.thrown));
    assertTrue(run.thrown.getMessage().contains("duplicate base files (v2)"), run.thrown.getMessage());
    assertEquals(1, run.thrown.getSuppressed().length, Arrays.toString(run.thrown.getSuppressed()));
    assertSame(run.result.getFailure().get(), run.thrown.getSuppressed()[0]);
    assertTrue(run.thrown.getSuppressed()[0].getMessage().contains("DUPLICATE_KEY="),
        run.thrown.getSuppressed()[0].getMessage());
  }

  /** --ignore-failed returns false, collects every failure and still publishes the record index result. */
  @ParameterizedTest
  @MethodSource("modes")
  void ignoredFileSliceAndRecordIndexFailuresAreBothCollected(ValidationMode mode) throws Exception {
    plantDuplicateKeyAndDuplicateBaseFile();
    HoodieMetadataTableValidator.Config config = rliConfig(mode, true);
    config.ignoreFailed = true;
    HoodieMetadataTableValidatorV2 validator = new HoodieMetadataTableValidatorV2(jsc, config, new Properties());
    RliRun run = run(validator);
    assertNull(run.thrown);
    assertFalse(run.passed);
    run.assertOutcome(Outcome.FAIL);
    List<Throwable> collected = validator.getThrowables();
    // One per dimension: the planted copy fails the duplicate check, the FS-MDT comparison and the record index.
    assertEquals(3, collected.size(), String.valueOf(collected));
    assertTrue(collected.get(0).getMessage().startsWith("Validation of duplicate base files (v2) failed"),
        String.valueOf(collected));
    assertTrue(collected.get(1).getMessage().startsWith("Validation of latest file slices (v2) failed"),
        String.valueOf(collected));
    assertSame(run.result.getFailure().get(), collected.get(2));
  }

  static Stream<ValidationMode> modes() {
    return Stream.of(ValidationMode.FAIL_FAST, ValidationMode.EXHAUSTIVE);
  }

  /** A COW table with a duplicate base file in one slice whose copy also duplicates its record keys. */
  private void plantDuplicateKeyAndDuplicateBaseFile() throws Exception {
    createTable(HoodieTableType.COPY_ON_WRITE, false);
    List<HoodieBaseFile> sameGroup = twoLatestBaseFilesInOnePartition();
    duplicateOf(sameGroup.get(0).getStoragePath());
    copyFile(sameGroup.get(0).getStoragePath(), sameGroup.get(1).getStoragePath());
  }

  @Test
  void noRecordIndexIsNotApplicable() throws Exception {
    initMetaClient(HoodieTableType.COPY_ON_WRITE, new Properties());
    insert(writeConfig(HoodieMetadataConfig.newBuilder().enable(true)).build(), 50);
    RliRun run = run(validator(ValidationMode.FAIL_FAST, false));
    run.assertOutcome(Outcome.NOT_APPLICABLE);
    assertTrue(run.passed);
    assertTrue(run.result.getReason().get().startsWith("the table has no record_index metadata partition"),
        run.result.getReason().get());
  }

  /** A planted duplicate base file fails the duplicate dimension, and an RLI-only run never looks. */
  @Test
  void rliOnlyRunValidatesOnlyRli() throws Exception {
    createTable(HoodieTableType.COPY_ON_WRITE, false);
    duplicateOf(twoLatestBaseFilesInOnePartition().get(0).getStoragePath());

    RliRun run = run(validator(ValidationMode.FAIL_FAST, false));
    run.assertOutcome(Outcome.PASS);
    assertTrue(run.passed);
    assertFalse(runValidator(ValidationMode.FAIL_FAST, true, "", "", true, false),
        "the planted duplicate must fail the duplicate dimension");
  }

  @ParameterizedTest
  @MethodSource("morShapes")
  void smallRowsPerTaskStillCompletes(HoodieTableType type, boolean partitioned) throws Exception {
    createTable(type, partitioned);
    HoodieMetadataTableValidator.Config config = rliConfig(ValidationMode.FAIL_FAST, false);
    config.recordIndexLocationsRowsPerTask = 10;
    config.recordIndexLocationsReadParallelism = 2;
    Properties props = new Properties();
    props.setProperty(HoodieMetadataConfig.MAX_READER_MEMORY_PROP.key(), String.valueOf(1024 * 1024));
    props.setProperty(HoodieCommonConfig.SPILLABLE_DISK_MAP_TYPE.key(), "BITCASK");
    String compactionMemoryKey = HoodieMemoryConfig.MAX_MEMORY_FOR_COMPACTION.key();
    jsc.hadoopConfiguration().set(compactionMemoryKey, String.valueOf(1024 * 1024));
    RliRun run;
    try {
      run = run(new HoodieMetadataTableValidatorV2(jsc, config, props));
    } finally {
      jsc.hadoopConfiguration().unset(compactionMemoryKey);
    }
    run.assertOutcome(Outcome.PASS);
    assertEquals(live.size(), run.result.getTally().count(RecordIndexVerdict.MATCH));
    Pattern tasks = Pattern.compile("matching across (\\d+) task");
    int matchTasks = run.log.stream().map(tasks::matcher).filter(Matcher::find)
        .mapToInt(m -> Integer.parseInt(m.group(1))).findFirst().orElse(0);
    assertTrue(matchTasks >= (live.size() * 2) / 10, "tasks=" + matchTasks);
  }

  @ParameterizedTest
  @MethodSource("shapes")
  void rliRowEstimateCoversEveryLiveKey(HoodieTableType type, boolean partitioned) throws Exception {
    createTable(type, partitioned);
    HoodieTableMetaClient mdt = metadataMetaClient();
    String latest = mdt.getActiveTimeline().filterCompletedInstants().lastInstant().get().requestedTime();
    long estimate = RecordIndexDimension.estimateRliRows(mdt, latest);
    // Over-estimates by design (updates and deletes count again), never under the live keys.
    assertTrue(estimate >= live.size(), "estimate=" + estimate + " live=" + live.size());
    assertEquals(0L, RecordIndexDimension.estimateRliRows(mdt, null));
  }

  // ------------------------------------------------------------------ the table

  // Lazy failed-write cleaning, so a second writer leaves the first one's inflight write alone; direct
  // markers, so closing one client's timeline server cannot break the other's write.
  private HoodieWriteConfig multiWriterConfig() {
    return rliWriteConfig()
        .withMarkersType(MarkerType.DIRECT.name())
        .withEmbeddedTimelineServerEnabled(false)
        .withWriteConcurrencyMode(WriteConcurrencyMode.OPTIMISTIC_CONCURRENCY_CONTROL)
        .withCleanConfig(HoodieCleanConfig.newBuilder()
            .withFailedWritesCleaningPolicy(HoodieFailedWritesCleaningPolicy.LAZY).build())
        .withLockConfig(HoodieLockConfig.newBuilder().withLockProvider(InProcessLockProvider.class).build())
        .build();
  }

  private void softDelete(HoodieWriteConfig cfg, List<HoodieRecord> records) throws IOException {
    try (SparkRDDWriteClient client = getHoodieWriteClient(cfg)) {
      String instant = client.startCommit();
      long later = System.currentTimeMillis() + 1_000_000L;
      List<HoodieRecord> deletes = new ArrayList<>();
      for (HoodieRecord record : records) {
        deletes.add(new HoodieAvroIndexedRecord(record.getKey(), dataGen.generateRandomValueAsPerSchema(
            HoodieTestDataGenerator.TRIP_EXAMPLE_SCHEMA, record.getKey(), instant, false, true, later)));
      }
      List<WriteStatus> statuses = client.upsert(jsc.parallelize(deletes, 2), instant).collect();
      assertNoWriteErrors(statuses);
      client.commit(instant, jsc.parallelize(statuses));
      records.forEach(r -> live.remove(r.getRecordKey()));
    }
  }

  // The real snapshot build, against a re-read that never matches it: a continuously written table.
  private static HoodieMetadataTableValidatorV2.SnapshotAttempt neverStable(HoodieMetadataTableValidatorV2.SnapshotAttempt attempt) {
    return new HoodieMetadataTableValidatorV2.SnapshotAttempt() {
      @Override
      public HoodieTimeline buildSnapshot() throws IOException {
        return attempt.buildSnapshot();
      }

      @Override
      public HoodieTimeline reReadTimeline() {
        return attempt.reReadTimeline().filter(instant -> false);
      }

      @Override
      public void discardSnapshot() throws IOException {
        attempt.discardSnapshot();
      }
    };
  }

  private boolean anyLatestSliceHasLogFiles() {
    return Stream.of(dataGen.getPartitionPaths()).anyMatch(p -> latestSlices(p).stream().anyMatch(FileSlice::hasLogFiles));
  }

  private List<HoodieBaseFile> twoLatestBaseFilesInOnePartition() {
    for (String partition : dataGen.getPartitionPaths()) {
      List<HoodieBaseFile> baseFiles = latestSlices(partition).stream().filter(s -> s.getBaseFile().isPresent())
          .map(s -> s.getBaseFile().get()).collect(Collectors.toList());
      if (baseFiles.size() >= 2) {
        return baseFiles;
      }
    }
    throw new AssertionError("no partition holds two latest base files");
  }

  private StoragePath anyRecordIndexFile(String marker) {
    try {
      StoragePath rli = new StoragePath(HoodieTableMetadata.getMetadataTableBasePath(metaClient.getBasePath()), RLI_DIR);
      for (StoragePathInfo info : storage.listDirectEntries(rli)) {
        if (info.isFile() && info.getPath().getName().contains(marker)) {
          return info.getPath();
        }
      }
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
    throw new AssertionError("no record index file named *" + marker + "*");
  }

  private String latestMetadataCompaction() {
    HoodieTableMetaClient mdt = HoodieTableMetaClient.builder().setConf(storageConf)
        .setBasePath(HoodieTableMetadata.getMetadataTableBasePath(metaClient.getBasePath())).build();
    return mdt.getActiveTimeline().getCommitTimeline().filterCompletedInstants().lastInstant()
        .map(HoodieInstant::requestedTime).orElse("");
  }

  private static int compare(String a, String b) {
    return a.compareTo(b);
  }

  // ------------------------------------------------------------------ running the validator

  private RliRun runWith(HoodieMetadataTableValidatorV2.PhaseObserver observer) {
    HoodieMetadataTableValidatorV2 validator = validator(ValidationMode.FAIL_FAST, false);
    validator.setPhaseObserver(observer);
    return run(validator);
  }

  @FunctionalInterface
  private interface PinAction {
    void run(HoodieTimeline tPrev) throws Exception;
  }

  private static HoodieMetadataTableValidatorV2.PhaseObserver afterPin(PinAction action) {
    boolean[] called = {false};
    return new HoodieMetadataTableValidatorV2.PhaseObserver() {
      @Override
      public void afterRecordIndexSnapshotPinned(HoodieTimeline tPrev) {
        assertFalse(called[0], "the record index pin seam runs once");
        called[0] = true;
        try {
          action.run(tPrev);
        } catch (Exception e) {
          throw new RuntimeException(e);
        }
      }
    };
  }
}
