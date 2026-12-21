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
import org.apache.hudi.common.data.HoodieListData;
import org.apache.hudi.common.engine.LocalTaskContextSupplier;
import org.apache.hudi.common.fs.FSUtils;
import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.HoodieFileFormat;
import org.apache.hudi.common.model.HoodieFileGroup;
import org.apache.hudi.common.model.HoodieKey;
import org.apache.hudi.common.model.HoodieLogFile;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.HoodieWriteStat;
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.TableSchemaResolver;
import org.apache.hudi.common.table.timeline.HoodieActiveTimeline;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.view.HoodieTableFileSystemView;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.core.io.storage.HoodieAvroFileWriter;
import org.apache.hudi.core.io.storage.HoodieFileWriterFactory;
import org.apache.hudi.core.io.storage.HoodieIOFactory;
import org.apache.hudi.metadata.FilesPartitionOnlyMetadataWriter;
import org.apache.hudi.metadata.HoodieBackedTableMetadata;
import org.apache.hudi.metadata.HoodieTableMetadata;
import org.apache.hudi.metadata.MetadataPartitionType;
import org.apache.hudi.metadata.RawKey;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.StoragePathInfo;
import org.apache.hudi.utilities.HoodieMetadataTableValidatorV2;
import org.apache.hudi.utilities.util.ValidationMode;
import org.apache.hudi.utilities.util.recordindex.RecordIndexDimension.Outcome;
import org.apache.hudi.utilities.util.recordindex.RecordIndexTally;
import org.apache.hudi.utilities.util.recordindex.RecordIndexVerdict;

import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.hudi.common.model.HoodieRecord.RECORD_KEY_METADATA_FIELD;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Data files injected into or removed from a table, with the metadata table's FILES partition changed
 * to match and the record index left alone: the FS-MDT comparison stays clean, and only the record
 * index dimension may disagree.
 */
class TestHoodieMetadataTableValidatorV2RecordIndexCorruption extends ValidatorV2RecordIndexTestBase {

  private static final String ROW_KEY_FIELD = "_row_key";
  private static final String WRITE_TOKEN = "1-0-1";

  // ------------------------------------------------------------------ scenarios

  /** A whole file group, every slice's base and log files, gone from storage and from FILES. */
  @ParameterizedTest
  @MethodSource("shapes")
  void removedFileGroupLeavesStaleEntries(HoodieTableType type, boolean partitioned) throws Exception {
    createTable(type, partitioned);
    // Chosen on the condition, not asserted after the fact: which groups the random upsert touches varies.
    FileSlice victim = anySlice(s -> type == HoodieTableType.COPY_ON_WRITE ? filesOfGroup(s).size() > 1 : s.hasLogFiles());
    Set<String> removed = liveKeysOf(victim);
    assertFalse(removed.isEmpty());

    List<StoragePath> groupFiles = filesOfGroup(victim);
    assertTrue(groupFiles.size() > 1, "the file group must hold more than one file: " + groupFiles);

    commitOutsideTheIndex(instant -> {
      FilesDelta delta = new FilesDelta();
      groupFiles.forEach(delta::delete);
      return delta;
    });

    assertRliOnlyFindings(expect(RecordIndexVerdict.STALE_ENTRY, removed), live.size() - removed.size());
  }

  /** A new committed file group holding keys the record index has never seen. */
  @ParameterizedTest
  @MethodSource("shapes")
  void injectedFileGroupHasMissingKeys(HoodieTableType type, boolean partitioned) throws Exception {
    createTable(type, partitioned);
    FileSlice template = anySlice(s -> true);
    Set<String> injected = new HashSet<>();

    commitOutsideTheIndex(instant -> new FilesDelta().add(writeBaseFile(template.getPartitionPath(),
        UUID.randomUUID().toString(), instant, withNewKeys(liveRecordsOf(template), 12, injected))));

    assertEquals(12, injected.size());
    assertRliOnlyFindings(expect(RecordIndexVerdict.MISSING_IN_RLI, injected), live.size());
  }

  /** A file group's latest base file rewritten, in a new slice, without some of its live records. */
  @ParameterizedTest
  @MethodSource("shapes")
  void rewrittenBaseFileWithFewerRecordsLeavesStaleEntries(HoodieTableType type, boolean partitioned) throws Exception {
    createTable(type, partitioned);
    FileSlice victim = anySlice(s -> liveKeysOf(s).size() >= 4);
    List<GenericRecord> kept = liveRecordsOf(victim);
    kept.sort(Comparator.comparing(TestHoodieMetadataTableValidatorV2RecordIndexCorruption::keyOf));
    Set<String> dropped = new HashSet<>();
    for (GenericRecord record : kept.subList(0, kept.size() / 2)) {
      dropped.add(keyOf(record));
    }
    List<GenericRecord> rewritten = new ArrayList<>(kept.subList(kept.size() / 2, kept.size()));

    commitOutsideTheIndex(instant -> new FilesDelta().add(
        writeBaseFile(victim.getPartitionPath(), victim.getFileId(), instant, rewritten)));

    assertRliOnlyFindings(expect(RecordIndexVerdict.STALE_ENTRY, dropped), live.size() - dropped.size());
  }

  /** A file group's latest base file rewritten, in a new slice, with records the index has never seen. */
  @ParameterizedTest
  @MethodSource("shapes")
  void rewrittenBaseFileWithExtraRecordsHasMissingKeys(HoodieTableType type, boolean partitioned) throws Exception {
    createTable(type, partitioned);
    FileSlice victim = anySlice(s -> !liveKeysOf(s).isEmpty());
    Set<String> added = new HashSet<>();
    List<GenericRecord> rewritten = liveRecordsOf(victim);
    rewritten.addAll(withNewKeys(rewritten, 9, added));

    commitOutsideTheIndex(instant -> new FilesDelta().add(
        writeBaseFile(victim.getPartitionPath(), victim.getFileId(), instant, rewritten)));

    assertEquals(9, added.size());
    assertRliOnlyFindings(expect(RecordIndexVerdict.MISSING_IN_RLI, added), live.size());
  }

  /** A new file group in the same partition holding copies of another file group's live records. */
  @ParameterizedTest
  @MethodSource("shapes")
  void injectedFileGroupDuplicatingKeysInItsPartition(HoodieTableType type, boolean partitioned) throws Exception {
    createTable(type, partitioned);
    FileSlice source = anySlice(s -> !liveKeysOf(s).isEmpty());
    Set<String> duplicated = liveKeysOf(source);

    commitOutsideTheIndex(instant -> new FilesDelta().add(writeBaseFile(source.getPartitionPath(),
        UUID.randomUUID().toString(), instant, liveRecordsOf(source))));

    assertRliOnlyFindings(expect(RecordIndexVerdict.DUPLICATE_KEY, duplicated), live.size() - duplicated.size());
  }

  /**
   * The same copies placed in another partition. A global record index holds one entry per key, so
   * these are duplicates; a partitioned one scopes keys by partition, so they are new keys it lacks.
   */
  @ParameterizedTest
  @MethodSource("shapes")
  void injectedFileGroupDuplicatingKeysInAnotherPartition(HoodieTableType type, boolean partitioned) throws Exception {
    createTable(type, partitioned);
    FileSlice source = anySlice(s -> !liveKeysOf(s).isEmpty());
    String otherPartition = Stream.of(dataGen.getPartitionPaths())
        .filter(p -> !p.equals(source.getPartitionPath()) && !latestSlices(p).isEmpty()).sorted().findFirst().get();
    assertFalse(latestSlices(otherPartition).isEmpty(), "the other partition must already exist");
    Set<String> copied = liveKeysOf(source);

    commitOutsideTheIndex(instant -> new FilesDelta().add(writeBaseFile(otherPartition,
        UUID.randomUUID().toString(), instant, liveRecordsOf(source))));

    if (partitioned) {
      assertRliOnlyFindings(expect(RecordIndexVerdict.MISSING_IN_RLI, copied), live.size());
    } else {
      assertRliOnlyFindings(expect(RecordIndexVerdict.DUPLICATE_KEY, copied), live.size() - copied.size());
    }
  }

  // ------------------------------------------------------------------ asserting the findings

  private static Map<RecordIndexVerdict, Set<String>> expect(RecordIndexVerdict verdict, Set<String> keys) {
    Map<RecordIndexVerdict, Set<String>> expected = new EnumMap<>(RecordIndexVerdict.class);
    expected.put(verdict, keys);
    return expected;
  }

  /**
   * Runs the record index dimension alone and then with the file-slice dimensions on, in exhaustive
   * mode. Both must report exactly {@code expected}; the file-slice dimensions must find nothing.
   */
  private void assertRliOnlyFindings(Map<RecordIndexVerdict, Set<String>> expected, int expectedMatches) throws IOException {
    HoodieMetadataTableValidatorV2 rliOnly = validator(ValidationMode.EXHAUSTIVE, false);
    RecordIndexTally tally = assertFindings(rliOnly, run(rliOnly), expected, expectedMatches);
    assertEquals(1, rliOnly.getThrowables().size(), String.valueOf(rliOnly.getThrowables()));

    HoodieMetadataTableValidatorV2 all = validator(ValidationMode.EXHAUSTIVE, true);
    RliRun control = run(all);
    assertEquals(tally.toString(), assertFindings(all, control, expected, expectedMatches).toString());
    // The record index failure is the run's only one: the FS-MDT and duplicate dimensions found nothing.
    assertEquals(1, all.getThrowables().size(), String.valueOf(all.getThrowables()));
    assertTrue(all.getThrowables().get(0).getMessage().startsWith("Record index validation (v2) failed"),
        all.getThrowables().get(0).getMessage());
    assertTrue(control.log.stream().anyMatch(line -> line.startsWith("FS-MDT diff for table")
        && line.contains(": 0 record(s) across ") && !line.contains(" across 0 partition")),
        "the FS-MDT comparison must run over at least one partition and find no difference");
    assertTrue(control.logged("Duplicate base file detection (v2) completed for table"), "the duplicate dimension must run");
    assertFalse(control.log.stream().anyMatch(line -> line.contains("duplicate base file suspect(s) in table")),
        String.valueOf(control.log));
  }

  private RecordIndexTally assertFindings(HoodieMetadataTableValidatorV2 validator, RliRun run,
                                          Map<RecordIndexVerdict, Set<String>> expected, int expectedMatches)
      throws IOException {
    run.assertOutcome(Outcome.FAIL);
    assertFalse(run.passed);
    assertTrue(validator.hasValidationFailure());
    RecordIndexTally tally = run.result.getTally();
    Map<String, List<String>> written = keysWritten(run.result.getReportDir().get());
    for (RecordIndexVerdict verdict : RecordIndexVerdict.values()) {
      if (verdict == RecordIndexVerdict.MATCH) {
        assertEquals(expectedMatches, tally.count(verdict), tally.toString());
        continue;
      }
      Set<String> keys = expected.getOrDefault(verdict, Collections.emptySet());
      assertEquals(keys.size(), tally.count(verdict), verdict + ": " + tally);
      List<String> reported = written.getOrDefault(verdict.name(), Collections.emptyList());
      assertEquals(keys.size(), reported.size(), verdict.name());
      assertEquals(keys, new HashSet<>(reported), verdict.name());
    }
    return tally;
  }

  // ------------------------------------------------------------------ changing the table

  /** The storage changes of one data commit: files written under the commit, and files removed. */
  private static final class FilesDelta {
    private final List<StoragePath> added = new ArrayList<>();
    private final List<StoragePath> deleted = new ArrayList<>();

    FilesDelta add(StoragePath file) {
      added.add(file);
      return this;
    }

    FilesDelta delete(StoragePath file) {
      deleted.add(file);
      return this;
    }
  }

  @FunctionalInterface
  private interface StorageChange {
    FilesDelta apply(String instant) throws IOException;
  }

  /**
   * One completed data commit whose metadata table deltacommit carries only the FILES records that
   * describe {@code change}. The metadata write lands while the data instant is inflight, as a real
   * writer's does, so readers accept the block only once the data instant completes.
   * Test-only shortcuts that neither the view nor the validator reads: prevCommit is NULL_COMMIT, a MOR
   * deltacommit writes a base file, and scenario 5b's copies keep the source partition in their data column.
   */
  private void commitOutsideTheIndex(StorageChange change) throws Exception {
    Map<String, Long> rliFilesBefore = recordIndexFiles();
    long rliEntriesBefore = recordIndexEntryCount();
    assertTrue(rliEntriesBefore >= live.size(), "every live key must have an entry: " + rliEntriesBefore);

    metaClient = HoodieTableMetaClient.reload(metaClient);
    String schema = new TableSchemaResolver(metaClient).getTableSchema(false).toString();
    String action = metaClient.getCommitActionType();
    String instant = metaClient.createNewInstantTime(false);
    HoodieActiveTimeline timeline = metaClient.getActiveTimeline();
    HoodieInstant requested = metaClient.createNewInstant(HoodieInstant.State.REQUESTED, action, instant);
    timeline.createNewInstant(requested);
    timeline.transitionRequestedToInflight(requested, Option.empty());

    FilesDelta delta = change.apply(instant);
    HoodieCommitMetadata commitMetadata = new HoodieCommitMetadata();
    commitMetadata.setOperationType(WriteOperationType.UPSERT);
    commitMetadata.addMetadata(HoodieCommitMetadata.SCHEMA_KEY, schema);
    Map<String, Map<String, Long>> added = new TreeMap<>();
    Map<String, List<String>> deleted = new TreeMap<>();
    for (StoragePath file : delta.added) {
      String partition = relativePartitionOf(file);
      long size = storage.getPathInfo(file).getLength();
      added.computeIfAbsent(partition, p -> new HashMap<>()).put(file.getName(), size);
      commitMetadata.addWriteStat(partition, writeStat(partition, file, instant, size));
    }
    for (StoragePath file : delta.deleted) {
      deleteFromStorage(file);
      deleted.computeIfAbsent(relativePartitionOf(file), p -> new ArrayList<>()).add(file.getName());
    }
    try (FilesPartitionOnlyMetadataWriter writer =
             new FilesPartitionOnlyMetadataWriter(storageConf, rliWriteConfig().build(), context)) {
      writer.commitFilesChanges(instant, added, deleted);
    }
    timeline.saveAsComplete(metaClient.createNewInstant(HoodieInstant.State.INFLIGHT, action, instant),
        Option.of(commitMetadata));
    metaClient = HoodieTableMetaClient.reload(metaClient);
    assertTrue(metaClient.getActiveTimeline().filterCompletedInstants().containsInstant(instant));

    HoodieTableMetaClient mdt = metadataMetaClient();
    HoodieInstant mdtInstant = mdt.getActiveTimeline().getDeltaCommitTimeline().filterCompletedInstants()
        .filter(i -> i.requestedTime().equals(instant)).lastInstant().get();
    assertEquals(Collections.singleton(MetadataPartitionType.FILES.getPartitionPath()),
        mdt.getActiveTimeline().readCommitMetadata(mdtInstant).getPartitionToWriteStats().keySet());
    assertEquals(rliFilesBefore, recordIndexFiles(), "the record index files must not change");
    assertEquals(rliEntriesBefore, recordIndexEntryCount(), "the record index must not change");
  }

  private static HoodieWriteStat writeStat(String partition, StoragePath file, String instant, long size) {
    HoodieWriteStat stat = new HoodieWriteStat();
    stat.setPartitionPath(partition);
    stat.setPath(partition + "/" + file.getName());
    stat.setFileId(FSUtils.getFileId(file.getName()));
    stat.setPrevCommit(HoodieWriteStat.NULL_COMMIT);
    stat.setTotalWriteBytes(size);
    stat.setFileSizeInBytes(size);
    stat.setTotalWriteErrors(0);
    return stat;
  }

  /** A base file holding {@code records}, their meta fields set as a writer at {@code instant} sets them. */
  private StoragePath writeBaseFile(String partition, String fileId, String instant, List<GenericRecord> records)
      throws IOException {
    assertFalse(records.isEmpty());
    StoragePath path = new StoragePath(new StoragePath(basePath, partition),
        FSUtils.makeBaseFileName(instant, WRITE_TOKEN, fileId, HoodieFileFormat.PARQUET.getFileExtension()));
    try (HoodieAvroFileWriter writer = (HoodieAvroFileWriter) HoodieFileWriterFactory.getFileWriter(instant, path,
        storage, rliWriteConfig().build(), HoodieSchema.fromAvroSchema(records.get(0).getSchema()), new LocalTaskContextSupplier(),
        HoodieRecord.HoodieRecordType.AVRO)) {
      for (GenericRecord record : records) {
        writer.writeAvroWithMetadata(new HoodieKey(keyOf(record), partition), record);
      }
    }
    assertEquals(records.stream().map(TestHoodieMetadataTableValidatorV2RecordIndexCorruption::keyOf)
        .collect(Collectors.toSet()), keysIn(path));
    return path;
  }

  /** {@code count} copies of {@code template}'s first record under fresh keys, which go into {@code keys}. */
  private static List<GenericRecord> withNewKeys(List<GenericRecord> template, int count, Set<String> keys) {
    List<GenericRecord> records = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      GenericRecord copy = GenericData.get().deepCopy(template.get(0).getSchema(), template.get(0));
      String key = UUID.randomUUID().toString();
      copy.put(RECORD_KEY_METADATA_FIELD, key);
      copy.put(ROW_KEY_FIELD, key);
      records.add(copy);
      keys.add(key);
    }
    return records;
  }

  // ------------------------------------------------------------------ reading the table

  /** The first latest slice, in partition then file id order, that has a base file and passes {@code filter}. */
  private FileSlice anySlice(Predicate<FileSlice> filter) {
    for (String partition : Stream.of(dataGen.getPartitionPaths()).sorted().collect(Collectors.toList())) {
      List<FileSlice> slices = latestSlices(partition).stream()
          .filter(s -> s.getBaseFile().isPresent())
          .sorted(Comparator.comparing(FileSlice::getFileId)).collect(Collectors.toList());
      for (FileSlice slice : slices) {
        if (filter.test(slice)) {
          return slice;
        }
      }
    }
    throw new AssertionError("no latest file slice qualifies");
  }

  // Every slice, not just the latest: removing only that would expose the one before it.
  private List<StoragePath> filesOfGroup(FileSlice slice) {
    metaClient.reloadActiveTimeline();
    try (HoodieTableFileSystemView view = HoodieTableFileSystemView.fileListingBasedFileSystemView(
        context, metaClient, metaClient.getActiveTimeline().filterCompletedAndCompactionInstants())) {
      return view.getAllFileGroups(slice.getPartitionPath()).filter(g -> g.getFileGroupId().getFileId().equals(slice.getFileId()))
          .flatMap(HoodieFileGroup::getAllFileSlices)
          .flatMap(s -> Stream.concat(s.getBaseFile().map(b -> Stream.of(b.getStoragePath())).orElse(Stream.empty()),
              s.getLogFiles().map(HoodieLogFile::getPath)))
          .collect(Collectors.toList());
    }
  }

  // Inserts never land in log files here (no small files), so a slice's live keys are its base file's.
  private Set<String> liveKeysOf(FileSlice slice) {
    return keysIn(slice.getBaseFile().get().getStoragePath()).stream().filter(live::containsKey).collect(Collectors.toSet());
  }

  private List<GenericRecord> liveRecordsOf(FileSlice slice) {
    return HoodieIOFactory.getIOFactory(storage).getFileFormatUtils(HoodieFileFormat.PARQUET)
        .readAvroRecords(storage, slice.getBaseFile().get().getStoragePath()).stream()
        .filter(r -> live.containsKey(keyOf(r))).collect(Collectors.toList());
  }

  private static String keyOf(GenericRecord record) {
    return record.get(RECORD_KEY_METADATA_FIELD).toString();
  }

  private Map<String, Long> recordIndexFiles() throws IOException {
    Map<String, Long> files = new TreeMap<>();
    StoragePath rli = new StoragePath(HoodieTableMetadata.getMetadataTableBasePath(metaClient.getBasePath()), RLI_DIR);
    for (StoragePathInfo info : storage.listFiles(rli)) {
      files.put(info.getPath().toString(), info.getLength());
    }
    return files;
  }

  // An empty prefix matches every entry.
  private long recordIndexEntryCount() throws Exception {
    try (HoodieBackedTableMetadata metadata = new HoodieBackedTableMetadata(context, storage,
        HoodieMetadataConfig.newBuilder().enable(true).build(), basePath)) {
      RawKey everything = () -> "";
      return metadata.getRecordsByKeyPrefixes(HoodieListData.eager(Collections.singletonList(everything)), RLI_DIR, true).count();
    }
  }
}
