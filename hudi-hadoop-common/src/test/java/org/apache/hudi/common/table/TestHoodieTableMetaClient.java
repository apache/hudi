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

package org.apache.hudi.common.table;

import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.HoodieIndexDefinition;
import org.apache.hudi.common.model.HoodieIndexMetadata;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.HoodieTimelineTimeZone;
import org.apache.hudi.common.model.MetaFieldsMode;
import org.apache.hudi.common.model.debezium.MySqlDebeziumAvroPayload;
import org.apache.hudi.common.table.timeline.HoodieActiveTimeline;
import org.apache.hudi.common.table.timeline.HoodieArchivedTimeline;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieInstantTimeGenerator;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.testutils.HoodieCommonTestHarness;
import org.apache.hudi.common.testutils.HoodieTestUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.hadoop.fs.RecordingLocalFileSystem;
import org.apache.hudi.hadoop.fs.RecordingLocalFileSystem.Call;
import org.apache.hudi.io.util.FileIOUtils;
import org.apache.hudi.keygen.constant.ComplexKeyGenEncoding;
import org.apache.hudi.keygen.constant.KeyGeneratorType;
import org.apache.hudi.metadata.HoodieIndexVersion;
import org.apache.hudi.metadata.MetadataPartitionType;
import org.apache.hudi.storage.HoodieInstantWriter;
import org.apache.hudi.storage.StorageConfiguration;
import org.apache.hudi.storage.StoragePath;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.lang.reflect.Method;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TimeZone;
import java.util.function.Predicate;
import java.util.stream.Stream;

import static org.apache.hudi.common.table.timeline.InstantComparison.GREATER_THAN;
import static org.apache.hudi.common.table.timeline.InstantComparison.compareTimestamps;
import static org.apache.hudi.common.testutils.HoodieTestUtils.INSTANT_GENERATOR;
import static org.apache.hudi.common.testutils.HoodieTestUtils.assertTableConfigs;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests hoodie table meta client {@link HoodieTableMetaClient}.
 */
class TestHoodieTableMetaClient extends HoodieCommonTestHarness {

  @BeforeEach
  public void init() throws IOException {
    initMetaClient();
  }

  @AfterEach
  public void tearDown() throws Exception {
    cleanMetaClient();
  }

  /**
   * A writer that starts on an existing table has not set the timezone of the JVM, or has set the one of another table.
   */
  @ParameterizedTest
  @CsvSource({"GMT+05:30,UTC", "GMT+05:30,LOCAL", "GMT-08:00,UTC", "GMT-08:00,LOCAL"})
  void testNewInstantTimeFollowsTableTimeZone(String jvmTimeZone, HoodieTimelineTimeZone tableTimeZone) throws IOException {
    TimeZone defaultTimeZone = TimeZone.getDefault();
    try {
      TimeZone.setDefault(TimeZone.getTimeZone(jvmTimeZone));
      String tablePath = initTableWithTimeZone(tableTimeZone);
      HoodieInstantTimeGenerator.setCommitTimeZone(otherTimeZone(tableTimeZone));

      HoodieTableMetaClient tableMetaClient = HoodieTestUtils.createMetaClient(metaClient.getStorageConf(), tablePath);
      long before = System.currentTimeMillis();
      String instantTime = tableMetaClient.createNewInstantTime(false);
      long after = System.currentTimeMillis();
      long instantMillis = toEpochMillis(instantTime, tableTimeZone);
      assertTrue(instantMillis >= before && instantMillis <= after,
          "Instant time " + instantTime + " is not between " + format(before, tableTimeZone) + " and " + format(after, tableTimeZone));
    } finally {
      TimeZone.setDefault(defaultTimeZone);
      HoodieInstantTimeGenerator.setCommitTimeZone(HoodieTimelineTimeZone.LOCAL);
    }
  }

  /**
   * A writer that did not set the timezone created the latest instant in the other timezone, whose clock is ahead.
   */
  @ParameterizedTest
  @CsvSource({"GMT+05:30,UTC", "GMT-08:00,LOCAL"})
  void testNewInstantTimeDoesNotGoBeforeInstantsOfOtherTimeZone(String jvmTimeZone, HoodieTimelineTimeZone tableTimeZone) throws IOException {
    TimeZone defaultTimeZone = TimeZone.getDefault();
    try {
      TimeZone.setDefault(TimeZone.getTimeZone(jvmTimeZone));
      String tablePath = initTableWithTimeZone(tableTimeZone);
      String latestInstantTime = format(System.currentTimeMillis() - 1000, otherTimeZone(tableTimeZone));
      HoodieTestUtils.createMetaClient(metaClient.getStorageConf(), tablePath).getActiveTimeline()
          .createNewInstant(INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.REQUESTED, HoodieTimeline.COMMIT_ACTION, latestInstantTime));
      HoodieInstantTimeGenerator.setCommitTimeZone(tableTimeZone);

      HoodieTableMetaClient tableMetaClient = HoodieTestUtils.createMetaClient(metaClient.getStorageConf(), tablePath);
      tableMetaClient.getActiveTimeline();
      String instantTime = tableMetaClient.createNewInstantTime(false);
      assertTrue(compareTimestamps(instantTime, GREATER_THAN, latestInstantTime),
          "Instant time " + instantTime + " is not after the latest instant time " + latestInstantTime);
    } finally {
      TimeZone.setDefault(defaultTimeZone);
      HoodieInstantTimeGenerator.setCommitTimeZone(HoodieTimelineTimeZone.LOCAL);
    }
  }

  private String initTableWithTimeZone(HoodieTimelineTimeZone timeZone) throws IOException {
    String tablePath = new StoragePath(basePath, "timezone_table").toString();
    HoodieTableMetaClient.newTableBuilder()
        .setTableType(HoodieTableType.COPY_ON_WRITE)
        .setTableName("timezone_table")
        .setCommitTimezone(timeZone)
        .initTable(metaClient.getStorageConf(), tablePath);
    return tablePath;
  }

  private static HoodieTimelineTimeZone otherTimeZone(HoodieTimelineTimeZone timeZone) {
    return timeZone == HoodieTimelineTimeZone.UTC ? HoodieTimelineTimeZone.LOCAL : HoodieTimelineTimeZone.UTC;
  }

  private static ZoneId getZoneId(HoodieTimelineTimeZone timeZone) {
    return timeZone == HoodieTimelineTimeZone.UTC ? ZoneOffset.UTC : ZoneId.systemDefault();
  }

  private static String format(long timestampMillis, HoodieTimelineTimeZone timeZone) {
    return HoodieInstantTimeGenerator.MILLIS_INSTANT_TIME_FORMATTER.format(Instant.ofEpochMilli(timestampMillis).atZone(getZoneId(timeZone)).toLocalDateTime());
  }

  private static long toEpochMillis(String instantTime, HoodieTimelineTimeZone timeZone) {
    return LocalDateTime.parse(instantTime, HoodieInstantTimeGenerator.MILLIS_INSTANT_TIME_FORMATTER).atZone(getZoneId(timeZone)).toInstant().toEpochMilli();
  }

  @Test
  void testInitTableCreatesLayoutWithoutExistenceProbes() throws IOException {
    StoragePath tableBasePath = new StoragePath(tempDir.toUri().toString(), "layout_table");
    StorageConfiguration<?> storageConf = HoodieTestUtils.getDefaultStorageConf();
    RecordingLocalFileSystem.register(storageConf.unwrapAs(Configuration.class));
    Properties props = HoodieTableMetaClient.newTableBuilder()
        .setTableType(HoodieTableType.COPY_ON_WRITE)
        .setTableName("layout_table")
        .build();
    List<String> layoutDirs = Arrays.asList(".hoodie", ".hoodie/.schema", ".hoodie/timeline", ".hoodie/timeline/history",
        ".hoodie/.temp", ".hoodie/.aux", ".hoodie/.aux/.bootstrap/.partitions", ".hoodie/.aux/.bootstrap/.fileids");
    Predicate<Call> onLayout = call -> call.getPath().endsWith("/layout_table")
        || layoutDirs.stream().anyMatch(dir -> call.getPath().endsWith("/layout_table/" + dir));
    Predicate<Call> layoutProbe = Call.operation("exists", "getFileStatus").and(onLayout);
    Predicate<Call> layoutMkdirs = Call.operation("mkdirs").and(onLayout);

    RecordingLocalFileSystem.reset();
    HoodieTableMetaClient.createTableLayoutOnStorage(storageConf, tableBasePath, props, null, true);
    assertEquals(layoutDirs.size() + 1, RecordingLocalFileSystem.count(layoutMkdirs), () -> RecordingLocalFileSystem.describe(layoutMkdirs));
    // Only the table config creation checks .hoodie
    assertEquals(1, RecordingLocalFileSystem.count(layoutProbe), () -> RecordingLocalFileSystem.describe(layoutProbe));
    for (String dir : layoutDirs) {
      assertTrue(metaClient.getStorage().getPathInfo(new StoragePath(tableBasePath, dir)).isDirectory(), dir);
    }
    assertTrue(metaClient.getStorage().exists(new StoragePath(tableBasePath, ".hoodie/" + HoodieTableConfig.HOODIE_PROPERTIES_FILE)));

    // The layout is created again over an existing table without probes or failures.
    RecordingLocalFileSystem.reset();
    HoodieTableMetaClient.createTableLayoutOnStorage(storageConf, tableBasePath, props, null, false);
    assertEquals(layoutDirs.size() + 1, RecordingLocalFileSystem.count(layoutMkdirs), () -> RecordingLocalFileSystem.describe(layoutMkdirs));
    assertEquals(0, RecordingLocalFileSystem.count(layoutProbe), () -> RecordingLocalFileSystem.describe(layoutProbe));
    assertEquals("layout_table", HoodieTableMetaClient.builder().setConf(HoodieTestUtils.getDefaultStorageConf())
        .setBasePath(tableBasePath).build().getTableConfig().getTableName());
  }

  @Test
  void checkMetadata() {
    assertEquals(HoodieTestUtils.RAW_TRIPS_TEST_NAME, metaClient.getTableConfig().getTableName(),
        "Table name should be raw_trips");
    assertEquals(basePath, metaClient.getBasePath().toString(), "Basepath should be the one assigned");
    assertEquals(basePath + "/.hoodie", metaClient.getMetaPath().toString(),
        "Metapath should be ${basepath}/.hoodie");
    assertTrue(metaClient.getTableConfig().getProps().containsKey(HoodieTableConfig.TABLE_CHECKSUM.key()));
    assertTrue(HoodieTableConfig.validateChecksum(metaClient.getTableConfig().getProps()));
    assertEquals(HoodieTableVersion.current(), metaClient.getTableConfig().getTableInitialVersion());
  }

  @Test
  void testSerDe() throws IOException {
    // check if this object is serialized and de-serialized, we are able to read from the file system
    HoodieTableMetaClient deserializedMetaClient =
        HoodieTestUtils.serializeDeserialize(metaClient, HoodieTableMetaClient.class);
    assertNotNull(deserializedMetaClient);
    HoodieActiveTimeline commitTimeline = deserializedMetaClient.getActiveTimeline();
    HoodieInstant instant = INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.COMMIT_ACTION, "1");
    commitTimeline.createNewInstant(instant);
    HoodieCommitMetadata metadata = new HoodieCommitMetadata();
    metadata.addMetadata("key", "val");
    commitTimeline.saveAsComplete(instant, Option.of(metadata));
    commitTimeline = commitTimeline.reload();
    HoodieInstant completedInstant = commitTimeline.getInstantsAsStream().findFirst().get();
    assertTrue(completedInstant.isCompleted());
    assertEquals(completedInstant.requestedTime(), instant.requestedTime());
    assertEquals("val", metaClient.getActiveTimeline().readCommitMetadata(completedInstant).getExtraMetadata().get("key"));
  }

  /**
   * The archived timeline is cached by the meta client that loaded it, and a serialized copy (as shipped to
   * executors) must not carry it, since it holds every loaded archived instant and its details.
   */
  @Test
  void testArchivedTimelineCacheIsNotSerialized() throws IOException, ClassNotFoundException {
    HoodieArchivedTimeline archivedTimeline = metaClient.getArchivedTimeline();
    assertSame(archivedTimeline, metaClient.getArchivedTimeline());

    Set<Class<?>> serializedClasses = new HashSet<>();
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (ObjectOutputStream out = new ObjectOutputStream(bytes) {
      {
        enableReplaceObject(true);
      }

      @Override
      protected Object replaceObject(Object obj) {
        serializedClasses.add(obj.getClass());
        return obj;
      }
    }) {
      out.writeObject(metaClient);
    }
    assertTrue(serializedClasses.stream().noneMatch(HoodieArchivedTimeline.class::isAssignableFrom),
        "The archived timeline was serialized with the meta client: " + serializedClasses);

    try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
      HoodieTableMetaClient deserializedMetaClient = (HoodieTableMetaClient) in.readObject();
      assertNotNull(deserializedMetaClient.getArchivedTimeline());
    }
  }

  @Test
  void testCommitTimeline() throws IOException {
    HoodieActiveTimeline activeTimeline = metaClient.getActiveTimeline();
    HoodieTimeline activeCommitTimeline = activeTimeline.getCommitAndReplaceTimeline();
    assertTrue(activeCommitTimeline.empty(), "Should be empty commit timeline");

    HoodieInstant instant = INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.COMMIT_ACTION, "1");
    activeTimeline.createNewInstant(instant);
    HoodieCommitMetadata metadata = new HoodieCommitMetadata();
    metadata.addMetadata("key", "val");
    activeTimeline.saveAsComplete(instant, Option.of(metadata));

    // Commit timeline should not auto-reload every time getActiveCommitTimeline(), it should be cached
    activeTimeline = metaClient.getActiveTimeline();
    activeCommitTimeline = activeTimeline.getCommitAndReplaceTimeline();
    assertTrue(activeCommitTimeline.empty(), "Should be empty commit timeline");

    activeTimeline = activeTimeline.reload();
    HoodieInstant completedInstant = activeTimeline.getCommitsTimeline().getInstantsAsStream().findFirst().get();
    activeCommitTimeline = activeTimeline.getCommitAndReplaceTimeline();
    assertFalse(activeCommitTimeline.empty(), "Should be the 1 commit we made");
    assertTrue(completedInstant.isCompleted());
    assertTrue(completedInstant.requestedTime().equals(instant.requestedTime()));
    assertEquals("val", metaClient.getActiveTimeline().readCommitMetadata(completedInstant).getExtraMetadata().get("key"));
  }

  @Test
  void testEquals() throws IOException {
    HoodieTableMetaClient metaClient1 = HoodieTestUtils.init(tempDir.toAbsolutePath().toString(), getTableType());
    HoodieTableMetaClient metaClient2 = HoodieTestUtils.init(tempDir.toAbsolutePath().toString(), getTableType());
    assertEquals(metaClient1, metaClient2);
    assertNotEquals(metaClient1, null);
    assertNotEquals(metaClient1, new Object());
  }

  @Test
  void testToString() throws IOException {
    HoodieTableMetaClient metaClient1 = HoodieTestUtils.init(tempDir.toAbsolutePath().toString(), getTableType());
    HoodieTableMetaClient metaClient2 = HoodieTestUtils.init(tempDir.toAbsolutePath().toString(), getTableType());
    assertEquals(metaClient1.toString(), metaClient2.toString());
    assertNotEquals(metaClient1.toString(), new Object().toString());
  }

  @Test
  void testMetaFieldsModeDerivesLegacyBooleanAndOverridesContradictions() throws IOException {
    // hoodie.properties must never record a legacy boolean that contradicts the mode: a pre-1.3.0
    // reader ignores hoodie.meta.fields.mode entirely and would otherwise treat a selectively
    // written table as ALL. For NONE that is unsafe — an old incremental reader would run against
    // all-null commit times and silently return no rows.
    //
    // The mode is the only source of truth: the deprecated boolean is always derived from it.
    for (MetaFieldsMode mode : MetaFieldsMode.values()) {
      final String path = tempDir.toAbsolutePath() + Path.SEPARATOR + "mfm-derive-" + mode.name();
      HoodieTableMetaClient created = HoodieTableMetaClient.newTableBuilder()
          .setTableType(HoodieTableType.COPY_ON_WRITE.name())
          .setTableName("mfm-derive-" + mode.name())
          .setMetaFieldsMode(mode)
          .initTable(this.metaClient.getStorageConf(), path);
      assertEquals(mode, created.getTableConfig().getMetaFieldsMode());
      assertEquals(mode.toLegacyPopulateMetaFields(), created.getTableConfig().populateMetaFields(),
          "the legacy boolean must be derived from the mode for " + mode);

      // Restating the derived value is coherent and must be accepted.
      final String restatedPath = tempDir.toAbsolutePath() + Path.SEPARATOR + "mfm-restate-" + mode.name();
      HoodieTableMetaClient restated = HoodieTableMetaClient.newTableBuilder()
          .setTableType(HoodieTableType.COPY_ON_WRITE.name())
          .setTableName("mfm-restate-" + mode.name())
          .setPopulateMetaFields(mode.toLegacyPopulateMetaFields())
          .setMetaFieldsMode(mode)
          .initTable(this.metaClient.getStorageConf(), restatedPath);
      assertEquals(mode, restated.getTableConfig().getMetaFieldsMode());

      // A contradicting legacy boolean is ignored in favor of the mode.
      final String conflictPath = tempDir.toAbsolutePath() + Path.SEPARATOR + "mfm-conflict-" + mode.name();
      HoodieTableMetaClient conflict = HoodieTableMetaClient.newTableBuilder()
          .setTableType(HoodieTableType.COPY_ON_WRITE.name())
          .setTableName("mfm-conflict-" + mode.name())
          .setPopulateMetaFields(!mode.toLegacyPopulateMetaFields())
          .setMetaFieldsMode(mode)
          .initTable(this.metaClient.getStorageConf(), conflictPath);
      assertEquals(mode, conflict.getTableConfig().getMetaFieldsMode());
      assertEquals(mode.toLegacyPopulateMetaFields(), conflict.getTableConfig().populateMetaFields());
    }

    // No explicit mode: pre-1.3.0 behavior is preserved by inferring and recording the mode.
    final String legacyPath = tempDir.toAbsolutePath() + Path.SEPARATOR + "mfm-legacy";
    HoodieTableMetaClient legacy = HoodieTableMetaClient.newTableBuilder()
        .setTableType(HoodieTableType.COPY_ON_WRITE.name())
        .setTableName("mfm-legacy")
        .setPopulateMetaFields(false)
        .initTable(this.metaClient.getStorageConf(), legacyPath);
    assertEquals(MetaFieldsMode.NONE, legacy.getTableConfig().getMetaFieldsMode());
    assertEquals(MetaFieldsMode.NONE.name(),
        legacy.getTableConfig().getString(HoodieTableConfig.META_FIELDS_MODE),
        "legacy table settings must be normalized to the mode property");
    assertFalse(legacy.getTableConfig().populateMetaFields());
  }

  /**
   * From table version 10 a newly created table records only {@code hoodie.meta.fields.mode}; below
   * that it records the deprecated boolean too.
   *
   * <p>The split is about who reads the table. Selective modes have to work on older versions -- a
   * fleet adopting this feature runs patched and unpatched pipelines against the same v6 tables for
   * months, and an unpatched reader knows only the boolean. With the property absent it falls back
   * to its {@code true} default and would treat a selective table as ALL, over-claiming meta columns
   * that are physically null. A table only reaches v10 once everything touching it understands the
   * mode, so by then the boolean is redundant.
   *
   * <p>The v9-to-v10 upgrade similarly persists the mode and removes the deprecated boolean.
   */
  @Test
  void testMetaFieldsModeDropsTheLegacyBooleanFromTableVersionTen() throws IOException {
    for (MetaFieldsMode mode : MetaFieldsMode.values()) {
      final String newPath = tempDir.toAbsolutePath() + Path.SEPARATOR + "mfm-v10-" + mode.name();
      HoodieTableConfig newTable = HoodieTableMetaClient.newTableBuilder()
          .setTableType(HoodieTableType.COPY_ON_WRITE.name())
          .setTableName("mfm-v10-" + mode.name())
          .setTableVersion(HoodieTableVersion.TEN.versionCode())
          .setMetaFieldsMode(mode)
          .initTable(this.metaClient.getStorageConf(), newPath)
          .getTableConfig();
      assertEquals(mode, newTable.getMetaFieldsMode());
      assertFalse(newTable.getProps().containsKey(HoodieTableConfig.POPULATE_META_FIELDS.key()),
          "a table created at v10 records the mode alone for " + mode);

      for (HoodieTableVersion oldVersion : Arrays.asList(HoodieTableVersion.SIX, HoodieTableVersion.NINE)) {
        final String oldPath = tempDir.toAbsolutePath() + Path.SEPARATOR
            + "mfm-v" + oldVersion.versionCode() + "-" + mode.name();
        HoodieTableConfig oldTable = HoodieTableMetaClient.newTableBuilder()
            .setTableType(HoodieTableType.COPY_ON_WRITE.name())
            .setTableName("mfm-v" + oldVersion.versionCode() + "-" + mode.name())
            .setTableVersion(oldVersion.versionCode())
            .setMetaFieldsMode(mode)
            .initTable(this.metaClient.getStorageConf(), oldPath)
            .getTableConfig();
        assertEquals(mode, oldTable.getMetaFieldsMode());
        assertEquals(Boolean.toString(mode.toLegacyPopulateMetaFields()),
            oldTable.getProps().getProperty(HoodieTableConfig.POPULATE_META_FIELDS.key()),
            "a table at version " + oldVersion.versionCode()
                + " must persist the derived boolean for unpatched readers, " + mode);
      }
    }
  }

  /**
   * A null version leaves the table version unset on the builder, so the default version is covered as well.
   */
  @ParameterizedTest
  @MethodSource("tableVersionsAndKeyGeneratorSettings")
  void testTableConfigsBasedOnVersion(HoodieTableVersion version, boolean setKeyGeneratorType) throws IOException {
    final String basePath = tempDir.toAbsolutePath() + Path.SEPARATOR + "t1";
    HoodieTableMetaClient.TableBuilder tableBuilder = HoodieTableMetaClient.newTableBuilder()
        .setTableType(HoodieTableType.MERGE_ON_READ.name())
        .setTableName("table-version-test")
        .setRecordKeyFields("key")
        .setPartitionFields("partition")
        .setOrderingFields("ts");
    if (version != null) {
      tableBuilder.setTableVersion(version.versionCode());
    }
    if (setKeyGeneratorType) {
      tableBuilder.setKeyGeneratorType(KeyGeneratorType.SIMPLE.name());
    } else {
      tableBuilder.setKeyGeneratorClassProp(KeyGeneratorType.SIMPLE.getClassName());
    }
    HoodieTableVersion expectedVersion = version == null ? HoodieTableVersion.current() : version;
    HoodieTableMetaClient createdMetaClient = tableBuilder.initTable(this.metaClient.getStorageConf(), basePath);
    assertEquals(expectedVersion, createdMetaClient.getTableConfig().getTableVersion());
    assertTableConfigs(createdMetaClient.getStorage(), basePath, expectedTableConfigs(expectedVersion));
  }

  private static Stream<Arguments> tableVersionsAndKeyGeneratorSettings() {
    return Stream.of(null, HoodieTableVersion.SIX, HoodieTableVersion.EIGHT, HoodieTableVersion.NINE, HoodieTableVersion.TEN)
        .flatMap(version -> Stream.of(Arguments.of(version, false), Arguments.of(version, true)));
  }

  private static Map<String, String> expectedTableConfigs(HoodieTableVersion version) {
    Map<String, String> configs = new HashMap<>();
    configs.put("hoodie.table.name", "table-version-test");
    configs.put("hoodie.table.type", "MERGE_ON_READ");
    configs.put("hoodie.table.version", String.valueOf(version.versionCode()));
    configs.put("hoodie.table.recordkey.fields", "key");
    configs.put("hoodie.table.partition.fields", "partition");
    configs.put("hoodie.datasource.write.partitionpath.timestamp.fractional.seconds",
        String.valueOf(version.greaterThanOrEquals(HoodieTableVersion.TEN)));
    configs.put("hoodie.table.ordering.fields", "ts");
    configs.put("hoodie.table.keygenerator.type", "SIMPLE");
    configs.put("hoodie.meta.fields.mode", "ALL");
    configs.put("hoodie.datasource.write.drop.partition.columns", "false");
    configs.put("hoodie.archivelog.folder", "archived");
    configs.put("hoodie.timeline.path", "timeline");
    configs.put("hoodie.timeline.history.path", "history");
    if (version.lesserThan(HoodieTableVersion.EIGHT)) {
      configs.put("hoodie.timeline.layout.version", "1");
      configs.put("hoodie.table.keygenerator.class", "org.apache.hudi.keygen.SimpleKeyGenerator");
    } else {
      configs.put("hoodie.timeline.layout.version", "2");
      configs.put("hoodie.table.initial.version", String.valueOf(version.versionCode()));
      configs.put("hoodie.record.merge.mode", "EVENT_TIME_ORDERING");
    }
    if (version.lesserThan(HoodieTableVersion.NINE)) {
      configs.put("hoodie.table.precombine.field", "ts");
      configs.put("hoodie.compaction.payload.class", "org.apache.hudi.common.model.DefaultHoodieRecordPayload");
      configs.put("hoodie.record.merge.strategy.id", "eeb8d96f-b1e4-49fd-bbf8-28ac514178e5");
    }
    if (version.lesserThan(HoodieTableVersion.TEN)) {
      configs.put("hoodie.populate.meta.fields", "true");
    }
    return configs;
  }

  @Test
  void testGenerateFromAnotherMetaClient() throws IOException {
    final String basePath1 = tempDir.toAbsolutePath().toString() + Path.SEPARATOR + "t2A";
    final String basePath2 = tempDir.toAbsolutePath().toString() + Path.SEPARATOR + "t2B";

    HoodieTableMetaClient metaClient1 = HoodieTableMetaClient.newTableBuilder()
        .setTableType(HoodieTableType.MERGE_ON_READ.name())
        .setTableName("table-version-test")
        .setTableVersion(HoodieTableVersion.SIX.versionCode())
        .initTable(this.metaClient.getStorageConf(), basePath1);

    HoodieTableMetaClient metaClient2 = HoodieTableMetaClient.newTableBuilder()
        .fromMetaClient(metaClient1)
        .initTable(this.metaClient.getStorageConf(), basePath2);

    assertEquals(metaClient1.getTableConfig().getTableType(), metaClient2.getTableConfig().getTableType());
    assertEquals(metaClient1.getTableConfig().getTableVersion(), metaClient2.getTableConfig().getTableVersion());
    assertEquals(metaClient1.getTableConfig().getTableName(), metaClient2.getTableConfig().getTableName());
  }

  @Test
  void testTableStorageLayoutFromMetaClient() throws IOException {
    final String basePath1 = tempDir.toAbsolutePath().toString() + Path.SEPARATOR + "lsm1";
    final String basePath2 = tempDir.toAbsolutePath().toString() + Path.SEPARATOR + "lsm2";

    HoodieTableMetaClient metaClient1 = HoodieTableMetaClient.newTableBuilder()
        .setTableType(HoodieTableType.MERGE_ON_READ)
        .setTableName("lsm-table")
        .setTableStorageLayout(HoodieTableConfig.TableStorageLayout.LSM_TREE.configValue())
        .initTable(this.metaClient.getStorageConf(), basePath1);

    HoodieTableMetaClient metaClient2 = HoodieTableMetaClient.newTableBuilder()
        .fromMetaClient(metaClient1)
        .initTable(this.metaClient.getStorageConf(), basePath2);

    assertEquals(HoodieTableConfig.TableStorageLayout.LSM_TREE,
        metaClient2.getTableConfig().getTableStorageLayout());
  }

  @Test
  void testTableBuilderRequiresTableNameAndType() {
    assertThrows(IllegalArgumentException.class, () -> {
      HoodieTableMetaClient.builder()
          .setConf(this.metaClient.getStorageConf())
          .build();
    });
    assertThrows(IllegalArgumentException.class, () -> {
      HoodieTableMetaClient.newTableBuilder()
          .setTableName("test-table")
          .initTable(this.metaClient.getStorageConf(), tempDir.toAbsolutePath().toString() + Path.SEPARATOR + "failing2");
    });
    assertThrows(IllegalArgumentException.class, () -> {
      HoodieTableMetaClient.newTableBuilder()
          .setTableType(HoodieTableType.COPY_ON_WRITE.name())
          .initTable(this.metaClient.getStorageConf(), tempDir.toAbsolutePath().toString() + Path.SEPARATOR + "failing3");
    });
  }

  @Test
  void testCreateMetaClientFromProperties() throws IOException {
    final String basePath = tempDir.toAbsolutePath().toString() + Path.SEPARATOR + "t5";
    Properties props = new Properties();
    props.setProperty(HoodieTableConfig.NAME.key(), "test-table");
    props.setProperty(HoodieTableConfig.TYPE.key(), HoodieTableType.COPY_ON_WRITE.name());
    props.setProperty(HoodieTableConfig.ORDERING_FIELDS.key(), "timestamp");
    props.setProperty(HoodieTableConfig.TABLE_STORAGE_LAYOUT.key(),
        HoodieTableConfig.TableStorageLayout.LSM_TREE.configValue());
    String formatConfigKey = HoodieTableConfig.TABLE_FORMAT.key() + ".example.catalog";
    props.setProperty(formatConfigKey, "value1");

    HoodieTableMetaClient metaClient1 = HoodieTableMetaClient.newTableBuilder()
        .fromProperties(props)
        .initTable(this.metaClient.getStorageConf(), basePath);

    HoodieTableMetaClient metaClient2 = HoodieTableMetaClient.builder()
        .setConf(this.metaClient.getStorageConf())
        .setBasePath(basePath)
        .build();

    // test table name and type and precombine field also match
    assertEquals(metaClient1.getTableConfig().getTableName(), metaClient2.getTableConfig().getTableName());
    assertEquals(metaClient1.getTableConfig().getTableType(), metaClient2.getTableConfig().getTableType());
    assertEquals(metaClient1.getTableConfig().getOrderingFields(), metaClient2.getTableConfig().getOrderingFields());
    assertEquals(HoodieTableConfig.TableStorageLayout.LSM_TREE, metaClient2.getTableConfig().getTableStorageLayout());
    assertEquals("value1", metaClient2.getTableConfig().getProps().getProperty(formatConfigKey));
    // default table version should be current version
    assertEquals(HoodieTableVersion.current(), metaClient2.getTableConfig().getTableVersion());
  }

  @Test
  void testCreateLayoutInStorage() throws IOException {
    final String basePath = tempDir.toAbsolutePath().toString() + Path.SEPARATOR + "t6";
    HoodieTableMetaClient metaClient1 = HoodieTableMetaClient.newTableBuilder()
        .setTableType(HoodieTableType.COPY_ON_WRITE.name())
        .setTableName("table-layout-test")
        .initTable(this.metaClient.getStorageConf(), basePath);

    // test the folder structure
    this.metaClient.getRawStorage().exists(new StoragePath(basePath, HoodieTableMetaClient.AUXILIARYFOLDER_NAME));
    this.metaClient.getRawStorage().exists(new StoragePath(basePath, HoodieTableMetaClient.METAFOLDER_NAME));
    this.metaClient.getRawStorage().exists(new StoragePath(basePath, HoodieTableMetaClient.TEMPFOLDER_NAME));
    this.metaClient.getRawStorage().exists(new StoragePath(basePath, HoodieTableConfig.TIMELINE_HISTORY_PATH.defaultValue()));
    this.metaClient.getRawStorage().exists(new StoragePath(basePath, HoodieTableMetaClient.METAFOLDER_NAME
        + Path.SEPARATOR + "hoodie.properties"));
  }

  @Test
  void testGetIndexDefinitionPath() throws IOException {
    final String basePath = tempDir.toAbsolutePath() + Path.SEPARATOR + "t7";
    HoodieTableMetaClient metaClient = HoodieTableMetaClient.newTableBuilder()
        .setTableType(HoodieTableType.COPY_ON_WRITE.name())
        .setTableName("table")
        .initTable(this.metaClient.getStorageConf(), basePath);
    assertEquals(metaClient.getMetaPath() + "/.index_defs/index.json", metaClient.getIndexDefinitionPath());

    String randomDefinitionPath = "/a/b/c";
    metaClient.getTableConfig().setValue(HoodieTableConfig.RELATIVE_INDEX_DEFINITION_PATH.key(), "/a/b/c");
    assertEquals(randomDefinitionPath, metaClient.getIndexDefinitionPath());
  }

  /**
   * A single-field complex keygen table records {@code FIELD_PREFIXED} on creation, or the encoding the caller
   * declares, on every table version. Only that shape is tracked: a key generator that is not complex, several
   * record key fields, or an unpopulated {@code _hoodie_record_key} leave the property off the table.
   */
  @Test
  void testComplexKeyGenEncodingOnTableCreation() throws IOException {
    int tableId = 0;
    for (HoodieTableVersion version : Arrays.asList(HoodieTableVersion.SIX, HoodieTableVersion.EIGHT,
        HoodieTableVersion.NINE, HoodieTableVersion.current())) {
      HoodieTableMetaClient created = complexKeyGenTableBuilder(version, null)
          .initTable(this.metaClient.getStorageConf(), tempDir.toAbsolutePath() + Path.SEPARATOR + "ckg" + tableId++);
      assertEquals(Option.of(ComplexKeyGenEncoding.FIELD_PREFIXED), created.getTableConfig().getComplexKeyGenEncoding());

      // the encoding describes the stored keys, so a declared VALUE_ONLY is recorded on every table version:
      // a version 8 table carrying bare keys keeps them once it is upgraded to 9 and above
      HoodieTableMetaClient.TableBuilder valueOnly = complexKeyGenTableBuilder(version, ComplexKeyGenEncoding.VALUE_ONLY);
      String valueOnlyPath = tempDir.toAbsolutePath() + Path.SEPARATOR + "ckg" + tableId++;
      assertEquals(Option.of(ComplexKeyGenEncoding.VALUE_ONLY),
          valueOnly.initTable(this.metaClient.getStorageConf(), valueOnlyPath).getTableConfig().getComplexKeyGenEncoding());
    }

    // without a stored record key there is no encoding to record, whatever the version
    HoodieTableMetaClient virtualKeys = complexKeyGenTableBuilder(HoodieTableVersion.current(), null)
        .setPopulateMetaFields(false)
        .initTable(this.metaClient.getStorageConf(), tempDir.toAbsolutePath() + Path.SEPARATOR + "ckg" + tableId++);
    assertFalse(virtualKeys.getTableConfig().getComplexKeyGenEncoding().isPresent());

    // a key generator that is not complex keys the record its own way, so there is no `<field>:` prefix to track
    HoodieTableMetaClient simpleKeyGen = complexKeyGenTableBuilder(HoodieTableVersion.current(), null)
        .setKeyGeneratorType(KeyGeneratorType.SIMPLE.name())
        .initTable(this.metaClient.getStorageConf(), tempDir.toAbsolutePath() + Path.SEPARATOR + "ckg" + tableId++);
    assertFalse(simpleKeyGen.getTableConfig().getComplexKeyGenEncoding().isPresent());

    // several record key fields are always joined as `<field>:<value>,<field>:<value>`, the same on every release
    HoodieTableMetaClient multiField = complexKeyGenTableBuilder(HoodieTableVersion.current(), null)
        .setRecordKeyFields("id,name")
        .initTable(this.metaClient.getStorageConf(), tempDir.toAbsolutePath() + Path.SEPARATOR + "ckg" + tableId++);
    assertFalse(multiField.getTableConfig().getComplexKeyGenEncoding().isPresent());

    // an encoding declared on an untracked shape describes nothing, so it is not recorded either
    HoodieTableMetaClient multiFieldDeclared =
        complexKeyGenTableBuilder(HoodieTableVersion.current(), ComplexKeyGenEncoding.VALUE_ONLY)
            .setRecordKeyFields("id,name")
            .initTable(this.metaClient.getStorageConf(), tempDir.toAbsolutePath() + Path.SEPARATOR + "ckg" + tableId);
    assertFalse(multiFieldDeclared.getTableConfig().getComplexKeyGenEncoding().isPresent());
  }

  /**
   * TRUNCATE TABLE and ALTER TABLE RENAME re-create the table from its own properties, which carry both the
   * table version and the recorded encoding. An upgraded table at version 9 or above holding VALUE_ONLY must
   * survive that round trip.
   */
  @Test
  void testReInitFromPropertiesOfUpgradedValueOnlyTable() throws IOException {
    String path = tempDir.toAbsolutePath() + Path.SEPARATOR + "reinit";
    HoodieTableMetaClient created = complexKeyGenTableBuilder(HoodieTableVersion.EIGHT, ComplexKeyGenEncoding.VALUE_ONLY)
        .initTable(this.metaClient.getStorageConf(), path);
    // the table is upgraded, the way the 8 to 9 hop leaves it: current version, encoding untouched
    created.getTableConfig().setValue(HoodieTableConfig.VERSION, String.valueOf(HoodieTableVersion.current().versionCode()));
    HoodieTableConfig.update(created.getStorage(), created.getMetaPath(), created.getTableConfig().getProps());
    created.reloadTableConfig();
    assertEquals(HoodieTableVersion.current(), created.getTableConfig().getTableVersion());
    assertEquals(Option.of(ComplexKeyGenEncoding.VALUE_ONLY), created.getTableConfig().getComplexKeyGenEncoding());

    HoodieTableMetaClient reInitialised = HoodieTableMetaClient.newTableBuilder()
        .fromProperties(created.getTableConfig().getProps())
        .initTable(this.metaClient.getStorageConf(), path);

    assertEquals(HoodieTableVersion.current(), reInitialised.getTableConfig().getTableVersion());
    assertEquals(Option.of(ComplexKeyGenEncoding.VALUE_ONLY), reInitialised.getTableConfig().getComplexKeyGenEncoding());
  }

  private static HoodieTableMetaClient.TableBuilder complexKeyGenTableBuilder(HoodieTableVersion version, ComplexKeyGenEncoding encoding) {
    return HoodieTableMetaClient.newTableBuilder()
        .setTableType(HoodieTableType.COPY_ON_WRITE.name())
        .setTableName("table")
        .setTableVersion(version)
        .setRecordKeyFields("id")
        .setPartitionFields("dt")
        .setKeyGeneratorType(KeyGeneratorType.COMPLEX.name())
        .setComplexKeyGenEncoding(encoding);
  }

  /**
   * Readers of a table below version 9 know only the deprecated {@code hoodie.table.precombine.field}: 0.x for
   * version 6 and 1.0.x for version 8. Such a table records its ordering field under that key too, the key the
   * 9 to 8 downgrade writes, while a table at version 9 or above records it only under
   * {@code hoodie.table.ordering.fields}.
   */
  @ParameterizedTest
  @EnumSource(value = HoodieTableVersion.class, names = {"SIX", "EIGHT", "NINE", "TEN"})
  void testOrderingFieldsKeysFollowTableVersion(HoodieTableVersion version) throws IOException {
    HoodieTableMetaClient created = orderingFieldsTableBuilder(version)
        .setOrderingFields("ts")
        .initTable(this.metaClient.getStorageConf(), tempDir.toAbsolutePath() + Path.SEPARATOR + "ordering-v" + version.versionCode());
    assertOrderingFieldsKeys(version, created.getTableConfig());
  }

  /**
   * Readers of a table below version 9 take the deprecated precombine key as one field name, so a table ordered on
   * several fields records them only under {@code hoodie.table.ordering.fields}.
   */
  @ParameterizedTest
  @EnumSource(value = HoodieTableVersion.class, names = {"SIX", "EIGHT"})
  void testMultipleOrderingFieldsStayOffLegacyKey(HoodieTableVersion version) throws IOException {
    Properties props = orderingFieldsTableBuilder(version)
        .setOrderingFields("ts,seq")
        .initTable(this.metaClient.getStorageConf(), tempDir.toAbsolutePath() + Path.SEPARATOR + "multi-ordering-v" + version.versionCode())
        .getTableConfig().getProps();
    assertEquals("ts,seq", props.getProperty(HoodieTableConfig.ORDERING_FIELDS.key()));
    assertFalse(props.containsKey(HoodieTableConfig.PRECOMBINE_FIELD.key()), "precombine key at version " + version.versionCode());
  }

  /**
   * The deprecated precombine key repeats a single declared ordering field whatever the payload: 0.x and 1.0.x Spark
   * writers dedup a {@link MySqlDebeziumAvroPayload} batch on the field it names, the same field 1.x uses.
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|', nullValues = "null", value = {
      "SIX|_event_seq|_event_seq", "EIGHT|_event_seq|_event_seq", "SIX|ts|ts", "EIGHT|ts|ts",
      "SIX|_event_bin_file,_event_pos|null", "EIGHT|_event_bin_file,_event_pos|null", "SIX|null|null", "EIGHT|null|null"})
  void testMySqlDebeziumPayloadLegacyKeyFollowsDeclaredOrderingField(HoodieTableVersion version, String orderingFields, String legacyOrderingField) throws IOException {
    Properties props = orderingFieldsTableBuilder(version)
        .setPayloadClass(MySqlDebeziumAvroPayload.class)
        .setOrderingFields(orderingFields)
        .initTable(this.metaClient.getStorageConf(), tempDir.toAbsolutePath() + Path.SEPARATOR + "mysql-debezium-v" + version.versionCode())
        .getTableConfig().getProps();
    assertEquals(orderingFields, props.getProperty(HoodieTableConfig.ORDERING_FIELDS.key()));
    assertEquals(legacyOrderingField, props.getProperty(HoodieTableConfig.PRECOMBINE_FIELD.key()), "precombine key at version " + version.versionCode());
  }

  /**
   * ALTER TABLE RENAME re-creates the table from its own properties. A table below version 9 that records its
   * ordering fields only under the deprecated precombine key, as 0.x, 1.0.x and the 9 to 8 downgrade write them,
   * must keep that key.
   */
  @ParameterizedTest
  @EnumSource(value = HoodieTableVersion.class, names = {"SIX", "EIGHT"})
  void testReInitFromPropertiesKeepsLegacyOrderingFieldsKey(HoodieTableVersion version) throws IOException {
    String path = tempDir.toAbsolutePath() + Path.SEPARATOR + "legacy-ordering-v" + version.versionCode();
    HoodieTableMetaClient created = orderingFieldsTableBuilder(version).initTable(this.metaClient.getStorageConf(), path);
    Properties legacyOrderingFields = new Properties();
    legacyOrderingFields.setProperty(HoodieTableConfig.PRECOMBINE_FIELD.key(), "ts");
    HoodieTableConfig.update(created.getStorage(), created.getMetaPath(), legacyOrderingFields);
    created.reloadTableConfig();
    assertFalse(created.getTableConfig().getProps().containsKey(HoodieTableConfig.ORDERING_FIELDS.key()));

    HoodieTableMetaClient reInitialised = HoodieTableMetaClient.newTableBuilder()
        .fromProperties(created.getTableConfig().getProps())
        .initTable(this.metaClient.getStorageConf(), path);
    assertOrderingFieldsKeys(version, reInitialised.getTableConfig());
  }

  private static HoodieTableMetaClient.TableBuilder orderingFieldsTableBuilder(HoodieTableVersion version) {
    return HoodieTableMetaClient.newTableBuilder()
        .setTableType(HoodieTableType.MERGE_ON_READ.name())
        .setTableName("table")
        .setTableVersion(version)
        .setRecordKeyFields("id");
  }

  private static void assertOrderingFieldsKeys(HoodieTableVersion version, HoodieTableConfig tableConfig) {
    assertEquals("ts", tableConfig.getProps().getProperty(HoodieTableConfig.ORDERING_FIELDS.key()));
    assertEquals(version.lesserThan(HoodieTableVersion.NINE) ? "ts" : null,
        tableConfig.getProps().getProperty(HoodieTableConfig.PRECOMBINE_FIELD.key()),
        "precombine key at version " + version.versionCode());
  }

  @Test
  void testDeleteDefinition() throws IOException {
    final String basePath = tempDir.toAbsolutePath() + Path.SEPARATOR + "t7";
    HoodieTableMetaClient metaClient = HoodieTableMetaClient.newTableBuilder()
        .setTableType(HoodieTableType.COPY_ON_WRITE.name())
        .setTableName("table")
        .initTable(this.metaClient.getStorageConf(), basePath);
    Map<String, Map<String, String>> columnsMap = new HashMap<>();
    columnsMap.put("c1", Collections.emptyMap());
    String indexName = MetadataPartitionType.EXPRESSION_INDEX.getPartitionPath() + "idx";
    HoodieIndexDefinition indexDefinition = HoodieIndexDefinition.newBuilder()
        .withIndexName(indexName)
        .withIndexType("column_stats")
        .withIndexFunction("identity")
        .withVersion(HoodieIndexVersion.getCurrentVersion(HoodieTableVersion.current(), indexName))
        .withSourceFields(new ArrayList<>(columnsMap.keySet()))
        .withIndexOptions(Collections.emptyMap())
        .build();
    metaClient.buildIndexDefinition(indexDefinition);
    assertTrue(metaClient.getIndexMetadata().isPresent());
    assertTrue(metaClient.getIndexForMetadataPartition(indexName).isPresent());
    assertTrue(metaClient.getStorage().exists(new StoragePath(metaClient.getIndexDefinitionPath())));
    metaClient.deleteIndexDefinition(indexName);
    assertFalse(metaClient.getIndexMetadata().isPresent());
    assertTrue(metaClient.getStorage().exists(new StoragePath(metaClient.getIndexDefinitionPath())));
    // Read from storage
    HoodieIndexMetadata indexMetadata = HoodieIndexMetadata.fromJson(
        new String(FileIOUtils.readDataFromPath(metaClient.getStorage(), new StoragePath(metaClient.getIndexDefinitionPath())).get()));
    assertTrue(indexMetadata.getIndexDefinitions().isEmpty());
  }

  @Test
  void testIndexDefinitionChangesKeepDefinitionsOfOtherMetaClients() throws IOException {
    final String basePath = tempDir.toAbsolutePath() + Path.SEPARATOR + "t8";
    HoodieTableMetaClient firstMetaClient = HoodieTableMetaClient.newTableBuilder()
        .setTableType(HoodieTableType.COPY_ON_WRITE.name())
        .setTableName("table")
        .initTable(this.metaClient.getStorageConf(), basePath);
    // both meta clients load the index definitions before either of them changes them
    HoodieTableMetaClient secondMetaClient = HoodieTableMetaClient.reload(firstMetaClient);
    String secondaryIndexName = MetadataPartitionType.SECONDARY_INDEX.getPartitionPath() + "c1";
    String columnStatsIndexName = MetadataPartitionType.COLUMN_STATS.getPartitionPath();

    firstMetaClient.buildIndexDefinition(HoodieIndexDefinition.newBuilder()
        .withIndexName(secondaryIndexName)
        .withIndexType(MetadataPartitionType.SECONDARY_INDEX.getPartitionPath())
        .withVersion(HoodieIndexVersion.getCurrentVersion(HoodieTableVersion.current(), secondaryIndexName))
        .withSourceFields(Collections.singletonList("c1"))
        .build());
    // the second meta client did not load the secondary index definition, and must not drop it
    assertFalse(secondMetaClient.getIndexForMetadataPartition(secondaryIndexName).isPresent());
    secondMetaClient.buildIndexDefinition(HoodieIndexDefinition.newBuilder()
        .withIndexName(columnStatsIndexName)
        .withIndexType(columnStatsIndexName)
        .withIndexFunction(columnStatsIndexName)
        .withVersion(HoodieIndexVersion.getCurrentVersion(HoodieTableVersion.current(), columnStatsIndexName))
        .withSourceFields(Arrays.asList("c1", "c2"))
        .build());
    // the first meta client sees the definition the second one wrote once it reloads the index definitions
    assertFalse(firstMetaClient.getIndexForMetadataPartition(columnStatsIndexName).isPresent());
    firstMetaClient.reloadIndexMetadata();
    assertTrue(firstMetaClient.getIndexForMetadataPartition(columnStatsIndexName).isPresent());
    HoodieTableMetaClient reloadedMetaClient = HoodieTableMetaClient.reload(firstMetaClient);
    assertTrue(reloadedMetaClient.getIndexForMetadataPartition(secondaryIndexName).isPresent());
    assertTrue(reloadedMetaClient.getIndexForMetadataPartition(columnStatsIndexName).isPresent());

    // a delete through the first meta client must keep the definition the second meta client wrote
    firstMetaClient.deleteIndexDefinition(secondaryIndexName);
    reloadedMetaClient = HoodieTableMetaClient.reload(firstMetaClient);
    assertFalse(reloadedMetaClient.getIndexForMetadataPartition(secondaryIndexName).isPresent());
    assertTrue(reloadedMetaClient.getIndexForMetadataPartition(columnStatsIndexName).isPresent());
  }

  @Test
  void testReadIndexDefFromStorage() throws Exception {
    final String basePath = tempDir.toAbsolutePath() + Path.SEPARATOR + "t8";

    // No index definition path configured - should return empty
    HoodieTableMetaClient metaClient = HoodieTableMetaClient.newTableBuilder()
        .setTableType(HoodieTableType.COPY_ON_WRITE.name())
        .setTableName("table")
        .initTable(this.metaClient.getStorageConf(), basePath);

    Method readIndexDefMethod = HoodieTableMetaClient.class
        .getDeclaredMethod("readIndexDefFromStorage",
            org.apache.hudi.storage.HoodieStorage.class,
            StoragePath.class,
            HoodieTableConfig.class);
    readIndexDefMethod.setAccessible(true);

    @SuppressWarnings("unchecked")
    Option<HoodieIndexMetadata> result = (Option<HoodieIndexMetadata>) readIndexDefMethod.invoke(
        null, metaClient.getStorage(), metaClient.getBasePath(), metaClient.getTableConfig());
    assertTrue(result.isEmpty(), "Should return empty when no index definition path is configured");

    // Empty index definition path - should return empty
    metaClient.getTableConfig().setValue(HoodieTableConfig.RELATIVE_INDEX_DEFINITION_PATH.key(), "");
    @SuppressWarnings("unchecked")
    Option<HoodieIndexMetadata> result2 = (Option<HoodieIndexMetadata>) readIndexDefMethod.invoke(
        null, metaClient.getStorage(), metaClient.getBasePath(), metaClient.getTableConfig());
    assertTrue(result2.isEmpty(), "Should return empty when index definition path is empty string");

    // Valid path but file doesn't exist - should return empty HoodieIndexMetadata
    String relativePath = ".hoodie/.index_defs/index.json";
    metaClient.getTableConfig().setValue(HoodieTableConfig.RELATIVE_INDEX_DEFINITION_PATH.key(), relativePath);
    @SuppressWarnings("unchecked")
    Option<HoodieIndexMetadata> result3 = (Option<HoodieIndexMetadata>) readIndexDefMethod.invoke(
        null, metaClient.getStorage(), metaClient.getBasePath(), metaClient.getTableConfig());
    assertTrue(result3.isPresent(), "Should return present Option when path is configured but file doesn't exist");
    assertTrue(result3.get().getIndexDefinitions().isEmpty(), "Should return empty HoodieIndexMetadata when file doesn't exist");

    // Valid path with existing empty file - should return empty HoodieIndexMetadata
    StoragePath indexPath = new StoragePath(metaClient.getBasePath(), relativePath);
    FileIOUtils.createFileInPath(metaClient.getStorage(), indexPath,
        Option.of(HoodieInstantWriter.convertByteArrayToWriter("{}".getBytes())));
    @SuppressWarnings("unchecked")
    Option<HoodieIndexMetadata> result4 = (Option<HoodieIndexMetadata>) readIndexDefMethod.invoke(
        null, metaClient.getStorage(), metaClient.getBasePath(), metaClient.getTableConfig());
    assertTrue(result4.isPresent(), "Should return present Option when file exists");
    assertTrue(result4.get().getIndexDefinitions().isEmpty(), "Should return empty HoodieIndexMetadata for empty file");

    // Valid path with valid index metadata - should return populated HoodieIndexMetadata
    Map<String, Map<String, String>> columnsMap = new HashMap<>();
    columnsMap.put("c1", Collections.emptyMap());
    String indexName = MetadataPartitionType.EXPRESSION_INDEX.getPartitionPath() + "test_idx";
    HoodieIndexDefinition indexDefinition = HoodieIndexDefinition.newBuilder()
        .withIndexName(indexName)
        .withIndexType("column_stats")
        .withIndexFunction("identity")
        .withVersion(HoodieIndexVersion.getCurrentVersion(HoodieTableVersion.current(), indexName))
        .withSourceFields(new ArrayList<>(columnsMap.keySet()))
        .withIndexOptions(Collections.emptyMap())
        .build();

    Map<String, HoodieIndexDefinition> indexDefMap = new HashMap<>();
    indexDefMap.put(indexName, indexDefinition);
    HoodieIndexMetadata validIndexMetadata = new HoodieIndexMetadata(indexDefMap);

    FileIOUtils.createFileInPath(metaClient.getStorage(), indexPath,
        Option.of(HoodieInstantWriter.convertByteArrayToWriter(validIndexMetadata.toJson().getBytes())));
    @SuppressWarnings("unchecked")
    Option<HoodieIndexMetadata> result5 = (Option<HoodieIndexMetadata>) readIndexDefMethod.invoke(
        null, metaClient.getStorage(), metaClient.getBasePath(), metaClient.getTableConfig());
    assertTrue(result5.isPresent(), "Should return present Option when valid file exists");
    assertFalse(result5.get().getIndexDefinitions().isEmpty(), "Should return populated HoodieIndexMetadata");
    assertEquals(1, result5.get().getIndexDefinitions().size(), "Should have one index definition");
    assertTrue(result5.get().getIndexDefinitions().containsKey(indexName), "Should contain the test index");
    assertEquals("column_stats", result5.get().getIndexDefinitions().get(indexName).getIndexType(), "Index type should match");

    // Invalid JSON file - should throw HoodieIOException
    FileIOUtils.createFileInPath(metaClient.getStorage(), indexPath,
        Option.of(HoodieInstantWriter.convertByteArrayToWriter("invalid json".getBytes())));
    assertThrows(HoodieIOException.class, () -> {
      try {
        readIndexDefMethod.invoke(null, metaClient.getStorage(), metaClient.getBasePath(), metaClient.getTableConfig());
      } catch (java.lang.reflect.InvocationTargetException e) {
        if (e.getCause() instanceof HoodieIOException) {
          throw (HoodieIOException) e.getCause();
        }
        throw new RuntimeException(e);
      }
    }, "Should throw HoodieIOException for invalid JSON");
  }

  /** Additional properties reach the new table's config; a defined table config is refused, since the builder sets those itself. */
  @Test
  void tableBuilderCarriesAdditionalPropertiesAndRefusesDefinedTableConfigs() {
    Properties additional = new Properties();
    additional.setProperty("hoodie.test.additional.key", "carried");
    Properties built = HoodieTableMetaClient.newTableBuilder()
        .setAdditionalProperties(additional)
        .setTableType(HoodieTableType.COPY_ON_WRITE)
        .setTableName("explicit_name")
        .build();
    assertEquals("carried", built.getProperty("hoodie.test.additional.key"));
    assertEquals("explicit_name", built.getProperty(HoodieTableConfig.NAME.key()));

    for (String definedKey : new String[] {HoodieTableConfig.NAME.key(), HoodieTableConfig.VERSION.key(),
        HoodieTableConfig.BASE_FILE_FORMAT.getAlternatives().get(0)}) {
      Properties defined = new Properties();
      defined.setProperty(definedKey, "from_additional");
      IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
          () -> HoodieTableMetaClient.newTableBuilder().setAdditionalProperties(defined), definedKey);
      assertTrue(refused.getMessage().contains(definedKey), refused.getMessage());
    }
  }

  @Test
  void tableRebuiltFromItsConfigKeepsAdditionalProperties() throws IOException {
    Properties additional = new Properties();
    additional.setProperty("hoodie.test.additional.key", "carried");
    String path = tempDir.toAbsolutePath() + Path.SEPARATOR + "rebuilt";
    HoodieTableMetaClient created = HoodieTableMetaClient.newTableBuilder()
        .setAdditionalProperties(additional)
        .setTableType(HoodieTableType.COPY_ON_WRITE)
        .setTableName("before")
        .initTable(this.metaClient.getStorageConf(), path);

    HoodieTableConfig renamed = HoodieTableMetaClient.newTableBuilder()
        .fromTableConfig(created.getTableConfig())
        .setTableName("after")
        .initTable(this.metaClient.getStorageConf(), path).getTableConfig();
    assertEquals("after", renamed.getTableName());
    assertEquals("carried", renamed.getProps().getProperty("hoodie.test.additional.key"));
    assertEquals(HoodieTableType.COPY_ON_WRITE, renamed.getTableType());

    Properties fromProperties = HoodieTableMetaClient.newTableBuilder().fromProperties(created.getTableConfig().getProps()).build();
    assertNull(fromProperties.getProperty("hoodie.test.additional.key"), "a builder set from any properties keeps defined configs only");
  }
}
