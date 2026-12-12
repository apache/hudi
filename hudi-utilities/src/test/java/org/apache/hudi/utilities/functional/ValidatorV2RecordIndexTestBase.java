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

import org.apache.hudi.client.SparkRDDWriteClient;
import org.apache.hudi.client.WriteStatus;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.model.HoodieFileFormat;
import org.apache.hudi.common.model.HoodieKey;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.view.HoodieTableFileSystemView;
import org.apache.hudi.common.util.JsonUtils;
import org.apache.hudi.config.HoodieCompactionConfig;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.core.io.storage.HoodieIOFactory;
import org.apache.hudi.metadata.HoodieTableMetadata;
import org.apache.hudi.metadata.MetadataPartitionType;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.StoragePathInfo;
import org.apache.hudi.utilities.HoodieMetadataTableValidator;
import org.apache.hudi.utilities.HoodieMetadataTableValidatorV2;
import org.apache.hudi.utilities.util.DuplicateBaseFileDimension;
import org.apache.hudi.utilities.util.InconclusiveCause;
import org.apache.hudi.utilities.util.ValidationMode;
import org.apache.hudi.utilities.util.ValidationRunReports;
import org.apache.hudi.utilities.util.recordindex.RecordIndexDimension;
import org.apache.hudi.utilities.util.recordindex.RecordIndexDimension.Outcome;

import com.fasterxml.jackson.databind.JsonNode;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.Logger;
import org.junit.jupiter.params.provider.Arguments;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.hudi.testutils.Assertions.assertNoWriteErrors;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * The tables and validator runs the record index suites share: a table with a bootstrapped global or
 * partitioned record index, the set of live keys it holds, and a run that captures the dimension's result.
 */
abstract class ValidatorV2RecordIndexTestBase extends ValidatorV2FunctionalTestBase {

  protected static final String RLI_DIR = MetadataPartitionType.RECORD_INDEX.getPartitionPath();

  protected boolean partitionedRli;
  protected int tableVersion = CURRENT_TABLE_VERSION;
  // Every live key, with the partition it lives in.
  protected final Map<String, HoodieRecord> live = new HashMap<>();

  static Stream<Arguments> shapes() {
    return Stream.of(
        Arguments.of(HoodieTableType.COPY_ON_WRITE, false),
        Arguments.of(HoodieTableType.COPY_ON_WRITE, true),
        Arguments.of(HoodieTableType.MERGE_ON_READ, false),
        Arguments.of(HoodieTableType.MERGE_ON_READ, true));
  }

  // ------------------------------------------------------------------ the table

  /**
   * A table whose first commit predates the metadata table, so the second bootstraps the record index
   * into base files; later commits add RLI log blocks, and on MOR deletes in data log files.
   */
  protected void createTable(HoodieTableType type, boolean partitioned) throws IOException {
    createTable(type, partitioned, CURRENT_TABLE_VERSION);
  }

  protected void createTable(HoodieTableType type, boolean partitioned, int version) throws IOException {
    this.partitionedRli = partitioned;
    this.tableVersion = version;
    Properties tableProps = new Properties();
    tableProps.setProperty(HoodieWriteConfig.WRITE_TABLE_VERSION.key(), String.valueOf(version));
    initMetaClient(type, tableProps);
    insert(writeConfig(HoodieMetadataConfig.newBuilder().enable(false)).build(), 100);
    insert(rliWriteConfig().build(), 100);
    upsert(rliWriteConfig().build(), dataGen.generateUpdates("003", new ArrayList<>(live.values()).subList(0, 30)));
    if (type == HoodieTableType.MERGE_ON_READ) {
      delete(rliWriteConfig().build(), new ArrayList<>(live.values()).subList(30, 40));
    }
  }

  protected HoodieWriteConfig.Builder rliWriteConfig() {
    return rliWriteConfig(HoodieMetadataConfig.newBuilder());
  }

  protected HoodieWriteConfig.Builder rliWriteConfig(HoodieMetadataConfig.Builder metadata) {
    metadata.enable(true);
    if (partitionedRli) {
      Properties props = new Properties();
      props.setProperty(HoodieMetadataConfig.RECORD_LEVEL_INDEX_MIN_FILE_GROUP_COUNT_PROP.key(), "3");
      metadata.withEnableRecordLevelIndex(true).withProperties(props);
    } else {
      metadata.withEnableGlobalRecordLevelIndex(true).withRecordIndexFileGroupCount(3, 3);
    }
    return writeConfig(metadata);
  }

  // No small-file packing, so every insert adds file groups and a partition holds several.
  protected HoodieWriteConfig.Builder writeConfig(HoodieMetadataConfig.Builder metadata) {
    return getConfigBuilder()
        .withWriteTableVersion(tableVersion)
        .withAutoUpgradeVersion(false)
        .withCompactionConfig(HoodieCompactionConfig.newBuilder().compactionSmallFileSize(0)
            .withMaxNumDeltaCommitsBeforeCompaction(1).build())
        .withMetadataConfig(metadata.build());
  }

  protected void insert(HoodieWriteConfig cfg, int n) {
    try (SparkRDDWriteClient client = getHoodieWriteClient(cfg)) {
      String instant = client.startCommit();
      List<HoodieRecord> records = dataGen.generateInserts(instant, n);
      List<WriteStatus> statuses = client.insert(jsc.parallelize(records, 2), instant).collect();
      assertNoWriteErrors(statuses);
      client.commit(instant, jsc.parallelize(statuses));
      records.forEach(r -> live.put(r.getRecordKey(), r));
    }
  }

  protected void upsert(HoodieWriteConfig cfg, List<HoodieRecord> records) {
    try (SparkRDDWriteClient client = getHoodieWriteClient(cfg)) {
      String instant = client.startCommit();
      List<WriteStatus> statuses = client.upsert(jsc.parallelize(records, 2), instant).collect();
      assertNoWriteErrors(statuses);
      client.commit(instant, jsc.parallelize(statuses));
      records.forEach(r -> live.put(r.getRecordKey(), r));
    }
  }

  protected void delete(HoodieWriteConfig cfg, List<HoodieRecord> records) {
    try (SparkRDDWriteClient client = getHoodieWriteClient(cfg)) {
      String instant = client.startCommit();
      List<HoodieKey> keys = records.stream().map(HoodieRecord::getKey).collect(Collectors.toList());
      List<WriteStatus> statuses = client.delete(jsc.parallelize(keys, 2), instant).collect();
      assertNoWriteErrors(statuses);
      client.commit(instant, jsc.parallelize(statuses));
      keys.forEach(k -> live.remove(k.getRecordKey()));
    }
  }

  protected List<FileSlice> latestSlices(String partition) {
    metaClient.reloadActiveTimeline();
    try (HoodieTableFileSystemView view = HoodieTableFileSystemView.fileListingBasedFileSystemView(
        context, metaClient, metaClient.getActiveTimeline().filterCompletedAndCompactionInstants())) {
      return view.getLatestFileSlices(partition).collect(Collectors.toList());
    }
  }

  protected Set<String> keysIn(StoragePath baseFile) {
    return HoodieIOFactory.getIOFactory(storage).getFileFormatUtils(HoodieFileFormat.PARQUET).readRowKeys(storage, baseFile);
  }

  protected HoodieTableMetaClient metadataMetaClient() {
    return HoodieTableMetaClient.builder().setConf(storageConf)
        .setBasePath(HoodieTableMetadata.getMetadataTableBasePath(metaClient.getBasePath())).build();
  }

  /** The findings the exhaustive report's part files hold, by verdict name, as record keys. */
  protected Map<String, List<String>> keysWritten(String reportDir) throws IOException {
    Map<String, List<String>> keys = new HashMap<>();
    for (StoragePathInfo info : storage.listDirectEntries(new StoragePath(reportDir))) {
      if (!info.getPath().getName().startsWith("part-")) {
        continue;
      }
      for (String line : new String(readAll(info.getPath()), StandardCharsets.UTF_8).split("\n")) {
        if (!line.isEmpty()) {
          JsonNode finding = JsonUtils.getObjectMapper().readTree(line);
          assertNotNull(finding.get("key"));
          keys.computeIfAbsent(finding.get("verdict").asText(), v -> new ArrayList<>()).add(finding.get("key").asText());
        }
      }
    }
    return keys;
  }

  protected Map<String, Long> verdictsWritten(String reportDir) throws IOException {
    Map<String, Long> counts = new HashMap<>();
    keysWritten(reportDir).forEach((verdict, keys) -> counts.put(verdict, (long) keys.size()));
    return counts;
  }

  // ------------------------------------------------------------------ running the validator

  protected HoodieMetadataTableValidator.Config rliConfig(ValidationMode mode, boolean fileDimensions) {
    HoodieMetadataTableValidator.Config config = validatorConfig(mode, true, "", "", fileDimensions, fileDimensions);
    config.validateRecordIndexLocations = true;
    return config;
  }

  protected HoodieMetadataTableValidatorV2 validator(ValidationMode mode, boolean fileDimensions) {
    return new HoodieMetadataTableValidatorV2(jsc, rliConfig(mode, fileDimensions), new Properties());
  }

  /**
   * Forces the captured loggers to DEBUG for the run, so the log assertions here do not depend on the
   * surefire log4j config (the quiet one, -Pwarn-log, drops the INFO lines they read).
   */
  @Override
  protected void runCapturingValidatorLogs(Runnable body, List<String> sink) {
    List<Logger> loggers = Arrays.asList(
        (Logger) LogManager.getLogger(HoodieMetadataTableValidatorV2.class),
        (Logger) LogManager.getLogger(DuplicateBaseFileDimension.class),
        (Logger) LogManager.getLogger(RecordIndexDimension.class));
    List<Level> levelsBefore = new ArrayList<>(loggers.size());
    loggers.forEach(logger -> {
      levelsBefore.add(logger.getLevel());
      logger.setLevel(Level.DEBUG);
    });
    try {
      super.runCapturingValidatorLogs(body, sink);
    } finally {
      for (int i = 0; i < loggers.size(); i++) {
        loggers.get(i).setLevel(levelsBefore.get(i));
      }
    }
  }

  protected RliRun run(HoodieMetadataTableValidatorV2 validator) {
    List<String> logged = new ArrayList<>();
    boolean[] passed = {false};
    Throwable[] raised = {null};
    runCapturingValidatorLogs(() -> {
      try {
        passed[0] = validator.run();
      } catch (Throwable t) {
        raised[0] = t;
      }
    }, logged);
    return new RliRun(raised[0] == null && passed[0], raised[0], logged,
        validator.getRunReports().flatMap(ValidationRunReports::getRecordIndexResult).orElse(null));
  }

  protected static final class RliRun {
    final boolean passed;
    final Throwable thrown;
    final List<String> log;
    final RecordIndexDimension.Result result;

    private RliRun(boolean passed, Throwable thrown, List<String> log, RecordIndexDimension.Result result) {
      this.passed = passed;
      this.thrown = thrown;
      this.log = log;
      this.result = result;
    }

    void assertOutcome(Outcome expected) {
      assertNotNull(result, "the record index dimension did not conclude; thrown: " + thrown);
      assertEquals(expected, result.getOutcome(), result + "; thrown: " + thrown);
    }

    /** No verdict, for {@code cause}; the reason is returned for the caller's own checks. */
    String assertInconclusive(InconclusiveCause cause) {
      assertOutcome(Outcome.INCONCLUSIVE);
      assertEquals(cause, result.getInconclusive().get().getCause(), result.toString());
      return result.getInconclusive().get().getReason();
    }

    boolean logged(String marker) {
      return log.stream().anyMatch(line -> line.startsWith(marker));
    }
  }
}
