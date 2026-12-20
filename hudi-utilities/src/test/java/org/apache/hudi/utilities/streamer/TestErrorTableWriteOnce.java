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

package org.apache.hudi.utilities.streamer;

import org.apache.hudi.client.WriteStatus;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.testutils.SparkClientFunctionalTestHarness;
import org.apache.hudi.utilities.schema.FilebasedSchemaProvider;
import org.apache.hudi.utilities.sources.JsonDFSSource;

import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.storage.StorageLevel;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.apache.hudi.config.HoodieErrorTableConfig.ENABLE_ERROR_TABLE_WRITE_UNIFICATION;
import static org.apache.hudi.config.HoodieErrorTableConfig.ERROR_TABLE_BASE_PATH;
import static org.apache.hudi.config.HoodieErrorTableConfig.ERROR_TABLE_ENABLED;
import static org.apache.hudi.config.HoodieErrorTableConfig.ERROR_TABLE_WRITE_CLASS;
import static org.apache.hudi.config.HoodieErrorTableConfig.ERROR_TARGET_TABLE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Covers the error-table write landing exactly once under
 * {@code hoodie.errortable.write.unification.enabled=true}, over a real error table so the commit
 * really does release the write statuses it was given.
 */
class TestErrorTableWriteOnce extends SparkClientFunctionalTestHarness {

  private static final int ERROR_RECORD_COUNT = 20;
  private static final String BASE_TABLE_INSTANT = "20260913120000000";
  private static final String SOURCE_SCHEMA = "{\"type\":\"record\",\"name\":\"triprec\",\"fields\":["
      + "{\"name\":\"_row_key\",\"type\":\"string\"},"
      + "{\"name\":\"partition_path\",\"type\":\"string\"},"
      + "{\"name\":\"timestamp\",\"type\":\"long\"}]}";

  /** One streamer batch whose source holds malformed JSON lines, run through {@code StreamSync}. */
  @ParameterizedTest
  @ValueSource(classes = {RddBackedErrorTableWriter.class, RddBackedErrorTableWriter.Unpersisted.class})
  void streamerWritesEachErrorRecordOnce(Class<?> errorTableWriterClass) throws Exception {
    List<String> validKeys = IntStream.range(0, ERROR_RECORD_COUNT)
        .mapToObj(i -> String.format("key-%02d", i)).collect(Collectors.toList());
    List<String> malformedLines = IntStream.range(0, ERROR_RECORD_COUNT)
        .mapToObj(i -> String.format("malformed-%02d", i)).collect(Collectors.toList());
    List<String> sourceLines = new ArrayList<>(malformedLines);
    validKeys.forEach(key -> sourceLines.add(String.format(
        "{\"_row_key\":\"%s\",\"partition_path\":\"p1\",\"timestamp\":0}", key)));
    Files.createDirectories(tempDir.resolve("source"));
    Files.write(tempDir.resolve("source").resolve("batch.json"), sourceLines, StandardCharsets.UTF_8);
    Files.write(tempDir.resolve("source.avsc"), SOURCE_SCHEMA.getBytes(StandardCharsets.UTF_8));

    String targetPath = tempDir.resolve("target").toUri().toString();
    String errorTablePath = tempDir.resolve("error_table").toUri().toString();
    HoodieStreamer.Config cfg = new HoodieStreamer.Config();
    cfg.targetBasePath = targetPath;
    cfg.targetTableName = "target";
    cfg.tableType = HoodieTableType.COPY_ON_WRITE.name();
    cfg.operation = WriteOperationType.UPSERT;
    cfg.sourceClassName = JsonDFSSource.class.getName();
    cfg.schemaProviderClassName = FilebasedSchemaProvider.class.getName();
    cfg.sourceOrderingFields = "timestamp";

    TypedProperties props = new TypedProperties();
    props.setProperty("hoodie.datasource.write.recordkey.field", "_row_key");
    props.setProperty("hoodie.datasource.write.partitionpath.field", "partition_path");
    props.setProperty("hoodie.streamer.source.dfs.root", tempDir.resolve("source").toUri().toString());
    props.setProperty("hoodie.streamer.schemaprovider.source.schema.file", tempDir.resolve("source.avsc").toUri().toString());
    props.setProperty("hoodie.streamer.schemaprovider.target.schema.file", tempDir.resolve("source.avsc").toUri().toString());
    props.setProperty(ERROR_TABLE_ENABLED.key(), "true");
    props.setProperty(ERROR_TABLE_WRITE_CLASS.key(), errorTableWriterClass.getName());
    props.setProperty(ENABLE_ERROR_TABLE_WRITE_UNIFICATION.key(), "true");
    props.setProperty(ERROR_TABLE_BASE_PATH.key(), errorTablePath);
    props.setProperty(ERROR_TARGET_TABLE.key(), "error_table");

    new HoodieStreamer(cfg, jsc(), Option.of(props)).sync();

    assertEquals(malformedLines, readRecordKeys(errorTablePath),
        "the error table must hold each malformed line exactly once");
    assertEquals(validKeys, readRecordKeys(targetPath));
  }

  /** Counting before the commit, the order {@code StreamSync} uses. */
  @Test
  void countingBeforeCommitWritesEachErrorRecordOnce() throws Exception {
    List<String> expectedKeys = errorKeys();
    try (RddBackedErrorTableWriter writer = newWriterWithErrors(expectedKeys)) {
      JavaRDD<WriteStatus> writeStatusRDD = writer.upsert(BASE_TABLE_INSTANT, Option.empty());
      assertNotEquals(StorageLevel.NONE(), writeStatusRDD.getStorageLevel(),
          "the write persists its statuses; counting before the commit relies on that cache");

      SuccessfulRecordCounter.Counts counts = SuccessfulRecordCounter.compute(
          new ArrayList<>(), Option.of(writeStatusRDD), true);
      assertTrue(ErrorTableCommitter.commit(writer, Option.of(writeStatusRDD), true,
          BASE_TABLE_INSTANT, Option.empty()), "error table commit should succeed");

      assertEquals(expectedKeys, readRecordKeys(errorTablePath()),
          "the error table must hold each error record exactly once");
      assertEquals(ERROR_RECORD_COUNT, counts.getTotalRecords());
      assertEquals(0L, counts.getTotalErrorRecords());
    }
  }

  /**
   * Counting after the commit duplicates the write. Pins why the order matters; if this goes red,
   * the release-and-recompute mechanism changed rather than this test.
   */
  @Test
  void countingAfterCommitWritesEveryErrorRecordTwice() throws Exception {
    List<String> expectedKeys = errorKeys();
    try (RddBackedErrorTableWriter writer = newWriterWithErrors(expectedKeys)) {
      JavaRDD<WriteStatus> writeStatusRDD = writer.upsert(BASE_TABLE_INSTANT, Option.empty());

      assertTrue(ErrorTableCommitter.commit(writer, Option.of(writeStatusRDD), true,
          BASE_TABLE_INSTANT, Option.empty()), "error table commit should succeed");
      SuccessfulRecordCounter.Counts counts = SuccessfulRecordCounter.compute(
          new ArrayList<>(), Option.of(writeStatusRDD), true);

      assertEquals(ERROR_RECORD_COUNT, counts.getTotalRecords(),
          "the recomputed statuses still report one write's worth of records, which is why the "
              + "duplication was invisible to the counts");
      List<String> expectedTwice = expectedKeys.stream()
          .flatMap(key -> Stream.of(key, key))
          .collect(Collectors.toList());
      assertEquals(expectedTwice, readRecordKeys(errorTablePath()),
          "every error record landed twice under the committed instant");
    }
  }

  private List<String> readRecordKeys(String tablePath) {
    return spark().read().format("hudi").load(tablePath)
        .select(HoodieRecord.RECORD_KEY_METADATA_FIELD)
        .collectAsList().stream()
        .map(row -> row.getString(0))
        .sorted()
        .collect(Collectors.toList());
  }

  private String errorTablePath() {
    return tempDir.resolve("error_table").toUri().toString();
  }

  private static List<String> errorKeys() {
    return IntStream.range(0, ERROR_RECORD_COUNT)
        .mapToObj(i -> String.format("error-%02d", i)).collect(Collectors.toList());
  }

  private RddBackedErrorTableWriter newWriterWithErrors(List<String> errorKeys) {
    TypedProperties props = new TypedProperties();
    props.setProperty(ERROR_TABLE_BASE_PATH.key(), errorTablePath());
    props.setProperty(ERROR_TARGET_TABLE.key(), "error_table");
    RddBackedErrorTableWriter writer =
        new RddBackedErrorTableWriter(new HoodieStreamer.Config(), spark(), props, context(), null);
    List<ErrorEvent<?>> errorEvents = errorKeys.stream()
        .map(key -> new ErrorEvent<>(key, ErrorEvent.ErrorReason.HUDI_WRITE_FAILURES))
        .collect(Collectors.toList());
    writer.addErrorEvents(jsc().parallelize(errorEvents, 2));
    return writer;
  }
}
