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

package org.apache.hudi.internal;

import org.apache.hudi.DataSourceWriteOptions;
import org.apache.hudi.HoodieDatasetBulkInsertHelper;
import org.apache.hudi.HoodieDatasetBulkInsertHelper$;
import org.apache.hudi.client.WriteStatus;
import org.apache.hudi.common.testutils.HoodieTestDataGenerator;
import org.apache.hudi.config.HoodieIndexConfig;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.index.HoodieIndex;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.StoragePathInfo;
import org.apache.hudi.table.HoodieSparkTable;
import org.apache.hudi.table.HoodieTable;
import org.apache.hudi.table.action.commit.BucketBulkInsertDataInternalWriterHelper;
import org.apache.hudi.table.action.commit.BulkInsertDataInternalWriterHelper;
import org.apache.hudi.testutils.SparkDatasetTestUtils;

import org.apache.spark.SparkEnv;
import org.apache.spark.SparkException;
import org.apache.spark.TaskContext;
import org.apache.spark.executor.CommitDeniedException;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.api.java.UDF1;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.expressions.UserDefinedFunction;
import org.apache.spark.sql.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import scala.collection.JavaConverters;

import static org.apache.hudi.testutils.SparkDatasetTestUtils.ENCODER;
import static org.apache.hudi.testutils.SparkDatasetTestUtils.STRUCT_TYPE;
import static org.apache.hudi.testutils.SparkDatasetTestUtils.getRandomRows;
import static org.apache.hudi.testutils.SparkDatasetTestUtils.toInternalRows;
import static org.apache.spark.sql.functions.col;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A row-writer bulk insert task attempt whose results Spark does not use (it failed, was killed, or
 * another attempt was authorized to commit) must leave no data files behind. Its files are not in
 * the commit's write stats, so a storage listing would otherwise read them as data of the instant.
 */
public class TestRowWriterTaskAttemptCleanup extends HoodieBulkInsertInternalWriterTestBase {

  private static final String[] PARTITIONS = HoodieTestDataGenerator.DEFAULT_PARTITION_PATHS;
  private static final int ROWS_PER_PARTITION = 10;

  // Rows the current test has read in its Spark task; static since the UDF runs in the task
  private static final AtomicInteger ROWS_READ = new AtomicInteger();

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testAbortDiscardsOpenAndClosedFiles(boolean sorted) throws Exception {
    HoodieWriteConfig cfg = getWriteConfig(true);
    HoodieTable table = HoodieSparkTable.create(cfg, context, metaClient);
    BulkInsertDataInternalWriterHelper writer = new BulkInsertDataInternalWriterHelper(table, cfg, "001",
        RANDOM.nextInt(100000), RANDOM.nextLong(), RANDOM.nextLong(), STRUCT_TYPE, true, sorted);
    for (InternalRow row : rowsOfAllPartitions()) {
      writer.write(row);
    }
    // Sorted input closes each partition's file when the next partition starts, so this covers
    // both files the attempt already closed and files it still has open
    assertEquals(PARTITIONS.length, listDataFiles().size());

    writer.abort();

    assertTrue(listDataFiles().isEmpty(), "Aborted attempt left data files behind");
    writer.close();
    assertTrue(listDataFiles().isEmpty(), "close() after abort() must not publish anything");
    assertThrows(IllegalStateException.class, writer::getWriteStatuses);
    writer.abort();
  }

  @Test
  public void testAbortDiscardsFilesOfBucketIndexWriter() throws Exception {
    Properties props = new Properties();
    props.setProperty(DataSourceWriteOptions.RECORDKEY_FIELD().key(), SparkDatasetTestUtils.RECORD_KEY_FIELD_NAME);
    HoodieWriteConfig cfg = SparkDatasetTestUtils.getConfigBuilder(basePath, timelineServicePort)
        .withProperties(props)
        .withIndexConfig(HoodieIndexConfig.newBuilder().fromProperties(props)
            .withIndexType(HoodieIndex.IndexType.BUCKET).withBucketNum("4").build())
        .build();
    HoodieTable table = HoodieSparkTable.create(cfg, context, metaClient);
    BulkInsertDataInternalWriterHelper writer = new BucketBulkInsertDataInternalWriterHelper(table, cfg, "001",
        RANDOM.nextInt(100000), RANDOM.nextLong(), RANDOM.nextLong(), STRUCT_TYPE, true, true);
    for (InternalRow row : rowsOfAllPartitions()) {
      writer.write(row);
    }
    assertFalse(listDataFiles().isEmpty());

    writer.abort();

    assertTrue(listDataFiles().isEmpty(), "Aborted attempt left data files behind");
  }

  /**
   * The scenario of a killed attempt: it fails part-way through, with one partition's file already
   * closed and the next one still open. Closing the open file on the way out would publish it (on
   * object stores, possibly after the commit completed), so every file must be gone instead.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testFailedAttemptLeavesNoFiles(boolean sorted) throws Exception {
    HoodieWriteConfig cfg = getWriteConfig(true);
    HoodieTable table = HoodieSparkTable.create(cfg, context, metaClient);
    ROWS_READ.set(0);
    int failAfterRows = ROWS_PER_PARTITION + ROWS_PER_PARTITION / 2;
    UserDefinedFunction failPartWay = org.apache.spark.sql.functions.udf((UDF1<Integer, Integer>) value -> {
      if (ROWS_READ.incrementAndGet() > failAfterRows) {
        throw new IllegalStateException("Task attempt failing part-way through its input");
      }
      return value;
    }, DataTypes.IntegerType).asNondeterministic();
    Dataset<Row> input = inputOfAllPartitions().coalesce(1).withColumn("randomInt", failPartWay.apply(col("randomInt")));

    SparkException failure = assertThrows(SparkException.class, () ->
        HoodieDatasetBulkInsertHelper.bulkInsert(input, "001", table, cfg, sorted, false, input.schema()).collectAsList());

    assertTrue(failure.getMessage().contains("failing part-way"), failure.getMessage());
    assertTrue(ROWS_READ.get() > failAfterRows, "The task must have failed after writing rows of two partitions");
    assertTrue(listDataFiles().isEmpty(), "Failed attempt left data files behind: " + listDataFiles());
  }

  /**
   * An attempt that writes all its rows but is not authorized to commit, as when another attempt of
   * the same partition (a resubmitted stage attempt, or a speculative copy) was authorized first, or
   * when the attempt finishes after its stage completed, must discard its files.
   */
  @Test
  public void testAttemptDeniedCommitLeavesNoFiles() throws Exception {
    HoodieWriteConfig cfg = getWriteConfig(true);
    HoodieTable table = HoodieSparkTable.create(cfg, context, metaClient);
    List<InternalRow> rows = rowsOfAllPartitions();

    List<String> outcome = jsc.parallelize(Collections.singletonList(0), 1).map(ignored -> {
      TaskContext ctx = TaskContext.get();
      // Another attempt of this partition is authorized first
      SparkEnv.get().outputCommitCoordinator().canCommit(
          ctx.stageId(), ctx.stageAttemptNumber(), ctx.partitionId(), ctx.attemptNumber() + 1);
      try {
        writeTaskAttempt(table, cfg, rows);
        return "committed";
      } catch (Exception e) {
        // Thrown from Scala, so not declared; Spark reports it as TaskCommitDenied
        if (e instanceof CommitDeniedException) {
          return "denied";
        }
        throw e;
      }
    }).collect();

    assertEquals(Collections.singletonList("denied"), outcome);
    assertTrue(listDataFiles().isEmpty(), "Attempt denied commit left data files behind: " + listDataFiles());
  }

  @Test
  public void testAuthorizedAttemptKeepsItsFiles() throws Exception {
    HoodieWriteConfig cfg = getWriteConfig(true);
    HoodieTable table = HoodieSparkTable.create(cfg, context, metaClient);
    List<InternalRow> rows = rowsOfAllPartitions();

    List<String> writtenPaths = jsc.parallelize(Collections.singletonList(0), 1)
        .flatMap(ignored -> writeTaskAttempt(table, cfg, rows).iterator())
        .collect();

    assertEquals(PARTITIONS.length, writtenPaths.size());
    assertEquals(writtenPaths.stream().map(path -> new StoragePath(path).getName()).collect(Collectors.toSet()),
        listDataFiles().stream().map(StoragePath::getName).collect(Collectors.toSet()));
  }

  /**
   * Runs a bulk insert task attempt over the given rows; returns the paths of its write statuses.
   */
  private static List<String> writeTaskAttempt(HoodieTable table, HoodieWriteConfig cfg, List<InternalRow> rows) {
    TaskContext ctx = TaskContext.get();
    BulkInsertDataInternalWriterHelper writer = new BulkInsertDataInternalWriterHelper(table, cfg, "001",
        ctx.partitionId(), ctx.stageId(), ctx.taskAttemptId(), STRUCT_TYPE, true, true);
    List<String> paths = new ArrayList<>();
    JavaConverters.asJavaIteratorConverter(HoodieDatasetBulkInsertHelper$.MODULE$.writeTaskAttempt(
        JavaConverters.asScalaIteratorConverter(rows.iterator()).asScala(), writer)).asJava()
        .forEachRemaining((WriteStatus status) -> paths.add(status.getStat().getPath()));
    return paths;
  }

  private Dataset<Row> inputOfAllPartitions() {
    Dataset<Row> input = null;
    for (String partition : PARTITIONS) {
      Dataset<Row> rows = getRandomRows(sqlContext, ROWS_PER_PARTITION, partition, false);
      input = input == null ? rows : input.union(rows);
    }
    return input;
  }

  private List<InternalRow> rowsOfAllPartitions() throws Exception {
    return toInternalRows(inputOfAllPartitions(), ENCODER);
  }

  private List<StoragePath> listDataFiles() throws IOException {
    List<StoragePath> dataFiles = new ArrayList<>();
    for (String partition : PARTITIONS) {
      StoragePath partitionPath = new StoragePath(basePath, partition);
      if (storage.exists(partitionPath)) {
        for (StoragePathInfo info : storage.listDirectEntries(partitionPath)) {
          if (info.getPath().getName().endsWith(".parquet")) {
            dataFiles.add(info.getPath());
          }
        }
      }
    }
    return dataFiles;
  }
}
