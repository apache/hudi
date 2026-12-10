/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hudi.table;

import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.utils.FlinkMiniCluster;
import org.apache.hudi.utils.TestConfigurations;
import org.apache.hudi.utils.TestData;
import org.apache.hudi.utils.TestTableEnvs;

import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.data.GenericArrayData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.types.DataType;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;
import org.apache.flink.util.CollectionUtil;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * SQL-level integration test for {@code VECTOR_SEARCH} on a Hudi table.
 *
 * <p>The test is skipped on Flink versions that do not ship the vector search API.
 */
@ExtendWith(FlinkMiniCluster.class)
class ITTestHoodieVectorSearchSQL {

  private static final DataType TABLE_DATA_TYPE =
      DataTypes.ROW(
              DataTypes.FIELD("uuid", DataTypes.STRING().notNull()),
              DataTypes.FIELD("ts", DataTypes.BIGINT()),
              DataTypes.FIELD("partition", DataTypes.STRING()),
              DataTypes.FIELD("id", DataTypes.INT()),
              DataTypes.FIELD("embedding", DataTypes.ARRAY(DataTypes.FLOAT())))
          .notNull();

  private static final DataType QUERY_DATA_TYPE =
      DataTypes.ROW(
              DataTypes.FIELD("uuid", DataTypes.STRING().notNull()),
              DataTypes.FIELD("ts", DataTypes.BIGINT()),
              DataTypes.FIELD("partition", DataTypes.STRING()),
              DataTypes.FIELD("query_id", DataTypes.INT()),
              DataTypes.FIELD("embedding", DataTypes.ARRAY(DataTypes.FLOAT())))
          .notNull();

  @TempDir File tempFile;

  @ParameterizedTest
  @ValueSource(strings = {"COPY_ON_WRITE", "MERGE_ON_READ"})
  void testVectorSearchSQL(String tableType) throws Exception {
    assumeTrue(vectorSearchApiAvailable(), "Flink 2.2 vector search API is not available");

    String path = tempFile.toURI().toString();
    org.apache.flink.configuration.Configuration conf =
        TestConfigurations.getDefaultConf(path, TABLE_DATA_TYPE);
    conf.set(FlinkOptions.TABLE_TYPE, tableType);
    if ("MERGE_ON_READ".equals(tableType)) {
      // Keep the update and delete in the log files so the search has to merge them.
      conf.set(FlinkOptions.COMPACTION_SCHEDULE_ENABLED, false);
      conf.set(FlinkOptions.COMPACTION_ASYNC_ENABLED, false);
    }
    TestData.writeData(
        Arrays.asList(
            row(RowKind.INSERT, "id1", 1L, 1, 0.0f, 1.0f),
            row(RowKind.INSERT, "id2", 1L, 2, 0.0f, 1.0f),
            row(RowKind.INSERT, "id3", 1L, 3, 0.9f, 0.1f)),
        conf);
    TestData.writeData(
        Arrays.asList(
            row(RowKind.UPDATE_BEFORE, "id2", 2L, 2, 0.0f, 1.0f),
            row(RowKind.UPDATE_AFTER, "id2", 3L, 2, 1.0f, 0.0f),
            row(RowKind.DELETE, "id3", 4L, 3, 0.9f, 0.1f)),
        conf);
    if ("MERGE_ON_READ".equals(tableType)) {
      assertTrue(
          hasLogFiles(new File(tempFile, "par1")),
          "expected MoR log files before compaction");
    }

    TableEnvironment tableEnv = TestTableEnvs.getBatchTableEnv();
    tableEnv.executeSql(
        String.format(
            "CREATE TABLE docs (\n"
                + "  uuid STRING,\n"
                + "  ts BIGINT,\n"
                + "  `partition` STRING,\n"
                + "  id INT,\n"
                + "  embedding ARRAY<FLOAT>,\n"
                + "  PRIMARY KEY (uuid) NOT ENFORCED\n"
                + ") WITH (\n"
                + "  'connector' = 'hudi',\n"
                + "  'path' = '%s',\n"
                + "  'table.type' = '%s',\n"
                + "  %s"
                + "  'read.streaming.enabled' = 'false'\n"
                + ")",
            path,
            tableType,
            "MERGE_ON_READ".equals(tableType)
                ? "'hoodie.datasource.merge.type' = 'skip_merge',\n"
                : ""));

    TableResult result =
        tableEnv.executeSql(
            "SELECT id, score\n"
                + "FROM TABLE(\n"
                + "  VECTOR_SEARCH(\n"
                + "    TABLE docs,\n"
                + "    DESCRIPTOR(embedding),\n"
                + "    ARRAY[CAST(1.0 AS FLOAT), CAST(0.0 AS FLOAT)],\n"
                + "    10\n"
                + "  )\n"
                + ")");

    List<Row> rows = CollectionUtil.iteratorToList(result.collect());
    assertEquals(2, rows.size());
    Set<Integer> ids = new HashSet<>();
    rows.forEach(row -> ids.add((Integer) row.getField(0)));
    assertEquals(new HashSet<>(Arrays.asList(1, 2)), ids);
    Row updated =
        rows.stream()
            .filter(row -> Integer.valueOf(2).equals(row.getField(0)))
            .findFirst()
            .orElseThrow(() -> new AssertionError("row 2 is missing"));
    Row remaining =
        rows.stream()
            .filter(row -> Integer.valueOf(1).equals(row.getField(0)))
            .findFirst()
            .orElseThrow(() -> new AssertionError("row 1 is missing"));
    assertTrue((double) updated.getField(1) > (double) remaining.getField(1));
    assertTrue((double) updated.getField(1) > 0.9d);
    assertTrue((double) remaining.getField(1) < 0.1d);

    // The uncast literal is DECIMAL; the query must still score the FLOAT column correctly.
    TableResult decimalQueryResult =
        tableEnv.executeSql(
            "SELECT id, score\n"
                + "FROM TABLE(\n"
                + "  VECTOR_SEARCH(\n"
                + "    TABLE docs,\n"
                + "    DESCRIPTOR(embedding),\n"
                + "    ARRAY[0.0, 1.0],\n"
                + "    10\n"
                + "  )\n"
                + ")");
    List<Row> decimalRows = CollectionUtil.iteratorToList(decimalQueryResult.collect());
    assertEquals(2, decimalRows.size());
    Row decimalMatch =
        decimalRows.stream()
            .filter(row -> Integer.valueOf(1).equals(row.getField(0)))
            .findFirst()
            .orElseThrow(() -> new AssertionError("row 1 is missing from the decimal query"));
    assertTrue((double) decimalMatch.getField(1) > 0.9d);

    // Reviewer regression: ARRAY[1.0, 2.0] is DECIMAL; its top match is id=1 with cos = 2/sqrt(5).
    TableResult reviewerQueryResult =
        tableEnv.executeSql(
            "SELECT id, score\n"
                + "FROM TABLE(\n"
                + "  VECTOR_SEARCH(\n"
                + "    TABLE docs,\n"
                + "    DESCRIPTOR(embedding),\n"
                + "    ARRAY[1.0, 2.0],\n"
                + "    1\n"
                + "  )\n"
                + ")");
    List<Row> reviewerRows = CollectionUtil.iteratorToList(reviewerQueryResult.collect());
    assertEquals(1, reviewerRows.size());
    assertEquals(1, reviewerRows.get(0).getField(0));
    assertEquals(0.8944271909999159d, (double) reviewerRows.get(0).getField(1), 1e-12);

    // The view projects (id, embedding); the search column index must use that layout, not the
    // full table layout where index 1 is ts.
    tableEnv.executeSql("CREATE VIEW docs_view AS SELECT id, embedding FROM docs");
    TableResult viewResult =
        tableEnv.executeSql(
            "SELECT id, score\n"
                + "FROM TABLE(\n"
                + "  VECTOR_SEARCH(\n"
                + "    TABLE docs_view,\n"
                + "    DESCRIPTOR(embedding),\n"
                + "    ARRAY[CAST(1.0 AS FLOAT), CAST(0.0 AS FLOAT)],\n"
                + "    10\n"
                + "  )\n"
                + ")");
    List<Row> viewRows = CollectionUtil.iteratorToList(viewResult.collect());
    assertEquals(2, viewRows.size());
    Row viewMatch =
        viewRows.stream()
            .filter(row -> Integer.valueOf(2).equals(row.getField(0)))
            .findFirst()
            .orElseThrow(() -> new AssertionError("row 2 is missing from the projected view"));
    assertTrue((double) viewMatch.getField(1) > 0.9d);
  }

  @ParameterizedTest
  @ValueSource(strings = {"COPY_ON_WRITE", "MERGE_ON_READ"})
  void testCorrelatedVectorSearchWithoutAlias(String tableType) throws Exception {
    assumeTrue(vectorSearchApiAvailable(), "Flink 2.2 vector search API is not available");

    String docsPath = tempFile.toURI().toString();
    org.apache.flink.configuration.Configuration docsConf =
        TestConfigurations.getDefaultConf(docsPath, TABLE_DATA_TYPE);
    docsConf.set(FlinkOptions.TABLE_TYPE, tableType);
    if ("MERGE_ON_READ".equals(tableType)) {
      docsConf.set(FlinkOptions.COMPACTION_SCHEDULE_ENABLED, false);
      docsConf.set(FlinkOptions.COMPACTION_ASYNC_ENABLED, false);
    }
    TestData.writeData(
        Arrays.asList(
            row(RowKind.INSERT, "id1", 1L, 1, 0.0f, 1.0f),
            row(RowKind.INSERT, "id2", 1L, 2, 0.0f, 1.0f),
            row(RowKind.INSERT, "id3", 1L, 3, 0.9f, 0.1f)),
        docsConf);
    TestData.writeData(
        Arrays.asList(
            row(RowKind.UPDATE_BEFORE, "id2", 2L, 2, 0.0f, 1.0f),
            row(RowKind.UPDATE_AFTER, "id2", 3L, 2, 1.0f, 0.0f),
            row(RowKind.DELETE, "id3", 4L, 3, 0.9f, 0.1f)),
        docsConf);

    String queriesPath = new File(tempFile, "queries").toURI().toString();
    org.apache.flink.configuration.Configuration queriesConf =
        TestConfigurations.getDefaultConf(queriesPath, QUERY_DATA_TYPE);
    queriesConf.set(FlinkOptions.TABLE_TYPE, tableType);
    if ("MERGE_ON_READ".equals(tableType)) {
      queriesConf.set(FlinkOptions.COMPACTION_SCHEDULE_ENABLED, false);
      queriesConf.set(FlinkOptions.COMPACTION_ASYNC_ENABLED, false);
    }
    TestData.writeData(
        Arrays.asList(
            queryRow("q1", 1L, 1, 1.0f, 0.0f),
            queryRow("q2", 1L, 2, 0.0f, 1.0f)),
        queriesConf);

    TableEnvironment tableEnv = TestTableEnvs.getBatchTableEnv();
    tableEnv.executeSql(
        String.format(
            "CREATE TABLE docs (\n"
                + "  uuid STRING,\n"
                + "  ts BIGINT,\n"
                + "  `partition` STRING,\n"
                + "  id INT,\n"
                + "  embedding ARRAY<FLOAT>,\n"
                + "  PRIMARY KEY (uuid) NOT ENFORCED\n"
                + ") WITH (\n"
                + "  'connector' = 'hudi',\n"
                + "  'path' = '%s',\n"
                + "  'table.type' = '%s',\n"
                + "  'read.streaming.enabled' = 'false'\n"
                + ")",
            docsPath, tableType));
    tableEnv.executeSql(
        String.format(
            "CREATE TABLE queries (\n"
                + "  uuid STRING,\n"
                + "  ts BIGINT,\n"
                + "  `partition` STRING,\n"
                + "  query_id INT,\n"
                + "  embedding ARRAY<FLOAT>,\n"
                + "  PRIMARY KEY (uuid) NOT ENFORCED\n"
                + ") WITH (\n"
                + "  'connector' = 'hudi',\n"
                + "  'path' = '%s',\n"
                + "  'table.type' = '%s',\n"
                + "  'read.streaming.enabled' = 'false'\n"
                + ")",
            queriesPath, tableType));

    // Do not add an alias after LATERAL TABLE(): Flink 2.2.1 decorrelates the call and
    // fails with CannotPlanException when the alias is present.
    TableResult result =
        tableEnv.executeSql(
            "SELECT q.query_id, id, score\n"
                + "FROM queries AS q,\n"
                + "LATERAL TABLE(\n"
                + "  VECTOR_SEARCH(TABLE docs, DESCRIPTOR(embedding), q.embedding, 10)\n"
                + ")");

    List<Row> rows = CollectionUtil.iteratorToList(result.collect());
    assertEquals(4, rows.size());
    for (int queryId = 1; queryId <= 2; queryId++) {
      final int id = queryId;
      List<Row> hits =
          rows.stream()
              .filter(row -> Integer.valueOf(id).equals(row.getField(0)))
              .sorted(
                  (left, right) ->
                      Double.compare(
                          (double) right.getField(2), (double) left.getField(2)))
              .collect(Collectors.toList());
      assertEquals(2, hits.size());
      assertEquals(queryId == 1 ? 2 : 1, hits.get(0).getField(1));
      assertTrue((double) hits.get(0).getField(2) > 0.9d);
      assertTrue((double) hits.get(1).getField(2) < 0.1d);
      assertTrue(hits.stream().noneMatch(hit -> Integer.valueOf(3).equals(hit.getField(1))));
    }
  }

  private static boolean vectorSearchApiAvailable() {
    try {
      Class.forName("org.apache.flink.table.connector.source.VectorSearchTableSource");
      return true;
    } catch (ClassNotFoundException e) {
      return false;
    }
  }

  private static boolean hasLogFiles(File partitionDir) throws IOException {
    if (!partitionDir.isDirectory()) {
      return false;
    }
    try (Stream<Path> paths = Files.walk(partitionDir.toPath())) {
      return paths.anyMatch(path -> path.getFileName().toString().contains(".log."));
    }
  }

  private static RowData row(RowKind kind, String uuid, long ts, int id, float... embedding) {
    GenericRowData row =
        GenericRowData.of(
            StringData.fromString(uuid),
            ts,
            StringData.fromString("par1"),
            id,
            new GenericArrayData(embedding));
    row.setRowKind(kind);
    return row;
  }

  private static RowData queryRow(String uuid, long ts, int queryId, float... embedding) {
    return GenericRowData.of(
        StringData.fromString(uuid),
        ts,
        StringData.fromString("par1"),
        queryId,
        new GenericArrayData(embedding));
  }
}
