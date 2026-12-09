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

import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.configuration.ExecutionOptions;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.data.GenericArrayData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.types.DataType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.File;
import java.util.Collections;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/** Verifies that unsupported vector search read modes fail with explicit errors. */
@ExtendWith(FlinkMiniCluster.class)
class ITTestHoodieVectorSearchValidation {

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

  private String path;
  private String queriesPath;

  @BeforeEach
  void setUp() throws Exception {
    assumeTrue(vectorSearchApiAvailable(), "Flink 2.2 vector search API is not available");
    path = tempFile.toURI().toString();
    org.apache.flink.configuration.Configuration conf =
        TestConfigurations.getDefaultConf(path, TABLE_DATA_TYPE);
    conf.set(FlinkOptions.TABLE_TYPE, "COPY_ON_WRITE");
    TestData.writeData(
        Collections.singletonList(
            GenericRowData.of(
                StringData.fromString("id1"),
                1L,
                StringData.fromString("par1"),
                1,
                new GenericArrayData(new float[] {1.0f, 0.0f}))),
        conf);

    queriesPath = new File(tempFile, "queries").toURI().toString();
    org.apache.flink.configuration.Configuration queryConf =
        TestConfigurations.getDefaultConf(queriesPath, QUERY_DATA_TYPE);
    queryConf.set(FlinkOptions.TABLE_TYPE, "COPY_ON_WRITE");
    TestData.writeData(
        Collections.singletonList(
            GenericRowData.of(
                StringData.fromString("q1"),
                1L,
                StringData.fromString("par1"),
                1,
                new GenericArrayData(new float[] {1.0f, 0.0f}))),
        queryConf);
  }

  static Stream<Arguments> unsupportedModes() {
    return Stream.of(
        Arguments.of("read_optimized", false, "query.type=snapshot"),
        Arguments.of("incremental", false, "query.type=snapshot"));
  }

  @ParameterizedTest
  @MethodSource("unsupportedModes")
  void testUnsupportedReadModeIsRejected(
      String queryType, boolean streaming, String expectedMessage) {
    TableEnvironment tableEnv = TestTableEnvs.getBatchTableEnv();
    StringBuilder options =
        new StringBuilder(
            "  'connector' = 'hudi',\n"
                + "  'path' = '"
                + path
                + "',\n"
                + "  'table.type' = 'COPY_ON_WRITE',\n"
                + "  'read.streaming.enabled' = '"
                + streaming
                + "'");
    if (queryType != null) {
      options
          .append(",\n  'hoodie.datasource.query.type' = '")
          .append(queryType)
          .append("'");
    }
    tableEnv.executeSql(
        "CREATE TABLE docs (\n"
            + "  uuid STRING,\n"
            + "  ts BIGINT,\n"
            + "  `partition` STRING,\n"
            + "  id INT,\n"
            + "  embedding ARRAY<FLOAT>,\n"
            + "  PRIMARY KEY (uuid) NOT ENFORCED\n"
            + ") WITH (\n"
            + options
            + "\n)");

    RuntimeException exception =
        assertThrows(
            RuntimeException.class,
            () ->
                tableEnv.explainSql(
                    "SELECT id, score FROM TABLE(\n"
                        + "  VECTOR_SEARCH(\n"
                        + "    TABLE docs,\n"
                        + "    DESCRIPTOR(embedding),\n"
                        + "    ARRAY[CAST(1.0 AS FLOAT), CAST(0.0 AS FLOAT)],\n"
                        + "    2\n"
                        + "  )\n"
                        + ")"));
    String message = exception.getMessage() == null ? exception.toString() : exception.getMessage();
    assertTrue(message.contains(expectedMessage), message);
  }

  @Test
  void testStreamingReadIsRejected() {
    TableEnvironment tableEnv =
        StreamTableEnvironment.create(
            StreamExecutionEnvironment.getExecutionEnvironment(),
            EnvironmentSettings.newInstance().inStreamingMode().build());
    tableEnv.executeSql(
        "CREATE TABLE docs (\n"
            + "  uuid STRING,\n"
            + "  ts BIGINT,\n"
            + "  `partition` STRING,\n"
            + "  id INT,\n"
            + "  embedding ARRAY<FLOAT>,\n"
            + "  PRIMARY KEY (uuid) NOT ENFORCED\n"
            + ") WITH (\n"
            + "  'connector' = 'hudi',\n"
            + "  'path' = '"
            + path
            + "',\n"
            + "  'table.type' = 'COPY_ON_WRITE',\n"
            + "  'read.streaming.enabled' = 'true'\n"
            + ")");

    RuntimeException exception =
        assertThrows(
            RuntimeException.class,
            () ->
                tableEnv.explainSql(
                    "SELECT id, score FROM TABLE(\n"
                        + "  VECTOR_SEARCH(\n"
                        + "    TABLE docs,\n"
                        + "    DESCRIPTOR(embedding),\n"
                        + "    ARRAY[CAST(1.0 AS FLOAT), CAST(0.0 AS FLOAT)],\n"
                        + "    2\n"
                        + "  )\n"
                        + ")"));
    String message = exception.getMessage() == null ? exception.toString() : exception.getMessage();
    assertTrue(message.contains("read.streaming.enabled=true"), message);
  }

  @Test
  void testStreamingJobWithBoundedDocsIsRejected() {
    TableEnvironment tableEnv =
        StreamTableEnvironment.create(
            StreamExecutionEnvironment.getExecutionEnvironment(),
            EnvironmentSettings.newInstance().inStreamingMode().build());
    tableEnv.getConfig().set(ExecutionOptions.RUNTIME_MODE, RuntimeExecutionMode.STREAMING);
    tableEnv.executeSql(
        "CREATE TABLE docs (\n"
            + "  uuid STRING,\n"
            + "  ts BIGINT,\n"
            + "  `partition` STRING,\n"
            + "  id INT,\n"
            + "  embedding ARRAY<FLOAT>,\n"
            + "  PRIMARY KEY (uuid) NOT ENFORCED\n"
            + ") WITH (\n"
            + "  'connector' = 'hudi',\n"
            + "  'path' = '"
            + path
            + "',\n"
            + "  'table.type' = 'COPY_ON_WRITE',\n"
            + "  'read.streaming.enabled' = 'false'\n"
            + ")");
    tableEnv.executeSql(
        "CREATE TABLE queries (\n"
            + "  uuid STRING,\n"
            + "  ts BIGINT,\n"
            + "  `partition` STRING,\n"
            + "  query_id INT,\n"
            + "  embedding ARRAY<FLOAT>,\n"
            + "  PRIMARY KEY (uuid) NOT ENFORCED\n"
            + ") WITH (\n"
            + "  'connector' = 'hudi',\n"
            + "  'path' = '"
            + queriesPath
            + "',\n"
            + "  'table.type' = 'COPY_ON_WRITE',\n"
            + "  'read.streaming.enabled' = 'true'\n"
            + ")");

    RuntimeException exception =
        assertThrows(
            RuntimeException.class,
            () ->
                tableEnv
                    .executeSql(
                        "SELECT q.query_id, id, score\n"
                            + "FROM queries AS q,\n"
                            + "LATERAL TABLE(\n"
                            + "  VECTOR_SEARCH(TABLE docs, DESCRIPTOR(embedding), q.embedding, 2)\n"
                            + ")")
                    .collect()
                    .next());
    String message = exception.getMessage() == null ? exception.toString() : exception.getMessage();
    assertTrue(message.contains("batch execution only"), message);
  }

  private static boolean vectorSearchApiAvailable() {
    try {
      Class.forName("org.apache.flink.table.connector.source.VectorSearchTableSource");
      return true;
    } catch (ClassNotFoundException e) {
      return false;
    }
  }
}
