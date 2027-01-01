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

package org.apache.hudi.utilities.streamer;

import org.apache.hudi.client.common.HoodieSparkEngineContext;
import org.apache.hudi.common.config.RecordMergeMode;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.HoodieTableVersion;
import org.apache.hudi.common.table.checkpoint.Checkpoint;
import org.apache.hudi.common.testutils.HoodieTestTable;
import org.apache.hudi.common.util.HoodieStorageUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.common.util.collection.Triple;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.exception.HoodiePropertiesNotFoundException;
import org.apache.hudi.hadoop.fs.HadoopFSUtils;
import org.apache.hudi.keygen.constant.KeyGeneratorOptions;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.utilities.sources.RowSource;
import org.apache.hudi.utilities.testutils.UtilitiesTestBase;

import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.FileNotFoundException;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The streamer re-initializes a table whose hoodie.properties is missing, unless the table already has instants. */
@Tag("functional")
class TestStreamSyncMissingHoodieProperties extends UtilitiesTestBase {

  @TempDir
  Path tempDir;

  @BeforeAll
  static void initClass() throws Exception {
    UtilitiesTestBase.initTestServices();
  }

  @AfterAll
  static void cleanupClass() {
    UtilitiesTestBase.cleanUpUtilitiesTestServices();
  }

  private HoodieStreamer.Config config() {
    HoodieStreamer.Config cfg = new HoodieStreamer.Config();
    cfg.targetBasePath = tempDir.resolve("table").toUri().toString();
    cfg.targetTableName = "missing_props";
    cfg.tableType = HoodieTableType.COPY_ON_WRITE.name();
    cfg.sourceClassName = EmptySource.class.getName();
    Triple<RecordMergeMode, String, String> merging = HoodieTableConfig.inferMergingConfigsForWrites(
        null, cfg.payloadClassName, cfg.recordMergeStrategyId, null, HoodieTableVersion.current());
    cfg.recordMergeMode = merging.getLeft();
    cfg.payloadClassName = merging.getMiddle();
    cfg.recordMergeStrategyId = merging.getRight();
    return cfg;
  }

  private static TypedProperties props() {
    TypedProperties props = new TypedProperties();
    props.setProperty("hoodie.datasource.write.keygenerator.class", "org.apache.hudi.keygen.NonpartitionedKeyGenerator");
    props.setProperty(KeyGeneratorOptions.RECORDKEY_FIELD_NAME.key(), "id");
    return props;
  }

  private StreamSync streamSync(HoodieStreamer.Config cfg) throws Exception {
    return new StreamSync(cfg, sparkSession, props(), new HoodieSparkEngineContext(jsc), fs, jsc.hadoopConfiguration(),
        client -> true, new DefaultStreamContext(null, Option.empty()));
  }

  private HoodieTableMetaClient metaClient(HoodieStreamer.Config cfg) {
    return HoodieTableMetaClient.builder()
        .setConf(HadoopFSUtils.getStorageConfWithCopy(jsc.hadoopConfiguration())).setBasePath(cfg.targetBasePath).build();
  }

  private HoodieStorage storage(HoodieStreamer.Config cfg) {
    return HoodieStorageUtils.getStorage(new StoragePath(cfg.targetBasePath), HadoopFSUtils.getStorageConf(jsc.hadoopConfiguration()));
  }

  private static StoragePath propertiesPath(HoodieStreamer.Config cfg) {
    return new StoragePath(new StoragePath(cfg.targetBasePath, HoodieTableMetaClient.METAFOLDER_NAME), HoodieTableConfig.HOODIE_PROPERTIES_FILE);
  }

  @Test
  void syncReinitializesATableWithoutInstants() throws Exception {
    HoodieStreamer.Config cfg = config();
    streamSync(cfg).close();
    HoodieStorage storage = storage(cfg);
    storage.deleteFile(propertiesPath(cfg));
    assertThrows(HoodiePropertiesNotFoundException.class, () -> metaClient(cfg));

    streamSync(cfg).close();
    assertTrue(storage.exists(propertiesPath(cfg)), "hoodie.properties is written again");
    assertEquals("missing_props", metaClient(cfg).getTableConfig().getTableName());
  }

  @Test
  void syncRefusesToReinitializeATableWithInstants() throws Exception {
    HoodieStreamer.Config cfg = config();
    streamSync(cfg).close();
    HoodieTestTable.of(metaClient(cfg)).addCommit("001");
    HoodieStorage storage = storage(cfg);
    storage.deleteFile(propertiesPath(cfg));

    HoodieIOException refused = assertThrows(HoodieIOException.class, () -> streamSync(cfg));
    assertTrue(refused.getMessage().startsWith("hoodie.properties is missing"), refused.getMessage());
    assertInstanceOf(FileNotFoundException.class, refused.getCause(), "the failed read is kept as the cause");
    assertFalse(storage.exists(propertiesPath(cfg)), "the recreated hoodie.properties is removed again");
  }

  @Test
  void serviceStartsOnATableWithoutInstantsAndMissingProperties() throws Exception {
    HoodieStreamer.Config cfg = config();
    streamSync(cfg).close();
    HoodieStorage storage = storage(cfg);
    storage.deleteFile(propertiesPath(cfg));

    HoodieStreamer.StreamSyncService service = new HoodieStreamer.StreamSyncService(cfg, new HoodieSparkEngineContext(jsc), fs,
        jsc.hadoopConfiguration(), Option.of(props()));
    try {
      assertTrue(storage.exists(propertiesPath(cfg)), "the service's sync writes hoodie.properties again");
      assertEquals(HoodieTableType.COPY_ON_WRITE, metaClient(cfg).getTableType());
    } finally {
      service.close();
    }
  }

  /** A source that never returns data. */
  public static class EmptySource extends RowSource {
    public EmptySource(TypedProperties props, JavaSparkContext sparkContext, SparkSession sparkSession, StreamContext streamContext) {
      super(props, sparkContext, sparkSession, streamContext);
    }

    @Override
    protected Pair<Option<Dataset<Row>>, Checkpoint> fetchNextBatch(Option<Checkpoint> lastCheckpoint, long sourceLimit) {
      return Pair.of(Option.empty(), null);
    }
  }
}
