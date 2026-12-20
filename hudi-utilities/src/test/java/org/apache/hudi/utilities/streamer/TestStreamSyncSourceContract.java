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
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.HoodieTableVersion;
import org.apache.hudi.common.table.checkpoint.Checkpoint;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.common.util.collection.Triple;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.hadoop.fs.HadoopFSUtils;
import org.apache.hudi.keygen.constant.KeyGeneratorOptions;
import org.apache.hudi.utilities.sources.RowSource;
import org.apache.hudi.utilities.sources.SourceContract;
import org.apache.hudi.utilities.sources.WithSourceContract;
import org.apache.hudi.utilities.testutils.UtilitiesTestBase;
import org.apache.hudi.utilities.transform.Transformer;

import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** The streamer applies a source's declared contract at start, before the source is built, with a test source and a test contract. */
@Tag("functional")
class TestStreamSyncSourceContract extends UtilitiesTestBase {

  private static final String TABLE_KEY = "hoodie.test.contract.table.key";
  private static final String PREPARED_KEY = "hoodie.test.contract.prepared";
  /** The calls of {@link RecordingContract} and the construction of the source, in order. */
  private static final List<String> EVENTS = Collections.synchronizedList(new ArrayList<>());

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

  @BeforeEach
  void reset() {
    EVENTS.clear();
    RecordingSource.PROPS.set(null);
    RecordingContract.REFUSE_JOB.set(false);
    RecordingContract.REFUSE_TABLE.set(false);
    RecordingContract.CHECKED_TABLE.set(null);
    RecordingContract.CHECKED_CHAIN.set(null);
    RecordingContract.CHECKED_PROPS.set(null);
  }

  private HoodieStreamer.Config config(Class<?> sourceClass) {
    HoodieStreamer.Config cfg = new HoodieStreamer.Config();
    cfg.targetBasePath = tempDir.resolve("table").toUri().toString();
    cfg.targetTableName = "contract_source";
    cfg.tableType = HoodieTableType.COPY_ON_WRITE.name();
    cfg.sourceClassName = sourceClass.getName();
    cfg.transformerClassNames = Collections.singletonList(ConfiguredTransformer.class.getName());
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

  private StreamSync streamSync(HoodieStreamer.Config cfg, TypedProperties props) throws Exception {
    return new StreamSync(cfg, sparkSession, props, new HoodieSparkEngineContext(jsc), fs, jsc.hadoopConfiguration(),
        client -> true, new DefaultStreamContext(null, Option.empty()));
  }

  private HoodieTableConfig tableConfig(HoodieStreamer.Config cfg) {
    return HoodieTableMetaClient.builder()
        .setConf(HadoopFSUtils.getStorageConfWithCopy(jsc.hadoopConfiguration())).setBasePath(cfg.targetBasePath).build().getTableConfig();
  }

  @Test
  void syncPreparesAndChecksTheJobBeforeItBuildsTheSource() throws Exception {
    HoodieStreamer.Config cfg = config(ContractSource.class);
    TypedProperties props = props();
    try (StreamSync ignored = streamSync(cfg, props)) {
      assertEquals(Arrays.asList("prepareJobProperties", "validateTargetTable", "validatePreparedJob", "source", "requiredTransformer"),
          EVENTS, "the transformer is built from the contract's chain, after the source");
      assertEquals("true", RecordingSource.PROPS.get().getString(PREPARED_KEY), "the source reads the prepared properties");
      assertFalse(props.containsKey(PREPARED_KEY), "the caller's properties are not changed");
      assertEquals("contract_source", RecordingContract.CHECKED_TABLE.get().getTableName(),
          "validateTargetTable sees the table's config");
      assertEquals(Arrays.asList(ConfiguredTransformer.class.getName(), RequiredTransformer.class.getName()),
          RecordingContract.CHECKED_CHAIN.get(), "validatePreparedJob sees the chain the contract returns");
      assertEquals("true", RecordingContract.CHECKED_PROPS.get().getString(PREPARED_KEY),
          "validatePreparedJob sees the prepared properties");
      assertEquals(cfg.targetBasePath, RecordingContract.CHECKED_PROPS.get().getString(HoodieWriteConfig.BASE_PATH.key()));
      assertEquals("from-contract", tableConfig(cfg).getString(TABLE_KEY), "the new table carries the contract's properties");
    }
  }

  @Test
  void refusedJobNeverBuildsItsSource() {
    HoodieStreamer.Config cfg = config(ContractSource.class);
    RecordingContract.REFUSE_JOB.set(true);
    IllegalArgumentException refused = assertThrows(IllegalArgumentException.class, () -> streamSync(cfg, props()));
    assertEquals("refused by the test contract", refused.getMessage());
    assertEquals(Arrays.asList("prepareJobProperties", "validateTargetTable", "validatePreparedJob"), EVENTS,
        "neither the source nor the transformer is built");
  }

  /**
   * The service prepares the job before it reads its properties and checks an existing table before the stock validation; its
   * sync applies the contract again to the prepared properties.
   */
  @Test
  void servicePreparesTheJobAndChecksAnExistingTableFirst() throws Exception {
    HoodieStreamer.Config cfg = config(ContractSource.class);
    HoodieStreamer.StreamSyncService onNewTable = new HoodieStreamer.StreamSyncService(cfg, new HoodieSparkEngineContext(jsc), fs,
        jsc.hadoopConfiguration(), Option.of(props()));
    try {
      assertEquals(Arrays.asList("prepareJobProperties", "prepareJobProperties", "validateTargetTable", "validatePreparedJob", "source",
          "requiredTransformer"), EVENTS);
      assertEquals("true", onNewTable.getProps().getString(PREPARED_KEY), "the service keeps the prepared properties");
      assertEquals("true", RecordingSource.PROPS.get().getString(PREPARED_KEY), "the source reads the prepared properties");
      assertEquals("from-contract", tableConfig(cfg).getString(TABLE_KEY));
    } finally {
      onNewTable.close();
    }

    EVENTS.clear();
    HoodieStreamer.StreamSyncService onExistingTable = new HoodieStreamer.StreamSyncService(cfg, new HoodieSparkEngineContext(jsc), fs,
        jsc.hadoopConfiguration(), Option.of(props()));
    try {
      assertEquals(Arrays.asList("prepareJobProperties", "validateTargetTable", "prepareJobProperties", "validateTargetTable",
          "validatePreparedJob", "source", "requiredTransformer"), EVENTS);
    } finally {
      onExistingTable.close();
    }

    // a table that both the contract and the stock validation refuse: the contract's refusal is the one reported
    RecordingContract.REFUSE_TABLE.set(true);
    TypedProperties otherRecordKey = props();
    otherRecordKey.setProperty(KeyGeneratorOptions.RECORDKEY_FIELD_NAME.key(), "other_id");
    IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
        () -> new HoodieStreamer.StreamSyncService(cfg, new HoodieSparkEngineContext(jsc), fs, jsc.hadoopConfiguration(),
            Option.of(otherRecordKey)));
    assertEquals("table refused by the test contract", refused.getMessage());
  }

  @Test
  void sourceWithoutAContractRunsTheJobAsConfigured() throws Exception {
    HoodieStreamer.Config cfg = config(RecordingSource.class);
    TypedProperties props = props();
    try (StreamSync ignored = streamSync(cfg, props)) {
      assertEquals(Collections.singletonList("source"), EVENTS, "no contract is applied");
      assertSame(props, RecordingSource.PROPS.get(), "the source is built with the caller's properties");
      assertNull(tableConfig(cfg).getString(TABLE_KEY));
    }
  }

  /**
   * A test contract that marks the properties it prepares, records its calls, and requires one transformer after the
   * configured ones. The streamer builds it from {@link ContractSource}'s declaration, so what it records is static.
   */
  public static final class RecordingContract implements SourceContract {
    static final AtomicBoolean REFUSE_JOB = new AtomicBoolean();
    static final AtomicBoolean REFUSE_TABLE = new AtomicBoolean();
    static final AtomicReference<HoodieTableConfig> CHECKED_TABLE = new AtomicReference<>();
    static final AtomicReference<List<String>> CHECKED_CHAIN = new AtomicReference<>();
    static final AtomicReference<TypedProperties> CHECKED_PROPS = new AtomicReference<>();

    @Override
    public TypedProperties prepareJobProperties(TypedProperties props) {
      EVENTS.add("prepareJobProperties");
      if (props.containsKey(PREPARED_KEY)) {
        return props;
      }
      TypedProperties prepared = TypedProperties.copy(props);
      prepared.setProperty(PREPARED_KEY, "true");
      return prepared;
    }

    @Override
    public Properties getAdditionalTableProperties() {
      Properties properties = new Properties();
      properties.setProperty(TABLE_KEY, "from-contract");
      return properties;
    }

    @Override
    public List<String> resolveTransformerChain(List<String> configured) {
      List<String> chain = new ArrayList<>(configured);
      chain.add(RequiredTransformer.class.getName());
      return chain;
    }

    @Override
    public void validateTargetTable(String basePath, HoodieTableConfig tableConfig) {
      EVENTS.add("validateTargetTable");
      CHECKED_TABLE.set(tableConfig);
      if (REFUSE_TABLE.get()) {
        throw new IllegalArgumentException("table refused by the test contract");
      }
    }

    @Override
    public void validatePreparedJob(JavaSparkContext jsc, SparkSession spark, List<String> chain, TypedProperties props,
                                    Option<HoodieSchema> targetSchema, Option<StructType> tableSchema) {
      EVENTS.add("validatePreparedJob");
      CHECKED_CHAIN.set(chain);
      CHECKED_PROPS.set(props);
      if (REFUSE_JOB.get()) {
        throw new IllegalArgumentException("refused by the test contract");
      }
    }
  }

  /** A transformer the job configures. */
  public static class ConfiguredTransformer implements Transformer {
    @Override
    public Dataset<Row> apply(JavaSparkContext jsc, SparkSession sparkSession, Dataset<Row> rowDataset, TypedProperties properties) {
      return rowDataset;
    }
  }

  /** A transformer the test contract requires; it records that it was built. */
  public static class RequiredTransformer extends ConfiguredTransformer {
    public RequiredTransformer() {
      EVENTS.add("requiredTransformer");
    }
  }

  /** A row source without a contract that records the properties it is built with. */
  public static class RecordingSource extends RowSource {
    static final AtomicReference<TypedProperties> PROPS = new AtomicReference<>();

    public RecordingSource(TypedProperties props, JavaSparkContext sparkContext, SparkSession sparkSession,
                           StreamContext streamContext) {
      super(props, sparkContext, sparkSession, streamContext);
      EVENTS.add("source");
      PROPS.set(props);
    }

    @Override
    protected Pair<Option<Dataset<Row>>, Checkpoint> fetchNextBatch(Option<Checkpoint> lastCheckpoint, long sourceLimit) {
      return Pair.of(Option.empty(), null);
    }
  }

  /** The same source, declaring {@link RecordingContract}. */
  @WithSourceContract(RecordingContract.class)
  public static class ContractSource extends RecordingSource {
    public ContractSource(TypedProperties props, JavaSparkContext sparkContext, SparkSession sparkSession,
                          StreamContext streamContext) {
      super(props, sparkContext, sparkSession, streamContext);
    }
  }
}
