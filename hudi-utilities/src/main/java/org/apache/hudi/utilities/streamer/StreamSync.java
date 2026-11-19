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

import org.apache.hudi.DataSourceUtils;
import org.apache.hudi.DataSourceWriteOptions;
import org.apache.hudi.HoodieConversionUtils;
import org.apache.hudi.HoodieSchemaConversionUtils;
import org.apache.hudi.HoodieSchemaUtils;
import org.apache.hudi.HoodieSparkSqlWriter;
import org.apache.hudi.HoodieSparkUtils;
import org.apache.hudi.client.HoodieWriteResult;
import org.apache.hudi.client.SparkRDDWriteClient;
import org.apache.hudi.client.WriteStatus;
import org.apache.hudi.client.common.HoodieSparkEngineContext;
import org.apache.hudi.client.embedded.EmbeddedTimelineServerHelper;
import org.apache.hudi.client.embedded.EmbeddedTimelineService;
import org.apache.hudi.client.transaction.ConcurrentOperation;
import org.apache.hudi.commit.BaseDatasetBulkInsertCommitActionExecutor;
import org.apache.hudi.commit.HoodieStreamerDatasetBulkInsertCommitActionExecutor;
import org.apache.hudi.common.config.HoodieConfig;
import org.apache.hudi.common.config.HoodieStorageConfig;
import org.apache.hudi.common.config.HoodieTimeGeneratorConfig;
import org.apache.hudi.common.config.RecordMergeMode;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.config.metrics.HoodieMetricsConfig;
import org.apache.hudi.common.model.DefaultHoodieRecordPayload;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.HoodieKey;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieRecord.HoodieRecordType;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.common.model.debezium.DebeziumConstants;
import org.apache.hudi.common.model.debezium.MySqlDebeziumAvroPayload;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaCompatibility;
import org.apache.hudi.common.schema.HoodieSchemaType;
import org.apache.hudi.common.schema.internal.InternalSchema;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.HoodieTableVersion;
import org.apache.hudi.common.table.TableSchemaResolver;
import org.apache.hudi.common.table.checkpoint.Checkpoint;
import org.apache.hudi.common.table.checkpoint.StreamerCheckpointV2;
import org.apache.hudi.common.table.log.block.HoodieLogBlock;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.util.CommitUtils;
import org.apache.hudi.common.util.ConfigUtils;
import org.apache.hudi.common.util.HoodieStorageUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.ReflectionUtils;
import org.apache.hudi.common.util.StringUtils;
import org.apache.hudi.common.util.ValidationUtils;
import org.apache.hudi.common.util.VisibleForTesting;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.common.util.collection.Triple;
import org.apache.hudi.config.HoodieClusteringConfig;
import org.apache.hudi.config.HoodieCompactionConfig;
import org.apache.hudi.config.HoodieErrorTableConfig;
import org.apache.hudi.config.HoodieIndexConfig;
import org.apache.hudi.config.HoodiePayloadConfig;
import org.apache.hudi.config.HoodiePreCommitValidatorConfig;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.exception.HoodieMetaSyncException;
import org.apache.hudi.exception.HoodieValidationException;
import org.apache.hudi.hadoop.fs.HadoopFSUtils;
import org.apache.hudi.hive.HiveSyncConfig;
import org.apache.hudi.hive.HiveSyncTool;
import org.apache.hudi.keygen.KeyGenUtils;
import org.apache.hudi.keygen.constant.ComplexKeyGenEncoding;
import org.apache.hudi.keygen.factory.HoodieSparkKeyGeneratorFactory;
import org.apache.hudi.metrics.HoodieMetrics;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StorageConfiguration;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.sync.common.HoodieSyncConfig;
import org.apache.hudi.sync.common.util.SyncUtilHelpers;
import org.apache.hudi.table.action.HoodieWriteMetadata;
import org.apache.hudi.util.JavaScalaConverters;
import org.apache.hudi.util.SparkKeyGenUtils;
import org.apache.hudi.utilities.UtilHelpers;
import org.apache.hudi.utilities.callback.kafka.HoodieWriteCommitKafkaCallback;
import org.apache.hudi.utilities.callback.kafka.HoodieWriteCommitKafkaCallbackConfig;
import org.apache.hudi.utilities.callback.pulsar.HoodieWriteCommitPulsarCallback;
import org.apache.hudi.utilities.callback.pulsar.HoodieWriteCommitPulsarCallbackConfig;
import org.apache.hudi.utilities.exception.HoodiePreCommitRefusalException;
import org.apache.hudi.utilities.exception.HoodieSchemaFetchException;
import org.apache.hudi.utilities.exception.HoodieSourceTimeoutException;
import org.apache.hudi.utilities.exception.HoodieStreamerException;
import org.apache.hudi.utilities.exception.HoodieStreamerWriteException;
import org.apache.hudi.utilities.ingestion.HoodieIngestionMetrics;
import org.apache.hudi.utilities.schema.DelegatingSchemaProvider;
import org.apache.hudi.utilities.schema.LazyCastingIterator;
import org.apache.hudi.utilities.schema.SchemaProvider;
import org.apache.hudi.utilities.schema.SchemaSet;
import org.apache.hudi.utilities.schema.SimpleSchemaProvider;
import org.apache.hudi.utilities.sources.InputBatch;
import org.apache.hudi.utilities.sources.Source;
import org.apache.hudi.utilities.sources.SourceContract;
import org.apache.hudi.utilities.sources.SourceContracts;
import org.apache.hudi.utilities.streamer.validator.SparkStreamerValidatorUtils;
import org.apache.hudi.utilities.transform.InstantAwareTransformer;
import org.apache.hudi.utilities.transform.Transformer;

import com.codahale.metrics.Timer;
import lombok.Getter;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;
import org.apache.avro.generic.GenericRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.rdd.RDD;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.storage.StorageLevel;

import java.io.Closeable;
import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import scala.Tuple2;

import static org.apache.hudi.DataSourceUtils.createUserDefinedBulkInsertPartitioner;
import static org.apache.hudi.common.schema.HoodieSchemaUtils.getRecordQualifiedName;
import static org.apache.hudi.common.table.HoodieTableConfig.HIVE_STYLE_PARTITIONING_ENABLE;
import static org.apache.hudi.common.table.HoodieTableConfig.TIMELINE_HISTORY_PATH;
import static org.apache.hudi.common.table.HoodieTableConfig.URL_ENCODE_PARTITIONING;
import static org.apache.hudi.common.table.checkpoint.CheckpointUtils.createCheckpoint;
import static org.apache.hudi.common.util.ConfigUtils.getBooleanWithAltKeys;
import static org.apache.hudi.config.HoodieClusteringConfig.ASYNC_CLUSTERING_ENABLE;
import static org.apache.hudi.config.HoodieClusteringConfig.INLINE_CLUSTERING;
import static org.apache.hudi.config.HoodieCompactionConfig.INLINE_COMPACT;
import static org.apache.hudi.config.HoodieErrorTableConfig.ENABLE_ERROR_TABLE_WRITE_UNIFICATION;
import static org.apache.hudi.config.HoodieErrorTableConfig.ERROR_TABLE_ENABLED;
import static org.apache.hudi.config.HoodieWriteConfig.COMBINE_BEFORE_INSERT;
import static org.apache.hudi.config.HoodieWriteConfig.COMBINE_BEFORE_UPSERT;
import static org.apache.hudi.config.HoodieWriteConfig.WRITE_TABLE_VERSION;
import static org.apache.hudi.hive.HiveSyncConfigHolder.HIVE_SYNC_BUCKET_SYNC;
import static org.apache.hudi.hive.HiveSyncConfigHolder.HIVE_SYNC_BUCKET_SYNC_SPEC;
import static org.apache.hudi.keygen.factory.HoodieSparkKeyGeneratorFactory.getKeyGeneratorClassName;
import static org.apache.hudi.sync.common.util.SyncUtilHelpers.getHoodieMetaSyncException;
import static org.apache.hudi.utilities.UtilHelpers.buildProperties;
import static org.apache.hudi.utilities.UtilHelpers.createRecordMerger;
import static org.apache.hudi.utilities.config.HoodieStreamerConfig.CHECKPOINT_FORCE_SKIP;
import static org.apache.hudi.utilities.schema.RowBasedSchemaProvider.HOODIE_RECORD_NAMESPACE;
import static org.apache.hudi.utilities.schema.RowBasedSchemaProvider.HOODIE_RECORD_STRUCT_NAME;
import static org.apache.hudi.utilities.streamer.StreamerCheckpointUtils.getLatestInstantWithValidCheckpointInfo;
import static org.apache.hudi.utilities.streamer.StreamerCheckpointUtils.shouldTargetCheckpointV2;

/**
 * Sync's one batch of data to hoodie table.
 */
@Slf4j
public class StreamSync implements Serializable, Closeable {

  private static final long serialVersionUID = 1L;
  private static final String NULL_PLACEHOLDER = "[null]";
  public static final String CHECKPOINT_IGNORE_KEY = "deltastreamer.checkpoint.ignore_key";

  /**
   * Delta Sync Config.
   */
  @Getter
  private final HoodieStreamer.Config cfg;

  /**
   * Source to pull deltas from.
   */
  private transient SourceFormatAdapter formatAdapter;

  /**
   * User Provided Schema Provider.
   */
  private transient SchemaProvider userProvidedSchemaProvider;

  /**
   * Schema provider that supplies the command for reading the input and writing out the target table.
   */
  private transient SchemaProvider schemaProvider;

  /**
   * Allows transforming source to target table before writing.
   */
  private transient Option<Transformer> transformer = Option.empty();
  private final AtomicBoolean transformerClosed = new AtomicBoolean();

  /** The contract of the job's source, which prepared {@link #props}; {@link SourceContracts#NONE} for a source without one. */
  private transient SourceContract sourceContract = SourceContracts.NONE;

  private final String keyGenClassName;

  /**
   * Filesystem used.
   */
  @Getter
  private transient HoodieStorage storage;

  /**
   * Spark context Wrapper.
   */
  private transient HoodieSparkEngineContext hoodieSparkContext;

  /**
   * Spark Session.
   */
  private final transient SparkSession sparkSession;

  /**
   * Hive Config.
   */
  private transient Configuration conf;

  /**
   * Bag of properties with source, hoodie client, key generator etc.
   *
   * NOTE: These properties are already consolidated w/ CLI provided config-overrides
   */
  @Getter
  private final TypedProperties props;

  /**
   * Callback when write client is instantiated.
   */
  private transient Function<SparkRDDWriteClient, Boolean> onInitializingHoodieWriteClient;

  /**
   * Timeline with completed commits, including both .commit and .deltacommit.
   */
  @Getter
  private transient Option<HoodieTimeline> commitsTimelineOpt;

  // all commits timeline, including all (commits, delta commits, compaction, clean, savepoint, rollback, replace commits, index)
  private transient Option<HoodieTimeline> allCommitsTimelineOpt;

  /**
   * Tracks whether new schema is being seen and creates client accordingly.
   */
  private final SchemaSet processedSchema;

  /**
   * DeltaSync will explicitly manage embedded timeline server so that they can be reused across Write Client
   * instantiations.
   */
  private transient Option<EmbeddedTimelineService> embeddedTimelineService = Option.empty();

  /**
   * Write Client.
   */
  private transient SparkRDDWriteClient writeClient;

  private Option<BaseErrorTableWriter> errorTableWriter = Option.empty();
  private HoodieErrorTableConfig.ErrorWriteFailureStrategy errorWriteFailureStrategy;

  @Getter
  private transient HoodieIngestionMetrics metrics;
  private transient HoodieMetrics hoodieMetrics;

  private final boolean autoGenerateRecordKeys;
  private final boolean isErrorTableWriteUnificationEnabled;
  /** The instant this round started before its transformer and has not yet handed to its write. */
  private transient Option<String> instantStartedBeforeTransformer = Option.empty();
  /** Whether this round already retried the last pending inline table service, before it started its instant. */
  private transient boolean tableServicesRetriedThisRound;

  @VisibleForTesting
  StreamSync(HoodieStreamer.Config cfg, SparkSession sparkSession,
             TypedProperties props, HoodieSparkEngineContext hoodieSparkContext, HoodieStorage storage, Configuration conf,
             Function<SparkRDDWriteClient, Boolean> onInitializingHoodieWriteClient, SchemaProvider userProvidedSchemaProvider,
             Option<BaseErrorTableWriter> errorTableWriter, SourceFormatAdapter formatAdapter, Option<Transformer> transformer,
             boolean autoGenerateRecordKeys) {
    this.cfg = cfg;
    this.hoodieSparkContext = hoodieSparkContext;
    this.sparkSession = sparkSession;
    this.storage = storage;
    this.onInitializingHoodieWriteClient = onInitializingHoodieWriteClient;
    this.props = props;
    this.userProvidedSchemaProvider = userProvidedSchemaProvider;
    this.processedSchema = new SchemaSet();
    this.autoGenerateRecordKeys = autoGenerateRecordKeys;
    this.keyGenClassName = getKeyGeneratorClassName(props);
    this.conf = conf;

    this.errorTableWriter = errorTableWriter;
    this.isErrorTableWriteUnificationEnabled = getBooleanWithAltKeys(props, ENABLE_ERROR_TABLE_WRITE_UNIFICATION);
    this.formatAdapter = formatAdapter;
    this.transformer = transformer;
  }

  @Deprecated
  public StreamSync(HoodieStreamer.Config cfg, SparkSession sparkSession,
                    SchemaProvider schemaProvider,
                    TypedProperties props, JavaSparkContext jssc, FileSystem fs, Configuration conf,
                    Function<SparkRDDWriteClient, Boolean> onInitializingHoodieWriteClient) throws IOException {
    this(cfg, sparkSession, props, new HoodieSparkEngineContext(jssc),
        fs, conf, onInitializingHoodieWriteClient,
        new DefaultStreamContext(schemaProvider, Option.empty()));
  }

  public StreamSync(HoodieStreamer.Config cfg, SparkSession sparkSession,
                    TypedProperties props, HoodieSparkEngineContext hoodieSparkContext,
                    FileSystem fs, Configuration conf,
                    Function<SparkRDDWriteClient, Boolean> onInitializingHoodieWriteClient, StreamContext streamContext) throws IOException {
    this(cfg, sparkSession, HoodieStreamer.StreamSyncService.prepareJob(cfg, props), hoodieSparkContext, fs, conf,
        onInitializingHoodieWriteClient, streamContext);
  }

  private StreamSync(HoodieStreamer.Config cfg, SparkSession sparkSession, Pair<SourceContract, TypedProperties> prepared,
                     HoodieSparkEngineContext hoodieSparkContext, FileSystem fs, Configuration conf,
                     Function<SparkRDDWriteClient, Boolean> onInitializingHoodieWriteClient, StreamContext streamContext) throws IOException {
    this(cfg, sparkSession, prepared.getRight(), hoodieSparkContext, fs, conf, onInitializingHoodieWriteClient, streamContext,
        prepared.getLeft());
  }

  /**
   * For callers that have already prepared {@code props} with {@code contract} ({@link HoodieStreamer.StreamSyncService} does it
   * before it builds its schema provider and validates its table).
   */
  StreamSync(HoodieStreamer.Config cfg, SparkSession sparkSession, TypedProperties props, HoodieSparkEngineContext hoodieSparkContext,
             FileSystem fs, Configuration conf, Function<SparkRDDWriteClient, Boolean> onInitializingHoodieWriteClient,
             StreamContext streamContext, SourceContract contract) throws IOException {
    this.cfg = cfg;
    this.sourceContract = contract;
    this.hoodieSparkContext = hoodieSparkContext;
    this.sparkSession = sparkSession;
    this.storage = HoodieStorageUtils.getStorage(
        new StoragePath(cfg.targetBasePath), HadoopFSUtils.getStorageConf(fs.getConf()));
    this.onInitializingHoodieWriteClient = onInitializingHoodieWriteClient;
    this.props = props;
    this.userProvidedSchemaProvider = streamContext.getSchemaProvider();
    this.processedSchema = new SchemaSet();
    this.autoGenerateRecordKeys = KeyGenUtils.isAutoGeneratedRecordKeysEnabled(props);
    this.keyGenClassName = getKeyGeneratorClassName(props);
    this.conf = conf;

    HoodieWriteConfig hoodieWriteConfig = getHoodieClientConfig();
    this.metrics = (HoodieIngestionMetrics) ReflectionUtils.loadClass(cfg.ingestionMetricsClass,
        new Class<?>[] {HoodieMetricsConfig.class, HoodieStorage.class},
        hoodieWriteConfig.getMetricsConfig(), storage);
    this.hoodieMetrics = new HoodieMetrics(hoodieWriteConfig, storage);
    if (props.getBoolean(ERROR_TABLE_ENABLED.key(), ERROR_TABLE_ENABLED.defaultValue())) {
      this.errorTableWriter = ErrorTableUtils.getErrorTableWriter(
          cfg, sparkSession, props, hoodieSparkContext, fs, Option.of(metrics));
      this.errorWriteFailureStrategy = ErrorTableUtils.getErrorWriteFailureStrategy(props);
    }
    this.isErrorTableWriteUnificationEnabled = getBooleanWithAltKeys(props, ENABLE_ERROR_TABLE_WRITE_UNIFICATION);
    HoodieTableMetaClient metaClient = initializeMetaClient();
    // the contract's checks run before the source is built, so a job they refuse never builds its source; the chain's own syntax
    // is checked when the transformer is created, after it
    contract.checkTable(cfg.targetBasePath, metaClient.getTableConfig());
    List<String> chain = contract.transformerChain(cfg.transformerClassNames);
    if (contract != SourceContracts.NONE) {
      // a source without a contract reads nothing more at start than without contracts
      TypedProperties jobProps = TypedProperties.copy(props);
      jobProps.setProperty(HoodieWriteConfig.BASE_PATH.key(), cfg.targetBasePath);
      contract.checkJob(hoodieSparkContext.jsc(), sparkSession, chain == null ? Collections.emptyList() : chain, jobProps,
          userTargetSchema(), tableSchemaWithoutMetaFields(metaClient));
    }
    // a source without a contract gets its caller's context unchanged
    StreamContext sourceContext = contract == SourceContracts.NONE
        ? streamContext
        : new DefaultStreamContext(streamContext.getSchemaProvider(), streamContext.getSourceProfileSupplier(), contract);
    Source source = UtilHelpers.createSource(cfg.sourceClassName, props, hoodieSparkContext.jsc(), sparkSession, metrics, sourceContext);
    this.formatAdapter = new SourceFormatAdapter(source, this.errorTableWriter, Option.of(props));

    Supplier<Option<HoodieSchema>> schemaSupplier = schemaProvider == null ? Option::empty : () -> Option.ofNullable(schemaProvider.getSourceHoodieSchema());
    this.transformer = UtilHelpers.createTransformer(Option.ofNullable(chain), schemaSupplier, this.errorTableWriter.isPresent());
  }

  /** The target schema of the job's schema provider, when it gives one. */
  private Option<HoodieSchema> userTargetSchema() {
    if (userProvidedSchemaProvider == null) {
      return Option.empty();
    }
    HoodieSchema target = userProvidedSchemaProvider.getTargetHoodieSchema();
    return target == null || target.getType() == HoodieSchemaType.NULL ? Option.empty() : Option.of(target);
  }

  /** The table's latest writer schema without its meta columns; empty for a table with no commit. */
  private Option<StructType> tableSchemaWithoutMetaFields(HoodieTableMetaClient metaClient) {
    return UtilHelpers.getLatestTableSchema(hoodieSparkContext.jsc(), storage, cfg.targetBasePath, metaClient)
        .map(schema -> new StructType(Arrays.stream(HoodieSchemaConversionUtils.convertHoodieSchemaToStructType(schema).fields())
            .filter(field -> !HoodieRecord.HOODIE_META_COLUMNS.contains(field.name())).toArray(StructField[]::new)));
  }

  /**
   * Creates a meta client for the table, and refresh timeline.
   *
   * @throws IOException in case of any IOException
   */
  public HoodieTableMetaClient initializeMetaClientAndRefreshTimeline() throws IOException {
    return initializeMetaClient(true);
  }

  /**
   * Creates a meta client for the table without refreshing timeline.
   *
   * @throws IOException in case of any IOException
   */
  private HoodieTableMetaClient initializeMetaClient() throws IOException {
    return initializeMetaClient(false);
  }

  /**
   * Creates a meta client for the table, and refresh timeline if specified.
   * If the table does not yet exist, it will be initialized.
   *
   * @param refreshTimeline when set to true, loads the active timeline and updates the {@link #commitsTimelineOpt} and {@link #allCommitsTimelineOpt} values
   * @return a meta client for the table
   * @throws IOException in case of any IOException
   */
  private HoodieTableMetaClient initializeMetaClient(boolean refreshTimeline) throws IOException {
    final StoragePath basePath = new StoragePath(cfg.targetBasePath);
    final StoragePath metaPath = new StoragePath(basePath, HoodieTableMetaClient.METAFOLDER_NAME);
    if (this.storage.exists(metaPath)) {
      try {
        HoodieTableMetaClient metaClient = HoodieTableMetaClient.builder()
            .setConf(HadoopFSUtils.getStorageConfWithCopy(conf))
            .setBasePath(cfg.targetBasePath)
            .setTimeGeneratorConfig(HoodieTimeGeneratorConfig.newBuilder().fromProperties(props).withPath(cfg.targetBasePath).build())
            .build();
        if (refreshTimeline) {
          switch (metaClient.getTableType()) {
            case COPY_ON_WRITE:
            case MERGE_ON_READ:
              // we can use getCommitsTimeline for both COW and MOR here, because for COW there is no deltacommit
              this.commitsTimelineOpt = Option.of(metaClient.getActiveTimeline().getCommitsTimeline().filterCompletedInstants());
              this.allCommitsTimelineOpt = Option.of(metaClient.getActiveTimeline().getAllCommitsTimeline());
              break;
            default:
              throw new HoodieException("Unsupported table type :" + metaClient.getTableType());
          }
        }
        return metaClient;
      } catch (HoodieIOException e) {
        log.warn("Full exception msg {}", e.getMessage());
        if (e.getMessage().contains("Could not load Hoodie properties") && e.getMessage().contains(HoodieTableConfig.HOODIE_PROPERTIES_FILE)) {
          String basePathWithForwardSlash = cfg.targetBasePath.endsWith("/") ? cfg.targetBasePath :
              String.format("%s/", cfg.targetBasePath);
          String pathToHoodieProps = String.format("%s%s/%s", basePathWithForwardSlash,
              HoodieTableMetaClient.METAFOLDER_NAME, HoodieTableConfig.HOODIE_PROPERTIES_FILE);
          String pathToHoodiePropsBackup = String.format("%s%s/%s", basePathWithForwardSlash,
              HoodieTableMetaClient.METAFOLDER_NAME,
              HoodieTableConfig.HOODIE_PROPERTIES_FILE_BACKUP);
          boolean hoodiePropertiesExists =
              storage.exists(new StoragePath(basePathWithForwardSlash))
                  && storage.exists(new StoragePath(pathToHoodieProps))
                  && storage.exists(new StoragePath(pathToHoodiePropsBackup));

          if (!hoodiePropertiesExists) {
            log.warn("Base path exists, but table is not fully initialized. Re-initializing again");
            HoodieTableMetaClient metaClientToValidate = initializeEmptyTable();
            // reload the timeline from metaClient and validate that its empty table. If there are any instants found, then we should fail the pipeline, bcoz hoodie.properties got deleted by mistake.
            if (metaClientToValidate.reloadActiveTimeline().countInstants() > 0) {
              // Deleting the recreated hoodie.properties and throwing exception.
              storage.deleteDirectory(new StoragePath(String.format("%s%s/%s", basePathWithForwardSlash,
                  HoodieTableMetaClient.METAFOLDER_NAME,
                  HoodieTableConfig.HOODIE_PROPERTIES_FILE)));
              throw new HoodieIOException(
                  "hoodie.properties is missing. Likely due to some external entity. Please populate the hoodie.properties and restart the pipeline. ",
                  e.getIOException());
            }
            return metaClientToValidate;
          }
        }
        throw e;
      }
    } else {
      if (!this.storage.isEmpty(basePath)) {
        throw new HoodieException("Target base path " + cfg.targetBasePath + " is not empty and not a hoodie table. "
            + "Please either delete the existing data or use a different path.");
      }
      return initializeEmptyTable();
    }
  }

  private HoodieTableMetaClient initializeEmptyTable() throws IOException {
    return initializeEmptyTable(HoodieTableMetaClient.newTableBuilder(),
        SparkKeyGenUtils.getPartitionColumnsForKeyGenerator(props, HoodieTableVersion.fromVersionCode(ConfigUtils.getIntWithAltKeys(props, WRITE_TABLE_VERSION))),
        HadoopFSUtils.getStorageConfWithCopy(hoodieSparkContext.hadoopConfiguration()));
  }

  HoodieTableMetaClient initializeEmptyTable(HoodieTableMetaClient.TableBuilder tableBuilder, String partitionColumns,
                            StorageConfiguration<?> storageConf) throws IOException {
    this.commitsTimelineOpt = Option.empty();
    this.allCommitsTimelineOpt = Option.empty();

    RecordMergeMode mergeMode = cfg.recordMergeMode;
    String mergeStrategyId = cfg.recordMergeStrategyId;
    String payloadClass = cfg.payloadClassName;

    // When at least one configs from cfg.configs are not null,
    // we should try to use them since it overrides the default ones.
    Option<Triple<RecordMergeMode, String, String>> overridingMergeConfigs =
        parseOverridingMergeConfigs(cfg.configs);
    if (overridingMergeConfigs.isPresent()) {
      mergeMode = overridingMergeConfigs.get().getLeft();
      payloadClass = overridingMergeConfigs.get().getMiddle();
      mergeStrategyId = overridingMergeConfigs.get().getRight();
    }
    String partitionValueExtractorClassName = props.getString(
        DataSourceWriteOptions.PARTITION_EXTRACTOR_CLASS().key(),
        props.getString(HoodieSyncConfig.META_SYNC_PARTITION_EXTRACTOR_CLASS.key(),
            HoodieSyncConfig.META_SYNC_PARTITION_EXTRACTOR_CLASS.defaultValue()));
    return tableBuilder.setAdditionalProperties(sourceContract == null ? new Properties() : sourceContract.tableProperties())
        .setTableType(cfg.tableType)
        .setTableName(cfg.targetTableName)
        .setArchiveLogFolder(TIMELINE_HISTORY_PATH.defaultValue())
        .setPayloadClassName(payloadClass)
        .setRecordMergeStrategyId(mergeStrategyId)
        .setRecordMergeMode(mergeMode)
        .setBaseFileFormat(cfg.baseFileFormat)
        .setPartitionFields(partitionColumns)
        .setTableVersion(ConfigUtils.getIntWithAltKeys(props, WRITE_TABLE_VERSION))
        .setRecordKeyFields(props.getProperty(DataSourceWriteOptions.RECORDKEY_FIELD().key()))
        .setComplexKeyGenEncoding(props.containsKey(HoodieTableConfig.COMPLEX_KEYGEN_ENCODING.key())
            ? ComplexKeyGenEncoding.fromString(props.getString(HoodieTableConfig.COMPLEX_KEYGEN_ENCODING.key())) : null)
        // null when unstated: TableBuilder rejects a boolean that contradicts an explicit
        // meta.fields.mode, so handing it the `true` default would turn a plain
        // hoodie.meta.fields.mode=COMMIT_TIME_ONLY run into a spurious conflict.
        .setPopulateMetaFields(props.containsKey(HoodieTableConfig.POPULATE_META_FIELDS.key())
            ? props.getBoolean(HoodieTableConfig.POPULATE_META_FIELDS.key()) : null)
        .setMetaFieldsModeFromString(props.getString(HoodieTableConfig.META_FIELDS_MODE.key(),
            null))
        .setKeyGeneratorClassProp(keyGenClassName)
        .setPartitionValueExtractorClass(partitionValueExtractorClassName)
        .setOrderingFields(cfg.sourceOrderingFields)
        .setPartitionMetafileUseBaseFormat(props.getBoolean(HoodieTableConfig.PARTITION_METAFILE_USE_BASE_FORMAT.key(),
            HoodieTableConfig.PARTITION_METAFILE_USE_BASE_FORMAT.defaultValue()))
        .setCDCEnabled(props.getBoolean(HoodieTableConfig.CDC_ENABLED.key(),
            HoodieTableConfig.CDC_ENABLED.defaultValue()))
        .setCDCSupplementalLoggingMode(props.getString(HoodieTableConfig.CDC_SUPPLEMENTAL_LOGGING_MODE.key(),
            HoodieTableConfig.CDC_SUPPLEMENTAL_LOGGING_MODE.defaultValue()))
        .setShouldDropPartitionColumns(HoodieStreamerUtils.isDropPartitionColumns(props))
        .setHiveStylePartitioningEnable(props.getBoolean(HIVE_STYLE_PARTITIONING_ENABLE.key(),
            Boolean.parseBoolean(HIVE_STYLE_PARTITIONING_ENABLE.defaultValue())))
        .setUrlEncodePartitioning(props.getBoolean(URL_ENCODE_PARTITIONING.key(),
            Boolean.parseBoolean(URL_ENCODE_PARTITIONING.defaultValue())))
        .setTableFormat(props.getProperty(HoodieTableConfig.TABLE_FORMAT.key(), HoodieTableConfig.TABLE_FORMAT.defaultValue()))
        .setTableFormatConfigs(props)
        .setRecordDeleteFieldAndMarker(props.getString(DefaultHoodieRecordPayload.DELETE_KEY, null),
            props.getString(DefaultHoodieRecordPayload.DELETE_MARKER, null))
        .initTable(storageConf, cfg.targetBasePath);
  }

  static Option<Triple<RecordMergeMode, String, String>> parseOverridingMergeConfigs(List<String> configs) {
    if (configs == null || configs.isEmpty()) {
      return Option.empty();
    }
    TypedProperties overwrittenProps = buildProperties(configs);
    if (overwrittenProps.containsKey(HoodieWriteConfig.RECORD_MERGE_MODE.key())
        || overwrittenProps.containsKey(HoodieWriteConfig.RECORD_MERGE_STRATEGY_ID.key())
        || overwrittenProps.containsKey(HoodieWriteConfig.WRITE_PAYLOAD_CLASS_NAME.key())) {
      RecordMergeMode mergeMode = overwrittenProps.containsKey(HoodieWriteConfig.RECORD_MERGE_MODE.key())
          ? RecordMergeMode.valueOf(overwrittenProps.getProperty(HoodieWriteConfig.RECORD_MERGE_MODE.key())) : null;
      String mergeStrategyId = overwrittenProps.getString(HoodieWriteConfig.RECORD_MERGE_STRATEGY_ID.key(), null);
      String payloadClass = overwrittenProps.getProperty(HoodieWriteConfig.WRITE_PAYLOAD_CLASS_NAME.key(), null);
      return Option.of(Triple.of(mergeMode, payloadClass, mergeStrategyId));
    }
    return Option.empty();
  }

  /**
   * Run one round of delta sync and return new compaction instant if one got scheduled.
   */
  public Pair<Option<String>, JavaRDD<WriteStatus>> syncOnce() throws IOException {
    Pair<Option<String>, JavaRDD<WriteStatus>> result = null;
    Timer.Context overallTimerContext = metrics.getOverallTimerContext();

    try {
      // Refresh Timeline
      HoodieTableMetaClient metaClient = initializeMetaClientAndRefreshTimeline();
      tableServicesRetriedThisRound = false;

      Pair<InputBatch, Boolean> inputBatchAndUseRowWriter = readFromSource(metaClient);

      if (inputBatchAndUseRowWriter != null) {
        InputBatch inputBatch = inputBatchAndUseRowWriter.getLeft();
        boolean useRowWriter = inputBatchAndUseRowWriter.getRight();
        initializeWriteClientAndRetryTableServices(inputBatch, metaClient);
        result = writeToSinkAndDoMetaSync(metaClient, inputBatch, useRowWriter, metrics, overallTimerContext);
      }
      // refresh schemas if need be before next batch
      if (schemaProvider != null) {
        schemaProvider.refresh();
      }
      metrics.updateStreamerSyncMetrics(System.currentTimeMillis());
      return result;
    } finally {
      try {
        releaseInstantStartedBeforeTransformer();
      } finally {
        this.formatAdapter.getSource().releaseResources();
      }
    }
  }

  private void initializeWriteClientAndRetryTableServices(InputBatch inputBatch, HoodieTableMetaClient metaClient) throws IOException {
    // this is the first input batch. If schemaProvider not set, use it and register Avro Schema and start
    // compactor
    if (writeClient == null) {
      this.schemaProvider = inputBatch.getSchemaProvider();
      // Setup HoodieWriteClient and compaction now that we decided on schema
      setupWriteClient(inputBatch.getBatch(), metaClient);
    } else {
      HoodieSchema newSourceSchema = inputBatch.getSchemaProvider().getSourceHoodieSchema();
      HoodieSchema newTargetSchema = inputBatch.getSchemaProvider().getTargetHoodieSchema();
      if ((newSourceSchema != null && !processedSchema.isSchemaPresent(newSourceSchema))
          || (newTargetSchema != null && !processedSchema.isSchemaPresent(newTargetSchema))) {
        String sourceStr = newSourceSchema == null ? NULL_PLACEHOLDER : newSourceSchema.toString(true);
        String targetStr = newTargetSchema == null ? NULL_PLACEHOLDER : newTargetSchema.toString(true);
        log.info("Seeing new schema. Source: {}, Target: {}", sourceStr, targetStr);
        // We need to recreate write client with new schema and register them.
        reInitWriteClient(newSourceSchema, newTargetSchema, inputBatch.getBatch(), metaClient);
        if (newSourceSchema != null) {
          processedSchema.addSchema(newSourceSchema);
        }
        if (newTargetSchema != null) {
          processedSchema.addSchema(newTargetSchema);
        }
      }
    }

    if (!tableServicesRetriedThisRound) {
      retryLastPendingInlineTableService(metaClient);
    }
  }

  /**
   * Completes the last pending inline compaction or clustering when the job asks for it. A round that starts its instant before
   * its transformer runs this before it starts the instant ({@link #startCommitBeforeTransformer}), so the table service does not
   * run against the round's own pending instant.
   */
  private void retryLastPendingInlineTableService(HoodieTableMetaClient metaClient) throws IOException {
    // complete the pending compaction before writing to sink
    if (cfg.retryLastPendingInlineCompactionJob && writeClient.getConfig().inlineCompactionEnabled()) {
      Option<String> pendingCompactionInstant = getLastPendingCompactionInstant(allCommitsTimelineOpt);
      if (pendingCompactionInstant.isPresent()) {
        HoodieWriteMetadata<JavaRDD<WriteStatus>> writeMetadata = writeClient.compact(pendingCompactionInstant.get());
        writeClient.commitCompaction(pendingCompactionInstant.get(), writeMetadata, Option.empty());
        initializeMetaClientAndRefreshTimeline();
        if (schemaProvider != null) {
          reInitWriteClient(schemaProvider.getSourceHoodieSchema(), schemaProvider.getTargetHoodieSchema(), null, metaClient);
        } else {
          // before the round's first batch (startCommitBeforeTransformer): the client is the one built from the table schema
          initWriteClientFromTableSchema(metaClient);
        }
      }
    } else if (cfg.retryLastPendingInlineClusteringJob && writeClient.getConfig().inlineClusteringEnabled()) {
      // complete the pending clustering before writing to sink
      Option<String> pendingClusteringInstant = getLastPendingClusteringInstant(allCommitsTimelineOpt);
      if (pendingClusteringInstant.isPresent()) {
        writeClient.cluster(pendingClusteringInstant.get());
      }
    }
  }

  public void reportSuccessMetrics() {
    metrics.emitStreamerJobSuccessMetrics();
  }

  public void reportFailureMetrics() {
    metrics.emitStreamerJobFailedMetrics();
  }

  private Option<String> getLastPendingClusteringInstant(Option<HoodieTimeline> commitTimelineOpt) {
    if (commitTimelineOpt.isPresent()) {
      Option<HoodieInstant> pendingClusteringInstant = commitTimelineOpt.get().getLastPendingClusterInstant();
      return pendingClusteringInstant.isPresent() ? Option.of(pendingClusteringInstant.get().requestedTime()) : Option.empty();
    }
    return Option.empty();
  }

  private Option<String> getLastPendingCompactionInstant(Option<HoodieTimeline> commitTimelineOpt) {
    if (commitTimelineOpt.isPresent()) {
      Option<HoodieInstant> pendingCompactionInstant = commitTimelineOpt.get().filterPendingCompactionTimeline().lastInstant();
      return pendingCompactionInstant.isPresent() ? Option.of(pendingCompactionInstant.get().requestedTime()) : Option.empty();
    }
    return Option.empty();
  }

  /**
   * Read from Upstream Source and apply transformation if needed.
   *
   * @return Pair<InputBatch and Boolean> Input data read from upstream source, and boolean is true if the result should use the row writer path.
   * @throws Exception in case of any Exception
   */
  public Pair<InputBatch, Boolean> readFromSource(HoodieTableMetaClient metaClient) throws IOException {
    // Retrieve the previous round checkpoints, if any
    Option<Checkpoint> checkpointToResume = StreamerCheckpointUtils.resolveCheckpointToResumeFrom(commitsTimelineOpt, cfg, props, metaClient);
    log.info("Checkpoint to resume from : {}", checkpointToResume);

    int maxRetryCount = cfg.retryOnSourceFailures ? cfg.maxRetryCount : 1;
    int curRetryCount = 0;
    Pair<InputBatch, Boolean> sourceDataToSync = null;
    while (curRetryCount++ < maxRetryCount && sourceDataToSync == null) {
      try {
        sourceDataToSync = fetchFromSourceAndPrepareRecords(checkpointToResume, metaClient);
      } catch (HoodieSourceTimeoutException e) {
        if (curRetryCount >= maxRetryCount) {
          throw e;
        }
        try {
          log.error("Exception thrown while fetching data from source. Msg : {}, class : {}, cause : {}", e.getMessage(), e.getClass(), e.getCause());
          log.error("Sleeping for {} before retrying again. Current retry count {}, max retry count {}", cfg.retryIntervalSecs, curRetryCount, cfg.maxRetryCount);
          Thread.sleep(cfg.retryIntervalSecs * 1000);
        } catch (InterruptedException ex) {
          log.error("Ignoring InterruptedException while waiting to retry on source failure {}", e.getMessage());
        }
      }
    }
    return sourceDataToSync;
  }

  private Pair<InputBatch, Boolean> fetchFromSourceAndPrepareRecords(Option<Checkpoint> resumeCheckpoint, HoodieTableMetaClient metaClient) {
    hoodieSparkContext.setJobStatus(this.getClass().getSimpleName(), "Fetching next batch: " + cfg.targetTableName);
    HoodieRecordType recordType = createRecordMerger(props).getRecordType();
    if (recordType == HoodieRecordType.SPARK && HoodieTableType.valueOf(cfg.tableType) == HoodieTableType.MERGE_ON_READ
        && !cfg.operation.equals(WriteOperationType.BULK_INSERT)
        && HoodieLogBlock.HoodieLogBlockType.fromId(props.getProperty(HoodieStorageConfig.LOGFILE_DATA_BLOCK_FORMAT.key(), "avro"))
        != HoodieLogBlock.HoodieLogBlockType.PARQUET_DATA_BLOCK) {
      throw new UnsupportedOperationException("Spark record only support parquet log.");
    }

    Pair<InputBatch, Boolean> inputBatchAndRowWriterEnabled = fetchNextBatchFromSource(resumeCheckpoint, metaClient);
    InputBatch inputBatch = inputBatchAndRowWriterEnabled.getLeft();
    boolean useRowWriter = inputBatchAndRowWriterEnabled.getRight();
    final Checkpoint checkpoint = inputBatch.getCheckpointForNextBatch();

    // handle no new data and no change in checkpoint
    if (isNoNewData(resumeCheckpoint, checkpoint)) {
      log.info("No new data, source checkpoint has not changed. Nothing to commit. Old checkpoint=({}). New Checkpoint=({})",
          resumeCheckpoint, checkpoint);
      String commitActionType = CommitUtils.getCommitActionType(cfg.operation, HoodieTableType.valueOf(cfg.tableType));
      hoodieMetrics.updateMetricsForEmptyData(commitActionType);
      return null;
    }

    // handle empty batch with change in checkpoint
    hoodieSparkContext.setJobStatus(this.getClass().getSimpleName(), "Checking if input is empty: " + cfg.targetTableName);
    return Pair.of(inputBatch, useRowWriter);
  }

  /** Whether an unchanged checkpoint ends the round before starting an instant or transforming its input. */
  private boolean isNoNewData(Option<Checkpoint> resumeCheckpoint, Checkpoint checkpoint) {
    return !cfg.allowCommitOnNoCheckpointChange && checkpoint.equals(resumeCheckpoint.orElse(null));
  }

  @VisibleForTesting
  boolean canUseRowWriter(HoodieSchema targetSchema) {
    // enable row writer only when operation is BULK_INSERT, and source is ROW type and if row writer is not explicitly disabled.
    boolean rowWriterEnabled = isRowWriterEnabled();
    return rowWriterEnabled && targetSchema != null;
  }

  @VisibleForTesting
  boolean isRowWriterEnabled() {
    return cfg.operation == WriteOperationType.BULK_INSERT && formatAdapter.getSource().getSourceType() == Source.SourceType.ROW
        && this.props.getBoolean("hoodie.streamer.write.row.writer.enable", false);
  }

  /**
   * Fetch data from source, apply transformations if any, align with schema from schema provider if need be and return the input batch.
   * @param resumeCheckpoint checkpoint to resume from source.
   * @return Pair with {@link InputBatch} containing the new batch of data from source along with new checkpoint and schema provider instance to use,
   *         and a boolean set to `true` if row writer can be used.
   */
  @VisibleForTesting
  Pair<InputBatch, Boolean> fetchNextBatchFromSource(Option<Checkpoint> resumeCheckpoint, HoodieTableMetaClient metaClient) {
    Option<JavaRDD<GenericRecord>> avroRDDOptional = null;
    Checkpoint checkpoint = null;
    SchemaProvider schemaProvider = null;
    InputBatch inputBatchForWriter = null; // row writer
    boolean reconcileSchema = props.getBoolean(DataSourceWriteOptions.RECONCILE_SCHEMA().key());
    if (transformer.isPresent()) {
      // Transformation is needed. Fetch New rows in Row Format, apply transformation and then convert them
      // to generic records for writing
      InputBatch<Dataset<Row>> dataAndCheckpoint =
          formatAdapter.fetchNewDataInRowFormat(resumeCheckpoint, cfg.sourceLimit);
      checkpoint = dataAndCheckpoint.getCheckpointForNextBatch();

      Option<Dataset<Row>> transformed;
      boolean startsInstant = startsInstantBeforeTransformer();
      if (startsInstant && isNoNewData(resumeCheckpoint, checkpoint)) {
        // the caller ends the round on the unchanged checkpoint: no instant is started and nothing is transformed
        return Pair.of(new InputBatch(Option.empty(), checkpoint, dataAndCheckpoint.getSchemaProvider()), false);
      }
      if (startsInstant && dataAndCheckpoint.getBatch().isPresent()) {
        // the source returned data (its driver-side result, no Spark action): start the commit before the transformer
        String instantTime = startCommitBeforeTransformer(metaClient);
        transformed = applyTransformerForInstant(dataAndCheckpoint.getBatch(), instantTime, metaClient);
      } else {
        transformed = dataAndCheckpoint.getBatch().map(data -> transformer.get().apply(hoodieSparkContext.jsc(), sparkSession, data, props));
      }

      transformed = formatAdapter.processErrorEvents(transformed,
          ErrorEvent.ErrorReason.CUSTOM_TRANSFORMER_FAILURE);

      if (this.userProvidedSchemaProvider != null && this.userProvidedSchemaProvider.getTargetHoodieSchema() != null
          && this.userProvidedSchemaProvider.getTargetHoodieSchema() != HoodieSchema.NULL_SCHEMA) {
        // Let's deduce the schema provider for writer side first!
        schemaProvider = getDeducedSchemaProvider(this.userProvidedSchemaProvider.getTargetHoodieSchema(), this.userProvidedSchemaProvider, metaClient);
        boolean useRowWriter = canUseRowWriter(schemaProvider.getTargetHoodieSchema());
        if (useRowWriter) {
          inputBatchForWriter = new InputBatch(transformed, checkpoint, schemaProvider);
        } else {
          // non row writer path
          SchemaProvider finalSchemaProvider = schemaProvider;
          // If the target schema is specified through Avro schema,
          // pass in the schema for the Row-to-Avro conversion
          // to avoid nullability mismatch between Avro schema and Row schema
          if (errorTableWriter.isPresent()
              && props.getBoolean(HoodieErrorTableConfig.ERROR_ENABLE_VALIDATE_TARGET_SCHEMA.key(),
              HoodieErrorTableConfig.ERROR_ENABLE_VALIDATE_TARGET_SCHEMA.defaultValue())) {
            // If the above conditions are met, trigger error events for the rows whose conversion to
            // avro records fails.
            avroRDDOptional = transformed.map(
                rowDataset -> {
                  Tuple2<RDD<GenericRecord>, RDD<String>> safeCreateRDDs = HoodieSparkUtils.safeCreateRDD(rowDataset,
                      HOODIE_RECORD_STRUCT_NAME, HOODIE_RECORD_NAMESPACE, reconcileSchema,
                      Option.of(finalSchemaProvider.getTargetHoodieSchema()));
                  errorTableWriter.get().addErrorEvents(safeCreateRDDs._2().toJavaRDD()
                      .map(evStr -> new ErrorEvent<>(evStr,
                          ErrorEvent.ErrorReason.AVRO_DESERIALIZATION_FAILURE)));
                  return safeCreateRDDs._1.toJavaRDD();
                });
          } else {
            avroRDDOptional = transformed.map(
                rowDataset -> getTransformedRDD(rowDataset, reconcileSchema, finalSchemaProvider.getTargetHoodieSchema()));
          }
        }
      } else {
        // Deduce proper target (writer's) schema for the input dataset, reconciling its
        // schema w/ the table's one
        HoodieSchema incomingSchema = transformed.map(df -> {
          StructType structType = UtilHelpers.extractSchemaFromDataset(df, props);
          return HoodieSchemaConversionUtils.convertStructTypeToHoodieSchema(structType, getRecordQualifiedName(cfg.targetTableName));
        }).orElseGet(dataAndCheckpoint.getSchemaProvider()::getTargetHoodieSchema);
        schemaProvider = getDeducedSchemaProvider(incomingSchema, dataAndCheckpoint.getSchemaProvider(), metaClient);

        if (canUseRowWriter(schemaProvider.getTargetHoodieSchema())) {
          inputBatchForWriter = new InputBatch(transformed, checkpoint, schemaProvider);
        } else {
          // Rewrite transformed records into the expected target schema
          SchemaProvider finalSchemaProvider = schemaProvider;
          avroRDDOptional = transformed.map(t -> getTransformedRDD(t, reconcileSchema, finalSchemaProvider.getTargetHoodieSchema()));
        }
      }
    } else {
      if (isRowWriterEnabled()) {
        InputBatch inputBatchNeedsDeduceSchema = formatAdapter.fetchNewDataInRowFormat(resumeCheckpoint, cfg.sourceLimit);
        if (canUseRowWriter(inputBatchNeedsDeduceSchema.getSchemaProvider().getTargetHoodieSchema())) {
          inputBatchForWriter = new InputBatch<>(inputBatchNeedsDeduceSchema.getBatch(), inputBatchNeedsDeduceSchema.getCheckpointForNextBatch(),
              getDeducedSchemaProvider(inputBatchNeedsDeduceSchema.getSchemaProvider().getTargetHoodieSchema(), inputBatchNeedsDeduceSchema.getSchemaProvider(), metaClient));
        } else {
          log.warn("Row-writer is enabled but cannot be used due to the target schema");
        }
      }
      // if row writer was enabled but the target schema prevents us from using it, do not use the row writer
      if (inputBatchForWriter == null) {
        // Pull the data from the source & prepare the write
        InputBatch<JavaRDD<GenericRecord>> dataAndCheckpoint = formatAdapter.fetchNewDataInAvroFormat(resumeCheckpoint, cfg.sourceLimit);
        checkpoint = dataAndCheckpoint.getCheckpointForNextBatch();
        // Rewrite transformed records into the expected target schema
        schemaProvider = getDeducedSchemaProvider(dataAndCheckpoint.getSchemaProvider().getTargetHoodieSchema(), dataAndCheckpoint.getSchemaProvider(), metaClient);
        String serializedTargetSchema = schemaProvider.getTargetHoodieSchema().toString();
        if (errorTableWriter.isPresent()
            && props.getBoolean(HoodieErrorTableConfig.ERROR_ENABLE_VALIDATE_TARGET_SCHEMA.key(),
            HoodieErrorTableConfig.ERROR_ENABLE_VALIDATE_TARGET_SCHEMA.defaultValue())) {
          avroRDDOptional = dataAndCheckpoint.getBatch().map(
              records -> {
                Tuple2<RDD<GenericRecord>, RDD<String>> safeCreateRDDs = HoodieSparkUtils.safeRewriteRDD(records.rdd(), serializedTargetSchema);
                errorTableWriter.get().addErrorEvents(safeCreateRDDs._2().toJavaRDD()
                    .map(evStr -> new ErrorEvent<>(evStr,
                        ErrorEvent.ErrorReason.INVALID_RECORD_SCHEMA)));
                return safeCreateRDDs._1.toJavaRDD();
              });
        } else {
          avroRDDOptional = dataAndCheckpoint.getBatch().map(t -> t.mapPartitions(iterator ->
              new LazyCastingIterator(iterator, serializedTargetSchema)));
        }
      }
    }
    if (inputBatchForWriter != null) {
      return Pair.of(inputBatchForWriter, true);
    } else {
      return Pair.of(new InputBatch(avroRDDOptional, checkpoint, schemaProvider), false);
    }
  }

  /**
   * Tells the transformer about the commit of a round that started its instant before the transformer
   * ({@link #startCommitBeforeTransformer}); a successful return can also mean an empty commit was skipped, so only a durable one.
   * Any other round, including a round of an instant-aware stream whose source returned no rows, runs as stock: it reads no
   * timeline here and is not called back, as upstream.
   */
  private void notifyTransformerOfCommit(HoodieTableMetaClient metaClient, String instantTime, boolean startedBeforeTransformer) {
    if (startedBeforeTransformer && CompletedWrite.exists(metaClient, instantTime)) {
      ((InstantAwareTransformer) transformer.get()).onCommit(hoodieSparkContext.jsc(), sparkSession,
          TypedProperties.copy(writeClient.getConfig().getProps()), instantTime);
    }
  }

  /**
   * The transformer's {@link InstantAwareTransformer#onPreCommit} as the write client's pre-commit function: it runs inside the
   * commit transaction, so a transformer can refuse the round before its instant completes. It is passed in every round of an
   * {@link InstantAwareTransformer}, whether or not the round starts its instant before the transformer, unlike
   * {@link InstantAwareTransformer#onCommit}; a stock transformer passes none, as upstream.
   */
  private Option<BiConsumer<HoodieTableMetaClient, HoodieCommitMetadata>> transformerPreCommit(String instantTime) {
    return instantAwareTransformer().<BiConsumer<HoodieTableMetaClient, HoodieCommitMetadata>>map(roundTransformer -> (metaClient, metadata) ->
        roundTransformer.onPreCommit(hoodieSparkContext.jsc(), sparkSession, TypedProperties.copy(writeClient.getConfig().getProps()),
            instantTime, metaClient));
  }

  /** The transformer when it is an {@link InstantAwareTransformer}, which takes the commit hooks and is closed; else empty. */
  private Option<InstantAwareTransformer> instantAwareTransformer() {
    return transformer.isPresent() && transformer.get() instanceof InstantAwareTransformer
        ? Option.of((InstantAwareTransformer) transformer.get()) : Option.empty();
  }

  /**
   * Rolls back a data-table instant that failed before commit and returns the original failure for the caller to throw.
   * A rollback failure is suppressed so that it cannot mask the round's original failure.
   */
  private <E extends RuntimeException> E rolledBack(String instantTime, E failure) {
    return rolledBack(() -> writeClient.rollback(instantTime), failure);
  }

  @VisibleForTesting
  static <E extends RuntimeException> E rolledBack(Runnable rollback, E failure) {
    try {
      rollback.run();
    } catch (RuntimeException rollbackFailure) {
      failure.addSuppressed(rollbackFailure);
    }
    return failure;
  }

  /**
   * Whether the round starts its instant before the transformer: the transformer is an {@link InstantAwareTransformer} that
   * needs the instant, or a chain with one ({@link InstantAwareTransformer#needsInstant()}). A stream without one runs as stock.
   * False before the transformer is created: the constructor builds its metrics-only write config first, and every write client
   * is built after the transformer.
   */
  private boolean startsInstantBeforeTransformer() {
    return transformer != null && transformer.isPresent() && transformer.get() instanceof InstantAwareTransformer
        && ((InstantAwareTransformer) transformer.get()).needsInstant();
  }

  /**
   * For an instant-aware transformer ({@link #startsInstantBeforeTransformer()}): builds the write client from the table schema
   * if there is none yet and starts the commit of the round (REQUESTED). The transformer moves it to INFLIGHT right before the
   * first instant-aware transformer ({@link #applyTransformerForInstant}), so every file it writes is written under an inflight
   * instant after its marker, as in any write, and a failed round is rolled back by the standard marker-based rollback.
   *
   * @return the REQUESTED instant, held until the round's write takes it
   */
  private String startCommitBeforeTransformer(HoodieTableMetaClient metaClient) {
    // an earlier attempt of this round (readFromSource retries a source timeout) may still hold an instant
    releaseInstantStartedBeforeTransformer();
    try {
      if (writeClient == null) {
        initWriteClientFromTableSchema(metaClient);
      }
      if (!tableServicesRetriedThisRound) {
        // the pending table service runs before the round's instant exists, not against it
        retryLastPendingInlineTableService(metaClient);
        tableServicesRetriedThisRound = true;
      }
    } catch (IOException e) {
      throw new HoodieIOException("Cannot prepare the write client of " + cfg.targetBasePath, e);
    }
    String instantTime = startCommit(metaClient, !autoGenerateRecordKeys);
    instantStartedBeforeTransformer = Option.of(instantTime);
    return instantTime;
  }

  /**
   * Builds the write client from the latest table schema; an empty table has none, so its client carries no schema and is
   * re-created from the batch schema after the transformer.
   */
  private void initWriteClientFromTableSchema(HoodieTableMetaClient metaClient) throws IOException {
    Option<HoodieSchema> tableSchema = UtilHelpers.getLatestTableSchema(hoodieSparkContext.jsc(), storage, cfg.targetBasePath, metaClient);
    if (tableSchema.isPresent()) {
      reInitWriteClient(null, tableSchema.get(), Option.empty(), metaClient);
    } else {
      replaceWriteClient(getHoodieClientConfigAndWriterSchema(null, false, metaClient).getLeft(), metaClient);
    }
  }

  /**
   * Applies the instant-aware transformer with the REQUESTED instant started before it, and the transition that moves the
   * instant to INFLIGHT, which it runs right before the first transformer that writes for the instant. The round's write takes
   * the instant as the transformer leaves it: INFLIGHT, or still REQUESTED when the transition did not run. A throw rolls the
   * instant back and stops its heartbeat before it propagates.
   */
  private Option<Dataset<Row>> applyTransformerForInstant(Option<Dataset<Row>> batch, String instantTime, HoodieTableMetaClient metaClient) {
    InstantAwareTransformer t = (InstantAwareTransformer) transformer.get();
    TypedProperties transformerProps = TypedProperties.copy(props);
    // the write client's file-system view settings (its timeline server), passed to the transformer
    transformerProps.putAll(writeClient.getConfig().getViewStorageConfig().getProps());
    transformerProps.setProperty(HoodieWriteConfig.BASE_PATH.key(), cfg.targetBasePath);
    String commitActionType = CommitUtils.getCommitActionType(cfg.operation, HoodieTableType.valueOf(cfg.tableType));
    AtomicBoolean inflight = new AtomicBoolean();
    // The instant-aware client's same-instant handoff lets the write replace this marker with its workload profile, so a blocking
    // clustering waits for a marked commit or delta commit (PreferWriterConflictResolutionStrategy).
    Option<HoodieCommitMetadata> pendingProfile = marksInflightPendingProfile(commitActionType, cfg.operation)
        ? Option.of(ConcurrentOperation.pendingWorkloadProfileMetadata(cfg.operation)) : Option.empty();
    Runnable toInflight = () -> {
      if (inflight.compareAndSet(false, true)) {
        metaClient.getActiveTimeline().transitionRequestedToInflight(
            metaClient.createNewInstant(HoodieInstant.State.REQUESTED, commitActionType, instantTime), pendingProfile);
      }
    };
    try {
      return batch.map(data -> t.apply(hoodieSparkContext.jsc(), sparkSession, data, transformerProps, instantTime, toInflight));
    } catch (RuntimeException e) {
      log.warn("The transformer failed for instant {}; rolling the instant back", instantTime);
      try {
        throw rolledBack(instantTime, e);
      } finally {
        releaseInstantStartedBeforeTransformer();
      }
    }
  }

  /**
   * Whether the streamer marks the round's inflight as pending its workload profile. A marker is only safe where the write later
   * overwrites the inflight with its profile ({@code saveWorkloadProfileMetadataToInflight}, through the same-instant handoff),
   * since that is what removes it before the write ends: insert and upsert ({@code BaseSparkCommitActionExecutor}) and delete
   * ({@code HoodieDeleteHelper}, or that executor) do, so their commit or delta commit is marked. A bulk insert saves no profile
   * (its inflight transition only creates the file, so a marker would stay for the whole write) and writes only new file groups,
   * so it is not marked. A replace commit (insert overwrite, delete partition) does save a profile, but it is left unmarked as
   * upstream: its inflight is replace metadata that conflict resolution reads by file group. A write that stops saving a profile
   * must leave this predicate first.
   */
  static boolean marksInflightPendingProfile(String commitActionType, WriteOperationType operation) {
    return !HoodieTimeline.REPLACE_COMMIT_ACTION.equals(commitActionType) && operation != WriteOperationType.BULK_INSERT;
  }

  /** Stops the heartbeat of an instant started before the transformer that the round's write never took. */
  private void releaseInstantStartedBeforeTransformer() {
    if (instantStartedBeforeTransformer.isPresent()) {
      String instantTime = instantStartedBeforeTransformer.get();
      instantStartedBeforeTransformer = Option.empty();
      releaseResources(instantTime);
    }
  }

  /**
   * Apply schema reconcile and schema evolution rules(schema on read) and generate new target schema provider.
   *
   * @param incomingSchema schema of the source data
   * @param sourceSchemaProvider Source schema provider.
   * @return the SchemaProvider that can be used as writer schema.
   */
  @VisibleForTesting
  SchemaProvider getDeducedSchemaProvider(HoodieSchema incomingSchema, SchemaProvider sourceSchemaProvider, HoodieTableMetaClient metaClient) {
    Option<HoodieSchema> latestTableSchemaOpt = UtilHelpers.getLatestTableSchema(hoodieSparkContext.jsc(), storage, cfg.targetBasePath, metaClient);
    Option<InternalSchema> internalSchemaOpt = HoodieConversionUtils.toJavaOption(
        HoodieSchemaUtils.getLatestTableInternalSchema(
            HoodieStreamer.Config.getProps(conf, cfg), metaClient));
    // Deduce proper target (writer's) schema for the input dataset, reconciling its
    // schema w/ the table's one

    HoodieSchema targetSchema = HoodieSchemaUtils.deduceWriterSchema(
            incomingSchema == null ? HoodieSchema.create(HoodieSchemaType.NULL) : org.apache.hudi.common.schema.HoodieSchemaUtils.removeMetadataFields(incomingSchema),
            latestTableSchemaOpt,
            internalSchemaOpt,
            props);

    // Override schema provider with the reconciled target schema
    return new DelegatingSchemaProvider(props, hoodieSparkContext.jsc(), sourceSchemaProvider,
                new SimpleSchemaProvider(hoodieSparkContext.jsc(), targetSchema, props));
  }

  private JavaRDD<GenericRecord> getTransformedRDD(Dataset<Row> rowDataset, boolean reconcileSchema, HoodieSchema readerSchema) {
    return HoodieSparkUtils.createRdd(rowDataset, HOODIE_RECORD_STRUCT_NAME, HOODIE_RECORD_NAMESPACE, reconcileSchema,
        Option.ofNullable(readerSchema)).toJavaRDD();
  }

  private HoodieWriteConfig prepareHoodieConfigForRowWriter(HoodieSchema writerSchema) {
    HoodieConfig hoodieConfig = new HoodieConfig(HoodieStreamer.Config.getProps(conf, cfg));
    hoodieConfig.setValue(DataSourceWriteOptions.TABLE_TYPE(), cfg.tableType);
    if (cfg.payloadClassName != null) {
      hoodieConfig.setValue(DataSourceWriteOptions.PAYLOAD_CLASS_NAME().key(), cfg.payloadClassName);
    }
    hoodieConfig.setValue(DataSourceWriteOptions.RECORD_MERGE_MODE().key(), cfg.recordMergeMode.name());
    if (cfg.recordMergeStrategyId != null) {
      hoodieConfig.setValue(DataSourceWriteOptions.RECORD_MERGE_STRATEGY_ID().key(), cfg.recordMergeStrategyId);
    }
    hoodieConfig.setValue(HoodieWriteConfig.KEYGENERATOR_CLASS_NAME.key(), HoodieSparkKeyGeneratorFactory.getKeyGeneratorClassName(props));
    hoodieConfig.setValue("path", cfg.targetBasePath);
    if (startsInstantBeforeTransformer()) {
      // This round takes the instant prepared by its transformer; generic writers retain their configured guard.
      hoodieConfig.setValue(HoodieWriteConfig.ALLOW_MULTI_WRITE_ON_SAME_INSTANT_ENABLE, "true");
    }
    return HoodieSparkSqlWriter.getBulkInsertRowConfig(writerSchema != HoodieSchema.NULL_SCHEMA ? Option.of(writerSchema) : Option.empty(),
        hoodieConfig, cfg.targetBasePath, cfg.targetTableName);
  }

  /**
   * Perform Hoodie Write. Run Cleaner, schedule compaction and syncs to hive if needed.
   *
   * @param metaClient          meta client for the table
   * @param inputBatch          input batch that contains the records, checkpoint, and schema provider
   * @param useRowWriter        whether to use row writer
   * @param metrics             Metrics
   * @param overallTimerContext Timer Context
   * @return Option Compaction instant if one is scheduled
   */
  private Pair<Option<String>, JavaRDD<WriteStatus>> writeToSinkAndDoMetaSync(HoodieTableMetaClient metaClient, InputBatch inputBatch,
                                                                              boolean useRowWriter,
                                                                              HoodieIngestionMetrics metrics,
                                                                              Timer.Context overallTimerContext) {
    boolean releaseResourcesInvoked = false;
    String instantTime;
    boolean startedBeforeTransformer = instantStartedBeforeTransformer.isPresent();
    if (startedBeforeTransformer) {
      instantTime = instantStartedBeforeTransformer.get();
      instantStartedBeforeTransformer = Option.empty();
    } else {
      instantTime = startCommit(metaClient, !autoGenerateRecordKeys);
    }
    try {
      Option<String> scheduledCompactionInstant = Option.empty();
      // write to hudi and fetch result
      WriteClientWriteResult writeClientWriteResult = writeToSink(inputBatch, instantTime, useRowWriter, metaClient);
      Map<String, List<String>> partitionToReplacedFileIds = writeClientWriteResult.getPartitionToReplacedFileIds();
      JavaRDD<WriteStatus> writeStatusRDD = writeClientWriteResult.getWriteStatusRDD();
      Option<JavaRDD<WriteStatus>> errorTableWriteStatusRDDOpt = Option.empty();
      if (errorTableWriter.isPresent() && isErrorTableWriteUnificationEnabled) {
        errorTableWriteStatusRDDOpt = errorTableWriter.map(w -> w.upsert(instantTime, getLatestCommittedInstant()));
      }

      Map<String, String> checkpointCommitMetadata = extractCheckpointMetadata(inputBatch, props, writeClient.getConfig().getWriteVersion().versionCode(), cfg);
      AtomicLong totalSuccessfulRecords = new AtomicLong(0);
      Option<String> latestCommittedInstant = getLatestCommittedInstant();
      String commitActionType = CommitUtils.getCommitActionType(cfg.operation, HoodieTableType.valueOf(cfg.tableType));

      // Pre-commit orchestration (issue #18750): the legacy HoodieStreamerWriteStatusValidator
      // ran inside writeClient.commit() via the WriteStatusValidator callback and combined three
      // concerns — count records, commit the error table, and gate on write errors. Each is now
      // an explicit step here before writeClient.commit(), so the writer no longer receives a
      // callback. Step order is deliberate (see comments below).
      //
      // The RDD is cached once and the write statuses are collected once on the driver. Both the
      // count/error-logging steps and writeClient.commit() consume the materialized partitions
      // rather than re-evaluating the upstream DAG. shouldUnpersist tracks whether we engaged the
      // cache here so the finally block knows to release it.
      boolean shouldUnpersist = writeStatusRDD.getStorageLevel().equals(StorageLevel.NONE());
      if (shouldUnpersist) {
        writeStatusRDD.cache();
      }
      boolean success;
      try {
        List<WriteStatus> writeStatuses = writeStatusRDD.collect();
        boolean validatorsConfigured = !StringUtils.isNullOrEmpty(props.getString(
            HoodiePreCommitValidatorConfig.VALIDATOR_CLASS_NAMES.key(),
            HoodiePreCommitValidatorConfig.VALIDATOR_CLASS_NAMES.defaultValue()));

        // Step 1: Count before error-table commit releases its write-status cache; a later read would repeat the error write.
        SuccessfulRecordCounter.Counts counts = SuccessfulRecordCounter.compute(
            writeStatuses, errorTableWriteStatusRDDOpt, isErrorTableWriteUnificationEnabled);
        totalSuccessfulRecords.set(counts.getTotalSuccessfulRecords());
        log.info("instantTime={}, totalRecords={}, totalErrorRecords={}, totalSuccessfulRecords={}",
            instantTime, counts.getTotalRecords(), counts.getTotalErrorRecords(),
            counts.getTotalSuccessfulRecords());
        if (counts.getTotalRecords() == 0) {
          log.info("No new data, perform empty commit.");
        }
        // Step 2: Commit the error table BEFORE running validators or the write-error gate.
        // Error records captured here are a genuine artifact of the write attempt and should
        // survive even when a validator later blocks the data-table commit (otherwise the
        // operator loses the captured errors and the next run has nothing to triage against).
        // Latent design quirk (preserved from HSWSV): if error-table commit succeeds and any
        // subsequent step fails (Step 3 validator including the offset validator, Step 4 gate,
        // or writeClient.commit), the error table will have a committed instant for a data-table
        // instant that never lands. Downstream consumers of the error table should tolerate this
        // divergence.
        if (errorTableWriter.isPresent()) {
          boolean errorTableSuccess = ErrorTableCommitter.commit(errorTableWriter.get(),
              errorTableWriteStatusRDDOpt, isErrorTableWriteUnificationEnabled, instantTime,
              latestCommittedInstant);
          if (!errorTableSuccess) {
            switch (errorWriteFailureStrategy) {
              case ROLLBACK_COMMIT:
                // Roll back the inflight data-table instant so it doesn't leak under LAZY
                // failed-writes cleanup policy (preserves HSWSV behavior).
                throw rolledBack(instantTime, new HoodieStreamerWriteException("Error table commit failed for instant " + instantTime));
              case LOG_ERROR:
                log.error("Error table write failed for instant {}", instantTime);
                break;
              default:
                throw new HoodieStreamerWriteException("Write failure strategy not implemented for " + errorWriteFailureStrategy);
            }
          }
        }

        // Step 3: Run user-configured pre-commit validators (offset, custom, and the opt-in
        // SparkWriteErrorValidator). Validators are intentionally stronger than commitOnErrors
        // — a failure here aborts the data-table commit regardless of the gate in Step 4.
        // Roll back the inflight data-table instant on validation failure so it doesn't leak
        // under LAZY failed-writes cleanup policy (consistent with Step 2 ROLLBACK_COMMIT and
        // the Step 4 gate below). Error-table records already committed in Step 2 are preserved
        // by design — see Step 2's latent-quirk note.
        if (validatorsConfigured) {
          try {
            SparkStreamerValidatorUtils.runValidators(props, instantTime, writeStatuses,
                checkpointCommitMetadata, metaClient);
          } catch (HoodieValidationException e) {
            log.error("Pre-commit validators failed for instant {}", instantTime, e);
            throw rolledBack(instantTime, new HoodieStreamerWriteException("Pre-commit validators failed for instant " + instantTime, e));
          }
        }

        // Step 4: Apply the legacy HSWSV write-error gate.
        //   commitOnErrors=false (default): any error -> log top N + fail.
        //   commitOnErrors=true:            log a warning, proceed to commit.
        // This gate is redundant with SparkWriteErrorValidator when that validator is configured
        // with failure.policy=FAIL — both will reject the same commits. The redundancy is
        // intentional: the gate preserves HSWSV's default behavior for users who do not configure
        // any validators, while the validator gives users running multiple validators a unified
        // failure-policy story.
        if (counts.hasErrors()) {
          if (cfg.commitOnErrors) {
            log.warn("Some records failed to be merged but forcing commit since commitOnErrors set. Errors/Total={}/{}",
                counts.getTotalErrorRecords(), counts.getTotalRecords());
          } else {
            log.error("Delta Sync found errors when writing. Errors/Total={}/{}",
                counts.getTotalErrorRecords(), counts.getTotalRecords());
            WriteErrorReporter.logTopErrors(writeStatuses);
            // Roll back the inflight data-table instant so it doesn't leak under LAZY
            // failed-writes cleanup policy (preserves HSWSV behavior).
            throw rolledBack(instantTime, new HoodieStreamerWriteException("Commit " + instantTime + " has write errors and commitOnErrors=false"));
          }
        }

        // Step 5: Commit. No WriteStatusValidator callback — all checks are above. A refusal from the transformer's
        // pre-commit propagates out of the commit after it released the commit lock, and is rolled back like Steps 2-4.
        try {
          success = writeClient.commit(instantTime, writeStatusRDD, Option.of(checkpointCommitMetadata),
              commitActionType, partitionToReplacedFileIds, transformerPreCommit(instantTime));
        } catch (HoodiePreCommitRefusalException e) {
          log.error("Transformer refused commit {}", instantTime, e);
          throw rolledBack(instantTime, e);
        }
      } finally {
        if (shouldUnpersist) {
          writeStatusRDD.unpersist();
        }
      }
      releaseResourcesInvoked = true;
      if (success) {
        log.info("Commit {} successful!", instantTime);
        this.formatAdapter.getSource().onCommit(inputBatch.getCheckpointForNextBatch() != null
            ? inputBatch.getCheckpointForNextBatch().getCheckpointKey() : null);
        // A successful return can also mean that an empty commit was skipped. Notify only a durable completed instant.
        notifyTransformerOfCommit(metaClient, instantTime, startedBeforeTransformer);
        // Schedule compaction if needed
        if (cfg.isAsyncCompactionEnabled()) {
          scheduledCompactionInstant = writeClient.scheduleCompaction(Option.empty());
        }

        if ((totalSuccessfulRecords.get() > 0) || cfg.forceEmptyMetaSync) {
          runMetaSync();
        } else {
          log.info("Not running metaSync totalSuccessfulRecords={}", totalSuccessfulRecords.get());
        }
      } else {
        log.info("Commit {} failed!", instantTime);
        throw new HoodieStreamerWriteException("Commit " + instantTime + " failed!");
      }

      long overallTimeNanos = overallTimerContext != null ? overallTimerContext.stop() : 0;

      // Send DeltaStreamer Metrics
      metrics.updateStreamerMetrics(overallTimeNanos);
      return Pair.of(scheduledCompactionInstant, writeStatusRDD);
    } finally {
      if (!releaseResourcesInvoked) {
        releaseResources(instantTime);
      }
    }
  }

  Map<String, String> extractCheckpointMetadata(InputBatch inputBatch, TypedProperties props, int versionCode, HoodieStreamer.Config cfg) {
    // If checkpoint force skip is enabled, return empty map
    if (getBooleanWithAltKeys(props, CHECKPOINT_FORCE_SKIP)) {
      return Collections.emptyMap();
    }

    // If we have a next checkpoint batch, use its metadata
    if (inputBatch.getCheckpointForNextBatch() != null) {
      return inputBatch.getCheckpointForNextBatch()
          .getCheckpointCommitMetadata(cfg.checkpoint, cfg.ignoreCheckpoint);
    }

    // Otherwise create new checkpoint based on version
    Checkpoint checkpoint = shouldTargetCheckpointV2(versionCode, cfg.sourceClassName)
        ? new StreamerCheckpointV2((String) null) : createCheckpoint((String) null);

    return checkpoint.getCheckpointCommitMetadata(cfg.checkpoint, cfg.ignoreCheckpoint);
  }

  /**
   * Try to start a new commit.
   * <p>
   * Exception will be thrown if it failed in 2 tries.
   *
   * @return Instant time of the commit
   */
  private String startCommit(HoodieTableMetaClient metaClient, boolean retryEnabled) {
    final int maxRetries = 2;
    int retryNum = 1;
    RuntimeException lastException = null;
    while (retryNum <= maxRetries) {
      try {
        String commitActionType = CommitUtils.getCommitActionType(cfg.operation, HoodieTableType.valueOf(cfg.tableType));
        return writeClient.startCommit(commitActionType, metaClient);
      } catch (IllegalArgumentException ie) {
        lastException = ie;
        if (!retryEnabled) {
          throw ie;
        }
        log.error("Got error trying to start a new commit. Retrying after sleeping for a sec", ie);
        retryNum++;
        try {
          Thread.sleep(1000);
        } catch (InterruptedException e) {
          // No-Op
        }
      }
    }
    throw lastException;
  }

  private WriteClientWriteResult writeToSink(InputBatch inputBatch, String instantTime, boolean useRowWriter, HoodieTableMetaClient metaClient) {
    WriteClientWriteResult writeClientWriteResult = null;

    if (useRowWriter) {
      Dataset<Row> df = (Dataset<Row>) inputBatch.getBatch().orElseGet(() -> hoodieSparkContext.getSqlContext().emptyDataFrame());
      HoodieWriteConfig hoodieWriteConfig = prepareHoodieConfigForRowWriter(inputBatch.getSchemaProvider().getTargetHoodieSchema());
      BaseDatasetBulkInsertCommitActionExecutor executor = new HoodieStreamerDatasetBulkInsertCommitActionExecutor(hoodieWriteConfig, writeClient, instantTime);
      writeClientWriteResult = new WriteClientWriteResult(executor.execute(df, !HoodieStreamerUtils.getPartitionColumns(props).isEmpty()).getWriteStatuses());
    } else {
      metaClient = HoodieTableMetaClient.reload(metaClient);
      TypedProperties mergeProps = ConfigUtils.getMergeProps(props, metaClient.getTableConfig());
      HoodieRecordType recordType = createRecordMerger(mergeProps).getRecordType();
      Option<JavaRDD<HoodieRecord>> recordsOption = HoodieStreamerUtils.createHoodieRecords(cfg, mergeProps, inputBatch.getBatch(), inputBatch.getSchemaProvider(),
          recordType, autoGenerateRecordKeys, instantTime, errorTableWriter, metaClient.getTableConfig());
      JavaRDD<HoodieRecord> records = recordsOption.orElseGet(() -> hoodieSparkContext.emptyRDD());
      // filter dupes if needed
      if (cfg.filterDupes) {
        records = DataSourceUtils.handleDuplicates(hoodieSparkContext, records, writeClient.getConfig(), false);
      }

      HoodieWriteResult writeResult = null;
      switch (cfg.operation) {
        case INSERT:
          writeClientWriteResult = new WriteClientWriteResult(writeClient.insert(records, instantTime));
          break;
        case UPSERT:
          writeClientWriteResult = new WriteClientWriteResult(writeClient.upsert(records, instantTime));
          break;
        case BULK_INSERT:
          writeClientWriteResult = new WriteClientWriteResult(writeClient.bulkInsert(records, instantTime, createUserDefinedBulkInsertPartitioner(writeClient.getConfig())));
          break;
        case INSERT_OVERWRITE:
          writeResult = writeClient.insertOverwrite(records, instantTime);
          writeClientWriteResult = new WriteClientWriteResult(writeResult.getWriteStatuses());
          writeClientWriteResult.setPartitionToReplacedFileIds(writeResult.getPartitionToReplaceFileIds());
          break;
        case INSERT_OVERWRITE_TABLE:
          writeResult = writeClient.insertOverwriteTable(records, instantTime);
          writeClientWriteResult = new WriteClientWriteResult(writeResult.getWriteStatuses());
          writeClientWriteResult.setPartitionToReplacedFileIds(writeResult.getPartitionToReplaceFileIds());
          break;
        case DELETE:
          JavaRDD<HoodieKey> keysToDelete = records.map(HoodieRecord::getKey);
          writeClientWriteResult = new WriteClientWriteResult(writeClient.delete(keysToDelete, instantTime));
          break;
        case DELETE_PARTITION:
          List<String> partitions = records.map(record -> record.getPartitionPath()).distinct().collect();
          writeResult = writeClient.deletePartitions(partitions, instantTime);
          writeClientWriteResult = new WriteClientWriteResult(writeResult.getWriteStatuses());
          writeClientWriteResult.setPartitionToReplacedFileIds(writeResult.getPartitionToReplaceFileIds());
          break;
        default:
          throw new HoodieStreamerException("Unknown operation : " + cfg.operation);
      }
    }
    return writeClientWriteResult;
  }

  private String getSyncClassShortName(String syncClassName) {
    return syncClassName.substring(syncClassName.lastIndexOf(".") + 1);
  }

  public void runMetaSync() {
    Set<String> syncClientToolClasses = Arrays.stream(cfg.syncClientToolClassNames.split(",")).collect(Collectors.toSet());
    // for backward compatibility
    if (cfg.enableHiveSync) {
      cfg.enableMetaSync = true;
      syncClientToolClasses.add(HiveSyncTool.class.getName());
      log.info("When set --enable-hive-sync will use HiveSyncTool for backward compatibility");
    }
    if (cfg.enableMetaSync && !syncClientToolClasses.isEmpty()) {
      log.debug("[MetaSync] Starting sync");
      HoodieTableMetaClient metaClient;
      try {
        metaClient = initializeMetaClient();
      } catch (IOException ex) {
        throw new HoodieIOException("Failed to load meta client", ex);
      }
      FileSystem fs = HadoopFSUtils.getFs(cfg.targetBasePath, hoodieSparkContext.hadoopConfiguration());

      TypedProperties metaProps = new TypedProperties();
      metaProps.putAll(props);
      metaProps.putAll(writeClient.getConfig().getProps());
      if (props.getBoolean(HIVE_SYNC_BUCKET_SYNC.key(), HIVE_SYNC_BUCKET_SYNC.defaultValue())) {
        metaProps.put(HIVE_SYNC_BUCKET_SYNC_SPEC.key(), HiveSyncConfig.getBucketSpec(props.getString(HoodieIndexConfig.BUCKET_INDEX_HASH_FIELD.key()),
            props.getInteger(HoodieIndexConfig.BUCKET_INDEX_NUM_BUCKETS.key())));
      }
      // Pass remote file system view properties to meta sync if present
      if (writeClient.getConfig().getViewStorageConfig() != null) {
        metaProps.putAll(writeClient.getConfig().getViewStorageConfig().getProps());
      }

      Map<String, HoodieException> failedMetaSyncs = new HashMap<>();
      for (String impl : syncClientToolClasses) {
        if (impl.trim().isEmpty()) {
          log.warn("Cannot run MetaSync with empty class name");
          continue;
        }

        Timer.Context syncContext = metrics.getMetaSyncTimerContext();
        Option<HoodieMetaSyncException> metaSyncException = Option.empty();
        try {
          SyncUtilHelpers.runHoodieMetaSync(impl.trim(), metaProps, conf, fs, cfg.targetBasePath, cfg.baseFileFormat, Option.of(metaClient));
        } catch (HoodieMetaSyncException e) {
          metaSyncException = Option.of(e);
        }
        logMetaSync(impl, syncContext, failedMetaSyncs,  metaSyncException);
      }
      if (!failedMetaSyncs.isEmpty()) {
        throw getHoodieMetaSyncException(failedMetaSyncs);
      }
    }
  }

  private void logMetaSync(String impl, Timer.Context syncContext, Map<String, HoodieException> failedMetaSyncs, Option<HoodieMetaSyncException> metaSyncException) {
    long metaSyncTimeNanos = syncContext != null ? syncContext.stop() : 0;
    metrics.updateStreamerMetaSyncMetrics(getSyncClassShortName(impl), metaSyncTimeNanos);
    long timeMs = metaSyncTimeNanos / 1000000L;
    String timeString = String.format("and took %d s %d ms ", timeMs / 1000L, timeMs % 1000L);
    if (metaSyncException.isPresent()) {
      log.error("[MetaSync] SyncTool class {} failed with exception {} {}", impl.trim(), metaSyncException.get(), timeString);
      failedMetaSyncs.put(impl, metaSyncException.get());
    } else {
      log.info("[MetaSync] SyncTool class {} completed successfully {}", impl.trim(), timeString);
    }
  }

  /**
   * Note that depending on configs and source-type, schemaProvider could either be eagerly or lazily created.
   * SchemaProvider creation is a precursor to HoodieWriteClient and AsyncCompactor creation. This method takes care of
   * this constraint.
   */
  private void setupWriteClient(Option<JavaRDD<HoodieRecord>> recordsOpt, HoodieTableMetaClient metaClient) throws IOException {
    if (null != schemaProvider) {
      HoodieSchema sourceSchema = schemaProvider.getSourceHoodieSchema();
      HoodieSchema targetSchema = schemaProvider.getTargetHoodieSchema();
      reInitWriteClient(sourceSchema, targetSchema, recordsOpt, metaClient);
    }
  }

  private void reInitWriteClient(HoodieSchema sourceSchema, HoodieSchema targetSchema, Option<JavaRDD<HoodieRecord>> recordsOpt, HoodieTableMetaClient metaClient) throws IOException {
    log.info("Setting up new Hoodie Write Client");
    if (HoodieStreamerUtils.isDropPartitionColumns(props)) {
      targetSchema = org.apache.hudi.common.schema.HoodieSchemaUtils.removeFields(targetSchema, HoodieStreamerUtils.getPartitionColumns(props));
    }
    final Pair<HoodieWriteConfig, HoodieSchema> initialWriteConfigAndSchema = getHoodieClientConfigAndWriterSchema(targetSchema, true, metaClient);
    final HoodieWriteConfig initialWriteConfig = initialWriteConfigAndSchema.getLeft();
    registerAvroSchemas(sourceSchema, initialWriteConfigAndSchema.getRight());
    final HoodieWriteConfig writeConfig = SparkSampleWritesUtils
        .getWriteConfigWithRecordSizeEstimate(hoodieSparkContext.jsc(), recordsOpt, initialWriteConfig)
        .orElse(initialWriteConfig);
    replaceWriteClient(writeConfig, metaClient);
  }

  /**
   * Closes the current write client, if any, and creates one with {@code writeConfig}. The new client keeps the heartbeat of
   * an instant started before the transformer: closing the old one stopped its refresh, and the commit fails on an expired
   * heartbeat.
   */
  private void replaceWriteClient(HoodieWriteConfig writeConfig, HoodieTableMetaClient metaClient) throws IOException {
    if (writeConfig.isEmbeddedTimelineServerEnabled()) {
      if (!embeddedTimelineService.isPresent()) {
        embeddedTimelineService = Option.of(EmbeddedTimelineServerHelper.createEmbeddedTimelineService(hoodieSparkContext, writeConfig));
      } else {
        EmbeddedTimelineServerHelper.updateWriteConfigWithTimelineServer(embeddedTimelineService.get(), writeConfig);
      }
    }

    KeyGenUtils.recordComplexKeygenEncodingIfMissing(metaClient, writeConfig);
    SparkRDDWriteClient previousWriteClient = writeClient;
    writeClient = new SparkRDDWriteClient<>(hoodieSparkContext, writeConfig, embeddedTimelineService);
    // Switch the async table services before closing the previous client, so new runs use the new client. The switch
    // does not wait for an active run; a run still using the previous client may fail once it is closed, and that
    // failure stops ingestion with its cause.
    try {
      onInitializingHoodieWriteClient.apply(writeClient);
    } finally {
      if (previousWriteClient != null) {
        previousWriteClient.close();
      }
    }
    if (instantStartedBeforeTransformer.isPresent() && writeConfig.getFailedWritesCleanPolicy().isLazy()) {
      // startCommit started the heartbeat only under LAZY failed-writes cleaning
      writeClient.getHeartbeatClient().start(instantStartedBeforeTransformer.get());
    }
  }

  protected void releaseResources(String instantTime) {
    // if commitStats is not invoked, lets release resources from StreamSync layer so that we close all corresponding resources like stopping heart beats for failed writes.
    writeClient.releaseResources(instantTime);
  }

  /**
   * Helper to construct Write Client config without a schema.
   */
  private HoodieWriteConfig getHoodieClientConfig() {
    return getHoodieClientConfigAndWriterSchema(null, false, null).getLeft();
  }

  /**
   * Helper to construct Write Client config.
   *
   * @param schema initial writer schema. If null or Avro Null type, the schema will be fetched from previous commit metadata for the table.
   * @param requireSchemaInConfig whether the schema should be present in the config. This is an optimization to avoid fetching schema from previous commits if not needed.
   *
   * @return Pair of HoodieWriteConfig and writer schema.
   */
  private Pair<HoodieWriteConfig, HoodieSchema> getHoodieClientConfigAndWriterSchema(HoodieSchema schema, boolean requireSchemaInConfig, HoodieTableMetaClient metaClient) {
    final boolean combineBeforeUpsert = true;

    // NOTE: Provided that we're injecting combined properties
    //       (from {@code props}, including CLI overrides), there's no
    //       need to explicitly set up some configuration aspects that
    //       are based on these (for ex Clustering configuration)
    HoodieWriteConfig.Builder builder =
        HoodieWriteConfig.newBuilder()
            .withPath(cfg.targetBasePath)
            .combineInput(cfg.filterDupes, combineBeforeUpsert)
            .withCompactionConfig(
                HoodieCompactionConfig.newBuilder()
                    .withInlineCompaction(cfg.isInlineCompactionEnabled())
                    .build()
            )
            .withRecordMergeMode(cfg.recordMergeMode)
            .withRecordMergeImplClasses(cfg.recordMergeImplClasses)
            .forTable(cfg.targetTableName)
            .withProps(props);
    if (startsInstantBeforeTransformer()) {
      builder.withAllowMultiWriteOnSameInstant(true);
    }
    // Merge strategy id can be NULL.
    if (!StringUtils.isNullOrEmpty(cfg.recordMergeStrategyId)) {
      builder.withRecordMergeStrategyId(cfg.recordMergeStrategyId);
    }

    if (metaClient != null) {
      // NOTE: hoodie.meta.fields.mode is deliberately *not* folded in here. It is a table property, and
      // BaseHoodieWriteClient#validateAgainstTableProperties owns the rule for every engine: a writer
      // that states neither meta-field property inherits the table's mode, and one that states either is
      // compared and rejected on mismatch. Inheriting here as well would pre-empt that comparison — a
      // restart passing only hoodie.populate.meta.fields would silently adopt the table's mode instead
      // of being told its setting conflicts.
      HoodieTableConfig tableConfig = metaClient.getTableConfig();
      // After upgrade to table version 9 with MySqlDebeziumAvroPayload, ordering fields are changed from
      // `_event_seq` to `_event_bin_file,_event_pos`. The logic here ensures that deltastreamer config is updated
      // if it points to older ordering field `_event_seq`.
      if (tableConfig.getTableVersion().greaterThanOrEquals(HoodieTableVersion.NINE) && tableConfig.getLegacyPayloadClass().equals(MySqlDebeziumAvroPayload.class.getCanonicalName())
          && cfg.sourceOrderingFields.equals(DebeziumConstants.ADDED_SEQ_COL_NAME)) {
        cfg.sourceOrderingFields = MySqlDebeziumAvroPayload.ORDERING_FIELDS;
      } else if (tableConfig.getOrderingFieldsStr().isPresent() && !StringUtils.isNullOrEmpty(cfg.sourceOrderingFields)
          && !tableConfig.getOrderingFieldsStr().orElse("").equals(cfg.sourceOrderingFields)) {
        throw new HoodieValidationException(String.format("Configured ordering fields: %s do not match table ordering fields: %s", cfg.sourceOrderingFields, tableConfig.getOrderingFields()));
      }
    }
    HoodiePayloadConfig.Builder payloadConfigBuilder =
        HoodiePayloadConfig.newBuilder().withPayloadOrderingFields(cfg.sourceOrderingFields);
    // Payload class can be NULL.
    if (!StringUtils.isNullOrEmpty(cfg.payloadClassName)) {
      payloadConfigBuilder.withPayloadClass(cfg.payloadClassName);
    }
    builder.withPayloadConfig(payloadConfigBuilder.build());

    // If schema is required in the config, we need to handle the case where the target schema is null and should be fetched from previous commits
    final HoodieSchema returnSchema;
    if (requireSchemaInConfig) {
      returnSchema = getSchemaForWriteConfig(schema, metaClient);
      builder.withSchema(returnSchema.toString());
    } else {
      returnSchema = schema;
    }

    HoodieWriteConfig config = builder.build();

    if (config.writeCommitCallbackOn()) {
      // set default value for {@link HoodieWriteCommitKafkaCallbackConfig} if needed.
      if (HoodieWriteCommitKafkaCallback.class.getName().equals(config.getCallbackClass())) {
        HoodieWriteCommitKafkaCallbackConfig.setCallbackKafkaConfigIfNeeded(config);
      }

      // set default value for {@link HoodieWriteCommitPulsarCallbackConfig} if needed.
      if (HoodieWriteCommitPulsarCallback.class.getName().equals(config.getCallbackClass())) {
        HoodieWriteCommitPulsarCallbackConfig.setCallbackPulsarConfigIfNeeded(config);
      }
    }

    HoodieClusteringConfig clusteringConfig = HoodieClusteringConfig.from(props);

    // Validate what deltastreamer assumes of write-config to be really safe
    ValidationUtils.checkArgument(config.inlineCompactionEnabled() == cfg.isInlineCompactionEnabled(),
        String.format("%s should be set to %s", INLINE_COMPACT.key(), cfg.isInlineCompactionEnabled()));
    ValidationUtils.checkArgument(config.inlineClusteringEnabled() == clusteringConfig.isInlineClusteringEnabled(),
        String.format("%s should be set to %s", INLINE_CLUSTERING.key(), clusteringConfig.isInlineClusteringEnabled()));
    ValidationUtils.checkArgument(config.isAsyncClusteringEnabled() == clusteringConfig.isAsyncClusteringEnabled(),
        String.format("%s should be set to %s", ASYNC_CLUSTERING_ENABLE.key(), clusteringConfig.isAsyncClusteringEnabled()));
    ValidationUtils.checkArgument(config.shouldCombineBeforeInsert() == cfg.filterDupes,
        String.format("%s should be set to %s", COMBINE_BEFORE_INSERT.key(), cfg.filterDupes));
    ValidationUtils.checkArgument(config.shouldCombineBeforeUpsert(),
        String.format("%s should be set to %s", COMBINE_BEFORE_UPSERT.key(), combineBeforeUpsert));
    return Pair.of(config, returnSchema);
  }

  private HoodieSchema getSchemaForWriteConfig(HoodieSchema targetSchema, HoodieTableMetaClient metaClient) {
    HoodieSchema newWriteSchema = targetSchema;
    try {
      // check if targetSchema is equal to NULL schema
      HoodieSchema nullSchema = HoodieSchema.NULL_SCHEMA;
      if (targetSchema == null || (HoodieSchemaCompatibility.areSchemasCompatible(targetSchema, nullSchema) && HoodieSchemaCompatibility.areSchemasCompatible(nullSchema, targetSchema))) {
        // target schema is null. fetch schema from commit metadata and use it
        int totalCompleted = metaClient.getActiveTimeline().getCommitsTimeline().filterCompletedInstants().countInstants();
        if (totalCompleted > 0) {
          TableSchemaResolver schemaResolver = new TableSchemaResolver(metaClient);
          Option<HoodieSchema> tableSchema = schemaResolver.getTableSchemaIfPresent(false);
          if (tableSchema.isPresent()) {
            newWriteSchema = tableSchema.get();
          } else {
            log.warn("Could not fetch schema from table. Falling back to using target schema from schema provider");
          }
        }
      }
      return newWriteSchema;
    } catch (Exception e) {
      throw new HoodieSchemaFetchException("Failed to fetch schema from table", e);
    }
  }

  /**
   * Register Avro Schemas.
   *
   * @param sourceSchema Source Schema
   * @param targetSchema Target Schema
   */
  private void registerAvroSchemas(HoodieSchema sourceSchema, HoodieSchema targetSchema) {
    // register the schemas, so that shuffle does not serialize the full schemas
    List<HoodieSchema> schemas = new ArrayList<>(2);
    if (sourceSchema != null) {
      schemas.add(sourceSchema);
    }
    if (targetSchema != null) {
      schemas.add(targetSchema);
    }
    if (!schemas.isEmpty()) {
      log.debug("Registering Schema: {}", schemas);
      // Use the underlying spark context in case the java context is changed during runtime
      hoodieSparkContext.getJavaSparkContext().sc().getConf()
          .registerAvroSchemas(JavaScalaConverters.convertJavaListToScalaList(schemas.stream().map(HoodieSchema::toAvroSchema).collect(Collectors.toList())).toList());
    }
  }

  /**
   * Close all resources.
   */
  @Override
  public void close() {
    try (InstantAwareTransformer closeTransformer = transformerClosed.compareAndSet(false, true) ? instantAwareTransformer().orElse(null) : null) {
      if (writeClient != null) {
        writeClient.close();
        writeClient = null;
      }

      if (formatAdapter != null) {
        formatAdapter.close();
      }

      log.info("Shutting down embedded timeline server");
      if (embeddedTimelineService.isPresent()) {
        embeddedTimelineService.get().stopForBasePath(cfg.targetBasePath);
      }

      if (metrics != null) {
        metrics.shutdown();
      }
    }
  }

  /**
   * Schedule clustering.
   * Called from {@link HoodieStreamer} when async clustering is enabled.
   *
   * @return Requested clustering instant.
   */
  public Option<String> getClusteringInstantOpt() {
    if (writeClient != null) {
      return writeClient.scheduleClustering(Option.empty());
    } else {
      return Option.empty();
    }
  }

  private Option<String> getLatestCommittedInstant() {
    try {
      // If timelineLayout version changes, initialize the meta client again.
      if (commitsTimelineOpt.get().getTimelineLayoutVersion() != writeClient.getConfig().getWriteVersion().getTimelineLayoutVersion()) {
        initializeMetaClientAndRefreshTimeline();
      }
      return getLatestInstantWithValidCheckpointInfo(commitsTimelineOpt);
    } catch (IOException e) {
      throw new HoodieIOException("Failed to load meta client", e);
    }
  }

  @Getter
  class WriteClientWriteResult {

    @Setter
    private Map<String, List<String>> partitionToReplacedFileIds = Collections.emptyMap();
    private final JavaRDD<WriteStatus> writeStatusRDD;

    public WriteClientWriteResult(JavaRDD<WriteStatus> writeStatusRDD) {
      this.writeStatusRDD = writeStatusRDD;
    }
  }

  /**
   * Sums {@link WriteStatus#getTotalRecords()} and {@link WriteStatus#getTotalErrorRecords()} over the
   * given RDD in a single Spark action, returned as a {@code (totalRecords, totalErroredRecords)} tuple.
   *
   * <p>{@code aggregate} (not {@code reduce}) is used so a 0-partition RDD returns {@code (0L, 0L)}
   * instead of raising {@code UnsupportedOperationException}; the mutable {@code long[2]} accumulator
   * avoids per-record allocations.
   */
  @VisibleForTesting
  static Tuple2<Long, Long> sumRecordAndErrorCounts(JavaRDD<WriteStatus> writeStatuses) {
    long[] counts = writeStatuses.aggregate(
        new long[]{0L, 0L},
        (acc, status) -> {
          acc[0] += status.getTotalRecords();
          acc[1] += status.getTotalErrorRecords();
          return acc;
        },
        (left, right) -> {
          left[0] += right[0];
          left[1] += right[1];
          return left;
        });
    return new Tuple2<>(counts[0], counts[1]);
  }
}
