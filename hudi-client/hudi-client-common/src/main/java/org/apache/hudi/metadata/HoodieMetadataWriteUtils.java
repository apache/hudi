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

package org.apache.hudi.metadata;

import org.apache.hudi.avro.model.HoodieMetadataColumnStats;
import org.apache.hudi.avro.model.HoodieMetadataRecord;
import org.apache.hudi.client.FailOnFirstErrorWriteStatus;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.config.HoodieReaderConfig;
import org.apache.hudi.common.config.HoodieStorageConfig;
import org.apache.hudi.common.config.HoodieTableServiceManagerConfig;
import org.apache.hudi.common.config.RecordMergeMode;
import org.apache.hudi.common.config.metrics.HoodieMetricsConfig;
import org.apache.hudi.common.config.metrics.HoodieMetricsDatadogConfig;
import org.apache.hudi.common.config.metrics.HoodieMetricsGraphiteConfig;
import org.apache.hudi.common.config.metrics.HoodieMetricsJmxConfig;
import org.apache.hudi.common.config.metrics.HoodieMetricsM3Config;
import org.apache.hudi.common.config.metrics.HoodieMetricsPrometheusConfig;
import org.apache.hudi.common.data.HoodieBroadcast;
import org.apache.hudi.common.data.HoodieBroadcastScope;
import org.apache.hudi.common.data.HoodieListData;
import org.apache.hudi.common.data.HoodiePairData;
import org.apache.hudi.common.engine.HoodieEngineContext;
import org.apache.hudi.common.engine.HoodieLocalEngineContext;
import org.apache.hudi.common.engine.TaskContextSupplier;
import org.apache.hudi.common.fs.ConsistencyGuardConfig;
import org.apache.hudi.common.fs.FSUtils;
import org.apache.hudi.common.model.ActionType;
import org.apache.hudi.common.model.HoodieAvroRecordMerger;
import org.apache.hudi.common.model.HoodieBaseFile;
import org.apache.hudi.common.model.HoodieCleaningPolicy;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.HoodieFailedWritesCleaningPolicy;
import org.apache.hudi.common.model.HoodieFileFormat;
import org.apache.hudi.common.model.HoodieIndexDefinition;
import org.apache.hudi.common.model.HoodieLogFile;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieRecordMerger;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.HoodieWriteStat;
import org.apache.hudi.common.model.WriteConcurrencyMode;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaUtils;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.HoodieTableVersion;
import org.apache.hudi.common.table.log.HoodieLogFormat;
import org.apache.hudi.common.table.log.HoodieLogFormatWriter;
import org.apache.hudi.common.table.log.NativeLogFooterMetadata;
import org.apache.hudi.common.table.log.block.HoodieDeleteBlock;
import org.apache.hudi.common.table.log.block.HoodieLogBlock.HeaderMetadataType;
import org.apache.hudi.common.table.marker.MarkerType;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.view.FileSystemViewManager;
import org.apache.hudi.common.table.view.FileSystemViewStorageType;
import org.apache.hudi.common.table.view.SpillableMapBasedFileSystemView;
import org.apache.hudi.common.table.view.SyncableFileSystemView;
import org.apache.hudi.common.util.Functions;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.ValidationUtils;
import org.apache.hudi.common.util.VisibleForTesting;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.config.HoodieArchivalConfig;
import org.apache.hudi.config.HoodieCleanConfig;
import org.apache.hudi.config.HoodieCompactionConfig;
import org.apache.hudi.config.HoodieLockConfig;
import org.apache.hudi.config.HoodiePayloadConfig;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.core.io.storage.HoodieFileWriter;
import org.apache.hudi.core.io.storage.HoodieFileWriterFactory;
import org.apache.hudi.core.transaction.lock.InProcessLockProvider;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.exception.HoodieMetadataException;
import org.apache.hudi.metadata.stats.HoodieColumnRangeMetadata;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.StoragePathInfo;
import org.apache.hudi.table.HoodieTable;
import org.apache.hudi.table.action.compact.CompactionTriggerStrategy;
import org.apache.hudi.table.action.compact.strategy.UnBoundedCompactionStrategy;
import org.apache.hudi.util.CommonClientUtils;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.hudi.common.config.HoodieMetadataConfig.DEFAULT_METADATA_ASYNC_CLEAN;
import static org.apache.hudi.common.config.HoodieMetadataConfig.DEFAULT_METADATA_CLEANER_COMMITS_RETAINED;
import static org.apache.hudi.common.config.HoodieMetadataConfig.DEFAULT_METADATA_POPULATE_META_FIELDS;
import static org.apache.hudi.common.model.LogExtensions.DATA_LOG_EXTENSION;
import static org.apache.hudi.common.util.StringUtils.nonEmpty;
import static org.apache.hudi.common.util.ValidationUtils.checkState;
import static org.apache.hudi.metadata.HoodieTableMetadata.METADATA_TABLE_NAME_SUFFIX;
import static org.apache.hudi.metadata.HoodieTableMetadataUtil.PARTITION_NAME_COLUMN_STATS;

/**
 * Metadata table write utils.
 */
@Slf4j
public class HoodieMetadataWriteUtils {

  /**
   * Number of written partitions whose files to read column stats of are computed together.
   */
  private static final int FILES_TO_FETCH_COLUMN_STATS_PARTITION_BATCH_SIZE = 1000;

  // Virtual keys support for metadata table. This Field is
  // from the metadata payload schema.
  public static final String RECORD_KEY_FIELD_NAME = HoodieMetadataPayload.KEY_FIELD_NAME;

  // MDT writes are always prepped. Hence, insert and upsert shuffle parallelism are not important to be configured. Same for delete
  // parallelism as deletes are not used.
  // The finalize, cleaner and rollback tasks will operate on each fileGroup so their parallelism should be as large as the total file groups.
  // But it's not possible to accurately get the file group count here so keeping these values large enough. This parallelism would
  // any ways be limited by the executor counts.
  private static final int MDT_DEFAULT_PARALLELISM = 512;

  // File groups in each partition are fixed at creation time and we do not want them to be split into multiple files
  // ever. Hence, we use a very large basefile size in metadata table. The actual size of the HFiles created will
  // eventually depend on the number of file groups selected for each partition (See estimateFileGroupCount function)
  private static final long MDT_MAX_HFILE_SIZE_BYTES = 10 * 1024 * 1024 * 1024L; // 10GB

  /**
   * Creates the initial empty log file for a metadata table file group so that the file group can be discovered by
   * the file-system view before any records are written to it. Native log format uses a zero-record HFile containing
   * the instant time and writer schema in its footer, while legacy inline log format uses an empty delete block.
   *
   * @param storage storage used to create the log file
   * @param parentPath metadata partition containing the file group
   * @param fileGroupFileId file ID of the metadata table file group
   * @param instantTime instant time used as the base commit time of the log file
   * @param taskContextSupplier task context supplier used by the native file writer
   * @param writeConfig metadata table write configuration
   */
  static void createEmptyFileGroupLogFile(HoodieStorage storage,
                                          StoragePath parentPath,
                                          String fileGroupFileId,
                                          String instantTime,
                                          TaskContextSupplier taskContextSupplier,
                                          HoodieWriteConfig writeConfig) throws IOException, InterruptedException {
    if (CommonClientUtils.shouldWriteNativeLogs(writeConfig)) {
      HoodieSchema writeSchema = HoodieSchemaUtils.createHoodieWriteSchema(
          writeConfig.getWriteSchema(), writeConfig.allowOperationMetadataField());
      StoragePath nativeLogPath = new StoragePath(parentPath, FSUtils.makeNativeLogFileName(
          fileGroupFileId,
          HoodieLogFormat.DEFAULT_WRITE_TOKEN,
          instantTime,
          HoodieLogFile.LOGFILE_BASE_VERSION,
          DATA_LOG_EXTENSION,
          HoodieFileFormat.HFILE));
      Map<HeaderMetadataType, String> footerHeader = new HashMap<>();
      footerHeader.put(HeaderMetadataType.INSTANT_TIME, instantTime);
      footerHeader.put(HeaderMetadataType.SCHEMA, writeSchema.toString());
      try (HoodieFileWriter<?> writer = HoodieFileWriterFactory.getFileWriter(
          instantTime,
          nativeLogPath,
          storage,
          writeConfig,
          writeSchema,
          taskContextSupplier,
          HoodieRecord.HoodieRecordType.AVRO)) {
        writer.addFooterMetadata(NativeLogFooterMetadata.toFooterMetadata(footerHeader));
      }
    } else {
      Map<HeaderMetadataType, String> blockHeader = Collections.singletonMap(HeaderMetadataType.INSTANT_TIME, instantTime);
      HoodieDeleteBlock block = new HoodieDeleteBlock(Collections.emptyList(), blockHeader);
      try (HoodieLogFormat.Writer writer = HoodieLogFormatWriter.builder()
          .withParentPath(parentPath)
          .withLogFileId(fileGroupFileId)
          .withInstantTime(instantTime)
          .withLogVersion(HoodieLogFile.LOGFILE_BASE_VERSION)
          .withFileSize(0L)
          .withSizeThreshold(writeConfig.getLogFileMaxSize())
          .withStorage(storage)
          .withLogWriteToken(HoodieLogFormat.DEFAULT_WRITE_TOKEN)
          .withTableVersion(writeConfig.getWriteVersion())
          .withFileExtension(HoodieLogFile.DELTA_EXTENSION)
          .build()) {
        writer.appendBlock(block);
      }
    }
  }

  /**
   * Create a {@code HoodieWriteConfig} to use for the Metadata Table.
   *
   * @param writeConfig                {@code HoodieWriteConfig} of the main dataset writer
   * @param failedWritesCleaningPolicy Cleaning policy on failed writes
   */
  @VisibleForTesting
  public static HoodieWriteConfig createMetadataWriteConfig(
      HoodieWriteConfig writeConfig, HoodieFailedWritesCleaningPolicy failedWritesCleaningPolicy,
      HoodieTableVersion datatableVersion) {
    String tableName = writeConfig.getTableName() + METADATA_TABLE_NAME_SUFFIX;
    WriteConcurrencyMode metadataWriteConcurrencyMode =
        WriteConcurrencyMode.valueOf(writeConfig.getMetadataConfig().getWriteConcurrencyMode());
    // Multi-writer on MDT is for separate table service execution; streaming writes are not compatible,
    // so force it off to avoid confusing config mismatch errors.
    boolean isStreamingWritesToMetadataEnabled = !metadataWriteConcurrencyMode.supportsMultiWriter()
        && writeConfig.isMetadataStreamingWritesEnabled(datatableVersion);

    WriteConcurrencyMode concurrencyMode;
    HoodieLockConfig lockConfig;
    if (metadataWriteConcurrencyMode.supportsMultiWriter()) {
      checkState(metadataWriteConcurrencyMode == writeConfig.getWriteConcurrencyMode(),
          "If multiwriter is used on metadata table, its concurrency mode (" + metadataWriteConcurrencyMode
              + ") must match the data table concurrency mode (" + writeConfig.getWriteConcurrencyMode() + ")");
      String lockProviderClass = writeConfig.getLockProviderClass();
      checkState(lockProviderClass != null,
          "Lock provider class must be set for data table to enable async executions of table services in metadata table");
      checkState(!InProcessLockProvider.isInProcessLockProvider(lockProviderClass),
          "InProcessLockProvider cannot be used for metadata table multi-writer mode as it does not support cross-process locking. "
              + "Configure a distributed lock provider on the data table.");
      concurrencyMode = metadataWriteConcurrencyMode;
      failedWritesCleaningPolicy = HoodieFailedWritesCleaningPolicy.LAZY;
      lockConfig = HoodieLockConfig.deriveLockConfigForDifferentTable(lockProviderClass, writeConfig);
    } else {
      if (isStreamingWritesToMetadataEnabled) {
        concurrencyMode = WriteConcurrencyMode.NON_BLOCKING_CONCURRENCY_CONTROL;
        lockConfig = HoodieLockConfig.newBuilder().withLockProvider(InProcessLockProvider.class).build();
        failedWritesCleaningPolicy = HoodieFailedWritesCleaningPolicy.LAZY;
      } else {
        concurrencyMode = WriteConcurrencyMode.SINGLE_WRITER;
        lockConfig = HoodieLockConfig.newBuilder().build();
      }
    }

    final long maxLogFileSizeBytes = writeConfig.getMetadataConfig().getMaxLogFileSize();
    // Borrow the cleaner policy from the main table and adjust the cleaner policy based on the main table's cleaner policy
    boolean shouldDeriveFromDataTableCleanPolicy = writeConfig.getMetadataConfig().shouldDeriveFromDataTableCleanPolicy();
    HoodieCleanConfig.Builder cleanConfigBuilder = HoodieCleanConfig.newBuilder()
        .withAsyncClean(DEFAULT_METADATA_ASYNC_CLEAN)
        .withAutoClean(false)
        .withCleanerParallelism(MDT_DEFAULT_PARALLELISM)
        .withFailedWritesCleaningPolicy(failedWritesCleaningPolicy)
        .withMaxCommitsBeforeCleaning(writeConfig.getCleanTriggerMaxCommits())
        .withCleanOptimizationWithLocalEngineEnabled(
            writeConfig.isCleanOptimizationWithLocalEngineEnabled());

    if (shouldDeriveFromDataTableCleanPolicy) {
      HoodieCleaningPolicy dataTableCleaningPolicy = writeConfig.getCleanerPolicy();
      cleanConfigBuilder.withCleanerPolicy(dataTableCleaningPolicy);
      if (HoodieCleaningPolicy.KEEP_LATEST_COMMITS.equals(dataTableCleaningPolicy)) {
        int retainCommits = (int) Math.max(DEFAULT_METADATA_CLEANER_COMMITS_RETAINED, writeConfig.getCleanerCommitsRetained() * 1.2);
        cleanConfigBuilder.retainCommits(retainCommits);
      } else if (HoodieCleaningPolicy.KEEP_LATEST_FILE_VERSIONS.equals(dataTableCleaningPolicy)) {
        int retainFileVersions = (int) Math.ceil(writeConfig.getCleanerFileVersionsRetained() * 1.2);
        cleanConfigBuilder.retainFileVersions(retainFileVersions);
      } else if (HoodieCleaningPolicy.KEEP_LATEST_BY_HOURS.equals(dataTableCleaningPolicy)) {
        int numHoursRetained = (int) Math.ceil(writeConfig.getCleanerHoursRetained() * 1.2);
        cleanConfigBuilder.cleanerNumHoursRetained(numHoursRetained);
      }
    } else {
      cleanConfigBuilder.withCleanerPolicy(HoodieCleaningPolicy.KEEP_LATEST_FILE_VERSIONS);
      cleanConfigBuilder.retainFileVersions(2);
    }

    // Create the write config for the metadata table by borrowing options from the main write config.
    HoodieWriteConfig.Builder builder = HoodieWriteConfig.newBuilder()
        .withEngineType(writeConfig.getEngineType())
        .withWriteTableVersion(writeConfig.getWriteVersion().versionCode())
        .withMergeAllowDuplicateOnInserts(false)
        .withConsistencyGuardConfig(ConsistencyGuardConfig.newBuilder()
            .withConsistencyCheckEnabled(writeConfig.getConsistencyGuardConfig().isConsistencyCheckEnabled())
            .withInitialConsistencyCheckIntervalMs(writeConfig.getConsistencyGuardConfig().getInitialConsistencyCheckIntervalMs())
            .withMaxConsistencyCheckIntervalMs(writeConfig.getConsistencyGuardConfig().getMaxConsistencyCheckIntervalMs())
            .withMaxConsistencyChecks(writeConfig.getConsistencyGuardConfig().getMaxConsistencyChecks())
            .build())
        .withMetadataConfig(HoodieMetadataConfig.newBuilder().enable(false)
            .withFileListingParallelism(writeConfig.getFileListingParallelism()).build())
        .withAvroSchemaValidate(false)
        .withEmbeddedTimelineServerEnabled(writeConfig.isEmbeddedTimelineServerEnabled())
        .withMarkersType(MarkerType.DIRECT.name())
        .withRollbackUsingMarkers(false)
        .withPath(HoodieTableMetadata.getMetadataTableBasePath(writeConfig.getBasePath()))
        .withSchema(HoodieMetadataRecord.getClassSchema().toString())
        .forTable(tableName)
        // we will trigger cleaning manually, to control the instant times
        .withCleanConfig(cleanConfigBuilder.build())
        // we will trigger archive manually, to ensure only regular writer invokes it
        .withArchivalConfig(HoodieArchivalConfig.newBuilder()
            .archiveCommitsWith(
                writeConfig.getMinCommitsToKeep() + 1, writeConfig.getMaxCommitsToKeep() + 1)
            .withAutoArchive(false)
            .build())
        // we will trigger compaction manually, to control the instant times
        .withCompactionConfig(HoodieCompactionConfig.newBuilder()
            .withInlineCompaction(false)
            .withMaxNumDeltaCommitsBeforeCompaction(writeConfig.getMetadataCompactDeltaCommitMax())
            // Compaction on metadata table is used as a barrier for archiving on main dataset and for validating the
            // deltacommits having corresponding completed commits. Therefore, we need to compact all fileslices of all
            // partitions together requiring UnBoundedCompactionStrategy.
            .withCompactionStrategy(new UnBoundedCompactionStrategy())
            // Check if log compaction is enabled, this is needed for tables with a lot of records.
            .withLogCompactionEnabled(writeConfig.isLogCompactionEnabledOnMetadata())
            // Below config is only used if isLogCompactionEnabled is set.
            .withLogCompactionBlocksThreshold(writeConfig.getMetadataLogCompactBlocksThreshold())
            .withInlineCompactionTriggerStrategy(CompactionTriggerStrategy.valueOf(writeConfig.getMetadataCompactionTriggerStrategy()))
            .withMaxDeltaSecondsBeforeCompaction(writeConfig.getMetadataMaxDeltaSecondsBeforeCompaction())
            .build())
        .withStorageConfig(HoodieStorageConfig.newBuilder().hfileMaxFileSize(MDT_MAX_HFILE_SIZE_BYTES)
            .allowDuplicatesWithHfileWrites(writeConfig.allowDuplicatesWithHfileWrites())
            .logFileMaxSize(maxLogFileSizeBytes)
            .parquetCompressionCodec(writeConfig.getParquetCompressionCodec())
            // Keeping the log blocks as large as the log files themselves reduces the number of HFile blocks to be checked for
            // presence of keys
            .logFileDataBlockMaxSize(maxLogFileSizeBytes)
            .hfileBloomFilterEnable(writeConfig.hfileBloomFilterEnabled())
            .withBloomFilterType(writeConfig.getMetadataConfig().getBloomFilterType())
            .withBloomFilterNumEntries(writeConfig.getMetadataConfig().getBloomFilterNumEntries())
            .withBloomFilterFpp(writeConfig.getMetadataConfig().getBloomFilterFpp())
            .withBloomFilterDynamicMaxEntries(writeConfig.getMetadataConfig().getDynamicBloomFilterMaxNumEntries())
            .build())
        .withRollbackParallelism(MDT_DEFAULT_PARALLELISM)
        .withFinalizeWriteParallelism(MDT_DEFAULT_PARALLELISM)
        .withKeyGenerator(HoodieTableMetadataKeyGenerator.class.getCanonicalName())
        .withPopulateMetaFields(DEFAULT_METADATA_POPULATE_META_FIELDS)
        .withWriteStatusClass(FailOnFirstErrorWriteStatus.class)
        .withReleaseResourceEnabled(writeConfig.areReleaseResourceEnabled())
        .withRecordMergeMode(RecordMergeMode.CUSTOM)
        .withRecordMergeStrategyId(HoodieRecordMerger.PAYLOAD_BASED_MERGE_STRATEGY_UUID)
        .withPayloadConfig(HoodiePayloadConfig.newBuilder()
            .withPayloadClass(HoodieMetadataPayload.class.getCanonicalName()).build())
        .withRecordMergeImplClasses(HoodieAvroRecordMerger.class.getCanonicalName())
        .withWriteRecordPositionsEnabled(false)
        .withWriteConcurrencyMode(concurrencyMode)
        .withLockConfig(lockConfig);

    // RecordKey properties are needed for the metadata table records
    final Properties properties = new Properties();
    properties.put(HoodieTableConfig.TYPE.key(), HoodieTableType.MERGE_ON_READ.name());
    properties.put(HoodieTableConfig.RECORDKEY_FIELDS.key(), RECORD_KEY_FIELD_NAME);
    properties.put("hoodie.datasource.write.recordkey.field", RECORD_KEY_FIELD_NAME);
    // Pass table service manager config for MDT
    properties.put(HoodieTableServiceManagerConfig.TABLE_SERVICE_MANAGER_ENABLED.key(),
        String.valueOf(writeConfig.getMetadataConfig().isTableServiceManagerEnabled()));
    properties.put(HoodieTableServiceManagerConfig.TABLE_SERVICE_MANAGER_ACTIONS.key(),
        writeConfig.getMetadataConfig().getTableServiceManagerActions());
    if (nonEmpty(writeConfig.getMetricReporterMetricsNamePrefix())) {
      properties.put(HoodieMetricsConfig.METRICS_REPORTER_PREFIX.key(),
          writeConfig.getMetricReporterMetricsNamePrefix() + METADATA_TABLE_NAME_SUFFIX);
    }
    // HFile caching properties
    properties.put(HoodieReaderConfig.HFILE_BLOCK_CACHE_ENABLED.key(),
        writeConfig.getBooleanOrDefault(HoodieReaderConfig.HFILE_BLOCK_CACHE_ENABLED));
    properties.put(HoodieReaderConfig.HFILE_BLOCK_CACHE_SIZE.key(),
        writeConfig.getIntOrDefault(HoodieReaderConfig.HFILE_BLOCK_CACHE_SIZE));
    properties.put(HoodieReaderConfig.HFILE_BLOCK_CACHE_TTL_MINUTES.key(),
        writeConfig.getIntOrDefault(HoodieReaderConfig.HFILE_BLOCK_CACHE_TTL_MINUTES));
    builder.withProperties(properties);

    if (writeConfig.isMetricsOn()) {
      // Table Name is needed for metric reporters prefix
      Properties commonProperties = new Properties();
      commonProperties.put(HoodieWriteConfig.TBL_NAME.key(), tableName);

      builder.withMetricsConfig(HoodieMetricsConfig.newBuilder()
          .fromProperties(commonProperties)
          .withReporterType(writeConfig.getMetricsReporterType().toString())
          .withExecutorMetrics(writeConfig.isExecutorMetricsEnabled())
          .withMetricsReporterMetricNamePrefix(writeConfig.getMetricReporterMetricsNamePrefix() + "_" + HoodieTableMetaClient.METADATA_STR)
          .on(true).build());
      switch (writeConfig.getMetricsReporterType()) {
        case GRAPHITE:
          builder.withMetricsGraphiteConfig(HoodieMetricsGraphiteConfig.newBuilder()
              .onGraphitePort(writeConfig.getGraphiteServerPort())
              .toGraphiteHost(writeConfig.getGraphiteServerHost())
              .usePrefix(writeConfig.getGraphiteMetricPrefix()).build());
          break;
        case JMX:
          builder.withMetricsJmxConfig(HoodieMetricsJmxConfig.newBuilder()
              .onJmxPort(writeConfig.getJmxPort())
              .toJmxHost(writeConfig.getJmxHost())
              .build());
          break;
        case PROMETHEUS_PUSHGATEWAY:
          HoodieMetricsPrometheusConfig pushGatewayConfig = HoodieMetricsPrometheusConfig.newBuilder()
              .withPushgatewayJobname(writeConfig.getPushGatewayJobName())
              .withPushgatewayRandomJobnameSuffix(writeConfig.getPushGatewayRandomJobNameSuffix())
              .withPushgatewayLabels(writeConfig.getPushGatewayLabels())
              .withPushgatewayReportPeriodInSeconds(String.valueOf(writeConfig.getPushGatewayReportPeriodSeconds()))
              .withPushgatewayHostName(writeConfig.getPushGatewayHost())
              .withPushgatewayPortNum(writeConfig.getPushGatewayPort()).build();
          builder.withProperties(pushGatewayConfig.getProps());
          break;
        case M3:
          HoodieMetricsM3Config m3Config = HoodieMetricsM3Config.newBuilder()
              .onM3Port(writeConfig.getM3ServerPort())
              .toM3Host(writeConfig.getM3ServerHost())
              .useM3Tags(writeConfig.getM3Tags())
              .useM3Service(writeConfig.getM3Service())
              .useM3Env(writeConfig.getM3Env()).build();
          builder.withProperties(m3Config.getProps());
          break;
        case DATADOG:
          HoodieMetricsDatadogConfig.Builder datadogConfig = HoodieMetricsDatadogConfig.newBuilder()
                  .withDatadogApiKey(writeConfig.getDatadogApiKey())
                  .withDatadogApiKeySkipValidation(writeConfig.getDatadogApiKeySkipValidation())
                  .withDatadogPrefix(writeConfig.getDatadogMetricPrefix())
                  .withDatadogReportPeriodSeconds(writeConfig.getDatadogReportPeriodSeconds())
                  .withDatadogTags(String.join(",", writeConfig.getDatadogMetricTags()))
                  .withDatadogApiTimeoutSeconds(writeConfig.getDatadogApiTimeoutSeconds());
          if (writeConfig.getDatadogMetricHost() != null) {
            datadogConfig = datadogConfig.withDatadogHost(writeConfig.getDatadogMetricHost());
          }
          if (writeConfig.getDatadogApiSite() != null) {
            datadogConfig = datadogConfig.withDatadogApiSite(writeConfig.getDatadogApiSite().name());
          }

          builder.withProperties(datadogConfig.build().getProps());
          break;
        case PROMETHEUS:
          HoodieMetricsPrometheusConfig prometheusConfig = HoodieMetricsPrometheusConfig.newBuilder()
              .withPushgatewayLabels(writeConfig.getPushGatewayLabels())
              .withPrometheusPortNum(writeConfig.getPrometheusPort()).build();
          builder.withProperties(prometheusConfig.getProps());
          break;
        case CONSOLE:
        case INMEMORY:
        case CLOUDWATCH:
          break;
        default:
          throw new HoodieMetadataException("Unsupported Metrics Reporter type " + writeConfig.getMetricsReporterType());
      }
    }

    HoodieWriteConfig metadataWriteConfig = builder.build();

    // Inline compaction and auto clean is required as we do not expose this table outside
    ValidationUtils.checkArgument(!metadataWriteConfig.isAutoClean(), "Cleaning is controlled internally for Metadata table.");
    ValidationUtils.checkArgument(!metadataWriteConfig.inlineCompactionEnabled(), "Compaction is controlled internally for metadata table.");
    ValidationUtils.checkArgument(metadataWriteConfig.getWriteStatusClassName().equals(FailOnFirstErrorWriteStatus.class.getName()),
        "MDT should use " + FailOnFirstErrorWriteStatus.class.getName());
    // Metadata Table cannot have metadata listing turned on. (infinite loop, much?)
    ValidationUtils.checkArgument(!metadataWriteConfig.isMetadataTableEnabled(), "File listing cannot be used for Metadata Table");

    return metadataWriteConfig;
  }

  private static StoragePathInfo getBaseFileStoragePathInfo(HoodieBaseFile baseFile) {
    StoragePathInfo pathInfo = baseFile.getPathInfo();
    if (pathInfo != null) {
      return pathInfo;
    }
    return new StoragePathInfo(baseFile.getStoragePath(), baseFile.getFileSize(), false, (short) 0, 0, 0);
  }

  private static StoragePathInfo getLogFileStoragePathInfo(HoodieLogFile logFile) {
    StoragePathInfo pathInfo = logFile.getPathInfo();
    if (pathInfo != null) {
      return pathInfo;
    }
    return new StoragePathInfo(logFile.getPath(), logFile.getFileSize(), false, (short) 0, 0, 0);
  }

  public static String getMaxInstantTime(HoodieTableMetaClient dataMetaClient, String instantTime) {
    Option<String> lastCompletedInstant = dataMetaClient.getActiveTimeline().filterCompletedInstants()
        .lastInstant()
        .map(HoodieInstant::requestedTime);
    return lastCompletedInstant.map(lastCompletedInstantTime ->
        lastCompletedInstantTime.compareTo(instantTime) > 0 ? lastCompletedInstantTime : instantTime).orElse(instantTime);
  }

  /**
   * Collect column metadata of each file that does not have column stats provided by the write stat in the commit metadata
   */
  public static Set<String> getFilesToFetchColumnStats(List<HoodieWriteStat> partitionedWriteStat,
                                                       HoodieTableMetaClient dataMetaClient,
                                                       HoodieTableMetadata tableMetadata,
                                                       HoodieWriteConfig dataWriteConfig,
                                                       String partitionName,
                                                       String maxInstantTime,
                                                       String instantTime,
                                                       Map<String, Set<String>> fileGroupIdsToReplaceMap,
                                                       List<String> colsToIndex,
                                                       HoodieIndexVersion partitionStatsIndexVersion) {
    return getFilesToFetchColumnStats(Collections.singletonMap(partitionName, partitionedWriteStat), dataMetaClient, tableMetadata,
        dataWriteConfig, maxInstantTime, instantTime, fileGroupIdsToReplaceMap).get(partitionName);
  }

  /**
   * Returns, for each partition written by a commit, the names of the files in the latest merged file slices, including
   * the files of the commit, whose column stats the write stats of the commit do not provide. The partitions are
   * processed in batches of {@link #FILES_TO_FETCH_COLUMN_STATS_PARTITION_BATCH_SIZE}: the committed file slices of a
   * batch are loaded at once, and the file system views of a batch are released before the next one.
   *
   * @param writeStatsByPartition    write stats of the commit by partition
   * @param maxInstantTime           latest instant to include committed file slices of
   * @param instantTime              instant of the commit
   * @param fileGroupIdsToReplaceMap file group ids the commit replaces, by partition
   */
  public static Map<String, Set<String>> getFilesToFetchColumnStats(Map<String, List<HoodieWriteStat>> writeStatsByPartition,
                                                                    HoodieTableMetaClient dataMetaClient,
                                                                    HoodieTableMetadata tableMetadata,
                                                                    HoodieWriteConfig dataWriteConfig,
                                                                    String maxInstantTime,
                                                                    String instantTime,
                                                                    Map<String, Set<String>> fileGroupIdsToReplaceMap) {
    return getFilesToFetchColumnStats(writeStatsByPartition, dataMetaClient, tableMetadata, dataWriteConfig, maxInstantTime, instantTime,
        fileGroupIdsToReplaceMap, FILES_TO_FETCH_COLUMN_STATS_PARTITION_BATCH_SIZE);
  }

  @VisibleForTesting
  static Map<String, Set<String>> getFilesToFetchColumnStats(Map<String, List<HoodieWriteStat>> writeStatsByPartition,
                                                             HoodieTableMetaClient dataMetaClient,
                                                             HoodieTableMetadata tableMetadata,
                                                             HoodieWriteConfig dataWriteConfig,
                                                             String maxInstantTime,
                                                             String instantTime,
                                                             Map<String, Set<String>> fileGroupIdsToReplaceMap,
                                                             int partitionBatchSize) {
    Map<String, Set<String>> filesToFetchColumnStats = new HashMap<>();
    List<String> partitions = new ArrayList<>(writeStatsByPartition.keySet());
    for (int start = 0; start < partitions.size(); start += partitionBatchSize) {
      List<String> batch = partitions.subList(start, Math.min(start + partitionBatchSize, partitions.size()));
      filesToFetchColumnStats.putAll(getFilesToFetchColumnStatsOfBatch(batch, writeStatsByPartition, dataMetaClient, tableMetadata, dataWriteConfig,
          maxInstantTime, instantTime, fileGroupIdsToReplaceMap));
    }
    return filesToFetchColumnStats;
  }

  private static Map<String, Set<String>> getFilesToFetchColumnStatsOfBatch(List<String> partitions,
                                                                            Map<String, List<HoodieWriteStat>> writeStatsByPartition,
                                                                            HoodieTableMetaClient dataMetaClient,
                                                                            HoodieTableMetadata tableMetadata,
                                                                            HoodieWriteConfig dataWriteConfig,
                                                                            String maxInstantTime,
                                                                            String instantTime,
                                                                            Map<String, Set<String>> fileGroupIdsToReplaceMap) {
    // Get the latest merged file slices based on the committed files part of the latest snapshot and the new files of the current commit metadata
    List<StoragePathInfo> consolidatedPathInfos = new ArrayList<>();
    partitions.forEach(partitionName -> writeStatsByPartition.get(partitionName).forEach(
        stat -> consolidatedPathInfos.add(
            new StoragePathInfo(new StoragePath(dataMetaClient.getBasePath(), stat.getPath()), stat.getFileSizeInBytes(), false, (short) 0, 0, 0))));
    // the view is not closed, because closing it closes the table metadata it shares with the metadata writer
    SyncableFileSystemView fileSystemViewForCommittedFiles =
        FileSystemViewManager.createViewManager(new HoodieLocalEngineContext(dataMetaClient.getStorageConf()),
            dataWriteConfig.getMetadataConfig(), dataWriteConfig.getViewStorageConfig(), dataWriteConfig.getCommonConfig(),
            unused -> tableMetadata).getFileSystemView(dataMetaClient);
    FileSystemViewStorageType storageType = dataWriteConfig.getViewStorageConfig().getStorageType();
    // the timeline server serves each partition on its own; a request for the whole batch would carry every partition path
    if (storageType != FileSystemViewStorageType.REMOTE_FIRST && storageType != FileSystemViewStorageType.REMOTE_ONLY) {
      fileSystemViewForCommittedFiles.loadPartitions(partitions);
    }
    partitions.forEach(partitionName -> fileSystemViewForCommittedFiles.getLatestMergedFileSlicesBeforeOrOn(partitionName, maxInstantTime)
        .forEach(fileSlice -> {
          if (fileSlice.getBaseFile().isPresent()) {
            consolidatedPathInfos.add(getBaseFileStoragePathInfo(fileSlice.getBaseFile().get()));
          }
          fileSlice.getLogFiles().forEach(logFile -> consolidatedPathInfos.add(getLogFileStoragePathInfo(logFile)));
        }));
    SpillableMapBasedFileSystemView consolidatedFileSystemView = new SpillableMapBasedFileSystemView(
        dataMetaClient, dataMetaClient.getActiveTimeline(), consolidatedPathInfos, dataWriteConfig.getViewStorageConfig(), dataWriteConfig.getCommonConfig());
    try {
      Map<String, Set<String>> filesToFetchColumnStats = new HashMap<>();
      partitions.forEach(partitionName -> {
        Set<String> fileGroupIdsToReplace = fileGroupIdsToReplaceMap.getOrDefault(partitionName, Collections.emptySet());
        Set<String> filesWithColumnStats = writeStatsByPartition.get(partitionName).stream()
            .map(stat -> new StoragePath(stat.getPath()).getName()).collect(Collectors.toSet());
        // Collect column metadata of each file that does not have column stats provided by the write stat in the commit metadata
        filesToFetchColumnStats.put(partitionName, consolidatedFileSystemView.getLatestMergedFileSlicesBeforeOrOnIncludingInflight(partitionName, maxInstantTime, instantTime)
            // Inflight replacement commits can still expose the old groups in the view.
            .filter(fileSlice -> !fileGroupIdsToReplace.contains(fileSlice.getFileId()))
            .flatMap(fileSlice -> Stream.concat(
                Stream.of(fileSlice.getBaseFile().map(HoodieBaseFile::getFileName).orElse(null)),
                fileSlice.getLogFiles().map(HoodieLogFile::getFileName)))
            .filter(e -> Objects.nonNull(e) && !filesWithColumnStats.contains(e))
            .collect(Collectors.toSet()));
      });
      return filesToFetchColumnStats;
    } finally {
      consolidatedFileSystemView.close();
    }
  }

  /**
   * Reads the column stats of the given files from a column stats partition of the metadata table, with one lookup
   * for all partitions.
   *
   * @param broadcastScope  scope to broadcast the file names in
   * @param indexPartition  metadata table partition holding the column stats
   * @param filesByPartition names of the files to read the column stats of, by data table partition
   * @param columnsToIndex  columns to read the stats of
   * @return pairs of the data table partition and the column stats of one column of one file
   */
  public static HoodiePairData<String, HoodieColumnRangeMetadata<Comparable>> readColumnStatsOfFiles(HoodieEngineContext engineContext,
                                                                                                      HoodieBroadcastScope broadcastScope,
                                                                                                      HoodieTableMetadata tableMetadata,
                                                                                                      String indexPartition,
                                                                                                      Map<String, Set<String>> filesByPartition,
                                                                                                      List<String> columnsToIndex) {
    List<ColumnStatsIndexPrefixRawKey> keyPrefixes = new ArrayList<>();
    Map<String, String> partitionByKeyPrefix = new HashMap<>();
    filesByPartition.forEach((partition, files) -> {
      if (!files.isEmpty()) {
        HoodieTableMetadataUtil.generateColumnStatsKeys(columnsToIndex, partition).forEach(keyPrefix -> {
          keyPrefixes.add(keyPrefix);
          partitionByKeyPrefix.put(keyPrefix.encode(), partition);
        });
      }
    });
    if (keyPrefixes.isEmpty()) {
      return engineContext.<Pair<String, HoodieColumnRangeMetadata<Comparable>>>emptyHoodieData().mapToPair(pair -> pair);
    }
    Set<Integer> keyPrefixLengths = partitionByKeyPrefix.keySet().stream().map(String::length).collect(Collectors.toSet());
    HoodieBroadcast<Map<String, Set<String>>> filesByPartitionBroadcast = broadcastScope.broadcast(filesByPartition);
    HoodieBroadcast<Map<String, String>> partitionByKeyPrefixBroadcast = broadcastScope.broadcast(partitionByKeyPrefix);
    return tableMetadata.getRecordsByKeyPrefixes(HoodieListData.lazy(keyPrefixes), indexPartition, false)
        .flatMap(record -> {
          Option<HoodieMetadataColumnStats> columnStats = record.getData().getColumnStatMetadata();
          if (!columnStats.isPresent()) {
            return Collections.<Pair<String, HoodieColumnRangeMetadata<Comparable>>>emptyIterator();
          }
          String partition = getPartitionOfKey(record.getRecordKey(), keyPrefixLengths, partitionByKeyPrefixBroadcast.value());
          if (partition == null || !filesByPartitionBroadcast.value().get(partition).contains(columnStats.get().getFileName())) {
            return Collections.<Pair<String, HoodieColumnRangeMetadata<Comparable>>>emptyIterator();
          }
          return Collections.singletonList(Pair.of(partition, HoodieColumnRangeMetadata.fromColumnStats(columnStats.get()))).iterator();
        })
        .mapToPair(pair -> pair);
  }

  private static String getPartitionOfKey(String key, Set<Integer> keyPrefixLengths, Map<String, String> partitionByKeyPrefix) {
    for (int keyPrefixLength : keyPrefixLengths) {
      if (key.length() >= keyPrefixLength) {
        String partition = partitionByKeyPrefix.get(key.substring(0, keyPrefixLength));
        if (partition != null) {
          return partition;
        }
      }
    }
    return null;
  }

  /**
   * Updates the list of columns to index with col stats partition in MDT.
   * @param dataTable {@link HoodieTable} of interest.
   * @param config {@link HoodieWriteConfig} of interest.
   * @param commitMetadata commit metadata of interest.
   * @param commitActionType commit action type to include interested actions.
   * @param updateColStatsFunc function to assist with updating columns to index.
   */
  @VisibleForTesting
  public static void updateColsToIndex(HoodieTable dataTable,
                                       HoodieWriteConfig config,
                                       HoodieCommitMetadata commitMetadata,
                                       String commitActionType,
                                       Functions.Function2<HoodieTableMetaClient, List<String>, Void> updateColStatsFunc) {
    if (config.isMetadataTableEnabled()                            // this is a data table
        && config.getMetadataConfig().isColumnStatsIndexEnabled()  // the col_stats is enabled
        && ActionType.isCommitActionType(commitActionType)) {      // with interested actions
      HoodieTableMetaClient metaClient = dataTable.getMetaClient();
      try {
        Option<HoodieIndexDefinition> indexDefinition = metaClient.getIndexForMetadataPartition(PARTITION_NAME_COLUMN_STATS);
        if (indexDefinition.isPresent()
            && indexDefinition.get().getSourceFields().equals(getColumnsToIndex(commitMetadata, metaClient, config))) {
          return;
        }
        // Registering the definition can write the in-memory table config back to hoodie.properties, which the
        // metadata writer may have updated through its own meta client, so reload it first.
        metaClient.reloadTableConfig();
        // update data table's table config for list of columns indexed.
        updateColStatsFunc.apply(metaClient, getColumnsToIndex(commitMetadata, metaClient, config));
      } catch (Exception e) {
        throw new HoodieException("Updating data table config to latest set of columns indexed with col stats failed ", e);
      }
    }
  }

  private static List<String> getColumnsToIndex(HoodieCommitMetadata commitMetadata, HoodieTableMetaClient metaClient, HoodieWriteConfig config) {
    return new ArrayList<>(HoodieTableMetadataUtil.getColumnsToIndex(commitMetadata, metaClient, config.getMetadataConfig(),
        Option.of(config.getRecordMerger().getRecordType())).keySet());
  }

  /**
   * Deletes col stats index definition for the given table of interest.
   * @param dataTableMetaClient {@link HoodieTableMetaClient} instance for the data table.
   */
  @VisibleForTesting
  public static void deleteColumnStatsIndexDefinition(HoodieTableMetaClient dataTableMetaClient) {
    dataTableMetaClient.deleteIndexDefinition(HoodieTableMetadataUtil.PARTITION_NAME_COLUMN_STATS);
  }
}
