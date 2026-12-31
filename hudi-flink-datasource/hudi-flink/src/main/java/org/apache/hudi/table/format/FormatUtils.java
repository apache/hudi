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

package org.apache.hudi.table.format;

import org.apache.hudi.common.config.ConfigProperty;
import org.apache.hudi.common.config.HoodieReaderConfig;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaField;
import org.apache.hudi.common.schema.internal.io.FileBasedInternalSchemaStorageManager;
import org.apache.hudi.common.serialization.DefaultSerializer;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.HoodieTableVersion;
import org.apache.hudi.common.table.log.InstantRange;
import org.apache.hudi.common.table.read.CommittedInstants;
import org.apache.hudi.common.table.read.HoodieFileGroupReader;
import org.apache.hudi.common.table.read.HoodieRecordReader;
import org.apache.hudi.common.table.read.TableState;
import org.apache.hudi.common.table.read.lsm.HoodieLsmFileGroupReader;
import org.apache.hudi.common.table.read.lsm.LsmReaderUtils;
import org.apache.hudi.common.util.DefaultSizeEstimator;
import org.apache.hudi.common.util.HoodieStorageUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.common.util.collection.ExternalSpillableMap;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.hadoop.fs.HadoopFSUtils;
import org.apache.hudi.source.ExpressionPredicates;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.util.FlinkClientUtil;
import org.apache.hudi.util.HoodieSchemaConverter;
import org.apache.hudi.util.StreamerUtil;

import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.GenericRecordBuilder;
import org.apache.avro.generic.IndexedRecord;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.DataType;
import org.apache.hadoop.conf.Configuration;

import java.io.IOException;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;

/**
 * Utilities for format.
 */
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public class FormatUtils {

  /** Captures the reader metadata from the same timeline used to plan the splits. */
  public static TableState captureTableState(HoodieTableMetaClient metaClient, boolean cdcEnabled, boolean captureSchemaHistory) {
    // Commit visibility is independent of the incremental range and skip filters on the splits.
    boolean needsCommittedInstants = metaClient.getTableConfig().getTableVersion().lesserThan(HoodieTableVersion.EIGHT)
        && (metaClient.getTableType() == HoodieTableType.MERGE_ON_READ || cdcEnabled);
    Option<CommittedInstants> committed = needsCommittedInstants
        ? Option.of(CommittedInstants.fromCommitsTimeline(metaClient.getCommitsTimeline())) : Option.empty();
    Option<String> schemaHistory = captureSchemaHistory
        ? Option.of(new FileBasedInternalSchemaStorageManager(metaClient).getHistorySchemaStr()) : Option.empty();
    return TableState.of(metaClient.getBasePath(), metaClient.getTableConfig(), committed, schemaHistory);
  }

  public static GenericRecord buildAvroRecordBySchema(
      IndexedRecord record,
      HoodieSchema requiredSchema,
      int[] requiredPos,
      GenericRecordBuilder recordBuilder) {
    List<HoodieSchemaField> requiredFields = requiredSchema.getFields();
    assert (requiredFields.size() == requiredPos.length);
    Iterator<Integer> positionIterator = Arrays.stream(requiredPos).iterator();
    requiredFields.forEach(f -> recordBuilder.set(f.getAvroField(), getVal(record, positionIterator.next())));
    return recordBuilder.build();
  }

  private static Object getVal(IndexedRecord record, int pos) {
    return pos == -1 ? null : record.get(pos);
  }

  public static ClosableIterator<RowData> getLanceRecordIterator(
      String path,
      List<String> fieldNames,
      List<DataType> fieldTypes,
      int[] selectedFields,
      Configuration hadoopConf) {
    HoodieSchema requestedSchema = HoodieSchemaConverter.convertToSchema(
        DataTypes.ROW(Arrays.stream(selectedFields)
            .mapToObj(i -> DataTypes.FIELD(fieldNames.get(i), fieldTypes.get(i)))
            .toArray(DataTypes.Field[]::new))
            .getLogicalType());
    return getLanceRecordIterator(path, requestedSchema, hadoopConf);
  }

  public static ClosableIterator<RowData> getLanceRecordIterator(
      String path,
      HoodieSchema requestedSchema,
      Configuration hadoopConf) {
    HoodieRowDataLanceReader reader = new HoodieRowDataLanceReader(
        new StoragePath(path), StreamerUtil.getLanceReadConfig(hadoopConf));
    try {
      return reader.getRowDataIterator(requestedSchema);
    } catch (RuntimeException e) {
      reader.close();
      throw new HoodieException("Failed to get iterator from Lance reader: " + path, e);
    }
  }

  public static ClosableIterator<RowData> getOrcRecordIterator(
      String path,
      HoodieSchema requestedSchema,
      Configuration hadoopConf) throws IOException {
    StoragePath storagePath = new StoragePath(path);
    HoodieStorage storage = HoodieStorageUtils.getStorage(storagePath, HadoopFSUtils.getStorageConf(hadoopConf));
    HoodieRowDataOrcReader reader = new HoodieRowDataOrcReader(storage, storagePath);
    try {
      return reader.getRowDataIterator(requestedSchema);
    } catch (RuntimeException | IOException e) {
      reader.close();
      throw new HoodieException("Failed to get iterator from ORC reader: " + path, e);
    }
  }

  public static ExternalSpillableMap<String, byte[]> spillableMap(
      HoodieWriteConfig writeConfig,
      long maxCompactionMemoryInBytes,
      String loggingContext) {
    try {
      return new ExternalSpillableMap<>(
          maxCompactionMemoryInBytes,
          writeConfig.getSpillableMapBasePath(),
          new DefaultSizeEstimator<>(),
          new DefaultSizeEstimator<>(),
          writeConfig.getCommonConfig().getSpillableDiskMapType(),
          new DefaultSerializer<>(),
          writeConfig.getCommonConfig().isBitCaskDiskMapCompressionEnabled(),
          loggingContext);
    } catch (IOException e) {
      throw new HoodieIOException(
          "IOException when creating ExternalSpillableMap at " + writeConfig.getSpillableMapBasePath(), e);
    }
  }

  /**
   * Creates the record reader matching the physical layout of the file slice.
   *
   * <p>LSM-tree tables use the sorted LSM reader, except for skip-merge queries which use the
   * general file-group reader to expose record versions independently.</p>
   */
  public static HoodieRecordReader<RowData> createRecordReader(
      HoodieTableMetaClient metaClient,
      HoodieWriteConfig writeConfig,
      InternalSchemaManager internalSchemaManager,
      FileSlice fileSlice,
      HoodieSchema tableSchema,
      HoodieSchema requiredSchema,
      String latestInstant,
      String mergeType,
      boolean emitDelete,
      List<ExpressionPredicates.Predicate> predicates,
      Option<InstantRange> instantRangeOption) {
    return createRecordReader(TableState.fromMetaClient(metaClient), readerStorage(metaClient), writeConfig,
        internalSchemaManager, fileSlice, tableSchema, requiredSchema, latestInstant, mergeType, emitDelete, predicates, instantRangeOption);
  }

  /** Creates a file-group reader with the split's table state and the task's storage. */
  public static HoodieRecordReader<RowData> createRecordReader(
      TableState tableState,
      HoodieStorage storage,
      HoodieWriteConfig writeConfig,
      InternalSchemaManager internalSchemaManager,
      FileSlice fileSlice,
      HoodieSchema tableSchema,
      HoodieSchema requiredSchema,
      String latestInstant,
      String mergeType,
      boolean emitDelete,
      List<ExpressionPredicates.Predicate> predicates,
      Option<InstantRange> instantRangeOption) {
    FlinkRowDataReaderContext readerContext = new FlinkRowDataReaderContext(
        storage.getConf(), () -> internalSchemaManager, predicates, tableState.getTableConfig(), instantRangeOption);
    TypedProperties typedProps = readProperties(tableState.getTableConfig(), writeConfig, mergeType);
    if (!LsmReaderUtils.shouldUseLsmReader(tableState.getTableConfig(), mergeType)) {
      return createFileGroupReader(tableState, storage, readerContext, typedProps, internalSchemaManager, fileSlice,
          tableSchema, requiredSchema, latestInstant, emitDelete);
    }

    return HoodieLsmFileGroupReader.<RowData>builder()
        .withReaderContext(readerContext)
        .withTableState(tableState)
        .withStorage(storage)
        .withLatestCommitTime(latestInstant)
        .withBaseFileOption(fileSlice.getBaseFile())
        .withLogFiles(fileSlice.getLogFiles())
        .withPartitionPath(fileSlice.getPartitionPath())
        .withDataSchema(tableSchema)
        .withRequestedSchema(requiredSchema)
        .withInternalSchemaOpt(Option.ofNullable(internalSchemaManager.getQuerySchema()))
        .withProps(typedProps)
        .withEmitDelete(emitDelete)
        .build();
  }

  /**
   * Creates the general file-group reader, including for LSM tables.
   *
   * @deprecated Use {@link #createRecordReader(HoodieTableMetaClient, HoodieWriteConfig, InternalSchemaManager,
   *     FileSlice, HoodieSchema, HoodieSchema, String, String, boolean, List, Option)} for layout-aware reads.
   */
  @Deprecated
  public static HoodieFileGroupReader<RowData> createFileGroupReader(
      HoodieTableMetaClient metaClient,
      HoodieWriteConfig writeConfig,
      InternalSchemaManager internalSchemaManager,
      FileSlice fileSlice,
      HoodieSchema tableSchema,
      HoodieSchema requiredSchema,
      String latestInstant,
      String mergeType,
      boolean emitDelete,
      List<ExpressionPredicates.Predicate> predicates,
      Option<InstantRange> instantRangeOption) {
    FlinkRowDataReaderContext readerContext = new FlinkRowDataReaderContext(
        metaClient.getStorageConf(), () -> internalSchemaManager, predicates, metaClient.getTableConfig(), instantRangeOption);
    return createFileGroupReader(TableState.fromMetaClient(metaClient), readerStorage(metaClient), readerContext,
        readProperties(metaClient.getTableConfig(), writeConfig, mergeType), internalSchemaManager, fileSlice,
        tableSchema, requiredSchema, latestInstant, emitDelete);
  }

  private static TypedProperties readProperties(HoodieTableConfig tableConfig, HoodieWriteConfig writeConfig, String mergeType) {
    TypedProperties props = FlinkClientUtil.getReadProps(tableConfig, writeConfig);
    props.put(HoodieReaderConfig.MERGE_TYPE.key(), mergeType);
    return props;
  }

  private static HoodieStorage readerStorage(HoodieTableMetaClient metaClient) {
    return metaClient.getStorage().newInstance(metaClient.getBasePath(), metaClient.getStorageConf());
  }

  /**
   * Creates the general file-group reader for a file slice. This also serves skip-merge reads on LSM tables.
   *
   * @param tableState            table metadata used to read this slice
   * @param storage               storage used to open the base and log files
   * @param readerContext         Flink row reader context carrying the predicates and instant range
   * @param typedProps            read properties including the merge type
   * @param internalSchemaManager supplies the internal query schema for schema evolution
   * @param fileSlice             partition, optional base file, and log files to read
   * @param tableSchema           full table schema
   * @param requiredSchema        schema projected by the query
   * @param latestInstant         latest commit instant visible to this read
   * @param emitDelete            whether to emit delete records
   * @return a file-group reader that produces Flink {@link RowData}
   */
  private static HoodieFileGroupReader<RowData> createFileGroupReader(
      TableState tableState,
      HoodieStorage storage,
      FlinkRowDataReaderContext readerContext,
      TypedProperties typedProps,
      InternalSchemaManager internalSchemaManager,
      FileSlice fileSlice,
      HoodieSchema tableSchema,
      HoodieSchema requiredSchema,
      String latestInstant,
      boolean emitDelete) {
    return HoodieFileGroupReader.<RowData>builder()
        .withReaderContext(readerContext)
        .withTableState(tableState)
        .withStorage(storage)
        .withLatestCommitTime(latestInstant)
        .withBaseFileOption(fileSlice.getBaseFile())
        .withLogFiles(fileSlice.getLogFiles())
        .withPartitionPath(fileSlice.getPartitionPath())
        .withDataSchema(tableSchema)
        .withRequestedSchema(requiredSchema)
        .withInternalSchemaOpt(Option.ofNullable(internalSchemaManager.getQuerySchema()))
        .withProps(typedProps)
        .withShouldUseRecordPosition(false)
        .withEmitDelete(emitDelete)
        .build();
  }

  /**
   * Gets the raw value for a {@link ConfigProperty} config from Flink configuration. The key and
   * alternative keys are used to fetch the config.
   *
   * @param flinkConf      Configs in Flink {@link org.apache.flink.configuration.Configuration}.
   * @param configProperty {@link ConfigProperty} config to fetch.
   * @return {@link Option} of value if the config exists; empty {@link Option} otherwise.
   */
  public static Option<String> getRawValueWithAltKeys(org.apache.flink.configuration.Configuration flinkConf,
                                                      ConfigProperty<?> configProperty) {
    if (flinkConf.containsKey(configProperty.key())) {
      return Option.ofNullable(flinkConf.getString(configProperty.key(), ""));
    }
    for (String alternative : configProperty.getAlternatives()) {
      if (flinkConf.containsKey(alternative)) {
        return Option.ofNullable(flinkConf.getString(alternative, ""));
      }
    }
    return Option.empty();
  }

  /**
   * Gets the boolean value for a {@link ConfigProperty} config from Flink configuration. The key and
   * alternative keys are used to fetch the config. The default value of {@link ConfigProperty}
   * config, if exists, is returned if the config is not found in the configuration.
   *
   * @param conf           Configs in Flink {@link Configuration}.
   * @param configProperty {@link ConfigProperty} config to fetch.
   * @return boolean value if the config exists; default boolean value if the config does not exist
   * and there is default value defined in the {@link ConfigProperty} config; {@code false} otherwise.
   */
  public static boolean getBooleanWithAltKeys(org.apache.flink.configuration.Configuration conf,
                                              ConfigProperty<?> configProperty) {
    Option<String> rawValue = getRawValueWithAltKeys(conf, configProperty);
    boolean defaultValue = configProperty.hasDefaultValue() && Boolean.parseBoolean(configProperty.defaultValue().toString());
    return rawValue.map(Boolean::parseBoolean).orElse(defaultValue);
  }
}
