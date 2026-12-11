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

package org.apache.hudi.common.table;

import org.apache.hudi.common.FormatMetaColumn;
import org.apache.hudi.common.avro.VariantSchemaUtils;
import org.apache.hudi.common.fs.FSUtils;
import org.apache.hudi.common.fs.FileNameParser;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.HoodieLogFile;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.MetaFieldsMode;
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaField;
import org.apache.hudi.common.schema.HoodieSchemaType;
import org.apache.hudi.common.schema.HoodieSchemaUtils;
import org.apache.hudi.common.schema.internal.HoodieSchemaException;
import org.apache.hudi.common.schema.internal.InternalSchema;
import org.apache.hudi.common.schema.internal.io.FileBasedInternalSchemaStorageManager;
import org.apache.hudi.common.schema.internal.utils.SerDeHelper;
import org.apache.hudi.common.table.log.HoodieLogFormat;
import org.apache.hudi.common.table.log.HoodieLogFormat.Reader;
import org.apache.hudi.common.table.log.NativeLogFooterMetadata;
import org.apache.hudi.common.table.log.block.HoodieDataBlock;
import org.apache.hudi.common.table.log.block.HoodieLogBlock;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.util.Lazy;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.StringUtils;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.core.io.storage.HoodieIOFactory;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.exception.HoodieSchemaNotFoundException;
import org.apache.hudi.exception.InvalidTableException;
import org.apache.hudi.storage.StoragePath;

import lombok.extern.slf4j.Slf4j;

import javax.annotation.concurrent.ThreadSafe;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Helper class to read schema from data files and log files and to convert it between different formats.
 */
@Slf4j
@ThreadSafe
public class TableSchemaResolver {

  protected final HoodieTableMetaClient metaClient;

  /**
   * Signals whether the suite of meta-fields should have an additional field designating the
   * operation by which a particular record was added. Resolved from the table config key
   * {@code hoodie.allow.operation.metadata.field} (defaults to {@code false}) instead of
   * reading a data file. The data-file path walks completed commits in reverse looking for one
   * with inserts/updates and reads each commit's metadata file along the way; for tables with
   * a long tail of empty commits this is an expensive sequential I/O on object stores. The
   * table config is the same key the writer consults when populating the field, so it is
   * authoritative for tables created by Hudi.
   */
  private final Lazy<Boolean> hasOperationField;

  private static final String ALLOW_OPERATION_METADATA_FIELD_KEY = "hoodie.allow.operation.metadata.field";

  /**
   * NOTE: {@link HoodieCommitMetadata} could be of non-trivial size for large tables (in 100s of Mbs)
   *       and therefore we'd want to limit amount of throw-away work being performed while fetching
   *       commits' metadata
   *
   *       Please check out corresponding methods to fetch commonly used instances of {@link HoodieCommitMetadata}:
   *       {@link #getLatestCommitMetadataWithValidSchema()},
   *       {@link #getLatestCommitMetadataWithValidSchema()},
   *       {@link #getCachedCommitMetadata(HoodieInstant)}
   */
  private final Lazy<ConcurrentHashMap<HoodieInstant, HoodieCommitMetadata>> commitMetadataCache;

  private volatile HoodieInstant latestCommitWithValidSchema = null;
  private volatile HoodieInstant latestCommitWithInsertOrUpdate = null;

  public TableSchemaResolver(HoodieTableMetaClient metaClient) {
    this.metaClient = metaClient;
    this.commitMetadataCache = Lazy.lazily(() -> new ConcurrentHashMap<>(2));
    this.hasOperationField = Lazy.lazily(() ->
        metaClient.getTableConfig().getBooleanOrDefault(ALLOW_OPERATION_METADATA_FIELD_KEY, false));
  }

  /**
   * Gets full schema (user + metadata) for a hoodie table from data file as HoodieSchema.
   *
   * @return HoodieSchema for this table from data file
   * @throws Exception
   */
  public HoodieSchema getTableSchemaFromDataFile() throws Exception {
    return getTableSchemaFromDataFileInternal().orElseThrow(schemaNotFoundError());
  }

  private Option<HoodieSchema> getTableSchemaFromDataFileInternal() {
    // typed_value is a per-file physical layout (possibly inferred per file) and is stripped
    // from the resolved table schema. Footer-derived schemas lose the variant logical type, so
    // variant columns are also stripped by shape. Both strips recurse through records, array
    // elements and map values, so typed_value never surfaces here no matter which writer shredded
    // the column or at what depth.
    Option<HoodieSchema> schema = getTableParquetSchemaFromDataFile()
        .map(VariantSchemaUtils::stripVariantShredding)
        .map(VariantSchemaUtils::stripVariantShreddingByShape);
    // The metadata columns of an external table format are stored in rewritten base files only and
    // are not columns of the table.
    List<FormatMetaColumn> formatMetaColumns = metaClient.getTableFormat().getFormatMetaColumns();
    return formatMetaColumns.isEmpty() ? schema : schema.map(fileSchema -> HoodieSchemaUtils.removeFields(
        fileSchema, formatMetaColumns.stream().map(column -> column.field().name()).collect(Collectors.toSet())));
  }

  /**
   * Gets full schema (user + metadata) for a hoodie table.
   *
   * @return HoodieSchema for this table
   * @throws Exception
   */
  public HoodieSchema getTableSchema() throws Exception {
    // Include meta fields whenever the table's meta-fields mode populates any of them. Under
    // selective modes (COMMIT_TIME_ONLY / FILE_NAME_ONLY / COMMIT_TIME_AND_FILE_NAME) the meta
    // columns exist as physical nullable Parquet columns even though populateMetaFields() is false,
    // and read paths (e.g. incremental relations) must see them in the projected schema.
    return getTableSchema(metaClient.getTableConfig().getMetaFieldsMode() != MetaFieldsMode.NONE);
  }

  /**
   * Gets schema for a hoodie table, can choose if include metadata fields should be included.
   *
   * @param includeMetadataFields choice if include metadata fields
   * @return schema for this table
   * @throws Exception
   */
  public HoodieSchema getTableSchema(boolean includeMetadataFields) throws Exception {
    return getTableSchemaInternal(includeMetadataFields, Option.empty()).orElseThrow(schemaNotFoundError());
  }

  /**
   * Fetches tables schema as of the given instant
   *
   * @param timestamp as of which table's schema will be fetched
   */
  public HoodieSchema getTableSchema(String timestamp) throws Exception {
    Option<HoodieInstant> instant = metaClient.getActiveTimeline().getCommitsTimeline()
        .filterCompletedInstants()
        .findInstantsBeforeOrEquals(timestamp)
        .lastInstant();
    return getTableSchemaInternal(
        metaClient.getTableConfig().getMetaFieldsMode() != MetaFieldsMode.NONE, instant)
        .orElseThrow(schemaNotFoundError());
  }

  /**
   * Fetches tables schema as of the given instant
   *
   * @param instant as of which table's schema will be fetched
   */
  public HoodieSchema getTableSchema(HoodieInstant instant, boolean includeMetadataFields) throws Exception {
    return getTableSchemaInternal(includeMetadataFields, Option.of(instant)).orElseThrow(schemaNotFoundError());
  }

  public Option<HoodieSchema> getTableSchemaIfPresent(boolean includeMetadataFields) {
    return getTableSchemaInternal(includeMetadataFields, Option.empty());
  }

  private Option<HoodieSchema> getTableSchemaInternal(boolean includeMetadataFields, Option<HoodieInstant> instantOpt) {
    Option<HoodieSchema> schema =
        (instantOpt.isPresent()
            ? getTableSchemaFromCommitMetadata(instantOpt.get(), includeMetadataFields)
            : getTableSchemaFromLatestCommitMetadata(includeMetadataFields))
            .or(() ->
                metaClient.getTableConfig().getTableCreateSchema()
                    .map(tableSchema ->
                        includeMetadataFields
                            ? HoodieSchemaUtils.addMetadataFields(tableSchema, hasOperationField.get())
                            : tableSchema)
            )
            .or(() -> {
              Option<HoodieSchema> schemaFromDataFile = getTableSchemaFromDataFileInternal();
              return includeMetadataFields
                  ? schemaFromDataFile
                  : schemaFromDataFile.map(HoodieSchemaUtils::removeMetadataFields);
            });

    // TODO partition columns have to be appended in all read-paths
    if (metaClient.getTableConfig().shouldDropPartitionColumns() && schema.isPresent()) {
      HoodieSchema hoodieSchema = schema.get();
      return metaClient.getTableConfig().getPartitionFields()
          .map(partitionFields -> appendPartitionColumns(hoodieSchema, Option.ofNullable(partitionFields)))
          .or(() -> schema);
    }

    return schema;
  }

  private Option<HoodieSchema> getTableSchemaFromLatestCommitMetadata(boolean includeMetadataFields) {
    Option<Pair<HoodieInstant, HoodieCommitMetadata>> instantAndCommitMetadata = getLatestCommitMetadataWithValidSchema();
    if (instantAndCommitMetadata.isPresent()) {
      HoodieCommitMetadata commitMetadata = instantAndCommitMetadata.get().getRight();
      String schemaStr = commitMetadata.getMetadata(HoodieCommitMetadata.SCHEMA_KEY);
      HoodieSchema schema = HoodieSchema.parse(schemaStr);
      if (includeMetadataFields) {
        schema = HoodieSchemaUtils.addMetadataFields(schema, hasOperationField.get());
      } else {
        schema = HoodieSchemaUtils.removeMetadataFields(schema);
      }
      return Option.of(schema);
    } else {
      return Option.empty();
    }
  }

  private Option<HoodieSchema> getTableSchemaFromCommitMetadata(HoodieInstant instant, boolean includeMetadataFields) {
    try {
      HoodieCommitMetadata metadata = getCachedCommitMetadata(instant);
      String existingSchemaStr = metadata.getMetadata(HoodieCommitMetadata.SCHEMA_KEY);

      if (StringUtils.isNullOrEmpty(existingSchemaStr)) {
        return Option.empty();
      }

      HoodieSchema schema = HoodieSchema.parse(existingSchemaStr);
      if (includeMetadataFields) {
        schema = HoodieSchemaUtils.addMetadataFields(schema, hasOperationField.get());
      } else {
        schema = HoodieSchemaUtils.removeMetadataFields(schema);
      }
      return Option.of(schema);
    } catch (Exception e) {
      throw new HoodieException("Failed to read schema from commit metadata", e);
    }
  }

  /**
   * Fetches the schema for a table from any the table's data files
   */
  private Option<HoodieSchema> getTableParquetSchemaFromDataFile() {
    Option<Pair<HoodieInstant, HoodieCommitMetadata>> instantAndCommitMetadata = getLatestCommitMetadataWithInsertOrUpdate();
    switch (metaClient.getTableType()) {
      case COPY_ON_WRITE:
      case MERGE_ON_READ:
        // For COW table, data could be written in either Parquet or Orc format currently;
        // For MOR table, data could be written in either Parquet, Orc, Hfile or Delta-log format currently;
        //
        // Determine the file format based on the file name, and then extract schema from it.
        if (instantAndCommitMetadata.isPresent()) {
          HoodieCommitMetadata commitMetadata = instantAndCommitMetadata.get().getRight();
          // inspect non-empty files for schema
          Stream<StoragePath> filePaths = commitMetadata.getPartitionToWriteStats().values().stream().flatMap(Collection::stream)
              .filter(writeStat -> writeStat.getNumInserts() > 0 || writeStat.getNumUpdateWrites() > 0)
              .map(writeStat -> new StoragePath(metaClient.getBasePath(), writeStat.getPath()));
          return Option.of(fetchSchemaFromFiles(filePaths));
        } else {
          log.debug("Could not find any data file written for commit, so could not get schema for table {}", metaClient.getBasePath());
          return Option.empty();
        }
      default:
        log.error("Unknown table type {}", metaClient.getTableType());
        throw new InvalidTableException(metaClient.getBasePath().toString());
    }
  }

  /**
   * Returns table's latest {@link HoodieSchema} iff table is non-empty (ie there's at least
   * a single commit)
   *
   * This method differs from {@link #getTableSchema(boolean)} in that it won't fallback
   * to use table's schema used at creation
   */
  public Option<HoodieSchema> getTableSchemaFromLatestCommit(boolean includeMetadataFields) throws Exception {
    if (metaClient.isTimelineNonEmpty()) {
      return getTableSchemaInternal(includeMetadataFields, Option.empty());
    }

    return Option.empty();
  }

  private HoodieSchema readSchemaFromLogFile(StoragePath path) throws IOException {
    return readSchemaFromLogFile(metaClient, path);
  }

  /**
   * Read the schema from the log file on path.
   *
   * @return
   */
  public static HoodieSchema readSchemaFromLogFile(HoodieTableMetaClient metaClient, StoragePath path) throws IOException {
    Option<FileNameParser.LogFileName> nativeLogFileName = FileNameParser.parseNativeLogFile(path.getName());
    if (nativeLogFileName.isPresent()) {
      return NativeLogFooterMetadata.readSchemaFromNativeLogFile(metaClient.getStorage(), path, nativeLogFileName.get());
    }

    // We only need to read the schema from the log block header,
    // so we read the block lazily to avoid reading block content
    // containing the records
    try (Reader reader = HoodieLogFormat.newReader(metaClient, new HoodieLogFile(path), null, false)) {
      HoodieDataBlock lastBlock = null;
      while (reader.hasNext()) {
        HoodieLogBlock block = reader.next();
        if (block instanceof HoodieDataBlock) {
          lastBlock = (HoodieDataBlock) block;
        }
      }
      return lastBlock != null ? lastBlock.getSchema() : null;
    }
  }

  /**
   * Gets the InternalSchema for a hoodie table from the HoodieCommitMetadata of the instant.
   *
   * @return InternalSchema for this table
   */
  public Option<InternalSchema> getTableInternalSchemaFromCommitMetadata() {
    HoodieTimeline completedInstants = metaClient.getActiveTimeline().getCommitsTimeline().filterCompletedInstants();
    // Walk backwards through timeline to find the first (most recent) instant that can update schema
    // This avoids reading commit metadata for all instants
    return Option.fromJavaOptional(completedInstants.getReverseOrderedInstants()
        .filter(instant -> { // consider only instants that can update/change schema.
          return WriteOperationType.canUpdateSchema(getCachedCommitMetadata(instant).getOperationType());
        })
        .findFirst())
        .flatMap(this::getTableInternalSchemaFromCommitMetadata);
  }

  /**
   * Gets the InternalSchema for a hoodie table from the HoodieCommitMetadata of the instant.
   *
   * @return InternalSchema for this table
   */
  public Option<InternalSchema> getTableInternalSchemaFromCommitMetadata(String timestamp) {
    HoodieTimeline timeline = metaClient.getActiveTimeline().getCommitsTimeline()
        .filterCompletedInstants()
        .findInstantsBeforeOrEquals(timestamp);
    return timeline.lastInstant().flatMap(this::getTableInternalSchemaFromCommitMetadata);
  }

  /**
   * Gets the InternalSchema for a hoodie table from the HoodieCommitMetadata of the instant.
   *
   * @return InternalSchema for this table
   */
  private Option<InternalSchema> getTableInternalSchemaFromCommitMetadata(HoodieInstant instant) {
    try {
      HoodieCommitMetadata metadata = getCachedCommitMetadata(instant);
      String latestInternalSchemaStr = metadata.getMetadata(SerDeHelper.LATEST_SCHEMA);
      if (latestInternalSchemaStr != null) {
        return SerDeHelper.fromJson(latestInternalSchemaStr);
      } else {
        return Option.empty();
      }
    } catch (Exception e) {
      throw new HoodieException("Failed to read schema from commit metadata", e);
    }
  }

  /**
   * Gets the history schemas as String for a hoodie table from the HoodieCommitMetadata of the instant.
   *
   * @return history schemas string for this table
   */
  public Option<String> getTableHistorySchemaStrFromCommitMetadata() {
    // now we only support FileBaseInternalSchemaManager
    FileBasedInternalSchemaStorageManager manager = new FileBasedInternalSchemaStorageManager(metaClient);
    String result = manager.getHistorySchemaStr();
    return result.isEmpty() ? Option.empty() : Option.of(result);
  }

  /**
   * NOTE: This method could only be used in tests
   *
   * @VisibleForTesting
   */
  public boolean hasOperationField() {
    try {
      HoodieSchema tableSchema = getTableSchemaFromDataFile();
      return tableSchema.getField(HoodieRecord.OPERATION_METADATA_FIELD).isPresent();
    } catch (Exception e) {
      log.info("Failed to read operation field from schema ({})", e.getMessage());
      return false;
    }
  }

  private Option<Pair<HoodieInstant, HoodieCommitMetadata>> getLatestCommitMetadataWithValidSchema() {
    if (latestCommitWithValidSchema == null) {
      boolean filterForSchemaMutableOperations = false;
      Option<Pair<HoodieInstant, HoodieCommitMetadata>> instantAndCommitMetadata =
          metaClient.getActiveTimeline().getLastCommitMetadataWithValidSchema(filterForSchemaMutableOperations);
      if (instantAndCommitMetadata.isPresent()) {
        HoodieInstant instant = instantAndCommitMetadata.get().getLeft();
        HoodieCommitMetadata metadata = instantAndCommitMetadata.get().getRight();
        synchronized (this) {
          if (latestCommitWithValidSchema == null) {
            latestCommitWithValidSchema = instant;
          }
          commitMetadataCache.get().putIfAbsent(instant, metadata);
        }
      }
    }

    return Option.ofNullable(latestCommitWithValidSchema)
        .map(instant -> Pair.of(instant, commitMetadataCache.get().get(instant)));
  }

  private Option<Pair<HoodieInstant, HoodieCommitMetadata>> getLatestCommitMetadataWithInsertOrUpdate() {
    if (latestCommitWithValidSchema != null && commitMetadataCache.get().containsKey(latestCommitWithValidSchema)) {
      HoodieCommitMetadata commitMetadata = commitMetadataCache.get().get(latestCommitWithValidSchema);
      if (commitHasInsertOrUpdate(commitMetadata)) {
        latestCommitWithInsertOrUpdate = latestCommitWithValidSchema;
      }
    }
    if (latestCommitWithInsertOrUpdate == null) {
      getLatestCommitWithInsertOrUpdate().ifPresent(instantAndCommitMetadata -> {
        HoodieInstant instant = instantAndCommitMetadata.getLeft();
        HoodieCommitMetadata metadata = instantAndCommitMetadata.getRight();
        synchronized (this) {
          if (latestCommitWithInsertOrUpdate == null) {
            latestCommitWithInsertOrUpdate = instant;
          }
          commitMetadataCache.get().putIfAbsent(instant, metadata);
        }
      });
    }

    return Option.ofNullable(latestCommitWithInsertOrUpdate)
        .map(instant -> Pair.of(instant, commitMetadataCache.get().get(instant)));
  }

  private Option<Pair<HoodieInstant, HoodieCommitMetadata>> getLatestCommitWithInsertOrUpdate() {
    HoodieTimeline commitsTimeline = metaClient.getCommitsTimeline().filterCompletedInstants();
    return Option.fromJavaOptional(commitsTimeline.getReverseOrderedInstants()
        .map(instant -> {
          try {
            HoodieCommitMetadata commitMetadata = commitsTimeline.readCommitMetadata(instant);
            return Pair.of(instant, commitMetadata);
          } catch (IOException e) {
            throw new HoodieIOException(String.format("Failed to fetch HoodieCommitMetadata for instant (%s)", instant), e);
          }
        })
        .filter(pair -> commitHasInsertOrUpdate(pair.getRight()))
        .findFirst());
  }

  private boolean commitHasInsertOrUpdate(HoodieCommitMetadata commitMetadata) {
    return commitMetadata.getPartitionToWriteStats().values().stream().flatMap(Collection::stream)
        .anyMatch(writeStat -> writeStat.getNumInserts() > 0 || writeStat.getNumUpdateWrites() > 0);
  }

  private HoodieCommitMetadata getCachedCommitMetadata(HoodieInstant instant) {
    return commitMetadataCache.get()
        .computeIfAbsent(instant, (missingInstant) -> {
          HoodieTimeline timeline = metaClient.getActiveTimeline().getCommitsTimeline().filterCompletedInstants();
          try {
            return timeline.readCommitMetadata(missingInstant);
          } catch (IOException e) {
            throw new HoodieIOException(String.format("Failed to fetch HoodieCommitMetadata for instant (%s)", missingInstant), e);
          }
        });
  }

  private HoodieSchema fetchSchemaFromFiles(Stream<StoragePath> filePaths) {
    return filePaths.map(filePath -> {
      try {
        if (FSUtils.isLogFile(filePath)) {
          // this is a log file
          return readSchemaFromLogFile(filePath);
        } else {
          return HoodieIOFactory.getIOFactory(metaClient.getStorage())
              .getFileFormatUtils(filePath).readSchema(metaClient.getStorage(), filePath);
        }
      } catch (IOException e) {
        throw new HoodieIOException("Failed to read schema from file: " + filePath, e);
      }
    }).filter(Objects::nonNull).findFirst().orElse(null);
  }

  public static HoodieSchema appendPartitionColumns(HoodieSchema dataSchema, Option<String[]> partitionFields) {
    // In cases when {@link DROP_PARTITION_COLUMNS} config is set true, partition columns
    // won't be persisted w/in the data files, and therefore we need to append such columns
    // when schema is parsed from data files
    //
    // Here we append partition columns with {@code StringType} as the data type
    if (!partitionFields.isPresent() || partitionFields.get().length == 0) {
      return dataSchema;
    }

    boolean hasPartitionColNotInSchema = Arrays.stream(partitionFields.get()).anyMatch(pf -> dataSchema.getField(pf).isEmpty());
    boolean hasPartitionColInSchema = Arrays.stream(partitionFields.get()).anyMatch(pf -> dataSchema.getField(pf).isPresent());
    if (hasPartitionColNotInSchema && hasPartitionColInSchema) {
      throw new HoodieSchemaException("Partition columns could not be partially contained w/in the data schema");
    }

    if (hasPartitionColNotInSchema) {
      // when hasPartitionColNotInSchema is true and hasPartitionColInSchema is false, all partition columns
      // are not in originSchema. So we create and add them.
      List<HoodieSchemaField> newFields = new ArrayList<>();
      for (String partitionField: partitionFields.get()) {
        newFields.add(HoodieSchemaField.of(
            partitionField, HoodieSchema.createNullable(HoodieSchemaType.STRING), "", HoodieSchema.NULL_VALUE));
      }
      return HoodieSchemaUtils.appendFieldsToSchema(dataSchema, newFields);
    }

    return dataSchema;
  }

  private Supplier<Exception> schemaNotFoundError() {
    return () -> new HoodieSchemaNotFoundException("No schema found for table at " + metaClient.getBasePath());
  }
}
