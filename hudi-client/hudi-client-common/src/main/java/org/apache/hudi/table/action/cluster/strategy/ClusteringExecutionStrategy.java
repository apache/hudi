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

package org.apache.hudi.table.action.cluster.strategy;

import org.apache.hudi.avro.model.HoodieClusteringPlan;
import org.apache.hudi.common.FormatMetaColumn;
import org.apache.hudi.common.ResolvedDeletionVectors;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.engine.HoodieEngineContext;
import org.apache.hudi.common.engine.HoodieReaderContext;
import org.apache.hudi.common.engine.ReaderContextFactory;
import org.apache.hudi.common.model.BaseFile;
import org.apache.hudi.common.model.ClusteringOperation;
import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.model.HoodieBaseFile;
import org.apache.hudi.common.model.HoodieLogFile;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieRecord.HoodieRecordType;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaUtils;
import org.apache.hudi.common.schema.internal.InternalSchema;
import org.apache.hudi.common.schema.internal.utils.SerDeHelper;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.read.FormatMetaColumnHandler;
import org.apache.hudi.common.table.read.HoodieFileGroupReader;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.StringUtils;
import org.apache.hudi.common.util.ValidationUtils;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.exception.HoodieClusteringException;
import org.apache.hudi.exception.HoodieNotSupportedException;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.table.HoodieTable;
import org.apache.hudi.table.action.HoodieWriteMetadata;
import org.apache.hudi.table.action.TableServiceDeletionVectors;

import lombok.AccessLevel;
import lombok.Getter;

import java.io.IOException;
import java.io.Serializable;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.apache.hudi.common.config.HoodieCommonConfig.DISK_MAP_BITCASK_COMPRESSION_ENABLED;
import static org.apache.hudi.common.config.HoodieCommonConfig.SPILLABLE_DISK_MAP_TYPE;
import static org.apache.hudi.common.config.HoodieMemoryConfig.MAX_MEMORY_FOR_MERGE;
import static org.apache.hudi.common.config.HoodieReaderConfig.MERGE_USE_RECORD_POSITIONS;

/**
 * Pluggable implementation for writing data into new file groups based on ClusteringPlan.
 */
public abstract class ClusteringExecutionStrategy<T, I, K, O> implements Serializable {

  @Getter(AccessLevel.PROTECTED)
  private final HoodieTable<T, I, K, O> hoodieTable;
  @Getter(AccessLevel.PROTECTED)
  private final transient HoodieEngineContext engineContext;
  @Getter(AccessLevel.PROTECTED)
  protected HoodieWriteConfig writeConfig;
  protected final HoodieRecordType recordType;
  protected final HoodieSchema readerSchemaWithMetaFields;

  /**
   * Deletion vectors of the base files of the plan, resolved on the driver before its groups are read; empty when the
   * strategy did not resolve them, and the file group reader then refuses the base files of a table whose deletes may
   * live only in deletion vectors.
   */
  private Option<ResolvedDeletionVectors> deletionVectors = Option.empty();

  public ClusteringExecutionStrategy(HoodieTable table, HoodieEngineContext engineContext, HoodieWriteConfig writeConfig) {
    this.writeConfig = writeConfig;
    this.hoodieTable = table;
    this.engineContext = engineContext;
    this.recordType = table.getConfig().getRecordMerger().getRecordType();
    this.readerSchemaWithMetaFields = addMetaFieldsAndFormatMetaColumns(HoodieSchema.parse(writeConfig.getSchema()));
  }

  /**
   * Execute clustering to write inputRecords into new files as defined by rules in strategy parameters. The number of new
   * file groups created is bounded by numOutputGroups.
   * Note that commit is not done as part of strategy. commit is callers responsibility.
   */
  public abstract HoodieWriteMetadata<O> performClustering(final HoodieClusteringPlan clusteringPlan, final HoodieSchema schema, final String instantTime);

  /**
   * Makes the write handles of the given write config store the format meta columns the table format declares,
   * after the columns of the table, as the records read for clustering have them, see {@link #getFileGroupReader}.
   */
  protected void setFormatMetaColumnsWriteSchema(HoodieWriteConfig groupWriteConfig) {
    List<FormatMetaColumn> formatMetaColumns = hoodieTable.getMetaClient().getTableFormat().getFormatMetaColumns();
    if (!formatMetaColumns.isEmpty()) {
      groupWriteConfig.setValue(HoodieWriteConfig.WRITE_SCHEMA_OVERRIDE,
          HoodieSchemaUtils.appendFormatMetaColumns(HoodieSchema.parse(groupWriteConfig.getWriteSchema()), formatMetaColumns).toString());
    }
  }

  /**
   * Returns the given write schema with the Hudi meta fields and the format meta columns the table format declares,
   * the schema of the records read for clustering, see {@link #getFileGroupReader}.
   */
  protected final HoodieSchema addMetaFieldsAndFormatMetaColumns(HoodieSchema writeSchema) {
    return HoodieSchemaUtils.addMetadataFields(HoodieSchemaUtils.appendFormatMetaColumns(
        writeSchema, hoodieTable.getMetaClient().getTableFormat().getFormatMetaColumns()));
  }

  /**
   * Fails if the table format declares format meta columns, for a strategy that does not carry them over.
   */
  protected void checkNoFormatMetaColumns() {
    FormatMetaColumn.checkNotDeclared(hoodieTable.getMetaClient().getTableFormat(), getClass());
  }

  protected ClosableIterator<HoodieRecord<T>> getRecordIterator(ReaderContextFactory<T> readerContextFactory, ClusteringOperation operation, String instantTime, long maxMemory) {
    TypedProperties props = getReaderProperties(maxMemory);

    HoodieTable table = getHoodieTable();

    FileSlice fileSlice = clusteringOperationToFileSlice(table.getMetaClient().getBasePath().toString(), operation);
    final boolean usePosition = getWriteConfig().getBooleanOrDefault(MERGE_USE_RECORD_POSITIONS);
    Option<InternalSchema> internalSchema = SerDeHelper.fromJson(getWriteConfig().getInternalSchema());
    try {
      return getFileGroupReader(table.getMetaClient(), fileSlice, readerSchemaWithMetaFields, internalSchema,
              readerContextFactory, instantTime, props, usePosition).getClosableHoodieRecordIterator();
    } catch (IOException e) {
      throw new HoodieClusteringException("Error reading file slices", e);
    }
  }

  protected TypedProperties getReaderProperties(long maxMemory) {
    HoodieWriteConfig config = getWriteConfig();
    // Seed from the full write config so that merge-related properties (e.g. the custom record
    // merger impl classes, merge mode and strategy id) are propagated to the file group reader.
    // Without this, reading source file groups with a CUSTOM merge mode fails to resolve the
    // configured merger (HUDI-18980). This mirrors the compaction read path.
    TypedProperties props = TypedProperties.copy(config.getProps());
    // Don't pin SPILLABLE_MAP_BASE_PATH here: this runs on the driver, and props flow into
    // executor task closures, so a value resolved here (e.g. via FileIOUtils.getDefaultSpillableMapBasePath())
    // would apply to every executor regardless of its own local disks. Leaving it unset lets each
    // consumer (e.g. FileGroupRecordBuffer) resolve it lazily inside the executor.
    props.setProperty(SPILLABLE_DISK_MAP_TYPE.key(), config.getCommonConfig().getSpillableDiskMapType().toString());
    props.setProperty(DISK_MAP_BITCASK_COMPRESSION_ENABLED.key(), Boolean.toString(config.getCommonConfig().isBitCaskDiskMapCompressionEnabled()));
    props.setProperty(MAX_MEMORY_FOR_MERGE.key(), Long.toString(maxMemory));
    return props;
  }

  /**
   * Construct FileSlice from a given clustering operation {@code clusteringOperation}.
   */
  protected FileSlice clusteringOperationToFileSlice(String basePath, ClusteringOperation clusteringOperation) {
    String partitionPath = clusteringOperation.getPartitionPath();
    Option<HoodieBaseFile> baseFile;
    if (!StringUtils.isNullOrEmpty(clusteringOperation.getDataFilePath())) {
      BaseFile bootstrapFile = StringUtils.isNullOrEmpty(clusteringOperation.getBootstrapFilePath()) ? null
          : new BaseFile(new StoragePath(basePath, clusteringOperation.getBootstrapFilePath()).toString());
      baseFile = Option.of(new HoodieBaseFile(new StoragePath(basePath, clusteringOperation.getDataFilePath()).toString(), bootstrapFile));
    } else {
      baseFile = Option.empty();
    }
    List<HoodieLogFile> logFiles = clusteringOperation.getDeltaFilePaths().stream().map(path -> new StoragePath(basePath, path)).map(HoodieLogFile::new).collect(Collectors.toList());

    ValidationUtils.checkState(!baseFile.isEmpty() || !logFiles.isEmpty(), () -> "Both base file and log files are missing from this clustering operation " + clusteringOperation);
    String baseInstantTime = baseFile.map(HoodieBaseFile::getCommitTime).orElseGet(() -> logFiles.get(0).getDeltaCommitTime());
    FileSlice fileSlice = new FileSlice(partitionPath, baseInstantTime, clusteringOperation.getFileId());
    baseFile.ifPresent(fileSlice::setBaseFile);
    logFiles.forEach(fileSlice::addLogFile);
    return deletionVectors.map(resolved -> resolved.attachTo(Collections.singletonList(fileSlice)).get(0)).orElse(fileSlice);
  }

  /**
   * Resolves the deletion vectors of the base files of the plan, so the file groups clustering writes leave out the
   * rows they delete. Called on the driver before any group is read.
   */
  protected final void resolveDeletionVectors(HoodieClusteringPlan clusteringPlan) {
    String basePath = hoodieTable.getMetaClient().getBasePath().toString();
    Map<String, List<HoodieBaseFile>> baseFilesByPartition = clusteringPlan.getInputGroups().stream()
        .flatMap(group -> group.getSlices().stream())
        .map(slice -> clusteringOperationToFileSlice(basePath, ClusteringOperation.create(slice)))
        .filter(fileSlice -> fileSlice.getBaseFile().isPresent())
        .collect(Collectors.groupingBy(FileSlice::getPartitionPath, Collectors.mapping(fileSlice -> fileSlice.getBaseFile().get(), Collectors.toList())));
    deletionVectors = TableServiceDeletionVectors.resolve(hoodieTable.getMetaClient(), baseFilesByPartition);
  }

  /**
   * Returns the state of the table format the deletion vectors of the plan were resolved against, empty when the
   * strategy resolved none.
   */
  public final Option<String> getDeletionVectorStateId() {
    return deletionVectors.map(ResolvedDeletionVectors::getStateId);
  }

  /**
   * Fails on a table whose deletes may live only in deletion vectors, for a strategy that rewrites base files without
   * reading their records.
   */
  protected void checkNoDeletionVectors() {
    if (hoodieTable.getMetaClient().getTableConfig().isDeletionVectorsEnabled()) {
      throw new HoodieNotSupportedException(getClass().getSimpleName() + " rewrites base files without applying deletion vectors, which table "
          + hoodieTable.getMetaClient().getBasePath() + " keeps its deletes in (" + HoodieTableConfig.DELETION_VECTORS_ENABLE.key() + "=true)");
    }
  }

  /**
   * Returns a reader of the records of the file slice. When the table format declares format meta columns, the reader
   * schema has them, the records carried over unchanged from the base file keep their values and the records a log
   * file changes get their values on write for the given instant.
   */
  protected static <R> HoodieFileGroupReader<R> getFileGroupReader(HoodieTableMetaClient metaClient, FileSlice fileSlice, HoodieSchema readerSchema, Option<InternalSchema> internalSchemaOption,
                                                                   ReaderContextFactory<R> readerContextFactory, String instantTime,
                                                                   TypedProperties properties, boolean usePosition) {
    HoodieReaderContext<R> readerContext = readerContextFactory.getContext();
    return HoodieFileGroupReader.<R>builder()
        .withReaderContext(readerContext)
        .withHoodieTableMetaClient(metaClient)
        .withLatestCommitTime(instantTime)
        .withBaseFileOption(fileSlice.getBaseFile())
        .withLogFiles(fileSlice.getLogFiles())
        .withDeletionVector(fileSlice.isDeletionVectorResolved() ? fileSlice.getDeletionVector() : null)
        .withDeletionVectorSupport(metaClient.getTableFormat().getDeletionVectorSupport().orElse(null))
        .withPartitionPath(fileSlice.getPartitionPath())
        .withDataSchema(readerSchema)
        .withRequestedSchema(readerSchema)
        .withInternalSchemaOpt(internalSchemaOption)
        .withShouldUseRecordPosition(usePosition)
        .withProps(properties)
        .withFormatMetaColumnHandler(FormatMetaColumnHandler.create(readerContext.getRecordContext(),
            metaClient.getTableFormat().getFormatMetaColumns(), metaClient, fileSlice.getBaseFile(), instantTime))
        .build();
  }
}
