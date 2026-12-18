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

package org.apache.hudi.table.format.mor;

import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.model.HoodieBaseFile;
import org.apache.hudi.common.model.HoodieFileFormat;
import org.apache.hudi.common.model.HoodieFileGroupId;
import org.apache.hudi.common.model.HoodieLogFile;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaCache;
import org.apache.hudi.common.table.read.HoodieRecordReader;
import org.apache.hudi.common.table.read.TableState;
import org.apache.hudi.common.util.HoodieStorageUtils;
import org.apache.hudi.common.util.ValidationUtils;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.configuration.HadoopConfigurations;
import org.apache.hudi.configuration.OptionsResolver;
import org.apache.hudi.hadoop.fs.HadoopFSUtils;
import org.apache.hudi.source.ExpressionPredicates.Predicate;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.table.format.FilePathUtils;
import org.apache.hudi.table.format.FormatUtils;
import org.apache.hudi.table.format.InternalSchemaManager;
import org.apache.hudi.table.format.RecordIterators;
import org.apache.hudi.util.FlinkWriteClients;
import org.apache.hudi.util.StreamerUtil;
import org.apache.hudi.util.VectorConversionUtils;

import lombok.Getter;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.io.DefaultInputSplitAssigner;
import org.apache.flink.api.common.io.RichInputFormat;
import org.apache.flink.api.common.io.statistics.BaseStatistics;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.io.InputSplitAssigner;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.DataType;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * The base InputFormat class to read from Hoodie data + log files.
 *
 * <P>Use {@code ParquetRecordReader} to read files instead of {@link org.apache.flink.core.fs.FSDataInputStream},
 * overrides {@link #createInputSplits(int)} and {@link #close()} to change the behaviors.
 */
public class MergeOnReadInputFormat
    extends RichInputFormat<RowData, MergeOnReadInputSplit> {

  private static final long serialVersionUID = 1L;

  @Getter
  protected final Configuration conf;

  protected transient org.apache.hadoop.conf.Configuration hadoopConf;

  protected final MergeOnReadTableState<MergeOnReadInputSplit> tableState;

  /**
   * Uniform iterator view for the underneath records.
   */
  private transient ClosableIterator<RowData> iterator;

  // for project push down
  /**
   * Full table names.
   */
  private final String[] fieldNames;

  /**
   * Full field data types.
   */
  private final DataType[] fieldTypes;
  private transient DataType[] readFieldTypes;
  private transient Map<Integer, HoodieSchema.Vector> vectorColumnInfo;
  private transient HoodieSchema requiredSchema;

  /**
   * Required field positions.
   */
  private final int[] requiredPos;

  // for predicate push down
  private final List<Predicate> predicates;

  // for limit push down
  /**
   * Limit for the reader, -1 when the reading is not limited.
   */
  private final long limit;

  /**
   * Recording the current read count for limit check.
   */
  private long currentReadCount = 0;

  /**
   * Flag saying whether to emit the deletes. In streaming read mode, downstream
   * operators need the DELETE messages to retract the legacy accumulator.
   */
  protected boolean emitDelete;

  /**
   * Table name
   */
  @Getter
  private String tableName;

  protected final InternalSchemaManager internalSchemaManager;

  // Only the active split holds these references. The scan or batch owns its snapshot.
  protected transient TableState readerTableState;
  private transient InternalSchemaManager readerSchemaManager;
  protected transient HoodieStorage storage;

  /**
   * The hoodie write configuration.
   */
  protected transient HoodieWriteConfig writeConfig;

  protected MergeOnReadInputFormat(
      Configuration conf,
      MergeOnReadTableState tableState,
      List<DataType> fieldTypes,
      List<Predicate> predicates,
      long limit,
      boolean emitDelete,
      InternalSchemaManager internalSchemaManager) {
    this.conf = conf;
    this.tableState = tableState;
    this.fieldNames = tableState.getRowType().getFieldNames().toArray(new String[0]);
    this.fieldTypes = fieldTypes.toArray(new DataType[0]);
    // Needs improvement: this requiredPos is only suitable for parquet reader,
    // because we need to
    this.requiredPos = tableState.getRequiredPositions();
    this.predicates = predicates;
    this.limit = limit;
    this.emitDelete = emitDelete;
    this.internalSchemaManager = internalSchemaManager;
  }

  /**
   * Returns the builder for {@link MergeOnReadInputFormat}.
   */
  public static Builder builder() {
    return new Builder();
  }

  public boolean resolvesSchemaVersions() {
    return !internalSchemaManager.getQuerySchema().isEmptySchema();
  }

  @Override
  public void open(MergeOnReadInputSplit split) throws IOException {
    open(split, tableState.getPlanningSnapshot());
  }

  /** Opens a split with the snapshot of its scan or streaming batch, if available. */
  public void open(MergeOnReadInputSplit split, @Nullable TableState snapshot) throws IOException {
    if (storage == null) {
      hadoopConf = HadoopConfigurations.getHadoopConf(conf);
      writeConfig = FlinkWriteClients.getHoodieClientConfig(conf);
      storage = HoodieStorageUtils.getStorage(conf.get(FlinkOptions.PATH), HadoopFSUtils.getStorageConf(hadoopConf));
    }

    bindTableState(snapshot);
    currentReadCount = 0L;
    iterator = initIterator(split);
    mayShiftInputSplit(split);
  }

  private void bindTableState(@Nullable TableState snapshot) {
    if (snapshot == null) {
      // Lookup joins and standalone formats read the current metadata at split open.
      readerTableState = TableState.fromMetaClient(StreamerUtil.metaClientForReader(conf, hadoopConf));
      readerSchemaManager = internalSchemaManager;
    } else {
      readerTableState = snapshot;
      readerSchemaManager = resolvesSchemaVersions() ? internalSchemaManager.copy(snapshot) : internalSchemaManager;
    }
    tableName = readerTableState.getTableConfig().getTableName();
  }

  protected ClosableIterator<RowData> initIterator(MergeOnReadInputSplit split) throws IOException {
    String mergeType = split.getMergeType();
    if (!split.getBasePath().isPresent()) {
      if (OptionsResolver.emitDeletes(conf)) {
        mergeType = FlinkOptions.REALTIME_SKIP_MERGE;
      } else {
        // always merge records in log files if there is no base file (aligned with legacy behaviour)
        mergeType = FlinkOptions.REALTIME_PAYLOAD_COMBINE;
      }
    }
    ValidationUtils.checkArgument(
        mergeType.equals(FlinkOptions.REALTIME_SKIP_MERGE) || mergeType.equals(FlinkOptions.REALTIME_PAYLOAD_COMBINE),
        "Unable to select an Iterator to read the Hoodie MOR File Split for "
            + "file path: " + split.getBasePath()
            + "log paths: " + split.getLogPaths()
            + "hoodie table path: " + split.getTablePath()
            + "flink partition Index: " + split.getSplitNumber()
            + "merge type: " + split.getMergeType());
    final HoodieSchema tableSchema = HoodieSchemaCache.intern(
        HoodieSchema.parse(tableState.getTableSchema()));
    final HoodieSchema requiredSchema = HoodieSchemaCache.intern(
        HoodieSchema.parse(tableState.getRequiredSchema()));
    return getSplitRowIterator(split, tableSchema, requiredSchema, mergeType, emitDelete);
  }

  @Override
  public void configure(Configuration configuration) {
    // no operation
    // may support nested files in the future.
  }

  @Override
  public BaseStatistics getStatistics(BaseStatistics baseStatistics) {
    // statistics not supported yet.
    return null;
  }

  @Override
  public MergeOnReadInputSplit[] createInputSplits(int minNumSplits) {
    return this.tableState.getInputSplits().toArray(new MergeOnReadInputSplit[0]);
  }

  @Override
  public InputSplitAssigner getInputSplitAssigner(MergeOnReadInputSplit[] mergeOnReadInputSplits) {
    return new DefaultInputSplitAssigner(mergeOnReadInputSplits);
  }

  @Override
  public boolean reachedEnd() throws IOException {
    if (limit > 0 && currentReadCount >= limit) {
      return true;
    } else {
      // log file reaches end ?
      return !this.iterator.hasNext();
    }
  }

  @Override
  public RowData nextRecord(RowData o) {
    currentReadCount++;
    return this.iterator.next();
  }

  public boolean isClosed() {
    return iterator == null;
  }

  @Override
  public void close() throws IOException {
    try {
      if (iterator != null) {
        iterator.close();
      }
    } finally {
      iterator = null;
      readerTableState = null;
      readerSchemaManager = null;
    }
  }

  // -------------------------------------------------------------------------
  //  Utilities
  // -------------------------------------------------------------------------

  /**
   * Shifts the input split by its consumed records number.
   *
   * <p>Note: This action is time-consuming.
   */
  private void mayShiftInputSplit(MergeOnReadInputSplit split) throws IOException {
    if (split.isConsumed()) {
      // if the input split has been consumed before,
      // shift the input split with consumed num of records first
      for (long i = 0; i < split.getConsumed() && !reachedEnd(); i++) {
        nextRecord(null);
      }
    }
  }

  protected ClosableIterator<RowData> getBaseFileIterator(String path) throws IOException {
    if (path.endsWith(HoodieFileFormat.LANCE.getFileExtension())) {
      if (requiredSchema == null) {
        requiredSchema = HoodieSchemaCache.intern(HoodieSchema.parse(tableState.getRequiredSchema()));
      }
      return FormatUtils.getLanceRecordIterator(path, requiredSchema, hadoopConf);
    }
    if (path.endsWith(HoodieFileFormat.ORC.getFileExtension())) {
      if (requiredSchema == null) {
        requiredSchema = HoodieSchemaCache.intern(HoodieSchema.parse(tableState.getRequiredSchema()));
      }
      return FormatUtils.getOrcRecordIterator(path, requiredSchema, hadoopConf);
    }

    if (readFieldTypes == null) {
      HoodieSchema tableSchema = HoodieSchema.parse(tableState.getTableSchema());
      vectorColumnInfo = VectorConversionUtils.detectVectorColumns(fieldNames, requiredPos, tableSchema);
      readFieldTypes = VectorConversionUtils.getParquetReadFieldTypes(fieldNames, fieldTypes, tableSchema);
    }

    LinkedHashMap<String, Object> partObjects = FilePathUtils.generatePartitionSpecs(
        path,
        Arrays.asList(fieldNames),
        Arrays.asList(fieldTypes),
        conf.get(FlinkOptions.PARTITION_DEFAULT_NAME),
        conf.get(FlinkOptions.PARTITION_PATH_FIELD),
        conf.get(FlinkOptions.HIVE_STYLE_PARTITIONING)
    );

    ClosableIterator<RowData> rows = RecordIterators.getParquetRecordIterator(
        internalSchemaManager,
        this.conf.get(FlinkOptions.READ_UTC_TIMEZONE),
        true,
        HadoopConfigurations.getParquetConf(this.conf, hadoopConf),
        fieldNames,
        readFieldTypes,
        partObjects,
        requiredPos,
        2048,
        new org.apache.flink.core.fs.Path(path),
        0,
        Long.MAX_VALUE, // read the whole file
        predicates);
    return vectorColumnInfo.isEmpty() ? rows
        : VectorConversionUtils.wrapVectorColumnIterator(rows, fieldTypes, requiredPos, vectorColumnInfo);
  }

  /**
   * Get a {@link RowData} iterator using a {@link HoodieRecordReader}.
   *
   * @param split          input split
   * @param tableSchema    schema of the table
   * @param requiredSchema required query schema
   * @param mergeType      merge type for FileGroup reader
   * @param emitDelete     flag saying whether DELETE record should be emitted
   *
   * @return {@link RowData} iterator for the given split.
   */
  protected ClosableIterator<RowData> getSplitRowIterator(
      MergeOnReadInputSplit split,
      HoodieSchema tableSchema,
      HoodieSchema requiredSchema,
      String mergeType,
      boolean emitDelete) throws IOException {
    HoodieRecordReader<RowData> recordReader = createRecordReader(split, tableSchema, requiredSchema, mergeType, emitDelete);
    return recordReader.getClosableIterator();
  }

  /**
   * Create a {@link HoodieRecordReader}.
   *
   * @param split          input split
   * @param tableSchema    schema of the table
   * @param requiredSchema required query schema
   * @param mergeType      merge type for FileGroup reader
   * @param emitDelete     flag saying whether DELETE record should be emitted
   *
   * @return A {@link HoodieRecordReader}.
   */
  protected HoodieRecordReader<RowData> createRecordReader(
      MergeOnReadInputSplit split,
      HoodieSchema tableSchema,
      HoodieSchema requiredSchema,
      String mergeType,
      boolean emitDelete) {
    FileSlice fileSlice = new FileSlice(
        // partitionPath is not needed for FG reader on Flink
        new HoodieFileGroupId("", split.getFileId()),
        // baseInstantTime in FileSlice is not used in FG reader
        "",
        split.getBasePath().map(HoodieBaseFile::new).orElse(null),
        split.getLogPaths().map(logFiles -> logFiles.stream().map(HoodieLogFile::new).collect(Collectors.toList())).orElse(Collections.emptyList()));
    return FormatUtils.createRecordReader(readerTableState, storage, writeConfig, readerSchemaManager, fileSlice,
        tableSchema, requiredSchema, split.getLatestCommit(), mergeType, emitDelete, predicates, split.getInstantRange());
  }

  // -------------------------------------------------------------------------
  //  Inner Class
  // -------------------------------------------------------------------------

  /**
   * Builder for {@link MergeOnReadInputFormat}.
   */
  public static class Builder {
    protected Configuration conf;
    protected MergeOnReadTableState tableState;
    protected List<DataType> fieldTypes;
    protected List<Predicate> predicates = Collections.emptyList();
    protected long limit = -1;
    protected boolean emitDelete = false;
    protected InternalSchemaManager internalSchemaManager = InternalSchemaManager.DISABLED;

    public Builder config(Configuration conf) {
      this.conf = conf;
      return this;
    }

    public Builder tableState(MergeOnReadTableState tableState) {
      this.tableState = tableState;
      return this;
    }

    public Builder fieldTypes(List<DataType> fieldTypes) {
      this.fieldTypes = fieldTypes;
      return this;
    }

    public Builder predicates(List<Predicate> predicates) {
      this.predicates = predicates;
      return this;
    }

    public Builder limit(long limit) {
      this.limit = limit;
      return this;
    }

    public Builder emitDelete(boolean emitDelete) {
      this.emitDelete = emitDelete;
      return this;
    }

    public Builder internalSchemaManager(InternalSchemaManager internalSchemaManager) {
      this.internalSchemaManager = internalSchemaManager;
      return this;
    }

    public MergeOnReadInputFormat build() {
      return new MergeOnReadInputFormat(conf, tableState,
          fieldTypes, predicates, limit, emitDelete, internalSchemaManager);
    }
  }

  // -------------------------------------------------------------------------
  //  Utilities
  // -------------------------------------------------------------------------

  @VisibleForTesting
  public void isEmitDelete(boolean emitDelete) {
    this.emitDelete = emitDelete;
  }
}
