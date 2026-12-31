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

package org.apache.hudi.sink.clustering;

import org.apache.hudi.adapter.MaskingOutputAdapter;
import org.apache.hudi.adapter.Utils;
import org.apache.hudi.client.HoodieFlinkWriteClient;
import org.apache.hudi.client.WriteStatus;
import org.apache.hudi.common.FormatMetaColumn;
import org.apache.hudi.common.config.HoodieStorageConfig;
import org.apache.hudi.common.model.ClusteringOperation;
import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.model.HoodieBaseFile;
import org.apache.hudi.common.model.HoodieFileGroupId;
import org.apache.hudi.common.model.HoodieLogFile;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaUtils;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.read.HoodieRecordReader;
import org.apache.hudi.common.util.CollectionUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.common.util.collection.CloseableConcatenatingIterator;
import org.apache.hudi.common.util.collection.CloseableMappingIterator;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.configuration.OptionsResolver;
import org.apache.hudi.core.io.storage.HoodieFileReaderFactory;
import org.apache.hudi.core.io.storage.HoodieIOFactory;
import org.apache.hudi.exception.HoodieClusteringException;
import org.apache.hudi.exception.HoodieNotSupportedException;
import org.apache.hudi.io.MergeUtils;
import org.apache.hudi.metrics.FlinkClusteringMetrics;
import org.apache.hudi.sink.bulk.BulkInsertWriterHelper;
import org.apache.hudi.sink.bulk.sort.SortOperatorGen;
import org.apache.hudi.sink.utils.NonThrownExecutor;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.table.HoodieFlinkTable;
import org.apache.hudi.table.format.FormatUtils;
import org.apache.hudi.table.format.HoodieRowDataParquetReader;
import org.apache.hudi.table.format.InternalSchemaManager;
import org.apache.hudi.util.DataTypeUtils;
import org.apache.hudi.util.FlinkTaskContextSupplier;
import org.apache.hudi.util.FlinkWriteClients;
import org.apache.hudi.util.HoodieSchemaConverter;
import org.apache.hudi.utils.RuntimeContextUtils;

import lombok.extern.slf4j.Slf4j;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.runtime.memory.MemoryManager;
import org.apache.flink.streaming.api.graph.StreamConfig;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.operators.Output;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.runtime.tasks.ProcessingTimeService;
import org.apache.flink.streaming.runtime.tasks.StreamTask;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.binary.BinaryRowData;
import org.apache.flink.table.runtime.generated.GeneratedRecordComparator;
import org.apache.flink.table.runtime.generated.NormalizedKeyComputer;
import org.apache.flink.table.runtime.operators.TableStreamOperator;
import org.apache.flink.table.runtime.operators.sort.BinaryExternalSorter;
import org.apache.flink.table.runtime.typeutils.AbstractRowDataSerializer;
import org.apache.flink.table.runtime.typeutils.BinaryRowDataSerializer;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.runtime.util.StreamRecordCollector;
import org.apache.flink.table.types.logical.RowType;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;

/**
 * Operator to execute the actual clustering task assigned by the clustering plan task.
 * In order to execute scalable, the input should shuffle by the clustering event {@link ClusteringPlanEvent}.
 */
@Slf4j
public class ClusteringOperator extends TableStreamOperator<ClusteringCommitEvent> implements
    OneInputStreamOperator<ClusteringPlanEvent, ClusteringCommitEvent>, BoundedOneInput {

  private final Configuration conf;
  private final RowType rowType;
  private int taskID;
  private transient HoodieWriteConfig writeConfig;
  private transient HoodieFlinkTable<?> table;
  private transient HoodieSchema schema;
  private transient HoodieSchema readerSchema;
  private transient HoodieFlinkWriteClient writeClient;
  private transient StreamRecordCollector<ClusteringCommitEvent> collector;
  private transient BinaryRowDataSerializer binarySerializer;

  /**
   * Whether to execute clustering asynchronously.
   */
  private final boolean asyncClustering;

  /**
   * Whether the clustering sort is enabled.
   */
  private final boolean sortClusteringEnabled;

  /**
   * Executor service to execute the clustering task.
   */
  private transient NonThrownExecutor executor;

  private transient FlinkClusteringMetrics clusteringMetrics;

  public ClusteringOperator(Configuration conf, RowType rowType) {
    // copy a conf let following modification not to impact the global conf
    this.conf = new Configuration(conf);
    this.rowType = DataTypeUtils.addMetadataFields(rowType, false);
    this.asyncClustering = OptionsResolver.needsAsyncClustering(conf);
    this.sortClusteringEnabled = OptionsResolver.sortClusteringEnabled(conf);

    // override max parquet file size in conf
    this.conf.setString(HoodieStorageConfig.PARQUET_MAX_FILE_SIZE.key(),
        this.conf.get(FlinkOptions.CLUSTERING_PLAN_STRATEGY_TARGET_FILE_MAX_BYTES) + "");

    // target size should larger than small file limit
    this.conf.setString(FlinkOptions.CLUSTERING_PLAN_STRATEGY_SMALL_FILE_LIMIT.key(),
        Math.min(this.conf.get(FlinkOptions.CLUSTERING_PLAN_STRATEGY_TARGET_FILE_MAX_BYTES) / 1024 / 1024,
            this.conf.get(FlinkOptions.CLUSTERING_PLAN_STRATEGY_SMALL_FILE_LIMIT)) + "");
  }

  @Override
  public void setup(StreamTask<?, ?> containingTask, StreamConfig config, Output<StreamRecord<ClusteringCommitEvent>> output) {
    super.setup(containingTask, config, new MaskingOutputAdapter<>(output));
  }

  /**
   * The modifier of this method is updated to `protected` sink Flink 2.0, here we overwrite the method
   * with `public` modifier to make it compatible considering usage in hudi-flink module.
   */
  @Override
  public void setProcessingTimeService(ProcessingTimeService processingTimeService) {
    super.setProcessingTimeService(processingTimeService);
  }

  @Override
  public void open() throws Exception {
    super.open();

    this.taskID = RuntimeContextUtils.getIndexOfThisSubtask(getRuntimeContext());
    this.writeConfig = FlinkWriteClients.getHoodieClientConfig(this.conf, false, false);
    this.writeClient = FlinkWriteClients.createWriteClient(conf, getRuntimeContext());
    this.table = writeClient.getHoodieTable();
    FormatMetaColumn.checkNotDeclared(table.getMetaClient().getTableFormat(), getClass());

    this.schema = HoodieSchemaConverter.convertToSchema(
        rowType,
        HoodieSchemaUtils.getRecordQualifiedName(conf.get(FlinkOptions.TABLE_NAME)),
        conf.get(FlinkOptions.VECTOR_COLUMNS));
    // Since there exists discrepancies between flink and spark dealing with nullability of primary key field,
    // and there may be some files written by spark, force update schema as nullable to make sure clustering
    // scan successfully without schema validating exception.
    this.readerSchema = HoodieSchemaUtils.asNullable(schema);

    this.binarySerializer = new BinaryRowDataSerializer(rowType.getFieldCount());

    if (this.asyncClustering) {
      this.executor = NonThrownExecutor.builder(log).build();
    }

    this.collector = new StreamRecordCollector<>(output);

    registerMetrics();
  }

  @Override
  public void processElement(StreamRecord<ClusteringPlanEvent> element) throws Exception {
    final ClusteringPlanEvent event = element.getValue();
    final String instantTime = event.getClusteringInstantTime();
    final List<ClusteringOperation> clusteringOperations = event.getClusteringGroupInfo().getOperations();
    if (this.asyncClustering) {
      // executes the compaction task asynchronously to not block the checkpoint barrier propagate.
      executor.execute(
          () -> doClustering(instantTime, clusteringOperations),
          (errMsg, t) -> collector.collect(new ClusteringCommitEvent(instantTime, getFileIds(clusteringOperations), taskID)),
          "Execute clustering for instant %s from task %d", instantTime, taskID);
    } else {
      // executes the clustering task synchronously for batch mode.
      log.info("Execute clustering for instant {} from task {}", instantTime, taskID);
      doClustering(instantTime, clusteringOperations);
    }
  }

  @Override
  public void close() throws Exception {
    if (null != this.executor) {
      this.executor.close();
    }
    if (this.writeClient != null) {
      this.writeClient.close();
      this.writeClient = null;
    }
  }

  /**
   * End input action for batch source.
   */
  public void endInput() {
    // no operation
  }

  // -------------------------------------------------------------------------
  //  Utilities
  // -------------------------------------------------------------------------

  private void doClustering(String instantTime, List<ClusteringOperation> clusteringOperations) throws Exception {
    if (table.getMetaClient().getTableConfig().isDeletionVectorsEnabled()) {
      // The base files are read without the deletion vectors of the table format
      throw new HoodieNotSupportedException("Flink clustering does not apply deletion vectors, which table " + table.getMetaClient().getBasePath()
          + " keeps its deletes in (" + HoodieTableConfig.DELETION_VECTORS_ENABLE.key() + "=true)");
    }
    // Resolve the sort columns before any file is opened: a name the row type lacks, or a type the
    // generated comparator cannot order (MAP, VARIANT, ROW, ARRAY, ...), fails here by column name
    // rather than per record inside the sorter. Here and not in open() on purpose: the failure then
    // stays with this clustering task, as it did before the check existed -- run asynchronously it
    // becomes a failed commit event that rolls the instant back -- whereas a throw from open() fails
    // the operator on every restart and, on the ingestion pipeline, takes the write job down with it.
    SortOperatorGen sortOperatorGen = this.sortClusteringEnabled ? createSortOperatorGen() : null;
    clusteringMetrics.startClustering();
    try (BulkInsertWriterHelper writerHelper = new BulkInsertWriterHelper(this.conf, this.table, this.writeConfig,
        instantTime, this.taskID, RuntimeContextUtils.getNumberOfParallelSubtasks(getRuntimeContext()),
        RuntimeContextUtils.getAttemptNumber(getRuntimeContext()), this.rowType, true)) {
      ClosableIterator<RowData> iterator;
      if (clusteringOperations.stream().anyMatch(operation -> CollectionUtils.nonEmpty(operation.getDeltaFilePaths()))) {
        // if there are log files, we read all records into memory for a file group and apply updates.
        iterator = readRecordsForGroupWithLogs(clusteringOperations, instantTime);
      } else {
        // We want to optimize reading records for case there are no log files.
        iterator = readRecordsForGroupBaseFiles(clusteringOperations);
      }

      try (ClosableIterator<RowData> closeableIterator = iterator) {
        if (this.sortClusteringEnabled) {
          RowDataSerializer rowDataSerializer = new RowDataSerializer(rowType);
          BinaryExternalSorter sorter = initSorter(sortOperatorGen);
          try {
            while (closeableIterator.hasNext()) {
              RowData rowData = closeableIterator.next();
              BinaryRowData binaryRowData = rowDataSerializer.toBinaryRow(rowData).copy();
              sorter.write(binaryRowData);
            }

            BinaryRowData row = binarySerializer.createInstance();
            while ((row = sorter.getIterator().next(row)) != null) {
              writerHelper.write(row);
            }
          } finally {
            sorter.close();
          }
        } else {
          while (closeableIterator.hasNext()) {
            writerHelper.write(closeableIterator.next());
          }
        }
      }

      List<WriteStatus> writeStatuses = writerHelper.getWriteStatuses(this.taskID);
      clusteringMetrics.endClustering();
      collector.collect(new ClusteringCommitEvent(instantTime, getFileIds(clusteringOperations), writeStatuses, this.taskID));
    }
  }

  /**
   * Read records from baseFiles, apply updates and convert to Iterator.
   */
  @SuppressWarnings("unchecked")
  private ClosableIterator<RowData> readRecordsForGroupWithLogs(
      List<ClusteringOperation> clusteringOps, String instantTime) {
    List<ClosableIterator<RowData>> recordIterators = new ArrayList<>();
    long maxMemoryPerCompaction = MergeUtils.getMaxMemoryPerCompaction(new FlinkTaskContextSupplier(null), writeConfig);
    log.info("MaxMemoryPerCompaction run as part of clustering => {}", maxMemoryPerCompaction);

    for (ClusteringOperation clusteringOp : clusteringOps) {
      try {
        recordIterators.add(getRecordIterator(clusteringOp, instantTime));
      } catch (IOException e) {
        throw new HoodieClusteringException("Error reading input data for " + clusteringOp.getDataFilePath()
            + " and " + clusteringOp.getDeltaFilePaths(), e);
      }
    }
    return new CloseableConcatenatingIterator<>(recordIterators);
  }

  private ClosableIterator<RowData> getRecordIterator(ClusteringOperation clusterOperation, String instantTime) throws IOException {
    FileSlice fileSlice = new FileSlice(
        new HoodieFileGroupId(clusterOperation.getPartitionPath(), clusterOperation.getFileId()),
        // baseInstantTime in FileSlice is not used in FG reader
        "",
        Option.ofNullable(clusterOperation.getDataFilePath()).map(HoodieBaseFile::new).orElse(null),
        clusterOperation.getDeltaFilePaths().stream().map(HoodieLogFile::new).collect(Collectors.toList()));

    HoodieRecordReader<RowData> recordReader = FormatUtils.createRecordReader(table.getMetaClient(), writeConfig, InternalSchemaManager.DISABLED,
        fileSlice, schema, readerSchema, instantTime, FlinkOptions.REALTIME_PAYLOAD_COMBINE, false, Collections.emptyList(), Option.empty());
    return recordReader.getClosableIterator();
  }

  /**
   * Read records from baseFiles and get iterator.
   */
  private ClosableIterator<RowData> readRecordsForGroupBaseFiles(List<ClusteringOperation> clusteringOps) {
    List<ClosableIterator<RowData>> iteratorsForPartition = clusteringOps.stream().map(clusteringOp -> {
      try {
        HoodieFileReaderFactory fileReaderFactory = HoodieIOFactory.getIOFactory(table.getStorage())
            .getReaderFactory(HoodieRecord.HoodieRecordType.FLINK);
        HoodieRowDataParquetReader fileReader = (HoodieRowDataParquetReader) fileReaderFactory.getFileReader(
            table.getConfig(), new StoragePath(clusteringOp.getDataFilePath()));

        return new CloseableMappingIterator<>(fileReader.getRecordIterator(readerSchema), HoodieRecord::getData);
      } catch (IOException e) {
        throw new HoodieClusteringException("Error reading input data for " + clusteringOp.getDataFilePath()
            + " and " + clusteringOp.getDeltaFilePaths(), e);
      }
    }).collect(Collectors.toList());

    return new CloseableConcatenatingIterator<>(iteratorsForPartition);
  }

  private BinaryExternalSorter initSorter(SortOperatorGen sortOperatorGen) {
    ClassLoader cl = getContainingTask().getUserCodeClassLoader();
    NormalizedKeyComputer computer = sortOperatorGen.generateNormalizedKeyComputer("SortComputer").newInstance(cl);
    GeneratedRecordComparator genComparator = sortOperatorGen.generateRecordComparator("SortComparator");

    MemoryManager memManager = getContainingTask().getEnvironment().getMemoryManager();
    BinaryExternalSorter sorter = Utils.getBinaryExternalSorter(
            this.getContainingTask(),
            memManager,
            computeMemorySize(),
            this.getContainingTask().getEnvironment().getIOManager(),
            (AbstractRowDataSerializer) binarySerializer,
            binarySerializer,
            computer,
            () -> genComparator.newInstance(cl),
            this.conf);
    sorter.startThreads();

    // register the metrics.
    getMetricGroup().gauge("memoryUsedSizeInBytes", (Gauge<Long>) sorter::getUsedMemoryInBytes);
    getMetricGroup().gauge("numSpillFiles", (Gauge<Long>) sorter::getNumSpillFiles);
    getMetricGroup().gauge("spillInBytes", (Gauge<Long>) sorter::getSpillInBytes);
    return sorter;
  }

  private SortOperatorGen createSortOperatorGen() {
    return new SortOperatorGen(rowType, sortColumns());
  }

  /** The configured sort columns, trimmed: the list is user-written ("id, name") and the names are looked up as given. */
  private String[] sortColumns() {
    return Arrays.stream(conf.get(FlinkOptions.CLUSTERING_SORT_COLUMNS).split(",")).map(String::trim).toArray(String[]::new);
  }

  private String getFileIds(List<ClusteringOperation> clusteringOperations) {
    return clusteringOperations.stream().map(ClusteringOperation::getFileId).collect(Collectors.joining(","));
  }

  @VisibleForTesting
  public void setExecutor(NonThrownExecutor executor) {
    this.executor = executor;
  }

  @VisibleForTesting
  public void setOutput(Output<StreamRecord<ClusteringCommitEvent>> output) {
    this.output = output;
  }

  private void registerMetrics() {
    MetricGroup metrics = getRuntimeContext().getMetricGroup();
    clusteringMetrics = new FlinkClusteringMetrics(metrics);
    clusteringMetrics.registerMetrics();
  }
}
