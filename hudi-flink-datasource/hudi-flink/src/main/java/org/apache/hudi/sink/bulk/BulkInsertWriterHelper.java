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

package org.apache.hudi.sink.bulk;

import org.apache.hudi.client.WriteStatus;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.MetaFieldsMode;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.configuration.OptionsResolver;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.io.storage.row.HoodieRowDataCreateHandle;
import org.apache.hudi.metrics.FlinkStreamWriteMetrics;
import org.apache.hudi.table.HoodieTable;
import org.apache.hudi.util.HoodieSchemaConverter;

import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;

/**
 * Helper class for bulk insert used by Flink.
 */
@Slf4j
public class BulkInsertWriterHelper implements AutoCloseable {

  @Getter
  protected final String instantTime;
  protected final int taskPartitionId;
  protected final long totalSubtaskNum;
  protected final long taskEpochId;
  protected final HoodieTable hoodieTable;
  protected final HoodieWriteConfig writeConfig;
  // table schema handed to the write handles.
  protected final HoodieSchema writerSchema;
  protected final boolean preserveHoodieMetadata;
  private final boolean preserveRecordKey;
  protected final boolean isAppendMode;
  // used for Append mode only, if true then only initial row data without metacolumns is written
  protected final boolean populateMetaFields;
  protected final Boolean isInputSorted;
  private final List<WriteStatus> writeStatusList = new ArrayList<>();
  protected HoodieRowDataCreateHandle handle;
  private String lastKnownPartitionPath = null;
  private final String fileIdPrefix;
  private int numFilesWritten = 0;
  protected final Map<String, HoodieRowDataCreateHandle> handles = new HashMap<>();
  @Nullable
  protected final RowDataKeyGen keyGen;

  protected final Option<FlinkStreamWriteMetrics> writeMetrics;

  public BulkInsertWriterHelper(Configuration conf, HoodieTable hoodieTable, HoodieWriteConfig writeConfig,
                                String instantTime, int taskPartitionId, long totalSubtaskNum, long taskEpochId, RowType rowType) {
    this(conf, hoodieTable, writeConfig, instantTime, taskPartitionId, totalSubtaskNum, taskEpochId, rowType, false, Option.empty());
  }

  public BulkInsertWriterHelper(Configuration conf, HoodieTable hoodieTable, HoodieWriteConfig writeConfig,
                                String instantTime, int taskPartitionId, long taskId, long taskEpochId, RowType rowType, boolean preserveHoodieMetadata) {
    this(conf, hoodieTable, writeConfig, instantTime, taskPartitionId, taskId, taskEpochId, rowType, preserveHoodieMetadata, Option.empty());
  }

  public BulkInsertWriterHelper(Configuration conf, HoodieTable hoodieTable, HoodieWriteConfig writeConfig,
                                String instantTime, int taskPartitionId, long totalSubtaskNum, long taskEpochId, RowType rowType,
                                boolean preserveHoodieMetadata, Option<FlinkStreamWriteMetrics> writeMetrics) {
    this.hoodieTable = hoodieTable;
    this.writeConfig = writeConfig;
    this.instantTime = instantTime;
    this.taskPartitionId = taskPartitionId;
    this.totalSubtaskNum = totalSubtaskNum;
    this.taskEpochId = taskEpochId;
    this.isAppendMode = OptionsResolver.isAppendMode(conf);
    MetaFieldsMode metaFieldsMode = writeConfig.getMetaFieldsMode();
    this.populateMetaFields = metaFieldsMode != MetaFieldsMode.NONE;
    HoodieSchema schema = HoodieSchemaConverter.convertToSchema(
        rowType,
        HoodieSchemaUtils.getRecordQualifiedName(conf.get(FlinkOptions.TABLE_NAME)),
        conf.get(FlinkOptions.VECTOR_COLUMNS));
    this.writerSchema = preserveHoodieMetadata || (isAppendMode && !populateMetaFields)
        ? schema
        : HoodieSchemaUtils.addMetadataFields(schema, writeConfig.allowOperationMetadataField());
    this.preserveHoodieMetadata = preserveHoodieMetadata;
    this.preserveRecordKey = preserveHoodieMetadata && metaFieldsMode.isRecordKeyPopulated();
    this.isInputSorted = OptionsResolver.isBulkInsertOperation(conf)
        && (conf.get(FlinkOptions.WRITE_BULK_INSERT_SORT_INPUT)
        || OptionsResolver.isLsmTreeStorageLayout(conf));
    this.fileIdPrefix = UUID.randomUUID().toString();
    this.keyGen = preserveRecordKey ? null : RowDataKeyGens.instance(conf, rowType, taskPartitionId, instantTime);
    this.writeMetrics = writeMetrics;
  }

  public void write(RowData record) throws IOException {
    try {
      String recordKey = preserveRecordKey
          ? record.getString(HoodieRecord.RECORD_KEY_META_FIELD_ORD).toString()
          : keyGen.getRecordKey(record);
      String partitionPath = preserveRecordKey // only ALL mode populates the partition path meta field
          ? record.getString(HoodieRecord.PARTITION_PATH_META_FIELD_ORD).toString()
          : keyGen.getPartitionPath(record);
      writeRecord(recordKey, partitionPath, record);
    } catch (Throwable t) {
      IOException ioException = new IOException("Exception happened when bulk insert.", t);
      log.error("Global error thrown while trying to write records in HoodieRowCreateHandle ", ioException);
      throw new IOException(ioException);
    }
  }

  protected void writeRecord(String recordKey, String partitionPath, RowData record) throws IOException {
    if ((lastKnownPartitionPath == null)
        || !lastKnownPartitionPath.equals(partitionPath)
        || !handle.canWrite()) {
      handle = getRowCreateHandle(partitionPath);
      lastKnownPartitionPath = partitionPath;
      writeMetrics.ifPresent(FlinkStreamWriteMetrics::markHandleSwitch);
    }
    handle.write(recordKey, partitionPath, record);
    writeMetrics.ifPresent(FlinkStreamWriteMetrics::markRecordIn);
  }

  private HoodieRowDataCreateHandle getRowCreateHandle(String partitionPath) throws IOException {
    if (!handles.containsKey(partitionPath)) { // if there is no handle corresponding to the partition path
      // if records are sorted, we can close all existing handles
      if (isInputSorted) {
        close();
      }

      log.info("Creating new file for partition path {}", partitionPath);
      writeMetrics.ifPresent(FlinkStreamWriteMetrics::startHandleCreation);
      HoodieRowDataCreateHandle rowCreateHandle = new HoodieRowDataCreateHandle(hoodieTable, writeConfig, partitionPath, getNextFileId(),
          instantTime, taskPartitionId, totalSubtaskNum, taskEpochId, writerSchema, preserveHoodieMetadata, isAppendMode && !populateMetaFields);
      handles.put(partitionPath, rowCreateHandle);

      writeMetrics.ifPresent(FlinkStreamWriteMetrics::increaseNumOfOpenHandle);
    } else if (!handles.get(partitionPath).canWrite()) {
      // even if there is a handle to the partition path, it could have reached its max size threshold. So, we close the handle here and
      // create a new one.
      log.info("Rolling max-size file for partition path {}", partitionPath);
      writeStatusList.add(closeWriteHandle(handles.remove(partitionPath)));
      HoodieRowDataCreateHandle rowCreateHandle = createWriteHandle(partitionPath);
      handles.put(partitionPath, rowCreateHandle);
      writeMetrics.ifPresent(FlinkStreamWriteMetrics::increaseNumOfFilesWritten);
    }
    return handles.get(partitionPath);
  }

  @Override
  public void close() throws IOException {
    if (handles.isEmpty()) {
      return;
    }
    if (handles.size() == 1) {
      // Avoid a worker for a serial close while preserving the asynchronous path's exception contract.
      writeStatusList.add(closeAsync(handles.values().iterator().next(), Runnable::run).join());
      clearHandles();
      return;
    }
    ExecutorService executorService = Executors.newFixedThreadPool(Math.min(handles.size(), 10));
    try {
      List<CompletableFuture<WriteStatus>> futures = handles.values().stream()
          .map(rowCreateHandle -> closeAsync(rowCreateHandle, executorService))
          .collect(Collectors.toList());
      // Use JDK allOf instead of FutureUtils.allOf, which cancels unfinished futures on failure.
      // Cancelling queued close tasks can leave handles unclosed and leak resources; wait for every close attempt instead.
      CompletableFuture.allOf(futures.toArray(new CompletableFuture<?>[0])).join();
      futures.forEach(future -> writeStatusList.add(future.join()));
      clearHandles();
    } finally {
      executorService.shutdown();
    }
  }

  private void clearHandles() {
    handles.clear();
    handle = null;
  }

  private CompletableFuture<WriteStatus> closeAsync(HoodieRowDataCreateHandle rowCreateHandle, Executor executor) {
    return CompletableFuture.supplyAsync(() -> {
      try {
        log.info("Closing bulk insert file {}", rowCreateHandle.getFileName());
        return rowCreateHandle.close();
      } catch (IOException e) {
        throw new HoodieIOException("IOE during rowCreateHandle.close()", e);
      }
    }, executor);
  }

  private String getNextFileId() {
    return String.format("%s-%d", fileIdPrefix, numFilesWritten++);
  }

  public List<WriteStatus> getWriteStatuses(int taskID) {
    try {
      close();
      return writeStatusList;
    } catch (IOException e) {
      throw new HoodieException("Error collect the write status for task [" + taskID + "]", e);
    }
  }

  private HoodieRowDataCreateHandle createWriteHandle(String  partitionPath) {
    writeMetrics.ifPresent(FlinkStreamWriteMetrics::startHandleCreation);
    HoodieRowDataCreateHandle rowCreateHandle = new HoodieRowDataCreateHandle(hoodieTable, writeConfig, partitionPath, getNextFileId(),
        instantTime, taskPartitionId, totalSubtaskNum, taskEpochId, writerSchema, preserveHoodieMetadata, isAppendMode && !populateMetaFields);
    writeMetrics.ifPresent(FlinkStreamWriteMetrics::endHandleCreation);
    return rowCreateHandle;
  }

  private WriteStatus closeWriteHandle(HoodieRowDataCreateHandle rowCreateHandle) throws IOException {
    writeMetrics.ifPresent(FlinkStreamWriteMetrics::startFileFlush);
    WriteStatus status = rowCreateHandle.close();
    writeMetrics.ifPresent(FlinkStreamWriteMetrics::endFileFlush);
    return status;
  }

}
