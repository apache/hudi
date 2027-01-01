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

package org.apache.hudi.io;

import org.apache.hudi.client.WriteStatus;
import org.apache.hudi.common.FormatMetaColumn;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.engine.RecordContext;
import org.apache.hudi.common.engine.TaskContextSupplier;
import org.apache.hudi.common.fs.FSUtils;
import org.apache.hudi.common.model.HoodieOperation;
import org.apache.hudi.common.model.HoodiePartitionMetadata;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.HoodieWriteStat;
import org.apache.hudi.common.model.IOType;
import org.apache.hudi.common.model.MetaFieldsMode;
import org.apache.hudi.common.model.MetadataValues;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaUtils;
import org.apache.hudi.common.util.CloseableUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.StringUtils;
import org.apache.hudi.common.util.ValidationUtils;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.core.io.storage.HoodieFileWriter;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.exception.HoodieInsertException;
import org.apache.hudi.index.HoodieIndexUtils;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.table.HoodieTable;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Properties;

@Slf4j
public abstract class BaseCreateHandle<T, I, K, O> extends HoodieWriteHandle<T, I, K, O> {

  protected HoodieFileWriter fileWriter;
  private Option<Long> closedFileSize = Option.empty();
  protected final StoragePath path;
  protected long recordsWritten = 0;
  protected long insertRecordsWritten = 0;
  protected long recordsDeleted = 0;
  protected Map<String, HoodieRecord<T>> recordMap;
  protected boolean useWriterSchema = false;
  // Read from the TABLE config, not the write config. Meta-field population is a physical property
  // of the table, so the table is the authority: a writer carrying a stale
  // hoodie.populate.meta.fields would otherwise resolve to NONE and write null meta columns into a
  // table whose earlier files have them populated. Resolved once rather than per record --
  // updateFileName consults it on the preserve-metadata path.
  private final MetaFieldsMode metaFieldsMode =
      hoodieTable.getMetaClient().getTableConfig().getMetaFieldsMode();
  // The record context of the records written, which sets their format meta columns
  private RecordContext<T> recordContext;
  // The write schema with the format meta columns and their positions in it, set up for the first record written
  private HoodieSchema writeSchemaWithFormatMetaColumns;
  private int[] formatMetaColumnPositions;

  public BaseCreateHandle(HoodieWriteConfig config, String instantTime, HoodieTable<T, I, K, O> hoodieTable,
                          String partitionPath, String fileId, Option<HoodieSchema> overriddenSchema,
                          TaskContextSupplier taskContextSupplier, boolean preserveMetadata) {
    super(config, instantTime, partitionPath, fileId, hoodieTable, overriddenSchema,
        taskContextSupplier, preserveMetadata);
    writeStatus.setFileId(fileId);
    writeStatus.setPartitionPath(partitionPath);
    writeStatus.setStat(new HoodieWriteStat());
    this.path = makeNewPath(partitionPath);
  }

  /**
   * A record a write inserts into a new file group as the new version of a record it replaces in another one gets the
   * values on update of the format meta columns for the replaced record, so the handle stores the columns in the files
   * it writes for a write that inserts such records, see {@link #mayWriteReplacingRecords()}, unless its records
   * already have them.
   */
  @Override
  protected List<FormatMetaColumn> getFormatMetaColumns() {
    if (preserveMetadata || hoodieTable.isMetadataTable() || !mayWriteReplacingRecords()) {
      return Collections.emptyList();
    }
    List<FormatMetaColumn> columns = hoodieTable.getMetaClient().getTableFormat().getFormatMetaColumns();
    return columns.isEmpty() || writeSchema.getField(columns.get(0).field().name()).isPresent() ? Collections.emptyList() : columns;
  }

  /**
   * Whether the write may insert the new version of a record that replaces a record of another file group: the
   * update-as-delete-insert write mode inserts the new version of an updated record of a merge-on-read table into
   * another file group, and a global index that updates partition paths inserts a record moved to another partition
   * into a file group of that partition.
   */
  protected boolean mayWriteReplacingRecords() {
    return (config.shouldWriteUpdatesAsDeletesAndInserts() && hoodieTable.getMetaClient().getTableType() == HoodieTableType.MERGE_ON_READ)
        || HoodieIndexUtils.movesRecordsAcrossPartitions(config, hoodieTable);
  }

  /**
   * Sets the record context of the records the handle writes. Without it, the handle uses the record context of the
   * write config, which an engine context on an executor may not provide.
   */
  public void setRecordContext(RecordContext<T> recordContext) {
    this.recordContext = recordContext;
  }

  /**
   * Creates partition metadata and marker file for tracking the write operation.
   */
  protected void createPartitionMetadataAndMarkerFile() {
    HoodiePartitionMetadata partitionMetadata = new HoodiePartitionMetadata(storage, instantTime,
        new StoragePath(config.getBasePath()),
        FSUtils.constructAbsolutePath(config.getBasePath(), partitionPath),
        hoodieTable.getPartitionMetafileFormat());
    partitionMetadata.trySave(partitionPath);
    createMarkerFile(partitionPath,
        FSUtils.makeBaseFileName(this.instantTime, this.writeToken, this.fileId, hoodieTable.getBaseFileExtension()));
  }

  @Override
  public boolean canWrite(HoodieRecord record) {
    return (fileWriter.canWrite() && record.getPartitionPath().equals(writeStatus.getPartitionPath()))
        || layoutControlsNumFiles();
  }

  /**
   * Perform the actual writing of the given record into the backing file.
   */
  @Override
  protected void doWrite(HoodieRecord record, HoodieSchema schema, TypedProperties props) {
    Option<Map<String, String>> recordMetadata = getRecordMetadata(record, schema, props);
    try {
      if (!HoodieOperation.isDelete(record.getOperation()) && !record.isDelete(deleteContext, config.getProps())) {
        if (record.shouldIgnore(schema, config.getProps())) {
          return;
        }

        writeRecordToFile(record, schema);

        // Update the new location of record, so we know where to find it next
        record.unseal();
        record.setNewLocation(newRecordLocation);
        record.seal();

        recordsWritten++;
        insertRecordsWritten++;
      } else {
        recordsDeleted++;
      }
      writeStatus.markSuccess(record, recordMetadata);
      // deflate record payload after recording success. This will help users access payload as a
      // part of marking
      // record successful.
      record.deflate();
    } catch (Throwable t) {
      log.error("Error writing record {}", record, t);
      if (!config.getIgnoreWriteFailed()) {
        closeFileWriterQuietly(t);
        throw new HoodieException(t.getMessage(), t);
      }
      writeStatus.markFailure(record, t, recordMetadata);
    }
  }

  /**
   * Writes all records passed.
   */
  public void write() {
    Iterator<String> keyIterator;
    if (hoodieTable.requireSortedRecords()) {
      // Sorting the keys limits the amount of extra memory required for writing sorted records.
      // HFile base files and LSM tables order keys by UTF-8 bytes, not String (UTF-16) order,
      // so sort with the matching comparator.
      keyIterator = recordMap.keySet().stream().sorted(StringUtils.UTF8_LEXICOGRAPHIC_COMPARATOR).iterator();
    } else {
      keyIterator = recordMap.keySet().stream().iterator();
    }
    while (keyIterator.hasNext()) {
      final String key = keyIterator.next();
      HoodieRecord<T> record = recordMap.get(key);
      write(record, useWriterSchema ? writeSchemaWithMetaFields : writeSchema, config.getProps());
    }
  }

  /**
   * Write record to file using fileWriter
   */
  protected void writeRecordToFile(HoodieRecord record, HoodieSchema schema) throws IOException {
    if (preserveMetadata) {
      HoodieRecord populatedRecord =
          updateFileName(record, schema, writeSchemaWithMetaFields, path.getName(), config.getProps());
      if (isSecondaryIndexStatsStreamingWritesEnabled) {
        SecondaryIndexStreamingTracker.trackSecondaryIndexStats(populatedRecord, writeStatus, writeSchemaWithMetaFields, secondaryIndexDefns, config);
      }
      fileWriter.write(record.getRecordKey(), populatedRecord, writeSchemaWithMetaFields, config.getProps());
    } else {
      HoodieSchema recordSchema = schema;
      if (!formatMetaColumns.isEmpty()) {
        record = appendFormatMetaColumnValues(record, schema);
        recordSchema = writeSchemaWithFormatMetaColumns;
      }
      // rewrite the record to include metadata fields in schema, and the values will be set later.
      record = record.prependMetaFields(recordSchema, writeSchemaWithMetaFields, new MetadataValues(), config.getProps());
      if (isSecondaryIndexStatsStreamingWritesEnabled) {
        SecondaryIndexStreamingTracker.trackSecondaryIndexStats(record, writeStatus, writeSchemaWithMetaFields, secondaryIndexDefns, config);
      }
      fileWriter.writeWithMetadata(record.getKey(), record, writeSchemaWithMetaFields, config.getProps());
    }
  }

  /**
   * Appends the format meta columns to the record: their values on update for the record it replaces in another file
   * group, if any, see {@link HoodieRecord#getReplacedFormatMetaColumnValues}, and their values on write otherwise.
   */
  private HoodieRecord<T> appendFormatMetaColumnValues(HoodieRecord<T> record, HoodieSchema schema) {
    if (writeSchemaWithFormatMetaColumns == null) {
      writeSchemaWithFormatMetaColumns = HoodieSchemaUtils.appendFormatMetaColumns(writeSchema, formatMetaColumns);
      if (recordContext == null) {
        recordContext = (RecordContext<T>) hoodieTable.getRecordContextForWrite();
      }
      formatMetaColumnPositions = formatMetaColumns.stream()
          .mapToInt(column -> writeSchemaWithFormatMetaColumns.getField(column.field().name()).get().pos()).toArray();
    }
    Object[] replacedValues = record.getReplacedFormatMetaColumnValues();
    HoodieRecord<T> newRecord = record.rewriteRecordWithNewSchema(schema, config.getProps(), writeSchemaWithFormatMetaColumns);
    T data = newRecord.getData();
    for (int i = 0; i < formatMetaColumns.size(); i++) {
      FormatMetaColumn column = formatMetaColumns.get(i);
      Object value = replacedValues == null ? column.valueOnWrite(instantTime) : column.valueOnUpdate(instantTime, replacedValues[i]);
      if (value != null) {
        ValidationUtils.checkState(recordContext.setValue(data, formatMetaColumnPositions[i], value) == data,
            "The format meta columns of a record have to be updated in place");
      }
    }
    return newRecord;
  }

  /**
   * Rewrite {@code _hoodie_file_name} to the file being written, when the table populates it.
   *
   * <p>{@code preserveMetadata} marks a table-service rewrite -- compaction or clustering copying
   * existing data files forward -- so the record already carries whatever meta columns the table
   * populates. Set the file name only when the mode says that column holds values; on a mode that
   * opts out it is already null in the source file, so there is nothing to rewrite and nothing to
   * clear.
   */
  protected HoodieRecord<T> updateFileName(HoodieRecord<T> record, HoodieSchema schema, HoodieSchema targetSchema, String fileName, Properties prop) {
    MetadataValues metadataValues = new MetadataValues();
    if (metaFieldsMode.isFileNamePopulated()) {
      metadataValues.setFileName(fileName);
    }
    // Even with no file-name value to update, this projection is required to align Spark records
    // with the writer schema (for example, by dropping the temporary row-index column).
    return record.prependMetaFields(schema, targetSchema, metadataValues, prop);
  }

  private void closeFileWriterQuietly(Throwable failure) {
    markClosed();
    CloseableUtils.closeSuppressing(fileWriter, failure);
    fileWriter = null;
  }

  @Override
  public IOType getIOType() {
    return IOType.CREATE;
  }

  /**
   * Performs actions to durably, persist the current changes and returns a WriteStatus object.
   */
  @Override
  public List<WriteStatus> close() {
    log.info("Closing the file {} as we are done with all the records {}", writeStatus.getFileId(), recordsWritten);
    try {
      if (isClosed()) {
        // Handle has already been closed
        return Collections.singletonList(writeStatus);
      }

      markClosed();

      if (fileWriter != null) {
        fileWriter.close();
        closedFileSize = fileWriter.getWrittenFileSize();
        fileWriter = null;
      }

      setupWriteStatus();

      log.info("CreateHandle for partitionPath {} fileID {}, took {} ms.",
          writeStatus.getStat().getPartitionPath(), writeStatus.getStat().getFileId(),
          writeStatus.getStat().getRuntimeStats().getTotalCreateTime());

      return Collections.singletonList(writeStatus);
    } catch (IOException e) {
      throw new HoodieInsertException("Failed to close the Insert Handle for path " + path, e);
    }
  }

  /**
   * Set up the write status.
   *
   * @throws IOException if error occurs
   */
  protected void setupWriteStatus() throws IOException {
    HoodieWriteStat stat = writeStatus.getStat();
    stat.setPartitionPath(writeStatus.getPartitionPath());
    stat.setNumWrites(recordsWritten);
    stat.setNumDeletes(recordsDeleted);
    stat.setNumInserts(insertRecordsWritten);
    stat.setPrevCommit(HoodieWriteStat.NULL_COMMIT);
    stat.setFileId(writeStatus.getFileId());
    stat.setPath(new StoragePath(config.getBasePath()), path);
    stat.setTotalWriteErrors(writeStatus.getTotalErrorRecords());

    long fileSize = getWrittenFileSize(closedFileSize, path);
    stat.setTotalWriteBytes(fileSize);
    stat.setFileSizeInBytes(fileSize);

    HoodieWriteStat.RuntimeStats runtimeStats = new HoodieWriteStat.RuntimeStats();
    runtimeStats.setTotalCreateTime(timer.endTimer());
    stat.setRuntimeStats(runtimeStats);
  }
}
