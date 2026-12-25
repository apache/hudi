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
import org.apache.hudi.common.engine.TaskContextSupplier;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieWriteStat;
import org.apache.hudi.common.model.IOType;
import org.apache.hudi.common.util.CloseableUtils;
import org.apache.hudi.common.util.HoodieTimer;
import org.apache.hudi.common.util.ParquetUtils;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.core.io.storage.HoodieFileBinaryCopier;
import org.apache.hudi.core.io.storage.HoodieFileMetadataMerger;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.parquet.io.HoodieParquetFileBinaryCopier;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.table.HoodieTable;

import lombok.extern.slf4j.Slf4j;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.schema.MessageType;

import java.io.IOException;
import java.util.Collections;
import java.util.List;

import static org.apache.parquet.avro.HoodieAvroParquetSchemaConverter.getAvroSchemaConverter;

/**
 * Compared to other Write Handles, HoodieBinaryCopyHandle merge multiple inputFiles into a single outputFile without performing
 * extra operations like data serialization/deserialization or compression/decompression.
 *
 * Instead, it directly merges file blocks (e.g., Parquet row groups) at the binary stream level and merge the metadata,
 * enabling highly efficient data consolidation.
 *
 */
@Slf4j
public class HoodieBinaryCopyHandle<T, I, K, O> extends HoodieWriteHandle<T, I, K, O> {
  protected final HoodieFileBinaryCopier writer;
  private final List<StoragePath> inputFiles;
  private final StoragePath path;
  private final Configuration conf;
  private final MessageType writeScheMessageType;
  protected long recordsWritten = 0;
  protected long insertRecordsWritten = 0;

  private MessageType getWriteSchema(HoodieWriteConfig config, List<StoragePath> inputFiles, Configuration conf, HoodieTable<?, ?, ?, ?> table) {
    if (!config.isBinaryCopySchemaEvolutionEnabled() && !inputFiles.isEmpty()) {
      // When schema evolution is disabled, use the schema from the first input file
      // All files should have the same schema in this case
      try {
        ParquetUtils parquetUtils = new ParquetUtils();
        MessageType fileSchema = parquetUtils.readMessageType(table.getStorage(), inputFiles.get(0));
        log.info("Binary copy schema evolution disabled. Using schema from input file: {}", inputFiles.get(0));
        return fileSchema;
      } catch (Exception e) {
        log.error("Failed to read schema from input file", e);
        throw new HoodieIOException("Failed to read schema from input file when schema evolution is disabled: " + inputFiles.get(0),
            e instanceof IOException ? (IOException) e : new IOException(e));
      }
    } else {
      // Default behavior: use the table's write schema for evolution
      return getAvroSchemaConverter(conf).convert(writeSchemaWithMetaFields);
    }
  }

  public HoodieBinaryCopyHandle(
      HoodieWriteConfig config,
      String instantTime,
      String partitionPath,
      String fileId,
      HoodieTable<T, I, K, O> hoodieTable,
      TaskContextSupplier taskContextSupplier,
      List<StoragePath> inputFilePaths) {
    super(config, instantTime, partitionPath, fileId, hoodieTable, taskContextSupplier, true);
    this.inputFiles = inputFilePaths;
    this.conf = hoodieTable.getStorageConf().unwrapAs(Configuration.class);
    // When schema evolution is disabled, use the schema from one of the input files
    // Otherwise, use the table's write schema
    this.writeScheMessageType = getWriteSchema(config, inputFilePaths, conf, hoodieTable);
    HoodieFileMetadataMerger fileMetadataMerger = new HoodieFileMetadataMerger();
    this.path = makeNewPath(partitionPath);
    // Create the marker before the copier creates the file, as the other write handles do: the output of
    // a failed or retried attempt is then deleted by the marker reconciliation at commit or by the rollback.
    createMarkerFile(partitionPath, path.getName());
    writeStatus.setFileId(fileId);
    writeStatus.setPartitionPath(partitionPath);
    writeStatus.setStat(new HoodieWriteStat());
    this.writer = new HoodieParquetFileBinaryCopier(
        conf,
        CompressionCodecName.fromConf(config.getParquetCompressionCodec()),
        fileMetadataMerger);
    // From the TABLE config, as the write handles do: the mode is a table property, and the copier
    // otherwise rewrites _hoodie_file_name on a table that does not populate it.
    this.writer.setMetaFieldsMode(hoodieTable.getMetaClient().getTableConfig().getMetaFieldsMode());
  }

  public void write() {
    log.info("Start to merge source files {} into target file: {}. Please pay attention that we will not rolling files based on max-file-size config during binary copy.",
        this.inputFiles, this.path);
    HoodieTimer timer = HoodieTimer.start();
    long records = 0;
    try {
      boolean schemaEvolutionEnabled = config.isBinaryCopySchemaEvolutionEnabled();
      log.info("Schema evolution enabled for binary copy: {}", schemaEvolutionEnabled);
      records = this.writer.binaryCopy(inputFiles, Collections.singletonList(path), writeScheMessageType, schemaEvolutionEnabled);
    } catch (IOException e) {
      closeWriterQuietly(e);
      throw new HoodieIOException(e.getMessage(), e);
    } catch (RuntimeException e) {
      closeWriterQuietly(e);
      throw e;
    } finally {
      this.recordsWritten = records;
      this.insertRecordsWritten = records;
    }
    log.info("Finish rewriting {}. Using {} mills", this.path, timer.endTimer());
  }

  /**
   * Releases the copier after a failed copy. Closing writes the footer, so the file stays readable with the
   * row groups copied so far. Its marker makes the commit or the rollback of this instant delete it.
   */
  private void closeWriterQuietly(Throwable failure) {
    markClosed();
    CloseableUtils.closeSuppressing(writer::close, failure);
  }

  @Override
  public List<WriteStatus> close() {
    log.info("Closing the file {} as we are done with all the records {}", writeStatus.getFileId(), recordsWritten);
    try {
      if (isClosed()) {
        return Collections.singletonList(writeStatus);
      }
      markClosed();
      this.writer.close();

      HoodieWriteStat stat = writeStatus.getStat();
      stat.setPartitionPath(writeStatus.getPartitionPath());
      stat.setNumWrites(recordsWritten);
      stat.setNumInserts(insertRecordsWritten);
      stat.setPrevCommit(HoodieWriteStat.NULL_COMMIT);
      stat.setFileId(writeStatus.getFileId());
      stat.setPath(new StoragePath(config.getBasePath()), path);
      stat.setTotalWriteErrors(writeStatus.getTotalErrorRecords());

      long fileSize = getWrittenFileSize(writer.getWrittenFileSize(), path);
      stat.setTotalWriteBytes(fileSize);
      stat.setFileSizeInBytes(fileSize);

      HoodieWriteStat.RuntimeStats runtimeStats = new HoodieWriteStat.RuntimeStats();
      runtimeStats.setTotalCreateTime(timer.endTimer());
      stat.setRuntimeStats(runtimeStats);

      log.info(String.format("HoodieBinaryCopyHandle for partitionPath %s fileID %s, took %d ms.",
          writeStatus.getStat().getPartitionPath(), writeStatus.getStat().getFileId(),
          writeStatus.getStat().getRuntimeStats().getTotalCreateTime()));

      return Collections.singletonList(writeStatus);
    } catch (IOException e) {
      throw new HoodieIOException("Failed to close the Binary Copy Handle for path " + path, e);
    }
  }

  @Override
  public IOType getIOType() {
    return IOType.CREATE;
  }

  @Override
  public boolean canWrite(HoodieRecord record) {
    return true;
  }
}
