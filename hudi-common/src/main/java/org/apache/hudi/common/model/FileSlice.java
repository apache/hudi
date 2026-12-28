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

package org.apache.hudi.common.model;

import org.apache.hudi.common.DeletionVectorRef;
import org.apache.hudi.common.config.HoodieConfig;
import org.apache.hudi.common.config.HoodieStorageConfig;
import org.apache.hudi.common.function.SerializableFunctionUnchecked;
import org.apache.hudi.common.table.log.block.HoodieLogBlock.HoodieLogBlockType;
import org.apache.hudi.common.table.timeline.InstantComparison;
import org.apache.hudi.common.util.Option;

import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.Setter;
import lombok.ToString;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Within a file group, a slice is a combination of data file written at a commit time and list of log files, containing
 * changes to the data file from that commit time.
 */
@EqualsAndHashCode(doNotUseGetters = true)
@ToString(doNotUseGetters = true)
public class FileSlice implements Serializable {

  /**
   * File Group Id of the Slice.
   */
  @Getter
  private final HoodieFileGroupId fileGroupId;

  /**
   * Point in the timeline, at which the slice was created.
   */
  @Getter
  private final String baseInstantTime;

  /**
   * data file, with the compacted data, for this slice.
   */
  @Setter
  private HoodieBaseFile baseFile;

  /**
   * List of appendable log files with real time data - Sorted with greater log version first - Always empty for
   * copy_on_write storage.
   */
  private final TreeSet<HoodieLogFile> logFiles;

  /**
   * Deletion vector of the base file, set only on the copies a caller of
   * {@link org.apache.hudi.common.DeletionVectorSupport#resolve} attaches it to; null without one.
   */
  private DeletionVectorRef deletionVector;

  /**
   * Whether a caller resolved the deletion vector of the base file, with or without one. A reader of a table with
   * deletion vectors refuses a slice that was not resolved.
   */
  @EqualsAndHashCode.Exclude
  private boolean deletionVectorResolved;

  public FileSlice(FileSlice fileSlice) {
    this(fileSlice, true);
  }

  private FileSlice(FileSlice fileSlice, boolean includeLogFiles) {
    this.baseInstantTime = fileSlice.baseInstantTime;
    this.baseFile = fileSlice.baseFile != null ? new HoodieBaseFile(fileSlice.baseFile) : null;
    this.fileGroupId = fileSlice.fileGroupId;
    this.deletionVector = fileSlice.deletionVector;
    this.deletionVectorResolved = fileSlice.deletionVectorResolved;
    this.logFiles = new TreeSet<>(HoodieLogFile.getReverseLogFileComparator());
    if (includeLogFiles) {
      fileSlice.logFiles.forEach(lf -> this.logFiles.add(new HoodieLogFile(lf)));
    }
  }

  public FileSlice(String partitionPath, String baseInstantTime, String fileId) {
    this(new HoodieFileGroupId(partitionPath, fileId), baseInstantTime);
  }

  public FileSlice(HoodieFileGroupId fileGroupId, String baseInstantTime) {
    this.fileGroupId = fileGroupId;
    this.baseInstantTime = baseInstantTime;
    this.baseFile = null;
    this.logFiles = new TreeSet<>(HoodieLogFile.getReverseLogFileComparator());
  }

  public FileSlice(HoodieFileGroupId fileGroupId, String baseInstantTime,
                   HoodieBaseFile baseFile, List<HoodieLogFile> logFiles) {
    this.fileGroupId = fileGroupId;
    this.baseInstantTime = baseInstantTime;
    this.baseFile = baseFile;
    this.logFiles = new TreeSet<>(HoodieLogFile.getReverseLogFileComparator());
    this.logFiles.addAll(logFiles);
  }

  public void addLogFile(HoodieLogFile logFile) {
    this.logFiles.add(logFile);
  }

  public FileSlice withLogFiles(boolean includeLogFiles) {
    if (includeLogFiles || !hasLogFiles()) {
      return this;
    } else {
      return new FileSlice(this, false);
    }
  }

  public FileSlice filterLogFiles(SerializableFunctionUnchecked<HoodieLogFile, Boolean> filter) {
    List<HoodieLogFile> filtered = logFiles.stream().filter(filter::apply).collect(Collectors.toList());
    if (filtered.size() == logFiles.size()) {
      // nothing filtered, returns this directly.
      return this;
    }
    FileSlice filteredSlice = new FileSlice(fileGroupId, baseInstantTime, baseFile, filtered);
    filteredSlice.deletionVector = deletionVector;
    filteredSlice.deletionVectorResolved = deletionVectorResolved;
    return filteredSlice;
  }

  /**
   * Returns a copy of this slice whose base file has the given deletion vector, or none when it is null, and whose
   * deletion vector is resolved.
   */
  public FileSlice withDeletionVector(DeletionVectorRef deletionVector) {
    if (baseFile == null) {
      throw new IllegalArgumentException("A deletion vector needs the base file it belongs to, which file slice " + fileGroupId + " does not have");
    }
    FileSlice copy = new FileSlice(this);
    copy.deletionVector = deletionVector;
    copy.deletionVectorResolved = true;
    return copy;
  }

  public boolean isDeletionVectorResolved() {
    return deletionVectorResolved;
  }

  public Option<DeletionVectorRef> getDeletionVector() {
    return Option.ofNullable(deletionVector);
  }

  /**
   * Whether the slice must be read through the file group reader rather than as its base file alone: it has log files
   * to merge, a bootstrap base file to stitch, or a deletion vector to apply.
   */
  public boolean requiresFileGroupReader() {
    return hasLogFiles() || hasBootstrapBase() || deletionVector != null;
  }

  public boolean hasBootstrapBase() {
    return getBaseFile().isPresent() && getBaseFile().get().getBootstrapBaseFile().isPresent();
  }

  public boolean hasLogFiles() {
    return !logFiles.isEmpty();
  }

  public int getLogFileCnt() {
    return logFiles.size();
  }

  /**
   * <b>NOTE</b>: equals and hashcode generated by Lombok uses getters by default.
   * <p>
   * Using the current `getLogFiles` returns a Stream, instead of a TreeSet, causing equals comparison to fail.
   * </p>
   * To fix this, use `doNotUseGetters = true` to get around this in @EqualsAndHashCode and @ToString
   *
   * @return Stream of logFiles.
   */
  public Stream<HoodieLogFile> getLogFiles() {
    return logFiles.stream();
  }

  public String getPartitionPath() {
    return fileGroupId.getPartitionPath();
  }

  public String getFileId() {
    return fileGroupId.getFileId();
  }

  public Option<HoodieBaseFile> getBaseFile() {
    return Option.ofNullable(baseFile);
  }

  public Option<HoodieLogFile> getLatestLogFile() {
    return Option.fromJavaOptional(logFiles.stream().findFirst());
  }

  /**
   * Return file names list of base file and log files.
   */
  public List<String> getAllFileNames() {
    List<String> fileList = new ArrayList<>();
    getBaseFile().ifPresent(hoodieBaseFile -> fileList.add(hoodieBaseFile.getFileName()));
    getLogFiles().forEach(hoodieLogFile -> fileList.add(hoodieLogFile.getFileName()));
    return fileList;
  }

  public long getTotalFileSize() {
    return getBaseFile().map(HoodieBaseFile::getFileSize).orElse(0L)
        + getLogFiles().mapToLong(HoodieLogFile::getFileSize).sum();
  }

  /**
   * Returns the latest instant time of the file slice.
   */
  public String getLatestInstantTime() {
    Option<String> latestDeltaCommitTime = getLatestLogFile().map(HoodieLogFile::getDeltaCommitTime);
    return latestDeltaCommitTime.isPresent() ? InstantComparison.maxInstant(latestDeltaCommitTime.get(), getBaseInstantTime()) : getBaseInstantTime();
  }

  /**
   * Returns true if there is no data file and no log files. Happens as part of pending compaction.
   */
  public boolean isEmpty() {
    return (baseFile == null) && (logFiles.isEmpty());
  }

  /**
   * Gets the estimated total size of a file slice in the base Parquet format.
   *
   * <p>Only inline Avro log files need size calibration. Native log files and inline non-Avro log files
   * use their physical sizes directly.</p>
   *
   * @param writeConfig write config containing the log data block format and log-to-Parquet compression ratio
   */
  public long getTotalFileSizeAsParquetFormat(HoodieConfig writeConfig) {
    long logFileSize = convertLogFilesSizeToExpectedParquetSize(writeConfig);
    return getBaseFile().isPresent() ? getBaseFile().get().getFileSize() + logFileSize : logFileSize;
  }

  private long convertLogFilesSizeToExpectedParquetSize(HoodieConfig writeConfig) {
    long totalSizeOfInlineLogFiles =
        logFiles.stream()
            .filter(logFile -> !logFile.isNativeLogFile())
            .map(HoodieLogFile::getFileSize)
            .filter(size -> size > 0)
            .reduce(Long::sum)
            .orElse(0L);
    long totalSizeOfNativeLogFiles =
        logFiles.stream()
            .filter(HoodieLogFile::isNativeLogFile)
            .map(HoodieLogFile::getFileSize)
            .filter(size -> size > 0)
            .reduce(Long::sum)
            .orElse(0L);
    // Here we assume that if there is no base parquet file, all calibrated log files contain only inserts.
    // We can then just get the parquet equivalent size of these log files, compare that with
    // {@link config.getParquetMaxFileSize()} and decide if there is scope to insert more rows
    // The effective inline block type cannot be inferred from the log file name, and hudi-common does not have access
    // to the table config fallback used by write clients. Legacy callers with no explicit block format default to Avro.
    boolean isAvroDataBlocks = HoodieLogBlockType.fromId(writeConfig.getStringOrDefault(
        HoodieStorageConfig.LOGFILE_DATA_BLOCK_FORMAT, "avro")) == HoodieLogBlockType.AVRO_DATA_BLOCK;
    long calibratedInlineLogFileSize = isAvroDataBlocks
        ? (long) (totalSizeOfInlineLogFiles
            * writeConfig.getDoubleOrDefault(HoodieStorageConfig.LOGFILE_TO_PARQUET_COMPRESSION_RATIO_FRACTION))
        : totalSizeOfInlineLogFiles;
    return calibratedInlineLogFileSize + totalSizeOfNativeLogFiles;
  }
}
