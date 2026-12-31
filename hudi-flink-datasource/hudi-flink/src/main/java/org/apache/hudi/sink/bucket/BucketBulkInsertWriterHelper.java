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

package org.apache.hudi.sink.bucket;

import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.configuration.OptionsResolver;
import org.apache.hudi.index.bucket.BucketIdentifier;
import org.apache.hudi.index.bucket.partition.NumBucketsFunction;
import org.apache.hudi.io.storage.row.HoodieRowDataCreateHandle;
import org.apache.hudi.sink.bulk.BulkInsertWriterHelper;
import org.apache.hudi.sink.bulk.RowDataKeyGen;
import org.apache.hudi.sink.bulk.sort.SortOperatorGen;
import org.apache.hudi.table.HoodieTable;

import lombok.extern.slf4j.Slf4j;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.memory.MemorySegment;
import org.apache.flink.core.memory.MemorySegmentFactory;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.binary.BinarySegmentUtils;
import org.apache.flink.table.data.binary.BinaryStringData;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

/**
 * Helper class for bucket index bulk insert used by Flink.
 */
@Slf4j
public class BucketBulkInsertWriterHelper extends BulkInsertWriterHelper {
  public static final String FILE_GROUP_META_FIELD = "_fg";

  protected final int recordArity;

  private String lastFileId; // for efficient code path

  /**
   * Whether the binary file ID cache may be used: only for sorted input with ordinary generated file IDs.
   * Unsorted input, fixed NBCC file IDs and non-binary representations keep the {@code String} path.
   */
  private final boolean binaryFileIdCacheEnabled;

  private byte[] cachedFileIdBytes = new byte[0];

  private int cachedFileIdLength = -1;

  // Reused one-element segment array so comparisons do not allocate per row.
  private final MemorySegment[] cachedFileIdSegments =
      new MemorySegment[] {MemorySegmentFactory.wrap(cachedFileIdBytes)};

  public BucketBulkInsertWriterHelper(Configuration conf, HoodieTable<?, ?, ?, ?> hoodieTable, HoodieWriteConfig writeConfig,
                                      String instantTime, int taskPartitionId, long taskId, long taskEpochId, RowType rowType) {
    super(conf, hoodieTable, writeConfig, instantTime, taskPartitionId, taskId, taskEpochId, rowType);
    this.recordArity = rowType.getFieldCount();
    this.binaryFileIdCacheEnabled = Boolean.TRUE.equals(isInputSorted)
        && !OptionsResolver.isNonBlockingConcurrencyControl(conf);
  }

  public void write(RowData tuple) throws IOException {
    try {
      RowData record = tuple.getRow(1, this.recordArity);
      String recordKey = keyGen.getRecordKey(record);
      String partitionPath = keyGen.getPartitionPath(record);
      writeRecord(recordKey, partitionPath, tuple.getString(0), record);
    } catch (Throwable throwable) {
      IOException ioException = new IOException("Exception happened when bulk insert.", throwable);
      log.error("Global error thrown while trying to write records in HoodieRowDataCreateHandle", ioException);
      throw ioException;
    }
  }

  /**
   * Returns whether the given file ID should be compared through the binary cache instead of being decoded per row.
   */
  protected boolean canUseBinaryFileIdCache(StringData fileId) {
    return binaryFileIdCacheEnabled && fileId instanceof BinaryStringData;
  }

  /**
   * Writes a record and resolves the current file ID handle.
   *
   * <p>Both representations share {@code lastFileId} as the current handle key: a binary row is
   * compared through the writer-owned byte cache and decoded only on a miss, while a non-binary
   * row invalidates the cache so a following binary row re-routes through {@code lastFileId}.
   * This keeps mixed callers from reusing a handle that belongs to another representation.
   */
  protected void writeRecord(
      String recordKey,
      String partitionPath,
      StringData fileId,
      RowData record) throws IOException {
    if (canUseBinaryFileIdCache(fileId)) {
      BinaryStringData binaryFileId = (BinaryStringData) fileId;
      MemorySegment[] segments = binaryFileId.getSegments();
      int offset = binaryFileId.getOffset();
      int length = binaryFileId.getSizeInBytes();
      if (matchesCachedFileId(segments, offset, length)) {
        handle.write(recordKey, partitionPath, record);
        return;
      }
      if (cachedFileIdBytes.length < length) {
        cachedFileIdBytes = new byte[length];
        cachedFileIdSegments[0] = MemorySegmentFactory.wrap(cachedFileIdBytes);
      }
      BinarySegmentUtils.copyToBytes(segments, offset, cachedFileIdBytes, 0, length);
      cachedFileIdLength = length;
      String decoded = new String(cachedFileIdBytes, 0, length, StandardCharsets.UTF_8);
      if (!decoded.equals(lastFileId)) {
        handle = getRowCreateHandle(partitionPath, decoded);
        lastFileId = decoded;
      }
    } else {
      String decoded = fileId.toString();
      // A non-binary row leaves the binary cache stale; invalidate it so the next binary row
      // re-routes through lastFileId instead of trusting cached bytes.
      cachedFileIdLength = -1;
      if (!decoded.equals(lastFileId)) {
        handle = getRowCreateHandle(partitionPath, decoded);
        lastFileId = decoded;
      }
    }
    handle.write(recordKey, partitionPath, record);
  }

  private boolean matchesCachedFileId(MemorySegment[] segments, int offset, int length) {
    return cachedFileIdLength == length
        && BinarySegmentUtils.equals(segments, offset, cachedFileIdSegments, 0, length);
  }

  private HoodieRowDataCreateHandle getRowCreateHandle(String partitionPath, String fileId) throws IOException {
    if (!handles.containsKey(fileId)) { // if there is no handle corresponding to the fileId
      if (this.isInputSorted) {
        // if records are sorted, we can close all existing handles
        close();
      }
      log.info("Creating new file for partition path {}", partitionPath);
      HoodieRowDataCreateHandle rowCreateHandle = new HoodieRowDataCreateHandle(hoodieTable, writeConfig, partitionPath, fileId,
          instantTime, taskPartitionId, totalSubtaskNum, taskEpochId, writerSchema, preserveHoodieMetadata, isAppendMode && !populateMetaFields);
      handles.put(fileId, rowCreateHandle);
    }
    return handles.get(fileId);
  }

  public static SortOperatorGen getFileIdSorterGen(RowType rowType) {
    return new SortOperatorGen(rowType, new String[] {FILE_GROUP_META_FIELD});
  }

  static String getFileId(
      Map<String, String> bucketIdToFileId,
      String recordKey,
      String partitionPath,
      List<String> indexKeyFields,
      NumBucketsFunction numBucketsFunction,
      boolean needFixedFileIdSuffix) {
    final int numBuckets = numBucketsFunction.getNumBuckets(partitionPath);
    final int bucketNum = BucketIdentifier.getBucketId(recordKey, indexKeyFields, numBuckets);
    String bucketId = partitionPath + bucketNum;
    return bucketIdToFileId.computeIfAbsent(bucketId, k -> needFixedFileIdSuffix ? BucketIdentifier.newBucketFileIdForNBCC(bucketNum) : BucketIdentifier.newBucketFileIdPrefix(bucketNum));
  }

  public static RowData rowWithFileId(Map<String, String> bucketIdToFileId, RowDataKeyGen keyGen, RowData record, List<String> indexKeyFields,
                                      NumBucketsFunction numBucketsFunction, boolean needFixedFileIdSuffix) {
    String recordKey = keyGen.getRecordKey(record);
    String partitionPath = keyGen.getPartitionPath(record);
    final String fileId = getFileId(
        bucketIdToFileId,
        recordKey,
        partitionPath,
        indexKeyFields,
        numBucketsFunction,
        needFixedFileIdSuffix);
    return GenericRowData.of(StringData.fromString(fileId), record);
  }

  public static RowType rowTypeWithFileId(RowType rowType) {
    LogicalType[] types = new LogicalType[] {DataTypes.STRING().getLogicalType(), rowType};
    String[] names = new String[] {FILE_GROUP_META_FIELD, "record"};
    return RowType.of(types, names);
  }
}
