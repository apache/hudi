/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.hudi.metadata;

import org.apache.hudi.common.DeletedPositions;
import org.apache.hudi.common.DeletionVectorRef;
import org.apache.hudi.common.DeletionVectorSupport;
import org.apache.hudi.common.DeletionVectorWriteResult;
import org.apache.hudi.common.fs.FSUtils;
import org.apache.hudi.common.fs.FileNameParser;
import org.apache.hudi.common.model.HoodieDeltaWriteStat;
import org.apache.hudi.common.model.HoodieFileFormat;
import org.apache.hudi.common.model.HoodieKey;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieWriteStat;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.util.ExternalFilePathUtil;
import org.apache.hudi.common.util.FileFormatUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.StringUtils;
import org.apache.hudi.common.util.VisibleForTesting;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.core.io.storage.HoodieIOFactory;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StoragePath;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.function.LongPredicate;
import java.util.stream.Stream;

import static java.util.stream.Collectors.toList;
import static org.apache.hudi.common.util.ValidationUtils.checkState;

public class BaseFileRecordParsingUtils {

  /**
   * Generates RLI Metadata records for base files.
   * If base file is a added to a new file group, all record keys are treated as inserts.
   * If a base file is added to an existing file group, we read previous base file in addition to the latest base file of interest. Find deleted records and generate RLI Metadata records
   * for the same in addition to new insert records.
   *
   * @param basePath             base path of the table.
   * @param writeStat            {@link HoodieWriteStat} of interest.
   * @param writesFileIdEncoding fileID encoding for the table.
   * @param instantTime          instant time of interest.
   * @param storage              instance of {@link HoodieStorage}.
   * @param isPartitionedRLI     whether the record index is partitioned.
   * @param generateRecordKeys   whether the table carries no record key, so that every row is keyed by the file path
   *                             relative to the table base path and the row position, see {@link HoodieTableConfig#hasRecordKey()}.
   * @return Iterator of {@link HoodieRecord}s for RLI Metadata partition.
   */
  public static Iterator<HoodieRecord> generateRLIMetadataHoodieRecordsForBaseFile(String basePath,
                                                                                   HoodieWriteStat writeStat,
                                                                                   Integer writesFileIdEncoding,
                                                                                   String instantTime,
                                                                                   HoodieStorage storage,
                                                                                   boolean isPartitionedRLI,
                                                                                   boolean generateRecordKeys) {
    String partition = writeStat.getPartitionPath();
    String latestFileName = FSUtils.getFileNameFromPath(writeStat.getPath());
    // a file written outside Hudi keeps its own name, which may contain underscores, so the file id is parsed from the marker
    String fileId = FileNameParser.parseBaseFile(latestFileName).map(FileNameParser.BaseFileName::getFileId)
        .orElseGet(() -> FSUtils.getFileId(latestFileName));

    Set<RecordStatus> recordStatuses = new HashSet<>();
    recordStatuses.add(RecordStatus.INSERT);
    recordStatuses.add(RecordStatus.DELETE);
    // for RLI, we are only interested in INSERTS and DELETES
    Map<RecordStatus, List<String>> recordStatusListMap = getRecordKeyStatuses(basePath, writeStat.getPartitionPath(), latestFileName, writeStat.getPrevBaseFile(), storage,
        recordStatuses, generateRecordKeys);
    List<HoodieRecord> hoodieRecords = new ArrayList<>();
    if (recordStatusListMap.containsKey(RecordStatus.INSERT)) {
      long instantTimeMillis = HoodieMetadataPayload.parseRecordIndexInstantTime(instantTime);
      hoodieRecords.addAll(recordStatusListMap.get(RecordStatus.INSERT).stream()
          .map(recordKey -> (HoodieRecord) HoodieMetadataPayload.createRecordIndexUpdate(recordKey, partition, fileId,
              instantTimeMillis, writesFileIdEncoding)).collect(toList()));
    }

    if (recordStatusListMap.containsKey(RecordStatus.DELETE)) {
      hoodieRecords.addAll(recordStatusListMap.get(RecordStatus.DELETE).stream()
          .map(recordKey -> HoodieMetadataPayload.createRecordIndexDelete(recordKey, partition, isPartitionedRLI)).collect(toList()));
    }

    return hoodieRecords.iterator();
  }

  /**
   * Fetch list of record keys deleted or updated in file referenced in the {@link HoodieWriteStat} passed.
   *
   * @param basePath  base path of the table.
   * @param writeStat {@link HoodieWriteStat} instance of interest.
   * @param storage   {@link HoodieStorage} instance of interest.
   * @return list of record keys deleted or updated.
   */
  @VisibleForTesting
  public static List<String> getRecordKeysDeletedOrUpdated(String basePath,
                                                           HoodieWriteStat writeStat,
                                                           HoodieStorage storage) {
    String latestFileName = FSUtils.getFileNameFromPath(writeStat.getPath());
    Set<RecordStatus> recordStatuses = new HashSet<>();
    recordStatuses.add(RecordStatus.UPDATE);
    recordStatuses.add(RecordStatus.DELETE);
    // for secondary index, we are interested in UPDATES and DELETES.
    return getRecordKeyStatuses(basePath, writeStat.getPartitionPath(), latestFileName, writeStat.getPrevBaseFile(), storage,
        recordStatuses).values().stream().flatMap((Function<List<String>, Stream<String>>) Collection::stream).collect(toList());
  }

  /**
   * Fetch list of record keys deleted or updated in file referenced in the {@link HoodieWriteStat} passed.
   *
   * @param basePath base path of the table.
   * @param storage  {@link HoodieStorage} instance of interest.
   * @return list of record keys deleted or updated.
   */
  @VisibleForTesting
  public static Map<RecordStatus, List<String>> getRecordKeyStatuses(String basePath,
                                                                     String partition,
                                                                     String latestFileName,
                                                                     String prevFileName,
                                                                     HoodieStorage storage,
                                                                     Set<RecordStatus> recordStatusesOfInterest) {
    return getRecordKeyStatuses(basePath, partition, latestFileName, prevFileName, storage, recordStatusesOfInterest, false);
  }

  /**
   * Fetch list of record keys deleted or updated in file referenced in the {@link HoodieWriteStat} passed.
   *
   * @param basePath           base path of the table.
   * @param storage            {@link HoodieStorage} instance of interest.
   * @param generateRecordKeys whether the table carries no record key, so that every row is keyed by the file path
   *                           relative to the table base path and the row position.
   * @return list of record keys deleted or updated.
   */
  @VisibleForTesting
  public static Map<RecordStatus, List<String>> getRecordKeyStatuses(String basePath,
                                                                     String partition,
                                                                     String latestFileName,
                                                                     String prevFileName,
                                                                     HoodieStorage storage,
                                                                     Set<RecordStatus> recordStatusesOfInterest,
                                                                     boolean generateRecordKeys) {
    Set<String> recordKeysFromLatestBaseFile = getRecordKeysFromBaseFile(storage, basePath, partition, latestFileName, generateRecordKeys);
    if (prevFileName == null) {
      if (recordStatusesOfInterest.contains(RecordStatus.INSERT)) {
        return Collections.singletonMap(RecordStatus.INSERT, new ArrayList<>(recordKeysFromLatestBaseFile));
      } else {
        // if this is a new base file for a new file group, everything is an insert.
        return Collections.emptyMap();
      }
    } else {
      // read from previous base file and find difference to also generate delete records.
      // we will return updates and deletes from this code block
      Set<String> recordKeysFromPreviousBaseFile = getRecordKeysFromBaseFile(storage, basePath, partition, prevFileName, generateRecordKeys);
      Map<RecordStatus, List<String>> toReturn = new HashMap<>(recordStatusesOfInterest.size());
      if (recordStatusesOfInterest.contains(RecordStatus.DELETE)) {
        toReturn.put(RecordStatus.DELETE, recordKeysFromPreviousBaseFile.stream()
            .filter(recordKey -> {
              // deleted record
              return !recordKeysFromLatestBaseFile.contains(recordKey);
            }).collect(toList()));
      }

      List<String> updates = new ArrayList<>();
      List<String> inserts = new ArrayList<>();
      // do one pass and collect list of inserts and updates.
      recordKeysFromLatestBaseFile.stream().forEach(recordKey -> {
        if (recordKeysFromPreviousBaseFile.contains(recordKey)) {
          updates.add(recordKey);
        } else {
          inserts.add(recordKey);
        }
      });
      if (recordStatusesOfInterest.contains(RecordStatus.UPDATE)) {
        toReturn.put(RecordStatus.UPDATE, updates);
      }
      if (recordStatusesOfInterest.contains(RecordStatus.INSERT)) {
        toReturn.put(RecordStatus.INSERT, inserts);
      }
      return toReturn;
    }
  }

  /**
   * Generates RLI Metadata delete records for every record key in the given base file.
   * Used when a file group is replaced by a commit that does not rewrite its records, for example a replace commit
   * that registers files written outside Hudi.
   *
   * @param basePath           base path of the table.
   * @param partition          partition of the base file.
   * @param dataFilePath       path of the base file on storage.
   * @param storage            instance of {@link HoodieStorage}.
   * @param isPartitionedRLI   whether the record index is partitioned.
   * @param generateRecordKeys whether the table carries no record key, so that every row is keyed by the file path
   *                           relative to the table base path and the row position.
   * @return Iterator of delete {@link HoodieRecord}s for RLI Metadata partition.
   */
  public static Iterator<HoodieRecord> generateRLIMetadataHoodieRecordsForReplacedBaseFile(String basePath,
                                                                                           String partition,
                                                                                           StoragePath dataFilePath,
                                                                                           HoodieStorage storage,
                                                                                           boolean isPartitionedRLI,
                                                                                           boolean generateRecordKeys) {
    return getRecordKeysFromBaseFile(storage, basePath, dataFilePath, generateRecordKeys).stream()
        .map(recordKey -> HoodieMetadataPayload.createRecordIndexDelete(recordKey, partition, isPartitionedRLI))
        .iterator();
  }

  /**
   * Generates RLI Metadata delete records for the rows that a write deleted with a deletion vector: the rows of the base
   * file its new deletion vector deletes and the one it replaces does not. A row deleted before is left out, since its
   * key can be in another file group by now.
   *
   * @param writeStat          write stat with the deletion vector
   * @param support            deletion vector support of the table format
   * @param storage            storage of the table
   * @param isPartitionedRLI   whether the record index is partitioned
   * @return the delete {@link HoodieRecord}s for the RLI Metadata partition
   */
  public static Iterator<HoodieRecord> generateRLIMetadataHoodieRecordsForDeletionVectors(HoodieDeltaWriteStat writeStat,
                                                                                          DeletionVectorSupport support,
                                                                                          HoodieStorage storage,
                                                                                          boolean isPartitionedRLI) {
    DeletedPositions deletedBefore = writeStat.getPreviousDeletionVector() == null
        ? position -> false : readDeletedPositions(writeStat.getPreviousDeletionVector(), support, storage);
    List<HoodieRecord> deletes = new ArrayList<>();
    for (DeletionVectorWriteResult deletionVector : writeStat.getDeletionVectors()) {
      DeletedPositions deleted = readDeletedPositions(deletionVector.ref(), support, storage);
      deletes.addAll(createRecordIndexDeletes(storage, new StoragePath(deletionVector.dataFilePath()), writeStat.getPartitionPath(),
          position -> deleted.isDeleted(position) && !deletedBefore.isDeleted(position), isPartitionedRLI));
    }
    checkState(deletes.size() == writeStat.getNumDeletes(), () -> "The deletion vectors of file group " + writeStat.getFileId()
        + " delete " + deletes.size() + " rows instead of the " + writeStat.getNumDeletes() + " the write deleted");
    return deletes.iterator();
  }

  /**
   * Generates RLI Metadata delete records for the rows of a replaced base file that its deletion vector does not delete.
   * The key of a deleted row can be in another file group by now.
   */
  public static Iterator<HoodieRecord> generateRLIMetadataHoodieRecordsForReplacedBaseFile(String partition,
                                                                                           StoragePath dataFilePath,
                                                                                           DeletionVectorRef deletionVector,
                                                                                           DeletionVectorSupport support,
                                                                                           HoodieStorage storage,
                                                                                           boolean isPartitionedRLI) {
    DeletedPositions deleted = readDeletedPositions(deletionVector, support, storage);
    return createRecordIndexDeletes(storage, dataFilePath, partition, position -> !deleted.isDeleted(position), isPartitionedRLI).iterator();
  }

  private static List<HoodieRecord> createRecordIndexDeletes(HoodieStorage storage, StoragePath dataFilePath, String partition,
                                                             LongPredicate positionFilter, boolean isPartitionedRLI) {
    FileFormatUtils fileFormatUtils = HoodieIOFactory.getIOFactory(storage).getFileFormatUtils(HoodieFileFormat.PARQUET);
    List<HoodieRecord> deletes = new ArrayList<>();
    try (ClosableIterator<HoodieKey> keys = fileFormatUtils.getHoodieKeyIterator(storage, dataFilePath, Option.empty(), Option.of(partition))) {
      for (long position = 0; keys.hasNext(); position++) {
        HoodieKey key = keys.next();
        if (positionFilter.test(position)) {
          deletes.add(HoodieMetadataPayload.createRecordIndexDelete(key.getRecordKey(), partition, isPartitionedRLI));
        }
      }
    }
    return deletes;
  }

  private static DeletedPositions readDeletedPositions(DeletionVectorRef ref, DeletionVectorSupport support, HoodieStorage storage) {
    return ref.deletesAllRows() ? position -> true : support.read(storage, ref);
  }

  private static Set<String> getRecordKeysFromBaseFile(HoodieStorage storage, String basePath, String partition, String fileName, boolean generateRecordKeys) {
    // a file written outside Hudi is recorded with an external file marker that is not part of the name on storage.
    String filePathInPartition = ExternalFilePathUtil.getFilePathInPartition(fileName);
    StoragePath dataFilePath = new StoragePath(basePath, StringUtils.isNullOrEmpty(partition) ? filePathInPartition : (partition + StoragePath.SEPARATOR) + filePathInPartition);
    return getRecordKeysFromBaseFile(storage, basePath, dataFilePath, generateRecordKeys);
  }

  private static Set<String> getRecordKeysFromBaseFile(HoodieStorage storage, String basePath, StoragePath dataFilePath, boolean generateRecordKeys) {
    FileFormatUtils fileFormatUtils = HoodieIOFactory.getIOFactory(storage).getFileFormatUtils(HoodieFileFormat.PARQUET);
    return generateRecordKeys
        ? fileFormatUtils.readRowKeys(storage, dataFilePath, new StoragePath(basePath))
        : fileFormatUtils.readRowKeys(storage, dataFilePath);
  }

  public enum RecordStatus {
    INSERT,
    UPDATE,
    DELETE
  }

}
