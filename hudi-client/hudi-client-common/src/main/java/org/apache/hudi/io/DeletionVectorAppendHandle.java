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

import org.apache.hudi.common.DeletedPositions;
import org.apache.hudi.common.DeletionVectorRef;
import org.apache.hudi.common.DeletionVectorSupport;
import org.apache.hudi.common.DeletionVectorWriteResult;
import org.apache.hudi.common.DeletionVectorWriter;
import org.apache.hudi.common.ResolvedDeletionVectors;
import org.apache.hudi.common.engine.TaskContextSupplier;
import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.model.HoodieBaseFile;
import org.apache.hudi.common.model.HoodieDeltaWriteStat;
import org.apache.hudi.common.model.HoodieFileGroupId;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieRecordLocation;
import org.apache.hudi.common.model.HoodieWriteStat.RuntimeStats;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.exception.HoodieAppendException;
import org.apache.hudi.exception.HoodieNotSupportedException;
import org.apache.hudi.metadata.SecondaryIndexRecordGenerationUtils;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.table.HoodieTable;
import org.apache.hudi.table.action.DeletionVectorCommits;

import org.roaringbitmap.longlong.Roaring64NavigableMap;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

/**
 * Writes the deletes of a file group as a deletion vector of its latest base file, instead of appending them to a log
 * file, for a table format with {@link DeletionVectorSupport}. It takes only deletes that hold the position of their
 * row, which the write mode {@link HoodieWriteConfig#WRITE_UPDATES_AS_DELETES_AND_INSERTS} produces.
 *
 * <p>The positions are kept until the last record and written once, so a handle that got a record returns one write
 * status, whose stat has no path and carries the deletion vector, see {@link HoodieDeltaWriteStat#getDeletionVectors}.
 */
public class DeletionVectorAppendHandle<T, I, K, O> extends HoodieAppendHandle<T, I, K, O> {

  private final DeletionVectorSupport deletionVectorSupport;
  private final HoodieBaseFile baseFile;
  // The deletion vector the new one replaces
  private final Option<DeletionVectorRef> previous;
  private final DeletedPositions deletedBefore;
  private final String stateId;
  private final Roaring64NavigableMap positions = new Roaring64NavigableMap();
  private boolean flushed = false;

  /**
   * @param deletionVectors the deletion vectors of the base files the write deletes from, resolved on the driver
   */
  public DeletionVectorAppendHandle(HoodieWriteConfig config, String instantTime, HoodieTable<T, I, K, O> hoodieTable,
                                    String partitionPath, String fileId, Iterator<HoodieRecord<T>> recordItr,
                                    TaskContextSupplier taskContextSupplier, ResolvedDeletionVectors deletionVectors) {
    super(config, instantTime, hoodieTable, partitionPath, fileId, recordItr, taskContextSupplier);
    if (!config.shouldWriteUpdatesAsDeletesAndInserts()) {
      throw new HoodieNotSupportedException("Writing deletion vectors requires "
          + HoodieWriteConfig.WRITE_UPDATES_AS_DELETES_AND_INSERTS.key() + " to be enabled");
    }
    this.deletionVectorSupport = hoodieTable.getMetaClient().getTableFormat().getDeletionVectorSupport()
        .orElseThrow(() -> new HoodieNotSupportedException("The table format of " + config.getBasePath() + " does not support deletion vectors"));
    this.baseFile = hoodieTable.getHoodieView().getLatestBaseFile(partitionPath, fileId)
        .orElseThrow(() -> new HoodieAppendException("File group " + fileId + " of partition " + partitionPath + " has no base file to delete rows from"));
    this.previous = deletionVectors.getRef(baseFile.getPath());
    this.stateId = deletionVectors.getStateId();
    this.deletedBefore = previous.map(this::readPrevious).orElse(position -> false);
  }

  private DeletedPositions readPrevious(DeletionVectorRef ref) {
    return ref.deletesAllRows() ? position -> true : deletionVectorSupport.read(storage, ref);
  }

  /**
   * The previous commit of the stat is the one of the base file the positions refer to.
   */
  @Override
  protected Option<FileSlice> populateWriteStatAndFetchFileSlice(HoodieRecord record, HoodieDeltaWriteStat deltaWriteStat) {
    deltaWriteStat.setPrevCommit(baseFile.getCommitTime());
    return Option.empty();
  }

  @Override
  protected void createLogWriterForAppend(String logInstantTime, Option<FileSlice> fileSliceOpt) {
    // The file is written once all positions are known
  }

  /**
   * Fails the write when a record fails, also when the write ignores failed records: the row of a delete that is left
   * out would come back, next to its new version if it was updated.
   */
  @Override
  protected boolean writeRecord(HoodieRecord<T> hoodieRecord) {
    if (!super.writeRecord(hoodieRecord)) {
      // Closing the handle afterwards does not write the deletion vector without the delete
      markClosed();
      throw new HoodieAppendException("Failed to write the delete of record " + hoodieRecord.getKey() + " of file group " + fileId,
          writeStatus.getErrors().get(hoodieRecord.getKey()));
    }
    return true;
  }

  @Override
  protected void writeInsertAndUpdate(HoodieSchema schema, HoodieRecord<T> hoodieRecord, boolean isUpdateRecord) throws IOException {
    // No clause of a MERGE INTO accepts the record, so its row stays as it is
    if (hoodieRecord.shouldIgnore(schema, recordProperties)) {
      return;
    }
    throw new HoodieAppendException("Only deletes can be written as deletion vectors, record " + hoodieRecord.getKey()
        + " of file group " + fileId + " is an insert or update, or a delete with an operation field");
  }

  @Override
  protected void writeDelete(HoodieSchema schema, HoodieRecord<T> hoodieRecord) {
    if (flushed) {
      throw new HoodieAppendException("The deletion vector of file group " + fileId + " is already written");
    }
    // A record without a new location is reported as deleted
    hoodieRecord.unseal();
    hoodieRecord.clearNewLocation();
    hoodieRecord.seal();
    HoodieRecordLocation location = hoodieRecord.getCurrentLocation();
    if (location == null || !HoodieRecordLocation.isPositionValid(location.getPosition())) {
      throw new HoodieAppendException("The delete of record " + hoodieRecord.getKey() + " has no row position in base file " + baseFile.getPath());
    }
    if (!baseFile.getCommitTime().equals(location.getInstantTime()) || !fileId.equals(location.getFileId())) {
      throw new HoodieAppendException("The delete of record " + hoodieRecord.getKey() + " refers to the base file of file group "
          + location.getFileId() + " and instant " + location.getInstantTime() + ", which is not the latest base file " + baseFile.getPath());
    }
    // An index that reads the keys of the base file also locates the rows that are already deleted
    if (deletedBefore.isDeleted(location.getPosition())) {
      // Its key can be in another file group by now, whose index entry stays
      hoodieRecord.setIgnoreIndexUpdate(true);
    } else {
      positions.addLong(location.getPosition());
    }
  }

  @Override
  protected void flushAppend() {
    if (flushed || doInit) {
      return;
    }
    flushed = true;
    HoodieDeltaWriteStat stat = (HoodieDeltaWriteStat) writeStatus.getStat();
    if (!positions.isEmpty()) {
      StoragePath dvFile = new StoragePath(DeletionVectorCommits.getFolder(hoodieTable.getMetaClient(), instantTime), fileId + "_" + writeToken);
      DeletionVectorWriteResult result = writeDeletionVector(dvFile);
      stat.getDeletionVectors().add(result);
      stat.setDeletionVectorFile(dvFile.toString());
      stat.setDeletionVectorStateId(stateId);
      stat.setPreviousDeletionVector(previous.orElse(null));
      stat.setTotalWriteBytes(result.sizeInBytes());
    }
    stat.setNumDeletes(positions.getLongCardinality());
    RuntimeStats runtimeStats = new RuntimeStats();
    runtimeStats.setTotalUpsertTime(timer.endTimer());
    stat.setRuntimeStats(runtimeStats);
    statuses.add(writeStatus);
  }

  @Override
  protected void trackSecondaryIndexStats() {
    if (positions.isEmpty()) {
      return;
    }
    try {
      Pair<FileSlice, FileSlice> previousAndCurrent = SecondaryIndexRecordGenerationUtils.getFileSlicesOfDeletionVector(
          storage, new HoodieFileGroupId(partitionPath, fileId), writeStatus.getStat());
      SecondaryIndexStreamingTracker.trackSecondaryIndexStats(Option.of(previousAndCurrent.getLeft()), previousAndCurrent.getRight(), writeStatus,
          hoodieTable, secondaryIndexDefns, config, instantTime, writeSchemaWithMetaFields);
    } catch (IOException e) {
      throw new HoodieAppendException("Failed to update the secondary indexes with the deletes of file group " + fileId, e);
    }
  }

  private DeletionVectorWriteResult writeDeletionVector(StoragePath dvFile) {
    List<DeletionVectorWriteResult> results;
    try (DeletionVectorWriter writer = deletionVectorSupport.newWriter(storage, dvFile)) {
      positions.forEach(position -> writer.delete(baseFile.getPath(), position, previous));
      results = new ArrayList<>(writer.result());
    } catch (IOException e) {
      throw new HoodieAppendException("Failed to write deletion vector file " + dvFile, e);
    }
    if (results.size() != 1 || !baseFile.getPath().equals(results.get(0).dataFilePath())) {
      throw new HoodieAppendException("The table format returned " + results.size() + " deletion vectors in " + dvFile
          + " instead of one for base file " + baseFile.getPath());
    }
    return results.get(0);
  }

  @Override
  protected void closeLogWriter() {
    // The writer is closed once the file is written
  }
}
