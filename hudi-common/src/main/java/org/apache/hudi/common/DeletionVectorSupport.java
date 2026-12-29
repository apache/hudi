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

package org.apache.hudi.common;

import org.apache.hudi.common.model.HoodieBaseFile;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.exception.HoodieNotSupportedException;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StoragePath;

import java.io.Serializable;
import java.util.Collection;

import static org.apache.hudi.common.table.timeline.InstantComparison.GREATER_THAN;
import static org.apache.hudi.common.table.timeline.InstantComparison.LESSER_THAN;
import static org.apache.hudi.common.table.timeline.InstantComparison.compareTimestamps;

/**
 * Deletion vectors of a table format that stores the deletes of a base file as the positions of its deleted rows,
 * returned by {@link HoodieTableFormat#getDeletionVectorSupport}.
 *
 * <p>The table format is the only record of where a deletion vector is stored. A caller resolves the deletion vectors
 * of the base files it reads with {@link #resolve} on the driver, and the reader of each base file reads the deleted
 * positions with {@link #read} and skips those rows.
 */
public interface DeletionVectorSupport extends Serializable {

  /**
   * Returns the deletion vector of each of the given base files of a partition as of a completed instant: the
   * deletion vectors of the latest state of the table format that includes the commit of the instant and no later one.
   * Runs on the driver.
   *
   * <p>The result has an entry for every given base file. A base file the table format no longer has a live row of,
   * such as one it has dropped from its state, gets a reference whose {@link DeletionVectorRef#deletesAllRows} is true.
   *
   * @param partition relative path of the partition of the base files
   * @param baseFiles base files of the partition
   * @param instant   completed instant of the timeline being read
   * @return the deletion vectors of the base files and the non-null id of the state they were resolved for
   * @throws org.apache.hudi.exception.HoodieException if the table format can no longer produce the state of the
   *                                                   instant, such as when it has expired it
   */
  ResolvedDeletionVectors resolve(String partition, Collection<HoodieBaseFile> baseFiles, HoodieInstant instant);

  /**
   * Reads the deleted positions of a deletion vector without reading the metadata of the table format. Runs where the
   * base file is read.
   *
   * @param storage storage of the table
   * @param ref     reference returned by {@link #resolve}, or by a writer of a commit that is not complete yet, see
   *                {@link DeletionVectorWriteResult#ref}
   * @return the deleted positions
   */
  DeletedPositions read(HoodieStorage storage, DeletionVectorRef ref);

  /**
   * Returns a writer of the deletion vectors of one append handle. Runs in the task that writes.
   *
   * @param storage storage of the table
   * @param dvFile  path of the file to write, unique to the task attempt. The table format can add an extension that
   *                starts with a dot. The writer writes no other file
   */
  DeletionVectorWriter newWriter(HoodieStorage storage, StoragePath dvFile);

  /**
   * Returns the instant to resolve the deletion vectors of file slices listed as of an instant time at: of the completed
   * instants requested at or before it, the one that completed last, whose state includes every commit the slices hold.
   *
   * @param completedTimeline completed instants of the table
   * @param listedAsOf        instant time the file slices are listed as of
   * @return the instant, or empty if no completed instant was requested at or before the instant time
   * @throws HoodieNotSupportedException if a commit requested after the instant time completed before that instant, so
   *                                     its state holds deletes of a commit the slices do not hold
   */
  static Option<HoodieInstant> getResolveInstant(HoodieTimeline completedTimeline, String listedAsOf) {
    Option<HoodieInstant> instant = Option.fromJavaOptional(completedTimeline.findInstantsBeforeOrEquals(listedAsOf)
        .getInstantsOrderedByCompletionTime().reduce((first, second) -> second));
    if (instant.isPresent()) {
      String completionTime = instant.get().getCompletionTime();
      completedTimeline.getInstantsAsStream()
          .filter(other -> compareTimestamps(other.requestedTime(), GREATER_THAN, listedAsOf)
              && other.getCompletionTime() != null && compareTimestamps(other.getCompletionTime(), LESSER_THAN, completionTime))
          .findFirst()
          .ifPresent(other -> {
            throw new HoodieNotSupportedException("Cannot apply the deletion vectors of file slices listed as of " + listedAsOf
                + ": instant " + other.requestedTime() + ", requested after it, completed before instant " + instant.get().requestedTime()
                + ". A read as of " + other.requestedTime() + " or later lists the files of instant " + other.requestedTime());
          });
    }
    return instant;
  }
}
