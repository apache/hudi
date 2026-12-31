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

package org.apache.hudi.tableformat;

import org.apache.hudi.common.DeletedPositions;
import org.apache.hudi.common.DeletionVectorRef;
import org.apache.hudi.common.DeletionVectorSupport;
import org.apache.hudi.common.DeletionVectorWriteResult;
import org.apache.hudi.common.DeletionVectorWriter;
import org.apache.hudi.common.NativeTableFormat;
import org.apache.hudi.common.ResolvedDeletionVectors;
import org.apache.hudi.common.engine.HoodieEngineContext;
import org.apache.hudi.common.fs.FSUtils;
import org.apache.hudi.common.model.HoodieBaseFile;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.HoodieDeltaWriteStat;
import org.apache.hudi.common.model.HoodieReplaceCommitMetadata;
import org.apache.hudi.common.model.HoodieWriteStat;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.versioning.TimelineLayoutVersion;
import org.apache.hudi.common.table.view.FileSystemViewManager;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StoragePath;

import lombok.RequiredArgsConstructor;
import lombok.Value;
import lombok.experimental.Accessors;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

/**
 * A native-backed table format whose deletion vectors a test sets: each deletes positions of a base file in the state
 * of every commit that completed at or after a given one. The deletion vectors live in this JVM, so it serves tests
 * that run Spark in local mode.
 */
public class DeletionVectorTestTableFormat extends NativeTableFormat {
  public static final String NAME = "deletion-vector-test-format";

  // Per base file name, the deleted positions from the completion time of each commit on; null positions delete every row
  private static final Map<String, TreeMap<String, Set<Long>>> DELETES = new ConcurrentHashMap<>();
  // Completion time of each commit of the table, by requested time
  private static final Map<String, String> COMPLETION_TIMES = new ConcurrentHashMap<>();
  // Instants the deletion vectors were resolved at, in order
  private static final List<String> RESOLVED_INSTANTS = Collections.synchronizedList(new ArrayList<>());
  // Partitions the deletion vectors were resolved for, in order
  private static final List<String> RESOLVED_PARTITIONS = Collections.synchronizedList(new ArrayList<>());
  // The state id each compaction or clustering commit was validated with, by requested time
  private static final Map<String, String> COMMITTED_STATE_IDS = new ConcurrentHashMap<>();
  // The directory the partitions of the table are under, from the first resolve
  private static final AtomicReference<String> TABLE_ROOT = new AtomicReference<>();

  // Writers created and not yet closed
  private static final AtomicInteger OPEN_WRITERS = new AtomicInteger();
  private static final AtomicBoolean LOSE_RESULTS = new AtomicBoolean();

  public DeletionVectorTestTableFormat() {
    super(TimelineLayoutVersion.CURR_LAYOUT_VERSION);
  }

  @Override
  public String getName() {
    return NAME;
  }

  @Override
  public Option<DeletionVectorSupport> getDeletionVectorSupport() {
    return Option.of(new Support());
  }

  /**
   * Rejects a commit that rewrites a file group whose base file gained a deletion vector after the state its deletion
   * vectors were resolved against, as the rewritten file group would bring back the rows it deletes.
   */
  @Override
  public void validateCommit(HoodieCommitMetadata commitMetadata, String instantTime, HoodieTableMetaClient metaClient) {
    String stateId = commitMetadata.getDeletionVectorStateId();
    if (stateId == null) {
      return;
    }
    COMMITTED_STATE_IDS.put(instantTime, stateId);
    String resolvedAt = COMPLETION_TIMES.get(stateId);
    Set<String> rewrittenFileIds = commitMetadata.getWriteStats().stream().map(HoodieWriteStat::getFileId).collect(Collectors.toSet());
    if (commitMetadata instanceof HoodieReplaceCommitMetadata) {
      ((HoodieReplaceCommitMetadata) commitMetadata).getPartitionToReplaceFileIds().values().forEach(rewrittenFileIds::addAll);
    }
    DELETES.forEach((baseFileName, deletes) -> {
      if (rewrittenFileIds.contains(FSUtils.getFileId(baseFileName)) && deletes.higherKey(resolvedAt) != null) {
        throw new HoodieException("Commit " + instantTime + " rewrites base file " + baseFileName
            + ", which gained a deletion vector after state " + stateId);
      }
    });
  }

  /**
   * Applies the deletion vectors a commit wrote, from its completion on.
   */
  @Override
  public void commit(HoodieCommitMetadata commitMetadata, HoodieInstant completedInstant, HoodieEngineContext engineContext,
                     HoodieTableMetaClient metaClient, FileSystemViewManager viewManager) {
    HoodieInstant instant = metaClient.reloadActiveTimeline().filterCompletedInstants()
        .filter(candidate -> candidate.requestedTime().equals(completedInstant.requestedTime())).lastInstant().get();
    commit(instant);
    commitMetadata.getWriteStats().stream().filter(HoodieDeltaWriteStat.class::isInstance)
        .flatMap(stat -> ((HoodieDeltaWriteStat) stat).getDeletionVectors().stream())
        .forEach(result -> delete(new StoragePath(result.dataFilePath()).getName(), instant, positions(result.ref())));
  }

  @Override
  public void rollback(HoodieInstant instantToRollback, HoodieEngineContext engineContext, HoodieTableMetaClient metaClient,
                       FileSystemViewManager viewManager) {
    String completionTime = COMPLETION_TIMES.remove(instantToRollback.requestedTime());
    DELETES.values().forEach(deletes -> deletes.remove(completionTime));
  }

  public static Map<String, String> committedStateIds() {
    return new HashMap<>(COMMITTED_STATE_IDS);
  }

  /**
   * Records a completed commit of the table, whose state then holds the base files it wrote.
   */
  public static void commit(HoodieInstant instant) {
    COMPLETION_TIMES.put(instant.requestedTime(), instant.getCompletionTime());
  }

  /**
   * Deletes the given positions of a base file, or every row when they are null, in the state of every commit that
   * completed at or after the given one.
   */
  public static void delete(String baseFileName, HoodieInstant from, Set<Long> positions) {
    DELETES.computeIfAbsent(baseFileName, name -> new TreeMap<>())
        .put(from.getCompletionTime(), positions == null ? null : new TreeSet<>(positions));
  }

  /**
   * Returns the positions a deletion vector of this format deletes.
   */
  public static Set<Long> positions(DeletionVectorRef ref) {
    return new TreeSet<>(((Ref) ref).positions);
  }

  public static int openWriters() {
    return OPEN_WRITERS.get();
  }

  /**
   * Makes every writer return no result for the deletion vectors it wrote, until {@link #clear}.
   */
  public static void loseWriteResults() {
    LOSE_RESULTS.set(true);
  }

  public static List<String> resolvedInstants() {
    return new ArrayList<>(RESOLVED_INSTANTS);
  }

  public static List<String> resolvedPartitions() {
    return new ArrayList<>(RESOLVED_PARTITIONS);
  }

  public static void clear() {
    DELETES.clear();
    COMPLETION_TIMES.clear();
    RESOLVED_INSTANTS.clear();
    RESOLVED_PARTITIONS.clear();
    COMMITTED_STATE_IDS.clear();
    TABLE_ROOT.set(null);
    OPEN_WRITERS.set(0);
    LOSE_RESULTS.set(false);
  }

  private static final class Support implements DeletionVectorSupport {
    private static final long serialVersionUID = 1L;

    @Override
    public ResolvedDeletionVectors resolve(String partition, Collection<HoodieBaseFile> baseFiles, HoodieInstant instant) {
      RESOLVED_INSTANTS.add(instant.requestedTime());
      RESOLVED_PARTITIONS.add(partition);
      Map<String, Option<DeletionVectorRef>> refs = new HashMap<>();
      for (HoodieBaseFile baseFile : baseFiles) {
        checkInPartition(baseFile, partition);
        String baseFileCompletionTime = COMPLETION_TIMES.get(baseFile.getCommitTime());
        if (baseFileCompletionTime == null || baseFileCompletionTime.compareTo(instant.getCompletionTime()) > 0) {
          throw new HoodieException("Base file " + baseFile.getFileName() + " is not in the state of instant " + instant.requestedTime());
        }
        TreeMap<String, Set<Long>> deletes = DELETES.getOrDefault(baseFile.getFileName(), new TreeMap<>());
        Entry<String, Set<Long>> current = deletes.floorEntry(instant.getCompletionTime());
        refs.put(baseFile.getPath(), current == null ? Option.empty() : Option.of(new Ref(current.getValue())));
      }
      return new ResolvedDeletionVectors(refs, instant.requestedTime());
    }

    @Override
    public DeletedPositions read(HoodieStorage storage, DeletionVectorRef ref) {
      TreeSet<Long> positions = ((Ref) ref).positions;
      return positions::contains;
    }

    @Override
    public DeletionVectorWriter newWriter(HoodieStorage storage, StoragePath dvFile) {
      OPEN_WRITERS.incrementAndGet();
      return new Writer(storage, dvFile);
    }
  }

  /**
   * Writes the positions as text, one deletion vector per data file, each merged with the one it replaces.
   */
  @RequiredArgsConstructor
  private static final class Writer implements DeletionVectorWriter {
    private final HoodieStorage storage;
    private final StoragePath dvFile;
    private final Map<String, TreeSet<Long>> positionsByFile = new TreeMap<>();

    @Override
    public void delete(String dataFilePath, long position, Option<DeletionVectorRef> previous) {
      positionsByFile.computeIfAbsent(dataFilePath, path -> previous.map(ref -> new TreeSet<>(((Ref) ref).positions)).orElseGet(TreeSet::new))
          .add(position);
    }

    @Override
    public List<DeletionVectorWriteResult> result() {
      byte[] content = positionsByFile.toString().getBytes(StandardCharsets.UTF_8);
      try (OutputStream out = storage.create(dvFile, false)) {
        out.write(content);
      } catch (IOException e) {
        throw new HoodieIOException("Failed to write " + dvFile, e);
      }
      return LOSE_RESULTS.get() ? Collections.emptyList() : positionsByFile.entrySet().stream()
          .map(entry -> new WriteResult(entry.getKey(), new Ref(entry.getValue()), content.length)).collect(Collectors.toList());
    }

    @Override
    public void close() {
      OPEN_WRITERS.decrementAndGet();
    }
  }

  @Value
  @Accessors(fluent = true)
  public static class WriteResult implements DeletionVectorWriteResult {
    String dataFilePath;
    DeletionVectorRef ref;
    long sizeInBytes;
  }

  /**
   * Fails unless the base file is directly in the partition, under the same table directory as every base file before.
   */
  private static void checkInPartition(HoodieBaseFile baseFile, String partition) {
    String path = baseFile.getPath();
    String parent = path.substring(0, path.length() - baseFile.getFileName().length() - 1);
    String suffix = partition.isEmpty() ? "" : "/" + partition;
    String root = parent.endsWith(suffix) ? parent.substring(0, parent.length() - suffix.length()) : null;
    if (root == null || !root.equals(TABLE_ROOT.updateAndGet(current -> current == null ? root : current))) {
      throw new HoodieException("Base file " + path + " is not in partition '" + partition + "'");
    }
  }

  @Value
  private static class Ref implements DeletionVectorRef {
    // Null when every row is deleted
    TreeSet<Long> positions;

    Ref(Set<Long> positions) {
      this.positions = positions == null ? null : new TreeSet<>(positions);
    }

    @Override
    public boolean deletesAllRows() {
      return positions == null;
    }
  }
}
