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

package org.apache.hudi.timeline.service.handlers.marker;

import org.apache.hudi.common.conflict.detection.TimelineServerBasedDetectionStrategy;
import org.apache.hudi.common.engine.HoodieEngineContext;
import org.apache.hudi.common.engine.HoodieLocalEngineContext;
import org.apache.hudi.common.metrics.Registry;
import org.apache.hudi.common.table.marker.MarkerType;
import org.apache.hudi.common.util.HoodieTimer;
import org.apache.hudi.common.util.MarkerUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.exception.HoodieEarlyConflictDetectionException;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StoragePath;

import com.fasterxml.jackson.core.JsonProcessingException;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.hadoop.util.StringUtils;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.hudi.common.util.MarkerUtils.MARKERS_FILENAME_PREFIX;
import static org.apache.hudi.timeline.service.RequestHandler.jsonifyResult;

/**
 * Stores the state of a marker directory.
 *
 * The operations inside this class is designed to be thread-safe.
 */
@Slf4j
public class MarkerDirState implements Serializable {

  // Marker directory
  private final StoragePath markerDirPath;
  private final HoodieStorage storage;
  private final Registry metricsRegistry;
  // A cached copy of all markers in memory
  @Getter
  private final Set<String> allMarkers = new HashSet<>();
  // A cached copy of marker entries in each marker file, stored in StringBuilder
  // for efficient appending
  // Mapping: {markerFileIndex -> markers}
  private final Map<Integer, StringBuilder> fileMarkersMap = new HashMap<>();
  // A list of use status of underlying files storing markers by a thread.
  // {@code true} means the file is in use by a {@code BatchCreateMarkerRunnable}.
  // Index of the list is used for the filename, i.e., "1" -> "MARKERS1"
  private final List<Boolean> threadUseStatus;
  // A list of pending futures from async marker creation requests
  private final List<MarkerCreationFuture> markerCreationFutures = new ArrayList<>();
  // ID of the request that created each marker in this timeline server instance, so that a retry
  // of that request, sent when its response is lost, succeeds instead of being refused as a
  // duplicate. Markers read from the file system have no entry, so a retry for them is refused.
  // Guarded by markerCreationProcessingLock.
  private final Map<String, String> markerCreationRequestIds = new HashMap<>();
  // Markers added by batches that have not finished persisting them yet.
  // Guarded by markerCreationProcessingLock.
  private final Set<String> markersBeingPersisted = new HashSet<>();
  private final int parallelism;
  private final Object markerCreationProcessingLock = new Object();
  // Early conflict detection strategy if enabled
  private final Option<TimelineServerBasedDetectionStrategy> conflictDetectionStrategy;
  private transient HoodieEngineContext hoodieEngineContext;
  // Last underlying file index used, for finding the next file index
  // in a round-robin fashion
  private int lastFileIndexUsed = -1;
  private boolean isMarkerTypeWritten = false;

  public MarkerDirState(String markerDirPath, int markerBatchNumThreads,
                        Option<TimelineServerBasedDetectionStrategy> conflictDetectionStrategy,
                        HoodieStorage storage, Registry metricsRegistry, int parallelism) {
    this.markerDirPath = new StoragePath(markerDirPath);
    this.storage = storage;
    this.metricsRegistry = metricsRegistry;
    this.hoodieEngineContext = new HoodieLocalEngineContext(storage.getConf());
    this.parallelism = parallelism;
    this.threadUseStatus =
        Stream.generate(() -> false).limit(markerBatchNumThreads).collect(Collectors.toList());
    this.conflictDetectionStrategy = conflictDetectionStrategy;
    // Lazy initialization of markers by reading MARKERS* files on the file system
    syncMarkersFromFileSystem();
  }

  /**
   * @return {@code true} if the marker directory exists in the system.
   */
  public boolean exists() {
    try {
      return storage.exists(markerDirPath);
    } catch (IOException ioe) {
      throw new HoodieIOException(ioe.getMessage(), ioe);
    }
  }

  /**
   * Adds a {@code MarkerCreationCompletableFuture} instance from a marker
   * creation request to the queue.
   *
   * @param future  {@code MarkerCreationCompletableFuture} instance.
   */
  public void addMarkerCreationFuture(MarkerCreationFuture future) {
    synchronized (markerCreationFutures) {
      markerCreationFutures.add(future);
    }
  }

  /**
   * @return the next file index to use in a round-robin fashion,
   * or empty if no file is available.
   */
  public Option<Integer> getNextFileIndexToUse() {
    int fileIndex = -1;
    synchronized (markerCreationProcessingLock) {
      // Scans for the next free file index to use after {@code lastFileIndexUsed}
      for (int i = 0; i < threadUseStatus.size(); i++) {
        int index = (lastFileIndexUsed + 1 + i) % threadUseStatus.size();
        if (!threadUseStatus.get(index)) {
          fileIndex = index;
          threadUseStatus.set(index, true);
          break;
        }
      }

      if (fileIndex >= 0) {
        lastFileIndexUsed = fileIndex;
        return Option.of(fileIndex);
      }
    }
    return Option.empty();
  }

  /**
   * Marks the file as available to use again.
   *
   * @param fileIndex file index
   */
  public void markFileAsAvailable(int fileIndex) {
    synchronized (markerCreationProcessingLock) {
      threadUseStatus.set(fileIndex, false);
    }
  }

  /**
   * @return futures of pending marker creation requests and removes them from the list.
   */
  public List<MarkerCreationFuture> fetchPendingMarkerCreationRequests() {
    return getPendingMarkerCreationRequests(true);
  }

  /**
   * @param shouldClear Should clear the internal request list or not.
   * @return futures of pending marker creation requests.
   */
  public List<MarkerCreationFuture> getPendingMarkerCreationRequests(boolean shouldClear) {
    List<MarkerCreationFuture> pendingFutures;
    synchronized (markerCreationFutures) {
      if (markerCreationFutures.isEmpty()) {
        return new ArrayList<>();
      }
      pendingFutures = new ArrayList<>(markerCreationFutures);
      if (shouldClear) {
        markerCreationFutures.clear();
      }
    }
    return pendingFutures;
  }

  /**
   * Processes pending marker creation requests.
   * <p>
   * A request for an existing marker fails, unless it is a retry of the request that created the
   * marker. A retry succeeds once the marker is persisted. If another batch is still persisting the
   * marker, the retry is put back in the queue and answered by a later batch.
   *
   * @param pendingMarkerCreationFutures futures of pending marker creation requests
   * @param fileIndex file index to use to write markers
   */
  public void processMarkerCreationRequests(
      final List<MarkerCreationFuture> pendingMarkerCreationFutures, int fileIndex) {
    if (pendingMarkerCreationFutures.isEmpty()) {
      markFileAsAvailable(fileIndex);
      return;
    }

    log.debug("timeMs={} markerDirPath={} numRequests={} fileIndex={}",
        System.currentTimeMillis(), markerDirPath, pendingMarkerCreationFutures.size(), fileIndex);
    boolean shouldFlushMarkers = false;
    int fileMarkersLengthBeforeBatch = 0;
    Set<String> markersAddedByBatch = new HashSet<>();
    List<MarkerCreationFuture> deferredFutures = new ArrayList<>();

    try {
      synchronized (markerCreationProcessingLock) {
        StringBuilder fileMarkers = fileMarkersMap.get(fileIndex);
        fileMarkersLengthBeforeBatch = fileMarkers == null ? 0 : fileMarkers.length();
        for (MarkerCreationFuture future : pendingMarkerCreationFutures) {
          String markerName = future.getMarkerName();
          if (isRetryOfRequestThatCreatedMarker(future)) {
            if (markersBeingPersisted.contains(markerName)) {
              deferredFutures.add(future);
            } else {
              future.setIsSuccessful(true);
            }
            continue;
          }
          boolean exists = allMarkers.contains(markerName);
          if (!exists) {
            if (conflictDetectionStrategy.isPresent()) {
              try {
                conflictDetectionStrategy.get().detectAndResolveConflictIfNecessary();
              } catch (HoodieEarlyConflictDetectionException he) {
                log.error("Detected the write conflict due to a concurrent writer, "
                    + "failing the marker creation as the early conflict detection is enabled", he);
                future.setIsSuccessful(false);
                continue;
              } catch (Exception e) {
                log.warn("Failed to execute early conflict detection. Marker creation will continue.", e);
                // When early conflict detection fails to execute, we still allow the marker creation
                // to continue
                addMarkerToMap(fileIndex, future, markersAddedByBatch);
                future.setIsSuccessful(true);
                shouldFlushMarkers = true;
                continue;
              }
            }
            addMarkerToMap(fileIndex, future, markersAddedByBatch);
            shouldFlushMarkers = true;
          }
          future.setIsSuccessful(!exists);
        }
        markersBeingPersisted.addAll(markersAddedByBatch);

        if (!isMarkerTypeWritten) {
          // Create marker directory and write marker type to MARKERS.type
          writeMarkerTypeToFile();
          isMarkerTypeWritten = true;
        }
      }
      if (shouldFlushMarkers) {
        flushMarkersToFile(fileIndex);
      }
      synchronized (markerCreationProcessingLock) {
        markersBeingPersisted.removeAll(markersAddedByBatch);
      }
    } catch (Exception e) {
      log.error("Failed to persist markers to file index {} in {}", fileIndex, markerDirPath, e);
      // The markers added by this batch are not durably persisted, so they are removed from
      // the in-memory state and all pending requests fail, so that no write operation
      // proceeds without a durable marker and a retried request can recreate the marker
      removeMarkersAddedByBatch(markersAddedByBatch, fileIndex, fileMarkersLengthBeforeBatch);
      for (MarkerCreationFuture future : pendingMarkerCreationFutures) {
        if (!deferredFutures.contains(future)) {
          future.completeExceptionally(e);
        }
      }
      return;
    } finally {
      markFileAsAvailable(fileIndex);
      deferredFutures.forEach(this::addMarkerCreationFuture);
    }

    for (MarkerCreationFuture future : pendingMarkerCreationFutures) {
      if (deferredFutures.contains(future)) {
        continue;
      }
      try {
        future.complete(jsonifyResult(
            future.getContext(), future.isSuccessful(), metricsRegistry));
      } catch (JsonProcessingException e) {
        throw new HoodieException("Failed to JSON encode the value", e);
      }
    }
  }

  /**
   * Deletes markers in the directory.
   *
   * @return {@code true} if successful; {@code false} otherwise.
   */
  public boolean deleteAllMarkers() {
    boolean result = deleteMarkerDir(storage, markerDirPath);
    allMarkers.clear();
    markerCreationRequestIds.clear();
    fileMarkersMap.clear();
    return result;
  }

  /**
   * Deletes a marker directory with a single recursive delete.
   *
   * @param storage       {@link HoodieStorage} to use.
   * @param markerDirPath marker directory path.
   * @return {@code true} if the directory existed and is deleted; {@code false} otherwise.
   */
  public static boolean deleteMarkerDir(HoodieStorage storage, StoragePath markerDirPath) {
    try {
      boolean result = storage.deleteDirectory(markerDirPath);
      if (result) {
        log.info("Removed directory at {}", markerDirPath);
      }
      return result;
    } catch (IOException ioe) {
      throw new HoodieIOException(ioe.getMessage(), ioe);
    }
  }

  /**
   * Syncs all markers maintained in the underlying files under the marker directory in the file system.
   */
  private void syncMarkersFromFileSystem() {
    Map<String, Set<String>> fileMarkersSetMap = MarkerUtils.readTimelineServerBasedMarkersFromFileSystem(
        markerDirPath.toString(), storage, hoodieEngineContext, parallelism);
    for (String markersFilePathStr : fileMarkersSetMap.keySet()) {
      Set<String> fileMarkers = fileMarkersSetMap.get(markersFilePathStr);
      if (!fileMarkers.isEmpty()) {
        int index = parseMarkerFileIndex(markersFilePathStr);
        if (index >= 0) {
          fileMarkersMap.put(index, new StringBuilder(StringUtils.join(",", fileMarkers)));
          allMarkers.addAll(fileMarkers);
        }
      }
    }

    try {
      if (!fileMarkersSetMap.isEmpty() && MarkerUtils.doesMarkerTypeFileExist(storage, markerDirPath)) {
        isMarkerTypeWritten = true;
      }
    } catch (IOException e) {
      throw new HoodieIOException(e.getMessage(), e);
    }
  }

  /**
   * @return {@code true} if the request is a retry of the request that created the marker in this
   * timeline server. The client sends a retry with the same request ID when it does not receive
   * the response.
   */
  private boolean isRetryOfRequestThatCreatedMarker(MarkerCreationFuture future) {
    String requestId = future.getRequestId();
    return requestId != null && requestId.equals(markerCreationRequestIds.get(future.getMarkerName()));
  }

  /**
   * Adds a new marker to the in-memory map.
   *
   * @param fileIndex           Marker file index number.
   * @param future              Future of the request creating the marker.
   * @param markersAddedByBatch Markers added by the current batch, which the marker is added to.
   */
  private void addMarkerToMap(int fileIndex, MarkerCreationFuture future, Set<String> markersAddedByBatch) {
    String markerName = future.getMarkerName();
    allMarkers.add(markerName);
    if (future.getRequestId() != null) {
      markerCreationRequestIds.put(markerName, future.getRequestId());
    }
    markersAddedByBatch.add(markerName);
    StringBuilder stringBuilder = fileMarkersMap.computeIfAbsent(fileIndex, k -> new StringBuilder(16384));
    stringBuilder.append(markerName);
    stringBuilder.append('\n');
  }

  /**
   * Removes the markers added by a batch of marker creation requests from the in-memory state,
   * used when the markers cannot be persisted, so that a retried request can recreate the markers.
   * Markers that the batch only acknowledged for retried requests were persisted by an earlier
   * batch and stay.
   *
   * @param markersAddedByBatch          markers added by the batch
   * @param fileIndex                    file index used by the batch of requests
   * @param fileMarkersLengthBeforeBatch length of the buffered markers of the file index before the batch
   */
  private void removeMarkersAddedByBatch(
      Set<String> markersAddedByBatch, int fileIndex, int fileMarkersLengthBeforeBatch) {
    synchronized (markerCreationProcessingLock) {
      allMarkers.removeAll(markersAddedByBatch);
      markerCreationRequestIds.keySet().removeAll(markersAddedByBatch);
      markersBeingPersisted.removeAll(markersAddedByBatch);
      StringBuilder fileMarkers = fileMarkersMap.get(fileIndex);
      if (fileMarkers != null) {
        fileMarkers.setLength(fileMarkersLengthBeforeBatch);
      }
    }
  }

  /**
   * Writes marker type, "TIMELINE_SERVER_BASED", to file.
   */
  private void writeMarkerTypeToFile() {
    try {
      if (!MarkerUtils.doesMarkerTypeFileExist(storage, markerDirPath)) {
        // There is no existing marker directory, create a new directory and write marker type
        storage.createDirectory(markerDirPath);
        MarkerUtils.writeMarkerTypeToFile(MarkerType.TIMELINE_SERVER_BASED, storage, markerDirPath);
      }
    } catch (IOException e) {
      throw new HoodieIOException("Failed to write marker type file in " + markerDirPath
          + ": " + e.getMessage(), e);
    }
  }

  /**
   * Parses the marker file index from the marker file path.
   * <p>
   * E.g., if the marker file path is /tmp/table/.hoodie/.temp/000/MARKERS3, the index returned is 3.
   *
   * @param markerFilePathStr full path of marker file
   * @return the marker file index
   */
  private int parseMarkerFileIndex(String markerFilePathStr) {
    String markerFileName = new StoragePath(markerFilePathStr).getName();
    int prefixIndex = markerFileName.indexOf(MARKERS_FILENAME_PREFIX);
    if (prefixIndex < 0) {
      return -1;
    }
    try {
      return Integer.parseInt(markerFileName.substring(prefixIndex + MARKERS_FILENAME_PREFIX.length()));
    } catch (NumberFormatException nfe) {
      log.error("Failed to parse marker file index from {}", markerFilePathStr);
      throw new HoodieException(nfe.getMessage(), nfe);
    }
  }

  /**
   * Flushes markers to the underlying file.
   *
   * @param markerFileIndex  file index to use.
   */
  private void flushMarkersToFile(int markerFileIndex) {
    log.debug("Write to {}/{}{}", markerDirPath, MARKERS_FILENAME_PREFIX, markerFileIndex);
    HoodieTimer timer = HoodieTimer.start();
    StoragePath markersFilePath = new StoragePath(
        markerDirPath, MARKERS_FILENAME_PREFIX + markerFileIndex);
    // The writer must be closed within the try scope, so that a failure to persist the markers
    // at close() time, e.g., when an object store uploads the file content in close(), is
    // propagated to the caller instead of being swallowed
    try (BufferedWriter bufferedWriter = new BufferedWriter(new OutputStreamWriter(
        storage.create(markersFilePath), StandardCharsets.UTF_8))) {
      bufferedWriter.write(fileMarkersMap.get(markerFileIndex).toString());
    } catch (IOException e) {
      throw new HoodieIOException("Failed to overwrite marker file " + markersFilePath, e);
    }
    log.debug("{} written in {} ms", markersFilePath, timer.endTimer());
  }
}