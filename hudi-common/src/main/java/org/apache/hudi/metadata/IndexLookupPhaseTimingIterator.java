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

import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.model.BaseFile;
import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.model.HoodieLogFile;
import org.apache.hudi.common.util.VisibleForTesting;
import org.apache.hudi.common.util.collection.ClosableIterator;

import lombok.extern.slf4j.Slf4j;

/**
 * Wraps the lazy iterator returned by a metadata table index lookup against one file slice, times the
 * lookup's phases, and logs a single INFO line when the iterator is closed. Only used when
 * {@link HoodieMetadataConfig#ENABLE_INDEX_LOOKUP_PHASE_TIMING} is enabled; use
 * {@link #wrapIfEnabled} so that the disabled path returns the lookup iterator unchanged.
 *
 * <p>The phases are separated because they react differently to load. {@code openMillis} covers
 * building the file group reader, which is where the base file is opened and possibly fetched in full;
 * storage-side contention or throttling shows up there. {@code iterateMillis} covers the time spent inside
 * {@code hasNext()} and {@code next()} of the merged base/log iterator, which is executor CPU and memory
 * bound. Time the consumer spends between calls is not counted, so a slow consumer does not inflate the
 * lookup's phases. {@code timeToFirstRecordMillis} is the iterate time accrued until the first record was
 * produced, separating lazy open cost from the per-record cost; it is {@code n/a} when nothing matched.
 * {@code drained} tells whether the consumer exhausted the iterator; when it is false the consumer stopped
 * early and {@code iterateMillis} only covers the records actually pulled.
 *
 * <p>Not thread-safe, like the iterator it wraps.
 */
@Slf4j
class IndexLookupPhaseTimingIterator<T> implements ClosableIterator<T> {
  private static final long NANOS_PER_MILLI = 1_000_000L;

  private final ClosableIterator<T> inner;
  private final String metadataBasePath;
  private final String partitionName;
  private final FileSlice fileSlice;
  private final int numKeysRequested;
  private final long predicateNanos;
  private final long openNanos;
  private long iterateNanos;
  private long timeToFirstRecordNanos = -1L;
  private long numRecordsReturned;
  private boolean drained;
  private boolean closed;

  @VisibleForTesting
  IndexLookupPhaseTimingIterator(ClosableIterator<T> inner, String metadataBasePath, String partitionName,
                                 FileSlice fileSlice, int numKeysRequested, long predicateNanos, long openNanos) {
    this.inner = inner;
    this.metadataBasePath = metadataBasePath;
    this.partitionName = partitionName;
    this.fileSlice = fileSlice;
    this.numKeysRequested = numKeysRequested;
    this.predicateNanos = predicateNanos;
    this.openNanos = openNanos;
  }

  /**
   * Returns {@code lookupIterator} itself when phase timing is disabled, so the disabled path allocates
   * nothing and behaves exactly as before; otherwise returns a timing wrapper around it.
   */
  static <T> ClosableIterator<T> wrapIfEnabled(boolean phaseTimingEnabled, ClosableIterator<T> lookupIterator,
                                               String metadataBasePath, String partitionName, FileSlice fileSlice,
                                               int numKeysRequested, long predicateNanos, long openNanos) {
    if (!phaseTimingEnabled) {
      return lookupIterator;
    }
    return new IndexLookupPhaseTimingIterator<>(lookupIterator, metadataBasePath, partitionName, fileSlice,
        numKeysRequested, predicateNanos, openNanos);
  }

  @Override
  public boolean hasNext() {
    long start = System.nanoTime();
    try {
      boolean hasNext = inner.hasNext();
      if (!hasNext) {
        drained = true;
      }
      return hasNext;
    } finally {
      iterateNanos += System.nanoTime() - start;
    }
  }

  @Override
  public T next() {
    long start = System.nanoTime();
    try {
      T next = inner.next();
      numRecordsReturned++;
      return next;
    } finally {
      iterateNanos += System.nanoTime() - start;
      if (timeToFirstRecordNanos < 0 && numRecordsReturned > 0) {
        timeToFirstRecordNanos = iterateNanos;
      }
    }
  }

  /**
   * Closes the wrapped iterator and logs the phase timing line. Idempotent: the wrapped iterator is
   * closed and the line logged only on the first call. The line is logged even if closing the wrapped
   * iterator throws.
   */
  @Override
  public void close() {
    if (closed) {
      return;
    }
    closed = true;
    try {
      inner.close();
    } finally {
      logPhases();
    }
  }

  private void logPhases() {
    long baseFileBytes = fileSlice.getBaseFile().map(BaseFile::getFileSize).orElse(0L);
    long numLogFiles = fileSlice.getLogFiles().count();
    long logFileBytes = fileSlice.getLogFiles().mapToLong(HoodieLogFile::getFileSize).sum();
    log.info("Index lookup phase timing: table={}, partition={}, fileGroup={}, baseInstant={}, keysRequested={}, "
            + "recordsReturned={}, drained={}, predicateMillis={}, openMillis={}, iterateMillis={}, "
            + "timeToFirstRecordMillis={}, baseFileBytes={}, logFiles={}, logFileBytes={}",
        metadataBasePath, partitionName, fileSlice.getFileId(), fileSlice.getBaseInstantTime(), numKeysRequested,
        numRecordsReturned, drained, toMillis(predicateNanos), toMillis(openNanos), toMillis(iterateNanos),
        timeToFirstRecordNanos < 0 ? "n/a" : String.valueOf(toMillis(timeToFirstRecordNanos)),
        baseFileBytes, numLogFiles, logFileBytes);
  }

  private static long toMillis(long nanos) {
    return nanos / NANOS_PER_MILLI;
  }

  @VisibleForTesting
  long getIterateNanos() {
    return iterateNanos;
  }

  @VisibleForTesting
  long getTimeToFirstRecordNanos() {
    return timeToFirstRecordNanos;
  }

  @VisibleForTesting
  long getNumRecordsReturned() {
    return numRecordsReturned;
  }

  @VisibleForTesting
  boolean isDrained() {
    return drained;
  }

  @VisibleForTesting
  boolean isClosed() {
    return closed;
  }
}
