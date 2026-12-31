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

package org.apache.hudi.core.io.storage;

import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.config.HoodieReaderConfig;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.util.ConfigUtils;
import org.apache.hudi.common.util.Either;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.ValidationUtils;
import org.apache.hudi.common.util.VisibleForTesting;
import org.apache.hudi.common.util.hash.MurmurHash;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.io.ByteArraySeekableDataInputStream;
import org.apache.hudi.io.ByteBufferBackedInputStream;
import org.apache.hudi.io.SeekableDataInputStream;
import org.apache.hudi.io.hfile.CachingHFileReaderImpl;
import org.apache.hudi.io.hfile.HFileReader;
import org.apache.hudi.io.hfile.HFileReaderImpl;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StoragePath;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Factory class to provide the implementation for
 * the HFile Reader for {@link HoodieNativeAvroHFileReader}.
 */
@Slf4j
public class HFileReaderFactory {

  /**
   * Files at or below this size are always downloaded with a single sequential read, whatever
   * {@link HoodieMetadataConfig#METADATA_FILE_CACHE_DOWNLOAD_PARALLELISM} says. For small files
   * the cost of opening extra object store connections outweighs what the concurrency saves.
   */
  static final long MIN_PARALLEL_DOWNLOAD_BYTES = 8L * 1024L * 1024L;

  /**
   * Largest file that can be downloaded whole into a single byte array. Some JVMs reserve a few
   * header words in an array, so allocations close to {@link Integer#MAX_VALUE} can fail even when
   * there is enough heap. Larger files are read through a seekable stream instead.
   */
  static final long MAX_DOWNLOAD_BYTES = Integer.MAX_VALUE - 8;

  private final HoodieStorage storage;
  private final HoodieMetadataConfig metadataConfig;
  private final TypedProperties properties;
  private final Either<StoragePath, byte[]> fileSource;
  private Option<Long> fileSizeOpt;

  private HFileReaderFactory(HoodieStorage storage,
                             TypedProperties properties,
                             Either<StoragePath, byte[]> fileSource,
                             Option<Long> fileSizeOpt) {
    this.storage = storage;
    this.metadataConfig = HoodieMetadataConfig.newBuilder().withProperties(properties).build();
    this.properties = properties;
    this.fileSource = fileSource;
    this.fileSizeOpt = fileSizeOpt;
  }

  public HFileReader createHFileReader() throws IOException {
    if (fileSizeOpt.isEmpty()) {
      fileSizeOpt = Option.of(determineFileSize());
    }
    final long fileSize = fileSizeOpt.get();
    final SeekableDataInputStream inputStream = createInputStream(fileSize);

    if (shouldEnableBlockCaching()) {
      int blockCacheSize = ConfigUtils.getIntWithAltKeys(
          properties, HoodieReaderConfig.HFILE_BLOCK_CACHE_SIZE);
      int cacheTtlMinutes = ConfigUtils.getIntWithAltKeys(
          properties, HoodieReaderConfig.HFILE_BLOCK_CACHE_TTL_MINUTES);
      String filePath = getFilePath();
      return new CachingHFileReaderImpl(inputStream, fileSize, filePath, blockCacheSize, cacheTtlMinutes);
    }

    return new HFileReaderImpl(inputStream, fileSize);
  }

  private boolean shouldEnableBlockCaching() {
    return ConfigUtils.getBooleanWithAltKeys(properties, HoodieReaderConfig.HFILE_BLOCK_CACHE_ENABLED);
  }

  private String getFilePath() {
    if (fileSource.isLeft()) {
      return fileSource.asLeft().toString();
    }
    // For byte array content, use a hash-based identifier
    int murmurHash = MurmurHash.getInstance().hash(fileSource.asRight());
    return String.valueOf(murmurHash);
  }

  private long determineFileSize() throws IOException {
    if (fileSource.isLeft()) {
      return storage.getPathInfo(fileSource.asLeft()).getLength();
    }
    return fileSource.asRight().length;
  }

  private SeekableDataInputStream createInputStream(long fileSize) throws IOException {
    if (fileSource.isLeft()) {
      StoragePath path = fileSource.asLeft();
      if (fileSize <= (long) metadataConfig.getFileCacheMaxSizeMB() * 1024L * 1024L) {
        if (fileSize <= MAX_DOWNLOAD_BYTES) {
          // Download the whole file if the file size is below a configured threshold
          byte[] buffer = downloadWholeFile(path, (int) fileSize);
          return new ByteArraySeekableDataInputStream(new ByteBufferBackedInputStream(buffer));
        }
        log.warn("Metadata file {} is {} bytes, which is below {} but too large to hold in a single "
                + "byte array; reading it through a stream instead.",
            path, fileSize, HoodieMetadataConfig.METADATA_FILE_CACHE_MAX_SIZE_MB.key());
      }
      return storage.openSeekable(path, false);
    }
    return new ByteArraySeekableDataInputStream(new ByteBufferBackedInputStream(fileSource.asRight()));
  }

  /**
   * Downloads the whole file into memory, splitting it into concurrently fetched byte ranges when
   * {@link HoodieMetadataConfig#METADATA_FILE_CACHE_DOWNLOAD_PARALLELISM} is above 1 and the file
   * is larger than {@link #MIN_PARALLEL_DOWNLOAD_BYTES}; otherwise reads it sequentially.
   *
   * @param path   file to download
   * @param length length of the file in bytes
   * @return the full file contents
   */
  @VisibleForTesting
  byte[] downloadWholeFile(StoragePath path, int length) throws IOException {
    int parallelism = metadataConfig.getFileCacheDownloadParallelism();
    boolean isParallel = parallelism > 1 && length > MIN_PARALLEL_DOWNLOAD_BYTES;
    long startNanos = System.nanoTime();
    byte[] buffer = isParallel
        ? readInParallel(path, length, parallelism)
        : readSequentially(path, length);
    long elapsedMillis = (System.nanoTime() - startNanos) / 1_000_000L;
    // Once per metadata file opened, not per record. On a large table these files are hundreds of
    // MB and the fetch dominates lookup latency, so size, mode and duration are worth having.
    log.info("Downloaded metadata file upfront: path={}, bytes={}, mode={}, parallelism={}, "
            + "millis={}, throughputMBps={}",
        path, length, isParallel ? "parallel" : "sequential", isParallel ? parallelism : 1,
        elapsedMillis, formatThroughputMBps(length, elapsedMillis));
    return buffer;
  }

  private byte[] readSequentially(StoragePath path, int length) throws IOException {
    byte[] buffer = new byte[length];
    try (SeekableDataInputStream stream = storage.openSeekable(path, false)) {
      stream.readFully(buffer);
    }
    return buffer;
  }

  /**
   * Fetches the file as up to {@code parallelism} contiguous byte ranges read concurrently.
   *
   * <p>A single sequential read of a large object is bounded by per-stream object store
   * throughput, which is well below what the network can sustain; splitting the read across
   * several connections recovers most of that headroom. Each worker opens its own stream, seeks
   * to its own offset and fills its own disjoint slice of the shared buffer, so no synchronization
   * on the data is needed. The pool is created for this download only and is always shut down.
   * If any range fails, the remaining ranges are cancelled, the partially filled buffer is
   * discarded and the failure is rethrown with its original cause.
   */
  private byte[] readInParallel(StoragePath path, int length, int parallelism) throws IOException {
    byte[] buffer = new byte[length];
    long chunkSize = (length + (long) parallelism - 1) / parallelism;
    int numRanges = (int) ((length + chunkSize - 1) / chunkSize);
    AtomicInteger threadIndex = new AtomicInteger();
    ExecutorService pool = Executors.newFixedThreadPool(numRanges, runnable -> {
      Thread thread = new Thread(runnable, "hfile-download-" + threadIndex.getAndIncrement());
      thread.setDaemon(true);
      return thread;
    });
    List<Future<Void>> futures = new ArrayList<>(numRanges);
    int rangeIndex = 0;
    try {
      for (int i = 0; i < numRanges; i++) {
        int offset = (int) (i * chunkSize);
        int size = (int) Math.min(chunkSize, length - (long) offset);
        futures.add(pool.submit(() -> {
          readRange(path, buffer, offset, size);
          return null;
        }));
      }
      for (; rangeIndex < futures.size(); rangeIndex++) {
        futures.get(rangeIndex).get();
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      InterruptedIOException interrupted =
          new InterruptedIOException("Interrupted while downloading " + path);
      interrupted.initCause(e);
      throw interrupted;
    } catch (ExecutionException e) {
      Throwable cause = e.getCause();
      String message = String.format("Failed to download byte range %d (of %d ranges) of %s",
          rangeIndex, numRanges, path);
      if (cause instanceof IOException) {
        throw new HoodieIOException(message, (IOException) cause);
      }
      throw new HoodieException(message, cause);
    } finally {
      pool.shutdownNow();
    }
    return buffer;
  }

  private void readRange(StoragePath path, byte[] buffer, int offset, int size) throws IOException {
    try (SeekableDataInputStream stream = storage.openSeekable(path, false)) {
      stream.seek(offset);
      stream.readFully(buffer, offset, size);
    }
  }

  private static String formatThroughputMBps(long bytes, long millis) {
    if (millis <= 0) {
      return "n/a";
    }
    return String.format("%.1f", (bytes / (1024.0 * 1024.0)) / (millis / 1000.0));
  }

  public static Builder builder() {
    return new Builder();
  }

  public static class Builder {
    private HoodieStorage storage;
    private Option<TypedProperties> properties = Option.empty();
    private Either<StoragePath, byte[]> fileSource;
    private Option<Long> fileSizeOpt = Option.empty();

    public Builder withStorage(HoodieStorage storage) {
      this.storage = storage;
      return this;
    }

    public Builder withProps(TypedProperties props) {
      this.properties = Option.of(props);
      return this;
    }

    public Builder withPath(StoragePath path) {
      ValidationUtils.checkState(fileSource == null, "HFile source already set, cannot set path");
      this.fileSource = Either.left(path);
      return this;
    }

    public Builder withContent(byte[] bytesContent) {
      ValidationUtils.checkState(fileSource == null, "HFile source already set, cannot set bytes content");
      this.fileSource = Either.right(bytesContent);
      return this;
    }

    public Builder withFileSize(long fileSize) {
      ValidationUtils.checkState(fileSize >= 0, "file size is invalid, should be greater than or equal to zero");
      this.fileSizeOpt = Option.of(fileSize);
      return this;
    }

    public HFileReaderFactory build() {
      ValidationUtils.checkArgument(storage != null, "Storage cannot be null");
      ValidationUtils.checkArgument(fileSource != null, "HFile source cannot be null");
      TypedProperties props = properties.isPresent() ? properties.get() : new TypedProperties();
      return new HFileReaderFactory(storage, props, fileSource, fileSizeOpt);
    }
  }
}
