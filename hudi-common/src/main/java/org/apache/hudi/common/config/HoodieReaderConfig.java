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

package org.apache.hudi.common.config;

import javax.annotation.concurrent.Immutable;

/**
 * Configurations for reading a file group
 */
@Immutable
@ConfigClassProperty(name = "Reader Configs",
    groupName = ConfigGroups.Names.READER,
    description = "Configurations that control file group reading.")
public class HoodieReaderConfig extends HoodieConfig {

  public static final ConfigProperty<String> COMPACTION_LAZY_BLOCK_READ_ENABLE = ConfigProperty
      .key("hoodie.compaction.lazy.block.read")
      .defaultValue("true")
      .markAdvanced()
      .withDocumentation("When merging the delta log files, this config helps to choose whether the log blocks "
          + "should be read lazily or not. Choose true to use lazy block reading (low memory usage, but incurs seeks to each block"
          + " header) or false for immediate block read (higher memory usage)");

  public static final ConfigProperty<String> COMPACTION_REVERSE_LOG_READ_ENABLE = ConfigProperty
      .key("hoodie.compaction.reverse.log.read")
      .defaultValue("false")
      .markAdvanced()
      .withDocumentation("HoodieLogFormatReader reads a logfile in the forward direction starting from pos=0 to pos=file_length. "
          + "If this config is set to true, the reader reads the logfile in reverse direction, from pos=file_length to pos=0");

  public static final ConfigProperty<Boolean> FILE_GROUP_READER_ENABLED = ConfigProperty
      .key("hoodie.file.group.reader.enabled")
      .defaultValue(true)
      .markAdvanced()
      .sinceVersion("1.0.0")
      .withDocumentation("Use engine agnostic file group reader if enabled");

  public static final ConfigProperty<Boolean> MERGE_USE_RECORD_POSITIONS = ConfigProperty
      .key("hoodie.merge.use.record.positions")
      .defaultValue(true)
      .markAdvanced()
      .sinceVersion("1.0.0")
      .withDocumentation("Whether to use positions in the block header for data blocks containing updates and delete blocks for merging.");

  public static final ConfigProperty<Long> LOG_READ_AHEAD_BYTES = ConfigProperty
      .key("hoodie.read.log.readahead.bytes")
      .defaultValue(64L * 1024 * 1024)
      .markAdvanced()
      .sinceVersion("1.3.0")
      .withDocumentation("Bytes of a file slice's log files and log block contents that a merge-on-read log scan reads "
          + "ahead of its merge at a time, so the merge of one block overlaps the fetch of the next. Files or blocks "
          + "larger than this are read in line. Set to 0 to read the log files in line only.");

  public static final ConfigProperty<String> LOG_READ_AHEAD_EXECUTOR_BYTES = ConfigProperty
      .key("hoodie.read.log.readahead.executor.bytes")
      .noDefaultValue("10% of the JVM heap, at most 512 MB")
      .markAdvanced()
      .sinceVersion("1.3.0")
      .withDocumentation("Bytes the log read-ahead of all merge-on-read log scans in one JVM may hold for a scan with "
          + "this setting to fetch ahead. A scan whose next fetch does not fit reads that file or block in line instead "
          + "of waiting. The setting applies to the scans that set it and can only lower the JVM-wide cap of 10% of "
          + "the JVM heap, at most 512 MB.");

  public static final ConfigProperty<Boolean> VECTORIZED_MOR_READ_ENABLED = ConfigProperty
      .key("hoodie.read.mor.vectorized.enabled")
      .defaultValue(true)
      .markAdvanced()
      .sinceVersion("1.3.0")
      .withDocumentation("Whether a merge-on-read read that returns columnar batches merges the log records of a file "
          + "slice into the vectorized base file batches, for tables with commit-time or event-time ordering and the "
          + "built-in merging. Custom mergers, other payloads and partial updates keep the row-based merge. Also whether a "
          + "read that returns columnar batches, on any table type, skips the rows a deletion vector deletes within the "
          + "batches rather than row by row.");

  public static final ConfigProperty<Integer> VECTORIZED_MOR_READ_MAX_LOG_RECORDS = ConfigProperty
      .key("hoodie.read.mor.vectorized.max.log.records")
      .defaultValue(2_000_000)
      .markAdvanced()
      .sinceVersion("1.3.0")
      .withDocumentation("File slices with more log records than this are merged row by row by the vectorized "
          + "merge-on-read read, which holds a slice's log records on the heap while it merges.");

  public static final ConfigProperty<Integer> LSM_SORT_MERGE_SPILL_THRESHOLD = ConfigProperty
      .key("hoodie.lsm.sort.merge.spill.threshold")
      .defaultValue(16)
      .markAdvanced()
      .withDocumentation("Maximum number of sorted LSM input files to keep as direct readers during sort merge. "
          + "When the fan-in is larger, remaining inputs are drained to sequential local spill files and read back during merge.");

  public static final String REALTIME_SKIP_MERGE = "skip_merge";
  public static final String REALTIME_PAYLOAD_COMBINE = "payload_combine";
  public static final ConfigProperty<String> MERGE_TYPE = ConfigProperty
      .key("hoodie.datasource.merge.type")
      .defaultValue(REALTIME_PAYLOAD_COMBINE)
      .markAdvanced()
      .withValidValues(REALTIME_PAYLOAD_COMBINE, REALTIME_SKIP_MERGE)
      .withDocumentation("For Snapshot query on merge on read table. Use this key to define how the payloads are merged, in\n"
          + "1) skip_merge: read the base file records plus the log file records without merging;\n"
          + "2) payload_combine: read the base file records first, for each record in base file, checks whether the key is in the\n"
          + "   log file records (combines the two records with same key for base and log file records), then read the left log file records");

  public static final String RECORD_MERGE_IMPL_CLASSES_WRITE_CONFIG_KEY =
      "hoodie.write.record.merge.custom.implementation.classes";
  public static final String RECORD_MERGE_IMPL_CLASSES_DEPRECATED_WRITE_CONFIG_KEY =
      "hoodie.datasource.write.record.merger.impls";

  public static final ConfigProperty<Boolean> HFILE_BLOCK_CACHE_ENABLED = ConfigProperty
      .key("hoodie.hfile.block.cache.enabled")
      .defaultValue(true)
      .markAdvanced()
      .sinceVersion("1.1.0")
      .withDocumentation("Enable HFile block-level caching for metadata files. This caches frequently "
          + "accessed HFile blocks in memory to reduce I/O operations during metadata queries. "
          + "Improves performance for workloads with repeated metadata access patterns.");

  public static final ConfigProperty<Integer> HFILE_BLOCK_CACHE_SIZE = ConfigProperty
      .key("hoodie.hfile.block.cache.size")
      .defaultValue(100)
      .markAdvanced()
      .sinceVersion("1.1.0")
      .withDocumentation("Maximum number of HFile blocks to cache in memory per metadata file reader. "
          + "Higher values improve cache hit rates but consume more memory. "
          + "Only effective when hfile.block.cache.enabled is true.");

  public static final ConfigProperty<Integer> HFILE_BLOCK_CACHE_TTL_MINUTES = ConfigProperty
      .key("hoodie.hfile.block.cache.ttl.minutes")
      .defaultValue(60)
      .markAdvanced()
      .sinceVersion("1.1.0")
      .withDocumentation("Time-to-live (TTL) in minutes for cached HFile blocks. Blocks are evicted "
          + "from the cache after this duration to prevent memory leaks. "
          + "Only effective when hfile.block.cache.enabled is true.");

  public static final String BLOB_INLINE_READ_MODE_CONTENT = "CONTENT";
  public static final String BLOB_INLINE_READ_MODE_DESCRIPTOR = "DESCRIPTOR";
  public static final ConfigProperty<String> BLOB_INLINE_READ_MODE = ConfigProperty
      .key("hoodie.read.blob.inline.mode")
      .defaultValue(BLOB_INLINE_READ_MODE_DESCRIPTOR)
      .markAdvanced()
      .sinceVersion("1.2.0")
      .withValidValues(BLOB_INLINE_READ_MODE_CONTENT, BLOB_INLINE_READ_MODE_DESCRIPTOR)
      .withDocumentation("How Hudi interprets INLINE BLOB values on read. "
          + "DESCRIPTOR (default) returns an OUT_OF_LINE-shaped reference (position and size) into "
          + "the backing file, skipping the byte read. CONTENT returns the raw inline bytes in the "
          + "data field. Materializing INLINE bytes via read_blob() requires CONTENT; under "
          + "DESCRIPTOR it fails fast asking for CONTENT. Pass this as a read option, not a session "
          + "config. OUT_OF_LINE blobs ignore this option.");
}
