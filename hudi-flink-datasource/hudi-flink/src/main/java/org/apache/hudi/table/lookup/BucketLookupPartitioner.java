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

package org.apache.hudi.table.lookup;

import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.util.StringUtils;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.configuration.OptionsResolver;
import org.apache.hudi.index.bucket.BucketIdentifier;
import org.apache.hudi.index.bucket.partition.PartitionBucketIndexUtils;
import org.apache.hudi.table.HoodieLookupShuffleSupport;

import lombok.AccessLevel;
import lombok.RequiredArgsConstructor;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.TaskInfo;
import org.apache.flink.configuration.BatchExecutionOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExecutionOptions;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.MathUtils;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.List;

import static org.apache.hudi.adapter.Utils.ENABLE_UNALIGNED;

/**
 * Routes lookup keys to the subtasks that cache their SIMPLE buckets. A lookup key can omit the
 * partition path, so the same bucket number in every table partition must have the same owners.
 *
 * <p>The lookup table must explicitly set {@code hoodie.bucket.index.num.buckets} to the writer's value.
 * Hudi does not store the fixed bucket count or hash fields in {@code hoodie.properties}.
 *
 * <p>Like bucket pruning, lookup defaults to hashing the entire record key. If the writer hashes
 * only a subset, set {@code hoodie.bucket.index.hash.field} to the same fields in the lookup DDL.
 * A mismatch can route probes to the wrong bucket and silently miss matches.
 *
 * <p>Cache refreshes reuse the bucket layout determined at planning time. After rescaling buckets
 * or changing partition-specific bucket rules, resubmit the lookup job with the updated settings
 * to avoid missing matches.
 */
@RequiredArgsConstructor(access = AccessLevel.PRIVATE)
public final class BucketLookupPartitioner implements HoodieLookupShuffleSupport.InputDataPartitioner {
  private static final long serialVersionUID = 1L;

  private final int numBuckets;
  private final List<String> hashFields;
  private final BucketKeyProjection bucketKeyProjection;

  private static boolean supports(Configuration conf) {
    // AUTOMATIC can resolve to either mode, so both checks apply.
    RuntimeExecutionMode mode = conf.get(ExecutionOptions.RUNTIME_MODE);

    // After rescaling, pending async requests and in-flight records from unaligned checkpoints
    // can replay on a subtask that no longer owns their bucket.
    if (mode != RuntimeExecutionMode.BATCH
        && (conf.get(FlinkOptions.LOOKUP_ASYNC) || conf.get(ENABLE_UNALIGNED))) {
      return false;
    }

    // Adaptive batch parallelism can make the shuffle channel count differ from the lookup parallelism.
    if (mode != RuntimeExecutionMode.STREAMING && conf.get(BatchExecutionOptions.ADAPTIVE_AUTO_PARALLELISM_ENABLED)) {
      return false;
    }

    return OptionsResolver.isSimpleBucketIndexType(conf)
        && FlinkOptions.QUERY_TYPE_SNAPSHOT.equals(conf.get(FlinkOptions.QUERY_TYPE))
        && StringUtils.isNullOrEmpty(conf.get(FlinkOptions.BUCKET_INDEX_PARTITION_EXPRESSIONS));
  }

  /** The lookup keys and any partition-specific bucket counts on disk must also allow fixed bucket routing. */
  @Nullable
  public static BucketLookupPartitioner create(
      Configuration conf, @Nullable HoodieTableMetaClient metaClient, RowType lookupType) {
    if (metaClient == null || !supports(conf)) {
      return null;
    }
    int numBuckets = conf.getOptional(FlinkOptions.BUCKET_INDEX_NUM_BUCKETS).orElse(0);
    if (numBuckets <= 1) {
      return null;
    }
    List<String> hashFields = OptionsResolver.getIndexKeyFields(conf);
    BucketKeyProjection projection = BucketKeyProjection.create(conf, metaClient, lookupType, hashFields);
    if (projection == null || PartitionBucketIndexUtils.isPartitionSimpleBucketIndex(
        metaClient.getStorageConf(), metaClient.getBasePath().toString())) {
      return null;
    }
    return new BucketLookupPartitioner(numBuckets, hashFields, projection);
  }

  /**
   * Routes each left input row to one subtask that caches its bucket {@code b}.
   *
   * <p>With {@code B} buckets and {@code P} subtasks, routing matches {@link #select}.
   * <ul>
   *   <li>When {@code B >= P}, subtask {@code b % P} owns bucket {@code b}.</li>
   *   <li>When {@code B < P}, subtask {@code i} caches bucket {@code i % B}. A second hash
   *       of the full record key selects one of the bucket's replicas.</li>
   * </ul>
   *
   * <pre>{@code
   * B = 2, P = 5, h = MathUtils.murmurHash(recordKey.hashCode())
   *
   *                            Left input row
   *                                   |
   *                           Hudi bucket hash
   *                   +---------------+---------------+
   *                   v                               v
   *            Bucket 0 (h % 3)                Bucket 1 (h % 2)
   *       +-----------+-----------+             +-----+-----+
   *       v           v           v             v           v
   *   Subtask 0   Subtask 2   Subtask 4     Subtask 1   Subtask 3
   * }</pre>
   */
  @Override
  public int partition(RowData joinKeys, int parallelism) {
    if (parallelism == 1) {
      return 0;
    }
    String key = bucketKeyProjection.project(joinKeys);
    if (key == null) {
      // These probes cannot match, so spread them across all subtasks to avoid skew.
      return MathUtils.murmurHash(bucketKeyProjection.hashNonNullFields(joinKeys)) % parallelism;
    }
    int bucket = BucketIdentifier.getBucketId(key, hashFields, numBuckets);
    if (numBuckets >= parallelism) {
      return bucket % parallelism;
    }
    // Each task owns one bucket. Choose one of its replicas by value, independently of RowKind.
    int replicas = MathUtils.divideRoundUp(parallelism - bucket, numBuckets);
    return bucket + (MathUtils.murmurHash(key.hashCode()) % replicas) * numBuckets;
  }

  /**
   * Filters the dimension table's file slices when this lookup subtask loads or refreshes its cache.
   *
   * <p>The subtask uses the same bucket assignment as {@link #partition} across all table partitions.
   * Filtering whole slices lets the reader skip both base files and logs for unassigned buckets.
   * If any file ID lacks a valid bucket prefix, all slices are returned to avoid missing matches.
   */
  public List<FileSlice> select(List<FileSlice> slices, TaskInfo task) {
    int parallelism = task.getNumberOfParallelSubtasks();
    int subtask = task.getIndexOfThisSubtask();
    if (parallelism == 1) {
      return slices;
    }
    // With more tasks than buckets, tasks sharing a remainder cache the same bucket.
    int groups = Math.min(numBuckets, parallelism);
    int group = subtask % groups;
    List<FileSlice> selected = new ArrayList<>();
    for (FileSlice slice : slices) {
      String fileId = slice.getFileId();
      int bucket;
      try {
        bucket = BucketIdentifier.bucketIdFromFileId(fileId);
      } catch (NumberFormatException | IndexOutOfBoundsException e) {
        // A file group without a bucket prefix invalidates pruning for this snapshot.
        return slices;
      }
      if (bucket < 0 || bucket >= numBuckets) {
        return slices;
      }
      if (bucket % groups == group) {
        selected.add(slice);
      }
    }
    return selected;
  }
}
