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

import org.apache.hudi.common.function.SerializableSupplier;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.configuration.HadoopConfigurations;
import org.apache.hudi.util.StreamerUtil;

import lombok.extern.slf4j.Slf4j;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.table.functions.LookupFunction;
import org.apache.flink.table.runtime.typeutils.InternalSerializers;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.FlinkRuntimeException;

import java.io.Closeable;
import java.io.IOException;
import java.io.Serializable;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.stream.Collectors;

/**
 * Lookup function for Hoodie dimension table.
 *
 * <p>Note: reference Flink FileSystemLookupFunction to avoid additional connector jar dependencies.
 *
 * <p>The underlying cache can be heap-based ({@code lookup.join.cache.type=heap}, default) or
 * RocksDB-backed ({@code lookup.join.cache.type=rocksdb}). The RocksDB option stores all dimension
 * table rows off-heap on local disk, preventing OutOfMemoryError when the dimension table is large.
 */
@Slf4j
public class HoodieLookupFunction extends LookupFunction implements Serializable, Closeable {

  private static final long serialVersionUID = 1L;

  // the max number of retries before throwing exception, in case of failure to load the table
  // into cache
  private static final int MAX_RETRIES = 3;
  // interval between retries
  private static final Duration RETRY_INTERVAL = Duration.ofSeconds(10);

  private final SerializableSupplier<HoodieTableMetaClient> metaClientSupplier;
  private final HoodieLookupTableReader partitionReader;
  private final RowData.FieldGetter[] lookupFieldGetters;
  private final Duration reloadInterval;
  private final TypeSerializer<RowData> serializer;
  private final RowType rowType;
  private final int[] lookupKeys;

  // cache for lookup data
  private transient LookupCache cache;
  // timestamp when cache expires
  private transient long nextLoadTime;

  private transient HoodieTableMetaClient metaClient;
  private transient Option<HoodieInstant> currentCommit;
  private transient Option<String> currentCompletionTime;
  private final Configuration conf;
  protected FunctionContext functionContext;

  public HoodieLookupFunction(
      HoodieLookupTableReader partitionReader,
      RowType rowType,
      int[] lookupKeys,
      Duration reloadInterval,
      Configuration conf) {
    this(() -> StreamerUtil.metaClientForReader(conf, HadoopConfigurations.getHadoopConf(conf)),
        partitionReader, rowType, lookupKeys, reloadInterval, conf);
  }

  public HoodieLookupFunction(
      SerializableSupplier<HoodieTableMetaClient> metaClientSupplier,
      HoodieLookupTableReader partitionReader,
      RowType rowType,
      int[] lookupKeys,
      Duration reloadInterval,
      Configuration conf) {
    this.metaClientSupplier = metaClientSupplier;
    this.partitionReader = partitionReader;
    this.rowType = rowType;
    this.lookupKeys = lookupKeys;
    this.lookupFieldGetters = new RowData.FieldGetter[lookupKeys.length];
    for (int i = 0; i < lookupKeys.length; i++) {
      lookupFieldGetters[i] =
          RowData.createFieldGetter(rowType.getTypeAt(lookupKeys[i]), lookupKeys[i]);
    }
    this.reloadInterval = reloadInterval;
    this.serializer = InternalSerializers.create(rowType);
    this.conf = conf;
  }

  @Override
  public void open(FunctionContext context) throws Exception {
    functionContext = context;
    cache = createCache();
    nextLoadTime = -1L;
    currentCommit = Option.empty();
    currentCompletionTime = Option.empty();
  }

  @Override
  public Collection<RowData> lookup(RowData keyRow) {
    try {
      checkCacheReload();
      return cache.getRows(keyRow);
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  private void checkCacheReload() throws IOException {
    if (nextLoadTime > System.currentTimeMillis()) {
      return;
    }
    if (nextLoadTime > 0) {
      log.info(
          "Lookup join cache has expired after {} minute(s), reloading",
          reloadInterval.toMinutes());
    } else {
      log.info("Populating lookup join cache");
    }

    metaClient = Option.ofNullable(metaClient).orElseGet(metaClientSupplier::get);
    if (metaClient == null) {
      // A streaming table may not exist yet. Retry after the cache TTL.
      scheduleNextLoad();
      return;
    }

    // A table upgrade can change the timeline layout after planning or between cache reloads.
    metaClient.reloadTableConfig();
    HoodieTimeline completedCommits = metaClient.reloadActiveTimeline()
        .getCommitsTimeline().filterCompletedInstants();
    Option<HoodieInstant> latestCommit = completedCommits.lastInstant();
    if (latestCommit.isEmpty()) {
      scheduleNextLoad();
      log.info("No commit instant found currently.");
      return;
    }
    // An earlier requested instant can complete after the last requested instant was cached.
    Option<String> latestCompletionTime = completedCommits.getLatestCompletionTime();
    if (latestCommit.equals(currentCommit) && latestCompletionTime.equals(currentCompletionTime)) {
      scheduleNextLoad();
      log.info("Ignore loading data because the commit instant {} has not changed.", latestCommit.get());
      return;
    }

    int numRetry = 0;
    while (true) {
      cache.clear();
      try {
        long count = 0;
        boolean reuseRows = cache.supportsRowReuse();
        GenericRowData reuse = new GenericRowData(rowType.getFieldCount());
        GenericRowData reusableKey = reuseRows ? new GenericRowData(lookupFieldGetters.length) : null;
        try (HoodieLookupTableReader reader = partitionReader) {
          reader.open();
          RowData row;
          while ((row = reader.read(reuse)) != null) {
            count++;
            if (reuseRows) {
              cache.addRow(extractLookupKey(row, reusableKey), row);
            } else {
              RowData rowData = serializer.copy(row);
              cache.addRow(extractLookupKey(rowData), rowData);
            }
          }
        }
        cache.flush();
        currentCommit = latestCommit;
        currentCompletionTime = latestCompletionTime;
        scheduleNextLoad();
        log.info("Loaded {} row(s) into lookup join cache", count);
        return;
      } catch (Exception e) {
        if (numRetry >= MAX_RETRIES) {
          throw new FlinkRuntimeException(
              String.format(
                  "Failed to load table into cache after %d retries", numRetry),
              e);
        }
        numRetry++;
        long toSleep = numRetry * RETRY_INTERVAL.toMillis();
        log.info("Failed to load table into cache, will retry in {} seconds", toSleep / 1000, e);
        try {
          Thread.sleep(toSleep);
        } catch (InterruptedException ex) {
          log.error("Interrupted while waiting to retry failed cache load, aborting", ex);
          throw new FlinkRuntimeException(ex);
        }
      }
    }
  }

  private void scheduleNextLoad() {
    nextLoadTime = System.currentTimeMillis() + reloadInterval.toMillis();
  }

  private RowData extractLookupKey(RowData row) {
    return extractLookupKey(row, new GenericRowData(lookupFieldGetters.length));
  }

  private RowData extractLookupKey(RowData row, GenericRowData reuse) {
    for (int i = 0; i < lookupFieldGetters.length; i++) {
      reuse.setField(i, lookupFieldGetters[i].getFieldOrNull(row));
    }
    return reuse;
  }

  @Override
  public void close() {
    metaClient = null;
    if (cache != null) {
      try {
        cache.close();
      } catch (Exception e) {
        log.warn("Failed to close lookup cache", e);
      }
      cache = null;
    }
  }

  private LookupCache createCache() {
    String cacheType = conf.get(FlinkOptions.LOOKUP_JOIN_CACHE_TYPE);
    if ("rocksdb".equalsIgnoreCase(cacheType)) {
      String rocksDbPath = conf.get(FlinkOptions.LOOKUP_JOIN_ROCKSDB_PATH);
      log.info("Creating RocksDB lookup cache at {}", rocksDbPath);
      RowType keyRowType = buildKeyRowType();
      TypeSerializer<RowData> keySerializer = InternalSerializers.create(keyRowType);
      return new RocksDBLookupCache(keySerializer, serializer, rocksDbPath);
    }
    log.info("Creating heap lookup cache");
    return new HeapLookupCache();
  }

  private RowType buildKeyRowType() {
    List<RowType.RowField> keyFields = Arrays.stream(lookupKeys)
        .mapToObj(i -> rowType.getFields().get(i))
        .collect(Collectors.toList());
    return new RowType(keyFields);
  }

  @VisibleForTesting
  public Duration getReloadInterval() {
    return reloadInterval;
  }
}
