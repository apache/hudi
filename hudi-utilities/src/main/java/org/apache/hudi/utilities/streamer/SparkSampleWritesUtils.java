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

package org.apache.hudi.utilities.streamer;

import org.apache.hudi.client.SparkRDDWriteClient;
import org.apache.hudi.client.WriteStatus;
import org.apache.hudi.client.common.HoodieSparkEngineContext;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.HoodieKey;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.util.ObjectSizeCalculator;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.VisibleForTesting;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.hadoop.fs.HadoopFSUtils;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StoragePath;

import lombok.extern.slf4j.Slf4j;
import org.apache.hadoop.fs.FileSystem;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.apache.hudi.common.table.HoodieTableMetaClient.SAMPLE_WRITES_FOLDER_PATH;
import static org.apache.hudi.common.util.ValidationUtils.checkState;
import static org.apache.hudi.config.HoodieCompactionConfig.COPY_ON_WRITE_RECORD_SIZE_ESTIMATE;
import static org.apache.hudi.utilities.config.HoodieStreamerConfig.SAMPLE_WRITES_ENABLED;
import static org.apache.hudi.utilities.config.HoodieStreamerConfig.SAMPLE_WRITES_MAX_BYTES;
import static org.apache.hudi.utilities.config.HoodieStreamerConfig.SAMPLE_WRITES_SIZE;

/**
 * The utilities class is dedicated to estimating average record size by writing sample incoming records
 * to `.hoodie/.aux/.sample_writes/<instant time>/<epoch millis>` and reading the commit metadata.
 * <p>
 * TODO handle sample_writes sub-path clean-up w.r.t. rollback and insert overwrite. (HUDI-6044)
 */
@Slf4j
public class SparkSampleWritesUtils {

  public static Option<HoodieWriteConfig> getWriteConfigWithRecordSizeEstimate(JavaSparkContext jsc, Option<JavaRDD<HoodieRecord>> recordsOpt, HoodieWriteConfig writeConfig) {
    if (!writeConfig.getBoolean(SAMPLE_WRITES_ENABLED)) {
      log.debug("Skip overwriting record size estimate as it's disabled.");
      return Option.empty();
    }
    HoodieTableMetaClient metaClient = getMetaClient(jsc, writeConfig.getBasePath());
    if (metaClient.isTimelineNonEmpty()) {
      log.info("Skip overwriting record size estimate due to timeline is non-empty.");
      return Option.empty();
    }
    try {
      Pair<Boolean, String> result = doSampleWrites(jsc, recordsOpt, writeConfig);
      if (result.getLeft()) {
        long avgSize = getAvgSizeFromSampleWrites(jsc, result.getRight());
        log.info("Overwriting record size estimate to {}", avgSize);
        TypedProperties props = writeConfig.getProps();
        props.put(COPY_ON_WRITE_RECORD_SIZE_ESTIMATE.key(), String.valueOf(avgSize));
        return Option.of(HoodieWriteConfig.newBuilder().withProperties(props).build());
      }
    } catch (IOException e) {
      log.error("Not overwriting record size estimate for table {} due to error when doing sample writes.", writeConfig.getTableName(), e);
    }
    return Option.empty();
  }

  private static Pair<Boolean, String> doSampleWrites(JavaSparkContext jsc, Option<JavaRDD<HoodieRecord>> recordsOpt, HoodieWriteConfig writeConfig)
      throws IOException {
    String uniqueId = UUID.randomUUID().toString();
    final String sampleWritesBasePath = getSampleWritesBasePath(jsc, writeConfig, uniqueId);
    // Propagate the user's configured write table version to the sample-writes shadow table so its
    // on-disk layout matches the version the inherited write config (and the SparkRDDWriteClient
    // below) operates with.
    HoodieTableMetaClient.newTableBuilder()
        .setTableType(HoodieTableType.COPY_ON_WRITE)
        .setTableName(String.format("%s_samples_%s", writeConfig.getTableName(), uniqueId))
        .setTableVersion(writeConfig.getWriteVersion())
        .setCDCEnabled(false)
        .initTable(HadoopFSUtils.getStorageConfWithCopy(jsc.hadoopConfiguration()), sampleWritesBasePath);
    TypedProperties props = writeConfig.getProps();
    props.put(SAMPLE_WRITES_ENABLED.key(), "false");
    final HoodieWriteConfig sampleWriteConfig = HoodieWriteConfig.newBuilder()
        .withProps(props)
        .withTableServicesEnabled(false)
        .withMetadataConfig(HoodieMetadataConfig.newBuilder().enable(false).build())
        .withSchemaEvolutionEnable(false)
        .withBulkInsertParallelism(1)
        .withPath(sampleWritesBasePath)
        .withWriteTableVersion(writeConfig.getWriteVersion().versionCode())
        .build();
    Pair<Boolean, String> emptyRes = Pair.of(false, null);
    try (SparkRDDWriteClient sampleWriteClient = new SparkRDDWriteClient(new HoodieSparkEngineContext(jsc), sampleWriteConfig, Option.empty())) {
      return recordsOpt.map(records -> {
        // Empty partition path so all sampled records write to a single non-partitioned file,
        // instead of fanning out into one tiny file per source partition and skewing the estimate.
        List<HoodieRecord> samples = takeSamples(records, writeConfig).stream()
            .map(r -> r.newInstance(new HoodieKey(r.getRecordKey(), "")))
            .collect(Collectors.toList());
        if (samples.isEmpty()) {
          return emptyRes;
        }
        String instantTime = sampleWriteClient.startCommit();
        JavaRDD<WriteStatus> writeStatusRDD = sampleWriteClient.bulkInsert(jsc.parallelize(samples, 1), instantTime);
        if (writeStatusRDD.filter(WriteStatus::hasErrors).count() > 0) {
          log.error("sample writes for table {} failed with errors.", writeConfig.getTableName());
          if (log.isTraceEnabled()) {
            log.trace("Printing out the top 100 errors");
            writeStatusRDD.filter(WriteStatus::hasErrors).take(100).forEach(ws -> {
              log.trace("Global error :", ws.getGlobalError());
              ws.getErrors().forEach((key, throwable) ->
                  log.trace("Error for key: {}", key, throwable));
            });
          }
          return emptyRes;
        } else {
          sampleWriteClient.commit(instantTime, writeStatusRDD);
          return Pair.of(true, sampleWritesBasePath);
        }
      }).orElse(emptyRes);
    }
  }

  /**
   * Collects the records used for record size estimation in a single task. Capped at {@code SAMPLE_WRITES_SIZE} records
   * and, when {@code SAMPLE_WRITES_MAX_BYTES} is positive, also at that many bytes of in-memory size, whichever is
   * reached first.
   */
  @VisibleForTesting
  public static List<HoodieRecord> takeSamples(JavaRDD<HoodieRecord> records, HoodieWriteConfig writeConfig) {
    int maxRecords = writeConfig.getIntOrDefault(SAMPLE_WRITES_SIZE);
    long maxBytes = writeConfig.getLongOrDefault(SAMPLE_WRITES_MAX_BYTES);
    if (maxBytes <= 0) {
      return records.coalesce(1).take(maxRecords);
    }
    List<HoodieRecord> samples = records.coalesce(1)
        .mapPartitions(partition -> takeWithinLimits(partition, maxRecords, maxBytes))
        .collect();
    log.info("Sampled {} records for record size estimation of table {} (limits: {} records, {} bytes)",
        samples.size(), writeConfig.getTableName(), maxRecords, maxBytes);
    return samples;
  }

  @VisibleForTesting
  public static Iterator<HoodieRecord> takeWithinLimits(Iterator<HoodieRecord> records, int maxRecords, long maxBytes) {
    List<HoodieRecord> samples = new ArrayList<>();
    long sampledBytes = 0;
    long sharedBytes = 0;
    // Limits are checked before each pull, so the task stops reading upstream once either is reached
    // and holds at most maxBytes plus one record.
    while (records.hasNext() && samples.size() < maxRecords && sampledBytes < maxBytes) {
      HoodieRecord record = records.next();
      long recordBytes = ObjectSizeCalculator.getObjectSize(record);
      if (samples.size() == 1) {
        // Records usually point to one shared schema, which measuring each record alone counts every time.
        // Whatever the first two records share is already in the first record's size, so later records exclude it.
        sharedBytes = Math.max(0, sampledBytes + recordBytes - ObjectSizeCalculator.getCombinedObjectSize(samples.get(0), record));
      }
      sampledBytes += Math.max(0, recordBytes - sharedBytes);
      samples.add(record);
    }
    return samples.iterator();
  }

  private static String getSampleWritesBasePath(JavaSparkContext jsc, HoodieWriteConfig writeConfig, String uniqueId) throws IOException {
    StoragePath basePath = new StoragePath(writeConfig.getBasePath(), SAMPLE_WRITES_FOLDER_PATH + StoragePath.SEPARATOR + uniqueId);
    HoodieStorage storage = getMetaClient(jsc, writeConfig.getBasePath()).getStorage();
    if (storage.exists(basePath)) {
      storage.deleteDirectory(basePath);
    }
    return basePath.toString();
  }

  private static long getAvgSizeFromSampleWrites(JavaSparkContext jsc, String sampleWritesBasePath) throws IOException {
    HoodieTableMetaClient metaClient = getMetaClient(jsc, sampleWritesBasePath);
    Option<HoodieInstant> lastInstantOpt = metaClient.getCommitTimeline().filterCompletedInstants().lastInstant();
    checkState(lastInstantOpt.isPresent(), "The only completed instant should be present in sample_writes table.");
    HoodieInstant instant = lastInstantOpt.get();
    HoodieCommitMetadata commitMetadata =
        metaClient.getCommitTimeline().readCommitMetadata(instant);
    long totalBytesWritten = commitMetadata.fetchTotalBytesWritten();
    long totalRecordsWritten = commitMetadata.fetchTotalRecordsWritten();
    return (long) Math.ceil((1.0 * totalBytesWritten) / totalRecordsWritten);
  }

  private static HoodieTableMetaClient getMetaClient(JavaSparkContext jsc, String basePath) {
    FileSystem fs = HadoopFSUtils.getFs(basePath, jsc.hadoopConfiguration());
    return HoodieTableMetaClient.builder()
        .setConf(HadoopFSUtils.getStorageConfWithCopy(fs.getConf())).setBasePath(basePath).build();
  }
}
