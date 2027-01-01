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
import org.apache.hudi.common.model.HoodieAvroIndexedRecord;
import org.apache.hudi.common.model.HoodieKey;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.ValidationUtils;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.hadoop.fs.HadoopFSUtils;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.storage.StorageLevel;

import java.io.IOException;
import java.io.UncheckedIOException;

import static org.apache.hudi.config.HoodieErrorTableConfig.ERROR_TABLE_BASE_PATH;
import static org.apache.hudi.config.HoodieErrorTableConfig.ERROR_TARGET_TABLE;

/**
 * Error-table writer backed by a real {@link SparkRDDWriteClient} over a real Hudi table, created
 * at {@code hoodie.errortable.base.path} if absent. Unlike the stub writers elsewhere in the tree,
 * its {@link #commit} releases the write statuses it is given (and the upstream error events),
 * which is what makes a later read of that RDD re-run the write. Each error event becomes one row
 * keyed by its payload's string form and partitioned by its {@link ErrorEvent.ErrorReason}.
 */
public class RddBackedErrorTableWriter extends BaseErrorTableWriter<ErrorEvent<?>> implements AutoCloseable {

  private static final String RECORD_KEY_FIELD = "error_key";
  private static final String PARTITION_FIELD = "reason";
  private static final String SCHEMA_STR = "{\"type\":\"record\",\"name\":\"error_record\",\"fields\":["
      + "{\"name\":\"" + RECORD_KEY_FIELD + "\",\"type\":\"string\"},"
      + "{\"name\":\"" + PARTITION_FIELD + "\",\"type\":\"string\"}]}";

  // Raw: a parameterized client would reject the raw-element JavaRDD<HoodieRecord>.
  private final transient SparkRDDWriteClient writeClient;
  private transient JavaRDD<HoodieRecord> errorEventsRdd;
  private Option<String> errorTableInstantTime = Option.empty();

  public RddBackedErrorTableWriter(HoodieStreamer.Config cfg,
                                   SparkSession sparkSession,
                                   TypedProperties props,
                                   HoodieSparkEngineContext context,
                                   FileSystem fs) {
    super(cfg, sparkSession, props, context, fs);
    String basePath = props.getString(ERROR_TABLE_BASE_PATH.key());
    String tableName = props.getString(ERROR_TARGET_TABLE.key());
    initTableIfAbsent(context.getJavaSparkContext().hadoopConfiguration(), basePath, tableName);
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath(basePath)
        .withSchema(SCHEMA_STR)
        .withParallelism(2, 2)
        .withBulkInsertParallelism(2)
        .withFinalizeWriteParallelism(2)
        .withDeleteParallelism(2)
        // Releasing resources on commit is the default, pinned because it is what drops the
        // write-status cache and makes the recompute observable. The metadata table is off so the
        // snapshot read lists the table directly: served from the metadata table it would only see
        // the committed files, hiding a recompute's files as orphans.
        .withReleaseResourceEnabled(true)
        .withMetadataConfig(HoodieMetadataConfig.newBuilder().enable(false).build())
        // StreamSync never closes its error-table writer, so keep this client from starting a server.
        .withEmbeddedTimelineServerEnabled(false)
        .forTable(tableName)
        .build();
    this.writeClient = new SparkRDDWriteClient(context, writeConfig);
  }

  @Override
  public void addErrorEvents(JavaRDD<ErrorEvent<?>> errorEvent) {
    JavaRDD<HoodieRecord> records = errorEvent.map(RddBackedErrorTableWriter::toHoodieRecord);
    errorEventsRdd = errorEventsRdd == null ? records : errorEventsRdd.union(records);
  }

  @Override
  public Option<JavaRDD<HoodieAvroIndexedRecord>> getErrorEvents(String baseTableInstantTime, Option<String> committedInstantTime) {
    throw new UnsupportedOperationException("getErrorEvents is not needed by the unified write path");
  }

  @Override
  public boolean upsertAndCommit(String baseTableInstantTime, Option<String> committedInstantTime) {
    return commit(upsert(baseTableInstantTime, committedInstantTime));
  }

  @Override
  public JavaRDD<WriteStatus> upsert(String baseTableInstantTime, Option<String> committedInstantTime) {
    ValidationUtils.checkArgument(errorEventsRdd != null,
        "addErrorEvents must be called before upsert");
    if (errorEventsRdd.getStorageLevel().equals(StorageLevel.NONE())) {
      errorEventsRdd.persist(StorageLevel.MEMORY_AND_DISK_SER());
    }
    errorTableInstantTime = Option.of(writeClient.startCommit());
    return writeClient.bulkInsert(errorEventsRdd, errorTableInstantTime.get());
  }

  @Override
  public boolean commit(JavaRDD<WriteStatus> writeStatuses) {
    ValidationUtils.checkArgument(writeStatuses != null, "writeStatuses cannot be null");
    ValidationUtils.checkArgument(errorTableInstantTime.isPresent(),
        "Error table instant time is empty, which should be set in upsert method.");
    try {
      return writeClient.commit(errorTableInstantTime.get(), writeStatuses);
    } finally {
      if (errorEventsRdd != null && !errorEventsRdd.getStorageLevel().equals(StorageLevel.NONE())) {
        errorEventsRdd.unpersist();
      }
      errorEventsRdd = null;
    }
  }

  @Override
  public void close() {
    writeClient.close();
  }

  private static HoodieRecord toHoodieRecord(ErrorEvent<?> errorEvent) {
    String key = String.valueOf(errorEvent.getPayload());
    String partition = errorEvent.getReason().name();
    GenericRecord record = new GenericData.Record(new Schema.Parser().parse(SCHEMA_STR));
    record.put(RECORD_KEY_FIELD, key);
    record.put(PARTITION_FIELD, partition);
    return new HoodieAvroIndexedRecord(new HoodieKey(key, partition), record);
  }

  private static void initTableIfAbsent(Configuration hadoopConf, String basePath, String tableName) {
    try {
      if (HadoopFSUtils.getFs(basePath, hadoopConf).exists(new Path(basePath, HoodieTableMetaClient.METAFOLDER_NAME))) {
        return;
      }
      HoodieTableMetaClient.newTableBuilder()
          .setTableType(HoodieTableType.COPY_ON_WRITE)
          .setTableName(tableName)
          .setRecordKeyFields(RECORD_KEY_FIELD)
          .setPartitionFields(PARTITION_FIELD)
          .initTable(HadoopFSUtils.getStorageConf(hadoopConf), basePath);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /**
   * Hands back write statuses that are not persisted, as a writer with no cache of its own would.
   * Counting before the commit then runs the write twice; the commit's marker reconciliation
   * deletes the first run's files, so the table still holds each record once.
   */
  public static class Unpersisted extends RddBackedErrorTableWriter {

    public Unpersisted(HoodieStreamer.Config cfg,
                       SparkSession sparkSession,
                       TypedProperties props,
                       HoodieSparkEngineContext context,
                       FileSystem fs) {
      super(cfg, sparkSession, props, context, fs);
    }

    @Override
    public JavaRDD<WriteStatus> upsert(String baseTableInstantTime, Option<String> committedInstantTime) {
      return super.upsert(baseTableInstantTime, committedInstantTime).unpersist();
    }
  }
}
