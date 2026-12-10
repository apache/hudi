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

package org.apache.hudi.utilities.util;

import org.apache.hudi.common.config.HoodieReaderConfig;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.engine.ReaderContextFactory;
import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaUtils;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.read.HoodieFileGroupReader;
import org.apache.hudi.common.table.read.HoodieRecordReader;
import org.apache.hudi.common.table.read.lsm.HoodieLsmFileGroupReader;
import org.apache.hudi.common.table.read.lsm.LsmReaderUtils;
import org.apache.hudi.common.util.VisibleForTesting;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.common.util.collection.CloseableMappingIterator;
import org.apache.hudi.common.util.collection.EmptyIterator;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.metadata.HoodieTableMetadataUtil;
import org.apache.hudi.storage.StorageConfiguration;

import java.io.IOException;
import java.util.Properties;

import static org.apache.hudi.common.config.HoodieMemoryConfig.SPILLABLE_MAP_BASE_PATH;

/**
 * Reads the record keys of one data-table file slice, merged, and emits one data
 * {@link RecordIndexRow} per live key. Runs on an executor over a slice the driver pinned.
 */
public final class RecordIndexDataSideReader {

  private RecordIndexDataSideReader() {
  }

  /**
   * Reads {@code slice} through the file group reader, so log deletes drop keys and log updates
   * yield a key once, also when the slice has a base file.
   *
   * @param partition           the data partition the slice lives in
   * @param latestCompletedAtPin the latest completed data instant at the pin; later log blocks are skipped
   * @param validatorProps       the validator's --props/--hoodie-conf, layered over the storage-conf defaults
   */
  public static ClosableIterator<RecordIndexRow> read(FileSlice slice, String partition, HoodieTableMetaClient dataMetaClient,
                                                      ReaderContextFactory<?> ctx, HoodieSchema tableSchema,
                                                      String latestCompletedAtPin, RecordIndexLayout layout,
                                                      Properties validatorProps) {
    if (!slice.getBaseFile().isPresent() && !slice.hasLogFiles()) {
      return new EmptyIterator<>();
    }
    String cmpPartition = layout.isPartitioned() ? partition : "";
    String fileId = slice.getFileId();
    ClosableIterator<String> keys = readKeys(slice, dataMetaClient, ctx, tableSchema, latestCompletedAtPin,
        fileGroupReaderProps(dataMetaClient.getStorageConf(), validatorProps));
    return new CloseableMappingIterator<>(keys, key -> RecordIndexRow.data(cmpPartition, key, partition, fileId));
  }

  private static <T> ClosableIterator<String> readKeys(FileSlice slice, HoodieTableMetaClient dataMetaClient,
                                                       ReaderContextFactory<T> ctx, HoodieSchema tableSchema,
                                                       String latestCompletedAtPin, TypedProperties props) {
    // The reader a merged snapshot query picks for this table (see HoodieMergeOnReadRDDV2).
    HoodieRecordReader<T> reader;
    if (LsmReaderUtils.shouldUseLsmReader(dataMetaClient.getTableConfig(), HoodieReaderConfig.REALTIME_PAYLOAD_COMBINE)) {
      reader = HoodieLsmFileGroupReader.<T>builder()
          .withReaderContext(ctx.getContext())
          .withHoodieTableMetaClient(dataMetaClient)
          .withBaseFileOption(slice.getBaseFile())
          .withLogFiles(slice.getLogFiles())
          .withPartitionPath(slice.getPartitionPath())
          .withDataSchema(tableSchema)
          .withRequestedSchema(HoodieSchemaUtils.getRecordKeySchema())
          .withLatestCommitTime(latestCompletedAtPin)
          .withProps(props)
          .build();
    } else {
      reader = HoodieFileGroupReader.<T>builder()
          .withReaderContext(ctx.getContext())
          .withHoodieTableMetaClient(dataMetaClient)
          .withBaseFileOption(slice.getBaseFile())
          .withLogFiles(slice.getLogFiles())
          .withPartitionPath(slice.getPartitionPath())
          .withDataSchema(tableSchema)
          .withRequestedSchema(HoodieSchemaUtils.getRecordKeySchema())
          .withLatestCommitTime(latestCompletedAtPin)
          .withProps(props)
          .build();
    }
    try {
      return reader.getClosableKeyIterator();
    } catch (IOException e) {
      closeAfterFailure(reader, e);
      throw new HoodieIOException("Failed to read record keys of file slice " + slice.getFileId()
          + " in partition " + slice.getPartitionPath(), e);
    } catch (RuntimeException e) {
      closeAfterFailure(reader, e);
      throw e;
    }
  }

  static void closeAfterFailure(AutoCloseable reader, Exception failure) {
    try {
      reader.close();
    } catch (Exception e) {
      failure.addSuppressed(e);
    }
  }

  /** The storage-conf memory and spill defaults the metadata reader uses, then the validator's props on top. */
  @VisibleForTesting
  static TypedProperties fileGroupReaderProps(StorageConfiguration<?> storageConf, Properties validatorProps) {
    TypedProperties props = HoodieTableMetadataUtil.getFileGroupReaderPropertiesFromStorageConf(storageConf);
    storageConf.getString(SPILLABLE_MAP_BASE_PATH.key()).ifPresent(dir -> props.setProperty(SPILLABLE_MAP_BASE_PATH.key(), dir));
    props.putAll(validatorProps);
    return props;
  }
}
