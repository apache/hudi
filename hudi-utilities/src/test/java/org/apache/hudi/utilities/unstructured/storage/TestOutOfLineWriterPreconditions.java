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

package org.apache.hudi.utilities.unstructured.storage;

import org.apache.hudi.common.table.marker.MarkerType;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.exception.HoodieValidationException;
import org.apache.hudi.hadoop.fs.HadoopFSUtils;
import org.apache.hudi.storage.StorageConfiguration;

import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TestOutOfLineWriterPreconditions {

  @TempDir
  Path temp;

  @Test
  void theWriterNamesItsFilesUnderTheBlobFolder() {
    OutOfLineWriter writer = new OutOfLineWriter(null, "/table", "001", Option.empty());
    String unpartitioned = writer.newPath("");
    String partitioned = writer.newPath("2016/03/15");
    assertTrue(ManagedBlobPaths.isManagedBlobPath(unpartitioned), unpartitioned);
    assertTrue(ManagedBlobPaths.isManagedBlobPath(partitioned), partitioned);
  }

  /** A rollback reads a marker's file path up to the first marker extension, so a partition must not carry one. */
  @Test
  void partitionWithAMarkerExtensionIsRefused() {
    assertDoesNotThrow(() -> OutOfLineWriter.validatePartition("2016/03/15"));
    assertDoesNotThrow(() -> OutOfLineWriter.validatePartition("batch-markers"));
    for (String partition : new String[] {"batch.marker1", "batch.markers", "2016/a.marker.CREATE/15", "x.marker"}) {
      IllegalArgumentException refused =
          assertThrows(IllegalArgumentException.class, () -> OutOfLineWriter.validatePartition(partition), partition);
      assertTrue(refused.getMessage().contains(partition), refused.getMessage());
    }
  }

  /** A listing-based rollback does not delete out-of-line files, so marked writes need the marker-based one. */
  @Test
  void markedWritesRequireMarkerBasedRollback() {
    StorageConfiguration<?> storageConf = HadoopFSUtils.getStorageConf(new Configuration(false));
    String basePath = temp.resolve("table").toUri().toString();
    assertDoesNotThrow(() -> OutOfLineWriter.checkTimelineServerMarkers(storageConf, basePath, props(true, true)));
    HoodieValidationException refused = assertThrows(HoodieValidationException.class,
        () -> OutOfLineWriter.checkTimelineServerMarkers(storageConf, basePath, props(true, false)));
    assertTrue(refused.getMessage().contains(HoodieWriteConfig.ROLLBACK_USING_MARKERS_ENABLE.key() + "=true"), refused.getMessage());
    assertDoesNotThrow(() -> OutOfLineWriter.checkTimelineServerMarkers(storageConf, basePath, props(false, false)),
        "without out-of-line markers the rollback mode is the job's own");
  }

  private static Properties props(boolean blobMarkers, boolean rollbackUsingMarkers) {
    Properties props = new Properties();
    props.setProperty(HoodieWriteConfig.TBL_NAME.key(), "preconditions");
    props.setProperty(HoodieWriteConfig.MARKERS_TYPE.key(), MarkerType.TIMELINE_SERVER_BASED.name());
    props.setProperty(HoodieWriteConfig.BLOB_MARKERS_ENABLE.key(), Boolean.toString(blobMarkers));
    props.setProperty(HoodieWriteConfig.ROLLBACK_USING_MARKERS_ENABLE.key(), Boolean.toString(rollbackUsingMarkers));
    return props;
  }
}
