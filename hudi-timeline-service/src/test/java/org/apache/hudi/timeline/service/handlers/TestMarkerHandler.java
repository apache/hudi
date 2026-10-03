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

package org.apache.hudi.timeline.service.handlers;

import org.apache.hudi.common.metrics.Registry;
import org.apache.hudi.common.table.view.FileSystemViewManager;
import org.apache.hudi.common.testutils.HoodieCommonTestHarness;
import org.apache.hudi.common.util.HoodieStorageUtils;
import org.apache.hudi.hadoop.fs.RecordingLocalFileSystem;
import org.apache.hudi.hadoop.fs.RecordingLocalFileSystem.Call;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StorageConfiguration;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.hadoop.HadoopStorageConfiguration;
import org.apache.hudi.timeline.service.TimelineService;

import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

/**
 * Tests the file system calls of {@link MarkerHandler} on marker directories it holds no state for.
 */
class TestMarkerHandler extends HoodieCommonTestHarness {
  private static final String MISSING_DIR = "00000000000001";
  private static final String EXISTING_DIR = "00000000000002";

  private HoodieStorage storage;
  private MarkerHandler markerHandler;

  @BeforeEach
  void setUp() throws IOException {
    initPath();
    Configuration conf = new Configuration(false);
    RecordingLocalFileSystem.register(conf);
    StorageConfiguration<Configuration> storageConf = new HadoopStorageConfiguration(conf);
    storage = HoodieStorageUtils.getStorage(basePath, storageConf);
    storage.create(new StoragePath(markerDir(EXISTING_DIR), "MARKERS.type")).close();
    storage.create(new StoragePath(markerDir(EXISTING_DIR), "MARKERS0")).close();
    markerHandler = new MarkerHandler(storageConf, new TimelineService.Config(),
        mock(FileSystemViewManager.class), Registry.getRegistry("TestMarkerHandler"));
    RecordingLocalFileSystem.reset();
  }

  @AfterEach
  void tearDown() {
    markerHandler.stop();
    RecordingLocalFileSystem.reset();
  }

  @Test
  void testDoesMarkerDirExistOnUnknownDir() {
    assertFalse(markerHandler.doesMarkerDirExist(markerDir(MISSING_DIR)));
    assertEquals(Collections.singletonList("exists " + MISSING_DIR), callsOn(MISSING_DIR));

    assertTrue(markerHandler.doesMarkerDirExist(markerDir(EXISTING_DIR)));
    assertEquals(Collections.singletonList("exists " + EXISTING_DIR), callsOn(EXISTING_DIR));
  }

  @Test
  void testDeleteMarkersOnUnknownDir() throws IOException {
    // the delete of a missing directory returns false, and the storage then checks that it does not exist
    assertFalse(markerHandler.deleteMarkers(markerDir(MISSING_DIR)));
    assertEquals(Arrays.asList("delete " + MISSING_DIR, "exists " + MISSING_DIR), callsOn(MISSING_DIR));

    assertTrue(markerHandler.deleteMarkers(markerDir(EXISTING_DIR)));
    assertEquals(Collections.singletonList("delete " + EXISTING_DIR), callsOn(EXISTING_DIR));
    assertFalse(storage.exists(new StoragePath(markerDir(EXISTING_DIR))));
  }

  private String markerDir(String instantTime) {
    return basePath + "/.hoodie/.temp/" + instantTime;
  }

  /**
   * The file system calls on the marker directory of the instant and its files, as "operation relative-path".
   */
  private static List<String> callsOn(String instantTime) {
    return RecordingLocalFileSystem.getCalls(Call.pathContains("/.temp/" + instantTime)).stream()
        .map(call -> call.getOperation() + " " + call.getPath().substring(call.getPath().indexOf(instantTime)))
        .collect(Collectors.toList());
  }
}
