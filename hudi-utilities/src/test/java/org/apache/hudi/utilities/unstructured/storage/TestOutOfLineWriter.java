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
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StorageConfiguration;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.hadoop.HoodieHadoopStorage;
import org.apache.hudi.utilities.sources.unstructured.UnstructuredSourceConfig;
import org.apache.hudi.utilities.testutils.HandleCountingFileSystem;

import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The paths {@link OutOfLineWriter} names and accepts, the configurations it refuses, and its {@link OutOfLineWriter#write}, which
 * closes the target stream on every path and removes the file of a write that failed.
 */
class TestOutOfLineWriter {

  private static final byte[] CONTENT = {1, 2, 3, 4, 5, 6, 7, 8};

  @TempDir
  Path tempDir;

  private Path table;
  private OutOfLineWriter writer;

  @BeforeEach
  void createWriter() throws IOException {
    HandleCountingFileSystem.reset();
    table = tempDir.resolve("table");
    Files.createDirectories(table);
    String base = HandleCountingFileSystem.url(table);
    HoodieStorage storage = new HoodieHadoopStorage(new StoragePath(base),
        HadoopFSUtils.getStorageConf(HandleCountingFileSystem.install(new Configuration())));
    writer = new OutOfLineWriter(storage, base, "101", Option.empty());
  }

  @AfterEach
  void resetRegistry() {
    HandleCountingFileSystem.reset();
  }

  @Test
  void mainPathClosesTheTarget() throws IOException {
    String relative = writer.write("pdf", out -> out.write(CONTENT));
    assertEquals(Collections.emptyList(), HandleCountingFileSystem.unclosed(), "target streams left open by the main path");
    assertEquals(Collections.singletonList(relative), blobFiles());
    assertArrayEquals(CONTENT, Files.readAllBytes(table.resolve(relative)));
  }

  @Test
  void failedStreamClosesAndRemovesTheTarget() throws IOException {
    assertThrows(IOException.class, () -> writer.write("pdf", out -> {
      out.write(CONTENT);
      throw new IOException("injected stream failure");
    }));
    assertThrows(IllegalStateException.class, () -> writer.write("pdf", out -> {
      out.write(CONTENT);
      throw new IllegalStateException("injected unchecked stream failure");
    }));
    assertEquals(Collections.emptyList(), HandleCountingFileSystem.unclosed(), "target streams left open by a failed stream");
    assertEquals(Collections.emptyList(), blobFiles(), "files left by a failed stream");
  }

  @Test
  void failedCloseRemovesTheTarget() throws IOException {
    HandleCountingFileSystem.inject(table, HandleCountingFileSystem.Fault.CLOSE_WRITE, 1);
    assertThrows(IOException.class, () -> writer.write("pdf", out -> out.write(CONTENT)));
    assertEquals(Collections.emptyList(), HandleCountingFileSystem.unclosed(), "target streams left open by a failed close");
    assertEquals(Collections.emptyList(), blobFiles(), "files left by a failed close");
  }

  @Test
  void errorFromTheStreamClosesTheTarget() {
    assertThrows(NoClassDefFoundError.class, () -> writer.write("pdf", out -> {
      out.write(CONTENT);
      throw new NoClassDefFoundError("injected: a codec class missing on the executor");
    }));
    assertEquals(Collections.emptyList(), HandleCountingFileSystem.unclosed(), "target streams left open by an Error of the stream");
  }

  @Test
  void errorFromTheStreamRemovesThePartialFile() throws IOException {
    assertThrows(NoClassDefFoundError.class, () -> writer.write("pdf", out -> {
      out.write(CONTENT);
      throw new NoClassDefFoundError("injected: a codec class missing on the executor");
    }));
    assertEquals(Collections.emptyList(), blobFiles(), "partial out-of-line file left under .hoodie/.blob by a write whose stream "
        + "threw an Error (only IOException and RuntimeException remove it)");
  }

  @Test
  void theWriterNamesItsFilesUnderTheBlobFolder() {
    OutOfLineWriter writer = new OutOfLineWriter(null, "/table", "001", Option.empty());
    String unpartitioned = writer.newPath("");
    String partitioned = writer.newPath("2016/03/15");
    assertTrue(unpartitioned.matches("\\.hoodie/\\.blob/[^/]+_001\\.bin"), unpartitioned);
    assertTrue(partitioned.matches("\\.hoodie/\\.blob/2016/03/15/[^/]+_001\\.bin"), partitioned);
  }

  /** A path of another instant would put that instant's file into the rollback plan of this one. */
  @Test
  void pathOfAnotherInstantIsRefused() {
    String committed = new OutOfLineWriter(null, "/table", "001", Option.empty()).newPath("p");
    IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
        () -> new OutOfLineWriter(null, "/table", "002", Option.empty()).writeAt(committed, out -> out.write(1)));
    assertTrue(refused.getMessage().contains(committed), refused.getMessage());
  }

  /** Only a path this writer could have named is written: a marker of any other could make a rollback delete a committed file. */
  @Test
  void pathTheWriterDoesNotNameIsRefused() {
    String committed = new OutOfLineWriter(null, "/table", "001", Option.empty()).newPath("p");
    OutOfLineWriter writer = new OutOfLineWriter(null, "/table", "002", Option.empty());
    for (String path : new String[] {committed + ".marker_002.bin", "p/data_002.bin", ".hoodie/.blobs/data_002.bin",
        ".hoodie/.blob/../p/data_002.bin", ".hoodie/.blob/a\nb_002.bin"}) {
      IllegalArgumentException refused = assertThrows(IllegalArgumentException.class, () -> writer.writeAt(path, out -> out.write(1)), path);
      assertTrue(refused.getMessage().contains(path), refused.getMessage());
    }
  }

  /** A marker file holds one path per line and is read up to the first marker extension, so a partition must not carry either. */
  @Test
  void partitionThatBreaksItsMarkerIsRefused() {
    assertDoesNotThrow(() -> OutOfLineWriter.validatePartition("2016/03/15"));
    assertDoesNotThrow(() -> OutOfLineWriter.validatePartition("batch-markers"));
    for (String partition : new String[] {"batch.marker1", "batch.markers", "2016/a.marker.CREATE/15", "x.marker", "a\nb", "2016/a\rb"}) {
      IllegalArgumentException refused =
          assertThrows(IllegalArgumentException.class, () -> OutOfLineWriter.validatePartition(partition), partition);
      assertTrue(refused.getMessage().contains(partition), refused.getMessage());
    }
  }

  /** A listing-based rollback does not delete out-of-line files, so marked writes need the marker-based one. */
  @Test
  void markedWritesRequireMarkerBasedRollback() {
    StorageConfiguration<?> storageConf = HadoopFSUtils.getStorageConf(new Configuration(false));
    String basePath = tempDir.resolve("preconditions").toUri().toString();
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
    props.setProperty(UnstructuredSourceConfig.BLOB_MARKERS_ENABLE.key(), Boolean.toString(blobMarkers));
    props.setProperty(HoodieWriteConfig.ROLLBACK_USING_MARKERS_ENABLE.key(), Boolean.toString(rollbackUsingMarkers));
    return props;
  }

  /** Every file under the table's blob folder, relative to the table. */
  private List<String> blobFiles() throws IOException {
    Path blobFolder = table.resolve(".hoodie").resolve(".blob");
    if (!Files.exists(blobFolder)) {
      return Collections.emptyList();
    }
    try (Stream<Path> files = Files.walk(blobFolder)) {
      return files.filter(Files::isRegularFile).map(file -> table.relativize(file).toString()).sorted().collect(Collectors.toList());
    }
  }
}
