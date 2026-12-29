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

import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.engine.EngineProperty;
import org.apache.hudi.common.engine.TaskContextSupplier;
import org.apache.hudi.common.fs.FSUtils;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.marker.MarkerType;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.exception.HoodieValidationException;
import org.apache.hudi.hadoop.fs.HadoopFSUtils;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StorageConfiguration;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.hadoop.HoodieHadoopStorage;
import org.apache.hudi.table.marker.TimelineServerBasedWriteMarkers;
import org.apache.hudi.utilities.sources.unstructured.UnstructuredSourceConfig;
import org.apache.hudi.utilities.sources.unstructured.UnstructuredSourceContract;
import org.apache.hudi.utilities.testutils.HandleCountingFileSystem;
import org.apache.hudi.utilities.unstructured.embedding.EmbeddingTableConfig;
import org.apache.hudi.utilities.unstructured.embedding.UnstructuredTableTestProperties;

import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

/**
 * The paths {@link OutOfLineWriter} names and accepts, the configurations it refuses, and its {@link OutOfLineWriter#write}, which
 * closes the target stream on every path and removes the file of a write that failed. Also its task write tokens, the marker settings of a job
 * and the driver-built, serializable factory.
 */
class TestOutOfLineWriter {

  private static final String INSTANT = "20261027120000000";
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

  @Test
  void singleCreateWritesFreshFiles() throws Exception {
    String base = tempDir.toUri().toString();
    HoodieStorage storage = spy(new HoodieHadoopStorage(new StoragePath(base), HadoopFSUtils.getStorageConf(new Configuration())));
    OutOfLineWriter writer = new OutOfLineWriter(storage, base, INSTANT, Option.empty(), new LocalTaskContextSupplier(2, 5, 9L));
    byte[] bytes = {1, 2, 3, 4};
    String first = writer.write("20261018120000000", out -> out.write(bytes));
    String second = writer.write("20261018120000000", out -> out.write(bytes));
    assertNotEquals(first, second);
    for (String relative : new String[] {first, second}) {
      assertTrue(relative.startsWith(".hoodie/.blob/20261018120000000/"), relative);
      String name = relative.substring(relative.lastIndexOf('/') + 1);
      assertTrue(name.matches("[0-9a-f-]{36}-0_2-5-9_" + INSTANT + "\\.bin"), name);
      assertEquals(INSTANT, FSUtils.getCommitTime(name));
      assertArrayEquals(bytes, Files.readAllBytes(tempDir.resolve(relative)));
      verify(storage).create(new StoragePath(base, relative), false);
    }
    verify(storage, never()).exists(any(StoragePath.class));
    verify(storage, never()).rename(any(), any());
  }

  @Test
  void managedWriterRefusesAnAbsoluteUriBeforeCreatingAFile() {
    String base = tempDir.resolve("table").toUri().toString();
    String absolute = tempDir.resolve("user-owned.bin").toUri().toString();
    HoodieStorage storage = new HoodieHadoopStorage(new StoragePath(base), HadoopFSUtils.getStorageConf(new Configuration()));
    OutOfLineWriter writer = new OutOfLineWriter(storage, base, INSTANT, Option.empty());
    IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
        () -> writer.writeAt(absolute, out -> out.write(1)));
    assertTrue(failure.getMessage().contains("managed=false"), failure.getMessage());
    assertTrue(failure.getMessage().contains(absolute), failure.getMessage());
    assertFalse(Files.exists(tempDir.resolve("user-owned.bin")));
    assertFalse(Files.exists(tempDir.resolve("table/.hoodie/.blob")));
  }

  @Test
  void failedStreamingRemovesPartial() throws Exception {
    String base = tempDir.toUri().toString();
    HoodieStorage storage = new HoodieHadoopStorage(new StoragePath(base), HadoopFSUtils.getStorageConf(new Configuration()));
    assertThrows(IOException.class, () -> new OutOfLineWriter(storage, base, INSTANT, Option.empty()).write("p", out -> {
      out.write(1);
      throw new IOException("source reset");
    }));
    try (Stream<Path> paths = Files.list(tempDir.resolve(".hoodie/.blob/p"))) {
      assertFalse(paths.anyMatch(path -> path.getFileName().toString().endsWith(".bin")));
    }
  }

  @Test
  void writeTokenComesFromTheWritingTaskAttempt() throws Exception {
    String base = tempDir.toUri().toString();
    HoodieStorage storage = new HoodieHadoopStorage(new StoragePath(base), HadoopFSUtils.getStorageConf(new Configuration()));
    String first = new OutOfLineWriter(storage, base, INSTANT, Option.empty(), new LocalTaskContextSupplier(3, 7, 41L))
        .write("p", out -> out.write(1));
    String retried = new OutOfLineWriter(storage, base, INSTANT, Option.empty(), new LocalTaskContextSupplier(3, 7, 42L))
        .write("p", out -> out.write(1));
    String firstName = first.substring(first.lastIndexOf('/') + 1);
    String retriedName = retried.substring(retried.lastIndexOf('/') + 1);
    assertEquals("3-7-41", FSUtils.getWriteTokenFromBaseFile(firstName));
    assertEquals("3-7-42", FSUtils.getWriteTokenFromBaseFile(retriedName));
    assertNotEquals(FSUtils.getFileId(firstName), FSUtils.getFileId(retriedName));
    assertEquals(INSTANT, FSUtils.getCommitTime(retriedName));
  }

  @Test
  void serializedFactoryNeedsNoTableInTask() throws Exception {
    String base = initTable();
    StorageConfiguration<?> conf = HadoopFSUtils.getStorageConf(new Configuration());
    Properties props = new Properties();
    props.setProperty(UnstructuredSourceConfig.BLOB_MARKERS_ENABLE.key(), "false");
    OutOfLineWriter.Factory factory = javaRoundTrip(OutOfLineWriter.forTable(conf, base, props));
    Files.delete(tempDir.resolve("table/.hoodie/hoodie.properties"));
    HoodieStorage storage = new HoodieHadoopStorage(new StoragePath(base), conf);
    String relative = factory.forInstant(storage, INSTANT).write("p", out -> out.write(7));
    assertArrayEquals(new byte[] {7}, Files.readAllBytes(tempDir.resolve("table").resolve(relative)));
    assertFalse(Files.exists(tempDir.resolve("table/.hoodie/.tempDir/" + INSTANT)));
  }

  @Test
  void invalidPartitionsAreRejectedBeforeCreate() {
    for (String partition : new String[] {"../p", "/p", "p//q", "p/./q", "p/"}) {
      assertThrows(IllegalArgumentException.class, () -> OutOfLineWriter.validatePartition(partition));
    }
  }

  /** {@code props} merged into the job of the embedding stream, the one writer of out-of-line files (its default preprocessors store video frames). */
  private static TypedProperties markers(TypedProperties props) {
    TypedProperties job = TypedProperties.copy(props);
    job.setProperty(UnstructuredSourceConfig.MODE.key(), "embedding");
    job.setProperty(EmbeddingTableConfig.MODE.key(), EmbeddingTableConfig.MODE_PREP_ONLY);
    job.setProperty(UnstructuredSourceConfig.CLOUD.key(), "s3");
    return new UnstructuredSourceContract(job).prepareJobProperties(job);
  }

  /**
   * Unset marker settings are set to timeline-server markers and marker rollback, the same values are accepted, a conflicting one
   * is refused by name; with out-of-line markers off, the job's own values are kept.
   */
  @Test
  void markerSettingsAreSetAndConflictsRejectedUnlessDisabled() {
    TypedProperties merged = markers(new TypedProperties());
    assertEquals("TIMELINE_SERVER_BASED", merged.getString(HoodieWriteConfig.MARKERS_TYPE.key()));
    assertEquals("true", merged.getString(HoodieWriteConfig.ROLLBACK_USING_MARKERS_ENABLE.key()));
    TypedProperties required = new TypedProperties();
    required.setProperty(HoodieWriteConfig.MARKERS_TYPE.key(), "timeline_server_based");
    required.setProperty(HoodieWriteConfig.ROLLBACK_USING_MARKERS_ENABLE.key(), "TRUE");
    markers(required);
    for (String key : new String[] {HoodieWriteConfig.MARKERS_TYPE.key(), HoodieWriteConfig.ROLLBACK_USING_MARKERS_ENABLE.key()}) {
      TypedProperties conflicting = new TypedProperties();
      String value = key.equals(HoodieWriteConfig.MARKERS_TYPE.key()) ? "DIRECT" : "false";
      conflicting.setProperty(key, value);
      IllegalArgumentException refused = assertThrows(IllegalArgumentException.class, () -> markers(conflicting));
      assertTrue(refused.getMessage().startsWith("UnstructuredDataSource (mode embedding) requires " + key + "="), refused.getMessage());
      conflicting.setProperty(UnstructuredSourceConfig.BLOB_MARKERS_ENABLE.key(), "false");
      assertEquals(value, markers(conflicting).getString(key), "disabled markers keep the job's writer settings");
    }
  }

  /**
   * With the embedded timeline server off, Spark's default marker type is DIRECT: an unset marker type is set to
   * TIMELINE_SERVER_BASED (a remote timeline server serves it), and disabled out-of-line markers set neither.
   */
  @Test
  void markerTypeIsSetWithTheEmbeddedTimelineServerOff() {
    TypedProperties unset = new TypedProperties();
    unset.setProperty(HoodieWriteConfig.EMBEDDED_TIMELINE_SERVER_ENABLE.key(), "false");
    assertEquals("TIMELINE_SERVER_BASED", markers(unset).getString(HoodieWriteConfig.MARKERS_TYPE.key()));

    TypedProperties disabled = TypedProperties.copy(unset);
    disabled.setProperty(UnstructuredSourceConfig.BLOB_MARKERS_ENABLE.key(), "false");
    assertFalse(markers(disabled).containsKey(HoodieWriteConfig.MARKERS_TYPE.key()));
  }

  @Test
  void existingVersionSixTargetIsRefusedWithAutoUpgradeOff() throws Exception {
    String base = tempDir.resolve("table").toUri().toString();
    StorageConfiguration<?> conf = HadoopFSUtils.getStorageConf(new Configuration());
    HoodieTableMetaClient.newTableBuilder().setAdditionalProperties(layoutProperties()).setTableName("blob_table").setTableType(HoodieTableType.COPY_ON_WRITE)
        .setTableVersion(6).initTable(conf, base);
    Properties props = new Properties();
    props.setProperty(HoodieWriteConfig.WRITE_TABLE_VERSION.key(), "9");
    props.setProperty(HoodieWriteConfig.AUTO_UPGRADE_VERSION.key(), "false");
    HoodieValidationException failure = assertThrows(HoodieValidationException.class,
        () -> OutOfLineWriter.forTable(conf, base, props));
    assertTrue(failure.getMessage().contains("9"), failure.getMessage());
    assertTrue(failure.getMessage().contains("6"), failure.getMessage());
    assertFalse(Files.exists(tempDir.resolve("table/.hoodie/.blob")), "refusal precedes any copy");
  }

  @Test
  void directMarkerFallbackIsRefusedOnTheDriver() throws Exception {
    String base = initTable();
    StorageConfiguration<?> conf = HadoopFSUtils.getStorageConf(new Configuration());
    Properties props = new Properties();
    props.setProperty(HoodieWriteConfig.EMBEDDED_TIMELINE_SERVER_ENABLE.key(), "false");
    HoodieValidationException failure = assertThrows(HoodieValidationException.class,
        () -> OutOfLineWriter.forTable(conf, base, props));
    assertTrue(failure.getMessage().contains(UnstructuredSourceConfig.BLOB_MARKERS_ENABLE.key() + "=false"), failure.getMessage());
    assertFalse(Files.exists(tempDir.resolve("table/.hoodie/.blob")), "refusal precedes any copy");

    props.setProperty(UnstructuredSourceConfig.BLOB_MARKERS_ENABLE.key(), "false");
    OutOfLineWriter.forTable(conf, base, props);
  }

  @Test
  void timelineServerMarkersAreAcceptedOnTheDriver() throws Exception {
    String base = initTable();
    StorageConfiguration<?> conf = HadoopFSUtils.getStorageConf(new Configuration());
    OutOfLineWriter.Factory factory = OutOfLineWriter.forTable(conf, base, new Properties());
    assertTrue(factory.markers(INSTANT).get() instanceof TimelineServerBasedWriteMarkers);
  }

  /** Java serialization, as Spark's closure serializer ships a task's captured values. */
  private static OutOfLineWriter.Factory javaRoundTrip(OutOfLineWriter.Factory factory) throws Exception {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
      out.writeObject(factory);
    }
    try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
      return (OutOfLineWriter.Factory) in.readObject();
    }
  }

  private String initTable() throws IOException {
    String base = tempDir.resolve("table").toUri().toString();
    HoodieTableMetaClient.newTableBuilder().setAdditionalProperties(UnstructuredTableTestProperties.layoutOne())
        .setTableName("blob_table").setTableType(HoodieTableType.COPY_ON_WRITE)
        .initTable(HadoopFSUtils.getStorageConf(new Configuration()), base);
    return base;
  }

  /** A task context with fixed ids, as a Spark task attempt supplies them. */
  private static final class LocalTaskContextSupplier extends TaskContextSupplier {
    private final int partitionId;
    private final int stageId;
    private final long attemptId;

    LocalTaskContextSupplier(int partitionId, int stageId, long attemptId) {
      this.partitionId = partitionId;
      this.stageId = stageId;
      this.attemptId = attemptId;
    }

    @Override
    public Supplier<Integer> getPartitionIdSupplier() {
      return () -> partitionId;
    }

    @Override
    public Supplier<Integer> getStageIdSupplier() {
      return () -> stageId;
    }

    @Override
    public Supplier<Long> getAttemptIdSupplier() {
      return () -> attemptId;
    }

    @Override
    public Option<String> getProperty(EngineProperty prop) {
      return Option.empty();
    }

    @Override
    public Supplier<Integer> getTaskAttemptNumberSupplier() {
      return () -> 0;
    }

    @Override
    public Supplier<Integer> getStageAttemptNumberSupplier() {
      return () -> 0;
    }
  }

  private static Properties layoutProperties() {
    Properties props = new Properties();
    props.setProperty("hoodie.table.unstructured.blob.layout.version", "1");
    return props;
  }
}
