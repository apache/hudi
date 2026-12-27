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

import org.apache.hudi.client.SparkTaskContextSupplier;
import org.apache.hudi.common.engine.HoodieLocalEngineContext;
import org.apache.hudi.common.engine.TaskContextSupplier;
import org.apache.hudi.common.fs.FSUtils;
import org.apache.hudi.common.model.IOType;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.HoodieTableVersion;
import org.apache.hudi.common.table.marker.MarkerType;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.StringUtils;
import org.apache.hudi.common.util.VisibleForTesting;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.exception.HoodieValidationException;
import org.apache.hudi.hadoop.fs.HadoopFSUtils;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StorageConfiguration;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.StorageSchemes;
import org.apache.hudi.table.HoodieSparkTable;
import org.apache.hudi.table.HoodieTable;
import org.apache.hudi.table.marker.TimelineServerBasedWriteMarkers;
import org.apache.hudi.table.marker.WriteMarkers;
import org.apache.hudi.table.marker.WriteMarkersFactory;
import org.apache.hudi.utilities.sources.unstructured.UnstructuredSourceConfig;
import org.apache.hudi.utilities.sources.unstructured.UnstructuredTableVersion;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.io.OutputStream;
import java.io.Serializable;
import java.util.Properties;

/**
 * Managed blob layout version 1 ({@code hoodie.table.unstructured.blob.layout.version=1}) writes under
 * {@code .hoodie/.blob/<partition>/}, omitting an empty partition. Scheme-less external paths resolve against the table base
 * path and denote Hudi-managed files ({@code managed=true}); a URI with a scheme is used as given and denotes a user-managed
 * reference ({@code managed=false}). Writers refuse the other ownership combinations. Any future cleaner must delete only
 * table-relative references contained under {@code .hoodie/.blob/}, never a path based on the managed flag alone.
 * Writes prepared payload files named in Hudi's base-file form, {@code <fileId>_<writeToken>_<instantTime>.bin}
 * ({@link FSUtils#makeBaseFileName}): a fresh file id per file, the write token of the writing Spark task (partition, stage,
 * attempt; outside a Spark task Hudi's default token {@code 0-0-0}, names staying unique by file id) and the write instant, all
 * independent of the table's data files. The name encodes no record identity. With
 * {@code hoodie.unstructured.blob.markers.enable=true} (the default) each write creates its instant's timeline-server CREATE
 * marker before a single non-overwriting create, and in-flight rollback deletes every marked file. With {@code false} no marker
 * is created: the files of a failed round are left under {@code .hoodie/.blob}, referenced by no row. Files the committed round
 * does not reference stay under {@code .hoodie/.blob} after the commit: those of successful task retries or recomputes, and a
 * failed write's file whose removal failed when the round still commits (a quarantined row); the commit's marker
 * reconciliation skips the blob folder, and reconciling those orphans is out of scope. Restoring a committed instant is
 * unsupported.
 */
@Slf4j
public final class OutOfLineWriter {

  /** The folder of the managed out-of-line files, relative to the table's base path. */
  private static final String BLOB_FOLDER = HoodieTableMetaClient.METAFOLDER_NAME + "/.blob";
  /** Suffix of every out-of-line file name. */
  private static final String FILE_EXTENSION = ".bin";

  private final String layoutVersion;
  private final HoodieStorage storage;
  private final String basePath;
  private final String instantTime;
  private final Option<WriteMarkers> markers;
  private final TaskContextSupplier taskContextSupplier;

  /**
   * Requires timeline-server markers when markers are given, including when the factory would otherwise fall back to direct
   * markers. With no markers (out-of-line markers disabled) no file is marked. File names carry {@code instantTime} and the
   * write token of the Spark task that writes them. For tests: it checks neither the table's version nor its layout pin, so
   * a job builds its writers through {@link #forTable}.
   */
  @VisibleForTesting
  public OutOfLineWriter(HoodieStorage storage, String basePath, String instantTime, Option<WriteMarkers> markers) {
    this(storage, basePath, instantTime, markers, new SparkTaskContextSupplier());
  }

  @VisibleForTesting
  OutOfLineWriter(HoodieStorage storage, String basePath, String instantTime, Option<WriteMarkers> markers,
                  TaskContextSupplier taskContextSupplier) {
    this(storage, basePath, instantTime, markers, taskContextSupplier, "1");
  }

  private OutOfLineWriter(HoodieStorage storage, String basePath, String instantTime, Option<WriteMarkers> markers,
                          TaskContextSupplier taskContextSupplier, String layoutVersion) {
    checkLayoutVersion(basePath, layoutVersion);
    this.layoutVersion = layoutVersion;
    if (markers.isPresent() && !(markers.get() instanceof TimelineServerBasedWriteMarkers)) {
      throw new HoodieException("Out-of-line writes require TIMELINE_SERVER_BASED markers; direct-marker fallback is refused");
    }
    this.storage = storage;
    this.basePath = basePath;
    this.instantTime = instantTime;
    this.markers = markers;
    this.taskContextSupplier = taskContextSupplier;
  }

  /**
   * Builds the write config and table once, on the driver, from the running write client's effective configuration,
   * including its timeline-server address. Refuses a target below table version 9 before writing, even when the job uses a
   * newer write version, and, with {@code hoodie.unstructured.blob.markers.enable=true}, a configuration whose markers would fall
   * back to direct markers in every task (an HDFS base path, or no embedded or remote timeline server). Tasks create their
   * writers from the returned factory.
   */
  public static Factory forTable(StorageConfiguration<?> storageConf, String basePath, Properties props) {
    HoodieWriteConfig config = HoodieWriteConfig.newBuilder().withProps(props).withPath(basePath).build();
    HoodieTable<?, ?, ?, ?> table = HoodieSparkTable.create(config, new HoodieLocalEngineContext(storageConf));
    HoodieTableVersion version = table.getMetaClient().getTableConfig().getTableVersion();
    if (version.lesserThan(HoodieTableVersion.NINE)) {
      throw new HoodieValidationException("Out-of-line writes require target table version 9 or above: " + basePath
          + " is version " + version.versionCode());
    }
    String layoutVersion = table.getMetaClient().getTableConfig().getString(UnstructuredTableVersion.BLOB_LAYOUT_VERSION);
    checkLayoutVersion(basePath, layoutVersion);
    Factory factory = new Factory(basePath, table, layoutVersion);
    factory.checkTimelineServerMarkers();
    return factory;
  }

  /**
   * Refuses direct-marker fallback and a rollback that does not use markers before an embedding round reads or balances its
   * source batch. No table or marker is created.
   *
   * @throws HoodieValidationException when out-of-line markers are enabled and the effective marker configuration falls back
   *     to direct markers (including an HDFS destination or no embedded or remote timeline server), or rollback does not use
   *     markers (a listing-based rollback does not delete out-of-line files)
   */
  public static void checkTimelineServerMarkers(StorageConfiguration<?> storageConf, String basePath, Properties props) {
    checkTimelineServerMarkers(storageConf, basePath, HoodieWriteConfig.newBuilder().withProps(props).withPath(basePath).build());
  }

  private static boolean blobMarkersEnabled(HoodieWriteConfig config) {
    return config.getBooleanOrDefault(UnstructuredSourceConfig.BLOB_MARKERS_ENABLE);
  }

  private static void checkTimelineServerMarkers(StorageConfiguration<?> storageConf, String basePath, HoodieWriteConfig config) {
    if (!blobMarkersEnabled(config)) {
      return;
    }
    MarkerType markerType = config.getMarkersType();
    if (markerType != MarkerType.TIMELINE_SERVER_BASED
        || (!config.isEmbeddedTimelineServerEnabled() && !config.isRemoteViewStorageType())
        || StorageSchemes.HDFS.getScheme().equals(HadoopFSUtils.getScheme(HadoopFSUtils.getFs(basePath, storageConf, true)))) {
      throw new HoodieValidationException("Out-of-line writes to " + basePath + " require TIMELINE_SERVER_BASED markers served by "
          + "a timeline server, but the write gets direct markers (" + HoodieWriteConfig.MARKERS_TYPE.key() + "=" + markerType
          + ", an HDFS base path, or no embedded or remote timeline server). Set "
          + UnstructuredSourceConfig.BLOB_MARKERS_ENABLE.key() + "=false to write out-of-line files without markers");
    }
    if (!config.shouldRollbackUsingMarkers()) {
      throw new HoodieValidationException("Out-of-line writes to " + basePath + " with markers require "
          + HoodieWriteConfig.ROLLBACK_USING_MARKERS_ENABLE.key() + "=true: a listing-based rollback does not delete out-of-line "
          + "files. Set " + UnstructuredSourceConfig.BLOB_MARKERS_ENABLE.key() + "=false to write out-of-line files without markers");
    }
  }

  /**
   * The driver-built table, serialized into tasks. A task creates its instant's markers from it, as write handles do
   * (HoodieWriteHandle); the markers themselves are not shipped, since their marker folder path does not serialize.
   */
  public static class Factory implements Serializable {
    private static final long serialVersionUID = 1L;

    private final String basePath;
    private final String layoutVersion;
    private final HoodieTable<?, ?, ?, ?> table;

    @VisibleForTesting
    Factory(String basePath, HoodieTable<?, ?, ?, ?> table) {
      this(basePath, table, "1");
    }

    private Factory(String basePath, HoodieTable<?, ?, ?, ?> table, String layoutVersion) {
      this.basePath = basePath;
      this.table = table;
      this.layoutVersion = layoutVersion;
    }

    /**
     * Refuses, on the driver, out-of-line markers that would not be timeline-server based: every task's writer would refuse
     * them ({@link OutOfLineWriter}).
     */
    private void checkTimelineServerMarkers() {
      OutOfLineWriter.checkTimelineServerMarkers(table.getContext().getStorageConf(), basePath, table.getConfig());
    }

    /** A writer for {@code instant}, with no table, metaClient or write config built in the task. */
    public OutOfLineWriter forInstant(HoodieStorage storage, String instant) {
      return new OutOfLineWriter(storage, basePath, instant, markers(instant), new SparkTaskContextSupplier(),
          layoutVersion);
    }

    /** The instant's timeline-server markers, or none when {@code hoodie.unstructured.blob.markers.enable} is false. */
    @VisibleForTesting
    Option<WriteMarkers> markers(String instant) {
      if (!blobMarkersEnabled(table.getConfig())) {
        return Option.empty();
      }
      MarkerType markerType = table.getConfig().getMarkersType();
      if (markerType != MarkerType.TIMELINE_SERVER_BASED) {
        throw new HoodieException("Out-of-line writes require TIMELINE_SERVER_BASED markers");
      }
      return Option.of(WriteMarkersFactory.get(markerType, table, instant));
    }
  }

  /** A bounded streaming operation; callers classify source and target failures using their existing contracts. */
  @FunctionalInterface
  public interface StreamingWrite {
    void write(OutputStream out) throws IOException;
  }

  /**
   * Generates a fresh relative path ({@code <fileId>_<writeToken>_<instantTime>.bin}: a new file id, the calling task's write
   * token), marks it when markers are enabled, then creates and streams it exactly once. A failed
   * stream or close removes the file best-effort; if removal fails, a rollback of the round deletes it through its marker (with
   * markers disabled it stays orphaned), and a round that still commits leaves it unreferenced. Returns only after the file is
   * closed.
   */
  public String write(String partition, StreamingWrite stream) throws IOException {
    String relative = newPath(partition);
    writeAt(relative, stream);
    return relative;
  }

  /**
   * A fresh relative path for a file of {@code partition}, as {@link #write} names one: a new file id and the CALLING task's
   * write token, so it is called on the task's own thread. Nothing is created.
   */
  public String newPath(String partition) {
    validatePartition(partition);
    if (!"1".equals(layoutVersion)) {
      throw new UnsupportedOperationException("Unknown blob layout version " + layoutVersion);
    }
    String directory = BLOB_FOLDER + (StringUtils.isNullOrEmpty(partition) ? "" : "/" + partition);
    String name = FSUtils.makeBaseFileName(instantTime, FSUtils.makeWriteToken(taskContextSupplier),
        FSUtils.createNewFileId(FSUtils.createNewFileIdPfx(), 0), FILE_EXTENSION);
    return directory + "/" + name;
  }

  /**
   * Marks {@code relative} (a {@link #newPath} of this writer) when markers are enabled, then creates and streams it exactly
   * once, as {@link #write} does; safe to call from any thread. Returns only after the file is closed.
   */
  public void writeAt(String relative, StreamingWrite stream) throws IOException {
    StorageReferenceRules.validateWriteOwnership(relative, true);
    if (!relative.startsWith(BLOB_FOLDER + "/")) {
      throw new IllegalArgumentException("Out-of-line file " + relative + " is not under " + BLOB_FOLDER);
    }
    validateSegments("file", relative);
    int slash = relative.lastIndexOf('/');
    String directory = relative.substring(0, slash);
    String name = relative.substring(slash + 1);
    if (!name.endsWith("_" + instantTime + FILE_EXTENSION)) {
      // its marker would make a rollback of this instant delete another instant's file
      throw new IllegalArgumentException("Out-of-line file " + relative + " is not of instant " + instantTime);
    }
    if (markers.isPresent() && !markers.get().create(directory, name, IOType.CREATE).isPresent()) {
      throw new HoodieIOException("Timeline server did not create the out-of-line marker for " + relative);
    }
    StoragePath target = new StoragePath(basePath, relative);
    boolean created = false;
    try (OutputStream out = storage.create(target, false)) {
      created = true;
      stream.write(out);
      // by design: on any failure, an Error included, the partial file is removed before the failure propagates
    } catch (Throwable failure) {
      // an Error too (a codec class missing on the executor): the partial file must not outlive the write that failed
      if (created) {
        try {
          storage.deleteFile(target);
        } catch (IOException | RuntimeException cleanup) {
          failure.addSuppressed(cleanup);
          log.warn("Could not remove failed out-of-line file {}: a rollback of the round deletes it through its marker "
              + "(with out-of-line markers disabled it stays orphaned); if the round commits, it stays unreferenced", target, cleanup);
        }
      }
      throw failure;
    }
  }

  /** Missing pins are refused too: a dev table made by an older build must be recreated. */
  private static void checkLayoutVersion(String basePath, String version) {
    if (!"1".equals(version)) {
      throw new HoodieValidationException("Out-of-line writes to " + basePath + " require "
          + UnstructuredTableVersion.BLOB_LAYOUT_VERSION.key() + "=1, stored " + version + "; create a new unstructured table");
    }
  }

  /** Keeps generated paths relative and contained; numeric partition segments carry no special meaning. */
  public static void validatePartition(String partition) {
    if (!StringUtils.isNullOrEmpty(partition)) {
      validateSegments("partition", partition);
    }
  }

  private static void validateSegments(String kind, String path) {
    for (String segment : path.split("/", -1)) {
      if (segment.isEmpty() || segment.equals(".") || segment.equals("..")) {
        throw new IllegalArgumentException("Out-of-line " + kind + " must have relative segments without empty, '.' or '..': " + path);
      }
      // markers are stored one per line
      if (segment.indexOf('\n') >= 0 || segment.indexOf('\r') >= 0) {
        throw new IllegalArgumentException("Out-of-line " + kind + " must not contain a line break: " + path);
      }
      // a rollback reads a marker's file path up to the first marker extension
      if (segment.contains(HoodieTableMetaClient.MARKER_EXTN)) {
        throw new IllegalArgumentException("Out-of-line " + kind + " must not contain '" + HoodieTableMetaClient.MARKER_EXTN + "': " + path);
      }
    }
  }
}
