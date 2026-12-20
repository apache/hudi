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

package org.apache.hudi.timeline.service;

import org.apache.hudi.common.config.HoodieCommonConfig;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.engine.HoodieLocalEngineContext;
import org.apache.hudi.common.table.view.FileSystemViewManager;
import org.apache.hudi.common.table.view.FileSystemViewStorageConfig;
import org.apache.hudi.common.table.view.FileSystemViewStorageType;
import org.apache.hudi.hadoop.fs.HadoopFSUtils;
import org.apache.hudi.storage.StorageConfiguration;
import org.apache.hudi.timeline.service.ui.UiHandler;

import com.beust.jcommander.JCommander;
import com.beust.jcommander.Parameter;
import io.javalin.Javalin;
import io.javalin.core.util.JavalinBindException;
import io.javalin.http.staticfiles.Location;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.http.client.utils.URIBuilder;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.util.thread.QueuedThreadPool;
import org.eclipse.jetty.util.thread.ScheduledExecutorScheduler;

import java.io.IOException;
import java.io.Serializable;
import java.net.HttpURLConnection;
import java.net.Proxy;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

/**
 * A standalone timeline service exposing File-System View interfaces to clients.
 */
@Slf4j
public class TimelineService {

  private static final int START_SERVICE_MAX_RETRIES = 16;
  private static final int DEFAULT_NUM_THREADS = 250;
  private static final int PROBE_TIMEOUT_MS = 5000;
  private static final String PROBE_TOKEN_HEADER = "X-Hudi-Timeline-Probe";

  @Getter
  private int serverPort;
  // Token of the pending probe, cleared when the probe reaches this service rather than another listener
  private final AtomicReference<String> pendingProbeToken = new AtomicReference<>();
  private final Config timelineServerConf;
  @Getter
  private final StorageConfiguration<?> storageConf;
  private transient Javalin app = null;
  private transient FileSystemViewManager fsViewsManager;
  private transient RequestHandler requestHandler;
  private transient UiHandler uiHandler;

  public TimelineService(StorageConfiguration<?> storageConf, Config timelineServerConf,
                         FileSystemViewManager globalFileSystemViewManager) {
    this.storageConf = storageConf;
    this.timelineServerConf = timelineServerConf;
    this.serverPort = timelineServerConf.serverPort;
    this.fsViewsManager = globalFileSystemViewManager;
  }

  /**
   * Config for {@code TimelineService} class.
   */
  @NoArgsConstructor
  @AllArgsConstructor
  @Builder
  public static class Config implements Serializable {

    @Builder.Default
    @Parameter(names = {"--server-port", "-p"}, description = " Server Port")
    public Integer serverPort = 26754;

    @Builder.Default
    @Parameter(names = {"--view-storage", "-st"}, description = "View Storage Type. Default - SPILLABLE_DISK")
    public FileSystemViewStorageType viewStorageType = FileSystemViewStorageType.SPILLABLE_DISK;

    @Builder.Default
    @Parameter(names = {"--max-view-mem-per-table", "-mv"},
        description = "Maximum view memory per table in MB to be used for storing file-groups."
            + " Overflow file-groups will be spilled to disk. Used for SPILLABLE_DISK storage type")
    public Integer maxViewMemPerTableInMB = 2048;

    @Builder.Default
    @Parameter(names = {"--mem-overhead-fraction-pending-compaction", "-cf"},
        description = "Memory Fraction of --max-view-mem-per-table to be allocated for managing pending compaction"
            + " storage. Overflow entries will be spilled to disk. Used for SPILLABLE_DISK storage type")
    public Double memFractionForCompactionPerTable = 0.001;

    @Builder.Default
    @Parameter(names = {"--base-store-path", "-sp"},
        description = "Directory where spilled view entries will be stored. Used for SPILLABLE_DISK storage type")
    public String baseStorePathForFileGroups = FileSystemViewStorageConfig.SPILLABLE_DIR.defaultValue();

    @Builder.Default
    @Parameter(names = {"--rocksdb-path", "-rp"}, description = "Root directory for RocksDB")
    public String rocksDBPath = FileSystemViewStorageConfig.ROCKSDB_BASE_PATH.defaultValue();

    @Builder.Default
    @Parameter(names = {"--threads", "-t"}, description = "Number of threads to use for serving requests. The default number is 250")
    public int numThreads = DEFAULT_NUM_THREADS;

    @Builder.Default
    @Parameter(names = {"--async"}, description = "Use asynchronous request processing")
    public boolean async = false;

    @Builder.Default
    @Parameter(names = {"--compress"}, description = "Compress output using gzip")
    public boolean compress = true;

    @Builder.Default
    @Parameter(names = {"--enable-marker-requests", "-em"}, description = "Enable handling of marker-related requests")
    public boolean enableMarkerRequests = false;

    @Builder.Default
    @Parameter(names = {"--enable-ui"}, description = "Enable the Timeline UI: the /ui page, /ui/static assets, and /ui/api endpoints."
        + " The timeline service has no authentication; enable the UI only on trusted networks.")
    public boolean enableUi = false;

    @Builder.Default
    @Parameter(names = {"--enable-remote-partitioner"}, description = "Enable remote partitioner")
    public boolean enableRemotePartitioner = false;

    @Builder.Default
    @Parameter(names = {"--marker-batch-threads", "-mbt"}, description = "Number of threads to use for batch processing marker creation requests")
    public int markerBatchNumThreads = 20;

    @Builder.Default
    @Parameter(names = {"--marker-batch-interval-ms", "-mbi"}, description = "The interval in milliseconds between two batch processing of marker creation requests")
    public long markerBatchIntervalMs = 50;

    @Builder.Default
    @Parameter(names = {"--marker-parallelism", "-mdp"}, description = "Parallelism to use for reading and deleting marker files")
    public int markerParallelism = 100;

    @Builder.Default
    @Parameter(names = {"--early-conflict-detection-strategy"}, description =
        "The class name of the early conflict detection strategy to use. "
            + "This should be subclass of "
            + "`org.apache.hudi.common.conflict.detection.EarlyConflictDetectionStrategy`")
    public String earlyConflictDetectionStrategy = "org.apache.hudi.timeline.service.handlers.marker.AsyncTimelineServerBasedDetectionStrategy";

    @Builder.Default
    @Parameter(names = {"--early-conflict-detection-check-commit-conflict"}, description =
        "Whether to enable commit conflict checking or not during early "
            + "conflict detection.")
    public boolean earlyConflictDetectionCheckCommitConflict = false;

    @Builder.Default
    @Parameter(names = {"--early-conflict-detection-enable"}, description =
        "Whether to enable early conflict detection based on markers. "
            + "It eagerly detects writing conflict before create markers and fails fast if a "
            + "conflict is detected, to release cluster compute resources as soon as possible.")
    public boolean earlyConflictDetectionEnable = false;

    @Builder.Default
    @Parameter(names = {"--async-conflict-detector-initial-delay-ms"}, description =
        "Used for timeline-server-based markers with "
            + "`AsyncTimelineServerBasedDetectionStrategy`. "
            + "The time in milliseconds to delay the first execution of async marker-based conflict detection.")
    public Long asyncConflictDetectorInitialDelayMs = 0L;

    @Builder.Default
    @Parameter(names = {"--async-conflict-detector-period-ms"}, description =
        "Used for timeline-server-based markers with "
            + "`AsyncTimelineServerBasedDetectionStrategy`. "
            + "The period in milliseconds between successive executions of async marker-based conflict detection.")
    public Long asyncConflictDetectorPeriodMs = 30000L;

    @Builder.Default
    @Parameter(names = {"--early-conflict-detection-max-heartbeat-interval-ms"}, description =
        "Used for timeline-server-based markers with "
            + "`AsyncTimelineServerBasedDetectionStrategy`. "
            + "Instants whose heartbeat is greater than the current value will not be used in early conflict detection.")
    public Long maxAllowableHeartbeatIntervalInMs = 120000L;

    @Builder.Default
    @Parameter(names = {"--help", "-h"})
    public Boolean help = false;
  }

  private int startServiceOnPort(int port, String advertisedHost) throws IOException {
    if (!(port == 0 || (1024 <= port && port < 65536))) {
      throw new IllegalArgumentException(String.format("startPort should be between 1024 and 65535 (inclusive), "
          + "or 0 for a random free port. but now is %s.", port));
    }
    if (timelineServerConf.enableUi && TimelineService.class.getResource("/public/index.html") == null) {
      // Javalin.create resolves classpath static dirs eagerly, and the retry loop below swallows the
      // resulting error on every attempt; check ahead of the loop so the actionable message fails fast
      // instead of surfacing as a generic port-retry failure.
      throw new IllegalStateException("UI assets not bundled in this jar. The Timeline UI requires the public/ "
          + "resources (shipped in hudi-timeline-server-bundle); rebuild with UI assets or start without --enable-ui.");
    }
    for (int attempt = 0; attempt < START_SERVICE_MAX_RETRIES; attempt++) {
      // Returns port to try when trying to bind a service. Handles wrapping and skipping privileged ports.
      int tryPort = port == 0 ? port : (port + attempt - 1024) % (65536 - 1024) + 1024;
      try {
        createApp();
        app.start(tryPort);
        if (advertisedHost == null || isServingAt(advertisedHost, app.port(), attempt == START_SERVICE_MAX_RETRIES - 1)) {
          return app.port();
        }
        log.warn("Another listener is at {}:{} in place of the timeline server. Attempting another port.",
            advertisedHost, app.port());
      } catch (Exception e) {
        if (e instanceof JavalinBindException) {
          if (tryPort == 0) {
            log.warn("Timeline server could not bind on a random free port.");
          } else {
            log.warn("Timeline server could not bind on port {}. Attempting port {} + 1.", tryPort, tryPort);
          }
        } else {
          log.warn("Timeline server start failed on port {}. Attempting port {} + 1.", tryPort, tryPort, e);
        }
      }
    }
    stopApp();
    throw new IOException(String.format("Timeline server start failed on port %d, after retry %d times", port, START_SERVICE_MAX_RETRIES));
  }

  /**
   * A listener bound to a specific address takes precedence over the wildcard address this server binds, and
   * some platforms hand out a port to a wildcard bind while such a listener holds it, so the bound port alone
   * does not tell whether clients reach this server.
   *
   * @return {@code false} only if a listener at the given address accepted a request for the root page while this
   *     server did not get that request, told apart from other requests by a token of its own, whether that listener
   *     answered or the request then timed out or got a malformed response. A connection that cannot be made keeps
   *     the port, and so does a failed request on the last attempt. The status line of a response decides: a
   *     redirect is not followed and the body is not read, as they may lead elsewhere or never end.
   */
  private boolean isServingAt(String host, int port, boolean lastAttempt) {
    String token = UUID.randomUUID().toString();
    pendingProbeToken.set(token);
    HttpURLConnection connection = null;
    boolean connected = false;
    try {
      URI uri = new URIBuilder().setScheme("http").setHost(host).setPort(port).setPath("/").build();
      connection = (HttpURLConnection) uri.toURL().openConnection(Proxy.NO_PROXY);
      connection.setInstanceFollowRedirects(false);
      connection.setConnectTimeout(PROBE_TIMEOUT_MS);
      connection.setReadTimeout(PROBE_TIMEOUT_MS);
      connection.setRequestProperty(PROBE_TOKEN_HEADER, token);
      connection.connect();
      connected = true;
      int status = connection.getResponseCode();
      if (pendingProbeToken.get() == null) {
        return true;
      }
      log.warn("Another listener answers at {}:{} with status {}", host, port, status);
      return false;
    } catch (URISyntaxException | IOException e) {
      if (connected && pendingProbeToken.get() != null && !lastAttempt) {
        log.warn("Another listener at {}:{} accepted the request without a valid answer: {}", host, port, e.toString());
        return false;
      }
      log.info("Could not check the timeline server at {}:{}, keeping the port: {}", host, port, e.toString());
      return true;
    } finally {
      pendingProbeToken.set(null);
      if (connection != null) {
        connection.disconnect();
      }
    }
  }

  public int startService() throws IOException {
    return startService(null);
  }

  /**
   * Starts the service, moving to another port if a different listener answers at the advertised host.
   *
   * @param advertisedHost host that clients use to reach this service, or {@code null} to skip the check.
   * @return the port the service listens on.
   */
  public int startService(String advertisedHost) throws IOException {
    int realServerPort = startServiceOnPort(serverPort, advertisedHost);
    log.info("Starting Timeline server on port: {}", realServerPort);
    this.serverPort = realServerPort;
    return realServerPort;
  }

  private void createApp() {
    // if app needs to be recreated, stop the existing one
    stopApp();
    int maxThreads = timelineServerConf.numThreads > 0 ? timelineServerConf.numThreads : DEFAULT_NUM_THREADS;
    QueuedThreadPool pool = new QueuedThreadPool(maxThreads, 8, 60_000);
    pool.setDaemon(true);
    final Server server = new Server(pool);
    ScheduledExecutorScheduler scheduler = new ScheduledExecutorScheduler("TimelineService-JettyScheduler", true, 8);
    server.addBean(scheduler);

    app = Javalin.create(c -> {
      if (!timelineServerConf.compress) {
        c.compressionStrategy(io.javalin.core.compression.CompressionStrategy.NONE);
      }
      c.server(() -> server);
      if (timelineServerConf.enableUi) {
        c.addStaticFiles(staticFiles -> {
          staticFiles.hostedPath = "/ui/static";
          staticFiles.directory = "/public";
          staticFiles.location = Location.CLASSPATH;
        });
      }
    });

    requestHandler = new RequestHandler(
        app, storageConf, timelineServerConf, fsViewsManager);
    app.get("/", ctx -> {
      String probeToken = ctx.header(PROBE_TOKEN_HEADER);
      if (probeToken != null) {
        pendingProbeToken.updateAndGet(token -> probeToken.equals(token) ? null : token);
      }
      ctx.result("Hello Hudi");
    });
    requestHandler.register();
    if (timelineServerConf.enableUi) {
      uiHandler = new UiHandler(app);
      uiHandler.register();
    }
  }

  private void stopApp() {
    if (app != null) {
      try {
        if (requestHandler != null) {
          requestHandler.stop();
        }
      } catch (Exception e) {
        log.warn("Failed to stop the timeline request handler", e);
      } finally {
        app.stop();
      }
    }
  }

  public void run() throws IOException {
    startService();
  }

  public static FileSystemViewManager buildFileSystemViewManager(Config config, StorageConfiguration<?> conf) {
    HoodieLocalEngineContext localEngineContext = new HoodieLocalEngineContext(conf);
    // Just use defaults for now
    HoodieMetadataConfig metadataConfig = HoodieMetadataConfig.newBuilder().build();
    HoodieCommonConfig commonConfig = HoodieCommonConfig.newBuilder().build();

    switch (config.viewStorageType) {
      case MEMORY:
        FileSystemViewStorageConfig.Builder inMemConfBuilder = FileSystemViewStorageConfig.newBuilder();
        inMemConfBuilder.withStorageType(FileSystemViewStorageType.MEMORY);
        return FileSystemViewManager.createViewManager(localEngineContext, metadataConfig, inMemConfBuilder.build(), commonConfig);
      case SPILLABLE_DISK: {
        FileSystemViewStorageConfig.Builder spillableConfBuilder = FileSystemViewStorageConfig.newBuilder();
        spillableConfBuilder.withStorageType(FileSystemViewStorageType.SPILLABLE_DISK)
            .withBaseStoreDir(config.baseStorePathForFileGroups)
            .withMaxMemoryForView(config.maxViewMemPerTableInMB * 1024 * 1024L)
            .withMemFractionForPendingCompaction(config.memFractionForCompactionPerTable);
        return FileSystemViewManager.createViewManager(localEngineContext, metadataConfig, spillableConfBuilder.build(), commonConfig);
      }
      case EMBEDDED_KV_STORE: {
        FileSystemViewStorageConfig.Builder rocksDBConfBuilder = FileSystemViewStorageConfig.newBuilder();
        rocksDBConfBuilder.withStorageType(FileSystemViewStorageType.EMBEDDED_KV_STORE)
            .withRocksDBPath(config.rocksDBPath);
        return FileSystemViewManager.createViewManager(localEngineContext, metadataConfig, rocksDBConfBuilder.build(), commonConfig);
      }
      default:
        throw new IllegalArgumentException("Invalid view manager storage type :" + config.viewStorageType);
    }
  }

  /**
   * Shuts the service down.
   *
   * <p>Each stage is guarded so a failure in one does not skip the rest, and {@code app} is
   * released either way. Without that, a throw from any stage leaves {@code app} set and the
   * caller's reference non-null, so the instance can never be closed on a later attempt while
   * its Jetty threads keep running.
   */
  public void close() {
    log.info("Closing Timeline Service with port {}", serverPort);
    try {
      if (requestHandler != null) {
        this.requestHandler.stop();
      }
    } catch (Exception e) {
      log.warn("Failed to stop the timeline request handler on port {}; continuing shutdown",
          serverPort, e);
    }
    try {
      if (this.app != null) {
        this.app.stop();
      }
    } catch (Exception e) {
      log.warn("Failed to stop the Javalin app on port {}; continuing shutdown", serverPort, e);
    } finally {
      this.app = null;
    }
    try {
      this.fsViewsManager.close();
    } catch (Exception e) {
      log.warn("Failed to close the file system view manager on port {}", serverPort, e);
    }
    log.info("Closed Timeline Service with port {}", serverPort);
  }

  public void unregisterBasePath(String basePath) {
    fsViewsManager.clearFileSystemView(basePath);
    if (requestHandler != null) {
      requestHandler.unregisterBasePath(basePath);
    }
  }

  public static void main(String[] args) throws Exception {
    final Config cfg = new Config();
    JCommander cmd = new JCommander(cfg, null, args);
    if (cfg.help) {
      cmd.usage();
      System.exit(1);
    }

    StorageConfiguration<?> storageConf = HadoopFSUtils.getStorageConf();
    FileSystemViewManager viewManager =
        buildFileSystemViewManager(cfg, storageConf.newInstance());
    TimelineService service = new TimelineService(
        storageConf.newInstance(),
        cfg,
        viewManager);
    service.run();
    // Block the main thread to keep the server alive (Javalin uses daemon threads).
    Runtime.getRuntime().addShutdownHook(new Thread(service::close));
    Thread.currentThread().join();
  }
}
