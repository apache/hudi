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

package org.apache.hudi.utilities.sources.blob;

import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.hadoop.fs.HadoopFSUtils;
import org.apache.hudi.utilities.sources.helpers.CloudObjectMetadata;
import org.apache.hudi.utilities.streamer.HoodieStreamer;
import org.apache.hudi.utilities.testutils.UtilitiesTestBase;
import org.apache.hudi.utilities.unstructured.storage.InlineMemoryLimit;

import org.apache.hadoop.conf.Configuration;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.spark.SparkConf;
import org.apache.spark.sql.Row;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The per-task inline ceiling of the blob table ({@link BlobInlineMemoryLimit}): how the slots, heap and reserve are read from the
 * Spark conf, the sizing of a threshold above the ceiling down to it (one WARN naming both numbers), the enforce=false hatch, the
 * job-start sizing at the blob source's fetch ({@link BlobSourceSetup#sizeInlineThreshold}), the table pinning the configured
 * threshold, and the task's own sizing before its first inline read.
 */
@Tag("functional")
class TestBlobInlineMemoryLimit extends UtilitiesTestBase {

  private static final long MIB = 1024L * 1024L;
  private static final long GIB = 1024L * MIB;

  @TempDir
  Path tempDir;

  private CapturingAppender logs;
  private Logger ceilingLogger;
  private Level previousLevel;

  @BeforeAll
  static void initClass() throws Exception {
    UtilitiesTestBase.initTestServices();
  }

  @AfterAll
  static void cleanupClass() {
    UtilitiesTestBase.cleanUpUtilitiesTestServices();
  }

  @BeforeEach
  void captureLogs() {
    // each test asserts its own warning: none may be suppressed by an earlier test's, or by its own failed attempt
    InlineMemoryLimit.resetWarnings();
    logs = new CapturingAppender();
    ceilingLogger = (Logger) LogManager.getLogger(InlineMemoryLimit.class);
    previousLevel = ceilingLogger.getLevel();
    // addAppender rebuilds the logger from its LoggerConfig (the root's level under -Pwarn-log), so raise the level after it
    ceilingLogger.addAppender(logs);
    ceilingLogger.setLevel(Level.ALL);
  }

  @AfterEach
  void releaseLogs() {
    ceilingLogger.removeAppender(logs);
    ceilingLogger.setLevel(previousLevel);
    logs.stop();
  }

  private static SparkConf conf(String master, String... keyValues) {
    SparkConf conf = new SparkConf(false).set(BlobInlineMemoryLimit.SPARK_MASTER, master);
    for (int i = 0; i < keyValues.length; i += 2) {
      conf.set(keyValues[i], keyValues[i + 1]);
    }
    return conf;
  }

  @Test
  void executorCoresComeFromTheMasterOrTheExecutorConf() {
    assertEquals(1, BlobInlineMemoryLimit.executorCores(conf("local"), "local"));
    assertEquals(3, BlobInlineMemoryLimit.executorCores(conf("local[3]"), "local[3]"));
    assertEquals(4, BlobInlineMemoryLimit.executorCores(conf("local[4,1]"), "local[4,1]"));
    // Spark accepts spaces around the comma; such a master is still local
    assertEquals(4, BlobInlineMemoryLimit.executorCores(conf("local[4, 1]"), "local[4, 1]"));
    assertTrue(BlobInlineMemoryLimit.isLocal("local[8 , 1]"));
    assertEquals(Runtime.getRuntime().availableProcessors(), BlobInlineMemoryLimit.executorCores(conf("local[*, 2]"), "local[*, 2]"));
    // what the pattern still turns away: not a Spark local master
    assertFalse(BlobInlineMemoryLimit.isLocal("local[4,]"));
    assertFalse(BlobInlineMemoryLimit.isLocal("local[]"));
    assertFalse(BlobInlineMemoryLimit.isLocal("localhost"));
    assertEquals(Runtime.getRuntime().availableProcessors(), BlobInlineMemoryLimit.executorCores(conf("local[*]"), "local[*]"));
    assertEquals(Runtime.getRuntime().availableProcessors(), BlobInlineMemoryLimit.executorCores(conf("local[*,2]"), "local[*,2]"));
    assertEquals(3, BlobInlineMemoryLimit.executorCores(conf("local-cluster[2,3,1024]"), "local-cluster[2,3,1024]"));
    assertEquals(5, BlobInlineMemoryLimit.executorCores(conf("yarn", "spark.executor.cores", "5"), "yarn"));
    assertEquals(1, BlobInlineMemoryLimit.executorCores(conf("yarn"), "yarn"));
    // a local master ignores spark.executor.cores: the master's thread count is what runs tasks
    assertEquals(2, BlobInlineMemoryLimit.executorCores(conf("local[2]", "spark.executor.cores", "8"), "local[2]"));
  }

  @Test
  void slotsAreExecutorCoresOverTaskCpus() {
    assertEquals(4, BlobInlineMemoryLimit.onDriver(conf("yarn", "spark.executor.cores", "8", "spark.task.cpus", "2"), 0.5).slots());
    assertEquals(2, BlobInlineMemoryLimit.onDriver(conf("yarn", "spark.executor.cores", "5", "spark.task.cpus", "2"), 0.5).slots());
    assertEquals(1, BlobInlineMemoryLimit.onDriver(conf("yarn", "spark.executor.cores", "1", "spark.task.cpus", "2"), 0.5).slots());
    assertEquals(3, BlobInlineMemoryLimit.onDriver(conf("local[3]"), 0.5).slots());
  }

  @Test
  void reserveFollowsSparksReservedSystemMemoryRule() {
    assertEquals(300 * MIB, BlobInlineMemoryLimit.reservedBytes(conf("yarn")));
    assertEquals(0L, BlobInlineMemoryLimit.reservedBytes(conf("yarn", "spark.testing", "true")));
    assertEquals(123L, BlobInlineMemoryLimit.reservedBytes(conf("yarn", "spark.testing", "true", "spark.testing.reservedMemory", "123")));
    assertEquals(123L, BlobInlineMemoryLimit.reservedBytes(conf("yarn", "spark.testing.reservedMemory", "123")));
    // a negative reserve would raise the share above the heap
    assertEquals(0L, BlobInlineMemoryLimit.reservedBytes(conf("yarn", "spark.testing.reservedMemory", "-1073741824")));
  }

  @Test
  void driverCeilingUsesExecutorMemoryOnAClusterAndThisHeapInLocalMode() {
    BlobInlineMemoryLimit cluster = BlobInlineMemoryLimit.onDriver(
        conf("yarn", "spark.executor.memory", "4g", "spark.executor.cores", "4"), 1.0 / 64);
    assertEquals(4 * GIB, cluster.getExecutorHeapBytes());
    assertEquals((4 * GIB - 300 * MIB) / 4, cluster.shareBytes());
    assertEquals((long) Math.floor((4 * GIB - 300 * MIB) / 4 / 64.0), cluster.ceilingBytes());
    // spark.executor.memory without a unit is MiB, as Spark reads it
    assertEquals(2 * GIB, BlobInlineMemoryLimit.onDriver(conf("yarn", "spark.executor.memory", "2048"), 0.5).getExecutorHeapBytes());
    assertEquals(GIB, BlobInlineMemoryLimit.onDriver(conf("yarn"), 0.5).getExecutorHeapBytes());

    BlobInlineMemoryLimit local = BlobInlineMemoryLimit.onDriver(conf("local[4]", "spark.executor.memory", "64g"), 1.0 / 64);
    assertEquals(Runtime.getRuntime().maxMemory(), local.getExecutorHeapBytes());
    assertEquals((Runtime.getRuntime().maxMemory() - 300 * MIB) / 4, local.shareBytes());
    // a heap smaller than the reserve leaves no share and so a ceiling of 0
    assertEquals(0L, new BlobInlineMemoryLimit(0.5, 100 * MIB, "test", 300 * MIB, 1, 1).ceilingBytes());
  }

  @Test
  void thresholdAtTheCeilingIsKeptAndOneByteAboveIsSizedDownWithOneWarningNamingBothNumbers() {
    BlobInlineMemoryLimit ceiling = new BlobInlineMemoryLimit(1.0 / 64, 4 * GIB, "spark.executor.memory", 300 * MIB, 4, 1);
    long c = ceiling.ceilingBytes();
    assertEquals(15_548_416L, c);
    assertEquals(c, ceiling.clampToCeiling(c, true, "at the ceiling"));
    assertEquals(0L, ceiling.clampToCeiling(0, true, "at the ceiling"));
    assertEquals("", logs.text(), "a threshold at or below the ceiling logs nothing");
    assertEquals(c, ceiling.clampToCeiling(c + 1, true, "one byte above"));
    assertEquals(c, ceiling.clampToCeiling(c + 1, true, "one byte above"));
    assertEquals(c, ceiling.clampToCeiling(GIB, true, "one byte above"));
    String message = logs.text();
    assertEquals(2, logs.lines.size(), "one WARN per configured threshold, not one per call: " + message);
    assertTrue(message.startsWith("WARN hoodie.blob.table.inline.max.bytes=" + (c + 1) + " is above the per-task inline ceiling " + c
        + " bytes (computed one byte above)"), message);
    assertTrue(message.contains("hoodie.blob.table.inline.max.heap.fraction 0.015625 x per-task heap share 995098624 bytes"),
        message);
    assertTrue(message.contains("executor heap 4294967296 bytes [spark.executor.memory] - reserved 314572800 bytes) / 4 task slots "
        + "(executor cores 4 / spark.task.cpus 1)"), message);
    assertTrue(message.contains("The inline threshold is sized down to the ceiling, " + c + " bytes: a file larger than that is "
        + "stored out of line."), message);
  }

  @Test
  void enforceFalseWarnsAndLetsTheThresholdThrough() {
    BlobInlineMemoryLimit ceiling = new BlobInlineMemoryLimit(1.0 / 64, 4 * GIB, "spark.executor.memory", 300 * MIB, 4, 1);
    assertEquals(GIB, ceiling.clampToCeiling(GIB, false, "with enforce off"));
    String text = logs.text();
    assertTrue(text.startsWith("WARN hoodie.blob.table.inline.ceiling.enforce is false"), text);
    assertTrue(text.contains("hoodie.blob.table.inline.max.bytes=" + GIB + " is above the per-task inline ceiling 15548416 bytes"),
        text);
  }

  @ParameterizedTest
  @ValueSource(strings = {"0", "-0.5", "1.5", "NaN", "Infinity", "abc"})
  void fractionOutsideZeroToOneIsRejected(String fraction) {
    TypedProperties props = new TypedProperties();
    props.setProperty(BlobTableConfig.INLINE_MAX_HEAP_FRACTION.key(), fraction);
    assertThrows(BlobSourceConfigException.class, () -> BlobInlineMemoryLimit.fraction(props));
  }

  @Test
  void defaultFractionIsOneSixtyFourthAndOneIsAllowed() {
    assertEquals(1.0 / 64, BlobInlineMemoryLimit.fraction(new TypedProperties()));
    TypedProperties props = new TypedProperties();
    props.setProperty(BlobTableConfig.INLINE_MAX_HEAP_FRACTION.key(), "1");
    assertEquals(1.0, BlobInlineMemoryLimit.fraction(props));
  }

  /** Run for both Parquets whatever this build's (the switch is present on the Spark 4 builds only). */
  @ParameterizedTest(name = "statistics switch {0}")
  @ValueSource(booleans = {true, false})
  void sizeOnDriverWritesTheSizedThresholdIntoTheJobProperties(boolean supportsColumnStatisticsSwitch) {
    SparkConf yarn = conf("yarn", "spark.executor.memory", "1g", "spark.executor.cores", "1");
    TypedProperties props = new TypedProperties();
    // the default threshold is under the default ceiling floor((1 GiB - 300 MiB) / 64) = 11,862,016: kept, properties left alone
    long defaultThreshold = BlobTableConfig.inlineMaxBytes(props, supportsColumnStatisticsSwitch);
    assertEquals(defaultThreshold, BlobInlineMemoryLimit.applyDriverInlineLimit(props, yarn, supportsColumnStatisticsSwitch));
    assertFalse(props.containsKey(BlobTableConfig.INLINE_MAX_BYTES.key()));
    assertFalse(props.containsKey(BlobTableConfig.SIZED_INLINE_MAX_BYTES));
    props.setProperty(BlobTableConfig.INLINE_MAX_BYTES.key(), String.valueOf(16 * MIB));
    if (supportsColumnStatisticsSwitch) {
      assertEquals(11_862_016L, BlobInlineMemoryLimit.applyDriverInlineLimit(props, yarn, supportsColumnStatisticsSwitch));
      assertEquals("11862016", props.getString(BlobTableConfig.SIZED_INLINE_MAX_BYTES));
      assertEquals(String.valueOf(16 * MIB), props.getString(BlobTableConfig.INLINE_MAX_BYTES.key()),
          "the configured threshold, which the table pins, is kept");
      assertTrue(logs.text().contains("is above the per-task inline ceiling 11862016 bytes (computed on the driver at job start)"),
          logs.text());
    } else {
      // without the per-column statistics switch the ceiling sizes the value used: 16 MiB is capped to 81,920, below the ceiling
      assertEquals(81_920L, BlobInlineMemoryLimit.applyDriverInlineLimit(props, yarn, supportsColumnStatisticsSwitch));
      assertEquals(String.valueOf(16 * MIB), props.getString(BlobTableConfig.INLINE_MAX_BYTES.key()));
      assertFalse(props.containsKey(BlobTableConfig.SIZED_INLINE_MAX_BYTES));
    }
    props.setProperty(BlobTableConfig.INLINE_CEILING_ENFORCE.key(), "false");
    assertEquals(BlobTableConfig.inlineMaxBytes(props, supportsColumnStatisticsSwitch), BlobInlineMemoryLimit.applyDriverInlineLimit(props, yarn, supportsColumnStatisticsSwitch));
    assertEquals(String.valueOf(16 * MIB), props.getString(BlobTableConfig.INLINE_MAX_BYTES.key()));
    assertFalse(props.containsKey(BlobTableConfig.SIZED_INLINE_MAX_BYTES), "a threshold no longer sized down drops the sized value");
  }

  /** The round readers read the sized threshold when the driver set one, else the configured one. */
  @Test
  void roundReadersUseTheSizedThresholdWhenThereIsOne() {
    TypedProperties props = new TypedProperties();
    props.setProperty(BlobTableConfig.INLINE_MAX_BYTES.key(), "4096");
    assertEquals(BlobTableConfig.inlineMaxBytes(props), BlobTableConfig.getEffectiveInlineMaxBytes(props));
    props.setProperty(BlobTableConfig.SIZED_INLINE_MAX_BYTES, "100");
    assertEquals(100L, BlobTableConfig.getEffectiveInlineMaxBytes(props));
    assertEquals(BlobTableConfig.inlineMaxBytes(props), Long.parseLong(BlobTableStorageProperties.of(props).get(BlobTableStorageProperties.INLINE_MAX_BYTES.key())),
        "the table pins the configured threshold, never the sized one");
  }

  /**
   * The streamer with a threshold above the ceiling sizes it down at each fetch and runs the round: the file above the sized
   * threshold is stored out of line, one WARN names both values, the table pins the configured threshold, and a second round of
   * the same job passes the pin check.
   */
  @Test
  void streamerSizesAThresholdAboveTheCeilingDownAndASecondRoundPasses() throws Exception {
    BlobJobHarness harness = BlobJobHarness.under(tempDir.resolve("src")).install(jsc.hadoopConfiguration());
    harness.announce(sparkSession, Collections.singletonList(harness.put("docs/a.pdf", randomBytes(4096, 1))));
    String tableBasePath = tempDir.resolve("sized").toUri().toString();
    TypedProperties props = harness.jobProperties(4096);
    // a ceiling of 0 bytes on any test heap
    props.setProperty(BlobTableConfig.INLINE_MAX_HEAP_FRACTION.key(), "1e-12");

    new HoodieStreamer(BlobJobHarness.streamerConfig(tableBasePath), jsc, Option.of(props)).sync();

    List<Row> rows = sqlContext.read().format("hudi").load(tableBasePath).select("blob.type", "blob.data").collectAsList();
    assertEquals(1, rows.size());
    assertEquals(HoodieSchema.Blob.OUT_OF_LINE, rows.get(0).getString(0));
    assertEquals(1, completedCommits(tableBasePath).size());
    String text = logs.text();
    assertTrue(text.contains("WARN hoodie.blob.table.inline.max.bytes=4096 is above the per-task inline ceiling 0 bytes (computed "
        + "on the driver at job start)"), text);
    assertTrue(text.contains("sized down to the ceiling, 0 bytes"), text);
    java.util.Properties table = HoodieTableMetaClient.builder().setConf(HadoopFSUtils.getStorageConf(new Configuration()))
        .setBasePath(tableBasePath).build().getTableConfig().getProps();
    assertEquals("4096", table.getProperty(BlobTableStorageProperties.INLINE_MAX_BYTES.key()), "the table pins the configured threshold");
    assertNull(table.getProperty(BlobTableConfig.SIZED_INLINE_MAX_BYTES), "the sized threshold is runtime only");

    harness.announce(sparkSession, Collections.singletonList(harness.put("docs/b.pdf", randomBytes(4096, 6))));
    new HoodieStreamer(BlobJobHarness.streamerConfig(tableBasePath), jsc, Option.of(props)).sync();
    assertEquals(2, completedCommits(tableBasePath).size(), "the second round passes the table's pins");
    assertEquals(2, sqlContext.read().format("hudi").load(tableBasePath).count());
  }

  /** enforce=false: the same threshold is used as configured (never clamped): the file above the ceiling is stored INLINE. */
  @Test
  void streamerWithEnforceOffStoresTheFileInlineAsConfigured() throws Exception {
    BlobJobHarness harness = BlobJobHarness.under(tempDir.resolve("src")).install(jsc.hadoopConfiguration());
    byte[] bytes = randomBytes(4096, 2);
    harness.announce(sparkSession, Collections.singletonList(harness.put("docs/a.pdf", bytes)));
    String tableBasePath = tempDir.resolve("hatch").toUri().toString();
    TypedProperties props = harness.jobProperties(4096);
    props.setProperty(BlobTableConfig.INLINE_MAX_HEAP_FRACTION.key(), "1e-12");
    props.setProperty(BlobTableConfig.INLINE_CEILING_ENFORCE.key(), "false");

    new HoodieStreamer(BlobJobHarness.streamerConfig(tableBasePath), jsc, Option.of(props)).sync();

    List<Row> rows = sqlContext.read().format("hudi").load(tableBasePath).select("blob.type", "blob.data").collectAsList();
    assertEquals(1, rows.size());
    assertEquals(HoodieSchema.Blob.INLINE, rows.get(0).getString(0));
    assertArrayEquals(bytes, (byte[]) rows.get(0).get(1));
    assertEquals(1, completedCommits(tableBasePath).size());
    String text = logs.text();
    assertTrue(text.contains("WARN hoodie.blob.table.inline.ceiling.enforce is false") && text.contains("on the driver at job start"),
        text);
    assertTrue(text.contains("in the task before its first inline read"), text);
  }

  /**
   * The task's own sizing (the driver's job-start sizing bypassed by building the rows directly): in a task whose heap gives a lower
   * ceiling, a file under the job's threshold but above that ceiling is stored out of line, with one WARN naming both values.
   */
  @Test
  void taskSizesTheThresholdDownBeforeItsFirstInlineRead() throws Exception {
    Path sourceRoot = Files.createDirectories(tempDir.resolve("src"));
    Path small = sourceRoot.resolve("docs/small.pdf");
    BlobJobHarness.writeFile(small, randomBytes(100, 3));
    CloudObjectMetadata smallMeta = new CloudObjectMetadata(BlobTestPaths.canonicalPath(small.toUri()), 100);
    TypedProperties props = BlobJobHarness.under(sourceRoot).jobProperties(4097);
    props.setProperty(BlobTableConfig.INLINE_MAX_HEAP_FRACTION.key(), "1e-12");
    BlobRowBuilder builder = new BlobRowBuilder(props, HadoopFSUtils.getStorageConf(new Configuration()));

    List<Row> rows = jsc.parallelize(Collections.singletonList(smallMeta), 1).mapPartitions(builder::build).collect();
    Row blob = rows.get(0).getStruct(BlobTableSchema.schema().fieldIndex(BlobTableSchema.BLOB));
    assertEquals(HoodieSchema.Blob.OUT_OF_LINE, blob.getString(0));
    assertNull(blob.get(1), "no inline bytes were read");
    String text = logs.text();
    assertTrue(text.contains("WARN hoodie.blob.table.inline.max.bytes=4097 is above the per-task inline ceiling 0 bytes (computed "
        + "in the task before its first inline read)"), text);
    assertTrue(text.contains("[the executor JVM's max heap]"), text);
  }

  /** Outside a Spark task (no TaskContext in the thread) a builder has no task heap to size against and inlines as configured. */
  @Test
  void builderOutsideATaskUsesTheJobThreshold() throws Exception {
    Path file = tempDir.resolve("src/docs/small.pdf");
    byte[] bytes = randomBytes(100, 5);
    BlobJobHarness.writeFile(file, bytes);
    TypedProperties props = BlobJobHarness.under(tempDir.resolve("src")).jobProperties(4096);
    props.setProperty(BlobTableConfig.INLINE_MAX_HEAP_FRACTION.key(), "1e-12");
    BlobRowBuilder builder = new BlobRowBuilder(props, HadoopFSUtils.getStorageConf(new Configuration()));
    Row row = builder.buildRow(new CloudObjectMetadata(BlobTestPaths.canonicalPath(file.toUri()), 100));
    assertArrayEquals(bytes, (byte[]) row.getStruct(BlobTableSchema.schema().fieldIndex(BlobTableSchema.BLOB)).get(1));
  }

  private static List<String> completedCommits(String basePath) {
    if (!Files.exists(Path.of(java.net.URI.create(basePath)).resolve(".hoodie"))) {
      return Collections.emptyList();
    }
    HoodieTableMetaClient metaClient = HoodieTableMetaClient.builder()
        .setConf(HadoopFSUtils.getStorageConf(new Configuration())).setBasePath(basePath).build();
    List<String> commits = new ArrayList<>();
    metaClient.getActiveTimeline().getCommitsTimeline().filterCompletedInstants().getInstants()
        .forEach(i -> commits.add(i.requestedTime()));
    return commits;
  }

  private static byte[] randomBytes(int size, int seed) {
    byte[] bytes = new byte[size];
    new Random(seed).nextBytes(bytes);
    return bytes;
  }

  private static final class CapturingAppender extends AbstractAppender {
    final List<String> lines = Collections.synchronizedList(new ArrayList<>());

    private CapturingAppender() {
      super(UUID.randomUUID().toString(), null, null, false, null);
      start();
    }

    @Override
    public void append(LogEvent event) {
      lines.add(event.getLevel() + " " + event.getMessage().getFormattedMessage());
    }

    String text() {
      return String.join("\n", lines);
    }
  }
}
