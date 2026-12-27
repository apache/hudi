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
import org.apache.hudi.common.util.ConfigUtils;
import org.apache.hudi.io.hadoop.HoodieBaseParquetWriter;
import org.apache.hudi.utilities.unstructured.storage.InlineMemoryLimit;

import lombok.Getter;
import org.apache.spark.SparkConf;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The per-task ceiling on the blob table's inline threshold ({@link BlobTableConfig#INLINE_MAX_BYTES}). An inline file is read
 * whole into a task's heap and the writer's buffers grow with the inline value size, so a threshold a task cannot hold would
 * exhaust the heap on the first file large enough. The ceiling is
 * <pre>
 *   ceiling = fraction x share,  share = (executor heap - reserved memory) / task slots,  slots = executor cores / spark.task.cpus
 * </pre>
 * with the fraction {@link BlobTableConfig#INLINE_MAX_HEAP_FRACTION}, the reserved memory Spark's own reserved system memory and
 * the executor heap and cores taken from the Spark conf (local masters: this JVM's heap and the master's thread count). With
 * {@link BlobTableConfig#INLINE_CEILING_ENFORCE} on (the default) a threshold above the ceiling is sized down to the ceiling, with
 * one WARN per JVM naming both, so a file above the ceiling is stored out of line; off, the threshold is used as configured. The
 * driver sizes the threshold at each round's fetch and writes the sized value into the job's properties under a runtime-only key
 * ({@link #applyDriverInlineLimit}), so the round's tasks read that value while the configured, pinned threshold is kept.
 *
 * <p>On a cluster the driver reads the executor heap from spark.executor.memory while a task reads its JVM's maximum heap, which can be
 * lower (by a survivor space under the parallel collector): a task sizes the threshold down again by that margin before its first
 * inline read, so the storage shape can depend on the executor's heap ({@link InlineMemoryLimit} says why that is accepted).
 * Spark's system memory override spark.testing.memory is not honoured.
 *
 * <p>The maths and the warning text are the shared, key-free {@link InlineMemoryLimit}'s; this class reads the terms from the Spark
 * conf and names the blob table's keys.
 */
@Getter
public final class BlobInlineMemoryLimit {

  /** Spark's reserved system memory outside tests (UnifiedMemoryManager RESERVED_SYSTEM_MEMORY_BYTES). */
  static final long SPARK_RESERVED_SYSTEM_MEMORY_BYTES = 300L * 1024 * 1024;
  static final String SPARK_TESTING = "spark.testing";
  static final String SPARK_TESTING_RESERVED_MEMORY = "spark.testing.reservedMemory";
  static final String SPARK_MASTER = "spark.master";
  static final String SPARK_EXECUTOR_CORES = "spark.executor.cores";
  static final String SPARK_EXECUTOR_MEMORY = "spark.executor.memory";
  static final String SPARK_TASK_CPUS = "spark.task.cpus";
  private static final long MIB = 1024L * 1024L;
  /** local, local[N], local[*], local[N,F], local[*,F] (spaces allowed around the comma, as Spark does); group 1 is N or *. */
  private static final Pattern LOCAL = Pattern.compile("local(?:\\[(\\d+|\\*)(?:\\s*,\\s*\\d+)?\\])?");
  /** local-cluster[workers,coresPerWorker,memoryPerWorkerMiB]. */
  private static final Pattern LOCAL_CLUSTER = Pattern.compile("local-cluster\\[\\s*\\d+\\s*,\\s*(\\d+)\\s*,\\s*\\d+\\s*]");

  private final double fraction;
  private final long executorHeapBytes;
  /** Where the executor heap was read: this JVM's maximum heap, or spark.executor.memory. */
  private final String executorHeapSource;
  private final long reservedBytes;
  private final int executorCores;
  private final int taskCpus;

  BlobInlineMemoryLimit(double fraction, long executorHeapBytes, String executorHeapSource, long reservedBytes, int executorCores,
                        int taskCpus) {
    this.fraction = fraction;
    this.executorHeapBytes = executorHeapBytes;
    this.executorHeapSource = executorHeapSource;
    this.reservedBytes = reservedBytes;
    this.executorCores = executorCores;
    this.taskCpus = taskCpus;
  }

  /**
   * The ceiling as the driver sees it when the job starts, from the Spark conf: in local mode the executor is this JVM, otherwise
   * its heap is spark.executor.memory.
   */
  public static BlobInlineMemoryLimit onDriver(SparkConf conf, double fraction) {
    String master = conf.get(SPARK_MASTER, "");
    if (isLocal(master)) {
      return new BlobInlineMemoryLimit(fraction, Runtime.getRuntime().maxMemory(), "this JVM's max heap", reservedBytes(conf),
          executorCores(conf, master), taskCpus(conf));
    }
    return new BlobInlineMemoryLimit(fraction, conf.getSizeAsMb(SPARK_EXECUTOR_MEMORY, "1g") * MIB, SPARK_EXECUTOR_MEMORY,
        reservedBytes(conf), executorCores(conf, master), taskCpus(conf));
  }

  /** The ceiling inside a task: the executor's own max heap, the slots and reserve from the executor's Spark conf. */
  public static BlobInlineMemoryLimit inTask(SparkConf conf, double fraction) {
    String master = conf.get(SPARK_MASTER, "");
    return new BlobInlineMemoryLimit(fraction, Runtime.getRuntime().maxMemory(), "the executor JVM's max heap", reservedBytes(conf),
        executorCores(conf, master), taskCpus(conf));
  }

  /**
   * Sizes the job's inline threshold to the ceiling of the job described by {@code conf} ({@link #onDriver}): for a threshold
   * above the ceiling, {@code props} gets the ceiling under {@link BlobTableConfig#SIZED_INLINE_MAX_BYTES}, so every round reader
   * of the job's properties after this ({@link BlobTableConfig#getEffectiveInlineMaxBytes}), the round's tasks among them, uses the
   * sized value; the configured {@link BlobTableConfig#INLINE_MAX_BYTES}, which the table pins, is left as the job set it.
   *
   * @return the threshold the round uses
   * @throws BlobSourceConfigException when the fraction is not in (0, 1] (an IllegalArgumentException)
   */
  public static long applyDriverInlineLimit(TypedProperties props, SparkConf conf) {
    return applyDriverInlineLimit(props, conf, HoodieBaseParquetWriter.supportsColumnStatisticsSwitch());
  }

  /** As {@link #applyDriverInlineLimit(TypedProperties, SparkConf)}, for a Parquet with or without the per-column statistics switch. */
  static long applyDriverInlineLimit(TypedProperties props, SparkConf conf, boolean supportsColumnStatisticsSwitch) {
    long configured = inlineMaxBytes(props, supportsColumnStatisticsSwitch);
    long limit = onDriver(conf, fraction(props)).clampToCeiling(configured,
        ConfigUtils.getBooleanWithAltKeys(props, BlobTableConfig.INLINE_CEILING_ENFORCE), "on the driver at job start");
    if (limit < configured) {
      props.setProperty(BlobTableConfig.SIZED_INLINE_MAX_BYTES, String.valueOf(limit));
    } else {
      props.remove(BlobTableConfig.SIZED_INLINE_MAX_BYTES);
    }
    return limit;
  }

  /**
   * The configured inline threshold, refusing by name a value that is not a number or not in range; the blob source runs it
   * when it is built, so those two refusals keep their text and place while the ceiling sizing runs at the fetch.
   *
   * @throws IllegalArgumentException naming the key when the value is not a number of bytes or not in [0, 2^31-9]
   */
  static long inlineMaxBytes(TypedProperties props) {
    return inlineMaxBytes(props, HoodieBaseParquetWriter.supportsColumnStatisticsSwitch());
  }

  /** As {@link #inlineMaxBytes(TypedProperties)}, for a Parquet with or without the per-column statistics switch. */
  static long inlineMaxBytes(TypedProperties props, boolean supportsColumnStatisticsSwitch) {
    String raw = ConfigUtils.getStringWithAltKeys(props, BlobTableConfig.INLINE_MAX_BYTES,
        String.valueOf(BlobTableConfig.INLINE_MAX_BYTES.defaultValue()));
    try {
      Long.parseLong(raw);
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException(BlobTableConfig.INLINE_MAX_BYTES.key()
          + " must be a number of bytes, got '" + raw + "'", e);
    }
    return BlobTableConfig.inlineMaxBytes(props, supportsColumnStatisticsSwitch);
  }

  /** The configured fraction, validated to lie in (0, 1]. */
  public static double fraction(TypedProperties props) {
    String raw = ConfigUtils.getStringWithAltKeys(props, BlobTableConfig.INLINE_MAX_HEAP_FRACTION,
        String.valueOf(BlobTableConfig.INLINE_MAX_HEAP_FRACTION.defaultValue()));
    double fraction;
    try {
      fraction = Double.parseDouble(raw.trim());
    } catch (NumberFormatException e) {
      throw new BlobSourceConfigException(BlobTableConfig.INLINE_MAX_HEAP_FRACTION.key()
          + " must be a fraction in (0, 1], got '" + raw + "'", e);
    }
    if (!(fraction > 0 && fraction <= 1)) {
      throw new BlobSourceConfigException(BlobTableConfig.INLINE_MAX_HEAP_FRACTION.key() + " must be in (0, 1]: " + fraction);
    }
    return fraction;
  }

  /** True when the executor heap is this JVM's own maximum heap (local mode on the driver, or inside a task). */
  public boolean usesCurrentJvmHeap() {
    return !SPARK_EXECUTOR_MEMORY.equals(executorHeapSource);
  }

  /** Task slots of one executor: executor cores / spark.task.cpus, at least 1. */
  public int slots() {
    return inlineMemoryLimit().slots();
  }

  /** The heap one task may count on: (executor heap - reserved memory) / slots, at least 0. */
  public long shareBytes() {
    return inlineMemoryLimit().shareBytes();
  }

  /** The largest inline threshold allowed: floor(fraction x share). */
  public long ceilingBytes() {
    return inlineMemoryLimit().ceilingBytes();
  }

  /**
   * The inline threshold to use: {@code inlineMaxBytes} sized down to {@link #ceilingBytes()} when it is above it, logged once at
   * WARN; with {@code enforce} off, {@code inlineMaxBytes} as configured, also logged once at WARN when it is above the ceiling.
   *
   * @param where where the ceiling is computed, for the message
   */
  public long clampToCeiling(long inlineMaxBytes, boolean enforce, String where) {
    InlineMemoryLimit ceiling = inlineMemoryLimit();
    if (enforce) {
      return ceiling.sizeDown(inlineMaxBytes, where, BlobTableConfig.INLINE_MAX_BYTES.key(),
          BlobTableConfig.INLINE_MAX_HEAP_FRACTION.key());
    }
    String above = ceiling.getLimitExceededMessage(inlineMaxBytes, where, BlobTableConfig.INLINE_MAX_BYTES.key(),
        BlobTableConfig.INLINE_MAX_HEAP_FRACTION.key());
    if (above != null) {
      InlineMemoryLimit.warnOnce(BlobTableConfig.INLINE_CEILING_ENFORCE.key() + " is false, so the threshold is used as configured: "
          + above);
    }
    return inlineMaxBytes;
  }

  /** How the ceiling was computed, every term with its value. */
  public String derivation() {
    return inlineMemoryLimit().derivation(BlobTableConfig.INLINE_MAX_HEAP_FRACTION.key());
  }

  /** These terms as the shared, key-free ceiling. */
  private InlineMemoryLimit inlineMemoryLimit() {
    return new InlineMemoryLimit(fraction, executorHeapBytes, executorHeapSource, reservedBytes, executorCores, taskCpus);
  }

  static boolean isLocal(String master) {
    return LOCAL.matcher(master).matches();
  }

  /**
   * Executor cores: local → 1, local[N] → N, local[*] → available processors, local-cluster[n,c,m] → c, any other master →
   * spark.executor.cores (default 1, the YARN and Kubernetes default).
   */
  static int executorCores(SparkConf conf, String master) {
    Matcher local = LOCAL.matcher(master);
    if (local.matches()) {
      String threads = local.group(1);
      if (threads == null) {
        return 1;
      }
      return threads.equals("*") ? Runtime.getRuntime().availableProcessors() : Integer.parseInt(threads);
    }
    Matcher cluster = LOCAL_CLUSTER.matcher(master);
    if (cluster.matches()) {
      return Integer.parseInt(cluster.group(1));
    }
    return conf.getInt(SPARK_EXECUTOR_CORES, 1);
  }

  static int taskCpus(SparkConf conf) {
    return conf.getInt(SPARK_TASK_CPUS, 1);
  }

  /**
   * Spark's reserved system memory, by the rule of Spark's UnifiedMemoryManager, never negative: Spark's testing keys
   * (spark.testing, spark.testing.reservedMemory) move it, and with it the ceiling.
   */
  static long reservedBytes(SparkConf conf) {
    return Math.max(0L,
        conf.getLong(SPARK_TESTING_RESERVED_MEMORY, conf.contains(SPARK_TESTING) ? 0L : SPARK_RESERVED_SYSTEM_MEMORY_BYTES));
  }
}
