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

import org.apache.hudi.common.util.VisibleForTesting;
import org.apache.hudi.exception.HoodieValidationException;

import lombok.extern.slf4j.Slf4j;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The per-task ceiling on an inline threshold, shared by the blob table and the embedding input store. An inline value is read
 * whole into a task's heap and the writer's buffers grow with it, so a threshold a task cannot hold would exhaust the heap on
 * the first value large enough. The ceiling is
 * <pre>
 *   ceiling = fraction x share,  share = (executor heap - reserved memory) / task slots,  slots = executor cores / spark.task.cpus
 * </pre>
 * A threshold above the ceiling is sized down to it ({@link #sizeDown}), with one WARN per JVM naming both: a value above the
 * ceiling is then stored out of line. A task sizes the threshold down again to its own JVM's heap, so whether a value is stored
 * inline or out of line can depend on the executor's heap. That is a choice: refusing the threshold instead would fail a round on
 * the job's configuration whenever a task's heap is below the driver's, while an out-of-line value is a shape every reader
 * handles and no row key depends on. This class holds the terms and the maths only; it names no table's keys:
 * {@link #aboveCeiling}, {@link #sizeDown} and {@link #check} take them.
 */
@Slf4j
public final class InlineCeiling {

  /** The warnings already logged by {@link #warnOnce}. */
  private static final Set<String> WARNED = ConcurrentHashMap.newKeySet();

  private static final String SPARK_TASK_CPUS = "spark.task.cpus";

  private final double fraction;
  private final long executorHeapBytes;
  /** Where the executor heap was read, for the derivation text. */
  private final String executorHeapSource;
  private final long reservedBytes;
  private final int executorCores;
  private final int taskCpus;

  public InlineCeiling(double fraction, long executorHeapBytes, String executorHeapSource, long reservedBytes, int executorCores,
                       int taskCpus) {
    this.fraction = fraction;
    this.executorHeapBytes = executorHeapBytes;
    this.executorHeapSource = executorHeapSource;
    this.reservedBytes = reservedBytes;
    this.executorCores = executorCores;
    this.taskCpus = taskCpus;
  }

  /** Task slots of one executor: executor cores / spark.task.cpus, at least 1. */
  public int slots() {
    return Math.max(1, executorCores / Math.max(1, taskCpus));
  }

  /** The heap one task may count on: (executor heap - reserved memory) / slots, at least 0. */
  public long shareBytes() {
    return Math.max(0L, executorHeapBytes - reservedBytes) / slots();
  }

  /** The largest inline threshold allowed: floor(fraction x share). */
  public long ceilingBytes() {
    return (long) Math.floor(fraction * shareBytes());
  }

  /** How the ceiling was computed, every term with its value; {@code fractionKey} names the fraction. */
  public String derivation(String fractionKey) {
    return "ceiling = " + fractionKey + " " + fraction + " x per-task heap share "
        + shareBytes() + " bytes; share = (executor heap " + executorHeapBytes + " bytes [" + executorHeapSource
        + "] - reserved " + reservedBytes + " bytes) / " + slots() + " task slots (executor cores " + executorCores + " / "
        + SPARK_TASK_CPUS + " " + taskCpus + ")";
  }

  /** The inline threshold a task uses: {@code inlineMaxBytes}, sized down to {@link #ceilingBytes()} when it is above it. */
  public long limit(long inlineMaxBytes) {
    return Math.min(inlineMaxBytes, ceilingBytes());
  }

  /**
   * Why {@code inlineMaxBytes} is above {@link #ceilingBytes()}, every term with its value; null when it is at or below it.
   *
   * @param where       where the ceiling is computed, for the message
   * @param maxBytesKey the key of the inline threshold
   * @param fractionKey the key of the heap fraction
   */
  public String aboveCeiling(long inlineMaxBytes, String where, String maxBytesKey, String fractionKey) {
    long ceiling = ceilingBytes();
    if (inlineMaxBytes <= ceiling) {
      return null;
    }
    return maxBytesKey + "=" + inlineMaxBytes + " is above the per-task inline ceiling " + ceiling + " bytes (computed " + where
        + "): " + derivation(fractionKey) + ". An inline file is held whole in one task's heap and the writer's buffers grow with "
        + "it, so a threshold above the ceiling can exhaust the heap.";
  }

  /**
   * {@link #limit}, logging once per JVM at WARN, naming the configured threshold and the ceiling, when it sizes the threshold
   * down. A file above the returned limit is stored out of line.
   *
   * @param where       where the ceiling is computed, for the message
   * @param maxBytesKey the key of the inline threshold
   * @param fractionKey the key of the heap fraction
   */
  public long sizeDown(long inlineMaxBytes, String where, String maxBytesKey, String fractionKey) {
    String above = aboveCeiling(inlineMaxBytes, where, maxBytesKey, fractionKey);
    if (above != null) {
      warnOnce(above + " The inline threshold is sized down to the ceiling, " + ceilingBytes() + " bytes: a file larger than "
          + "that is stored out of line. Lower " + maxBytesKey + " to the ceiling or give each task more heap (executor memory, "
          + "fewer cores per executor or more " + SPARK_TASK_CPUS + ") to keep this warning away.");
    }
    return limit(inlineMaxBytes);
  }

  /** Forgets the warnings logged so far, so a test (or its rerun in the same JVM) sees its warning logged. */
  @VisibleForTesting
  public static void resetWarnings() {
    WARNED.clear();
  }

  /** Logs {@code message} at WARN the first time this JVM sees it; a job that sizes every round down warns once. */
  public static void warnOnce(String message) {
    if (WARNED.add(message)) {
      log.warn(message);
    }
  }

  /**
   * The refusal of {@code inlineMaxBytes}, or null when it is at or below {@link #ceilingBytes()}.
   *
   * @param where          where the check runs, for the message
   * @param maxBytesKey    the key of the inline threshold
   * @param fractionKey    the key of the heap fraction
   * @param enforceKey     the key that turns the refusal into a warning, named in the remedy; null when there is none
   */
  public String refusal(long inlineMaxBytes, String where, String maxBytesKey, String fractionKey, String enforceKey) {
    long ceiling = ceilingBytes();
    if (inlineMaxBytes <= ceiling) {
      return null;
    }
    return maxBytesKey + "=" + inlineMaxBytes + " is above the per-task inline ceiling "
        + ceiling + " bytes (checked " + where + "): " + derivation(fractionKey)
        + ". An inline file is held whole in one task's heap and the writer's buffers grow with it, so this threshold can exhaust "
        + "the heap. Lower " + maxBytesKey + ", give each task more heap (executor memory, fewer cores "
        + "per executor or more " + SPARK_TASK_CPUS + ")"
        + (enforceKey == null ? "." : ", or set " + enforceKey + "=false to run with it anyway: the hard memory cap then no longer "
        + "holds.");
  }

  /**
   * Refuses {@code inlineMaxBytes} above {@link #ceilingBytes()}; there is no switch that turns the refusal into a warning.
   *
   * @param where       where the check runs, for the message
   * @param maxBytesKey the key of the inline threshold
   * @param fractionKey the key of the heap fraction
   * @throws HoodieValidationException when the threshold is above the ceiling
   */
  public void check(long inlineMaxBytes, String where, String maxBytesKey, String fractionKey) {
    String refusal = refusal(inlineMaxBytes, where, maxBytesKey, fractionKey, null);
    if (refusal != null) {
      throw new HoodieValidationException(refusal);
    }
  }
}
