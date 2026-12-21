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

import org.apache.hudi.common.config.HoodieCommonConfig;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.engine.HoodieLocalEngineContext;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.view.FileSystemViewManager;
import org.apache.hudi.common.table.view.FileSystemViewStorageConfig;
import org.apache.hudi.common.table.view.FileSystemViewStorageType;
import org.apache.hudi.common.table.view.RemoteHoodieTableFileSystemView;
import org.apache.hudi.common.table.view.SyncableFileSystemView;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.exception.HoodieException;

import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.util.AccumulatorV2;
import org.apache.spark.util.LongAccumulator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.FileNotFoundException;
import java.io.Serializable;
import java.nio.file.NoSuchFileException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Properties;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * How the v2 validator's executor tasks reach the driver-hosted view and read pinned files: the
 * remote view handle, and reads that turn a pinned file gone from storage into a recorded failure.
 */
public final class ExecutorReads {

  private static final Logger LOG = LoggerFactory.getLogger(ExecutorReads.class);

  private ExecutorReads() {
  }

  /**
   * The task's read-only handle on the driver-hosted metadata view, from a
   * {@link FileSystemViewManager}.
   *
   * <p>Deliberately never closed: {@link RemoteHoodieTableFileSystemView#close()} clears the view on
   * the timeline server for every client, so the first task to finish would destroy the view the
   * others are reading. The driver releases it via {@code stopForBasePath}. Forced to
   * {@code REMOTE_ONLY} so a failure is loud instead of silently opening the metadata table on the
   * executor.
   */
  public static SyncableFileSystemView remoteView(
      HoodieTableMetaClient metaClient, FileSystemViewStorageConfig remoteViewConfig, Properties props) {
    FileSystemViewStorageConfig remoteOnlyConfig = FileSystemViewStorageConfig.newBuilder()
        .fromProperties(remoteViewConfig.getProps())
        .withStorageType(FileSystemViewStorageType.REMOTE_ONLY)
        .build();
    return FileSystemViewManager.createViewManager(
        new HoodieLocalEngineContext(metaClient.getStorageConf()),
        HoodieMetadataConfig.newBuilder().enable(true).build(),
        remoteOnlyConfig,
        // Seeded from --props/--hoodie-conf so the operator's disk-map settings apply here too.
        HoodieCommonConfig.newBuilder().fromProperties(props).build()).getFileSystemView(metaClient);
  }

  /**
   * The {@link FileNotFoundException} (or NIO equivalent) in {@code e}'s cause chain, if any: the one
   * read failure a scan outliving a clean explains.
   */
  public static Option<Throwable> missingFileCause(Throwable e) {
    Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
    for (Throwable t = e; t != null && seen.add(t); t = t.getCause()) {
      if (t instanceof FileNotFoundException || t instanceof NoSuchFileException) {
        return Option.of(t);
      }
    }
    return Option.empty();
  }

  /** Closes a reader whose opening failed, keeping a close failure as suppressed on {@code failure}. */
  public static void closeAfterFailure(AutoCloseable reader, Exception failure) {
    try {
      reader.close();
    } catch (Exception e) {
      failure.addSuppressed(e);
    }
  }

  /** Read tasks that hit a missing pinned file, and the first few such failures, described. */
  public static final class ReadFailures implements Serializable {
    private static final long serialVersionUID = 1L;
    public static final int MAX_SAMPLES = 5;
    public static final int MAX_SAMPLE_LENGTH = 300;

    private final LongAccumulator count;
    private final BoundedSamples samples;

    /** @param name the accumulators' name in the Spark UI */
    public ReadFailures(JavaSparkContext jsc, String name) {
      this(jsc.sc().longAccumulator(name), new BoundedSamples(MAX_SAMPLES));
      jsc.sc().register(samples, name + "Samples");
    }

    public ReadFailures(LongAccumulator count, BoundedSamples samples) {
      this.count = count;
      this.samples = samples;
    }

    public boolean any() {
      return count.value() > 0;
    }

    public long count() {
      return count.value();
    }

    public List<String> samples() {
      return samples.value();
    }

    public void record(String what, Throwable notFound) {
      count.add(1);
      String sample = what + ": " + notFound.getClass().getName() + ": " + notFound.getMessage();
      samples.add(sample.length() <= MAX_SAMPLE_LENGTH ? sample : sample.substring(0, MAX_SAMPLE_LENGTH) + "...");
    }
  }

  /** Keeps the first {@code limit} values added, so a run with many failed tasks ships few strings. */
  public static final class BoundedSamples extends AccumulatorV2<String, List<String>> {
    private static final long serialVersionUID = 1L;
    private final int limit;
    private final List<String> values = new ArrayList<>();

    public BoundedSamples(int limit) {
      this.limit = limit;
    }

    @Override
    public boolean isZero() {
      return values.isEmpty();
    }

    @Override
    public AccumulatorV2<String, List<String>> copy() {
      BoundedSamples copy = new BoundedSamples(limit);
      copy.values.addAll(values);
      return copy;
    }

    @Override
    public void reset() {
      values.clear();
    }

    @Override
    public void add(String value) {
      if (values.size() < limit) {
        values.add(value);
      }
    }

    @Override
    public void merge(AccumulatorV2<String, List<String>> other) {
      other.value().forEach(this::add);
    }

    @Override
    public List<String> value() {
      return Collections.unmodifiableList(new ArrayList<>(values));
    }
  }

  /**
   * Chains the readers of one task's inputs. A missing pinned file is logged, recorded in
   * {@code failures} and ends the task's output (the run reaches no verdict anyway); any other
   * exception propagates, so Spark retries the task and a persistent error fails the run.
   */
  public static final class GuardedReads<I, O> implements Iterator<O> {

    private final Iterator<I> inputs;
    private final Function<I, ClosableIterator<O>> reader;
    private final ReadFailures failures;
    private final String what;
    private final Consumer<I> onMissing;
    private ClosableIterator<O> current;
    private I currentInput;
    private O pending;
    private boolean done;

    /** @param what names an input in the failure samples, e.g. "data file slice" */
    public GuardedReads(Iterator<I> inputs, Function<I, ClosableIterator<O>> reader, ReadFailures failures,
                        String what) {
      this(inputs, reader, failures, what, input -> { });
    }

    /** @param onMissing told which input lost a file, before the task stops reading */
    public GuardedReads(Iterator<I> inputs, Function<I, ClosableIterator<O>> reader, ReadFailures failures,
                        String what, Consumer<I> onMissing) {
      this.inputs = inputs;
      this.reader = reader;
      this.failures = failures;
      this.what = what;
      this.onMissing = onMissing;
    }

    @Override
    public boolean hasNext() {
      if (pending != null) {
        return true;
      }
      if (done) {
        return false;
      }
      try {
        while (true) {
          if (current != null && current.hasNext()) {
            // Pulled here, so a failure inside next() is guarded as well.
            pending = current.next();
            return true;
          }
          closeCurrent();
          if (!inputs.hasNext()) {
            done = true;
            return false;
          }
          currentInput = inputs.next();
          current = reader.apply(currentInput);
        }
      } catch (Exception e) {
        // Exception, not RuntimeException: readers can sneak a checked IOException past the Iterator contract.
        done = true;
        closeQuietly();
        Option<Throwable> notFound = missingFileCause(e);
        if (!notFound.isPresent()) {
          throw e instanceof RuntimeException ? (RuntimeException) e : new HoodieException(e);
        }
        LOG.warn("Could not read {} {}: a pinned file is gone; this task stops reading and the run reaches "
            + "no verdict", what, currentInput, e);
        failures.record(what, notFound.get());
        onMissing.accept(currentInput);
        return false;
      }
    }

    @Override
    public O next() {
      if (!hasNext()) {
        throw new NoSuchElementException();
      }
      O row = pending;
      pending = null;
      return row;
    }

    private void closeCurrent() {
      if (current != null) {
        ClosableIterator<O> closing = current;
        current = null;
        closing.close();
      }
    }

    private void closeQuietly() {
      try {
        closeCurrent();
      } catch (Exception e) {
        LOG.debug("Ignoring a failure closing a reader that already failed", e);
      }
    }
  }
}
