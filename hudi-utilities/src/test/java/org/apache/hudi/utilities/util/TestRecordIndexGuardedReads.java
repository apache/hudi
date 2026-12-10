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

import org.apache.hudi.common.config.HoodieMemoryConfig;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.storage.hadoop.HadoopStorageConfiguration;

import org.apache.hadoop.conf.Configuration;
import org.apache.spark.util.LongAccumulator;
import org.junit.jupiter.api.Test;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.file.NoSuchFileException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Properties;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Which read failures the record index dimension absorbs as INCONCLUSIVE (a pinned file gone) and
 * which it lets Spark retry, and the bounded detail it carries into the reason.
 */
class TestRecordIndexGuardedReads {

  private final RecordIndexDimension.ReadFailures failures = new RecordIndexDimension.ReadFailures(
      new LongAccumulator(), new RecordIndexDimension.BoundedSamples(RecordIndexDimension.ReadFailures.MAX_SAMPLES));

  @Test
  void missingFileWrappedInHoodieIOExceptionIsAbsorbed() {
    RuntimeException wrapped = new HoodieIOException("open failed", new FileNotFoundException("gone.parquet"));
    List<RecordIndexRow> rows = drain(guarded(Arrays.asList("a", "b"), input -> {
      if (input.equals("b")) {
        throw wrapped;
      }
      return rows(input, 2);
    }));
    assertEquals(2, rows.size());
    assertEquals(1, failures.count.value().longValue());
    assertEquals(1, failures.samples.value().size());
    assertTrue(failures.samples.value().get(0).contains("java.io.FileNotFoundException: gone.parquet"),
        failures.samples.value().get(0));
  }

  @Test
  void missingFileThrownByNextIsAbsorbed() {
    Iterator<RecordIndexRow> it = guarded(Collections.singletonList("a"), input -> failingOnNext(
        new HoodieException("scan failed", new HoodieIOException("read", new NoSuchFileException("gone.log")))));
    assertFalse(it.hasNext());
    assertThrows(NoSuchElementException.class, it::next);
    assertEquals(1, failures.count.value().longValue());
  }

  @Test
  void otherFailuresPropagateForSparkToRetry() {
    IllegalStateException bug = new IllegalStateException("corrupt block");
    Iterator<RecordIndexRow> onOpen = guarded(Collections.singletonList("a"), input -> {
      throw new HoodieIOException("open failed", new IOException("connection reset", bug));
    });
    assertThrows(HoodieIOException.class, onOpen::hasNext);
    Iterator<RecordIndexRow> onNext = guarded(Collections.singletonList("a"), input -> failingOnNext(bug));
    assertSame(bug, assertThrows(IllegalStateException.class, onNext::hasNext));
    assertEquals(0, failures.count.value().longValue());
  }

  @Test
  void checkedMissingFileThrownMidIterationIsAbsorbed() {
    Iterator<RecordIndexRow> it = guarded(Collections.singletonList("a"),
        input -> failingAfter(rows(input, 2), new FileNotFoundException("gone.parquet")));
    assertEquals(2, drain(it).size());
    assertEquals(1, failures.count.value().longValue());
    assertTrue(failures.samples.value().get(0).contains("java.io.FileNotFoundException: gone.parquet"),
        failures.samples.value().get(0));
  }

  @Test
  void otherCheckedFailuresPropagateWrapped() {
    IOException reset = new IOException("connection reset");
    Iterator<RecordIndexRow> it = guarded(Collections.singletonList("a"), input -> failingAfter(rows(input, 1), reset));
    assertTrue(it.hasNext());
    it.next();
    HoodieException thrown = assertThrows(HoodieException.class, it::hasNext);
    assertSame(reset, thrown.getCause());
    assertEquals(0, failures.count.value().longValue());
  }

  @Test
  void missingFileCauseWalksTheChainOnce() {
    FileNotFoundException notFound = new FileNotFoundException("x");
    assertSame(notFound, RecordIndexDimension.missingFileCause(new HoodieException(new RuntimeException(notFound))).get());
    assertFalse(RecordIndexDimension.missingFileCause(new HoodieException("no cause")).isPresent());
  }

  @Test
  void samplesAreCappedInCountAndLength() {
    StringBuilder longMessage = new StringBuilder();
    for (int i = 0; i < 100; i++) {
      longMessage.append("0123456789");
    }
    for (int i = 0; i < 20; i++) {
      failures.record("data file slice", new FileNotFoundException(longMessage.toString()));
    }
    RecordIndexDimension.BoundedSamples other = new RecordIndexDimension.BoundedSamples(RecordIndexDimension.ReadFailures.MAX_SAMPLES);
    other.add("from another task");
    failures.samples.merge(other);
    assertEquals(20, failures.count.value().longValue());
    assertEquals(RecordIndexDimension.ReadFailures.MAX_SAMPLES, failures.samples.value().size());
    failures.samples.value().forEach(sample ->
        assertTrue(sample.length() <= RecordIndexDimension.ReadFailures.MAX_SAMPLE_LENGTH + 3, sample));
  }

  @Test
  void dataSideReaderPropsLayerValidatorPropsOverStorageConf() {
    Configuration hadoopConf = new Configuration(false);
    hadoopConf.set(HoodieMemoryConfig.SPILLABLE_MAP_BASE_PATH.key(), "/from/storage/conf");
    hadoopConf.set(HoodieMemoryConfig.MAX_MEMORY_FOR_COMPACTION.key(), "1048576");
    Properties validatorProps = new Properties();
    validatorProps.setProperty(HoodieMemoryConfig.SPILLABLE_MAP_BASE_PATH.key(), "/from/hoodie/conf");
    validatorProps.setProperty("hoodie.some.reader.config", "x");
    TypedProperties props = RecordIndexDataSideReader.fileGroupReaderProps(
        new HadoopStorageConfiguration(hadoopConf), validatorProps);
    assertEquals("/from/hoodie/conf", props.getProperty(HoodieMemoryConfig.SPILLABLE_MAP_BASE_PATH.key()));
    assertEquals("1048576", props.getProperty(HoodieMemoryConfig.MAX_MEMORY_FOR_MERGE.key()));
    assertEquals("x", props.getProperty("hoodie.some.reader.config"));

    TypedProperties defaults = RecordIndexDataSideReader.fileGroupReaderProps(
        new HadoopStorageConfiguration(hadoopConf), new Properties());
    assertEquals("/from/storage/conf", defaults.getProperty(HoodieMemoryConfig.SPILLABLE_MAP_BASE_PATH.key()));
  }

  private Iterator<RecordIndexRow> guarded(List<String> inputs, Function<String, ClosableIterator<RecordIndexRow>> reader) {
    return new RecordIndexDimension.GuardedReads<>(inputs.iterator(), reader, failures, "data file slice");
  }

  private static ClosableIterator<RecordIndexRow> rows(String prefix, int n) {
    List<RecordIndexRow> rows = new ArrayList<>();
    for (int i = 0; i < n; i++) {
      rows.add(RecordIndexRow.data("", prefix + i, "p", "f"));
    }
    return ClosableIterator.wrap(rows.iterator());
  }

  private static ClosableIterator<RecordIndexRow> failingOnNext(RuntimeException failure) {
    return ClosableIterator.wrap(new Iterator<RecordIndexRow>() {
      @Override
      public boolean hasNext() {
        return true;
      }

      @Override
      public RecordIndexRow next() {
        throw failure;
      }
    });
  }

  // Throws {@code failure} unchecked by the compiler, as a reader of Scala or sneaky-throwing code can.
  private static ClosableIterator<RecordIndexRow> failingAfter(ClosableIterator<RecordIndexRow> rows, Exception failure) {
    return ClosableIterator.wrap(new Iterator<RecordIndexRow>() {
      @Override
      public boolean hasNext() {
        return true;
      }

      @Override
      public RecordIndexRow next() {
        if (rows.hasNext()) {
          return rows.next();
        }
        return TestRecordIndexGuardedReads.<RuntimeException>sneakyThrow(failure);
      }
    });
  }

  @SuppressWarnings("unchecked")
  private static <E extends Exception> RecordIndexRow sneakyThrow(Exception e) throws E {
    throw (E) e;
  }

  private static List<RecordIndexRow> drain(Iterator<RecordIndexRow> it) {
    List<RecordIndexRow> out = new ArrayList<>();
    it.forEachRemaining(out::add);
    return out;
  }
}
