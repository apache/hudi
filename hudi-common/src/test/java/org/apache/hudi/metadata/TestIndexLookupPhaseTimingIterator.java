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

package org.apache.hudi.metadata;

import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.model.HoodieFileGroupId;
import org.apache.hudi.common.util.collection.ClosableIterator;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests the index lookup phase timing instrumentation: the config gate
 * ({@link HoodieMetadataConfig#ENABLE_INDEX_LOOKUP_PHASE_TIMING}) and the accounting done by
 * {@link IndexLookupPhaseTimingIterator}.
 */
class TestIndexLookupPhaseTimingIterator {

  private static final String METADATA_BASE_PATH = "/tmp/table/.hoodie/metadata";
  private static final String PARTITION = MetadataPartitionType.RECORD_INDEX.getPartitionPath();
  private static final List<String> RECORDS = Arrays.asList("r1", "r2", "r3");
  /** Delay injected on the consumer side; must not be attributed to any lookup phase. */
  private static final long CONSUMER_DELAY_MILLIS = 200L;

  @Test
  void testPhaseTimingIsOffByDefault() {
    assertFalse(HoodieMetadataConfig.newBuilder().build().isIndexLookupPhaseTimingEnabled());
  }

  @Test
  void testPhaseTimingCanBeEnabled() {
    Properties props = new Properties();
    props.put(HoodieMetadataConfig.ENABLE_INDEX_LOOKUP_PHASE_TIMING.key(), "true");
    assertTrue(HoodieMetadataConfig.newBuilder().fromProperties(props).build().isIndexLookupPhaseTimingEnabled());
  }

  @Test
  void testDisabledReturnsLookupIteratorUnwrapped() {
    CountingIterator inner = new CountingIterator(RECORDS);
    ClosableIterator<String> result = IndexLookupPhaseTimingIterator.wrapIfEnabled(
        false, inner, METADATA_BASE_PATH, PARTITION, fileSlice(), RECORDS.size(), 0L, 0L);
    assertSame(inner, result);
  }

  @Test
  void testEnabledWrapsAndReturnsTheSameRecords() {
    CountingIterator inner = new CountingIterator(RECORDS);
    ClosableIterator<String> result = IndexLookupPhaseTimingIterator.wrapIfEnabled(
        true, inner, METADATA_BASE_PATH, PARTITION, fileSlice(), RECORDS.size(), 0L, 0L);
    IndexLookupPhaseTimingIterator<String> timing = assertInstanceOf(IndexLookupPhaseTimingIterator.class, result);

    assertEquals(RECORDS, drain(timing));
    assertEquals(RECORDS.size(), timing.getNumRecordsReturned());
    assertTrue(timing.isDrained());
    assertTrue(timing.getIterateNanos() > 0, "time inside hasNext()/next() must be accrued");
    assertTrue(timing.getTimeToFirstRecordNanos() >= 0);
    assertTrue(timing.getTimeToFirstRecordNanos() <= timing.getIterateNanos(),
        "time to first record is a prefix of the iterate time");
    assertFalse(timing.isClosed());
    assertEquals(0, inner.closeCount.get());

    timing.close();
    assertTrue(timing.isClosed());
    assertEquals(1, inner.closeCount.get());
  }

  @Test
  void testCloseIsIdempotent() {
    CountingIterator inner = new CountingIterator(RECORDS);
    IndexLookupPhaseTimingIterator<String> timing = newTimingIterator(inner);
    drain(timing);

    timing.close();
    timing.close();
    assertEquals(1, inner.closeCount.get(), "the wrapped iterator must be closed exactly once");
    assertTrue(timing.isClosed());
  }

  @Test
  void testCloseIsIdempotentWhenInnerCloseThrows() {
    CountingIterator inner = new CountingIterator(RECORDS);
    inner.failOnClose = true;
    IndexLookupPhaseTimingIterator<String> timing = newTimingIterator(inner);

    assertThrows(IllegalStateException.class, timing::close);
    timing.close();
    assertEquals(1, inner.closeCount.get());
    assertTrue(timing.isClosed());
  }

  @Test
  void testEarlyStopIsReportedAsNotDrained() {
    CountingIterator inner = new CountingIterator(RECORDS);
    IndexLookupPhaseTimingIterator<String> timing = newTimingIterator(inner);

    assertTrue(timing.hasNext());
    assertEquals("r1", timing.next());
    timing.close();

    assertEquals(1, timing.getNumRecordsReturned());
    assertFalse(timing.isDrained(), "a consumer that stopped early must not be reported as having drained");
    assertEquals(1, inner.closeCount.get());
  }

  @Test
  void testConsumerTimeIsNotAttributedToLookupPhases() throws InterruptedException {
    CountingIterator inner = new CountingIterator(RECORDS);
    IndexLookupPhaseTimingIterator<String> timing = newTimingIterator(inner);

    // Consumer is busy before pulling the first record and between records.
    List<String> consumed = new ArrayList<>();
    Thread.sleep(CONSUMER_DELAY_MILLIS);
    while (timing.hasNext()) {
      consumed.add(timing.next());
      Thread.sleep(CONSUMER_DELAY_MILLIS);
    }
    timing.close();

    assertEquals(RECORDS, consumed);
    long consumerDelayNanos = TimeUnit.MILLISECONDS.toNanos(CONSUMER_DELAY_MILLIS);
    assertTrue(timing.getTimeToFirstRecordNanos() < consumerDelayNanos,
        "time to first record must exclude the time before the consumer asked for it, was "
            + timing.getTimeToFirstRecordNanos());
    assertTrue(timing.getIterateNanos() < consumerDelayNanos,
        "iterate time must exclude time spent by the consumer between records, was " + timing.getIterateNanos());
  }

  @Test
  void testEmptyResultIsDrainedWithNoFirstRecord() {
    CountingIterator inner = new CountingIterator(Collections.emptyList());
    IndexLookupPhaseTimingIterator<String> timing = newTimingIterator(inner);

    assertFalse(timing.hasNext());
    timing.close();

    assertEquals(0, timing.getNumRecordsReturned());
    assertTrue(timing.isDrained());
    assertEquals(-1L, timing.getTimeToFirstRecordNanos(), "no record matched, so there is no time to first record");
    assertEquals(1, inner.closeCount.get());
  }

  private static IndexLookupPhaseTimingIterator<String> newTimingIterator(CountingIterator inner) {
    return new IndexLookupPhaseTimingIterator<>(inner, METADATA_BASE_PATH, PARTITION, fileSlice(), RECORDS.size(),
        1_000L, 2_000L);
  }

  private static List<String> drain(Iterator<String> iterator) {
    List<String> result = new ArrayList<>();
    while (iterator.hasNext()) {
      result.add(iterator.next());
    }
    return result;
  }

  private static FileSlice fileSlice() {
    return new FileSlice(new HoodieFileGroupId(PARTITION, "record-index-0000-0"), "001");
  }

  private static class CountingIterator implements ClosableIterator<String> {
    private final Iterator<String> delegate;
    private final AtomicInteger closeCount = new AtomicInteger();
    private boolean failOnClose;

    CountingIterator(List<String> values) {
      this.delegate = values.iterator();
    }

    @Override
    public boolean hasNext() {
      return delegate.hasNext();
    }

    @Override
    public String next() {
      return delegate.next();
    }

    @Override
    public void close() {
      closeCount.incrementAndGet();
      if (failOnClose) {
        throw new IllegalStateException("close failed");
      }
    }
  }
}
