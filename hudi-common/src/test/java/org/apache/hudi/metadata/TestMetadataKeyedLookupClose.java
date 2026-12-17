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

import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.exception.HoodieIOException;

import org.junit.jupiter.api.Test;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Tests that closing the sources of a keyed lookup closes each of them, whichever of them fail, and
 * that the results of a lookup run its steps as they are consumed and close it once.
 */
class TestMetadataKeyedLookupClose {

  @Test
  void testEverySourceIsClosedAndTheFirstFailureIsThrown() {
    List<String> closed = new ArrayList<>();
    IOException first = new IOException("first");
    IllegalStateException second = new IllegalStateException("second");
    IOException third = new IOException("third");
    List<Closeable> sources = Arrays.asList(
        () -> closed.add("a"),
        () -> {
          closed.add("b");
          throw first;
        },
        () -> closed.add("c"),
        () -> {
          closed.add("d");
          throw second;
        },
        () -> {
          closed.add("e");
          throw third;
        },
        () -> closed.add("f"));

    IOException thrown = assertThrows(IOException.class, () -> MetadataKeyedLookup.closeAll(sources));

    assertSame(first, thrown);
    assertArrayEquals(new Throwable[] {second, third}, thrown.getSuppressed());
    assertEquals(Arrays.asList("a", "b", "c", "d", "e", "f"), closed);
  }

  @Test
  void testAFailureThatIsNotOfTheStorageIsThrownAsItIs() {
    List<String> closed = new ArrayList<>();
    IllegalStateException failure = new IllegalStateException("failure");
    List<Closeable> sources = Arrays.asList(
        () -> {
          closed.add("a");
          throw failure;
        },
        () -> closed.add("b"));

    assertSame(failure, assertThrows(IllegalStateException.class, () -> MetadataKeyedLookup.closeAll(sources)));
    assertEquals(Arrays.asList("a", "b"), closed);
    assertDoesNotThrow(() -> MetadataKeyedLookup.closeAll(new ArrayList<>()));
  }

  @Test
  void testResultsRunAStepOnlyOnceTheResultsBeforeAreConsumed() {
    AtomicInteger closes = new AtomicInteger();
    // The results of each step: a key with two results, a key without any, a key with one
    List<List<String>> steps = Arrays.asList(Arrays.asList("a", "b"), Collections.emptyList(), Collections.singletonList("c"));
    AtomicInteger stepsRun = new AtomicInteger();
    ClosableIterator<String> results = new MetadataKeyedLookup.Results<>(closes::incrementAndGet, "slice", stepResults -> {
      int step = stepsRun.getAndIncrement();
      if (step == steps.size()) {
        return false;
      }
      stepResults.addAll(steps.get(step));
      return true;
    });

    assertEquals(0, stepsRun.get());
    assertEquals("a", results.next());
    assertEquals(1, stepsRun.get());
    assertEquals("b", results.next());
    assertEquals(1, stepsRun.get());
    assertEquals("c", results.next());
    assertEquals(3, stepsRun.get());
    assertEquals(0, closes.get());
    assertFalse(results.hasNext());
    assertEquals(4, stepsRun.get());
    assertEquals(1, closes.get());
    assertFalse(results.hasNext());
    assertThrows(NoSuchElementException.class, results::next);
    results.close();
    assertEquals(4, stepsRun.get());
    assertEquals(1, closes.get());
  }

  @Test
  void testResultsClosedBeforeTheEndCloseTheLookup() {
    AtomicInteger closes = new AtomicInteger();
    AtomicInteger stepsRun = new AtomicInteger();
    ClosableIterator<Integer> results = new MetadataKeyedLookup.Results<>(closes::incrementAndGet, "slice", stepResults -> {
      stepResults.add(stepsRun.incrementAndGet());
      return true;
    });

    assertEquals(1, results.next());
    results.close();
    assertEquals(1, closes.get());
    assertFalse(results.hasNext());
    results.close();
    assertEquals(1, closes.get());
    assertEquals(1, stepsRun.get());
  }

  @Test
  void testAFailedStepClosesTheLookup() {
    AtomicInteger closes = new AtomicInteger();
    IOException failure = new IOException("failure");
    IOException closeFailure = new IOException("close failure");
    ClosableIterator<String> results = new MetadataKeyedLookup.Results<>(() -> {
      closes.incrementAndGet();
      throw closeFailure;
    }, "slice", stepResults -> {
      throw failure;
    });

    HoodieIOException thrown = assertThrows(HoodieIOException.class, results::hasNext);
    assertSame(failure, thrown.getCause());
    assertArrayEquals(new Throwable[] {closeFailure}, failure.getSuppressed());
    assertEquals(1, closes.get());
    assertFalse(results.hasNext());
    results.close();
    assertEquals(1, closes.get());

    IllegalStateException unchecked = new IllegalStateException("unchecked");
    ClosableIterator<String> failing = new MetadataKeyedLookup.Results<>(closes::incrementAndGet, "slice", stepResults -> {
      throw unchecked;
    });
    assertSame(unchecked, assertThrows(IllegalStateException.class, failing::hasNext));
    assertEquals(2, closes.get());

    ClosableIterator<String> failingToClose = new MetadataKeyedLookup.Results<>(() -> {
      throw closeFailure;
    }, "slice", stepResults -> false);
    assertSame(closeFailure, assertThrows(HoodieIOException.class, failingToClose::hasNext).getCause());
  }
}
