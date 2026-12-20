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

package org.apache.hudi.common.table.read;

import org.apache.hudi.common.util.collection.ClosableIterator;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.time.Duration;
import java.util.Arrays;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Checks that a reader neither waits for a base file open it does not use nor waits past an interrupt for one it does,
 * and that an open closes its batches when their first read fails.
 */
class TestBaseBatchOpener {

  @Test
  void testDiscardDoesNotWaitForTheOpenAndClosesItsBatches() throws Exception {
    CountDownLatch opening = new CountDownLatch(1);
    CountDownLatch proceed = new CountDownLatch(1);
    CountDownLatch closed = new CountDownLatch(1);
    CompletableFuture<ClosableIterator<String>> blocked = openBlocked(opening, proceed, closed);
    try {
      assertTrue(opening.await(60, TimeUnit.SECONDS));
      assertTimeoutPreemptively(Duration.ofSeconds(20), () -> BaseBatchOpener.discard(blocked));
      assertEquals(1, closed.getCount());
    } finally {
      proceed.countDown();
    }
    assertTrue(closed.await(60, TimeUnit.SECONDS));

    // An open that has ended is closed by the discard itself
    CountDownLatch closedAfterOpen = new CountDownLatch(1);
    CompletableFuture<ClosableIterator<String>> opened = BaseBatchOpener.open(() -> batches(closedAfterOpen));
    assertEquals("a", opened.get(60, TimeUnit.SECONDS).next());
    BaseBatchOpener.discard(opened);
    assertEquals(0, closedAfterOpen.getCount());
  }

  @Test
  void testAwaitEndsOnInterruptWhileTheOpenRuns() throws Exception {
    CountDownLatch opening = new CountDownLatch(1);
    CountDownLatch proceed = new CountDownLatch(1);
    CountDownLatch closed = new CountDownLatch(1);
    CompletableFuture<ClosableIterator<String>> blocked = openBlocked(opening, proceed, closed);
    AtomicReference<Throwable> failure = new AtomicReference<>();
    AtomicBoolean interruptKept = new AtomicBoolean();
    Thread reader = new Thread(() -> {
      try {
        BaseBatchOpener.await(blocked);
      } catch (Throwable t) {
        failure.set(t);
        interruptKept.set(Thread.currentThread().isInterrupted());
      }
    });
    try {
      assertTrue(opening.await(60, TimeUnit.SECONDS));
      reader.start();
      reader.interrupt();
      reader.join(TimeUnit.SECONDS.toMillis(20));
      assertFalse(reader.isAlive());
      assertInstanceOf(InterruptedIOException.class, failure.get());
      assertTrue(interruptKept.get());
      // The reader gives up the open, whose batches are closed once it ends
      BaseBatchOpener.discard(blocked);
    } finally {
      proceed.countDown();
    }
    assertTrue(closed.await(60, TimeUnit.SECONDS));
  }

  @Test
  void testOpenClosesTheBatchesWhenTheirFirstReadFails() throws Exception {
    CountDownLatch closed = new CountDownLatch(1);
    CompletableFuture<ClosableIterator<String>> failed = BaseBatchOpener.open(() -> new ClosableIterator<String>() {
      @Override
      public boolean hasNext() {
        // As an engine iterator that does not declare its exceptions does
        return TestBaseBatchOpener.<RuntimeException>fail(new IOException("read failed"));
      }

      @Override
      public String next() {
        throw new NoSuchElementException();
      }

      @Override
      public void close() {
        closed.countDown();
      }
    });
    assertNull(BaseBatchOpener.await(failed));
    assertEquals(0, closed.getCount());
  }

  @SuppressWarnings("unchecked")
  private static <E extends Throwable> boolean fail(Throwable failure) throws E {
    throw (E) failure;
  }

  private static CompletableFuture<ClosableIterator<String>> openBlocked(CountDownLatch opening, CountDownLatch proceed,
                                                                         CountDownLatch closed) {
    return BaseBatchOpener.open(() -> {
      opening.countDown();
      assertTrue(proceed.await(60, TimeUnit.SECONDS));
      return batches(closed);
    });
  }

  private static ClosableIterator<String> batches(CountDownLatch closed) {
    Iterator<String> batches = Arrays.asList("a", "b").iterator();
    return new ClosableIterator<String>() {
      @Override
      public boolean hasNext() {
        return batches.hasNext();
      }

      @Override
      public String next() {
        return batches.next();
      }

      @Override
      public void close() {
        closed.countDown();
      }
    };
  }
}
