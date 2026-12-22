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

package org.apache.hudi.io;

import org.junit.jupiter.api.Test;

import java.io.EOFException;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

class TestBoundedSeekableDataInputStream {

  private static final byte[] DIGITS = "0123456789".getBytes(StandardCharsets.UTF_8);

  private static ByteArraySeekableDataInputStream byteStream(byte[] bytes) {
    return new ByteArraySeekableDataInputStream(new ByteBufferBackedInputStream(bytes));
  }

  @Test
  void readsAndSeeksWithinSlice() throws IOException {
    ByteArraySeekableDataInputStream delegate = byteStream(DIGITS);
    delegate.seek(2L);
    try (BoundedSeekableDataInputStream bounded = new BoundedSeekableDataInputStream(delegate, 2L, 5L)) {
      assertEquals(5L, bounded.getLength());
      assertEquals(0L, bounded.getPos());
      assertFalse(bounded.markSupported());
      assertEquals(5, bounded.available());

      byte[] first = new byte[3];
      assertEquals(3, bounded.read(first));
      assertArrayEquals("234".getBytes(StandardCharsets.UTF_8), first);
      assertEquals(3L, bounded.getPos());
      assertEquals(2, bounded.available());

      bounded.seek(1L);
      assertEquals('3', bounded.read());
      assertEquals(2L, bounded.getPos());

      byte[] rest = new byte[10];
      assertEquals(3, bounded.read(rest, 0, 10));
      assertArrayEquals("456".getBytes(StandardCharsets.UTF_8), Arrays.copyOf(rest, 3));
      assertEquals(-1, bounded.read());
      assertEquals(-1, bounded.read(rest, 0, 10));
      assertEquals(0, bounded.read(rest, 0, 0));
      assertEquals(0, bounded.available());
    }
  }

  @Test
  void guardsDataInputStreamReadFullyAndSkip() throws IOException {
    ByteArraySeekableDataInputStream delegate = byteStream(DIGITS);
    delegate.seek(3L);
    try (BoundedSeekableDataInputStream bounded = new BoundedSeekableDataInputStream(delegate, 3L, 4L)) {
      assertEquals(0L, bounded.skip(0L));
      assertEquals(0L, bounded.skip(-5L));
      assertEquals(2L, bounded.skip(2L));
      assertEquals(2L, bounded.getPos());

      byte[] buf = new byte[2];
      bounded.readFully(buf);
      assertArrayEquals("56".getBytes(StandardCharsets.UTF_8), buf);
      assertEquals(0L, bounded.skip(Long.MAX_VALUE));
      assertThrows(EOFException.class, () -> bounded.readFully(new byte[1]));
    }
  }

  @Test
  void rejectsOutOfBoundsAndOverflowSeekBeforeDelegate() throws IOException {
    try (BoundedSeekableDataInputStream bounded = new BoundedSeekableDataInputStream(byteStream(DIGITS), 0L, DIGITS.length)) {
      assertThrows(EOFException.class, () -> bounded.seek(-1L));
      assertThrows(EOFException.class, () -> bounded.seek(DIGITS.length + 1L));
      // (1L << 32) + 2 would wrap to int 2 inside ByteBufferBackedInputStream.seek if not rejected first
      assertThrows(EOFException.class, () -> bounded.seek((1L << 32) + 2L));
      assertEquals(0L, bounded.getPos());
    }
  }

  @Test
  void rejectsInvalidConstructorArgumentsAndBounds() {
    assertThrows(NullPointerException.class, () -> new BoundedSeekableDataInputStream(null, 0L, 1L));
    assertThrows(IllegalArgumentException.class, () -> new BoundedSeekableDataInputStream(byteStream(DIGITS), -1L, 1L));
    assertThrows(IllegalArgumentException.class, () -> new BoundedSeekableDataInputStream(byteStream(DIGITS), 0L, -1L));
    assertThrows(IllegalArgumentException.class, () -> new BoundedSeekableDataInputStream(byteStream(DIGITS), Long.MAX_VALUE, 1L));
    assertThrows(IndexOutOfBoundsException.class, () -> {
      try (BoundedSeekableDataInputStream bounded = new BoundedSeekableDataInputStream(byteStream(DIGITS), 0L, 4L)) {
        bounded.read(new byte[2], 1, 3);
      }
    });
  }

  @Test
  void throwsOnShortReadWhenEnabledAndDelegatesClose() throws IOException {
    AtomicInteger closes = new AtomicInteger();
    ByteBufferBackedInputStream backing = new ByteBufferBackedInputStream(DIGITS) {
      @Override
      public int read(byte[] b, int off, int len) {
        if (getPosition() >= DIGITS.length) {
          return -1;
        }
        return super.read(b, off, len);
      }

      @Override
      public void close() throws IOException {
        closes.incrementAndGet();
        super.close();
      }
    };
    ByteArraySeekableDataInputStream delegate = new ByteArraySeekableDataInputStream(backing);
    delegate.seek(8L);
    try (BoundedSeekableDataInputStream bounded = new BoundedSeekableDataInputStream(delegate, 8L, 5L, true)) {
      byte[] buf = new byte[4];
      assertEquals(2, bounded.read(buf, 0, 4));
      EOFException eof = assertThrows(EOFException.class, () -> bounded.read(buf, 0, 4));
      assertEquals("Stream ended early: expected 3 more bytes", eof.getMessage());
    }
    assertEquals(1, closes.get());
  }

  @Test
  void rejectsDelegatePositionedBeforeBase() throws IOException {
    ByteArraySeekableDataInputStream delegate = byteStream(DIGITS);
    try (BoundedSeekableDataInputStream bounded = new BoundedSeekableDataInputStream(delegate, 3L, 4L)) {
      assertThrows(IllegalStateException.class, bounded::read);
      assertThrows(IllegalStateException.class, () -> bounded.read(new byte[2], 0, 2));
      assertThrows(IllegalStateException.class, () -> bounded.skip(1L));
      assertThrows(IllegalStateException.class, bounded::available);
    }
  }
}
