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

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.util.Objects;

/**
 * A {@link SeekableDataInputStream} restricted to the byte range {@code [base, base + length)} of a delegate stream.
 * Positions reported by {@link #getPos()} and accepted by {@link #seek(long)} are relative to {@code base} in
 * {@code [0, length]}.
 *
 * <p>All bounds checks run before delegating reads or seeks, so delegates that throw on reads at EOF or truncate
 * {@code long} seek offsets (such as {@link ByteArraySeekableDataInputStream}) are never called outside their bounds.
 * The delegate must already be positioned within {@code [base, base + length]} when this wrapper is constructed.
 */
public class BoundedSeekableDataInputStream extends SeekableDataInputStream {

  private final SeekableDataInputStream delegate;
  private final long base;
  private final long length;
  private final boolean failOnShortRead;
  private final byte[] single = new byte[1];

  /**
   * Creates a bounded view over {@code [base, base + length)} that returns {@code -1} on EOF.
   */
  public BoundedSeekableDataInputStream(SeekableDataInputStream delegate, long base, long length) {
    this(delegate, base, length, false);
  }

  /**
   * Creates a bounded view over {@code [base, base + length)}.
   *
   * @param delegate underlying seekable stream, already positioned within {@code [base, base + length]}
   * @param base inclusive start offset in the delegate stream
   * @param length slice length in bytes
   * @param failOnShortRead if {@code true}, throw {@link #truncated(long)} when the delegate ends before {@code length}
   */
  public BoundedSeekableDataInputStream(
      SeekableDataInputStream delegate, long base, long length, boolean failOnShortRead) {
    super(delegate);
    this.delegate = Objects.requireNonNull(delegate, "delegate must not be null");
    if (base < 0) {
      throw new IllegalArgumentException("base must be non-negative: " + base);
    }
    if (length < 0) {
      throw new IllegalArgumentException("length must be non-negative: " + length);
    }
    if (base > Long.MAX_VALUE - length) {
      throw new IllegalArgumentException("base + length overflows long: base=" + base + ", length=" + length);
    }
    this.base = base;
    this.length = length;
    this.failOnShortRead = failOnShortRead;
    // Replace DataInputStream's underlying stream so inherited methods (read(byte[]), readFully, readInt, ...)
    // all enforce the [base, base + length) bounds.
    this.in = new BoundedInputStream();
  }

  /**
   * Returns the bounded slice length in bytes.
   */
  public long getLength() {
    return length;
  }

  @Override
  public long getPos() throws IOException {
    return delegate.getPos() - base;
  }

  @Override
  public void seek(long pos) throws IOException {
    if (pos < 0 || pos > length) {
      throw outOfBounds(pos);
    }
    seekDelegate(base + pos);
  }

  @Override
  public boolean markSupported() {
    return false;
  }

  /**
   * Reads from the delegate stream into {@code buffer[offset, offset + len)}. Subclasses may wrap delegate failures.
   */
  protected int readFromDelegate(byte[] buffer, int offset, int len) throws IOException {
    return delegate.read(buffer, offset, len);
  }

  /**
   * Seeks the delegate stream to absolute position {@code absPos}. Subclasses may wrap delegate failures.
   */
  protected void seekDelegate(long absPos) throws IOException {
    delegate.seek(absPos);
  }

  /**
   * Exception thrown when {@link #seek(long)} receives a position outside {@code [0, length]}.
   */
  protected IOException outOfBounds(long pos) {
    return new EOFException("Seek to " + pos + " outside [0, " + length + "]");
  }

  /**
   * Exception thrown when {@code failOnShortRead} is {@code true} and the delegate ends before {@code remaining} bytes.
   */
  protected IOException truncated(long remaining) {
    return new EOFException("Stream ended early: expected " + remaining + " more bytes");
  }

  private long relativePos() throws IOException {
    long pos = getPos();
    if (pos < 0) {
      throw new IllegalStateException("Delegate stream position is before base " + base + ": relative pos=" + pos);
    }
    return pos;
  }

  private int readBounded(byte[] buffer, int offset, int len) throws IOException {
    Objects.requireNonNull(buffer, "buffer must not be null");
    if (offset < 0 || len < 0 || len > buffer.length - offset) {
      throw new IndexOutOfBoundsException("offset=" + offset + ", len=" + len + ", buffer.length=" + buffer.length);
    }
    if (len == 0) {
      return 0;
    }
    long remaining = length - relativePos();
    if (remaining <= 0) {
      return -1;
    }
    int n = readFromDelegate(buffer, offset, (int) Math.min(len, remaining));
    if (n < 0 && failOnShortRead) {
      throw truncated(remaining);
    }
    return n;
  }

  private long skipBounded(long n) throws IOException {
    if (n <= 0) {
      return 0;
    }
    long pos = relativePos();
    long remaining = Math.max(0L, length - pos);
    long toSkip = Math.min(n, remaining);
    seek(pos + toSkip);
    return toSkip;
  }

  private int availableBounded() throws IOException {
    return (int) Math.min(Integer.MAX_VALUE, Math.max(0L, length - relativePos()));
  }

  private final class BoundedInputStream extends InputStream {

    @Override
    public int read() throws IOException {
      int n = readBounded(single, 0, 1);
      return n <= 0 ? -1 : single[0] & 0xff;
    }

    @Override
    public int read(byte[] buffer, int offset, int len) throws IOException {
      return readBounded(buffer, offset, len);
    }

    @Override
    public long skip(long n) throws IOException {
      return skipBounded(n);
    }

    @Override
    public int available() throws IOException {
      return availableBounded();
    }

    @Override
    public boolean markSupported() {
      return false;
    }

    @Override
    public void close() throws IOException {
      delegate.close();
    }
  }
}
