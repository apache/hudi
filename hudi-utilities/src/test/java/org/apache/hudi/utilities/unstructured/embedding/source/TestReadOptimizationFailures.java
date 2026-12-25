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

package org.apache.hudi.utilities.unstructured.embedding.source;

import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.utilities.unstructured.embedding.image.SeekableBlobImageInputStream;

import org.apache.spark.sql.Row;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.Closeable;
import java.io.IOException;
import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.SocketTimeoutException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Speculative reads may retry ordinary I/O, but never erase a JVM failure. */
class TestReadOptimizationFailures {

  @ParameterizedTest
  @CsvSource({"image,false,0", "image,false,1", "image,false,2", "image,true,0", "image,true,1", "image,true,2",
      "video,false,0", "video,false,1", "video,false,2", "video,true,0", "video,true,1", "video,true,2"})
  void speculativeReadsPropagateCauseAndSuppressedJvmFailures(String kind, boolean partial, int form) throws Exception {
    LinkageError fatal = new LinkageError("source runtime unavailable");
    FailingBlob source = new FailingBlob(wrapped(fatal, form), partial);
    try (ReadView view = view(kind, source)) {
      assertSame(fatal, assertThrows(LinkageError.class, view::read));
      assertEquals(partial ? 2 : 1, source.reads, "a JVM failure never starts a fallback read");
    }
    assertEquals(1, source.closes, "the reader retains its source owner when a failure propagates");
  }

  @ParameterizedTest
  @CsvSource({"image,false", "image,true", "video,false", "video,true"})
  void ordinarySpeculativeIoFailureStillFallsBack(String kind, boolean partial) throws Exception {
    FailingBlob source = new FailingBlob(new IOException("speculative read unavailable"), partial);
    try (ReadView view = view(kind, source)) {
      assertEquals(7, view.read());
    }
    assertEquals(1, source.closes);
  }

  @ParameterizedTest
  @ValueSource(strings = {"image", "video"})
  void virtualMachineFailureIsNotFallback(String kind) throws Exception {
    InternalError fatal = new InternalError("source runtime unavailable");
    try (ReadView view = view(kind, new FailingBlob(new IOException("source read failed", fatal), false))) {
      assertSame(fatal, assertThrows(InternalError.class, view::read));
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"image", "video"})
  void causeCycleDoesNotHideSuppressedJvmFailure(String kind) throws Exception {
    LinkageError fatal = new LinkageError("source runtime unavailable");
    IOException first = new IOException("first wrapper");
    IOException second = new IOException("second wrapper");
    first.initCause(second);
    second.initCause(first);
    second.addSuppressed(fatal);
    try (ReadView view = view(kind, new FailingBlob(first, false))) {
      assertSame(fatal, assertThrows(LinkageError.class, view::read));
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"image", "video"})
  void wrappedInputNestingKeepsItsExistingFallback(String kind) throws Exception {
    IOException failure = new IOException("input nesting", new StackOverflowError("input nesting"));
    try (ReadView view = view(kind, new FailingBlob(failure, false))) {
      assertEquals(7, view.read());
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 1, 2})
  void prefetchPreservesWrappedJvmFailures(int form) throws Exception {
    LinkageError fatal = new LinkageError("prefetch runtime unavailable");
    Exception failure = wrapped(fatal, form);
    assertSame(fatal, assertThrows(LinkageError.class, () -> takePrefetch(failure)));
  }

  @Test
  void ordinaryPrefetchIoFailureFallsBack() throws Exception {
    assertTrue(takePrefetch(new IOException("ordinary speculative read failure")).isEmpty());
  }

  private static Exception wrapped(Error fatal, int form) {
    if (form == 0) {
      return new IOException("source read failed", fatal);
    }
    Exception wrapper = form == 1 ? new IllegalStateException("source read failed") : new SocketTimeoutException("read timed out");
    wrapper.addSuppressed(fatal);
    return wrapper;
  }

  @SuppressWarnings("unchecked")
  private static Option<byte[]> takePrefetch(Exception failure) throws Exception {
    BlobReader source = mock(BlobReader.class);
    when(source.withoutOpenRetry()).thenReturn(source);
    BlobReader.CheckedBlob checked = mock(BlobReader.CheckedBlob.class);
    when(checked.open()).thenThrow(failure);
    when(source.checkVersion(any(Row.class), eq(0L), eq(1L))).thenReturn(checked);
    Row row = mock(Row.class);
    Row blob = mock(Row.class);
    Row reference = mock(Row.class);
    when(row.getAs(BlobColumns.SOURCE_MODIFICATION_TIME)).thenReturn(0L);
    when(row.fieldIndex(BlobColumns.BLOB)).thenReturn(0);
    when(row.getStruct(0)).thenReturn(blob);
    when(blob.getAs(HoodieSchema.Blob.TYPE)).thenReturn(HoodieSchema.Blob.OUT_OF_LINE);
    when(blob.getAs(HoodieSchema.Blob.EXTERNAL_REFERENCE)).thenReturn(reference);
    Class<?> type = Class.forName("org.apache.hudi.utilities.unstructured.embedding.prep.SourcePrefetcher");
    Constructor<?> constructor = type.getDeclaredConstructor(BlobReader.class, long.class);
    constructor.setAccessible(true);
    try (AutoCloseable prefetch = (AutoCloseable) constructor.newInstance(source, 1024L)) {
      Method start = type.getDeclaredMethod("start", Row.class, long.class, long.class);
      Method take = type.getDeclaredMethod("take", Row.class);
      start.setAccessible(true);
      take.setAccessible(true);
      invoke(start, prefetch, row, 1L, 1024L);
      return (Option<byte[]>) invoke(take, prefetch, row);
    }
  }

  private static Object invoke(Method method, Object receiver, Object... arguments) throws Exception {
    try {
      return method.invoke(receiver, arguments);
    } catch (InvocationTargetException wrapper) {
      if (wrapper.getCause() instanceof Error) {
        throw (Error) wrapper.getCause();
      }
      throw (Exception) wrapper.getCause();
    }
  }

  private static ReadView view(String kind, FailingBlob source) throws Exception {
    if ("image".equals(kind)) {
      SeekableBlobImageInputStream stream = new SeekableBlobImageInputStream(source, 4);
      return new ReadView(stream, stream::read);
    }
    Class<?> type = Class.forName("org.apache.hudi.utilities.unstructured.embedding.video.BlockBufferedBlob");
    Constructor<?> constructor = type.getDeclaredConstructor(SeekableBlob.class, int.class);
    constructor.setAccessible(true);
    SeekableBlob blob = (SeekableBlob) constructor.newInstance(source, 4);
    return new ReadView(blob, () -> {
      byte[] one = new byte[1];
      return blob.read(one, 0, 1) > 0 ? one[0] : -1;
    });
  }

  @FunctionalInterface
  private interface Read {
    int read() throws Exception;
  }

  private static final class ReadView implements AutoCloseable {
    private final Closeable owner;
    private final Read read;

    private ReadView(Closeable owner, Read read) {
      this.owner = owner;
      this.read = read;
    }

    int read() throws Exception {
      return read.read();
    }

    @Override
    public void close() throws IOException {
      owner.close();
    }
  }

  private static final class FailingBlob implements SeekableBlob {
    private final Exception failure;
    private final boolean partial;
    private long pos;
    private int reads;
    private int closes;

    private FailingBlob(Exception failure, boolean partial) {
      this.failure = failure;
      this.partial = partial;
    }

    @Override
    public long length() {
      return 4;
    }

    @Override
    public long getPos() {
      return pos;
    }

    @Override
    public void seek(long position) {
      pos = position;
    }

    @Override
    public int read(byte[] bytes, int offset, int len) throws IOException {
      reads++;
      if (reads == (partial ? 2 : 1)) {
        if (failure instanceof IOException) {
          throw (IOException) failure;
        }
        throw (RuntimeException) failure;
      }
      int count = (int) Math.min(partial && reads == 1 ? 1 : len, length() - pos);
      if (count <= 0) {
        return -1;
      }
      java.util.Arrays.fill(bytes, offset, offset + count, (byte) 7);
      pos += count;
      return count;
    }

    @Override
    public void close() {
      closes++;
    }
  }
}
