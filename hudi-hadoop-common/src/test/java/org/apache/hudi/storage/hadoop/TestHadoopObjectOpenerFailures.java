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

package org.apache.hudi.storage.hadoop;

import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.StoragePathInfo;

import net.bytebuddy.ByteBuddy;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.FilterFileSystem;
import org.apache.hadoop.fs.LocalFileSystem;
import org.apache.hadoop.fs.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.SocketTimeoutException;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

/** An open with a known status may fall back to the plain open after ordinary failures, but never erases a JVM failure. */
class TestHadoopObjectOpenerFailures {

  private static final Path OBJECT = new Path("file:///test/object");

  @ParameterizedTest
  @ValueSource(ints = {-1, 0, 1, 2})
  void reflectiveBuilderPreservesSynchronousAndWrappedJvmFailures(int form) throws Exception {
    LinkageError fatal = new LinkageError("builder runtime unavailable");
    Throwable failure = form < 0 ? fatal : wrapped(fatal, form);
    FakeBuilder builder = new FakeBuilder(failure);
    assertSame(fatal, assertThrows(LinkageError.class, () -> api().open(new FakeFileSystem(builder),
        new Path("file:///test/object"), new FileStatus(), 4, 4096)));
  }

  @Test
  void reflectiveBuilderKeepsUnsupportedApiFallbackAndIoFailure() throws Exception {
    assertNull(api().open(new FakeFileSystem(new FakeBuilder(new IllegalArgumentException("unsupported status"))),
        new Path("file:///test/object"), new FileStatus(), 4, 4096));
    IOException failure = new IOException("object cannot be opened");
    assertSame(failure, assertThrows(IOException.class, () -> api().open(new FakeFileSystem(new FakeBuilder(failure)),
        new Path("file:///test/object"), new FileStatus(), 4, 4096)));
    assertNull(api().open(new FakeFileSystem(new FakeBuilder(new UnsupportedOperationException("no openFile"))),
        new Path("file:///test/object"), new FileStatus(), 4, 4096));
    IllegalStateException closed = new IllegalStateException("file system is closed");
    assertSame(closed, assertThrows(IllegalStateException.class, () -> api().open(new FakeFileSystem(new FakeBuilder(closed)),
        new Path("file:///test/object"), new FileStatus(), 4, 4096)));
    assertSame(failure, assertThrows(IOException.class, () -> api().open(
        new FakeFileSystem(new FakeBuilder(new UncheckedIOException(failure))), new Path("file:///test/object"), new FileStatus(), 4, 4096)));
  }

  @Test
  void asyncUnsupportedArgumentDoesNotHideSuppressedJvmFailure() throws Exception {
    LinkageError fatal = new LinkageError("async runtime unavailable");
    IllegalArgumentException wrapper = new IllegalArgumentException("unsupported status");
    wrapper.addSuppressed(fatal);
    assertSame(fatal, assertThrows(LinkageError.class, () -> await(wrapper)));
    assertNull(await(new IllegalArgumentException("ordinary unsupported status")));
  }

  @Test
  void readaheadPreservesJvmFailureAndOrdinaryUnsupportedControl() throws Exception {
    Method setter = HadoopObjectOpener.class.getDeclaredMethod("setReadahead", FSDataInputStream.class, long.class);
    setter.setAccessible(true);
    LinkageError fatal = new LinkageError("readahead runtime unavailable");
    FSDataInputStream broken = mock(FSDataInputStream.class);
    doThrow(wrapped(fatal, 1)).when(broken).setReadahead(1024L);
    assertSame(fatal, assertThrows(LinkageError.class, () -> invoke(setter, null, broken, 1024L)));
    FSDataInputStream unsupported = mock(FSDataInputStream.class);
    doThrow(new UnsupportedOperationException("readahead is unavailable")).when(unsupported).setReadahead(1024L);
    invoke(setter, null, unsupported, 1024L);
  }

  @Test
  void readaheadJvmFailureClosesTheOpenedStream() throws Exception {
    LinkageError fatal = new LinkageError("read-ahead runtime unavailable");
    FSDataInputStream stream = mock(FSDataInputStream.class);
    doThrow(fatal).when(stream).setReadahead(1024L);
    FakeFileSystem fs = new FakeFileSystem(new FakeBuilder(null));
    fs.stream = stream;
    assertSame(fatal, assertThrows(LinkageError.class, () -> HadoopObjectOpener.open(fs,
        new StoragePath("file:///test/object"), 4096, null, 1024)));
    verify(stream).close();
  }

  private static Exception wrapped(Error fatal, int form) {
    if (form == 0) {
      return new IOException("source read failed", fatal);
    }
    Exception wrapper = form == 1 ? new IllegalStateException("source read failed") : new SocketTimeoutException("read timed out");
    wrapper.addSuppressed(fatal);
    return wrapper;
  }

  private static HadoopObjectOpener.OpenFileApi api() throws Exception {
    Constructor<HadoopObjectOpener.OpenFileApi> constructor = HadoopObjectOpener.OpenFileApi.class
        .getDeclaredConstructor(Method.class, Method.class, Method.class, Method.class);
    constructor.setAccessible(true);
    return constructor.newInstance(FakeFileSystem.class.getMethod("startOpen", Path.class),
        FakeBuilder.class.getMethod("withFileStatus", FileStatus.class),
        FakeBuilder.class.getMethod("opt", String.class, String.class), FakeBuilder.class.getMethod("build"));
  }

  private static Object await(Throwable failure) throws Exception {
    CompletableFuture<FSDataInputStream> future = new CompletableFuture<>();
    future.completeExceptionally(failure);
    Method method = HadoopObjectOpener.OpenFileApi.class.getDeclaredMethod("await", CompletableFuture.class, Path.class);
    method.setAccessible(true);
    return invoke(method, null, future, new Path("file:///test/object"));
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

  public static class FakeFileSystem extends FilterFileSystem {
    private final FakeBuilder builder;
    private FSDataInputStream stream;

    public FakeFileSystem(FakeBuilder builder) {
      this.builder = builder;
    }

    @Override
    public FSDataInputStream open(Path path, int bufferSize) {
      return stream;
    }

    @Override
    public Path makeQualified(Path path) {
      return path;
    }

    @Override
    public long getDefaultBlockSize(Path path) {
      return 4096;
    }

    public FakeBuilder startOpen(Path path) {
      return builder;
    }
  }

  public static final class FakeBuilder {
    private final Throwable failure;
    private final FSDataInputStream opened = mock(FSDataInputStream.class);
    private FileStatus status;

    private FakeBuilder(Throwable failure) {
      this.failure = failure;
    }

    public FakeBuilder withFileStatus(FileStatus status) {
      this.status = status;
      return this;
    }

    public FakeBuilder opt(String key, String value) {
      return this;
    }

    public CompletableFuture<FSDataInputStream> build() throws IOException {
      if (failure instanceof Error) {
        throw (Error) failure;
      }
      if (failure instanceof IOException) {
        throw (IOException) failure;
      }
      if (failure instanceof RuntimeException) {
        throw (RuntimeException) failure;
      }
      return CompletableFuture.completedFuture(opened);
    }
  }

  /** Only S3A is opened with the length the caller knows, and only with a real one; everything else gets the plain open. */
  @Test
  void onlyS3aIsOpenedWithAKnownLength() throws Exception {
    assertFalse(HadoopObjectOpener.isS3A(LocalFileSystem.class));
    FakeBuilder other = new FakeBuilder(null);
    assertNull(HadoopObjectOpener.openWithStatus(api(), new FakeFileSystem(other), OBJECT, infoOfLength(4), 4096));
    assertNull(other.status);

    // the S3A classes are not on this classpath: named stand-ins, loaded together as the connector's are
    ClassLoader connector = new ByteBuddy().subclass(FakeFileSystem.class).name(HadoopObjectOpener.S3A_FILE_SYSTEM).make()
        .include(new ByteBuddy().subclass(ConstructibleStatus.class).name(HadoopObjectOpener.S3A_FILE_STATUS).make())
        .load(getClass().getClassLoader()).getLoaded().getClassLoader();
    Constructor<?> s3a = connector.loadClass(HadoopObjectOpener.S3A_FILE_SYSTEM).getConstructor(FakeBuilder.class);
    for (long length : new long[] {4, 0, -1}) {
      FakeBuilder builder = new FakeBuilder(null);
      FSDataInputStream opened = HadoopObjectOpener.openWithStatus(api(), (FileSystem) s3a.newInstance(builder), OBJECT,
          infoOfLength(length), 4096);
      assertSame(length > 0 ? builder.opened : null, opened);
      if (length > 0) {
        assertEquals(length, builder.status.getLen());
      } else {
        assertNull(builder.status, "a placeholder length would end the read at once: " + length);
      }
    }
  }

  /** The status a storage returned pins the read to that version, on any connector: the open gets that very status. */
  @Test
  void theStatusTheStorageReturnedIsPassedToTheOpen() throws Exception {
    FileStatus checked = new FileStatus(4, false, 1, 4096, 7, OBJECT);
    FakeBuilder builder = new FakeBuilder(null);
    assertSame(builder.opened,
        HadoopObjectOpener.openWithStatus(api(), new FakeFileSystem(builder), OBJECT, new HadoopStoragePathInfo(checked), 4096));
    assertSame(checked, builder.status);
  }

  private static StoragePathInfo infoOfLength(long length) {
    return new StoragePathInfo(new StoragePath(OBJECT.toString()), length, false, (short) 0, 0L, 0L);
  }

  private static FileStatus probe(ClassLoader loader, String statusClass) throws IOException {
    FileSystem local = FileSystem.getLocal(new Configuration());
    return HadoopObjectOpener.s3aStatus(loader, statusClass, local, new Path("file:///probe/object"), 4);
  }

  /** An absent status class or constructor is an optional API missing: the open falls back to a status request. */
  @Test
  void absentStatusClassOrConstructorFallsBack() throws IOException {
    ClassLoader loader = TestHadoopObjectOpenerFailures.class.getClassLoader();
    assertNull(probe(loader, "org.apache.hudi.absent.S3AFileStatus"));
    assertNull(probe(loader, StatusWithoutConstructor.class.getName()));
    // control: a status class with the S3A constructor is used
    assertEquals(4, probe(loader, ConstructibleStatus.class.getName()).getLen());
  }

  /** A class that cannot be linked while it is looked up (a missing dependency) is also the optional API missing. */
  @Test
  void statusClassLinkageFailureDuringLookupFallsBack() throws IOException {
    ClassLoader unlinkable = new ClassLoader(TestHadoopObjectOpenerFailures.class.getClassLoader()) {
      @Override
      protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
        if (name.equals("org.apache.hudi.unlinkable.S3AFileStatus")) {
          throw new NoClassDefFoundError("org/apache/hudi/unlinkable/Dependency (injected)");
        }
        return super.loadClass(name, resolve);
      }
    };
    assertNull(probe(unlinkable, "org.apache.hudi.unlinkable.S3AFileStatus"));
  }

  /** A JVM failure inside the status constructor is the round's failure, not a missing API. */
  @Test
  void statusConstructorJvmFailureIsNotFallback() {
    OutOfMemoryError thrown = assertThrows(OutOfMemoryError.class,
        () -> probe(TestHadoopObjectOpenerFailures.class.getClassLoader(), ThrowingStatus.class.getName()));
    assertEquals("status constructor (injected)", thrown.getMessage());
  }

  /** A status class whose initializer fails is not a missing API either: it is looked up uninitialized and fails when constructed. */
  @Test
  void statusInitializerFailureIsNotFallback() {
    // LinkageError: ExceptionInInitializerError on the first use in a JVM, NoClassDefFoundError on any later one
    assertThrows(LinkageError.class,
        () -> probe(TestHadoopObjectOpenerFailures.class.getClassLoader(), FailingInitializerStatus.class.getName()));
  }

  public static class StatusWithoutConstructor extends FileStatus {
  }

  public static class ConstructibleStatus extends FileStatus {
    public ConstructibleStatus(long length, long modificationTime, Path path, long blockSize, String eTag, String versionId,
                               String owner) {
      super(length, false, 1, blockSize, modificationTime, path);
    }
  }

  public static class ThrowingStatus extends FileStatus {
    public ThrowingStatus(long length, long modificationTime, Path path, long blockSize, String eTag, String versionId,
                          String owner) {
      throw new OutOfMemoryError("status constructor (injected)");
    }
  }

  public static class FailingInitializerStatus extends FileStatus {
    private static final int VALUE = fail();

    public FailingInitializerStatus(long length, long modificationTime, Path path, long blockSize, String eTag, String versionId,
                                    String owner) {
      super(length + VALUE, false, 1, blockSize, modificationTime, path);
    }

    private static int fail() {
      throw new IllegalStateException("status initializer (injected)");
    }
  }
}
