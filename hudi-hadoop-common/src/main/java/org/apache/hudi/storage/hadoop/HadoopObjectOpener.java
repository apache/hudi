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

package org.apache.hudi.storage.hadoop;

import org.apache.hudi.exception.ExceptionUtil;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.io.SeekableDataInputStream;
import org.apache.hudi.io.hadoop.HadoopSeekableDataInputStream;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.StoragePathInfo;

import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.UncheckedIOException;
import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

import static org.apache.hudi.hadoop.fs.HadoopFSUtils.convertToHadoopPath;

/**
 * Opens a stored object for reading through its Hadoop file system, using what the caller already knows about it:
 * <ul>
 *   <li>its length: on S3A the object is opened through {@code FileSystem#openFile} with an {@code S3AFileStatus} of that
 *       length, so S3A does not send its own HEAD request before the first GET. Without a checked status, every other file
 *       system, and a Hadoop without that API, gets the plain {@code FileSystem#open};</li>
 *   <li>a read-ahead: set on the opened stream when the stream takes one ({@code CanSetReadahead}, as S3A's does), so a
 *       reader that seeks reads that many bytes per request instead of the file system's default.</li>
 * </ul>
 * A checked status is passed to the public openFile builder on any connector that supports it, retaining available
 * conditional-read metadata. A failure to open is the {@link HoodieIOException}
 * {@link HoodieHadoopStorage#openSeekable(StoragePath, int, boolean)} throws, so callers classify both alike.
 *
 * <p>This module compiles against Hadoop 2, which has neither {@code openFile} nor {@code S3AFileStatus}; both are reached
 * reflectively, and a missing method, class or constructor falls back to the plain open.
 */
final class HadoopObjectOpener {

  private static final Logger LOG = LoggerFactory.getLogger(HadoopObjectOpener.class);
  static final String S3A_FILE_SYSTEM = "org.apache.hadoop.fs.s3a.S3AFileSystem";
  static final String S3A_FILE_STATUS = "org.apache.hadoop.fs.s3a.S3AFileStatus";
  /** The standard openFile length option (Hadoop 3.3.5+); older S3A ignores it and relies on the file status. */
  static final String OPENFILE_LENGTH = "fs.option.openfile.length";

  private static final OpenFileApi OPEN_FILE_API = OpenFileApi.load();

  private HadoopObjectOpener() {
  }

  /**
   * Opens {@code path} for random access.
   *
   * @param knownInfo the info of the object when the caller has it (its length from a listing, or the status
   *                  {@link HoodieHadoopStorage#getVersionedPathInfo} returned), else null
   * @param readaheadBytes the read-ahead to set on the stream, or 0 to keep the file system's
   */
  static SeekableDataInputStream open(FileSystem fs, StoragePath path, int bufferSize, StoragePathInfo knownInfo,
                                      long readaheadBytes) throws IOException {
    Path hadoopPath = convertToHadoopPath(path);
    FSDataInputStream in;
    try {
      in = openWithStatus(OPEN_FILE_API, fs, hadoopPath, knownInfo, bufferSize);
      if (in == null) {
        in = fs.open(hadoopPath, bufferSize);
      }
    } catch (IOException e) {
      // the wrapping of HadoopFSUtils#getFSDataInputStream, so a failure reads like one of the plain open
      throw new HoodieIOException(String.format("Exception creating input stream from file: %s", path), e);
    }
    try {
      if (readaheadBytes > 0) {
        setReadahead(in, readaheadBytes);
      }
      return new HadoopSeekableDataInputStream(in);
    } catch (RuntimeException | Error failure) {
      try {
        in.close();
      } catch (IOException | RuntimeException | Error closeFailure) {
        if (closeFailure != failure) {
          failure.addSuppressed(closeFailure);
        }
      }
      throw failure;
    }
  }

  private static void setReadahead(FSDataInputStream in, long readaheadBytes) {
    try {
      in.setReadahead(readaheadBytes);
    } catch (IOException | RuntimeException e) {
      ExceptionUtil.rethrowJvmFailure(e);
      // a stream without read-ahead (a local file: UnsupportedOperationException) reads as it always has
      LOG.debug("Stream does not take a read-ahead of {} bytes", readaheadBytes, e);
    }
  }

  /**
   * Opens {@code path} with a file status, or returns null when the plain open serves it: with the status the storage returned, on
   * any connector; else on S3A with the known length, which saves its HEAD. A length of 0 or less is an unknown one: S3A reads
   * nothing past the length it is given, and callers hold such lengths as placeholders.
   */
  static FSDataInputStream openWithStatus(OpenFileApi api, FileSystem fs, Path path, StoragePathInfo knownInfo, int bufferSize) throws IOException {
    FileStatus status = knownInfo instanceof HadoopStoragePathInfo ? ((HadoopStoragePathInfo) knownInfo).getFileStatus() : null;
    boolean s3a = isS3A(fs.getClass());
    if (status == null && (!s3a || knownInfo == null || knownInfo.getLength() <= 0)) {
      return null;
    }
    if (!api.available()) {
      if (s3a) {
        warnOnce("this Hadoop has no FileSystem#openFile");
      }
      return null;
    }
    if (status == null) {
      status = s3aStatus(fs, path, knownInfo.getLength());
      if (status == null) {
        warnOnce("no S3AFileStatus could be built");
        return null;
      }
    }
    return api.open(fs, path, status, status.getLen(), bufferSize);
  }

  private static volatile boolean warned;

  /** Once per JVM: the plain open serves the object, with a status request on S3A and no check that its content is unchanged. */
  private static void warnOnce(String why) {
    if (!warned) {
      warned = true;
      LOG.warn("Stored objects are opened without their known file status: {}", why);
    }
  }

  static boolean isS3A(Class<?> fileSystemClass) {
    for (Class<?> c = fileSystemClass; c != null; c = c.getSuperclass()) {
      if (S3A_FILE_SYSTEM.equals(c.getName())) {
        return true;
      }
    }
    return false;
  }

  /** An S3AFileStatus of the object: its length and path, no etag or version (S3A then takes them from the first GET). */
  private static FileStatus s3aStatus(FileSystem fs, Path path, long length) {
    return s3aStatus(fs.getClass().getClassLoader(), S3A_FILE_STATUS, fs, path, length);
  }

  /**
   * {@link #s3aStatus(FileSystem, Path, long)} with the status class named and loaded explicitly: a class or constructor that is
   * absent is an optional API missing (null, the caller falls back); a JVM failure while constructing or initializing it is not.
   */
  static FileStatus s3aStatus(ClassLoader loader, String statusClassName, FileSystem fs, Path path, long length) {
    Constructor<?> constructor;
    try {
      Class<?> statusClass = Class.forName(statusClassName, false, loader);
      constructor = statusClass.getConstructor(long.class, long.class, Path.class, long.class, String.class,
          String.class, String.class);
    } catch (ReflectiveOperationException | RuntimeException | LinkageError e) {
      if (!(e instanceof LinkageError)) {
        ExceptionUtil.rethrowJvmFailure(e);
      }
      LOG.debug("No S3AFileStatus for {}; opening it with a status request", path, e);
      return null;
    }
    try {
      // Initialize only during invocation: a constructor or initializer failure is not an absent optional API.
      Path qualified = fs.makeQualified(path);
      return (FileStatus) constructor.newInstance(length, 0L, qualified, fs.getDefaultBlockSize(qualified), null, null, null);
    } catch (ReflectiveOperationException | RuntimeException | LinkageError e) {
      ExceptionUtil.rethrowJvmFailure(e);
      LOG.debug("Cannot construct S3AFileStatus for {}; opening it with a status request", path, e);
      return null;
    }
  }

  /** The Hadoop 3 {@code openFile} builder, reached reflectively. */
  static final class OpenFileApi {
    private final Method openFile;
    private final Method withFileStatus;
    private final Method opt;
    private final Method build;

    private OpenFileApi(Method openFile, Method withFileStatus, Method opt, Method build) {
      this.openFile = openFile;
      this.withFileStatus = withFileStatus;
      this.opt = opt;
      this.build = build;
    }

    static OpenFileApi load() {
      try {
        Method openFile = FileSystem.class.getMethod("openFile", Path.class);
        Class<?> builder = openFile.getReturnType();
        return new OpenFileApi(openFile, builder.getMethod("withFileStatus", FileStatus.class),
            builder.getMethod("opt", String.class, String.class), builder.getMethod("build"));
      } catch (NoSuchMethodException | RuntimeException | LinkageError e) {
        if (!(e instanceof LinkageError)) {
          ExceptionUtil.rethrowJvmFailure(e);
        }
        return new OpenFileApi(null, null, null, null);
      }
    }

    boolean available() {
      return openFile != null;
    }

    FSDataInputStream open(FileSystem fs, Path path, FileStatus status, long length, int bufferSize) throws IOException {
      Object future;
      try {
        Object builder = openFile.invoke(fs, path);
        builder = withFileStatus.invoke(builder, status);
        builder = opt.invoke(builder, OPENFILE_LENGTH, Long.toString(length));
        builder = opt.invoke(builder, "fs.option.openfile.buffer.size", Integer.toString(bufferSize));
        future = build.invoke(builder);
      } catch (InvocationTargetException e) {
        return openFailure(e, path);
      } catch (IllegalAccessException | RuntimeException e) {
        ExceptionUtil.rethrowJvmFailure(e);
        warnOnce("openFile is not callable (" + e + ")");
        return null;
      }
      return await((CompletableFuture<?>) future, path);
    }

    /**
     * The opened stream, or null for an open the plain open then serves ({@link #openFailure}); Hadoop's own unwrapping
     * (FutureIO#awaitFuture) is followed otherwise.
     */
    private static FSDataInputStream await(CompletableFuture<?> future, Path path) throws IOException {
      try {
        return (FSDataInputStream) future.get();
      } catch (InterruptedException e) {
        // The backend may finish opening after this task stops waiting. Cancelling its future could discard that stream.
        future.whenComplete((opened, failure) -> {
          if (opened instanceof FSDataInputStream) {
            try {
              ((FSDataInputStream) opened).close();
            } catch (IOException | RuntimeException closeFailure) {
              LOG.warn("Cannot close an abandoned stored-object stream for {}", path, closeFailure);
            }
          }
        });
        Thread.currentThread().interrupt();
        InterruptedIOException interrupted = new InterruptedIOException("Interrupted while opening a stored object");
        interrupted.initCause(e);
        throw interrupted;
      } catch (ExecutionException e) {
        return openFailure(e, path);
      }
    }

    /**
     * Unwraps a failed open, whether the builder threw or its future failed: rethrows the cause, or returns null (after a
     * warning) when the connector refused the arguments or does not support the call, which the plain open then serves.
     */
    private static FSDataInputStream openFailure(Exception e, Path path) throws IOException {
      ExceptionUtil.rethrowJvmFailure(e);
      Throwable cause = e.getCause();
      while ((cause instanceof CompletionException || cause instanceof ExecutionException)
          && cause.getCause() != null) {
        cause = cause.getCause();
      }
      if (cause instanceof UncheckedIOException) {
        throw ((UncheckedIOException) cause).getCause();
      }
      if (cause instanceof IOException) {
        throw (IOException) cause;
      }
      if (cause instanceof IllegalArgumentException || cause instanceof UnsupportedOperationException) {
        warnOnce("openFile refused the file status of " + path + " (" + cause + ")");
        return null;
      }
      if (cause instanceof RuntimeException) {
        throw (RuntimeException) cause;
      }
      if (cause instanceof Error) {
        throw (Error) cause;
      }
      throw new IOException(cause);
    }
  }
}
