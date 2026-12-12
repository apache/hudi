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

package org.apache.hudi.io.vortex;

import dev.vortex.io.PooledReadable;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;

/**
 * A {@link PooledReadable} that reads a file through its Hadoop {@link FileSystem}.
 *
 * <p>Vortex reads with positional reads from many threads at the same time. {@link PooledReadable}
 * pools one input stream and reusable scratch array per concurrent read, opening a new stream only
 * when all open streams are in use.
 *
 * <p>This class uses only the Hadoop 2 stream API, and no Guava.
 */
public final class HoodieVortexReadable extends PooledReadable {

  private final Path path;
  private final FileSystem fs;

  private HoodieVortexReadable(String name, Path path, FileSystem fs, long length) {
    super(name, length);
    this.path = path;
    this.fs = fs;
  }

  /**
   * Opens a file for reading.
   *
   * @param conf   Hadoop configuration for the file system of the path
   * @param path   path of the file
   * @param length length of the file in bytes, or a negative value if it is not known. If the
   *               length is known, no metadata request is necessary.
   */
  public static HoodieVortexReadable open(Configuration conf, String path, long length) {
    Path file = new Path(path);
    try {
      FileSystem fs = file.getFileSystem(conf);
      long resolvedLength = length >= 0 ? length : fs.getFileStatus(file).getLen();
      return new HoodieVortexReadable(path, file, fs, resolvedLength);
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to open Vortex file " + path, e);
    }
  }

  @Override
  protected PositionalStream openStream() throws IOException {
    FSDataInputStream stream = fs.open(path);
    return new PositionalStream() {
      @Override
      public void readFully(long position, ByteBuffer buffer, ScratchBytes scratch) throws IOException {
        int length = buffer.remaining();
        if (buffer.hasArray()) {
          stream.readFully(position, buffer.array(), buffer.arrayOffset() + buffer.position(), length);
          buffer.position(buffer.position() + length);
          return;
        }

        byte[] target = scratch.bytes(length);
        stream.readFully(position, target, 0, length);
        buffer.put(target, 0, length);
      }

      @Override
      public void close() throws IOException {
        stream.close();
      }
    };
  }
}
