/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hudi.parquet.io;

import org.apache.hudi.common.util.Option;

import org.apache.parquet.io.OutputFile;
import org.apache.parquet.io.PositionOutputStream;

import java.io.IOException;

/**
 * Delegating {@link OutputFile} that records the stream position, which is the file length, when parquet closes
 * the stream after writing the footer.
 */
public class SizeTrackingOutputFile implements OutputFile {
  private final OutputFile delegate;
  private Option<Long> closedLength = Option.empty();

  public SizeTrackingOutputFile(OutputFile delegate) {
    this.delegate = delegate;
  }

  /**
   * Returns the length of the file once parquet has closed its stream, empty before that.
   */
  public Option<Long> getClosedLength() {
    return closedLength;
  }

  @Override
  public PositionOutputStream create(long blockSizeHint) throws IOException {
    return new SizeTrackingOutputStream(delegate.create(blockSizeHint));
  }

  @Override
  public PositionOutputStream createOrOverwrite(long blockSizeHint) throws IOException {
    return new SizeTrackingOutputStream(delegate.createOrOverwrite(blockSizeHint));
  }

  @Override
  public boolean supportsBlockSize() {
    return delegate.supportsBlockSize();
  }

  @Override
  public long defaultBlockSize() {
    return delegate.defaultBlockSize();
  }

  @Override
  public String getPath() {
    return delegate.getPath();
  }

  private class SizeTrackingOutputStream extends PositionOutputStream {
    private final PositionOutputStream out;

    SizeTrackingOutputStream(PositionOutputStream out) {
      this.out = out;
    }

    @Override
    public long getPos() throws IOException {
      return out.getPos();
    }

    @Override
    public void write(int b) throws IOException {
      out.write(b);
    }

    @Override
    public void write(byte[] b, int off, int len) throws IOException {
      out.write(b, off, len);
    }

    @Override
    public void flush() throws IOException {
      out.flush();
    }

    @Override
    public void close() throws IOException {
      long length = out.getPos();
      out.close();
      closedLength = Option.of(length);
    }
  }
}
