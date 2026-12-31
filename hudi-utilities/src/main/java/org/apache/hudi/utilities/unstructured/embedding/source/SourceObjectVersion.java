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

import org.apache.hudi.io.SeekableDataInputStream;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.StoragePathInfo;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.Objects;

/** The whole-object status checked before a source read, retained through that read's completion. */
final class SourceObjectVersion {
  private final StoragePath path;
  private final StoragePathInfo info;

  private SourceObjectVersion(StoragePath path, StoragePathInfo info) {
    this.path = path;
    this.info = info;
  }

  static SourceObjectVersion read(HoodieStorage storage, StoragePath path) throws IOException {
    return new SourceObjectVersion(path, storage.getVersionedPathInfo(path));
  }

  void checkListed(long listedTime, long listedLength) throws BlobSourceChangedException {
    if (info.getLength() != listedLength || (listedTime > 0 && info.getModificationTime() != listedTime)) {
      throw new BlobSourceChangedException("Source object " + path + " changed since it was listed: expected mtime="
          + listedTime + ", size=" + listedLength + "; found mtime=" + info.getModificationTime() + ", size=" + info.getLength());
    }
  }

  void recheck(HoodieStorage storage) throws IOException {
    StoragePathInfo after = storage.getVersionedPathInfo(path);
    // Without a content version, an equal-size overwrite inside one mtime tick remains undetectable on older connectors.
    if (info.getLength() != after.getLength() || info.getModificationTime() != after.getModificationTime()
        || !Objects.equals(info.getContentVersion(), after.getContentVersion())) {
      throw new BlobSourceChangedException("Source object " + path + " changed while it was read");
    }
  }

  SeekableDataInputStream open(HoodieStorage storage, int bufferSize, long readahead) throws IOException {
    SeekableDataInputStream delegate = storage.openSeekable(path, bufferSize, info, readahead);
    CheckedInputStream checked = new CheckedInputStream(delegate, storage);
    return new SeekableDataInputStream(checked) {
      @Override
      public long getPos() throws IOException {
        return delegate.getPos();
      }

      @Override
      public void seek(long position) throws IOException {
        delegate.seek(position);
        checked.verified = false;
      }
    };
  }

  private final class CheckedInputStream extends FilterInputStream {
    private final HoodieStorage storage;
    private boolean verified;

    private CheckedInputStream(InputStream input, HoodieStorage storage) {
      super(input);
      this.storage = storage;
    }

    private void verify() throws IOException {
      if (!verified) {
        recheck(storage);
        verified = true;
      }
    }

    @Override
    public int read() throws IOException {
      int value = in.read();
      if (value < 0) {
        verify();
      } else {
        verified = false;
      }
      return value;
    }

    @Override
    public int read(byte[] bytes, int offset, int count) throws IOException {
      int read = in.read(bytes, offset, count);
      if (read < 0) {
        verify();
      } else if (read > 0) {
        verified = false;
      }
      return read;
    }

    @Override
    public void close() throws IOException {
      try (InputStream closing = in) {
        verify();
      }
    }
  }
}
