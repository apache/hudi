/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hudi.table.format.cdc;

import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.util.ValidationUtils;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.common.util.collection.ExternalSpillableMap;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.table.format.FormatUtils;
import org.apache.hudi.table.format.mor.MergeOnReadInputSplit;

import lombok.Getter;
import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.RowKind;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Function;

import static org.apache.hudi.common.util.CloseableUtils.closeSuppressing;
import static org.apache.hudi.hadoop.utils.HoodieInputFormatUtils.HOODIE_RECORD_KEY_COL_POS;

/**
 * Manages serialized before/after image snapshots for a CDC file group, cached by instant time.
 *
 * <p>At most two versions (before and after) are kept in memory at once; older entries are
 * evicted and spilled to disk via {@link ExternalSpillableMap}.
 *
 * <p>The split reader uses the manager on one thread, so it can reuse the serialization buffer.
 */
public class CdcImageManager implements AutoCloseable {
  private static final int INITIAL_BUFFER_SIZE = 4096;
  private static final int MAX_RETAINED_BUFFER_SIZE = 1024 * 1024;

  @Getter
  private final HoodieWriteConfig writeConfig;
  private final RowType rowType;
  private final Function<MergeOnReadInputSplit, ClosableIterator<RowData>> splitIteratorFunc;
  private final Map<String, ExternalSpillableMap<String, byte[]>> cache;
  private RowDataSerializer serializer;
  private DataOutputSerializer imageBuffer;

  public CdcImageManager(
      RowType rowType,
      HoodieWriteConfig writeConfig,
      Function<MergeOnReadInputSplit, ClosableIterator<RowData>> splitIteratorFunc) {
    this.rowType = rowType;
    this.writeConfig = writeConfig;
    this.splitIteratorFunc = splitIteratorFunc;
    this.cache = new TreeMap<>();
  }

  public ExternalSpillableMap<String, byte[]> getOrLoadImages(
      long maxCompactionMemoryInBytes,
      FileSlice fileSlice) throws IOException {
    final String instant = fileSlice.getBaseInstantTime();
    if (cache.containsKey(instant)) {
      return cache.get(instant);
    }
    // evict the earliest version when more than two are cached (keep before & after)
    if (cache.size() > 1) {
      String oldest = cache.keySet().iterator().next();
      cache.remove(oldest).close();
    }
    ExternalSpillableMap<String, byte[]> images = loadImageRecords(maxCompactionMemoryInBytes, fileSlice);
    cache.put(instant, images);
    return images;
  }

  private ExternalSpillableMap<String, byte[]> loadImageRecords(
      long maxCompactionMemoryInBytes,
      FileSlice fileSlice) throws IOException {
    MergeOnReadInputSplit inputSplit = CdcIterators.fileSlice2Split(
        writeConfig.getBasePath(), fileSlice, maxCompactionMemoryInBytes);
    ExternalSpillableMap<String, byte[]> imageRecordsMap =
        FormatUtils.spillableMap(writeConfig, maxCompactionMemoryInBytes, getClass().getSimpleName());
    try (ClosableIterator<RowData> itr = splitIteratorFunc.apply(inputSplit)) {
      while (itr.hasNext()) {
        RowData row = itr.next();
        String recordKey = row.getString(HOODIE_RECORD_KEY_COL_POS).toString();
        imageRecordsMap.put(recordKey, serializeImageRecord(row));
      }
    } catch (IOException | RuntimeException | Error e) {
      closeSuppressing(imageRecordsMap, e);
      throw e;
    }
    return imageRecordsMap;
  }

  public RowData getImageRecord(
      String recordKey,
      Map<String, byte[]> imageCache,
      RowKind rowKind) {
    byte[] bytes = imageCache.get(recordKey);
    ValidationUtils.checkState(bytes != null,
        () -> "Key " + recordKey + " does not exist in current file group image");
    try {
      RowData row = getSerializer().deserialize(new BytesArrayInputView(bytes));
      row.setRowKind(rowKind);
      return row;
    } catch (IOException e) {
      throw new HoodieException("Failed to deserialize image record for key: " + recordKey, e);
    }
  }

  public void updateImageRecord(
      String recordKey,
      Map<String, byte[]> imageCache,
      RowData row) {
    try {
      imageCache.put(recordKey, serializeImageRecord(row));
    } catch (IOException e) {
      throw new HoodieException("Failed to serialize image record for key: " + recordKey, e);
    }
  }

  private byte[] serializeImageRecord(RowData row) throws IOException {
    if (imageBuffer == null) {
      imageBuffer = new DataOutputSerializer(INITIAL_BUFFER_SIZE);
    }
    byte[] bytes = null;
    try {
      getSerializer().serialize(row, imageBuffer);
      // Each cache entry must own its bytes across subsequent writes.
      bytes = imageBuffer.getCopyOfBuffer();
      return bytes;
    } finally {
      if (bytes == null || bytes.length > MAX_RETAINED_BUFFER_SIZE) {
        // Flink's binary row writer can grow even if conversion fails before writing to imageBuffer.
        imageBuffer = null;
        serializer = null;
      } else if (imageBuffer.getSharedBuffer().length > MAX_RETAINED_BUFFER_SIZE) {
        // Flink can double the capacity past the limit even when the image itself fits.
        imageBuffer = new DataOutputSerializer(bytes.length);
      } else {
        imageBuffer.clear();
      }
    }
  }

  private RowDataSerializer getSerializer() {
    if (serializer == null) {
      serializer = new RowDataSerializer(rowType);
    }
    return serializer;
  }

  public RowData removeImageRecord(
      String recordKey,
      Map<String, byte[]> imageCache) {
    byte[] bytes = imageCache.remove(recordKey);
    if (bytes == null) {
      return null;
    }
    try {
      return getSerializer().deserialize(new BytesArrayInputView(bytes));
    } catch (IOException e) {
      throw new HoodieException("Failed to deserialize image record for key: " + recordKey, e);
    }
  }

  @Override
  public void close() {
    RuntimeException failure = null;
    try {
      for (ExternalSpillableMap<String, byte[]> spillableMap : cache.values()) {
        try {
          spillableMap.close();
        } catch (RuntimeException e) {
          if (failure == null) {
            failure = e;
          } else {
            failure.addSuppressed(e);
          }
        }
      }
    } finally {
      cache.clear();
      imageBuffer = null;
      serializer = null;
    }
    if (failure != null) {
      throw failure;
    }
  }

  static final class BytesArrayInputView extends DataInputStream implements DataInputView {
    BytesArrayInputView(byte[] data) {
      super(new ByteArrayInputStream(data));
    }

    @Override
    public void skipBytesToRead(int numBytes) throws IOException {
      while (numBytes > 0) {
        int skipped = skipBytes(numBytes);
        if (skipped == 0) {
          throw new EOFException("Could not skip " + numBytes + " remaining bytes");
        }
        numBytes -= skipped;
      }
    }
  }
}
