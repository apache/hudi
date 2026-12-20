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

package org.apache.hudi.table.lookup;

import org.apache.hudi.common.serialization.CustomSerializer;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.common.util.collection.RocksDBDAO;

import com.fasterxml.jackson.core.io.NumberOutput;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.flink.table.data.RowData;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Off-heap {@link LookupCache} backed by RocksDB.
 *
 * <p>Data is stored on disk / in the OS page cache, keeping JVM heap usage minimal. Each lookup
 * key maps to one or more full dimension-table rows. Each compound RocksDB key consists of the
 * lookup key's byte length, the serialized key, and a decimal row counter. The length keeps
 * distinct lookup keys in separate prefix scans. The decimal suffix preserves the iteration
 * order of rows sharing a key.
 *
 * <p>Keys are serialized with Flink's {@link TypeSerializer} for the key {@link
 * org.apache.flink.table.types.logical.RowType}, and values (full rows) are serialized with the
 * row-level {@link TypeSerializer}. The raw bytes are stored as-is in RocksDB via a
 * pass-through {@link CustomSerializer} — no additional Java-serialization overhead.
 */
@Slf4j
public class RocksDBLookupCache implements LookupCache {

  private static final String COLUMN_FAMILY = "lookup_cache";

  private final TypeSerializer<RowData> keySerializer;
  private final TypeSerializer<RowData> rowSerializer;
  private final String rocksDbBasePath;

  /** Reusable serialization buffer — single-threaded use only. */
  private final DataOutputSerializer keyOutputBuffer = new DataOutputSerializer(64);
  // A signed long needs at most 19 decimal digits and a minus sign.
  private final byte[] counterBuffer = new byte[20];
  private final DataOutputSerializer rowOutputBuffer = new DataOutputSerializer(256);
  private final DataInputDeserializer rowInputBuffer = new DataInputDeserializer();

  private RocksDBDAO rocksDBDAO;
  private long rowCounter;
  private final WriteBuffer writeBuffer = new WriteBuffer();

  public RocksDBLookupCache(
      TypeSerializer<RowData> keySerializer,
      TypeSerializer<RowData> rowSerializer,
      String rocksDbBasePath) {
    this.keySerializer = keySerializer;
    this.rowSerializer = rowSerializer;
    this.rocksDbBasePath = rocksDbBasePath;
    this.rocksDBDAO = createDAO();
  }

  @Override
  public boolean supportsRowReuse() {
    return true;
  }

  @Override
  public void addRow(RowData key, RowData row) throws IOException {
    serializeKeyPrefix(key);
    int counterLength = NumberOutput.outputLong(rowCounter++, counterBuffer, 0);
    keyOutputBuffer.write(counterBuffer, 0, counterLength);
    writeBuffer.add(rocksDBDAO, keyOutputBuffer.getCopyOfBuffer(), serializeRow(row));
  }

  @Override
  public void flush() {
    writeBuffer.flush(rocksDBDAO);
  }

  @Override
  @Nullable
  public List<RowData> getRows(RowData key) throws IOException {
    flush();
    serializeKeyPrefix(key);
    List<RowData> result = new ArrayList<>();
    rocksDBDAO.<byte[], IOException>prefixSearchValues(COLUMN_FAMILY, keyOutputBuffer.getCopyOfBuffer(),
        bytes -> result.add(deserializeRow(bytes)));
    return result.isEmpty() ? null : result;
  }

  @Override
  public void clear() {
    close();
    rocksDBDAO = createDAO();
    rowCounter = 0L;
    log.debug("RocksDB lookup cache cleared and reinitialized at {}", rocksDbBasePath);
  }

  @Override
  public void close() {
    writeBuffer.clear();
    if (rocksDBDAO != null) {
      rocksDBDAO.close();
      rocksDBDAO = null;
    }
  }

  // -------------------------------------------------------------------------
  //  Internals
  // -------------------------------------------------------------------------

  private RocksDBDAO createDAO() {
    ConcurrentHashMap<String, CustomSerializer<?>> serializers = new ConcurrentHashMap<>();
    serializers.put(COLUMN_FAMILY, new PassThroughSerializer());
    RocksDBDAO dao = new RocksDBDAO("hudi-lookup", rocksDbBasePath, serializers);
    dao.addColumnFamily(COLUMN_FAMILY);
    return dao;
  }

  private void serializeKeyPrefix(RowData key) throws IOException {
    keyOutputBuffer.clear();
    keyOutputBuffer.skipBytesToWrite(Integer.BYTES);
    keySerializer.serialize(key, keyOutputBuffer);
    keyOutputBuffer.writeIntUnsafe(keyOutputBuffer.length() - Integer.BYTES, 0);
  }

  private byte[] serializeRow(RowData row) throws IOException {
    rowOutputBuffer.clear();
    rowSerializer.serialize(row, rowOutputBuffer);
    return rowOutputBuffer.getCopyOfBuffer();
  }

  private RowData deserializeRow(byte[] bytes) throws IOException {
    rowInputBuffer.setBuffer(bytes);
    return rowSerializer.deserialize(rowInputBuffer);
  }

  /**
   * Pending serialized writes and their byte count, reset together after a successful flush
   * or when the cache is discarded.
   */
  private static class WriteBuffer {
    private static final int MAX_ROWS = 1024;
    private static final int MAX_BYTES = 1024 * 1024;

    private final List<Pair<byte[], byte[]>> entries = new ArrayList<>();
    private long sizeInBytes;

    private void add(RocksDBDAO dao, byte[] key, byte[] value) {
      entries.add(Pair.of(key, value));
      sizeInBytes += key.length + (long) value.length;
      if (entries.size() >= MAX_ROWS || sizeInBytes >= MAX_BYTES) {
        flush(dao);
      }
    }

    private void flush(RocksDBDAO dao) {
      if (!entries.isEmpty()) {
        dao.writeBatch(batch -> entries.forEach(
            entry -> dao.putRawKeyInBatch(batch, COLUMN_FAMILY, entry.getKey(), entry.getValue())));
        clear();
      }
    }

    private void clear() {
      entries.clear();
      sizeInBytes = 0;
    }
  }

  /**
   * A {@link CustomSerializer} that treats the serialized form as the raw byte array itself,
   * bypassing Java object serialization overhead. Used to store pre-serialized Flink
   * {@link RowData} bytes directly in RocksDB.
   */
  private static class PassThroughSerializer implements CustomSerializer<byte[]> {
    private static final long serialVersionUID = 1L;

    @Override
    public byte[] serialize(byte[] input) {
      return input;
    }

    @Override
    public byte[] deserialize(byte[] bytes) {
      return bytes;
    }
  }
}
