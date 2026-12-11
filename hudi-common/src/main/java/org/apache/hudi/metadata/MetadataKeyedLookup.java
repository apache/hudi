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

package org.apache.hudi.metadata;

import org.apache.hudi.common.avro.HoodieAvroReaderContext;
import org.apache.hudi.common.config.HoodieMemoryConfig;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.engine.HoodieReaderContext;
import org.apache.hudi.common.model.DeleteRecord;
import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.model.HoodieBaseFile;
import org.apache.hudi.common.model.HoodieFileFormat;
import org.apache.hudi.common.model.HoodieLogFile;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.log.HoodieMergedLogRecordReader;
import org.apache.hudi.common.table.log.InstantRange;
import org.apache.hudi.common.table.log.KeySpec;
import org.apache.hudi.common.table.log.block.HoodieDataBlock;
import org.apache.hudi.common.table.log.block.HoodieDeleteBlock;
import org.apache.hudi.common.table.log.block.HoodieHFileDataBlock;
import org.apache.hudi.common.table.log.block.HoodieLogBlock;
import org.apache.hudi.common.table.log.block.HoodieLogBlock.HeaderMetadataType;
import org.apache.hudi.common.table.log.block.HoodieNativeLogDataBlock;
import org.apache.hudi.common.table.read.BufferedRecord;
import org.apache.hudi.common.table.read.TableState;
import org.apache.hudi.common.table.read.buffer.HoodieFileGroupRecordBuffer;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.core.io.storage.HFileReaderFactory;
import org.apache.hudi.core.io.storage.HoodieAvroHFileReaderImplBase;
import org.apache.hudi.exception.HoodieMetadataException;
import org.apache.hudi.io.hfile.HFileReader;
import org.apache.hudi.io.hfile.KeyValue;
import org.apache.hudi.io.hfile.UTF8StringKey;
import org.apache.hudi.io.util.IOUtils;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StoragePath;

import org.apache.avro.generic.IndexedRecord;

import java.io.Closeable;
import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.apache.hudi.common.util.ConfigUtils.getIntWithAltKeys;
import static org.apache.hudi.common.util.StringUtils.fromUTF8Bytes;
import static org.apache.hudi.common.util.StringUtils.getUTF8Bytes;

/**
 * Point lookups of keys in one file slice of the metadata table, for a metadata partition whose
 * records merge by keeping the newest one. A lookup returns the value of the newest version of a
 * key as the bytes it is stored in, with the schema they were written with, and nothing for a
 * key whose newest version is a delete.
 *
 * <p>The base file and the data blocks of the log files are HFiles sorted by key, and each is
 * read with seeks that only move forward. The deletes of a log file are read whole. Which log blocks count, and in which order they merge,
 * is what the log scan of the file group reader decides: blocks of instants that are rolled back,
 * not committed or out of the instant range are not read. A key is looked for from the newest
 * source to the oldest, and the first source that has it decides: its value, or no value where
 * the source holds deletes.
 *
 * <p>The keys of consecutive lookups have to ascend in the order of their UTF-8 bytes. A lookup
 * is not thread-safe.
 */
public final class MetadataKeyedLookup implements Closeable {

  // The base file and the log blocks to read, from the newest to the oldest
  private final List<Source> sources = new ArrayList<>();
  private final Map<String, HoodieSchema> schemas = new HashMap<>();
  private final TypedProperties props;
  private KeyValue value;
  private HoodieSchema valueSchema;

  private MetadataKeyedLookup(TypedProperties props) {
    this.props = props;
  }

  /**
   * Opens a lookup over a file slice of the metadata table.
   *
   * @param latestInstantTime the instant of the metadata table the slice is read as of.
   * @param instantRange      the instants whose log blocks are read.
   * @param props             the properties of the readers of the files of the slice.
   */
  static MetadataKeyedLookup open(HoodieTableMetaClient metadataMetaClient,
                                  FileSlice fileSlice,
                                  String latestInstantTime,
                                  Option<InstantRange> instantRange,
                                  TypedProperties props) {
    MetadataKeyedLookup lookup = new MetadataKeyedLookup(props);
    HoodieStorage storage = metadataMetaClient.getStorage();
    if (fileSlice.getBaseFile().isPresent()) {
      HoodieBaseFile baseFile = fileSlice.getBaseFile().get();
      HFileReaderFactory.Builder reader = HFileReaderFactory.builder()
          .withStorage(storage).withProps(props).withPath(baseFile.getStoragePath());
      if (baseFile.getPathInfo() != null) {
        reader.withFileSize(baseFile.getPathInfo().getLength());
      }
      lookup.sources.add(new HFileSource(reader.build(), baseFile.getStoragePath(), null));
    }
    List<HoodieLogFile> logFiles = fileSlice.getLogFiles()
        .sorted(HoodieLogFile.getLogFileComparator()).collect(Collectors.toList());
    if (!logFiles.isEmpty()) {
      HoodieReaderContext<IndexedRecord> readerContext = new HoodieAvroReaderContext(
          storage.getConf(), metadataMetaClient.getTableConfig(), instantRange, Option.empty(), props);
      readerContext.setLatestCommitTime(latestInstantTime);
      // The scan hands the blocks to merge to the collector, the oldest first
      HoodieMergedLogRecordReader.<IndexedRecord>newBuilder()
          .withHoodieReaderContext(readerContext)
          .withStorage(storage)
          .withLogFiles(logFiles)
          .withReverseReader(false)
          .withBufferSize(getIntWithAltKeys(props, HoodieMemoryConfig.MAX_DFS_STREAM_BUFFER_SIZE))
          .withInstantRange(instantRange)
          .withPartition(fileSlice.getPartitionPath())
          .withRecordBuffer(lookup.new BlockCollector())
          .withTableState(TableState.fromMetaClient(metadataMetaClient))
          .build()
          .close();
    }
    Collections.reverse(lookup.sources);
    return lookup;
  }

  /**
   * Looks a key up, given as its UTF-8 bytes.
   *
   * @return whether the newest version of the key has a value, which the value getters then return.
   */
  public boolean seekTo(byte[] key) throws IOException {
    UTF8StringKey lookupKey = new UTF8StringKey(key);
    for (int i = 0; i < sources.size(); i++) {
      Source source = sources.get(i);
      if (source.seekTo(lookupKey)) {
        if (source.deletes) {
          return false;
        }
        HFileSource hfile = (HFileSource) source;
        value = hfile.reader.getKeyValue().get();
        valueSchema = hfile.schema(schemas);
        return true;
      }
    }
    return false;
  }

  /** The array that holds the bytes of the value of the last key found. */
  public byte[] getValueBytes() {
    return value.getBytes();
  }

  public int getValueOffset() {
    return value.getValueOffset();
  }

  public int getValueLength() {
    return value.getValueLength();
  }

  /**
   * The schema the value of the last key found was written with. Values written with the same
   * schema return the same object.
   */
  public HoodieSchema getValueSchema() {
    return valueSchema;
  }

  @Override
  public void close() throws IOException {
    closeAll(sources);
  }

  /** Closes each of them, and then throws the first failure of a close with the later ones suppressed. */
  static void closeAll(List<? extends Closeable> closeables) throws IOException {
    Exception failure = null;
    for (Closeable closeable : closeables) {
      try {
        closeable.close();
      } catch (IOException | RuntimeException e) {
        if (failure == null) {
          failure = e;
        } else {
          failure.addSuppressed(e);
        }
      }
    }
    if (failure instanceof IOException) {
      throw (IOException) failure;
    } else if (failure != null) {
      throw (RuntimeException) failure;
    }
  }

  /** A base file or a log block. */
  private abstract static class Source implements Closeable {
    // Whether a key of the source is a delete of the key
    final boolean deletes;

    Source(boolean deletes) {
      this.deletes = deletes;
    }

    /** Whether the source has the key, which is not smaller than the key of the seek before. */
    abstract boolean seekTo(UTF8StringKey key) throws IOException;
  }

  /** An HFile, opened by the first seek. */
  private static final class HFileSource extends Source {
    private final HFileReaderFactory readerFactory;
    private final StoragePath path;
    // The schema a log block states for its values, which those of a file are read from the file instead
    private final String statedSchema;
    private HFileReader reader;
    private boolean empty;
    private HoodieSchema schema;

    HFileSource(HFileReaderFactory readerFactory, StoragePath path, String statedSchema) {
      super(false);
      this.readerFactory = readerFactory;
      this.path = path;
      this.statedSchema = statedSchema;
    }

    @Override
    boolean seekTo(UTF8StringKey key) throws IOException {
      if (reader == null) {
        reader = readerFactory.createHFileReader();
        empty = !reader.seekTo();
      }
      return !empty && reader.seekTo(key) == HFileReader.SEEK_TO_FOUND;
    }

    HoodieSchema schema(Map<String, HoodieSchema> schemas) throws IOException {
      if (schema == null) {
        String writerSchema = statedSchema != null ? statedSchema : fromUTF8Bytes(
            reader.getMetaInfo(new UTF8StringKey(HoodieAvroHFileReaderImplBase.SCHEMA_KEY))
                .orElseThrow(() -> new HoodieMetadataException("No schema is stored in " + path)));
        schema = schemas.computeIfAbsent(writerSchema, HoodieSchema::parse);
      }
      return schema;
    }

    @Override
    public void close() throws IOException {
      if (reader != null) {
        reader.close();
      }
    }
  }

  /**
   * The keys a delete block or a delete log file deletes, read whole by the first seek and sorted
   * here: nothing a writer does makes their stored order the order of their bytes.
   */
  private static final class DeleteBlockSource extends Source {
    private final HoodieDeleteBlock block;
    private byte[][] sortedKeys;
    private int position;

    DeleteBlockSource(HoodieDeleteBlock block) {
      super(true);
      this.block = block;
    }

    @Override
    boolean seekTo(UTF8StringKey key) {
      if (sortedKeys == null) {
        DeleteRecord[] deletes = block.getRecordsToDelete();
        sortedKeys = new byte[deletes.length][];
        for (int i = 0; i < deletes.length; i++) {
          sortedKeys[i] = getUTF8Bytes(deletes[i].getRecordKey());
        }
        Arrays.sort(sortedKeys, IOUtils::compareTo);
      }
      int compared = -1;
      while (position < sortedKeys.length
          && (compared = IOUtils.compareTo(sortedKeys[position], key.getBytes())) < 0) {
        position++;
      }
      return position < sortedKeys.length && compared == 0;
    }

    @Override
    public void close() {
      // Nothing is kept open
    }
  }

  /**
   * Takes the valid blocks of the log files from the log scan, in the order they merge in, as
   * sources of the lookup rather than reading their records.
   */
  private final class BlockCollector implements HoodieFileGroupRecordBuffer<IndexedRecord> {

    @Override
    public void processDataBlock(HoodieDataBlock dataBlock, Option<KeySpec> keySpecOpt) throws IOException {
      HoodieLogBlock.HoodieLogBlockContentLocation location = dataBlock.getBlockContentLocation().get();
      if (dataBlock instanceof HoodieHFileDataBlock) {
        sources.add(new HFileSource(((HoodieHFileDataBlock) dataBlock).hfileReaderFactory(props),
            location.getLogFile().getPath(), dataBlock.getLogBlockHeader().get(HeaderMetadataType.SCHEMA)));
      } else if (dataBlock instanceof HoodieNativeLogDataBlock) {
        sources.add(nativeHFileSource(location));
      } else {
        throw new HoodieMetadataException("Cannot look keys up in a " + dataBlock.getBlockType() + " of " + location.getLogFile());
      }
    }

    @Override
    public void processDeleteBlock(HoodieDeleteBlock deleteBlock) {
      sources.add(new DeleteBlockSource(deleteBlock));
    }

    /** The source of a data log file that is an HFile of its own, keyed by record key. */
    private HFileSource nativeHFileSource(HoodieLogBlock.HoodieLogBlockContentLocation location) {
      HoodieLogFile logFile = location.getLogFile();
      if (HoodieFileFormat.fromFileExtension("." + logFile.getSuffix()) != HoodieFileFormat.HFILE) {
        throw new HoodieMetadataException("Cannot look keys up in " + logFile + ", which is not an HFile");
      }
      return new HFileSource(HFileReaderFactory.builder().withStorage(location.getStorage()).withProps(props)
          .withPath(logFile.getPath()).withFileSize(location.getBlockSize()).build(), logFile.getPath(), null);
    }

    @Override
    public long getTotalLogRecords() {
      return 0;
    }

    @Override
    public int size() {
      return 0;
    }

    @Override
    public void close() {
      // The sources are closed with the lookup
    }

    @Override
    public BufferType getBufferType() {
      throw notARecordBuffer();
    }

    @Override
    public void processNextDataRecord(BufferedRecord<IndexedRecord> record, Serializable index) {
      throw notARecordBuffer();
    }

    @Override
    public boolean containsLogRecord(String recordKey) {
      throw notARecordBuffer();
    }

    @Override
    public ClosableIterator<BufferedRecord<IndexedRecord>> getLogRecordIterator() {
      throw notARecordBuffer();
    }

    @Override
    public Map<Serializable, BufferedRecord<IndexedRecord>> getLogRecords() {
      throw notARecordBuffer();
    }

    @Override
    public void setBaseFileIterator(ClosableIterator<IndexedRecord> baseFileIterator) {
      throw notARecordBuffer();
    }

    @Override
    public boolean hasNext() {
      throw notARecordBuffer();
    }

    @Override
    public BufferedRecord<IndexedRecord> next() {
      throw notARecordBuffer();
    }

    private UnsupportedOperationException notARecordBuffer() {
      return new UnsupportedOperationException("The blocks of the log scan are collected, and their records are not read");
    }
  }
}
