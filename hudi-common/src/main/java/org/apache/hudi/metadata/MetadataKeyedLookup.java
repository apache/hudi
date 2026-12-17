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
import org.apache.hudi.common.model.HoodieFileGroupId;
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
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.exception.HoodieMetadataException;
import org.apache.hudi.io.hfile.HFileByteUtils;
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
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.stream.Collectors;

import static org.apache.hudi.common.util.ConfigUtils.getIntWithAltKeys;
import static org.apache.hudi.common.util.StringUtils.fromUTF8Bytes;
import static org.apache.hudi.common.util.StringUtils.getUTF8Bytes;

/**
 * Lookups of keys in one file slice of the metadata table that return their values as the bytes
 * they are stored in, with the schema they were written with.
 *
 * <p>The base file and the data blocks of the log files are HFiles sorted by key, and each is
 * read with seeks that only move forward. The deletes of a log file are read whole. Which log blocks count, and in which order they merge,
 * is what the log scan of the file group reader decides: blocks of instants that are rolled back,
 * not committed or out of the instant range are not read.
 *
 * <p>A lookup either seeks keys or scans the keys that start with given prefixes:
 * <ul>
 *   <li>{@link #seekTo} serves a metadata partition whose records merge by keeping the newest one.
 *   A key is looked for from the newest source to the oldest, and the first source that has it
 *   decides: its value, or no value where the source holds deletes.</li>
 *   <li>{@link #startPrefixScan} and {@link #nextKey} move over the keys that start with a prefix,
 *   and give every version of each key, from the newest source to the oldest, for the caller to
 *   merge.</li>
 * </ul>
 *
 * <p>The keys of consecutive seeks, and the prefixes of consecutive scans, have to ascend in the
 * order of their UTF-8 bytes. A lookup is not thread-safe.
 */
public final class MetadataKeyedLookup implements Closeable {

  // The base file and the log blocks to read, from the newest to the oldest
  private final List<Source> sources = new ArrayList<>();
  private final Map<String, HoodieSchema> schemas = new HashMap<>();
  private final TypedProperties props;
  private final HoodieFileGroupId fileGroupId;
  private KeyValue value;
  private HoodieSchema valueSchema;
  // The prefix of the current scan, and the sources that hold the current key of it, the newest first
  private UTF8StringKey prefix;
  private int[] versions;
  private int versionCount;

  private MetadataKeyedLookup(TypedProperties props, HoodieFileGroupId fileGroupId) {
    this.props = props;
    this.fileGroupId = fileGroupId;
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
    MetadataKeyedLookup lookup = new MetadataKeyedLookup(props, fileSlice.getFileGroupId());
    HoodieStorage storage = metadataMetaClient.getStorage();
    if (fileSlice.getBaseFile().isPresent()) {
      HoodieBaseFile baseFile = fileSlice.getBaseFile().get();
      HFileReaderFactory.Builder reader = HFileReaderFactory.builder()
          .withStorage(storage).withProps(props).withPath(baseFile.getStoragePath());
      if (baseFile.getPathInfo() != null) {
        reader.withFileSize(baseFile.getPathInfo().getLength());
      }
      lookup.sources.add(new HFileSource(reader.build(), baseFile.getStoragePath(), null, true));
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
    lookup.versions = new int[lookup.sources.size()];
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

  /**
   * Starts a scan of the keys that start with a prefix, given as its UTF-8 bytes, which
   * {@link #nextKey()} moves over in ascending order. A prefix that starts with the prefix of the
   * scan before finds none of the keys that scan moved over.
   */
  public void startPrefixScan(byte[] keyPrefix) throws IOException {
    prefix = new UTF8StringKey(keyPrefix);
    versionCount = 0;
    for (Source source : sources) {
      source.moveToKeyNotBelow(prefix);
    }
  }

  /**
   * Moves to the next key of the scan, and returns whether there is one. Its versions are then
   * those of the sources that hold it, from the newest to the oldest.
   */
  public boolean nextKey() throws IOException {
    for (int i = 0; i < versionCount; i++) {
      sources.get(versions[i]).moveToNextKey();
    }
    versionCount = 0;
    Source smallest = null;
    for (int i = 0; i < sources.size(); i++) {
      Source source = sources.get(i);
      if (!source.isAtKeyWithPrefix(prefix)) {
        continue;
      }
      int compared = smallest == null ? -1 : compareKeys(source, smallest);
      if (compared < 0) {
        smallest = source;
        versionCount = 0;
      }
      if (compared <= 0) {
        versions[versionCount++] = i;
      }
    }
    return versionCount > 0;
  }

  /**
   * Scans the keys that start with each of the prefixes, which ascend in the order of their UTF-8
   * bytes, and returns what the reader makes of each key with its versions. A key is read when the
   * results reach it, and the lookup is closed with the results, as {@link #results} closes it.
   */
  public <R> ClosableIterator<R> scanPrefixes(Collection<String> sortedPrefixes, KeyReader<R> reader) {
    Iterator<String> prefixes = sortedPrefixes.iterator();
    return results(new Step<R>() {
      private boolean scanning;

      @Override
      public boolean run(List<R> results) throws IOException {
        while (!scanning || !nextKey()) {
          if (!prefixes.hasNext()) {
            return false;
          }
          startPrefixScan(getUTF8Bytes(prefixes.next()));
          scanning = true;
        }
        reader.read(MetadataKeyedLookup.this, results);
        return true;
      }
    });
  }

  /**
   * The results of the steps of a lookup, which runs a step only when the results of the steps
   * before are consumed, and is closed once a step finds there is none left, a step fails, or the
   * results are closed.
   */
  <R> ClosableIterator<R> results(Step<R> step) {
    return new Results<>(this, fileGroupId, step);
  }

  /** A step of a lookup, such as a seek of one key or a read of one key of a scan. */
  @FunctionalInterface
  interface Step<R> {
    /** Runs the next step, which adds what it finds, if anything, to the results, and returns false when there is none left. */
    boolean run(List<R> results) throws IOException;
  }

  /** Reads what a caller makes of the key a prefix scan is at, from the versions of the key. */
  @FunctionalInterface
  public interface KeyReader<R> {
    /** Adds what is read of the current key of the scan of the lookup, if anything, to the results. */
    void read(MetadataKeyedLookup lookup, List<R> results) throws IOException;
  }

  /** The array that holds the UTF-8 bytes of the current key of the scan. */
  public byte[] getKeyBytes() {
    return sources.get(versions[0]).keyBytes();
  }

  public int getKeyOffset() {
    return sources.get(versions[0]).keyOffset();
  }

  public int getKeyLength() {
    return sources.get(versions[0]).keyLength();
  }

  /** The number of versions of the current key of the scan. */
  public int getVersionCount() {
    return versionCount;
  }

  /** Whether a version of the current key of the scan, 0 for the newest, is a delete. */
  public boolean isDelete(int version) {
    return sources.get(versions[version]).deletes;
  }

  /** Whether a version of the current key of the scan, 0 for the newest, is the one of the base file. */
  public boolean isInBaseFile(int version) {
    return sources.get(versions[version]).baseFile;
  }

  /**
   * Makes a version of the current key of the scan, 0 for the newest, the one the value getters
   * return, and returns whether it has a value: a delete has none.
   */
  public boolean readVersion(int version) throws IOException {
    Source source = sources.get(versions[version]);
    if (source.deletes) {
      return false;
    }
    HFileSource hfile = (HFileSource) source;
    value = hfile.reader.getKeyValue().get();
    valueSchema = hfile.schema(schemas);
    return true;
  }

  private static int compareKeys(Source left, Source right) {
    return IOUtils.compareTo(left.keyBytes(), left.keyOffset(), left.keyLength(),
        right.keyBytes(), right.keyOffset(), right.keyLength());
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

  /** The results of a lookup, which the steps of the lookup add to as they are consumed. */
  static final class Results<R> implements ClosableIterator<R> {
    private final Closeable lookup;
    private final Object source;
    private final Step<R> step;
    // The results of the last step, and the next of them to return
    private final List<R> stepResults = new ArrayList<>();
    private int position;
    private boolean closed;

    Results(Closeable lookup, Object source, Step<R> step) {
      this.lookup = lookup;
      this.source = source;
      this.step = step;
    }

    @Override
    public boolean hasNext() {
      while (position == stepResults.size()) {
        if (closed) {
          return false;
        }
        stepResults.clear();
        position = 0;
        boolean ran;
        try {
          ran = step.run(stepResults);
        } catch (IOException | RuntimeException e) {
          closeLookup(e);
          throw e instanceof IOException ? new HoodieIOException("Error looking keys up in " + source, (IOException) e) : (RuntimeException) e;
        }
        if (!ran) {
          closeLookup(null);
        }
      }
      return true;
    }

    @Override
    public R next() {
      if (!hasNext()) {
        throw new NoSuchElementException();
      }
      return stepResults.get(position++);
    }

    @Override
    public void close() {
      stepResults.clear();
      position = 0;
      closeLookup(null);
    }

    /** Closes the lookup once, adding a failure to close it to the given failure, if any, rather than throwing it. */
    private void closeLookup(Exception failure) {
      if (closed) {
        return;
      }
      closed = true;
      try {
        lookup.close();
      } catch (IOException | RuntimeException e) {
        if (failure != null) {
          failure.addSuppressed(e);
        } else if (e instanceof IOException) {
          throw new HoodieIOException("Error closing the lookup of keys in " + source, (IOException) e);
        } else {
          throw (RuntimeException) e;
        }
      }
    }
  }

  /** A base file or a log block. */
  private abstract static class Source implements Closeable {
    // Whether a key of the source is a delete of the key
    final boolean deletes;
    final boolean baseFile;

    Source(boolean deletes, boolean baseFile) {
      this.deletes = deletes;
      this.baseFile = baseFile;
    }

    /** Whether the source has the key, which is not smaller than the key of the seek before. */
    abstract boolean seekTo(UTF8StringKey key) throws IOException;

    /** Moves to the smallest key not below the given one, unless the current key is not below it. */
    abstract void moveToKeyNotBelow(UTF8StringKey key) throws IOException;

    abstract void moveToNextKey() throws IOException;

    /** Whether the source is at a key, which {@link #keyBytes} and the others then return. */
    abstract boolean isAtKey();

    abstract byte[] keyBytes();

    abstract int keyOffset();

    abstract int keyLength();

    boolean isAtKeyWithPrefix(UTF8StringKey keyPrefix) {
      int length = keyPrefix.getContentLength();
      return isAtKey() && keyLength() >= length && IOUtils.compareTo(keyBytes(), keyOffset(), length,
          keyPrefix.getBytes(), keyPrefix.getContentOffset(), length) == 0;
    }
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
    // The entry a scan is at, null past the last one
    private KeyValue current;

    HFileSource(HFileReaderFactory readerFactory, StoragePath path, String statedSchema, boolean baseFile) {
      super(false, baseFile);
      this.readerFactory = readerFactory;
      this.path = path;
      this.statedSchema = statedSchema;
    }

    private void open() throws IOException {
      if (reader == null) {
        reader = readerFactory.createHFileReader();
        empty = !reader.seekTo();
        current = empty ? null : reader.getKeyValue().get();
      }
    }

    @Override
    boolean seekTo(UTF8StringKey key) throws IOException {
      open();
      return !empty && reader.seekTo(key) == HFileReader.SEEK_TO_FOUND;
    }

    @Override
    void moveToKeyNotBelow(UTF8StringKey key) throws IOException {
      open();
      if (current == null || HFileByteUtils.compareKeys(current.getKey(), key) >= 0) {
        return;
      }
      int found = reader.seekTo(key);
      // In range, the reader is at the largest key below the one sought
      if (found == HFileReader.SEEK_TO_EOF || (found == HFileReader.SEEK_TO_IN_RANGE && !reader.next())) {
        current = null;
      } else {
        current = reader.getKeyValue().get();
      }
    }

    @Override
    void moveToNextKey() throws IOException {
      current = reader.next() ? reader.getKeyValue().get() : null;
    }

    @Override
    boolean isAtKey() {
      return current != null;
    }

    @Override
    byte[] keyBytes() {
      return current.getBytes();
    }

    @Override
    int keyOffset() {
      return current.getKeyContentOffset();
    }

    @Override
    int keyLength() {
      return current.getKeyContentLength();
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
      super(true, false);
      this.block = block;
    }

    private void readKeys() {
      if (sortedKeys == null) {
        DeleteRecord[] deletes = block.getRecordsToDelete();
        sortedKeys = new byte[deletes.length][];
        for (int i = 0; i < deletes.length; i++) {
          sortedKeys[i] = getUTF8Bytes(deletes[i].getRecordKey());
        }
        Arrays.sort(sortedKeys, IOUtils::compareTo);
      }
    }

    @Override
    boolean seekTo(UTF8StringKey key) {
      readKeys();
      int compared = -1;
      while (position < sortedKeys.length
          && (compared = IOUtils.compareTo(sortedKeys[position], key.getBytes())) < 0) {
        position++;
      }
      return position < sortedKeys.length && compared == 0;
    }

    @Override
    void moveToKeyNotBelow(UTF8StringKey key) {
      readKeys();
      while (position < sortedKeys.length && IOUtils.compareTo(sortedKeys[position], key.getBytes()) < 0) {
        position++;
      }
    }

    @Override
    void moveToNextKey() {
      // A key the block deletes more than once is one version of it
      byte[] key = sortedKeys[position++];
      while (position < sortedKeys.length && IOUtils.compareTo(sortedKeys[position], key) == 0) {
        position++;
      }
    }

    @Override
    boolean isAtKey() {
      return position < sortedKeys.length;
    }

    @Override
    byte[] keyBytes() {
      return sortedKeys[position];
    }

    @Override
    int keyOffset() {
      return 0;
    }

    @Override
    int keyLength() {
      return sortedKeys[position].length;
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
            location.getLogFile().getPath(), dataBlock.getLogBlockHeader().get(HeaderMetadataType.SCHEMA), false));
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
          .withPath(logFile.getPath()).withFileSize(location.getBlockSize()).build(), logFile.getPath(), null, false);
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
