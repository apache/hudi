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

package org.apache.hudi.common.util;

import org.apache.hudi.common.config.HoodieConfig;
import org.apache.hudi.common.config.HoodieStorageConfig;
import org.apache.hudi.common.fs.ConsistencyGuard;
import org.apache.hudi.common.model.HoodieFileFormat;
import org.apache.hudi.common.model.HoodieKey;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.core.io.storage.HoodieFileReader;
import org.apache.hudi.core.io.storage.HoodieFileReaderFactory;
import org.apache.hudi.core.io.storage.HoodieFileWriterFactory;
import org.apache.hudi.core.io.storage.HoodieIOFactory;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StorageConfiguration;
import org.apache.hudi.storage.StoragePath;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class TestLanceAndVortexKeyIterator {

  static Stream<Arguments> fileFormatUtils() {
    return Stream.of(
        Arguments.of(new LanceUtils(), HoodieFileFormat.LANCE),
        Arguments.of(new VortexUtils(), HoodieFileFormat.VORTEX)
    );
  }

  @ParameterizedTest
  @MethodSource("fileFormatUtils")
  void testCloseClosesIteratorBeforeReaderAndIsIdempotent(FileFormatUtils utils, HoodieFileFormat format) throws Exception {
    List<String> closeOrder = new ArrayList<>();
    HoodieFileReader reader = mock(HoodieFileReader.class);
    doAnswer(inv -> {
      closeOrder.add("reader");
      return null;
    }).when(reader).close();
    when(reader.getRecordIterator(any(HoodieSchema.class))).thenReturn(new TrackingRecordIterator(() -> closeOrder.add("iterator")));

    StoragePath filePath = new StoragePath("file:///tmp/base" + format.getFileExtension());
    HoodieStorage storage = storageWithReader(reader, format, filePath);

    ClosableIterator<HoodieKey> iterator = utils.getHoodieKeyIterator(storage, filePath, Option.empty(), Option.of("p"));
    assertEquals(Collections.emptyList(), closeOrder);

    iterator.close();
    iterator.close();

    assertEquals(Arrays.asList("iterator", "reader"), closeOrder);
  }

  @ParameterizedTest
  @MethodSource("fileFormatUtils")
  void testCloseClosesReaderAndSuppressesReaderFailureWhenIteratorCloseThrows(FileFormatUtils utils, HoodieFileFormat format) throws Exception {
    IllegalStateException iteratorFailure = new IllegalStateException("iterator close failed");
    IllegalStateException readerFailure = new IllegalStateException("reader close failed");
    HoodieFileReader reader = mock(HoodieFileReader.class);
    doThrow(readerFailure).when(reader).close();
    when(reader.getRecordIterator(any(HoodieSchema.class))).thenReturn(new TrackingRecordIterator(() -> {
      throw iteratorFailure;
    }));

    StoragePath filePath = new StoragePath("file:///tmp/base" + format.getFileExtension());
    HoodieStorage storage = storageWithReader(reader, format, filePath);

    ClosableIterator<HoodieKey> iterator = utils.getHoodieKeyIterator(storage, filePath, Option.empty(), Option.of("p"));
    IllegalStateException thrown = assertThrows(IllegalStateException.class, iterator::close);
    assertSame(iteratorFailure, thrown);
    assertArrayEquals(new Throwable[] {readerFailure}, thrown.getSuppressed());

    iterator.close();
    verify(reader, times(1)).close();
  }

  @ParameterizedTest
  @MethodSource("fileFormatUtils")
  void testGetRecordIteratorIOExceptionClosesReader(FileFormatUtils utils, HoodieFileFormat format) throws Exception {
    IOException readFailure = new IOException("read failed");
    IllegalStateException readerFailure = new IllegalStateException("reader close failed");
    HoodieFileReader reader = mock(HoodieFileReader.class);
    when(reader.getRecordIterator(any(HoodieSchema.class))).thenThrow(readFailure);
    doThrow(readerFailure).when(reader).close();

    StoragePath filePath = new StoragePath("file:///tmp/base" + format.getFileExtension());
    HoodieStorage storage = storageWithReader(reader, format, filePath);

    HoodieIOException thrown = assertThrows(HoodieIOException.class,
        () -> utils.getHoodieKeyIterator(storage, filePath, Option.empty(), Option.of("p")));
    assertSame(readFailure, thrown.getCause());
    assertArrayEquals(new Throwable[] {readerFailure}, readFailure.getSuppressed());
    verify(reader, times(1)).close();
  }

  @ParameterizedTest
  @MethodSource("fileFormatUtils")
  void testGetRecordIteratorRuntimeExceptionClosesReader(FileFormatUtils utils, HoodieFileFormat format) throws Exception {
    HoodieException readFailure = new HoodieException("open failed");
    IllegalStateException readerFailure = new IllegalStateException("reader close failed");
    HoodieFileReader reader = mock(HoodieFileReader.class);
    when(reader.getRecordIterator(any(HoodieSchema.class))).thenThrow(readFailure);
    doThrow(readerFailure).when(reader).close();

    StoragePath filePath = new StoragePath("file:///tmp/base" + format.getFileExtension());
    HoodieStorage storage = storageWithReader(reader, format, filePath);

    HoodieException thrown = assertThrows(HoodieException.class,
        () -> utils.getHoodieKeyIterator(storage, filePath, Option.empty(), Option.of("p")));
    assertSame(readFailure, thrown);
    assertArrayEquals(new Throwable[] {readerFailure}, thrown.getSuppressed());
    verify(reader, times(1)).close();
  }

  @SuppressWarnings("unchecked")
  private static HoodieStorage storageWithReader(HoodieFileReader reader,
                                                 HoodieFileFormat format,
                                                 StoragePath filePath) throws IOException {
    HoodieFileReaderFactory readerFactory = mock(HoodieFileReaderFactory.class);
    when(readerFactory.getFileReader(any(HoodieConfig.class), eq(filePath), eq(format))).thenReturn(reader);

    StorageConfiguration<HoodieFileReaderFactory> conf = mock(StorageConfiguration.class);
    when(conf.getString(HoodieStorageConfig.HOODIE_IO_FACTORY_CLASS.key()))
        .thenReturn(Option.of(StubIOFactory.class.getName()));
    when(conf.unwrap()).thenReturn(readerFactory);

    HoodieStorage storage = mock(HoodieStorage.class);
    when(storage.getConf()).thenReturn((StorageConfiguration) conf);
    return storage;
  }

  private static final class TrackingRecordIterator implements ClosableIterator<HoodieRecord> {
    private final Runnable onClose;

    private TrackingRecordIterator(Runnable onClose) {
      this.onClose = onClose;
    }

    @Override
    public boolean hasNext() {
      return false;
    }

    @Override
    public HoodieRecord next() {
      throw new NoSuchElementException();
    }

    @Override
    public void close() {
      onClose.run();
    }
  }

  public static class StubIOFactory extends HoodieIOFactory {
    public StubIOFactory(HoodieStorage storage) {
      super(storage);
    }

    @Override
    public HoodieFileReaderFactory getReaderFactory(HoodieRecord.HoodieRecordType recordType) {
      return (HoodieFileReaderFactory) storage.getConf().unwrap();
    }

    @Override
    public HoodieFileWriterFactory getWriterFactory(HoodieRecord.HoodieRecordType recordType) {
      throw new UnsupportedOperationException();
    }

    @Override
    public FileFormatUtils getFileFormatUtils(HoodieFileFormat fileFormat) {
      throw new UnsupportedOperationException();
    }

    @Override
    public HoodieStorage getStorage(StoragePath storagePath) {
      throw new UnsupportedOperationException();
    }

    @Override
    public HoodieStorage getStorage(StoragePath path,
                                    boolean enableRetry,
                                    long maxRetryIntervalMs,
                                    int maxRetryNumbers,
                                    long initialRetryIntervalMs,
                                    String retryExceptions,
                                    ConsistencyGuard consistencyGuard) {
      throw new UnsupportedOperationException();
    }
  }
}
