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

package org.apache.hudi.core.io.storage;

import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.config.HoodieReaderConfig;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.io.ByteArraySeekableDataInputStream;
import org.apache.hudi.io.ByteBufferBackedInputStream;
import org.apache.hudi.io.SeekableDataInputStream;
import org.apache.hudi.io.hfile.HFileContext;
import org.apache.hudi.io.hfile.HFileReader;
import org.apache.hudi.io.hfile.HFileReaderImpl;
import org.apache.hudi.io.hfile.HFileWriter;
import org.apache.hudi.io.hfile.HFileWriterImpl;
import org.apache.hudi.io.hfile.UTF8StringKey;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.StoragePathInfo;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.Arrays;
import java.util.Random;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class TestHFileReaderFactory {

  @Mock
  private HoodieStorage mockStorage;

  @Mock
  private StoragePath mockPath;

  @Mock
  private StoragePathInfo mockPathInfo;

  @Mock
  private SeekableDataInputStream mockInputStream;

  private TypedProperties properties;
  private final byte[] testContent = "test content".getBytes();

  @BeforeEach
  void setUp() {
    properties = new TypedProperties();
  }

  @Test
  void testCreateHFileReader_FileSizeBelowThreshold_ShouldUseContentCache() throws IOException {
    final long fileSizeBelow = 5L; // 5 bytes - below default threshold
    final int thresholdMB = 10; // 10MB threshold

    properties.setProperty(HoodieMetadataConfig.METADATA_FILE_CACHE_MAX_SIZE_MB.key(), String.valueOf(thresholdMB));

    when(mockStorage.getPathInfo(mockPath)).thenReturn(mockPathInfo);
    when(mockPathInfo.getLength()).thenReturn(fileSizeBelow);
    when(mockStorage.openSeekable(mockPath, false)).thenReturn(mockInputStream);
    doAnswer(invocation -> {
      byte[] buffer = invocation.getArgument(0);
      System.arraycopy(testContent, 0, buffer, 0, Math.min(testContent.length, buffer.length));
      return null;
    }).when(mockInputStream).readFully(any(byte[].class));

    HFileReaderFactory factory = HFileReaderFactory.builder()
        .withStorage(mockStorage)
        .withProps(properties)
        .withPath(mockPath)
        .build();
    HFileReader result = factory.createHFileReader();

    assertNotNull(result);
    assertInstanceOf(HFileReaderImpl.class, result);

    // Verify that content was downloaded (cache was used)
    verify(mockStorage, times(1)).getPathInfo(mockPath); // Once for size determination, which is reused for download
    verify(mockStorage, times(1)).openSeekable(mockPath, false); // For content download
    verify(mockInputStream, times(1)).readFully(any(byte[].class));
  }

  @Test
  void testCreateHFileReader_FileSizeAboveThreshold_ShouldNotUseContentCache() throws IOException {
    final long fileSizeAbove = 15L * 1024L * 1024L; // 15MB - above 10MB threshold
    final int thresholdMB = 10; // 10MB threshold

    properties.setProperty(HoodieMetadataConfig.METADATA_FILE_CACHE_MAX_SIZE_MB.key(), String.valueOf(thresholdMB));

    when(mockStorage.getPathInfo(mockPath)).thenReturn(mockPathInfo);
    when(mockPathInfo.getLength()).thenReturn(fileSizeAbove);
    when(mockStorage.openSeekable(mockPath, false)).thenReturn(mockInputStream);

    HFileReaderFactory factory = HFileReaderFactory.builder()
        .withStorage(mockStorage)
        .withProps(properties)
        .withPath(mockPath)
        .build();
    HFileReader result = factory.createHFileReader();

    assertNotNull(result);
    assertInstanceOf(HFileReaderImpl.class, result);

    // Verify that content was NOT downloaded (cache was not used)
    verify(mockStorage, times(1)).getPathInfo(mockPath); // Only once for size determination
    verify(mockStorage, times(1)).openSeekable(mockPath, false); // For creating input stream directly
    verify(mockInputStream, never()).readFully(any(byte[].class)); // Content not downloaded
  }

  @Test
  void testCreateHFileReader_ContentProvidedInConstructor_ShouldUseProvidedContent() throws IOException {
    final int thresholdMB = 10; // 10MB threshold

    properties.setProperty(HoodieMetadataConfig.METADATA_FILE_CACHE_MAX_SIZE_MB.key(), String.valueOf(thresholdMB));

    HFileReaderFactory factory = HFileReaderFactory.builder()
        .withStorage(mockStorage)
        .withProps(properties)
        .withContent(testContent)
        .build();
    HFileReader result = factory.createHFileReader();

    assertNotNull(result);
    assertInstanceOf(HFileReaderImpl.class, result);

    // Verify that storage was never accessed since content was provided
    verify(mockStorage, never()).getPathInfo(any());
    verify(mockStorage, never()).openSeekable(any(), anyBoolean());
  }

  @Test
  void testCreateHFileReader_ContentProvidedAndPathProvided_ShouldFail() throws IOException {
    final int thresholdMB = 10;

    properties.setProperty(HoodieMetadataConfig.METADATA_FILE_CACHE_MAX_SIZE_MB.key(), String.valueOf(thresholdMB));

    IllegalStateException exception = Assertions.assertThrows(IllegalStateException.class, () -> HFileReaderFactory.builder()
        .withStorage(mockStorage)
        .withProps(properties)
        .withPath(mockPath)
        .withContent(testContent)
        .build());
    assertEquals("HFile source already set, cannot set bytes content", exception.getMessage());

    exception = Assertions.assertThrows(IllegalStateException.class, () -> HFileReaderFactory.builder()
        .withStorage(mockStorage)
        .withProps(properties)
        .withContent(testContent)
        .withPath(mockPath)
        .build());
    assertEquals("HFile source already set, cannot set path", exception.getMessage());
  }

  @Test
  void testCreateHFileReader_NoPathOrContent_ShouldThrowException() {
    IllegalArgumentException exception = assertThrows(IllegalArgumentException.class, () -> {
      HFileReaderFactory.builder()
          .withStorage(mockStorage)
          .withProps(properties)
          .build();
    });
    assertEquals("HFile source cannot be null", exception.getMessage());
  }

  @Test
  void testBuilder_WithNullStorage_ShouldThrowException() {
    IllegalArgumentException exception = assertThrows(IllegalArgumentException.class, () -> {
      HFileReaderFactory.builder()
          .withStorage(null)
          .withPath(mockPath)
          .build();
    });
    assertEquals("Storage cannot be null", exception.getMessage());
  }

  @Test
  void testBuilder_WithoutPropertiesProvided_ShouldUseDefaultProperties() throws IOException {
    when(mockStorage.getPathInfo(mockPath)).thenReturn(mockPathInfo);
    when(mockPathInfo.getLength()).thenReturn(1024L);
    when(mockStorage.openSeekable(mockPath, false)).thenReturn(mockInputStream);

    // Not providing properties, should use defaults
    HFileReaderFactory factory = HFileReaderFactory.builder()
        .withStorage(mockStorage)
        .withPath(mockPath)
        .build();

    HFileReader result = factory.createHFileReader();
    assertNotNull(result);
  }

  /**
   * Downloads files of several sizes at several parallelism settings and compares the bytes against
   * the source. Every stream served by the stubbed storage reads the real content, so a mistake in
   * the range arithmetic shows up as wrong bytes. Lengths are not divisible by any parallelism under
   * test, so the final range is always a partial chunk. Also checks that the parallel path is really
   * taken: one stream per range above parallelism 1, a single stream otherwise.
   */
  @ParameterizedTest
  @MethodSource("parallelDownloadSizes")
  void testParallelDownloadReturnsIdenticalBytes(int parallelism, int length) throws IOException {
    byte[] expected = randomBytes(length, 0xC0FFEE);
    StoragePath path = new StoragePath("file:///tmp/parallel-download-input");
    HoodieStorage storage = storageServing(path, expected);

    byte[] actual = newFactory(storage, path, parallelism, 64).downloadWholeFile(path, length);

    assertArrayEquals(expected, actual,
        "downloaded bytes must match the source at parallelism " + parallelism + " for " + length + " bytes");
    verify(storage, times(parallelism)).openSeekable(path, false);
  }

  private static Stream<Arguments> parallelDownloadSizes() {
    int[] lengths = {
        (int) HFileReaderFactory.MIN_PARALLEL_DOWNLOAD_BYTES + 1, // smallest file taking the parallel path
        10 * 1024 * 1024 + 1234567,                               // ~11MB
        50 * 1024 * 1024 + 7654321                                // ~57MB
    };
    int[] parallelisms = {1, 2, 3, 4, 8};
    return Arrays.stream(parallelisms).boxed()
        .flatMap(parallelism -> Arrays.stream(lengths).mapToObj(length -> Arguments.of(parallelism, length)));
  }

  @Test
  void testFileAtParallelDownloadFloorIsReadSequentially() throws IOException {
    int length = (int) HFileReaderFactory.MIN_PARALLEL_DOWNLOAD_BYTES;
    byte[] expected = randomBytes(length, 0xF00D);
    StoragePath path = new StoragePath("file:///tmp/parallel-download-floor");
    HoodieStorage storage = storageServing(path, expected);

    byte[] actual = newFactory(storage, path, 4, 64).downloadWholeFile(path, length);

    assertArrayEquals(expected, actual);
    verify(storage, times(1)).openSeekable(path, false);
  }

  /**
   * A failure in one range must fail the whole download with the original exception as the cause,
   * rather than returning a buffer with a hole in it.
   */
  @Test
  void testFailedRangeFailsDownloadWithOriginalCause() throws IOException {
    int length = 16 * 1024 * 1024;
    byte[] content = randomBytes(length, 0xBAD);
    StoragePath path = new StoragePath("file:///tmp/parallel-download-failure");
    IOException rangeFailure = new IOException("simulated object store failure");
    HoodieStorage storage = mock(HoodieStorage.class);
    when(storage.openSeekable(eq(path), anyBoolean())).thenAnswer(invocation ->
        new ByteArraySeekableDataInputStream(new ByteBufferBackedInputStream(content)) {
          @Override
          public void seek(long pos) throws IOException {
            if (pos > 0) {
              throw rangeFailure;
            }
            super.seek(pos);
          }
        });

    HFileReaderFactory factory = newFactory(storage, path, 4, 64);
    HoodieIOException thrown = assertThrows(HoodieIOException.class, () -> factory.downloadWholeFile(path, length));

    assertSame(rangeFailure, thrown.getCause());
    assertTrue(thrown.getMessage().contains(path.toString()), "message must name the file: " + thrown.getMessage());
  }

  /**
   * A file below the configured threshold but too large for a single byte array must be read through
   * a stream rather than downloaded, instead of overflowing the int array length.
   */
  @Test
  void testFileTooLargeForByteArrayIsStreamedInsteadOfDownloaded() throws IOException {
    long fileSize = 3L * 1024L * 1024L * 1024L;
    properties.setProperty(HoodieMetadataConfig.METADATA_FILE_CACHE_MAX_SIZE_MB.key(), "4096");
    properties.setProperty(HoodieMetadataConfig.METADATA_FILE_CACHE_DOWNLOAD_PARALLELISM.key(), "4");
    when(mockStorage.getPathInfo(mockPath)).thenReturn(mockPathInfo);
    when(mockPathInfo.getLength()).thenReturn(fileSize);
    when(mockStorage.openSeekable(mockPath, false)).thenReturn(mockInputStream);

    HFileReader result = HFileReaderFactory.builder()
        .withStorage(mockStorage)
        .withProps(properties)
        .withPath(mockPath)
        .build()
        .createHFileReader();

    assertInstanceOf(HFileReaderImpl.class, result);
    verify(mockStorage, times(1)).openSeekable(mockPath, false);
    verify(mockInputStream, never()).readFully(any(byte[].class));
    verify(mockInputStream, never()).readFully(any(byte[].class), anyInt(), anyInt());
  }

  /**
   * Writes a real HFile of roughly the given size, serves it through the parallel download and reads
   * keys spread across it, including the last one, back through the HFile reader. Block caching is
   * disabled so a reassembly fault cannot hide behind a cached block.
   */
  @ParameterizedTest
  @ValueSource(ints = {10, 50, 100})
  void testParallelDownloadYieldsReadableHFile(int targetSizeMb) throws IOException {
    // ~1KB per entry, so the entry count approximates the target size in KB.
    int numEntries = targetSizeMb * 1024;
    byte[] value = randomBytes(1000, 0xBEEF);
    ByteArrayOutputStream fileBytes = new ByteArrayOutputStream();
    try (HFileWriter writer = new HFileWriterImpl(HFileContext.builder().build(), fileBytes)) {
      for (int i = 0; i < numEntries; i++) {
        writer.append(String.format("key%08d", i), value);
      }
    }
    byte[] content = fileBytes.toByteArray();
    assertTrue(content.length > HFileReaderFactory.MIN_PARALLEL_DOWNLOAD_BYTES,
        "fixture must exceed the parallel download floor, got " + content.length);

    StoragePath path = new StoragePath("file:///tmp/parallel-download-hfile");
    HoodieStorage storage = storageServing(path, content);
    StoragePathInfo pathInfo = mock(StoragePathInfo.class);
    when(pathInfo.getLength()).thenReturn((long) content.length);
    when(storage.getPathInfo(path)).thenReturn(pathInfo);
    TypedProperties props = downloadProps(4, 256);
    props.setProperty(HoodieReaderConfig.HFILE_BLOCK_CACHE_ENABLED.key(), "false");

    try (HFileReader reader = HFileReaderFactory.builder()
        .withStorage(storage)
        .withProps(props)
        .withPath(path)
        .build()
        .createHFileReader()) {
      reader.initializeMetadata();
      assertEquals(numEntries, reader.getNumKeyValueEntries());
      reader.seekTo();
      for (int i = 0; i < numEntries; i += numEntries / 50) {
        String key = String.format("key%08d", i);
        assertEquals(HFileReader.SEEK_TO_FOUND, reader.seekTo(new UTF8StringKey(key)), "key " + key);
      }
      String lastKey = String.format("key%08d", numEntries - 1);
      assertEquals(HFileReader.SEEK_TO_FOUND, reader.seekTo(new UTF8StringKey(lastKey)), "key " + lastKey);
    }
    verify(storage, times(4)).openSeekable(path, false);
  }

  private static byte[] randomBytes(int length, long seed) {
    byte[] bytes = new byte[length];
    new Random(seed).nextBytes(bytes);
    return bytes;
  }

  /** Storage whose every opened stream is an independent reader over {@code content}, like one connection per range. */
  private static HoodieStorage storageServing(StoragePath path, byte[] content) throws IOException {
    HoodieStorage storage = mock(HoodieStorage.class);
    when(storage.openSeekable(eq(path), anyBoolean())).thenAnswer(
        invocation -> new ByteArraySeekableDataInputStream(new ByteBufferBackedInputStream(content)));
    return storage;
  }

  private static TypedProperties downloadProps(int parallelism, int maxSizeMb) {
    TypedProperties props = new TypedProperties();
    props.setProperty(HoodieMetadataConfig.METADATA_FILE_CACHE_MAX_SIZE_MB.key(), String.valueOf(maxSizeMb));
    props.setProperty(HoodieMetadataConfig.METADATA_FILE_CACHE_DOWNLOAD_PARALLELISM.key(), String.valueOf(parallelism));
    return props;
  }

  private static HFileReaderFactory newFactory(HoodieStorage storage, StoragePath path, int parallelism, int maxSizeMb) {
    return HFileReaderFactory.builder()
        .withStorage(storage)
        .withProps(downloadProps(parallelism, maxSizeMb))
        .withPath(path)
        .build();
  }
}
