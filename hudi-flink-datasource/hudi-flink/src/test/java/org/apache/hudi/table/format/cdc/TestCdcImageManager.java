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

package org.apache.hudi.table.format.cdc;

import org.apache.hudi.common.config.HoodieMemoryConfig;
import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.model.HoodieFileGroupId;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.common.util.collection.ExternalSpillableMap;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.table.format.FormatUtils;

import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.flink.core.memory.DataOutputViewStreamWrapper;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.binary.BinaryRowData;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarCharType;
import org.apache.flink.types.RowKind;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;

import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.hudi.hadoop.utils.HoodieInputFormatUtils.HOODIE_RECORD_KEY_COL_POS;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Tests {@link CdcImageManager}.
 */
class TestCdcImageManager {

  @Test
  void testImageRecordLifecycle() {
    HoodieWriteConfig writeConfig = mock(HoodieWriteConfig.class);
    CdcImageManager imageManager = new CdcImageManager(
        rowType("value"),
        writeConfig,
        split -> {
          throw new AssertionError("No split should be loaded by this test");
        });
    ExternalSpillableMap<String, byte[]> imageCache = mockImageCache();

    GenericRowData original = GenericRowData.of(StringData.fromString("before"));
    imageManager.updateImageRecord("key-1", imageCache, original);

    RowData image = imageManager.getImageRecord("key-1", imageCache, RowKind.UPDATE_BEFORE);
    assertEquals(RowKind.UPDATE_BEFORE, image.getRowKind());
    assertEquals("before", image.getString(0).toString());

    RowData removed = imageManager.removeImageRecord("key-1", imageCache);
    assertEquals("before", removed.getString(0).toString());
    assertNull(imageManager.removeImageRecord("key-1", imageCache));
    assertThrows(
        IllegalStateException.class,
        () -> imageManager.getImageRecord("missing", imageCache, RowKind.DELETE));
    assertSame(writeConfig, imageManager.getWriteConfig());

    imageManager.close();
  }

  @ParameterizedTest
  @ValueSource(longs = {0, 16 * 1024 * 1024})
  void testImageBytesRemainIndependentAcrossLoadsAndUpdates(long memoryBudget, @TempDir Path tempDir) throws IOException {
    HoodieWriteConfig config = HoodieWriteConfig.newBuilder()
        .withPath(tempDir.toString())
        .withProps(Map.of(HoodieMemoryConfig.SPILLABLE_MAP_BASE_PATH.key(), tempDir.toString()))
        .build();
    RowType type = RowType.of(new VarCharType(), new VarCharType(), new VarCharType());
    String large = "x".repeat(8192);
    List<RowData> rows = List.of(
        imageRow(RowKind.INSERT, "a", "small"),
        imageRow(RowKind.UPDATE_BEFORE, "b", large),
        imageRow(RowKind.DELETE, "c", null));

    try (CdcImageManager manager = new CdcImageManager(type, config, split -> ClosableIterator.wrap(rows.iterator()))) {
      ExternalSpillableMap<String, byte[]> images = manager.getOrLoadImages(memoryBudget, fileSlice("001"));
      assertEquals(memoryBudget == 0 ? rows.size() : 0, images.getDiskBasedMapNumEntries());

      String oversized = "y".repeat(1024 * 1024);
      manager.updateImageRecord("a", images, imageRow(RowKind.UPDATE_AFTER, "a", oversized));
      assertEquals(oversized, manager.getImageRecord("a", images, RowKind.UPDATE_BEFORE).getString(0).toString());
      RowData latest = imageRow(RowKind.UPDATE_AFTER, "a", "new");
      manager.updateImageRecord("a", images, latest);

      // Compare with fresh streams to catch both shared arrays and trailing bytes.
      RowDataSerializer serializer = new RowDataSerializer(type);
      for (RowData row : List.of(latest, rows.get(1), rows.get(2))) {
        ByteArrayOutputStream expected = new ByteArrayOutputStream();
        serializer.serialize(row, new DataOutputViewStreamWrapper(expected));
        assertArrayEquals(expected.toByteArray(), images.get(row.getString(HOODIE_RECORD_KEY_COL_POS).toString()));
      }
      assertEquals(RowKind.UPDATE_AFTER, manager.removeImageRecord("a", images).getRowKind());
      assertEquals(large, manager.removeImageRecord("b", images).getString(0).toString());
      assertTrue(manager.removeImageRecord("c", images).isNullAt(0));
    }
  }

  private static RowData imageRow(RowKind kind, String key, String value) {
    return GenericRowData.ofKind(kind, StringData.fromString(value), null, StringData.fromString(key));
  }

  @Test
  void testReuseAfterBufferGrowthBeyondRetentionLimit() throws ReflectiveOperationException {
    Map<String, byte[]> images = new HashMap<>();
    RowData smaller = GenericRowData.of(StringData.fromString("a".repeat(600 * 1024)));
    RowData larger = GenericRowData.of(StringData.fromString("b".repeat(616 * 1024)));
    Field bufferField = CdcImageManager.class.getDeclaredField("imageBuffer");
    Field serializerField = CdcImageManager.class.getDeclaredField("serializer");
    bufferField.setAccessible(true);
    serializerField.setAccessible(true);

    try (CdcImageManager manager = new CdcImageManager(rowType("value"), mock(HoodieWriteConfig.class), null)) {
      manager.updateImageRecord("a", images, smaller);
      Object serializer = serializerField.get(manager);
      // Flink doubles the output capacity past 1 MiB even though both images fit.
      manager.updateImageRecord("b", images, larger);
      DataOutputSerializer buffer = (DataOutputSerializer) bufferField.get(manager);
      assertNotNull(buffer);
      byte[] retained = buffer.getSharedBuffer();
      assertEquals(images.get("b").length, retained.length);

      manager.updateImageRecord("a", images, smaller);
      manager.updateImageRecord("b", images, larger);
      assertSame(serializer, serializerField.get(manager));
      assertSame(buffer, bufferField.get(manager));
      assertSame(retained, buffer.getSharedBuffer());
    }
  }

  @Test
  void testFailedSerializationLeavesCacheAndNextWriteIntact() {
    Map<String, byte[]> images = new HashMap<>();
    try (CdcImageManager manager = new CdcImageManager(rowType("value"), mock(HoodieWriteConfig.class), null)) {
      manager.updateImageRecord("a", images, GenericRowData.of(StringData.fromString("original")));
      // Fail after Flink has written the binary row's length prefix.
      BinaryRowData broken = mock(BinaryRowData.class);
      RuntimeException failure = new RuntimeException("failed to read row segments");
      when(broken.getSizeInBytes()).thenReturn(16);
      when(broken.getSegments()).thenThrow(failure);
      assertSame(failure, assertThrows(RuntimeException.class, () -> manager.updateImageRecord("a", images, broken)));

      manager.updateImageRecord("b", images, GenericRowData.of(StringData.fromString("next")));
      assertEquals("original", manager.removeImageRecord("a", images).getString(0).toString());
      assertEquals("next", manager.removeImageRecord("b", images).getString(0).toString());
    }
  }

  @ParameterizedTest
  @ValueSource(longs = {0, 16 * 1024 * 1024})
  void testDecodedRowsRemainIndependentAcrossLookupsAndRemovals(long memoryBudget, @TempDir Path tempDir) throws IOException {
    HoodieWriteConfig config = HoodieWriteConfig.newBuilder()
        .withPath(tempDir.toString())
        .withProps(Map.of(HoodieMemoryConfig.SPILLABLE_MAP_BASE_PATH.key(), tempDir.toString()))
        .build();
    RowType type = RowType.of(new VarCharType(), new VarCharType(), new VarCharType());
    String large = "x".repeat(64 * 1024);
    List<RowData> rows = List.of(
        imageRow(RowKind.UPDATE_AFTER, "large", large),
        imageRow(RowKind.INSERT, "small", "tiny"),
        imageRow(RowKind.UPDATE_BEFORE, "nullable", null),
        imageRow(RowKind.DELETE, "tail", "last"));

    try (CdcImageManager manager = new CdcImageManager(type, config, split -> ClosableIterator.wrap(rows.iterator()))) {
      ExternalSpillableMap<String, byte[]> images = manager.getOrLoadImages(memoryBudget, fileSlice("001"));
      assertEquals(memoryBudget == 0 ? rows.size() : 0, images.getDiskBasedMapNumEntries());

      RowData largeLookup = manager.getImageRecord("large", images, RowKind.UPDATE_BEFORE);
      RowData smallLookup = manager.getImageRecord("small", images, RowKind.DELETE);
      RowData largeRemoved = manager.removeImageRecord("large", images);
      RowData nullLookup = manager.getImageRecord("nullable", images, RowKind.UPDATE_AFTER);
      RowData smallSecondLookup = manager.getImageRecord("small", images, RowKind.UPDATE_BEFORE);
      RowData nullRemoved = manager.removeImageRecord("nullable", images);
      RowData tailRemoved = manager.removeImageRecord("tail", images);

      assertNull(manager.removeImageRecord("missing", images));
      assertThrows(IllegalStateException.class, () -> manager.getImageRecord("missing", images, RowKind.DELETE));
      RowData smallRemoved = manager.removeImageRecord("small", images);

      assertNotSame(smallLookup, smallSecondLookup);
      assertNotSame(smallLookup, smallRemoved);
      assertEquals(RowKind.UPDATE_BEFORE, largeLookup.getRowKind());
      assertEquals(large, largeLookup.getString(0).toString());
      assertEquals(RowKind.UPDATE_AFTER, largeRemoved.getRowKind());
      assertEquals(large, largeRemoved.getString(0).toString());
      assertEquals(RowKind.DELETE, smallLookup.getRowKind());
      assertEquals("tiny", smallLookup.getString(0).toString());
      assertEquals(RowKind.UPDATE_BEFORE, smallSecondLookup.getRowKind());
      assertEquals("tiny", smallSecondLookup.getString(0).toString());
      assertEquals(RowKind.INSERT, smallRemoved.getRowKind());
      assertEquals("tiny", smallRemoved.getString(0).toString());
      assertEquals(RowKind.UPDATE_AFTER, nullLookup.getRowKind());
      assertTrue(nullLookup.isNullAt(0));
      assertEquals(RowKind.UPDATE_BEFORE, nullRemoved.getRowKind());
      assertTrue(nullRemoved.isNullAt(0));
      assertEquals(RowKind.DELETE, tailRemoved.getRowKind());
      assertEquals("last", tailRemoved.getString(0).toString());
    }
  }

  @Test
  void testInputViewReusedAndReleasedAcrossSuccessAndFailure() throws ReflectiveOperationException {
    Map<String, byte[]> images = new HashMap<>();
    Field inputViewField = CdcImageManager.class.getDeclaredField("inputView");
    Field bufferField = DataInputDeserializer.class.getDeclaredField("buffer");
    inputViewField.setAccessible(true);
    bufferField.setAccessible(true);

    String large = "l".repeat(64 * 1024);
    try (CdcImageManager manager = new CdcImageManager(rowType("value"), mock(HoodieWriteConfig.class), null)) {
      manager.updateImageRecord("large", images, GenericRowData.ofKind(RowKind.UPDATE_AFTER, StringData.fromString(large)));
      manager.updateImageRecord("small", images, GenericRowData.ofKind(RowKind.INSERT, StringData.fromString("ok")));
      byte[] smallBytes = images.get("small");
      images.put("short-header", new byte[] {1, 2});
      images.put("truncated-payload", Arrays.copyOf(smallBytes, smallBytes.length - 4));

      RowData largeRow = manager.getImageRecord("large", images, RowKind.UPDATE_BEFORE);
      DataInputDeserializer inputView = (DataInputDeserializer) inputViewField.get(manager);
      assertNotNull(inputView);
      assertNull(bufferField.get(inputView));

      HoodieException headerFailure = assertThrows(
          HoodieException.class,
          () -> manager.getImageRecord("short-header", images, RowKind.DELETE));
      assertInstanceOf(EOFException.class, headerFailure.getCause());
      assertSame(inputView, inputViewField.get(manager));
      assertNull(bufferField.get(inputView));

      RowData smallRow = manager.getImageRecord("small", images, RowKind.UPDATE_AFTER);
      assertSame(inputView, inputViewField.get(manager));
      assertNull(bufferField.get(inputView));

      HoodieException payloadFailure = assertThrows(
          HoodieException.class,
          () -> manager.removeImageRecord("truncated-payload", images));
      assertInstanceOf(EOFException.class, payloadFailure.getCause());
      assertFalse(images.containsKey("truncated-payload"));
      assertSame(inputView, inputViewField.get(manager));
      assertNull(bufferField.get(inputView));

      RowData removedSmall = manager.removeImageRecord("small", images);
      assertSame(inputView, inputViewField.get(manager));
      assertNull(bufferField.get(inputView));

      assertEquals(RowKind.UPDATE_BEFORE, largeRow.getRowKind());
      assertEquals(large, largeRow.getString(0).toString());
      assertEquals(RowKind.UPDATE_AFTER, smallRow.getRowKind());
      assertEquals("ok", smallRow.getString(0).toString());
      assertEquals(RowKind.INSERT, removedSmall.getRowKind());
      assertEquals("ok", removedSmall.getString(0).toString());

      manager.close();
      assertNull(inputViewField.get(manager));
    }
  }

  @Test
  void testImageCacheReuseEvictionAndClose() throws IOException {
    HoodieWriteConfig writeConfig = mock(HoodieWriteConfig.class);
    when(writeConfig.getBasePath()).thenReturn("/table");
    ExternalSpillableMap<String, byte[]> first = mockImageCache();
    ExternalSpillableMap<String, byte[]> second = mockImageCache();
    ExternalSpillableMap<String, byte[]> third = mockImageCache();
    GenericRowData row = GenericRowData.of(
        StringData.fromString("commit"),
        StringData.fromString("seq"),
        StringData.fromString("key-1"));
    CdcImageManager imageManager = new CdcImageManager(
        RowType.of(
            new LogicalType[] {new VarCharType(), new VarCharType(), new VarCharType()},
            new String[] {"commit", "seq", "record_key"}),
        writeConfig,
        split -> ClosableIterator.wrap(List.<RowData>of(row).iterator()));

    try (MockedStatic<FormatUtils> mockedFormatUtils = mockStatic(FormatUtils.class)) {
      mockedFormatUtils.when(() -> FormatUtils.spillableMap(
          writeConfig, 1024L, CdcImageManager.class.getSimpleName()))
          .thenReturn(first, second, third);

      FileSlice slice1 = fileSlice("001");
      FileSlice slice2 = fileSlice("002");
      FileSlice slice3 = fileSlice("003");
      assertSame(first, imageManager.getOrLoadImages(1024L, slice1));
      assertSame(first, imageManager.getOrLoadImages(1024L, slice1));
      assertSame(second, imageManager.getOrLoadImages(1024L, slice2));
      assertSame(third, imageManager.getOrLoadImages(1024L, slice3));
      verify(first).close();
      verify(first).put(anyString(), any(byte[].class));

      imageManager.close();
      verify(second).close();
      verify(third).close();
      imageManager.close();
      verify(second, times(1)).close();
    }
  }

  private enum LoadFailure {
    ITERATOR_CREATION,
    ITERATION
  }

  @ParameterizedTest
  @EnumSource(LoadFailure.class)
  void testLoadClosesImageCacheWhenLoadFails(LoadFailure mode) {
    HoodieWriteConfig writeConfig = mock(HoodieWriteConfig.class);
    when(writeConfig.getBasePath()).thenReturn("/table");
    ExternalSpillableMap<String, byte[]> imageCache = mockImageCache();
    ClosableIterator<RowData> iterator = mockIterator();
    RuntimeException failure = new RuntimeException("load failed");
    when(iterator.hasNext()).thenThrow(failure);
    CdcImageManager imageManager = new CdcImageManager(
        rowType("value"), writeConfig,
        split -> {
          if (mode == LoadFailure.ITERATOR_CREATION) {
            throw failure;
          }
          return iterator;
        });

    try (MockedStatic<FormatUtils> mockedFormatUtils = mockStatic(FormatUtils.class)) {
      mockedFormatUtils.when(() -> FormatUtils.spillableMap(
          writeConfig, 1024L, CdcImageManager.class.getSimpleName()))
          .thenReturn(imageCache);

      assertSame(failure, assertThrows(
          RuntimeException.class,
          () -> imageManager.getOrLoadImages(1024L, fileSlice("001"))));
      if (mode == LoadFailure.ITERATION) {
        verify(iterator).close();
      }
      verify(imageCache, times(1)).close();
      imageManager.close();
      verify(imageCache, times(1)).close();
    }
  }

  @Test
  void testLoadSuppressesImageCacheCloseError() {
    HoodieWriteConfig writeConfig = mock(HoodieWriteConfig.class);
    when(writeConfig.getBasePath()).thenReturn("/table");
    ExternalSpillableMap<String, byte[]> imageCache = mockImageCache();
    RuntimeException closeFailure = new RuntimeException("close failed");
    doThrow(closeFailure).when(imageCache).close();
    RuntimeException failure = new RuntimeException("load failed");
    CdcImageManager imageManager = new CdcImageManager(
        rowType("value"), writeConfig,
        split -> {
          throw failure;
        });

    try (MockedStatic<FormatUtils> mockedFormatUtils = mockStatic(FormatUtils.class)) {
      mockedFormatUtils.when(() -> FormatUtils.spillableMap(
          writeConfig, 1024L, CdcImageManager.class.getSimpleName()))
          .thenReturn(imageCache);

      assertSame(failure, assertThrows(
          RuntimeException.class,
          () -> imageManager.getOrLoadImages(1024L, fileSlice("001"))));
      assertEquals(1, failure.getSuppressed().length, "close failure must be suppressed, not lost");
      assertSame(closeFailure, failure.getSuppressed()[0]);
    }
  }

  @Test
  void testCloseContinuesAfterFailureAndClearsCache() throws IOException {
    HoodieWriteConfig writeConfig = mock(HoodieWriteConfig.class);
    when(writeConfig.getBasePath()).thenReturn("/table");
    ExternalSpillableMap<String, byte[]> first = mockImageCache();
    ExternalSpillableMap<String, byte[]> second = mockImageCache();
    RuntimeException firstFailure = new RuntimeException("first close failed");
    RuntimeException secondFailure = new RuntimeException("second close failed");
    doThrow(firstFailure).when(first).close();
    doThrow(secondFailure).when(second).close();
    CdcImageManager imageManager = new CdcImageManager(
        rowType("value"), writeConfig,
        split -> ClosableIterator.wrap(List.<RowData>of().iterator()));

    try (MockedStatic<FormatUtils> mockedFormatUtils = mockStatic(FormatUtils.class)) {
      mockedFormatUtils.when(() -> FormatUtils.spillableMap(
          writeConfig, 1024L, CdcImageManager.class.getSimpleName()))
          .thenReturn(first, second);
      imageManager.getOrLoadImages(1024L, fileSlice("001"));
      imageManager.getOrLoadImages(1024L, fileSlice("002"));

      assertSame(firstFailure, assertThrows(RuntimeException.class, imageManager::close));
      assertEquals(1, firstFailure.getSuppressed().length);
      assertSame(secondFailure, firstFailure.getSuppressed()[0]);
      verify(first, times(1)).close();
      verify(second, times(1)).close();

      imageManager.close();
      verify(first, times(1)).close();
      verify(second, times(1)).close();
    }
  }

  @SuppressWarnings("unchecked")
  private static ClosableIterator<RowData> mockIterator() {
    return mock(ClosableIterator.class);
  }

  @SuppressWarnings("unchecked")
  private static ExternalSpillableMap<String, byte[]> mockImageCache() {
    ExternalSpillableMap<String, byte[]> imageCache = mock(ExternalSpillableMap.class);
    Map<String, byte[]> records = new HashMap<>();
    when(imageCache.get(anyString())).thenAnswer(
        invocation -> records.get(invocation.getArgument(0)));
    when(imageCache.put(anyString(), any(byte[].class))).thenAnswer(
        invocation -> records.put(invocation.getArgument(0), invocation.getArgument(1)));
    when(imageCache.remove(anyString())).thenAnswer(
        invocation -> records.remove(invocation.getArgument(0)));
    return imageCache;
  }

  private static RowType rowType(String fieldName) {
    return RowType.of(
        new LogicalType[] {new VarCharType()},
        new String[] {fieldName});
  }

  private static FileSlice fileSlice(String instant) {
    return new FileSlice(
        new HoodieFileGroupId("partition", "file"), instant, null, java.util.Collections.emptyList());
  }
}
