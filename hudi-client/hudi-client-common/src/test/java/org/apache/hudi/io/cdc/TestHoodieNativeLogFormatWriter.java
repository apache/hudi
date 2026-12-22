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

package org.apache.hudi.io.cdc;

import org.apache.hudi.common.avro.AvroRecordContext;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.engine.LocalTaskContextSupplier;
import org.apache.hudi.common.engine.RecordContext;
import org.apache.hudi.common.engine.TaskContextSupplier;
import org.apache.hudi.common.model.HoodieAvroIndexedRecord;
import org.apache.hudi.common.model.HoodieFileFormat;
import org.apache.hudi.common.model.HoodieKey;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieRecordMerger;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaUtils;
import org.apache.hudi.common.table.HoodieTableVersion;
import org.apache.hudi.common.table.log.AppendResult;
import org.apache.hudi.common.table.log.LogFileCreationCallback;
import org.apache.hudi.common.table.log.LogReaderUtils;
import org.apache.hudi.common.table.log.NativeLogFooterMetadata;
import org.apache.hudi.common.table.log.block.HoodieLogBlock.HeaderMetadataType;
import org.apache.hudi.common.testutils.HoodieTestUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.OrderingValues;
import org.apache.hudi.common.util.collection.ArrayComparable;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.core.io.storage.HoodieFileWriter;
import org.apache.hudi.core.io.storage.HoodieFileWriterFactory;
import org.apache.hudi.exception.HoodieAppendException;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.StoragePathInfo;

import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.IndexedRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class TestHoodieNativeLogFormatWriter {

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testWritesCompositeRecordKey(boolean populateMetaFields) throws Exception {
    String schemaString = "{\"type\":\"record\",\"name\":\"test\",\"fields\":["
        + "{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"name\",\"type\":\"string\"}]}";
    HoodieWriteConfig config = HoodieWriteConfig.newBuilder()
        .withPath("/tmp")
        .withSchema(schemaString)
        .withPopulateMetaFields(populateMetaFields)
        .build();
    HoodieSchema dataSchema = HoodieSchema.parse(schemaString);
    HoodieSchema recordSchema = populateMetaFields ? HoodieSchemaUtils.addMetadataFields(dataSchema) : dataSchema;
    String recordKey = "id:1,name:alice";
    GenericRecord data = new GenericData.Record(recordSchema.toAvroSchema());
    data.put("id", "1");
    data.put("name", "alice");
    if (populateMetaFields) {
      data.put(HoodieRecord.RECORD_KEY_METADATA_FIELD, recordKey);
    }
    HoodieRecord record = new HoodieAvroIndexedRecord(new HoodieKey(recordKey, "partition"), data);
    HoodieStorage storage = mock(HoodieStorage.class);
    HoodieFileWriter dataFileWriter = mockFileWriter();
    HoodieFileWriter deleteFileWriter = mockFileWriter();
    TaskContextSupplier taskContextSupplier = mock(TaskContextSupplier.class);

    try (MockedStatic<HoodieFileWriterFactory> writerFactory = mockStatic(HoodieFileWriterFactory.class)) {
      writerFactory.when(() -> HoodieFileWriterFactory.getFileWriter(
              eq("100"), any(StoragePath.class), eq(storage), eq(config), any(HoodieSchema.class),
              eq(taskContextSupplier), eq(HoodieRecord.HoodieRecordType.AVRO)))
          .thenReturn(dataFileWriter, deleteFileWriter);

      try (HoodieNativeLogFormatWriter writer = new HoodieNativeLogFormatWriter(
          4096, storage, new StoragePath("/tmp/partition"), "file-1", "100", 1, "1-0-1", 1024L,
          new LogFileCreationCallback() {
          }, HoodieTableVersion.current(), config, HoodieFileFormat.PARQUET, recordSchema,
          taskContextSupplier, new AvroRecordContext(), new ArrayList<>(), Option.empty())) {
        writer.appendRecord(record, recordSchema);
        writer.appendDeleteRecord(record, recordSchema);
      }
    }

    verify(dataFileWriter).write(eq(recordKey), eq(record), eq(recordSchema), eq(config.getProps()));
    ArgumentCaptor<IndexedRecord> deleteRecordCaptor = ArgumentCaptor.forClass(IndexedRecord.class);
    verify(deleteFileWriter).writeRow(eq(recordKey), deleteRecordCaptor.capture());
    assertEquals(recordKey, deleteRecordCaptor.getValue().get(0).toString());
  }

  @ParameterizedTest
  @EnumSource(value = HoodieFileFormat.class, names = {"PARQUET", "HFILE"})
  void testAppendResultSizesComeFromWriters(HoodieFileFormat nativeFileFormat, @TempDir Path tempDir) throws Exception {
    String schemaString = "{\"type\":\"record\",\"name\":\"test\",\"fields\":["
        + "{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"name\",\"type\":\"string\"}]}";
    String basePath = tempDir.toUri().toString();
    HoodieWriteConfig config = HoodieWriteConfig.newBuilder()
        .withPath(basePath)
        .withSchema(schemaString)
        .withPopulateMetaFields(false)
        .build();
    HoodieSchema schema = HoodieSchema.parse(schemaString);
    GenericRecord data = new GenericData.Record(schema.toAvroSchema());
    data.put("id", "1");
    data.put("name", "alice");
    HoodieRecord record = new HoodieAvroIndexedRecord(new HoodieKey("1", "partition"), data);
    HoodieStorage storage = spy(HoodieTestUtils.getStorage(basePath));

    List<AppendResult> appendResults;
    try (HoodieNativeLogFormatWriter writer = new HoodieNativeLogFormatWriter(
        4096, storage, new StoragePath(basePath, "partition"), "file-1", "100", 1, "1-0-1", 1024L,
        new LogFileCreationCallback() {
        }, HoodieTableVersion.current(), config, nativeFileFormat, schema,
        new LocalTaskContextSupplier(), new AvroRecordContext(), new ArrayList<>(), Option.empty())) {
      writer.appendRecord(record, schema);
      writer.appendDeleteRecord(record, schema);
      writer.flushAppend(new HashMap<>());
      appendResults = writer.getLastAppendResults();
    }

    verify(storage, never()).getPathInfo(any(StoragePath.class));
    assertEquals(2, appendResults.size());
    for (AppendResult appendResult : appendResults) {
      long fileLength = HoodieTestUtils.getStorage(basePath).getPathInfo(appendResult.logFile().getPath()).getLength();
      assertEquals(fileLength, appendResult.size());
      assertEquals(fileLength, appendResult.logFile().getFileSize());
    }
  }

  @Test
  public void testAddsRecordPositionsToDataLogFooter() throws Exception {
    Map<HeaderMetadataType, String> parsedHeader = writeDataLogFooterWithPositions(2L, 7L);

    assertEquals("001", parsedHeader.get(HeaderMetadataType.BASE_FILE_INSTANT_TIME_OF_RECORD_POSITIONS));
    assertEquals(Arrays.asList(2L, 7L),
        LogReaderUtils.decodeRecordPositionsLongList(parsedHeader.get(HeaderMetadataType.RECORD_POSITIONS)));
  }

  @Test
  public void testSkipsDataRecordPositionsWithoutBaseFileInstant() throws Exception {
    Map<HeaderMetadataType, String> parsedHeader = writeDataLogFooterWithPositions(Option.empty(), 2L, 7L);

    assertFalse(parsedHeader.containsKey(HeaderMetadataType.BASE_FILE_INSTANT_TIME_OF_RECORD_POSITIONS));
    assertFalse(parsedHeader.containsKey(HeaderMetadataType.RECORD_POSITIONS));
  }

  @Test
  public void testAddsOutOfOrderRecordPositionsToDataLogFooter() throws Exception {
    Map<HeaderMetadataType, String> parsedHeader = writeDataLogFooterWithPositions(7L, 2L);

    assertEquals("001", parsedHeader.get(HeaderMetadataType.BASE_FILE_INSTANT_TIME_OF_RECORD_POSITIONS));
    assertEquals(Arrays.asList(7L, 2L),
        LogReaderUtils.decodeRecordPositionsLongList(parsedHeader.get(HeaderMetadataType.RECORD_POSITIONS)));
  }

  @Test
  public void testRemovesBaseFileInstantForInvalidRecordPosition() throws Exception {
    Map<HeaderMetadataType, String> parsedHeader = writeDataLogFooterWithPositions(7L, -1L);

    assertFalse(parsedHeader.containsKey(HeaderMetadataType.BASE_FILE_INSTANT_TIME_OF_RECORD_POSITIONS));
    assertFalse(parsedHeader.containsKey(HeaderMetadataType.RECORD_POSITIONS));
  }

  @Test
  public void testAddsDuplicateRecordPositionsToDataLogFooter() throws Exception {
    Map<HeaderMetadataType, String> parsedHeader = writeDataLogFooterWithPositions(7L, 7L);

    assertEquals("001", parsedHeader.get(HeaderMetadataType.BASE_FILE_INSTANT_TIME_OF_RECORD_POSITIONS));
    assertEquals(Arrays.asList(7L, 7L),
        LogReaderUtils.decodeRecordPositionsLongList(parsedHeader.get(HeaderMetadataType.RECORD_POSITIONS)));
  }

  @Test
  public void testAddsRecordPositionsToDeleteLogFooter() throws Exception {
    Map<HeaderMetadataType, String> parsedHeader = writeDeleteLogFooterWithPositions(Option.of("001"));

    assertEquals("001", parsedHeader.get(HeaderMetadataType.BASE_FILE_INSTANT_TIME_OF_RECORD_POSITIONS));
    assertEquals(Arrays.asList(7L),
        LogReaderUtils.decodeRecordPositionsLongList(parsedHeader.get(HeaderMetadataType.RECORD_POSITIONS)));
  }

  @Test
  public void testSkipsDeleteRecordPositionsWithoutBaseFileInstant() throws Exception {
    Map<HeaderMetadataType, String> parsedHeader = writeDeleteLogFooterWithPositions(Option.empty());

    assertFalse(parsedHeader.containsKey(HeaderMetadataType.BASE_FILE_INSTANT_TIME_OF_RECORD_POSITIONS));
    assertFalse(parsedHeader.containsKey(HeaderMetadataType.RECORD_POSITIONS));
  }

  @Test
  public void testUsesDefaultOrderingValueForCommitTimeDeleteLog() throws Exception {
    HoodieSchema schema = mock(HoodieSchema.class);
    HoodieRecord record = mock(HoodieRecord.class);
    when(record.getRecordKey()).thenReturn("key-1");
    when(record.getCurrentPosition()).thenReturn(7L);
    doReturn(HoodieRecord.DEFAULT_ORDERING_VALUE + 1).when(record).getOrderingValue(eq(schema), any(), any());

    writeDeleteLogFooterWithPositions(Option.empty(), record, schema, new ArrayList<>());

    verify(record, never()).getOrderingValue(eq(schema), any(), any());
  }

  @Test
  public void testConvertsOrderingValueForDeleteLog() throws Exception {
    assertArrayEquals(new Object[] {"stored-key-1", "stored-110"},
        writeDeleteLogFieldValues(Collections.singletonList("ts"), "110"));
  }

  @Test
  public void testNestedOrderingFieldFailsBeforeCreatingDeleteFile() throws Exception {
    HoodieSchema schema = HoodieSchema.parse("{\"type\":\"record\",\"name\":\"test\",\"fields\":["
        + "{\"name\":\"attributes\",\"type\":{\"type\":\"record\",\"name\":\"attrs\","
        + "\"fields\":[{\"name\":\"ts\",\"type\":\"long\"}]}}]}");
    LogFileCreationCallback callback = mock(LogFileCreationCallback.class);
    try (HoodieNativeLogFormatWriter writer = newNativeWriter(schema, Collections.singletonList("attributes.ts"), callback)) {
      HoodieAppendException failure = assertThrows(HoodieAppendException.class,
          () -> writer.appendDeleteRecord(mock(HoodieRecord.class), schema));
      assertTrue(failure.getCause().getMessage().contains("attributes.ts"));
      verify(callback, never()).preFileCreation(any());
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testFileWriterCreationFailureAbortsAppend(boolean delete) throws Exception {
    HoodieSchema schema = HoodieSchema.parse("{\"type\":\"record\",\"name\":\"test\",\"fields\":[]}");
    IOException failure = new IOException("cannot open log file");
    try (MockedStatic<HoodieFileWriterFactory> factory = mockStatic(HoodieFileWriterFactory.class);
         HoodieNativeLogFormatWriter writer = newNativeWriter(schema, Collections.emptyList(), mock(LogFileCreationCallback.class))) {
      factory.when(() -> HoodieFileWriterFactory.getFileWriter(
          eq("100"), any(), any(), any(), any(), any(), any())).thenThrow(failure);
      assertAppendSetupFailure(writer, schema, delete, failure);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testMarkerCreationFailureAbortsAppend(boolean delete) throws Exception {
    HoodieSchema schema = HoodieSchema.parse("{\"type\":\"record\",\"name\":\"test\",\"fields\":[]}");
    LogFileCreationCallback callback = mock(LogFileCreationCallback.class);
    RuntimeException failure = new IllegalStateException("cannot create marker");
    when(callback.preFileCreation(any())).thenThrow(failure);
    try (HoodieNativeLogFormatWriter writer = newNativeWriter(schema, Collections.emptyList(), callback)) {
      assertAppendSetupFailure(writer, schema, delete, failure);
    }
  }

  private static void assertAppendSetupFailure(HoodieNativeLogFormatWriter writer, HoodieSchema schema,
                                               boolean delete, Exception failure) {
    HoodieRecord record = mock(HoodieRecord.class);
    HoodieAppendException exception = assertThrows(HoodieAppendException.class, () -> {
      if (delete) {
        writer.appendDeleteRecord(record, schema);
      } else {
        writer.appendRecord(record, schema);
      }
    });
    assertSame(failure, exception.getCause());
    assertFalse(writer.hasPendingWrites());
  }

  private static HoodieNativeLogFormatWriter newNativeWriter(HoodieSchema schema, List<String> orderingFields,
                                                              LogFileCreationCallback callback) throws IOException {
    return new HoodieNativeLogFormatWriter(4096, mock(HoodieStorage.class), new StoragePath("/tmp/partition"),
        "file-1", "100", 1, "1-0-1", 1024L, callback, HoodieTableVersion.TEN,
        HoodieWriteConfig.newBuilder().withPath("/tmp").build(), HoodieFileFormat.PARQUET, schema,
        mock(TaskContextSupplier.class), new AvroRecordContext(), orderingFields, Option.empty());
  }

  @Test
  public void testConvertsEachOrderingValueForDeleteLog() throws Exception {
    // The default ordering value stands for a null ordering field and is written as NULL.
    assertArrayEquals(new Object[] {"stored-key-1", "stored-110", null, "stored-2"},
        writeDeleteLogFieldValues(Arrays.asList("ts", "seq", "seq2"),
            new ArrayComparable(new Comparable[] {"110", OrderingValues.getDefault(), "2"})));
  }

  @Test
  public void testSkipsUnsupportedDataFileFormatMetadata() throws Exception {
    Option<Object> metadata = writeDataLogAndGetFormatMetadata(
        true, null, new UnsupportedOperationException("unsupported"));

    assertFalse(metadata.isPresent());
  }

  @Test
  public void testRetainsSupportedDataFileFormatMetadata() throws Exception {
    Object expectedMetadata = new Object();

    Option<Object> metadata = writeDataLogAndGetFormatMetadata(true, expectedMetadata, null);

    assertEquals(expectedMetadata, metadata.get());
  }

  @Test
  public void testSkipsDataFileFormatMetadataWhenColumnStatsDisabled() throws Exception {
    Option<Object> metadata = writeDataLogAndGetFormatMetadata(
        false, null, new AssertionError("metadata should not be requested"));

    assertFalse(metadata.isPresent());
  }

  @ParameterizedTest
  @CsvSource({
      "io, false, false", "io, false, true",
      "io, true, false", "io, true, true",
      "runtime, true, false", "runtime, true, true",
      "metadata, false, false", "metadata, false, true",
      "metadata, true, false", "metadata, true, true",
      "error, true, false", "error, true, true",
      "none, true, false", "none, true, true",
      "shared, true, false", "shared, true, true"
  })
  public void testClosesBothWritersAndClearsStateOnFailure(
      String failureMode, boolean failDelete, boolean flushAppend) throws Exception {
    HoodieSchema schema = HoodieSchema.parse("{\"type\":\"record\",\"name\":\"test\",\"fields\":[]}");
    HoodieWriteConfig config = mock(HoodieWriteConfig.class);
    HoodieRecordMerger merger = mock(HoodieRecordMerger.class);
    HoodieStorage storage = mock(HoodieStorage.class);
    HoodieFileWriter dataWriter = mockFileWriter();
    HoodieFileWriter deleteWriter = mockFileWriter();
    HoodieFileWriter nextDataWriter = mockFileWriter();
    HoodieFileWriter nextDeleteWriter = mockFileWriter();
    when(config.getProps()).thenReturn(new TypedProperties());
    when(config.getRecordMerger()).thenReturn(merger);
    when(config.isMetadataColumnStatsIndexEnabled()).thenReturn(true);
    when(merger.getRecordType()).thenReturn(HoodieRecord.HoodieRecordType.AVRO);
    when(storage.getPathInfo(any(StoragePath.class))).thenAnswer(invocation ->
        new StoragePathInfo(invocation.getArgument(0), 1L, false, (short) 1, 1L, 1L));

    Throwable dataFailure = null;
    if ("metadata".equals(failureMode)) {
      dataFailure = new IllegalStateException("metadata failed");
      when(dataWriter.getFileFormatMetadata()).thenThrow(dataFailure);
    } else if (!"none".equals(failureMode)) {
      dataFailure = "runtime".equals(failureMode) ? new IllegalStateException("data close failed")
          : "error".equals(failureMode) ? new AssertionError("data close failed") : new IOException("data close failed");
      doThrow(dataFailure).when(dataWriter).close();
    }
    Throwable deleteFailure = "shared".equals(failureMode) ? dataFailure : new IOException("delete close failed");

    try (MockedStatic<HoodieFileWriterFactory> writerFactory = mockStatic(HoodieFileWriterFactory.class)) {
      writerFactory.when(() -> HoodieFileWriterFactory.getFileWriter(
              eq("100"), any(StoragePath.class), eq(storage), eq(config), any(HoodieSchema.class),
              any(TaskContextSupplier.class), eq(HoodieRecord.HoodieRecordType.AVRO)))
          .thenReturn(dataWriter, deleteWriter, nextDataWriter, nextDeleteWriter);
      HoodieNativeLogFormatWriter writer = new HoodieNativeLogFormatWriter(
          4096, storage, new StoragePath("/tmp/partition"), "file-1", "100", 1, "1-0-1", 1024L,
          new LogFileCreationCallback() {
          }, HoodieTableVersion.current(), config, HoodieFileFormat.PARQUET, schema,
          mock(TaskContextSupplier.class), new AvroRecordContext(), new ArrayList<>(), Option.of("001"));
      doAnswer(invocation -> {
        assertTrue(writer.hasPendingWrites(), "The delete writer must remain referenced until close is attempted");
        if (failDelete) {
          throw deleteFailure;
        }
        return null;
      }).when(deleteWriter).close();
      writer.appendRecord(recordWithPosition("key-1", 1L, schema), schema);
      writer.appendDeleteRecord(recordWithPosition("key-2", 2L, schema), schema);

      Throwable expected = dataFailure != null ? dataFailure : deleteFailure;
      Throwable thrown = assertThrows(Throwable.class, () -> {
        if (flushAppend) {
          writer.flushAppend(new HashMap<>());
        } else {
          writer.close();
        }
      });
      if (!flushAppend && expected instanceof IOException) {
        assertEquals(HoodieIOException.class, thrown.getClass());
        thrown = thrown.getCause();
      }
      assertSame(expected, thrown);
      if (dataFailure != null && failDelete && dataFailure != deleteFailure) {
        assertEquals(1, thrown.getSuppressed().length);
        assertSame(deleteFailure, thrown.getSuppressed()[0]);
      } else {
        assertEquals(0, thrown.getSuppressed().length);
      }
      assertFalse(writer.hasPendingWrites());
      assertFalse(writer.getLastDataFileFormatMetadata().isPresent());
      writer.close();
      verify(dataWriter).close();
      verify(deleteWriter).close();

      // A subsequent append must not inherit positions from the failed close.
      writer.appendRecord(recordWithPosition("key-3", 3L, schema), schema);
      writer.appendDeleteRecord(recordWithPosition("key-4", 4L, schema), schema);
      Map<HeaderMetadataType, String> header = new HashMap<>();
      header.put(HeaderMetadataType.BASE_FILE_INSTANT_TIME_OF_RECORD_POSITIONS, "001");
      writer.flushAppend(header);
      for (HoodieFileWriter fileWriter : Arrays.asList(nextDataWriter, nextDeleteWriter)) {
        ArgumentCaptor<Map<String, String>> footerCaptor = ArgumentCaptor.forClass(Map.class);
        verify(fileWriter).addFooterMetadata(footerCaptor.capture());
        Map<HeaderMetadataType, String> parsedHeader = NativeLogFooterMetadata.fromFooterMetadata(footerCaptor.getValue());
        assertEquals(Arrays.asList(fileWriter == nextDataWriter ? 3L : 4L),
            LogReaderUtils.decodeRecordPositionsLongList(parsedHeader.get(HeaderMetadataType.RECORD_POSITIONS)));
      }
    }
  }

  private static Option<Object> writeDataLogAndGetFormatMetadata(
      boolean columnStatsEnabled, Object formatMetadata, Throwable metadataFailure) throws Exception {
    String instantTime = "100";
    HoodieStorage storage = mock(HoodieStorage.class);
    HoodieWriteConfig config = mock(HoodieWriteConfig.class);
    HoodieSchema schema = mock(HoodieSchema.class);
    HoodieRecordMerger merger = mock(HoodieRecordMerger.class);
    HoodieFileWriter fileWriter = mockFileWriter();
    StoragePath parentPath = new StoragePath("/tmp/partition");

    when(config.getProps()).thenReturn(new TypedProperties());
    when(config.getRecordMerger()).thenReturn(merger);
    when(config.isMetadataColumnStatsIndexEnabled()).thenReturn(columnStatsEnabled);
    when(merger.getRecordType()).thenReturn(HoodieRecord.HoodieRecordType.AVRO);
    when(storage.exists(any(StoragePath.class))).thenReturn(false);
    when(storage.getPathInfo(any(StoragePath.class))).thenAnswer(invocation ->
        new StoragePathInfo(invocation.getArgument(0), 1L, false, (short) 1, 1L, 1L));
    if (metadataFailure != null) {
      when(fileWriter.getFileFormatMetadata()).thenThrow(metadataFailure);
    } else {
      when(fileWriter.getFileFormatMetadata()).thenReturn(formatMetadata);
    }

    try (MockedStatic<HoodieFileWriterFactory> writerFactory = mockStatic(HoodieFileWriterFactory.class)) {
      writerFactory.when(() -> HoodieFileWriterFactory.getFileWriter(
              eq(instantTime), any(StoragePath.class), eq(storage), eq(config), eq(schema),
              any(TaskContextSupplier.class), eq(HoodieRecord.HoodieRecordType.AVRO)))
          .thenReturn(fileWriter);

      HoodieNativeLogFormatWriter writer = new HoodieNativeLogFormatWriter(
          4096,
          storage,
          parentPath,
          "file-1",
          instantTime,
          1,
          "1-0-1",
          1024L,
          new LogFileCreationCallback() {
          },
          HoodieTableVersion.current(),
          config,
          HoodieFileFormat.PARQUET,
          schema,
          mock(TaskContextSupplier.class),
          mock(RecordContext.class),
          new ArrayList<>(),
          Option.empty());

      writer.appendRecord(recordWithPosition("key-1", 1L, schema),
          schema);
      writer.flushAppend(new HashMap<>());
      return writer.getLastDataFileFormatMetadata();
    }
  }

  private static Map<HeaderMetadataType, String> writeDataLogFooterWithPositions(long... positions) throws Exception {
    return writeDataLogFooterWithPositions(Option.of("001"), positions);
  }

  private static Map<HeaderMetadataType, String> writeDataLogFooterWithPositions(
      Option<String> baseFileInstantTimeOfPositions, long... positions) throws Exception {
    String instantTime = "100";
    String schemaString = "{\"type\":\"record\",\"name\":\"test\",\"fields\":[]}";
    HoodieStorage storage = mock(HoodieStorage.class);
    HoodieWriteConfig config = mock(HoodieWriteConfig.class);
    HoodieSchema schema = mock(HoodieSchema.class);
    HoodieRecordMerger merger = mock(HoodieRecordMerger.class);
    HoodieFileWriter fileWriter = mockFileWriter();
    StoragePath parentPath = new StoragePath("/tmp/partition");

    when(config.getProps()).thenReturn(new TypedProperties());
    when(config.getRecordMerger()).thenReturn(merger);
    when(merger.getRecordType()).thenReturn(HoodieRecord.HoodieRecordType.AVRO);
    when(storage.exists(any(StoragePath.class))).thenReturn(false);
    when(storage.getPathInfo(any(StoragePath.class))).thenAnswer(invocation ->
        new StoragePathInfo(invocation.getArgument(0), 1L, false, (short) 1, 1L, 1L));

    try (MockedStatic<HoodieFileWriterFactory> writerFactory = mockStatic(HoodieFileWriterFactory.class)) {
      writerFactory.when(() -> HoodieFileWriterFactory.getFileWriter(
              eq(instantTime), any(StoragePath.class), eq(storage), eq(config), eq(schema),
              any(TaskContextSupplier.class), eq(HoodieRecord.HoodieRecordType.AVRO)))
          .thenReturn(fileWriter);

      HoodieNativeLogFormatWriter writer = new HoodieNativeLogFormatWriter(
          4096,
          storage,
          parentPath,
          "file-1",
          instantTime,
          1,
          "1-0-1",
          1024L,
          new LogFileCreationCallback() {
          },
          HoodieTableVersion.current(),
          config,
          HoodieFileFormat.PARQUET,
          schema,
          mock(TaskContextSupplier.class),
          mock(RecordContext.class),
          new ArrayList<>(),
          baseFileInstantTimeOfPositions);

      for (int i = 0; i < positions.length; i++) {
        writer.appendRecord(recordWithPosition("key-" + i, positions[i], schema),
            schema);
      }

      if (!baseFileInstantTimeOfPositions.isPresent()) {
        assertNoBufferedRecordPositions(writer, "dataRecordPositions");
      }

      Map<HeaderMetadataType, String> header = new HashMap<>();
      header.put(HeaderMetadataType.SCHEMA, schemaString);
      baseFileInstantTimeOfPositions.ifPresent(baseInstantTime ->
          header.put(HeaderMetadataType.BASE_FILE_INSTANT_TIME_OF_RECORD_POSITIONS, baseInstantTime));
      writer.flushAppend(header);
    }

    ArgumentCaptor<Map<String, String>> footerCaptor = ArgumentCaptor.forClass(Map.class);
    verify(fileWriter).addFooterMetadata(footerCaptor.capture());
    return NativeLogFooterMetadata.fromFooterMetadata(footerCaptor.getValue());
  }

  private static Map<HeaderMetadataType, String> writeDeleteLogFooterWithPositions(
      Option<String> baseFileInstantTimeOfPositions) throws Exception {
    HoodieSchema schema = mock(HoodieSchema.class);
    return writeDeleteLogFooterWithPositions(
        baseFileInstantTimeOfPositions, recordWithPosition("key-1", 7L, schema), schema, new ArrayList<>());
  }

  private static Map<HeaderMetadataType, String> writeDeleteLogFooterWithPositions(
      Option<String> baseFileInstantTimeOfPositions, HoodieRecord record, HoodieSchema schema,
      List<String> orderingFieldNames) throws Exception {
    String instantTime = "100";
    String schemaString = "{\"type\":\"record\",\"name\":\"test\",\"fields\":[]}";
    HoodieStorage storage = mock(HoodieStorage.class);
    HoodieWriteConfig config = mock(HoodieWriteConfig.class);
    HoodieRecordMerger merger = mock(HoodieRecordMerger.class);
    HoodieFileWriter fileWriter = mockFileWriter();
    RecordContext recordContext = mock(RecordContext.class);
    StoragePath parentPath = new StoragePath("/tmp/partition");

    when(config.getProps()).thenReturn(new TypedProperties());
    when(config.getRecordMerger()).thenReturn(merger);
    when(merger.getRecordType()).thenReturn(HoodieRecord.HoodieRecordType.AVRO);
    when(recordContext.getEngineRecordType()).thenReturn(HoodieRecord.HoodieRecordType.AVRO);
    when(recordContext.convertValueToEngineType(any())).thenAnswer(invocation -> invocation.getArgument(0));
    when(recordContext.constructEngineRecord(any(HoodieSchema.class), any(Object[].class)))
        .thenReturn(new Object());
    when(storage.exists(any(StoragePath.class))).thenReturn(false);
    when(storage.getPathInfo(any(StoragePath.class))).thenAnswer(invocation ->
        new StoragePathInfo(invocation.getArgument(0), 1L, false, (short) 1, 1L, 1L));

    try (MockedStatic<HoodieFileWriterFactory> writerFactory = mockStatic(HoodieFileWriterFactory.class)) {
      writerFactory.when(() -> HoodieFileWriterFactory.getFileWriter(
              eq(instantTime), any(StoragePath.class), eq(storage), eq(config), any(HoodieSchema.class),
              any(TaskContextSupplier.class), eq(HoodieRecord.HoodieRecordType.AVRO)))
          .thenReturn(fileWriter);

      HoodieNativeLogFormatWriter writer = new HoodieNativeLogFormatWriter(
          4096,
          storage,
          parentPath,
          "file-1",
          instantTime,
          1,
          "1-0-1",
          1024L,
          new LogFileCreationCallback() {
          },
          HoodieTableVersion.current(),
          config,
          HoodieFileFormat.PARQUET,
          schema,
          mock(TaskContextSupplier.class),
          recordContext,
          orderingFieldNames,
          baseFileInstantTimeOfPositions);

      writer.appendDeleteRecord(record, schema);

      if (!baseFileInstantTimeOfPositions.isPresent()) {
        assertNoBufferedRecordPositions(writer, "deleteRecordPositions");
        verify(record, never()).getCurrentPosition();
      }

      Map<HeaderMetadataType, String> header = new HashMap<>();
      header.put(HeaderMetadataType.SCHEMA, schemaString);
      baseFileInstantTimeOfPositions.ifPresent(baseInstantTime ->
          header.put(HeaderMetadataType.BASE_FILE_INSTANT_TIME_OF_RECORD_POSITIONS, baseInstantTime));
      writer.flushAppend(header);
    }

    ArgumentCaptor<Map<String, String>> footerCaptor = ArgumentCaptor.forClass(Map.class);
    verify(fileWriter).addFooterMetadata(footerCaptor.capture());
    return NativeLogFooterMetadata.fromFooterMetadata(footerCaptor.getValue());
  }

  private static Object[] writeDeleteLogFieldValues(List<String> orderingFieldNames, Comparable orderingValue) throws Exception {
    String schemaString = "{\"type\":\"record\",\"name\":\"test\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},"
        + "{\"name\":\"ts\",\"type\":\"string\"},{\"name\":\"seq\",\"type\":\"string\"},{\"name\":\"seq2\",\"type\":\"string\"}]}";
    HoodieSchema schema = HoodieSchema.parse(schemaString);
    HoodieWriteConfig config = HoodieWriteConfig.newBuilder().withPath("/tmp").withSchema(schemaString).build();
    HoodieStorage storage = mock(HoodieStorage.class);
    TaskContextSupplier taskContextSupplier = mock(TaskContextSupplier.class);
    HoodieRecord record = mock(HoodieRecord.class);
    when(record.getRecordKey()).thenReturn("key-1");
    doReturn(orderingValue).when(record).getOrderingValue(eq(schema), any(), any());
    RecordContext recordContext = mock(RecordContext.class);
    when(recordContext.getEngineRecordType()).thenReturn(HoodieRecord.HoodieRecordType.AVRO);
    // Marks every value that went through the conversion to the stored engine type.
    when(recordContext.convertValueToEngineType(any())).thenAnswer(invocation -> "stored-" + invocation.getArgument(0));
    when(recordContext.constructEngineRecord(any(HoodieSchema.class), any(Object[].class))).thenReturn(new Object());

    try (MockedStatic<HoodieFileWriterFactory> writerFactory = mockStatic(HoodieFileWriterFactory.class)) {
      writerFactory.when(() -> HoodieFileWriterFactory.getFileWriter(
              eq("100"), any(StoragePath.class), eq(storage), eq(config), any(HoodieSchema.class),
              eq(taskContextSupplier), eq(HoodieRecord.HoodieRecordType.AVRO)))
          .thenReturn(mock(HoodieFileWriter.class));

      try (HoodieNativeLogFormatWriter writer = new HoodieNativeLogFormatWriter(
          4096, storage, new StoragePath("/tmp/partition"), "file-1", "100", 1, "1-0-1", 1024L,
          new LogFileCreationCallback() {
          }, HoodieTableVersion.current(), config, HoodieFileFormat.PARQUET, schema,
          taskContextSupplier, recordContext, orderingFieldNames, Option.empty())) {
        writer.appendDeleteRecord(record, schema);
      }
    }
    ArgumentCaptor<Object[]> fieldValuesCaptor = ArgumentCaptor.forClass(Object[].class);
    verify(recordContext).constructEngineRecord(any(HoodieSchema.class), fieldValuesCaptor.capture());
    return fieldValuesCaptor.getValue();
  }

  private static HoodieFileWriter mockFileWriter() {
    HoodieFileWriter fileWriter = mock(HoodieFileWriter.class);
    when(fileWriter.getWrittenFileSize()).thenReturn(Option.empty());
    return fileWriter;
  }

  private static void assertNoBufferedRecordPositions(HoodieNativeLogFormatWriter writer, String fieldName) throws Exception {
    Field field = HoodieNativeLogFormatWriter.class.getDeclaredField(fieldName);
    field.setAccessible(true);
    assertTrue(((List<?>) field.get(writer)).isEmpty(), "Positions should not be buffered without a base file instant");
  }

  private static HoodieRecord recordWithPosition(String key, long position, HoodieSchema schema) throws Exception {
    HoodieRecord record = mock(HoodieRecord.class);
    when(record.getRecordKey()).thenReturn(key);
    when(record.getCurrentPosition()).thenReturn(position);
    when(record.getOrderingValue(eq(schema), any(), any())).thenReturn(OrderingValues.getDefault());
    return record;
  }
}
