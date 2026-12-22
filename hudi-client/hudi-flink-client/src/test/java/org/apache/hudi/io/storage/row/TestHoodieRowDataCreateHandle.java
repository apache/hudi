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

package org.apache.hudi.io.storage.row;

import org.apache.hudi.client.WriteStatus;
import org.apache.hudi.client.model.HoodieRowDataCreation;
import org.apache.hudi.common.engine.EngineType;
import org.apache.hudi.common.model.HoodiePayloadProps;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieRecordDelegate;
import org.apache.hudi.common.model.HoodieWriteStat;
import org.apache.hudi.common.model.MetaFieldsMode;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.ParquetUtils;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.table.HoodieFlinkTable;
import org.apache.hudi.table.HoodieTable;
import org.apache.hudi.testutils.HoodieFlinkClientTestHarness;
import org.apache.hudi.util.HoodieSchemaConverter;

import org.apache.avro.generic.GenericRecord;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.hadoop.fs.Path;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.Appender;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Properties;
import java.util.stream.Stream;

import static org.apache.hudi.common.model.DefaultHoodieRecordPayload.METADATA_EVENT_TIME_KEY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * Test cases for {@link HoodieRowDataCreateHandle}.
 */
public class TestHoodieRowDataCreateHandle extends HoodieFlinkClientTestHarness {

  private static final String PARTITION_PATH = "2024/10/21";
  private static final String FILE_ID = "file-1";
  private static final String INSTANT_TIME = "20241021120000";
  private static final int TASK_PARTITION_ID = 0;
  private static final long TASK_ID = 1;
  private static final long TASK_EPOCH_ID = 1;

  @BeforeEach
  public void setUp() throws IOException {
    initPath();
    initFileSystem();
    initMetaClient();
  }

  @AfterEach
  public void tearDown() throws Exception {
    cleanupResources();
  }

  @ParameterizedTest
  @EnumSource(MetaFieldsMode.class)
  void testMetaFieldsMode(MetaFieldsMode mode) throws Exception {
    RowType rowType = (RowType) DataTypes.ROW(DataTypes.FIELD("id", DataTypes.STRING())).notNull().getLogicalType();
    HoodieSchema schema = HoodieSchemaConverter.convertToSchema(rowType);
    HoodieWriteConfig config = HoodieWriteConfig.newBuilder()
        .withPath(basePath)
        .withEngineType(EngineType.FLINK)
        .withMetaFieldsMode(mode)
        .withEmbeddedTimelineServerEnabled(false)
        .withSchema(schema.toString())
        .build();
    HoodieFlinkTable<?> table = HoodieFlinkTable.create(config, context, metaClient);
    for (boolean preserveMetadata : new boolean[] {false, true}) {
      HoodieRowDataCreateHandle handle = new HoodieRowDataCreateHandle(
          table, config, PARTITION_PATH, FILE_ID + preserveMetadata, INSTANT_TIME,
          TASK_PARTITION_ID, TASK_ID, TASK_EPOCH_ID,
          HoodieSchemaUtils.addMetadataFields(schema, false), preserveMetadata, false);
      RowData row = GenericRowData.of(StringData.fromString("id1"));
      if (preserveMetadata) {
        row = HoodieRowDataCreation.create(
            mode.isCommitTimePopulated() ? "old-instant" : null,
            mode == MetaFieldsMode.ALL ? "old-sequence" : null,
            mode.isRecordKeyPopulated() ? "id1" : null,
            mode == MetaFieldsMode.ALL ? PARTITION_PATH : null,
            mode.isFileNamePopulated() ? "old-file" : null,
            row, false, false);
      }
      handle.write("id1", PARTITION_PATH, row);
      WriteStatus status = handle.close();
      assertEquals(0, status.getTotalErrorRecords());
      StoragePath file = new StoragePath(basePath, status.getStat().getPath());
      GenericRecord stored = new ParquetUtils().readAvroRecords(metaClient.getStorage(), file).get(0);
      assertEquals("id1", stored.get("id").toString());
      assertEquals(mode.isCommitTimePopulated() ? (preserveMetadata ? "old-instant" : INSTANT_TIME) : null,
          Objects.toString(stored.get(HoodieRecord.COMMIT_TIME_METADATA_FIELD), null));
      assertEquals(mode != MetaFieldsMode.ALL, stored.get(HoodieRecord.COMMIT_SEQNO_METADATA_FIELD) == null);
      if (preserveMetadata && mode == MetaFieldsMode.ALL) {
        assertEquals("old-sequence", stored.get(HoodieRecord.COMMIT_SEQNO_METADATA_FIELD).toString());
      }
      assertEquals(mode.isRecordKeyPopulated() ? "id1" : null,
          Objects.toString(stored.get(HoodieRecord.RECORD_KEY_METADATA_FIELD), null));
      assertEquals(mode == MetaFieldsMode.ALL ? PARTITION_PATH : null,
          Objects.toString(stored.get(HoodieRecord.PARTITION_PATH_METADATA_FIELD), null));
      assertEquals(mode.isFileNamePopulated() ? file.getName() : null,
          Objects.toString(stored.get(HoodieRecord.FILENAME_METADATA_FIELD), null));
    }
  }

  @Test
  void testCloseTakesFileSizeFromWriter() throws Exception {
    RowType rowType = (RowType) DataTypes.ROW(DataTypes.FIELD("id", DataTypes.STRING())).notNull().getLogicalType();
    HoodieSchema schema = HoodieSchemaConverter.convertToSchema(rowType);
    HoodieWriteConfig config = HoodieWriteConfig.newBuilder()
        .withPath(basePath)
        .withEngineType(EngineType.FLINK)
        .withEmbeddedTimelineServerEnabled(false)
        .withSchema(schema.toString())
        .build();
    HoodieFlinkTable<?> table = spy(HoodieFlinkTable.create(config, context, metaClient));
    HoodieStorage storage = spy(table.getStorage());
    doReturn(storage).when(table).getStorage();
    HoodieRowDataCreateHandle handle = new HoodieRowDataCreateHandle(
        table, config, PARTITION_PATH, FILE_ID, INSTANT_TIME, TASK_PARTITION_ID, TASK_ID, TASK_EPOCH_ID,
        HoodieSchemaUtils.addMetadataFields(schema, false), false, false);
    handle.write("id1", PARTITION_PATH, GenericRowData.of(StringData.fromString("id1")));
    WriteStatus status = handle.close();

    verify(storage, never()).getPathInfo(argThat(path -> path.getName().equals(handle.getFileName())));
    long fileLength = metaClient.getStorage().getPathInfo(new StoragePath(basePath, status.getStat().getPath())).getLength();
    assertEquals(fileLength, status.getStat().getFileSizeInBytes());
    assertEquals(fileLength, status.getStat().getTotalWriteBytes());
  }

  static Stream<Arguments> eventTimes() {
    return Stream.of(
        Arguments.of(DataTypes.BIGINT(), new Long[] {null, 0L, Long.MIN_VALUE, Long.MAX_VALUE,
            999_999_999L, 10_000_000_000L, 999_999_999_999L, 10_000_000_000_000L,
            -99_999_999L, -1_000_000_000L, -99_999_999_999L, -1_000_000_000_000L}),
        Arguments.of(DataTypes.BIGINT(), new Long[] {1_000_000_000L, 9_999_999_999L, -100_000_000L, -999_999_999L}),
        Arguments.of(DataTypes.BIGINT(), new Long[] {1_000_000_000_000L, 9_999_999_999_999L, -100_000_000_000L, -999_999_999_999L}),
        Arguments.of(DataTypes.DOUBLE(), new Double[] {null, Double.NaN, Double.POSITIVE_INFINITY, 999_999_999.9,
            1_729_512_000.9, 1_729_512_000_123.9, -123_456_789.9, -987_654_321_123.9}));
  }

  @ParameterizedTest
  @MethodSource("eventTimes")
  void testNumericEventTimesMatchStringMetadata(DataType type, Number[] values) throws IOException {
    HoodieRowDataCreateHandle handle = createEventTimeHandle(type, false);
    WriteStatus expected = new WriteStatus();
    expected.setStat(new HoodieWriteStat());
    for (int i = 0; i < values.length; i++) {
      String key = "id" + i;
      Number value = values[i];
      expected.markSuccess(HoodieRecordDelegate.create(key, PARTITION_PATH), Option.ofNullable(value)
          .map(v -> Collections.singletonMap(METADATA_EVENT_TIME_KEY, Long.toString(v.longValue()))));
      handle.write(key, PARTITION_PATH, GenericRowData.of(value));
      assertEquals(expected.getStat().getMinEventTime(), handle.writeStatus.getStat().getMinEventTime(), key);
      assertEquals(expected.getStat().getMaxEventTime(), handle.writeStatus.getStat().getMaxEventTime(), key);
    }
    WriteStatus status = handle.close();
    assertEquals(expected.getTotalRecords(), status.getTotalRecords());
    assertEquals(0, status.getTotalErrorRecords());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testFailedWriteDoesNotContributeEventTime(boolean trackSuccess) throws IOException {
    HoodieRowDataCreateHandle handle = createEventTimeHandle(DataTypes.BIGINT(), false);
    handle.writeStatus.setTrackSuccessRecords(trackSuccess);
    doThrow(new IOException("write failed")).when(handle.fileWriter).writeRow(eq("bad"), any());
    handle.write("bad", PARTITION_PATH, GenericRowData.of(1_729_512_000L));
    handle.write("ok", PARTITION_PATH, GenericRowData.of(1_729_512_123L));

    WriteStatus status = handle.close();
    assertEquals(2, status.getTotalRecords());
    assertEquals(1, status.getTotalErrorRecords());
    assertEquals(1_729_512_123_000L, status.getStat().getMinEventTime());
    assertEquals(1_729_512_123_000L, status.getStat().getMaxEventTime());
    assertEquals(trackSuccess ? 1 : 0, status.getWrittenRecordDelegates().size());
    if (trackSuccess) {
      assertEquals("ok", status.getWrittenRecordDelegates().get(0).getRecordKey());
    }
  }

  @Test
  void testSkipMetadataWriteSkipsConfiguredEventTime() throws IOException {
    HoodieRowDataCreateHandle handle = createEventTimeHandle(DataTypes.BIGINT(), true);
    handle.write("id", PARTITION_PATH, GenericRowData.of(1_729_512_000L));
    WriteStatus status = handle.close();
    assertEquals(1, status.getTotalRecords());
    assertEquals(0, status.getTotalErrorRecords());
    assertNull(status.getStat().getMinEventTime());
    assertNull(status.getStat().getMaxEventTime());
  }

  static Stream<Arguments> eventTimePositions() {
    return Stream.of(DataTypes.BIGINT(), DataTypes.DOUBLE()).flatMap(type ->
        Stream.of(0, 1, 2).flatMap(position ->
            Stream.of(false, true).map(preserveMetadata -> Arguments.of(type, position, preserveMetadata))));
  }

  @ParameterizedTest
  @MethodSource("eventTimePositions")
  void testEventTimeFieldPosition(DataType type, int position, boolean preserveMetadata) throws IOException {
    // The other columns hold valid event times too, so reading the wrong ordinal changes the bounds.
    DataTypes.Field[] fields = new DataTypes.Field[3];
    GenericRowData row = new GenericRowData(3);
    for (int i = 0; i < fields.length; i++) {
      fields[i] = DataTypes.FIELD(i == position ? "event_time" : "other" + i, type);
      long value = 1_729_512_000L + i;
      row.setField(i, type.equals(DataTypes.DOUBLE()) ? (Object) (double) value : (Object) value);
    }
    HoodieSchema schema = HoodieSchemaConverter.convertToSchema(DataTypes.ROW(fields).notNull().getLogicalType());
    RowData record = preserveMetadata
        ? HoodieRowDataCreation.create("old-instant", "old-sequence", "id", PARTITION_PATH, "old-file", row, false, false)
        : row;

    HoodieRowDataCreateHandle handle = createHandle(schema, "event_time", preserveMetadata, false);
    handle.write("id", PARTITION_PATH, record);
    WriteStatus status = handle.close();

    assertEquals(0, status.getTotalErrorRecords());
    long expected = (1_729_512_000L + position) * 1000;
    assertEquals(expected, status.getStat().getMinEventTime());
    assertEquals(expected, status.getStat().getMaxEventTime());
  }

  static Stream<Arguments> unavailableEventTimeFields() {
    return Stream.of(
        Arguments.of(null, null),
        Arguments.of("", null),
        Arguments.of("missing", "Event time field 'missing' configured but not found in schema. "
            + "Event time metrics will be unavailable."),
        Arguments.of("name", "Event time field 'name' has unsupported type VARCHAR. "
            + "Only DOUBLE and BIGINT are supported. Event time metrics will be unavailable."));
  }

  @ParameterizedTest
  @MethodSource("unavailableEventTimeFields")
  void testUnavailableEventTimeField(String eventTimeField, String expectedWarning) throws IOException {
    HoodieSchema schema = HoodieSchemaConverter.convertToSchema(DataTypes.ROW(
        DataTypes.FIELD("name", DataTypes.STRING()),
        DataTypes.FIELD("ts", DataTypes.BIGINT())).notNull().getLogicalType());
    List<String> warnings = new ArrayList<>();
    Appender appender = new AbstractAppender("event-time-warnings", null, null, false, Property.EMPTY_ARRAY) {
      @Override
      public void append(LogEvent event) {
        if (event.getLevel() == Level.WARN) {
          warnings.add(event.getMessage().getFormattedMessage());
        }
      }
    };
    appender.start();
    Logger logger = (Logger) LogManager.getLogger(HoodieRowDataCreateHandle.class);
    logger.addAppender(appender);
    HoodieRowDataCreateHandle handle;
    try {
      handle = createHandle(schema, eventTimeField, false, false);
    } finally {
      logger.removeAppender(appender);
      appender.stop();
    }
    handle.write("id", PARTITION_PATH, GenericRowData.of(StringData.fromString("a"), 1_729_512_000L));
    WriteStatus status = handle.close();

    assertEquals(expectedWarning == null ? Collections.emptyList() : Collections.singletonList(expectedWarning), warnings);
    assertEquals(1, status.getTotalRecords());
    assertEquals(0, status.getTotalErrorRecords());
    assertNull(status.getStat().getMinEventTime());
    assertNull(status.getStat().getMaxEventTime());
  }

  @ParameterizedTest
  @CsvSource(value = {"NULL,0", "'',0", "event_time,1"}, nullValues = "NULL")
  void testSchemaConvertedOnlyForConfiguredEventTime(String eventTimeField, int conversions) {
    HoodieSchema schema = HoodieSchemaConverter.convertToSchema(
        DataTypes.ROW(DataTypes.FIELD("event_time", DataTypes.BIGINT())).notNull().getLogicalType());
    HoodieWriteConfig config = createConfig(schema, eventTimeField);
    HoodieFlinkTable<?> table = HoodieFlinkTable.create(config, context, metaClient);
    HoodieSchema writerSchema = HoodieSchemaUtils.addMetadataFields(schema, false);
    try (MockedStatic<HoodieSchemaConverter> converter = mockStatic(HoodieSchemaConverter.class, CALLS_REAL_METHODS)) {
      new HoodieRowDataCreateHandle(
          table, config, PARTITION_PATH, FILE_ID, INSTANT_TIME,
          TASK_PARTITION_ID, TASK_ID, TASK_EPOCH_ID, writerSchema, false, false) {
        @Override
        protected HoodieRowDataFileWriter createNewFileWriter(
            Path path, HoodieTable table, HoodieWriteConfig config, String instantTime) {
          // The real writer converts the schema on its own.
          return mock(HoodieRowDataFileWriter.class);
        }
      };
      converter.verify(() -> HoodieSchemaConverter.convertToRowType(any()), times(conversions));
    }
  }

  private HoodieRowDataCreateHandle createEventTimeHandle(DataType type, boolean skipMetadataWrite) {
    HoodieSchema schema = HoodieSchemaConverter.convertToSchema(
        DataTypes.ROW(DataTypes.FIELD("event_time", type)).notNull().getLogicalType());
    return createHandle(schema, "event_time", false, skipMetadataWrite);
  }

  private HoodieWriteConfig createConfig(HoodieSchema schema, String eventTimeField) {
    Properties props = new Properties();
    if (eventTimeField != null) {
      props.setProperty(HoodiePayloadProps.PAYLOAD_EVENT_TIME_FIELD_PROP_KEY, eventTimeField);
    }
    return HoodieWriteConfig.newBuilder()
        .withPath(basePath)
        .withEngineType(EngineType.FLINK)
        .withProperties(props)
        .withWriteIgnoreFailed(true)
        .withEmbeddedTimelineServerEnabled(false)
        .withSchema(schema.toString())
        .build();
  }

  private HoodieRowDataCreateHandle createHandle(
      HoodieSchema schema, String eventTimeField, boolean preserveMetadata, boolean skipMetadataWrite) {
    HoodieWriteConfig config = createConfig(schema, eventTimeField);
    HoodieFlinkTable<?> table = HoodieFlinkTable.create(config, context, metaClient);
    return new HoodieRowDataCreateHandle(
        table, config, PARTITION_PATH, FILE_ID, INSTANT_TIME,
        TASK_PARTITION_ID, TASK_ID, TASK_EPOCH_ID,
        skipMetadataWrite ? schema : HoodieSchemaUtils.addMetadataFields(schema, false), preserveMetadata, skipMetadataWrite) {
      @Override
      protected HoodieRowDataFileWriter createNewFileWriter(
          Path path, HoodieTable table, HoodieWriteConfig config, String instantTime) throws IOException {
        return spy(super.createNewFileWriter(path, table, config, instantTime));
      }
    };
  }

  @Test
  public void testEventTimeFieldIndexWithNoConfiguration() throws Exception {
    // Schema with a DOUBLE field but no event_time configured
    DataType dataType = DataTypes.ROW(
        DataTypes.FIELD("uuid", DataTypes.VARCHAR(20)),
        DataTypes.FIELD("name", DataTypes.VARCHAR(20)),
        DataTypes.FIELD("age", DataTypes.INT()),
        DataTypes.FIELD("timestamp", DataTypes.DOUBLE()),
        DataTypes.FIELD("partition", DataTypes.VARCHAR(20))
    ).notNull();
    RowType baseRowType = (RowType) dataType.getLogicalType();

    HoodieWriteConfig config = HoodieWriteConfig.newBuilder()
        .withPath(basePath)
        .withEmbeddedTimelineServerEnabled(false)
        .withSchema(HoodieSchemaConverter.convertToSchema(baseRowType).getAvroSchema().toString())
        // No event time field configured
        .build();

    HoodieFlinkTable<?> table = HoodieFlinkTable.create(config, context, metaClient);

    HoodieRowDataCreateHandle handle = new HoodieRowDataCreateHandle(
        table, config, PARTITION_PATH, FILE_ID, INSTANT_TIME,
        TASK_PARTITION_ID, TASK_ID, TASK_EPOCH_ID,
        HoodieSchemaUtils.addMetadataFields(HoodieSchemaConverter.convertToSchema(baseRowType), false), false, false);

    assertNotNull(handle);
  }

  @Test
  public void testEventTimeExtractionWithValidDoubleField() throws Exception {
    // Schema with DOUBLE event_time field
    DataType dataType = DataTypes.ROW(
        DataTypes.FIELD("uuid", DataTypes.VARCHAR(20)),
        DataTypes.FIELD("name", DataTypes.VARCHAR(20)),
        DataTypes.FIELD("age", DataTypes.INT()),
        DataTypes.FIELD("event_time", DataTypes.DOUBLE()),  // epoch seconds
        DataTypes.FIELD("partition", DataTypes.VARCHAR(20))
    ).notNull();
    RowType baseRowType = (RowType) dataType.getLogicalType();

    Properties props = new Properties();
    props.setProperty(HoodiePayloadProps.PAYLOAD_EVENT_TIME_FIELD_PROP_KEY, "event_time");
    HoodieWriteConfig config = HoodieWriteConfig.newBuilder()
        .withPath(basePath)
        .withProperties(props)
        .withSchema(HoodieSchemaConverter.convertToSchema(baseRowType).getAvroSchema().toString())
        .withEmbeddedTimelineServerEnabled(false)
        .build();

    HoodieFlinkTable<?> table = HoodieFlinkTable.create(config, context, metaClient);

    HoodieRowDataCreateHandle handle = new HoodieRowDataCreateHandle(
        table, config, PARTITION_PATH, FILE_ID, INSTANT_TIME,
        TASK_PARTITION_ID, TASK_ID, TASK_EPOCH_ID,
        HoodieSchemaUtils.addMetadataFields(HoodieSchemaConverter.convertToSchema(baseRowType), false), false, false);

    // Create test records with event time
    double eventTimeSeconds1 = 1729512000.0; // 2024-10-21 12:00:00
    double eventTimeSeconds2 = 1729515600.0; // 2024-10-21 13:00:00

    GenericRowData row1 = new GenericRowData(5);
    row1.setField(0, StringData.fromString("id1"));
    row1.setField(1, StringData.fromString("Alice"));
    row1.setField(2, 25);
    row1.setField(3, eventTimeSeconds1);
    row1.setField(4, StringData.fromString(PARTITION_PATH));

    GenericRowData row2 = new GenericRowData(5);
    row2.setField(0, StringData.fromString("id2"));
    row2.setField(1, StringData.fromString("Bob"));
    row2.setField(2, 30);
    row2.setField(3, eventTimeSeconds2);
    row2.setField(4, StringData.fromString(PARTITION_PATH));

    // Write records
    handle.write("id1", PARTITION_PATH, row1);
    handle.write("id2", PARTITION_PATH, row2);

    // Get write status and verify event time
    WriteStatus writeStatus = handle.close();
    assertNotNull(writeStatus);
    assertNotNull(writeStatus.getStat());

    // Verify min/max event times are populated
    Long minEventTime = writeStatus.getStat().getMinEventTime();
    Long maxEventTime = writeStatus.getStat().getMaxEventTime();

    assertNotNull(minEventTime, "Min event time should be populated");
    assertNotNull(maxEventTime, "Max event time should be populated");

    // Verify the values are correct (converted from seconds to millis)
    assertEquals((long) (eventTimeSeconds1 * 1000), minEventTime.longValue(),
        "Min event time should match first record");
    assertEquals((long) (eventTimeSeconds2 * 1000), maxEventTime.longValue(),
        "Max event time should match second record");

    // Verify min <= max
    assertTrue(minEventTime <= maxEventTime, "Min event time should be <= max event time");
  }

  @Test
  public void testEventTimeExtractionWithBigintMillis() throws Exception {
    // Schema with BIGINT event_time field (millis)
    DataType dataType = DataTypes.ROW(
        DataTypes.FIELD("uuid", DataTypes.VARCHAR(20)),
        DataTypes.FIELD("name", DataTypes.VARCHAR(20)),
        DataTypes.FIELD("age", DataTypes.INT()),
        DataTypes.FIELD("event_time", DataTypes.BIGINT()),
        DataTypes.FIELD("partition", DataTypes.VARCHAR(20))
    ).notNull();
    RowType baseRowType = (RowType) dataType.getLogicalType();

    Properties props = new Properties();
    props.setProperty(HoodiePayloadProps.PAYLOAD_EVENT_TIME_FIELD_PROP_KEY, "event_time");
    HoodieWriteConfig config = HoodieWriteConfig.newBuilder()
        .withPath(basePath)
        .withProperties(props)
        .withEmbeddedTimelineServerEnabled(false)
        .withSchema(HoodieSchemaConverter.convertToSchema(baseRowType).getAvroSchema().toString())
        .build();

    HoodieFlinkTable<?> table = HoodieFlinkTable.create(config, context, metaClient);

    HoodieRowDataCreateHandle handle = new HoodieRowDataCreateHandle(
        table, config, PARTITION_PATH, FILE_ID, INSTANT_TIME,
        TASK_PARTITION_ID, TASK_ID, TASK_EPOCH_ID,
        HoodieSchemaUtils.addMetadataFields(HoodieSchemaConverter.convertToSchema(baseRowType), false), false, false);

    long eventTimeMillis1 = 1729512000000L;
    long eventTimeMillis2 = 1729515600000L;

    GenericRowData row1 = new GenericRowData(5);
    row1.setField(0, StringData.fromString("id1"));
    row1.setField(1, StringData.fromString("Alice"));
    row1.setField(2, 25);
    row1.setField(3, eventTimeMillis1);
    row1.setField(4, StringData.fromString(PARTITION_PATH));

    GenericRowData row2 = new GenericRowData(5);
    row2.setField(0, StringData.fromString("id2"));
    row2.setField(1, StringData.fromString("Bob"));
    row2.setField(2, 30);
    row2.setField(3, eventTimeMillis2);
    row2.setField(4, StringData.fromString(PARTITION_PATH));

    handle.write("id1", PARTITION_PATH, row1);
    handle.write("id2", PARTITION_PATH, row2);

    WriteStatus writeStatus = handle.close();
    assertNotNull(writeStatus);
    Long minEventTime = writeStatus.getStat().getMinEventTime();
    Long maxEventTime = writeStatus.getStat().getMaxEventTime();
    assertNotNull(minEventTime);
    assertNotNull(maxEventTime);
    assertEquals(eventTimeMillis1, minEventTime.longValue());
    assertEquals(eventTimeMillis2, maxEventTime.longValue());
  }

  @Test
  public void testEventTimeExtractionWithNullValues() throws Exception {
    // Schema with DOUBLE event_time field
    DataType dataType = DataTypes.ROW(
        DataTypes.FIELD("uuid", DataTypes.VARCHAR(20)),
        DataTypes.FIELD("name", DataTypes.VARCHAR(20)),
        DataTypes.FIELD("age", DataTypes.INT()),
        DataTypes.FIELD("event_time", DataTypes.DOUBLE()),
        DataTypes.FIELD("partition", DataTypes.VARCHAR(20))
    ).notNull();
    RowType baseRowType = (RowType) dataType.getLogicalType();

    Properties props = new Properties();
    props.setProperty(HoodiePayloadProps.PAYLOAD_EVENT_TIME_FIELD_PROP_KEY, "event_time");
    HoodieWriteConfig config = HoodieWriteConfig.newBuilder()
        .withPath(basePath)
        .withProperties(props)
        .withEmbeddedTimelineServerEnabled(false)
        .withSchema(HoodieSchemaConverter.convertToSchema(baseRowType).getAvroSchema().toString())
        .build();

    HoodieFlinkTable<?> table = HoodieFlinkTable.create(config, context, metaClient);

    HoodieRowDataCreateHandle handle = new HoodieRowDataCreateHandle(
        table, config, PARTITION_PATH, FILE_ID, INSTANT_TIME,
        TASK_PARTITION_ID, TASK_ID, TASK_EPOCH_ID,
        HoodieSchemaUtils.addMetadataFields(HoodieSchemaConverter.convertToSchema(baseRowType), false), false, false);

    // Create record with null event time
    GenericRowData row = new GenericRowData(5);
    row.setField(0, StringData.fromString("id1"));
    row.setField(1, StringData.fromString("Alice"));
    row.setField(2, 25);
    row.setField(3, null);  // null event time
    row.setField(4, StringData.fromString(PARTITION_PATH));

    // Write record
    handle.write("id1", PARTITION_PATH, row);

    // Get write status
    WriteStatus writeStatus = handle.close();
    assertNotNull(writeStatus);
    assertNotNull(writeStatus.getStat());

    // Verify event times are null when input is null
    assertNull(writeStatus.getStat().getMinEventTime(),
        "Min event time should be null when input is null");
    assertNull(writeStatus.getStat().getMaxEventTime(),
        "Max event time should be null when input is null");
  }

  @Test
  public void testEventTimeExtractionWithoutConfiguration() throws Exception {
    // Schema with DOUBLE field but no event_time configured
    DataType dataType = DataTypes.ROW(
        DataTypes.FIELD("uuid", DataTypes.VARCHAR(20)),
        DataTypes.FIELD("name", DataTypes.VARCHAR(20)),
        DataTypes.FIELD("age", DataTypes.INT()),
        DataTypes.FIELD("timestamp", DataTypes.DOUBLE()),
        DataTypes.FIELD("partition", DataTypes.VARCHAR(20))
    ).notNull();
    RowType baseRowType = (RowType) dataType.getLogicalType();

    HoodieWriteConfig config = HoodieWriteConfig.newBuilder()
        .withPath(basePath)
        .withEmbeddedTimelineServerEnabled(false)
        .withSchema(HoodieSchemaConverter.convertToSchema(baseRowType).getAvroSchema().toString())
        // No event time field configured
        .build();

    HoodieFlinkTable<?> table = HoodieFlinkTable.create(config, context, metaClient);

    HoodieRowDataCreateHandle handle = new HoodieRowDataCreateHandle(
        table, config, PARTITION_PATH, FILE_ID, INSTANT_TIME,
        TASK_PARTITION_ID, TASK_ID, TASK_EPOCH_ID,
        HoodieSchemaUtils.addMetadataFields(HoodieSchemaConverter.convertToSchema(baseRowType), false), false, false);

    // Create record with timestamp
    GenericRowData row = new GenericRowData(5);
    row.setField(0, StringData.fromString("id1"));
    row.setField(1, StringData.fromString("Alice"));
    row.setField(2, 25);
    row.setField(3, 1729512000.0);
    row.setField(4, StringData.fromString(PARTITION_PATH));

    // Write record
    handle.write("id1", PARTITION_PATH, row);

    // Get write status
    WriteStatus writeStatus = handle.close();
    assertNotNull(writeStatus);
    assertNotNull(writeStatus.getStat());

    // Verify event times are null when not configured
    assertNull(writeStatus.getStat().getMinEventTime(),
        "Min event time should be null when not configured");
    assertNull(writeStatus.getStat().getMaxEventTime(),
        "Max event time should be null when not configured");
  }
}
