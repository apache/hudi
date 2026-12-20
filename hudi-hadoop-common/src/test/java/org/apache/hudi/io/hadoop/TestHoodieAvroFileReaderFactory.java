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

package org.apache.hudi.io.hadoop;

import org.apache.hudi.avro.model.HoodieLSMTimelineInstant;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.config.HoodieStorageConfig;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.engine.LocalTaskContextSupplier;
import org.apache.hudi.common.model.HoodieFileFormat;
import org.apache.hudi.common.model.HoodieRecord.HoodieRecordType;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.testutils.FooterKeyDecryptionFactory;
import org.apache.hudi.common.testutils.HoodieTestUtils;
import org.apache.hudi.common.util.ArchivedInstantReadSchemas;
import org.apache.hudi.common.util.HoodieStorageUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.core.io.storage.HoodieAvroFileReader;
import org.apache.hudi.core.io.storage.HoodieAvroFileWriter;
import org.apache.hudi.core.io.storage.HoodieFileReader;
import org.apache.hudi.core.io.storage.HoodieFileReaderFactory;
import org.apache.hudi.core.io.storage.HoodieFileWriterFactory;
import org.apache.hudi.core.io.storage.HoodieIOFactory;
import org.apache.hudi.core.io.storage.HoodieNativeAvroHFileReader;
import org.apache.hudi.hadoop.fs.RecordingLocalFileSystem;
import org.apache.hudi.hadoop.fs.RecordingLocalFileSystem.Call;
import org.apache.hudi.io.storage.hadoop.HoodieAvroOrcReader;
import org.apache.hudi.io.storage.hadoop.HoodieAvroParquetReader;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StorageConfiguration;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.StoragePathInfo;

import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.IndexedRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.apache.hudi.common.util.ConfigUtils.DEFAULT_HUDI_CONFIG_FOR_READER;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests for {@link HoodieFileReaderFactory}.
 */
public class TestHoodieAvroFileReaderFactory {
  @TempDir
  public java.nio.file.Path tempDir;

  private static final StoragePath HFILE_PATH = new StoragePath("/partition/path/f1_1-0-1_000.hfile");

  @Test
  public void testGetFileReader() throws IOException {
    // parquet file format.
    final HoodieStorage storage = HoodieTestUtils.getDefaultStorage();
    final StoragePath parquetPath = new StoragePath("/partition/path/f1_1-0-1_000.parquet");
    HoodieFileReader parquetReader = HoodieIOFactory.getIOFactory(storage).getReaderFactory(HoodieRecordType.AVRO)
        .getFileReader(DEFAULT_HUDI_CONFIG_FOR_READER, parquetPath);
    assertTrue(parquetReader instanceof HoodieAvroParquetReader);

    // log file format.
    final StoragePath logPath = new StoragePath(
        "/partition/path/f.b51192a8-574b-4a85-b246-bcfec03ac8bf_100.log.2_1-0-1");
    final Throwable thrown = assertThrows(UnsupportedOperationException.class, () -> {
      HoodieFileReader logWriter = HoodieIOFactory.getIOFactory(storage).getReaderFactory(HoodieRecordType.AVRO)
          .getFileReader(DEFAULT_HUDI_CONFIG_FOR_READER, logPath);
    }, "should fail since log storage reader is not supported yet.");
    assertTrue(thrown.getMessage().contains("format not supported yet."));

    // Orc file format.
    final StoragePath orcPath = new StoragePath("/partition/path/f1_1-0-1_000.orc");
    HoodieFileReader orcReader = HoodieIOFactory.getIOFactory(storage)
        .getReaderFactory(HoodieRecordType.AVRO)
        .getFileReader(DEFAULT_HUDI_CONFIG_FOR_READER, orcPath);
    assertTrue(orcReader instanceof HoodieAvroOrcReader);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testHFileReaderPassesBloomFilterConfig(boolean bloomFilterEnabled)
      throws IOException, ReflectiveOperationException {
    HoodieStorage storage = HoodieTestUtils.getDefaultStorage();
    HoodieFileReaderFactory readerFactory = HoodieIOFactory.getIOFactory(storage)
        .getReaderFactory(HoodieRecordType.AVRO);
    HoodieMetadataConfig metadataConfig = HoodieMetadataConfig.newBuilder()
        .withProperties(DEFAULT_HUDI_CONFIG_FOR_READER.getProps())
        .withProperties(bloomFilterProps(bloomFilterEnabled))
        .build();

    assertBloomFilterConfig(readerFactory.getFileReader(metadataConfig, HFILE_PATH),
        bloomFilterEnabled);
    assertBloomFilterConfig(readerFactory.getFileReader(metadataConfig,
        new StoragePathInfo(HFILE_PATH, 100, false, (short) 0, 0, 0), HoodieFileFormat.HFILE,
        Option.<HoodieSchema>empty()), bloomFilterEnabled);
    assertBloomFilterConfig(readerFactory.getContentReader(metadataConfig, HFILE_PATH, HoodieFileFormat.HFILE,
        storage, new byte[0], Option.<HoodieSchema>empty()),
        bloomFilterEnabled);
  }

  @Test
  public void testHFileReaderDoesNotUseBloomFilterByDefault()
      throws IOException, ReflectiveOperationException {
    HoodieStorage storage = HoodieTestUtils.getDefaultStorage();
    HoodieFileReaderFactory readerFactory = HoodieIOFactory.getIOFactory(storage)
        .getReaderFactory(HoodieRecordType.AVRO);

    assertBloomFilterConfig(readerFactory.getFileReader(DEFAULT_HUDI_CONFIG_FOR_READER, HFILE_PATH), false);
    assertBloomFilterConfig(readerFactory.getFileReader(DEFAULT_HUDI_CONFIG_FOR_READER,
        new StoragePathInfo(HFILE_PATH, 100, false, (short) 0, 0, 0), HoodieFileFormat.HFILE,
        Option.<HoodieSchema>empty()), false);
    assertBloomFilterConfig(readerFactory.getContentReader(DEFAULT_HUDI_CONFIG_FOR_READER, HFILE_PATH,
        HoodieFileFormat.HFILE, storage, new byte[0], Option.<HoodieSchema>empty()),
        false);
  }

  /**
   * A parquet reader built from the file's {@link StoragePathInfo} opens the file without a status lookup, and reads
   * no footer when the caller passes the writer schema. A generated class schema carries {@code avro.java.string} on
   * its strings, which the footer drops, so the known schema must still match the one read from the footer.
   */
  @Test
  void testParquetReaderFromPathInfo() throws IOException {
    StorageConfiguration<Configuration> storageConf = HoodieTestUtils.getDefaultStorageConf();
    RecordingLocalFileSystem.register(storageConf.unwrap());
    String fileName = "001_002_0.parquet";
    StoragePath parquetPath = new StoragePath(tempDir.resolve(fileName).toUri().toString());
    HoodieStorage storage = HoodieStorageUtils.getStorage(parquetPath, storageConf);
    HoodieSchema writerSchema = HoodieSchema.fromAvroSchema(HoodieLSMTimelineInstant.getClassSchema());
    List<String> instantTimes = IntStream.range(0, 10).mapToObj(i -> String.format("%03d", i)).collect(Collectors.toList());
    try (HoodieAvroFileWriter writer = (HoodieAvroFileWriter) HoodieFileWriterFactory.getFileWriter("001", parquetPath,
        storage, HoodieStorageConfig.newBuilder().parquetCompressionCodec("gzip").build(), writerSchema, new LocalTaskContextSupplier(), HoodieRecordType.AVRO)) {
      for (String instantTime : instantTimes) {
        writer.writeAvro(instantTime, HoodieLSMTimelineInstant.newBuilder().setInstantTime(instantTime)
            .setCompletionTime(instantTime).setAction("commit").setMetadata(ByteBuffer.wrap(new byte[16])).build());
      }
    }
    StoragePathInfo pathInfo = storage.getPathInfo(parquetPath);
    HoodieFileReaderFactory readerFactory = HoodieIOFactory.getIOFactory(storage).getReaderFactory(HoodieRecordType.AVRO);
    HoodieSchema requestedSchema = HoodieSchema.fromAvroSchema(ArchivedInstantReadSchemas.TIMELINE_LSM_READ_SCHEMA_WITH_TIME);

    RecordingLocalFileSystem.reset();
    HoodieFileReader footerSchemaReader = readerFactory.getFileReader(
        DEFAULT_HUDI_CONFIG_FOR_READER, pathInfo, HoodieFileFormat.PARQUET, Option.empty());
    assertEquals(instantTimes, readInstantTimes(footerSchemaReader, requestedSchema));
    assertCalls(fileName, 0, 2);

    RecordingLocalFileSystem.reset();
    HoodieFileReader knownSchemaReader = readerFactory.getFileReader(
        DEFAULT_HUDI_CONFIG_FOR_READER, pathInfo, HoodieFileFormat.PARQUET, Option.of(writerSchema));
    assertEquals(footerSchemaReader.getSchema(), knownSchemaReader.getSchema());
    assertEquals(instantTimes, readInstantTimes(knownSchemaReader, requestedSchema));
    assertCalls(fileName, 0, 1);

    // A status without a usable length falls back to opening the file by path.
    RecordingLocalFileSystem.reset();
    assertEquals(instantTimes, readInstantTimes(readerFactory.getFileReader(DEFAULT_HUDI_CONFIG_FOR_READER,
        new StoragePathInfo(parquetPath, -1, false, (short) 0, 0, 0), HoodieFileFormat.PARQUET, Option.empty()), requestedSchema));
    assertCalls(fileName, 2, 2);
  }

  private static void assertCalls(String fileName, long expectedGetFileStatus, long expectedOpen) {
    Predicate<Call> onFile = Call.pathEndsWith(fileName);
    String calls = RecordingLocalFileSystem.describe(onFile);
    assertEquals(expectedOpen, RecordingLocalFileSystem.count(onFile.and(Call.operation("open"))), calls);
    assertEquals(expectedGetFileStatus, RecordingLocalFileSystem.count(onFile.and(Call.operation("getFileStatus", "exists"))), calls);
  }

  private static List<String> readInstantTimes(HoodieFileReader reader, HoodieSchema requestedSchema) throws IOException {
    List<String> values = new ArrayList<>();
    try (HoodieAvroFileReader avroReader = assertInstanceOf(HoodieAvroParquetReader.class, reader);
         ClosableIterator<IndexedRecord> iterator = avroReader.getIndexedRecordIterator(avroReader.getSchema(), requestedSchema)) {
      iterator.forEachRemaining(record -> {
        assertEquals(requestedSchema.toAvroSchema(), record.getSchema());
        values.add(((GenericRecord) record).get("instantTime").toString());
      });
    }
    return values;
  }

  /**
   * An encrypted parquet file read through its {@link StoragePathInfo} resolves the decryption properties with the
   * file path, as a read by path does.
   */
  @Test
  void testEncryptedParquetReaderFromPathInfoResolvesDecryptionWithFilePath() throws IOException {
    StorageConfiguration<Configuration> storageConf = HoodieTestUtils.getDefaultStorageConf();
    storageConf.set(FooterKeyDecryptionFactory.CRYPTO_FACTORY_CLASS, FooterKeyDecryptionFactory.class.getName());
    StoragePath parquetPath = new StoragePath(tempDir.resolve("encrypted.parquet").toUri().toString());
    HoodieStorage storage = HoodieStorageUtils.getStorage(parquetPath, storageConf);
    FooterKeyDecryptionFactory.writeEncryptedFile(storageConf.unwrap(), new Path(parquetPath.toUri()), 10);
    StoragePathInfo pathInfo = storage.getPathInfo(parquetPath);
    FooterKeyDecryptionFactory.drainRequestedPaths();

    HoodieFileReader reader = HoodieIOFactory.getIOFactory(storage).getReaderFactory(HoodieRecordType.AVRO)
        .getFileReader(DEFAULT_HUDI_CONFIG_FOR_READER, pathInfo, HoodieFileFormat.PARQUET, Option.empty());
    assertEquals(IntStream.range(0, 10).mapToObj(i -> "key" + i).collect(Collectors.toList()),
        readKeys(reader, HoodieSchema.fromAvroSchema(FooterKeyDecryptionFactory.SCHEMA)));
    List<Path> requestedPaths = FooterKeyDecryptionFactory.drainRequestedPaths();
    assertFalse(requestedPaths.isEmpty());
    requestedPaths.forEach(requested -> assertEquals("encrypted.parquet", requested == null ? null : requested.getName()));
  }

  private static List<String> readKeys(HoodieFileReader reader, HoodieSchema schema) throws IOException {
    List<String> keys = new ArrayList<>();
    try (HoodieAvroFileReader avroReader = assertInstanceOf(HoodieAvroParquetReader.class, reader);
         ClosableIterator<IndexedRecord> iterator = avroReader.getIndexedRecordIterator(schema, schema)) {
      iterator.forEachRemaining(record -> keys.add(((GenericRecord) record).get("_row_key").toString()));
    }
    return keys;
  }

  private static TypedProperties bloomFilterProps(boolean enableBloomFilter) {
    TypedProperties properties = new TypedProperties();
    properties.setProperty(HoodieMetadataConfig.BLOOM_FILTER_ENABLE.key(), Boolean.toString(enableBloomFilter));
    return properties;
  }

  private static void assertBloomFilterConfig(HoodieFileReader reader, boolean expectedBloomFilterEnabled)
      throws ReflectiveOperationException {
    HoodieNativeAvroHFileReader hfileReader = assertInstanceOf(HoodieNativeAvroHFileReader.class, reader);
    Field useBloomFilterField = HoodieNativeAvroHFileReader.class.getDeclaredField("useBloomFilter");
    useBloomFilterField.setAccessible(true);
    assertEquals(expectedBloomFilterEnabled, useBloomFilterField.getBoolean(hfileReader));
  }
}
