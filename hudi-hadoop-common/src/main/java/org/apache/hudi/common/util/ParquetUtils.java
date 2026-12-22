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

package org.apache.hudi.common.util;

import org.apache.hudi.avro.HoodieAvroWriteSupport;
import org.apache.hudi.common.config.HoodieConfig;
import org.apache.hudi.common.config.HoodieStorageConfig;
import org.apache.hudi.common.fs.FSUtils;
import org.apache.hudi.common.model.HoodieFileFormat;
import org.apache.hudi.common.model.HoodieKey;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieRecord.HoodieRecordType;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaUtils;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.core.io.HoodieParquetConfigInjector;
import org.apache.hudi.core.io.ParquetZstdCompressionLevelInjector;
import org.apache.hudi.core.io.storage.HoodieFileWriter;
import org.apache.hudi.core.io.storage.HoodieFileWriterFactory;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.exception.MetadataNotFoundException;
import org.apache.hudi.io.util.FileIOUtils;
import org.apache.hudi.keygen.BaseKeyGenerator;
import org.apache.hudi.metadata.HoodieIndexVersion;
import org.apache.hudi.metadata.stats.HoodieColumnRangeMetadata;
import org.apache.hudi.metadata.stats.ValueMetadata;
import org.apache.hudi.metadata.stats.ValueType;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StorageConfiguration;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.StoragePathInfo;

import lombok.extern.slf4j.Slf4j;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.avro.AvroParquetReader;
import org.apache.parquet.avro.AvroReadSupport;
import org.apache.parquet.avro.AvroWriteSupport;
import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.crypto.DecryptionPropertiesFactory;
import org.apache.parquet.format.converter.ParquetMetadataConverter;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.DecimalMetadata;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.OriginalType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Types;

import javax.annotation.Nonnull;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.hudi.common.config.HoodieStorageConfig.PARQUET_BLOCK_SIZE;
import static org.apache.hudi.common.config.HoodieStorageConfig.PARQUET_MAX_FILE_SIZE;
import static org.apache.hudi.common.config.HoodieStorageConfig.PARQUET_PAGE_SIZE;
import static org.apache.hudi.hadoop.fs.HadoopFSUtils.convertToStoragePath;
import static org.apache.parquet.avro.HoodieAvroParquetSchemaConverter.getAvroSchemaConverter;
import static org.apache.parquet.format.converter.ParquetMetadataConverter.NO_FILTER;
import static org.apache.parquet.format.converter.ParquetMetadataConverter.SKIP_ROW_GROUPS;

/**
 * Utility functions involving with parquet.
 */
@Slf4j
public class ParquetUtils extends FileFormatUtils {

  private static final AtomicBoolean KNOWN_LENGTH_FAILURE_LOGGED = new AtomicBoolean(false);

  /**
   * Whether the write config asks for the legacy two-level Parquet list layout, through
   * {@link HoodieStorageConfig#PARQUET_WRITE_LEGACY_FORMAT_ENABLED} or {@link AvroWriteSupport#WRITE_OLD_LIST_STRUCTURE}.
   * Without either the standard three-level layout is written, which can hold a null array element.
   */
  public static boolean isLegacyListFormatConfigured(HoodieConfig config) {
    return Boolean.parseBoolean(config.getStringOrDefault(HoodieStorageConfig.PARQUET_WRITE_LEGACY_FORMAT_ENABLED, "false"))
        || Boolean.parseBoolean(config.getStringOrDefault(AvroWriteSupport.WRITE_OLD_LIST_STRUCTURE, "false"));
  }

  /**
   * Returns the configs of the given config that choose the Parquet list layout a writer of a Parquet log block
   * writes: the table format and the legacy list layout settings, see {@link #isLegacyListFormatConfigured}.
   */
  public static Map<String, String> getListLayoutConfigs(HoodieConfig config) {
    Map<String, String> configs = new HashMap<>();
    for (String key : Arrays.asList(HoodieTableConfig.TABLE_FORMAT.key(),
        HoodieStorageConfig.PARQUET_WRITE_LEGACY_FORMAT_ENABLED.key(), AvroWriteSupport.WRITE_OLD_LIST_STRUCTURE)) {
      if (config.contains(key)) {
        configs.put(key, config.getString(key));
      }
    }
    return configs;
  }

  /**
   * Applies built-in injectors followed by the user-defined injector to the configurations used by a Parquet writer.
   */
  public static Pair<StorageConfiguration, HoodieConfig> injectParquetWriterConfigs(
      StoragePath path, StorageConfiguration storageConf, HoodieConfig hoodieConfig) {
    Pair<StorageConfiguration, HoodieConfig> injectedConfigs =
        ParquetZstdCompressionLevelInjector.INSTANCE.injectConfig(path, storageConf, hoodieConfig);
    return HoodieParquetConfigInjector.applyConfigInjector(
        path, injectedConfigs.getLeft(), injectedConfigs.getRight());
  }

  /**
   * Read the rowKey list matching the given filter, from the given parquet file. If the filter is empty, then this will
   * return all the rowkeys and corresponding positions.
   *
   * @param storage  {@link HoodieStorage} instance.
   * @param filePath The parquet file path.
   * @param filter   record keys filter
   * @return Set Set of pairs of row key and position matching candidateRecordKeys
   */
  @Override
  public Set<Pair<String, Long>> filterRowKeys(HoodieStorage storage, StoragePath filePath, Set<String> filter) {
    return filterParquetRowKeys(storage, new Path(filePath.toUri()), Option.empty(), filter, HoodieSchemaUtils.getRecordKeySchema());
  }

  @Override
  public Set<Pair<String, Long>> filterRowKeys(HoodieStorage storage, StoragePathInfo fileInfo, Set<String> filter) {
    return filterParquetRowKeys(storage, new Path(fileInfo.getPath().toUri()), Option.of(fileInfo.getLength()), filter,
        HoodieSchemaUtils.getRecordKeySchema());
  }

  /**
   * Read the rowKey list matching the given filter, from the given parquet file. If the filter is empty, then this will
   * return all the rowkeys and corresponding positions. The rows of a file written by a system other than Hudi carry no
   * record key; every row is keyed by the file path relative to the table base path and the row position instead.
   *
   * @param storage  {@link HoodieStorage} instance.
   * @param filePath The parquet file path.
   * @param basePath The table base path.
   * @param filter   record keys filter
   * @return Set Set of pairs of row key and position matching candidateRecordKeys
   */
  @Override
  public Set<Pair<String, Long>> filterRowKeys(HoodieStorage storage, StoragePath filePath, StoragePath basePath, Set<String> filter) {
    Set<Pair<String, Long>> rowKeys = new HashSet<>();
    long rowPosition = 0;
    try (ClosableIterator<String> rowKeyIterator = getRowKeyIterator(storage, filePath, basePath)) {
      while (rowKeyIterator.hasNext()) {
        String rowKey = rowKeyIterator.next();
        if (filter.isEmpty() || filter.contains(rowKey)) {
          rowKeys.add(Pair.of(rowKey, rowPosition));
        }
        rowPosition++;
      }
    }
    return rowKeys;
  }

  /**
   * Streams the row keys of the given parquet file, which was written by a system other than Hudi and carries no
   * record key. Every row is keyed by the file path relative to the table base path and the row position, the same
   * key the secondary index generates for it. Only the row count is read from the file, no column.
   *
   * @param storage  {@link HoodieStorage} instance.
   * @param filePath The parquet file path.
   * @param basePath The table base path.
   * @return {@link ClosableIterator} of the row keys in row order
   */
  @Override
  public ClosableIterator<String> getRowKeyIterator(HoodieStorage storage, StoragePath filePath, StoragePath basePath) {
    String relativeFilePath = FSUtils.getRelativePartitionPath(basePath, filePath);
    Configuration conf = storage.getConf().unwrapCopyAs(Configuration.class);
    conf.addResource(storage.newInstance(filePath, storage.getConf()).getConf().unwrapAs(Configuration.class));
    // the record key schema projects no column of the file, so every row is read as an empty record
    AvroReadSupport.setAvroReadSchema(conf, HoodieSchemaUtils.getRecordKeySchema().toAvroSchema());
    AvroReadSupport.setRequestedProjection(conf, HoodieSchemaUtils.getRecordKeySchema().toAvroSchema());
    try {
      ParquetReaderIterator<GenericRecord> rowIterator = new ParquetReaderIterator<>(
          AvroParquetReader.<GenericRecord>builder(new Path(filePath.toUri())).withDataModel(GenericData.get()).withConf(conf).build());
      return new ClosableIterator<String>() {
        private long rowPosition = 0;

        @Override
        public boolean hasNext() {
          return rowIterator.hasNext();
        }

        @Override
        public String next() {
          rowIterator.next();
          return ExternalFilePathUtil.generateRecordKeyForRow(relativeFilePath, rowPosition++);
        }

        @Override
        public void close() {
          rowIterator.close();
        }
      };
    } catch (IOException e) {
      throw new HoodieIOException("Failed to read row keys from Parquet " + filePath, e);
    }
  }

  /**
   * Sets the Hadoop read options of a reader built with {@code ParquetReader.Builder(InputFile)} from the
   * file's {@link Configuration}, as {@code ParquetReader.Builder(Path)} followed by {@code withConf} does,
   * without creating a new {@link Configuration}. {@code withConf} rebuilds the read options from the
   * configuration and the builder's {@code path} field, which the {@code InputFile} constructor leaves null.
   * The decryption properties are the only option that takes the file path, so parquet would hand the
   * decryption factory a null path; they are resolved here with the file's path instead. On parquet 1.14+
   * the {@code InputFile} constructor alone builds plain {@code ParquetReadOptions}, which never consult the
   * {@code parquet.crypto.factory.class} decryption factory.
   */
  public static <T> ParquetReader.Builder<T> withHadoopReadOptions(ParquetReader.Builder<T> builder, HadoopInputFile file) {
    Configuration conf = file.getConfiguration();
    builder.withConf(conf);
    DecryptionPropertiesFactory decryptionFactory = DecryptionPropertiesFactory.loadFactory(conf);
    if (decryptionFactory != null) {
      builder.withDecryption(decryptionFactory.getFileDecryptionProperties(conf, file.getPath()));
    }
    return builder;
  }

  public static ParquetMetadata readMetadata(HoodieStorage storage, StoragePath parquetFilePath) {
    return readMetadata(storage, parquetFilePath, NO_FILTER);
  }

  public static ParquetMetadata readFileMetadataOnly(HoodieStorage storage, StoragePath parquetFilePath) {
    return readMetadata(storage, parquetFilePath, SKIP_ROW_GROUPS);
  }

  private static ParquetMetadata readMetadata(HoodieStorage storage, StoragePathInfo parquetFileInfo,
                                              ParquetMetadataConverter.MetadataFilter metadataFilter) {
    Path parquetFileHadoopPath = new Path(parquetFileInfo.getPath().toUri());
    try {
      Configuration conf = storage.newInstance(parquetFileInfo.getPath(), storage.getConf()).getConf().unwrapAs(Configuration.class);
      return ParquetFileReader.readFooter(toInputFile(parquetFileHadoopPath, parquetFileInfo.getLength(), conf), metadataFilter);
    } catch (IOException | RuntimeException e) {
      logKnownLengthReadFailure(parquetFileHadoopPath, parquetFileInfo.getLength(), e);
      return readMetadata(storage, parquetFileInfo.getPath(), metadataFilter);
    }
  }

  /**
   * Logs a failed open of a parquet file given its length, which the caller then opens by path: the size an older
   * writer recorded for a base file can be wrong. Only the first failure in the JVM is a warning.
   */
  private static void logKnownLengthReadFailure(Object filePath, long fileLength, Exception e) {
    if (KNOWN_LENGTH_FAILURE_LOGGED.compareAndSet(false, true)) {
      log.warn("Failed to open parquet file {} with the recorded length {}, opening it by path; later such failures "
          + "are logged at debug level", filePath, fileLength, e);
    } else {
      log.debug("Failed to open parquet file {} with the recorded length {}, opening it by path: {}", filePath,
          fileLength, e.toString());
    }
  }

  /**
   * Opens the file and reads its first record, given its length when known and by path when that open fails.
   *
   * @return the reader and its first record, null when the file has none
   */
  private static Pair<ParquetReader<GenericRecord>, GenericRecord> openAvroReader(Path filePath, Option<Long> fileLength,
                                                                                  Configuration conf) throws IOException {
    ParquetReader<GenericRecord> reader = buildAvroReader(filePath, fileLength, conf);
    try {
      return Pair.of(reader, reader.read());
    } catch (IOException | RuntimeException e) {
      FileIOUtils.closeQuietly(reader);
      if (!fileLength.isPresent()) {
        throw e;
      }
      logKnownLengthReadFailure(filePath, fileLength.get(), e);
      return openAvroReader(filePath, Option.empty(), conf);
    }
  }

  private static ParquetReader<GenericRecord> buildAvroReader(Path filePath, Option<Long> fileLength,
                                                              Configuration conf) throws IOException {
    if (fileLength.isPresent()) {
      HadoopInputFile inputFile = toInputFile(filePath, fileLength.get(), conf);
      return withHadoopReadOptions(AvroParquetReader.<GenericRecord>builder(inputFile).withDataModel(GenericData.get()), inputFile).build();
    }
    return AvroParquetReader.<GenericRecord>builder(filePath).withDataModel(GenericData.get()).withConf(conf).build();
  }

  /**
   * Builds the input file from the known file length, so opening it does not look up the file status.
   */
  private static HadoopInputFile toInputFile(Path filePath, long fileLength, Configuration conf) throws IOException {
    return HadoopInputFile.fromStatus(new FileStatus(fileLength, false, 0, 0, 0, filePath), conf);
  }

  private static ParquetMetadata readMetadata(HoodieStorage storage, StoragePath parquetFilePath, ParquetMetadataConverter.MetadataFilter metadataFilter) {
    Path parquetFileHadoopPath = new Path(parquetFilePath.toUri());
    ParquetMetadata footer;
    try {
      // TODO(vc): Should we use the parallel reading version here?
      footer = ParquetFileReader.readFooter(storage.newInstance(
          parquetFilePath, storage.getConf()).getConf().unwrapAs(Configuration.class), parquetFileHadoopPath, metadataFilter);
    } catch (IOException e) {
      throw new HoodieIOException("Failed to read footer for parquet " + parquetFileHadoopPath, e);
    }
    return footer;
  }

  /**
   * Read the rowKey list matching the given filter, from the given parquet file. If the filter is empty, then this will
   * return all the rowkeys.
   *
   * @param storage    {@link HoodieStorage} instance.
   * @param filePath   The parquet file path.
   * @param filter     record keys filter
   * @param readSchema schema of columns to be read
   * @return Set of pairs of row key and position matching candidateRecordKeys
   */
  private static Set<Pair<String, Long>> filterParquetRowKeys(HoodieStorage storage,
                                                              Path filePath,
                                                              Option<Long> fileLength,
                                                              Set<String> filter,
                                                              HoodieSchema readSchema) {
    Option<RecordKeysFilterFunction> filterFunction = Option.empty();
    if (filter != null && !filter.isEmpty()) {
      filterFunction = Option.of(new RecordKeysFilterFunction(filter));
    }
    Configuration conf = storage.getConf().unwrapCopyAs(Configuration.class);
    conf.addResource(storage.newInstance(convertToStoragePath(filePath), storage.getConf()).getConf().unwrapAs(Configuration.class));
    AvroReadSupport.setAvroReadSchema(conf, readSchema.toAvroSchema());
    AvroReadSupport.setRequestedProjection(conf, readSchema.toAvroSchema());
    Set<Pair<String, Long>> rowKeys = new HashSet<>();
    long rowPosition = 0;
    Pair<ParquetReader<GenericRecord>, GenericRecord> opened;
    try {
      opened = openAvroReader(filePath, fileLength, conf);
    } catch (IOException e) {
      throw new HoodieIOException("Failed to read row keys from Parquet " + filePath, e);
    }
    try (ParquetReader reader = opened.getLeft()) {
      Object obj = opened.getRight();
      while (obj != null) {
        if (obj instanceof GenericRecord) {
          Object recordKeyValue = ((GenericRecord) obj).get(HoodieRecord.RECORD_KEY_METADATA_FIELD);
          if (recordKeyValue == null) {
            throw new HoodieException("Record key is missing in row " + rowPosition + " of " + filePath);
          }
          String recordKey = recordKeyValue.toString();
          if (!filterFunction.isPresent() || filterFunction.get().apply(recordKey)) {
            rowKeys.add(Pair.of(recordKey, rowPosition));
          }
          obj = reader.read();
          rowPosition++;
        }
      }
    } catch (IOException e) {
      throw new HoodieIOException("Failed to read row keys from Parquet " + filePath, e);

    }
    // ignore
    return rowKeys;
  }

  /**
   * @param codecName codec name in String.
   * @return {@link CompressionCodecName} Enum.
   */
  public static CompressionCodecName getCompressionCodecName(String codecName) {
    return CompressionCodecName.fromConf(StringUtils.isNullOrEmpty(codecName) ? null : codecName);
  }

  /**
   * Returns a closable iterator for reading the given parquet file.
   *
   * @param storage         {@link HoodieStorage} instance.
   * @param filePath        The parquet file path
   * @param keyGeneratorOpt instance of KeyGenerator
   * @param partitionPath optional partition path for the file, if provided only the record key is read from the file
   * @return {@link ClosableIterator} of {@link HoodieKey}s for reading the parquet file
   */
  @Override
  public ClosableIterator<HoodieKey> getHoodieKeyIterator(HoodieStorage storage, StoragePath filePath, Option<BaseKeyGenerator> keyGeneratorOpt, Option<String> partitionPath) {
    return getHoodieKeyIterator(storage, filePath, Option.empty(), keyGeneratorOpt, partitionPath);
  }

  @Override
  public ClosableIterator<HoodieKey> getHoodieKeyIterator(HoodieStorage storage, StoragePathInfo fileInfo,
                                                          Option<BaseKeyGenerator> keyGeneratorOpt, Option<String> partitionPath) {
    ClosableIterator<HoodieKey> keys = null;
    try {
      keys = getHoodieKeyIterator(storage, fileInfo.getPath(), Option.of(fileInfo.getLength()), keyGeneratorOpt, partitionPath);
      // opens the file, which is where a wrong length fails
      keys.hasNext();
      return keys;
    } catch (RuntimeException e) {
      if (keys != null) {
        try {
          keys.close();
        } catch (RuntimeException closeFailure) {
          e.addSuppressed(closeFailure);
        }
      }
      logKnownLengthReadFailure(fileInfo.getPath(), fileInfo.getLength(), e);
      return getHoodieKeyIterator(storage, fileInfo.getPath(), Option.empty(), keyGeneratorOpt, partitionPath);
    }
  }

  private ClosableIterator<HoodieKey> getHoodieKeyIterator(HoodieStorage storage, StoragePath filePath, Option<Long> fileLength,
                                                           Option<BaseKeyGenerator> keyGeneratorOpt, Option<String> partitionPath) {
    try {
      Configuration conf = storage.getConf().unwrapCopyAs(Configuration.class);
      conf.addResource(storage.newInstance(filePath, storage.getConf()).getConf().unwrapAs(Configuration.class));
      HoodieSchema readSchema = getKeyIteratorSchema(storage, filePath, keyGeneratorOpt, partitionPath);
      AvroReadSupport.setAvroReadSchema(conf, readSchema.toAvroSchema());
      AvroReadSupport.setRequestedProjection(conf, readSchema.toAvroSchema());
      ParquetReader<GenericRecord> reader = buildAvroReader(new Path(filePath.toUri()), fileLength, conf);
      return HoodieKeyIterator.getInstance(new ParquetReaderIterator<>(reader), keyGeneratorOpt, partitionPath);
    } catch (IOException e) {
      throw new HoodieIOException("Failed to read from Parquet file " + filePath, e);
    }
  }

  /**
   * Fetch {@link HoodieKey}s with row positions from the given parquet file.
   *
   * @param storage         {@link HoodieStorage} instance.
   * @param filePath        The parquet file path.
   * @param keyGeneratorOpt instance of KeyGenerator.
   * @param partitionPath optional partition path for the file, if provided only the record key is read from the file
   * @return {@link List} of pairs of {@link HoodieKey} and row position fetched from the parquet file
   */
  /**
   * Get the schema of the given parquet file.
   */
  public MessageType readMessageType(HoodieStorage storage, StoragePath parquetFilePath) {
    return readFileMetadataOnly(storage, parquetFilePath).getFileMetaData().getSchema();
  }
  
  /**
   * Get the hash code of the schema from a parquet file.
   * This is useful for quickly comparing schemas without full comparison.
   */
  public static Integer readSchemaHash(HoodieStorage storage, StoragePath parquetFilePath) {
    try {
      ParquetUtils parquetUtils = new ParquetUtils();
      MessageType schema = parquetUtils.readMessageType(storage, parquetFilePath);
      return schema.hashCode();
    } catch (Exception e) {
      log.warn("Failed to read schema hash from file: {}", parquetFilePath, e);
      return 0;
    }
  }

  @Override
  public Map<String, String> readFooter(HoodieStorage storage, boolean required,
                                        StoragePath filePath, String... footerNames) {
    return getFooterValues(readFileMetadataOnly(storage, filePath), required, filePath, footerNames);
  }

  @Override
  public Map<String, String> readFooter(HoodieStorage storage, boolean required,
                                        StoragePathInfo fileInfo, String... footerNames) {
    return getFooterValues(readMetadata(storage, fileInfo, SKIP_ROW_GROUPS), required, fileInfo.getPath(), footerNames);
  }

  private static Map<String, String> getFooterValues(ParquetMetadata footer, boolean required,
                                                     StoragePath filePath, String... footerNames) {
    Map<String, String> footerVals = new HashMap<>();
    Map<String, String> metadata = footer.getFileMetaData().getKeyValueMetaData();
    for (String footerName : footerNames) {
      if (metadata.containsKey(footerName)) {
        footerVals.put(footerName, metadata.get(footerName));
      } else if (required) {
        throw new MetadataNotFoundException(
            "Could not find index in Parquet footer. Looked for key " + footerName + " in " + filePath);
      }
    }
    return footerVals;
  }

  @Override
  public HoodieSchema readSchema(HoodieStorage storage, StoragePath filePath) {
    MessageType parquetSchema = readMessageType(storage, filePath);
    return getAvroSchemaConverter(storage.getConf().unwrapAs(Configuration.class)).convert(parquetSchema);
  }

  @Override
  public List<HoodieColumnRangeMetadata<Comparable>> readColumnStatsFromMetadata(HoodieStorage storage,
                                                                                 StoragePath filePath,
                                                                                 List<String> columnList,
                                                                                 HoodieIndexVersion indexVersion) {
    ParquetMetadata metadata = readMetadata(storage, filePath);
    return readColumnStatsFromMetadata(metadata, filePath.getName(), Option.of(columnList), indexVersion);
  }

  @Override
  public Pair<List<HoodieColumnRangeMetadata<Comparable>>, Set<String>> readColumnStatsAndCodecs(HoodieStorage storage,
                                                                                                StoragePath filePath,
                                                                                                String column,
                                                                                                HoodieIndexVersion indexVersion) {
    ParquetMetadata metadata = readMetadata(storage, filePath);
    Set<String> codecs = metadata.getBlocks().stream()
        .flatMap(blockMetaData -> blockMetaData.getColumns().stream())
        .filter(columnChunkMetaData -> column.equals(columnChunkMetaData.getPath().toDotString()))
        .map(columnChunkMetaData -> columnChunkMetaData.getCodec().name())
        .collect(Collectors.toSet());
    return Pair.of(readColumnStatsFromMetadata(metadata, filePath.getName(), Option.of(Collections.singletonList(column)), indexVersion), codecs);
  }

  public List<HoodieColumnRangeMetadata<Comparable>> readColumnStatsFromMetadata(ParquetMetadata metadata, String filePath, Option<List<String>> columnList, HoodieIndexVersion indexVersion) {
    // Create a set of columns to match, including both canonical (.list.element) and Parquet (.array) formats
    // This handles files written by both Spark (uses .array) and Avro (uses .list.element) writers
    Set<String> columnsToMatch = columnList.map(cols -> {
      Set<String> set = new HashSet<>(cols);
      cols.forEach(col -> set.add(convertListElementToArray(col)));
      return set;
    }).orElse(null);

    // Collect stats from all individual Parquet blocks
    Stream<HoodieColumnRangeMetadata<Comparable>> hoodieColumnRangeMetadataStream =
        metadata.getBlocks().stream().sequential().flatMap(blockMetaData ->
            blockMetaData.getColumns().stream()
                .filter(f -> columnsToMatch == null || columnsToMatch.contains(f.getPath().toDotString()))
                // NOTE: Index version 2 has no value type for INT96, so such a column is left out, like a column
                //       without statistics, instead of failing the read and losing the statistics of every column
                .filter(f -> indexVersion.lowerThan(HoodieIndexVersion.V2)
                    || f.getPrimitiveType().getPrimitiveTypeName() != PrimitiveType.PrimitiveTypeName.INT96)
                .map(columnChunkMetaData -> {
                  Statistics stats = columnChunkMetaData.getStatistics();
                  ValueMetadata valueMetadata = ValueMetadata.getValueMetadata(columnChunkMetaData.getPrimitiveType(), indexVersion);
                  // Normalize column name to canonical .list.element format for consistent MDT storage
                  String canonicalColumnName = convertArrayToListElement(columnChunkMetaData.getPath().toDotString());
                  // NOTE: Parquet reads back no min / max for a FLOAT / DOUBLE chunk holding NaN (the in-memory
                  //       footer of a writer, as passed for log blocks, still holds a NaN max, which keeps every
                  //       filter), and writes no statistics at all, null count included, for a chunk whose min and
                  //       max reach 4 KB together. Only a chunk of nulls is bounded without min / max: the values
                  //       of any other such chunk are unknown.
                  if (!stats.isNumNullsSet() || (!stats.hasNonNullValue() && stats.getNumNulls() < columnChunkMetaData.getValueCount())) {
                    return (HoodieColumnRangeMetadata<Comparable>) HoodieColumnRangeMetadata.<Comparable>createWithoutStats(
                        filePath,
                        canonicalColumnName,
                        columnChunkMetaData.getValueCount(),
                        columnChunkMetaData.getTotalSize(),
                        columnChunkMetaData.getTotalUncompressedSize(),
                        valueMetadata);
                  }
                  return (HoodieColumnRangeMetadata<Comparable>) HoodieColumnRangeMetadata.<Comparable>create(
                      filePath,
                      canonicalColumnName,
                      stats.hasNonNullValue()
                          ? convertToNativeJavaType(columnChunkMetaData.getPrimitiveType(), stats.genericGetMin(), valueMetadata)
                          : null,
                      stats.hasNonNullValue()
                          ? convertToNativeJavaType(columnChunkMetaData.getPrimitiveType(), stats.genericGetMax(), valueMetadata)
                          : null,
                      stats.getNumNulls(),
                      columnChunkMetaData.getValueCount(),
                      columnChunkMetaData.getTotalSize(),
                      columnChunkMetaData.getTotalUncompressedSize(),
                      valueMetadata);
                })
        );

    return mergeColumnStats(hoodieColumnRangeMetadataStream);
  }

  public List<HoodieColumnRangeMetadata<Comparable>> mergeColumnStats(Stream<HoodieColumnRangeMetadata<Comparable>> columnStats) {
    Map<String, List<HoodieColumnRangeMetadata<Comparable>>> columnToStatsListMap =
        columnStats.collect(Collectors.groupingBy(HoodieColumnRangeMetadata::getColumnName));

    // Combine those into file-level statistics
    // NOTE: Inlining this var makes javac (1.8) upset (due to its inability to infer
    // expression type correctly)
    Stream<HoodieColumnRangeMetadata<Comparable>> stream = columnToStatsListMap.values()
        .stream()
        .map(this::getColumnRangeInFile);

    return stream.collect(Collectors.toList());
  }

  @Override
  public HoodieFileFormat getFormat() {
    return HoodieFileFormat.PARQUET;
  }

  /**
   * NOTE: This literally reads the entire file contents, thus should be used with caution.
   */
  @Override
  public List<GenericRecord> readAvroRecords(HoodieStorage storage, StoragePath filePath) {
    // A schema-less read takes the schema from the file.
    return readAvroRecords(readConf(storage), filePath);
  }

  @Override
  public List<GenericRecord> readAvroRecords(HoodieStorage storage, StoragePath filePath, HoodieSchema schema) {
    Configuration conf = readConf(storage);
    AvroReadSupport.setAvroReadSchema(conf, schema.toAvroSchema());
    return readAvroRecords(conf, filePath);
  }

  /**
   * A private copy of the storage configuration, so a read never changes the caller's configuration,
   * without any read schema or projection a previous caller left on it, so neither leaks into this read.
   */
  private static Configuration readConf(HoodieStorage storage) {
    Configuration conf = storage.getConf().unwrapCopyAs(Configuration.class);
    conf.unset("parquet.avro.read.schema");
    conf.unset(AvroReadSupport.AVRO_REQUESTED_PROJECTION);
    return conf;
  }

  private static List<GenericRecord> readAvroRecords(Configuration conf, StoragePath filePath) {
    List<GenericRecord> records = new ArrayList<>();
    try (ParquetReader reader = AvroParquetReader.builder(new Path(filePath.toUri()))
        .withDataModel(GenericData.get())
        .withConf(conf).build()) {
      Object obj = reader.read();
      while (obj != null) {
        if (obj instanceof GenericRecord) {
          records.add(((GenericRecord) obj));
        }
        obj = reader.read();
      }
    } catch (IOException e) {
      throw new HoodieIOException("Failed to read avro records from Parquet " + filePath, e);

    }
    return records;
  }

  /**
   * Returns the number of records in the parquet file.
   *
   * @param storage  {@link HoodieStorage} instance.
   * @param filePath path of the file
   */
  @Override
  public long getRowCount(HoodieStorage storage, StoragePath filePath) {
    ParquetMetadata footer;
    long rowCount = 0;
    footer = readMetadata(storage, filePath);
    for (BlockMetaData b : footer.getBlocks()) {
      rowCount += b.getRowCount();
    }
    return rowCount;
  }

  @Override
  public void writeMetaFile(HoodieStorage storage,
                            StoragePath filePath,
                            Properties props) throws IOException {
    // Since we are only interested in saving metadata to the footer, the schema, blocksizes and other
    // parameters are not important.
    HoodieSchema schema = HoodieSchemaUtils.getRecordKeySchema();
    MessageType type = Types.buildMessage().optional(PrimitiveType.PrimitiveTypeName.INT64).named("dummyint").named("dummy");
    HoodieAvroWriteSupport writeSupport = new HoodieAvroWriteSupport(type, schema, Option.empty(), new Properties());
    try (ParquetWriter writer = new ParquetWriter(new Path(filePath.toUri()), writeSupport, CompressionCodecName.UNCOMPRESSED, 1024, 1024)) {
      for (String key : props.stringPropertyNames()) {
        writeSupport.addFooterMetadata(key, props.getProperty(key));
      }
    }
  }

  @Override
  public ByteArrayOutputStream serializeRecordsToLogBlock(HoodieStorage storage,
                                                          List<HoodieRecord> records,
                                                          HoodieSchema writerSchema,
                                                          HoodieSchema readerSchema,
                                                          String keyFieldName,
                                                          Map<String, String> paramsMap) throws IOException {
    if (records.size() == 0) {
      return new ByteArrayOutputStream(0);
    }

    ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
    HoodieConfig config = new HoodieConfig();
    paramsMap.entrySet().stream().forEach(entry -> config.setValue(entry.getKey(), entry.getValue()));
    config.setValue(PARQUET_BLOCK_SIZE.key(), String.valueOf(ParquetWriter.DEFAULT_BLOCK_SIZE));
    config.setValue(PARQUET_PAGE_SIZE.key(), String.valueOf(ParquetWriter.DEFAULT_PAGE_SIZE));
    config.setValue(PARQUET_MAX_FILE_SIZE.key(), String.valueOf(1024 * 1024 * 1024));
    config.setValue("hoodie.avro.schema", writerSchema.toString());
    HoodieRecord.HoodieRecordType recordType = records.iterator().next().getRecordType();
    try (HoodieFileWriter parquetWriter = HoodieFileWriterFactory.getFileWriter(
        HoodieFileFormat.PARQUET, outputStream, storage, config, writerSchema, recordType)) {
      for (HoodieRecord<?> record : records) {
        String recordKey = record.getRecordKey(readerSchema, keyFieldName);
        parquetWriter.write(recordKey, record, writerSchema);
      }
      outputStream.flush();
    }
    return outputStream;
  }

  @Override
  public Pair<ByteArrayOutputStream, Object> serializeRecordsToLogBlock(HoodieStorage storage,
                                                                        Iterator<HoodieRecord> recordItr,
                                                                        HoodieRecordType recordType,
                                                                        HoodieSchema writerSchema,
                                                                        HoodieSchema readerSchema,
                                                                        String keyFieldName,
                                                                        Map<String, String> paramsMap) throws IOException {
    ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
    HoodieConfig config = new HoodieConfig();
    paramsMap.entrySet().stream().forEach(entry -> config.setValue(entry.getKey(), entry.getValue()));
    config.setValue(PARQUET_BLOCK_SIZE.key(), String.valueOf(ParquetWriter.DEFAULT_BLOCK_SIZE));
    config.setValue(PARQUET_PAGE_SIZE.key(), String.valueOf(ParquetWriter.DEFAULT_PAGE_SIZE));
    config.setValue(PARQUET_MAX_FILE_SIZE.key(), String.valueOf(1024 * 1024 * 1024));

    HoodieFileWriter parquetWriter = HoodieFileWriterFactory.getFileWriter(
        HoodieFileFormat.PARQUET, outputStream, storage, config, writerSchema, recordType);
    try (HoodieFileWriter writerToClose = parquetWriter) {
      while (recordItr.hasNext()) {
        HoodieRecord record = recordItr.next();
        String recordKey = record.getRecordKey(readerSchema, keyFieldName);
        parquetWriter.write(recordKey, record, writerSchema);
      }
      outputStream.flush();
    }
    return Pair.of(outputStream, parquetWriter.getFileFormatMetadata());
  }

  static class RecordKeysFilterFunction implements Function<String, Boolean> {

    private final Set<String> candidateKeys;

    RecordKeysFilterFunction(Set<String> candidateKeys) {
      this.candidateKeys = candidateKeys;
    }

    @Override
    public Boolean apply(String recordKey) {
      return candidateKeys.contains(recordKey);
    }
  }

  private <T extends Comparable<T>> HoodieColumnRangeMetadata<T> getColumnRangeInFile(
      @Nonnull List<HoodieColumnRangeMetadata<T>> blockRanges
  ) {
    if (blockRanges.size() == 1) {
      // only one block in parquet file. we can just return that range.
      return blockRanges.get(0);
    }

    // there are multiple blocks. Compute min(block_mins) and max(block_maxs)
    return blockRanges.stream()
        .sequential()
        .reduce(HoodieColumnRangeMetadata::merge).get();
  }

  private static Comparable<?> convertToNativeJavaType(PrimitiveType primitiveType, Comparable<?> val, ValueMetadata valueMetadata) {
    if (val == null) {
      return null;
    }

    if (valueMetadata.getValueType() != ValueType.V1) {
      return valueMetadata.standardizeJavaTypeAndPromote(val);
    }

    if (primitiveType.getOriginalType() == OriginalType.DECIMAL) {
      return extractDecimal(val, primitiveType.getDecimalMetadata());
    } else if (primitiveType.getOriginalType() == OriginalType.DATE) {
      // NOTE: This is a workaround to address race-condition in using
      //       {@code SimpleDataFormat} concurrently (w/in {@code DateStringifier})
      // TODO cleanup after Parquet upgrade to 1.12
      synchronized (primitiveType.stringifier()) {
        // Date logical type is implemented as a signed INT32
        // REF: https://github.com/apache/parquet-format/blob/master/LogicalTypes.md
        return java.sql.Date.valueOf(
            primitiveType.stringifier().stringify((Integer) val)
        );
      }
    } else if (primitiveType.getOriginalType() == OriginalType.UTF8) {
      // NOTE: UTF8 type designates a byte array that should be interpreted as a
      // UTF-8 encoded character string
      // REF: https://github.com/apache/parquet-format/blob/master/LogicalTypes.md
      return ((Binary) val).toStringUsingUTF8();
    } else if (primitiveType.getPrimitiveTypeName() == PrimitiveType.PrimitiveTypeName.BINARY) {
      // NOTE: `getBytes` access makes a copy of the underlying byte buffer
      return ((Binary) val).toByteBuffer();
    }

    return val;
  }

  @Nonnull
  private static BigDecimal extractDecimal(Object val, DecimalMetadata decimalMetadata) {
    // In Parquet, Decimal could be represented as either of
    //    1. INT32 (for 1 <= precision <= 9)
    //    2. INT64 (for 1 <= precision <= 18)
    //    3. FIXED_LEN_BYTE_ARRAY (precision is limited by the array size. Length n can store <= floor(log_10(2^(8*n - 1) - 1)) base-10 digits)
    //    4. BINARY (precision is not limited)
    // REF: https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#DECIMAL
    int scale = decimalMetadata.getScale();
    if (val == null) {
      return null;
    } else if (val instanceof Integer) {
      return BigDecimal.valueOf((Integer) val, scale);
    } else if (val instanceof Long) {
      return BigDecimal.valueOf((Long) val, scale);
    } else if (val instanceof Binary) {
      // NOTE: Unscaled number is stored in BE format (most significant byte is 0th)
      return new BigDecimal(new BigInteger(((Binary) val).getBytesUnsafe()), scale);
    } else {
      throw new UnsupportedOperationException(String.format("Unsupported value type (%s)", val.getClass().getName()));
    }
  }

  /**
   * Converts Parquet array format (.array) to canonical format (.list.element).
   * Parquet files written by Spark use ".array" while Avro uses ".list.element".
   * We normalize to ".list.element" as the canonical format for MDT storage.
   *
   * @param columnName the column name from Parquet metadata
   * @return the column name with .array converted to .list.element
   */
  private static String convertArrayToListElement(String columnName) {
    return columnName
        .replace(HoodieSchema.PARQUET_ARRAY_SPARK + ".", HoodieSchema.PARQUET_ARRAY_AVRO + ".")
        .replace(HoodieSchema.PARQUET_ARRAY_SPARK, HoodieSchema.PARQUET_ARRAY_AVRO);
  }

  /**
   * Converts canonical format (.list.element) to Parquet array format (.array).
   * Used to match user-specified columns against Parquet files that use ".array" format.
   *
   * @param columnName the column name in canonical format
   * @return the column name with .list.element converted to .array
   */
  private static String convertListElementToArray(String columnName) {
    return columnName
        .replace(HoodieSchema.PARQUET_ARRAY_AVRO + ".", HoodieSchema.PARQUET_ARRAY_SPARK + ".")
        .replace(HoodieSchema.PARQUET_ARRAY_AVRO, HoodieSchema.PARQUET_ARRAY_SPARK);
  }
}
