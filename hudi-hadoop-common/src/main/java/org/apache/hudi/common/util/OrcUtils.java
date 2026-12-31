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

import org.apache.hudi.common.model.HoodieFileFormat;
import org.apache.hudi.common.model.HoodieKey;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieRecord.HoodieRecordType;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaField;
import org.apache.hudi.common.schema.HoodieSchemaUtils;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.common.util.collection.CloseableMappingIterator;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.exception.MetadataNotFoundException;
import org.apache.hudi.hadoop.fs.HadoopFSUtils;
import org.apache.hudi.io.hadoop.OrcReaderIterator;
import org.apache.hudi.keygen.BaseKeyGenerator;
import org.apache.hudi.metadata.HoodieIndexVersion;
import org.apache.hudi.metadata.stats.HoodieColumnRangeMetadata;
import org.apache.hudi.metadata.stats.ValueMetadata;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StoragePath;

import org.apache.avro.generic.GenericRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.hive.ql.exec.vector.BytesColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.VectorizedRowBatch;
import org.apache.orc.BooleanColumnStatistics;
import org.apache.orc.ColumnStatistics;
import org.apache.orc.DateColumnStatistics;
import org.apache.orc.DecimalColumnStatistics;
import org.apache.orc.DoubleColumnStatistics;
import org.apache.orc.IntegerColumnStatistics;
import org.apache.orc.OrcFile;
import org.apache.orc.Reader;
import org.apache.orc.Reader.Options;
import org.apache.orc.RecordReader;
import org.apache.orc.StringColumnStatistics;
import org.apache.orc.TimestampColumnStatistics;
import org.apache.orc.TypeDescription;
import org.apache.orc.Writer;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

import static org.apache.hudi.common.util.BinaryUtil.toBytes;
import static org.apache.hudi.common.util.StringUtils.fromUTF8Bytes;
import static org.apache.hudi.common.util.StringUtils.getUTF8Bytes;
import static org.apache.hudi.hadoop.fs.HadoopFSUtils.convertToHadoopPath;

/**
 * Utility functions for ORC files.
 */
public class OrcUtils extends FileFormatUtils {

  /**
   * Fetch {@link HoodieKey}s from the given ORC file.
   *
   * @param storage  {@link HoodieStorage} instance.
   * @param filePath The ORC file path.
   * @return {@link List} of {@link HoodieKey}s fetched from the ORC file
   */
  @Override
  public ClosableIterator<Pair<HoodieKey, Long>> fetchRecordKeysWithPositions(HoodieStorage storage, StoragePath filePath, Option<BaseKeyGenerator> keyGeneratorOpt, Option<String> partitionPath) {
    try {
      if (!storage.exists(filePath)) {
        return ClosableIterator.wrap(Collections.emptyIterator());
      }
    } catch (IOException e) {
      throw new HoodieIOException("Failed to read from ORC file:" + filePath, e);
    }
    AtomicLong position = new AtomicLong(0);
    return new CloseableMappingIterator<>(getHoodieKeyIterator(storage, filePath, keyGeneratorOpt, partitionPath), key -> Pair.of(key, position.getAndIncrement()));
  }

  @Override
  public ClosableIterator<HoodieKey> getHoodieKeyIterator(HoodieStorage storage, StoragePath filePath, Option<BaseKeyGenerator> keyGeneratorOpt, Option<String> partitionPath) {
    try {
      Configuration conf = storage.getConf().unwrapCopyAs(Configuration.class);
      conf.addResource(HadoopFSUtils.getFs(filePath.toString(), conf).getConf());
      Reader reader = OrcFile.createReader(convertToHadoopPath(filePath), OrcFile.readerOptions(conf));

      HoodieSchema readSchema = getKeyIteratorSchema(storage, filePath, keyGeneratorOpt, partitionPath);
      TypeDescription orcSchema = AvroOrcUtils.createOrcSchema(readSchema);
      RecordReader recordReader = reader.rows(new Options(conf).schema(orcSchema));

      return HoodieKeyIterator.getInstance(
          new OrcReaderIterator<>(recordReader, readSchema, orcSchema), keyGeneratorOpt, partitionPath);
    } catch (IOException e) {
      throw new HoodieIOException("Failed to open reader from ORC file:" + filePath, e);
    }
  }

  /**
   * NOTE: This literally reads the entire file contents, thus should be used with caution.
   */
  @Override
  public List<GenericRecord> readAvroRecords(HoodieStorage storage, StoragePath filePath) {
    HoodieSchema schema;
    try (Reader reader = OrcFile.createReader(
        convertToHadoopPath(filePath), OrcFile.readerOptions(storage.getConf().unwrapAs(Configuration.class)))) {
      schema = AvroOrcUtils.createSchema(reader.getSchema());
    } catch (IOException io) {
      throw new HoodieIOException("Unable to read Avro records from an ORC file:" + filePath, io);
    }
    return readAvroRecords(storage, filePath, schema);
  }

  /**
   * NOTE: This literally reads the entire file contents, thus should be used with caution.
   */
  @Override
  public List<GenericRecord> readAvroRecords(HoodieStorage storage, StoragePath filePath, HoodieSchema schema) {
    List<GenericRecord> records = new ArrayList<>();
    try (Reader reader = OrcFile.createReader(
        convertToHadoopPath(filePath), OrcFile.readerOptions(storage.getConf().unwrapAs(Configuration.class)))) {
      TypeDescription orcSchema = reader.getSchema();
      try (RecordReader recordReader = reader.rows(
          new Options(storage.getConf().unwrapAs(Configuration.class)).schema(orcSchema))) {
        OrcReaderIterator<GenericRecord> iterator = new OrcReaderIterator<>(recordReader, schema, orcSchema);
        while (iterator.hasNext()) {
          GenericRecord record = iterator.next();
          records.add(record);
        }
      }
    } catch (IOException io) {
      throw new HoodieIOException("Unable to create an ORC reader for ORC file:" + filePath, io);
    }
    return records;
  }

  /**
   * Read the rowKey list matching the given filter, from the given ORC file. If the filter is empty, then this will
   * return all the rowkeys.
   *
   * @param storage  {@link HoodieStorage} instance.
   * @param filePath The ORC file path.
   * @param filter   record keys filter
   * @return Set Set of pairs of row key and position matching candidateRecordKeys
   */
  @Override
  public Set<Pair<String, Long>> filterRowKeys(HoodieStorage storage, StoragePath filePath, Set<String> filter)
      throws HoodieIOException {
    long rowPosition = 0;
    try (Reader reader = OrcFile.createReader(
        convertToHadoopPath(filePath), OrcFile.readerOptions(storage.getConf().unwrapAs(Configuration.class)))) {
      TypeDescription schema = reader.getSchema();
      try (RecordReader recordReader = reader.rows(new Options(storage.getConf().unwrapAs(Configuration.class)).schema(schema))) {
        Set<Pair<String, Long>> filteredRowKeys = new HashSet<>();
        List<String> fieldNames = schema.getFieldNames();
        VectorizedRowBatch batch = schema.createRowBatch();

        // column index for the RECORD_KEY_METADATA_FIELD field
        int colIndex = -1;
        for (int i = 0; i < fieldNames.size(); i++) {
          if (fieldNames.get(i).equals(HoodieRecord.RECORD_KEY_METADATA_FIELD)) {
            colIndex = i;
            break;
          }
        }
        if (colIndex == -1) {
          throw new HoodieException(String.format("Couldn't find row keys in %s.", filePath));
        }
        while (recordReader.nextBatch(batch)) {
          BytesColumnVector rowKeys = (BytesColumnVector) batch.cols[colIndex];
          for (int i = 0; i < batch.size; i++) {
            String rowKey = rowKeys.toString(i);
            if (filter.isEmpty() || filter.contains(rowKey)) {
              filteredRowKeys.add(Pair.of(rowKey, rowPosition));
            }
            rowPosition++;
          }
        }
        return filteredRowKeys;
      }
    } catch (IOException io) {
      throw new HoodieIOException("Unable to read row keys for ORC file:" + filePath, io);
    }
  }

  @Override
  public Map<String, String> readFooter(HoodieStorage storage, boolean required,
                                        StoragePath filePath, String... footerNames) {
    try (Reader reader = OrcFile.createReader(
        convertToHadoopPath(filePath), OrcFile.readerOptions(storage.getConf().unwrapAs(Configuration.class)))) {
      Map<String, String> footerVals = new HashMap<>();
      for (String footerName : footerNames) {
        if (reader.hasMetadataValue(footerName)) {
          footerVals.put(footerName, fromUTF8Bytes(toBytes(reader.getMetadataValue(footerName))));
        } else if (required) {
          throw new MetadataNotFoundException(
              "Could not find index in ORC footer. Looked for key " + footerName + " in " + filePath);
        }
      }
      return footerVals;
    } catch (IOException io) {
      throw new HoodieIOException("Unable to read footer for ORC file:" + filePath, io);
    }
  }

  @Override
  public HoodieSchema readSchema(HoodieStorage storage, StoragePath filePath) {
    try (Reader reader = OrcFile.createReader(
        convertToHadoopPath(filePath), OrcFile.readerOptions(storage.getConf().unwrapAs(Configuration.class)))) {
      if (reader.hasMetadataValue("orc.avro.schema")) {
        ByteBuffer metadataValue = reader.getMetadataValue("orc.avro.schema");
        byte[] bytes = toBytes(metadataValue);
        // Must match HoodieAvroOrcWriter, which writes this value as UTF-8.
        return HoodieSchema.parse(fromUTF8Bytes(bytes));
      } else {
        TypeDescription orcSchema = reader.getSchema();
        return AvroOrcUtils.createSchema(orcSchema);
      }
    } catch (IOException io) {
      throw new HoodieIOException("Unable to get Avro schema for ORC file:" + filePath, io);
    }
  }

  @Override
  public List<HoodieColumnRangeMetadata<Comparable>> readColumnStatsFromMetadata(
      HoodieStorage storage,
      StoragePath filePath,
      List<String> columnList,
      HoodieIndexVersion indexVersion) {
    if (columnList == null || columnList.isEmpty()) {
      return Collections.emptyList();
    }
    try (Reader reader = OrcFile.createReader(
        convertToHadoopPath(filePath),
        OrcFile.readerOptions(storage.getConf().unwrapAs(Configuration.class)))) {
      TypeDescription orcSchema = reader.getSchema();
      ColumnStatistics[] statistics = reader.getStatistics();
      long totalRows = reader.getNumberOfRows();
      HoodieSchema hoodieSchema = readSchema(storage, filePath);
      Map<String, TypeDescription> leafColumns = new HashMap<>();
      collectOrcLeafColumns(orcSchema, "", leafColumns);

      List<HoodieColumnRangeMetadata<Comparable>> result = new ArrayList<>();
      for (String columnName : columnList) {
        TypeDescription colType = leafColumns.get(columnName);
        if (colType == null) {
          continue;
        }
        int colId = colType.getId();
        if (colId < 0 || colId >= statistics.length) {
          continue;
        }
        Option<Pair<String, HoodieSchemaField>> fieldOpt = HoodieSchemaUtils.getNestedField(hoodieSchema, columnName);
        if (!fieldOpt.isPresent()) {
          continue;
        }
        ValueMetadata valueMetadata;
        try {
          valueMetadata = ValueMetadata.getValueMetadata(fieldOpt.get().getRight().schema(), indexVersion);
        } catch (IllegalArgumentException e) {
          continue;
        }
        ColumnStatistics colStats = statistics[colId];
        long nonNullCount = colStats.getNumberOfValues();
        long nullCount = Math.max(0L, totalRows - nonNullCount);
        long bytesOnDisk = colStats.getBytesOnDisk();

        Pair<Comparable, Comparable> minMax = extractOrcMinMax(colType, colStats, indexVersion);
        if (minMax == null) {
          if (nonNullCount == 0 && totalRows > 0) {
            result.add(HoodieColumnRangeMetadata.create(
                filePath.getName(), columnName, null, null, nullCount, totalRows, bytesOnDisk, bytesOnDisk, valueMetadata));
          } else {
            result.add(HoodieColumnRangeMetadata.createWithoutStats(
                filePath.getName(), columnName, totalRows, bytesOnDisk, bytesOnDisk, valueMetadata));
          }
        } else {
          result.add(HoodieColumnRangeMetadata.create(
              filePath.getName(),
              columnName,
              minMax.getLeft(),
              minMax.getRight(),
              nullCount,
              totalRows,
              bytesOnDisk,
              bytesOnDisk,
              valueMetadata));
        }
      }
      return result;
    } catch (IOException io) {
      throw new HoodieIOException("Unable to read column statistics from ORC file: " + filePath, io);
    }
  }

  private static void collectOrcLeafColumns(TypeDescription schema, String prefix, Map<String, TypeDescription> out) {
    if (schema.getCategory() == TypeDescription.Category.STRUCT) {
      List<String> fieldNames = schema.getFieldNames();
      List<TypeDescription> children = schema.getChildren();
      for (int i = 0; i < fieldNames.size(); i++) {
        String name = prefix.isEmpty() ? fieldNames.get(i) : prefix + "." + fieldNames.get(i);
        collectOrcLeafColumns(children.get(i), name, out);
      }
    } else if (!prefix.isEmpty() && schema.getCategory().isPrimitive()) {
      out.put(prefix, schema);
    }
  }

  private static Pair<Comparable, Comparable> extractOrcMinMax(
      TypeDescription colType,
      ColumnStatistics colStats,
      HoodieIndexVersion indexVersion) {
    if (colStats.getNumberOfValues() == 0) {
      return null;
    }
    if (colStats instanceof BooleanColumnStatistics) {
      BooleanColumnStatistics boolStats = (BooleanColumnStatistics) colStats;
      boolean hasFalse = boolStats.getFalseCount() > 0;
      boolean hasTrue = boolStats.getTrueCount() > 0;
      if (!hasFalse && !hasTrue) {
        return null;
      }
      return Pair.of(!hasFalse, hasTrue);
    } else if (colStats instanceof IntegerColumnStatistics) {
      IntegerColumnStatistics intStats = (IntegerColumnStatistics) colStats;
      if (colType.getCategory() == TypeDescription.Category.LONG) {
        return Pair.of(intStats.getMinimum(), intStats.getMaximum());
      }
      return Pair.of((int) intStats.getMinimum(), (int) intStats.getMaximum());
    } else if (colStats instanceof DoubleColumnStatistics) {
      DoubleColumnStatistics doubleStats = (DoubleColumnStatistics) colStats;
      double min = doubleStats.getMinimum();
      double max = doubleStats.getMaximum();
      if (Double.isNaN(min) || Double.isNaN(max)) {
        return null;
      }
      if (colType.getCategory() == TypeDescription.Category.FLOAT) {
        return Pair.of((float) min, (float) max);
      }
      return Pair.of(min, max);
    } else if (colStats instanceof StringColumnStatistics) {
      StringColumnStatistics strStats = (StringColumnStatistics) colStats;
      if (strStats.getMinimum() == null || strStats.getMaximum() == null) {
        return null;
      }
      return Pair.of(strStats.getMinimum(), strStats.getMaximum());
    } else if (colStats instanceof DateColumnStatistics) {
      DateColumnStatistics dateStats = (DateColumnStatistics) colStats;
      if (dateStats.getMinimum() == null || dateStats.getMaximum() == null) {
        return null;
      }
      LocalDate minDate = dateStats.getMinimum().toInstant().atZone(java.time.ZoneOffset.UTC).toLocalDate();
      LocalDate maxDate = dateStats.getMaximum().toInstant().atZone(java.time.ZoneOffset.UTC).toLocalDate();
      if (indexVersion.lowerThan(HoodieIndexVersion.V2)) {
        return Pair.of((int) minDate.toEpochDay(), (int) maxDate.toEpochDay());
      }
      return Pair.of(minDate, maxDate);
    } else if (colStats instanceof TimestampColumnStatistics) {
      TimestampColumnStatistics tsStats = (TimestampColumnStatistics) colStats;
      if (tsStats.getMinimum() == null || tsStats.getMaximum() == null) {
        return null;
      }
      if (indexVersion.lowerThan(HoodieIndexVersion.V2)) {
        return Pair.of(tsStats.getMinimum().getTime(), tsStats.getMaximum().getTime());
      }
      return Pair.of(
          Instant.ofEpochMilli(tsStats.getMinimum().getTime()),
          Instant.ofEpochMilli(tsStats.getMaximum().getTime()));
    } else if (colStats instanceof DecimalColumnStatistics) {
      DecimalColumnStatistics decStats = (DecimalColumnStatistics) colStats;
      if (decStats.getMinimum() == null || decStats.getMaximum() == null) {
        return null;
      }
      return Pair.of(decStats.getMinimum().bigDecimalValue(), decStats.getMaximum().bigDecimalValue());
    }
    return null;
  }

  @Override
  public HoodieFileFormat getFormat() {
    return HoodieFileFormat.ORC;
  }

  @Override
  public long getRowCount(HoodieStorage storage, StoragePath filePath) {
    try (Reader reader = OrcFile.createReader(
        convertToHadoopPath(filePath), OrcFile.readerOptions(storage.getConf().unwrapAs(Configuration.class)))) {
      return reader.getNumberOfRows();
    } catch (IOException io) {
      throw new HoodieIOException("Unable to get row count for ORC file:" + filePath, io);
    }
  }

  @Override
  public void writeMetaFile(HoodieStorage storage, StoragePath filePath, Properties props) throws IOException {
    // Since we are only interested in saving metadata to the footer, the schema, blocksizes and other
    // parameters are not important.
    HoodieSchema schema = HoodieSchemaUtils.getRecordKeySchema();
    OrcFile.WriterOptions writerOptions = OrcFile.writerOptions(storage.getConf().unwrapAs(Configuration.class))
        .fileSystem((FileSystem) storage.getFileSystem())
        .setSchema(AvroOrcUtils.createOrcSchema(schema));
    try (Writer writer = OrcFile.createWriter(convertToHadoopPath(filePath), writerOptions)) {
      for (String key : props.stringPropertyNames()) {
        writer.addUserMetadata(key, ByteBuffer.wrap(getUTF8Bytes(props.getProperty(key))));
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
    throw new UnsupportedOperationException("Hudi log blocks do not support ORC format yet");
  }

  @Override
  public Pair<ByteArrayOutputStream, Object> serializeRecordsToLogBlock(HoodieStorage storage,
                                                                        Iterator<HoodieRecord> records,
                                                                        HoodieRecordType recordType,
                                                                        HoodieSchema writerSchema,
                                                                        HoodieSchema readerSchema,
                                                                        String keyFieldName,
                                                                        Map<String, String> paramsMap) throws IOException {
    throw new UnsupportedOperationException("Hudi log blocks do not support ORC format yet");
  }
}
