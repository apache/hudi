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

import org.apache.hudi.common.config.HoodieParquetConfig;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.VisibleForTesting;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.exception.HoodieNotSupportedException;
import org.apache.hudi.hadoop.fs.HadoopFSUtils;
import org.apache.hudi.hadoop.fs.HoodieWrapperFileSystem;
import org.apache.hudi.parquet.io.SizeTrackingOutputFile;
import org.apache.hudi.storage.StoragePath;

import lombok.extern.slf4j.Slf4j;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.column.ParquetProperties;
import org.apache.parquet.hadoop.ParquetFileWriter;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.api.WriteSupport;
import org.apache.parquet.hadoop.util.HadoopOutputFile;

import java.io.Closeable;
import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Base class of Hudi's custom {@link ParquetWriter} implementations
 *
 * @param <R> target type of the object being written into Parquet files (for ex,
 *            {@code IndexedRecord}, {@code InternalRow})
 */
@Slf4j
public abstract class HoodieBaseParquetWriter<R> implements Closeable {

  private final AtomicLong writtenRecordCount = new AtomicLong(0);
  private final long maxFileSize;
  private final boolean sizeCheckEveryRecord;
  private long recordCountForNextSizeCheck;
  private final ParquetWriter parquetWriter;
  private final SizeTrackingOutputFile outputFile;
  public static final String BLOOM_FILTER_EXPECTED_NDV = "parquet.bloom.filter.expected.ndv";
  public static final String BLOOM_FILTER_ENABLED = "parquet.bloom.filter.enabled";
  /**
   * Per-column statistics switch, set as {@code <key>#<dotted column path>=false}; needs Parquet 1.15 or later, and
   * {@code false} is refused on an older Parquet.
   */
  public static final String COLUMN_STATISTICS_ENABLED = "hoodie.parquet.internal.column.statistics.enabled";
  /** Per-column dictionary switch, set as {@code <key>#<dotted column path>=false}. */
  public static final String COLUMN_DICTIONARY_ENABLED = "hoodie.parquet.internal.column.dictionary.enabled";
  /** Minimum row count between Parquet's page size checks. */
  public static final String INTERNAL_MIN_ROW_COUNT_FOR_PAGE_SIZE_CHECK = "hoodie.parquet.internal.page.size.row.check.min";
  /** Maximum row count between Parquet's page size checks. */
  public static final String INTERNAL_MAX_ROW_COUNT_FOR_PAGE_SIZE_CHECK = "hoodie.parquet.internal.page.size.row.check.max";
  private static final Option<Method> COLUMN_STATISTICS_SWITCH = columnStatisticsSwitch();
  // Empty before Parquet 1.12.3, where the page-check cadence keys are skipped with a warning.
  private static final Option<Method> MIN_ROW_COUNT_FOR_PAGE_SIZE_CHECK_SETTER = builderIntSetter("withMinRowCountForPageSizeCheck");
  private static final Option<Method> MAX_ROW_COUNT_FOR_PAGE_SIZE_CHECK_SETTER = builderIntSetter("withMaxRowCountForPageSizeCheck");
  private static final AtomicBoolean MIN_ROW_COUNT_SKIP_WARNED = new AtomicBoolean(false);
  private static final AtomicBoolean MAX_ROW_COUNT_SKIP_WARNED = new AtomicBoolean(false);
  /** Makes {@link #canWrite()} check the file size on every record, so a file of large rows rolls near its target. */
  public static final String INTERNAL_SIZE_CHECK_EVERY_RECORD = "hoodie.parquet.internal.size.check.every.record";

  public HoodieBaseParquetWriter(StoragePath file,
                                 HoodieParquetConfig<? extends WriteSupport<R>> parquetConfig) throws IOException {
    Configuration hadoopConf = parquetConfig.getStorageConf().unwrapAs(Configuration.class);
    this.sizeCheckEveryRecord = hadoopConf.getBoolean(INTERNAL_SIZE_CHECK_EVERY_RECORD, false);
    Configuration writerConf = HadoopFSUtils.registerFileSystem(file, hadoopConf);
    this.outputFile = new SizeTrackingOutputFile(
        HadoopOutputFile.fromPath(HoodieWrapperFileSystem.convertToHoodiePath(file, hadoopConf), writerConf));
    ParquetWriter.Builder parquetWriterbuilder = new ParquetWriter.Builder(outputFile) {
      @Override
      protected ParquetWriter.Builder self() {
        return this;
      }

      @Override
      protected WriteSupport getWriteSupport(Configuration conf) {
        return parquetConfig.getWriteSupport();
      }
    };

    parquetWriterbuilder.withWriteMode(ParquetFileWriter.Mode.CREATE);
    parquetWriterbuilder.withCompressionCodec(parquetConfig.getCompressionCodecName());
    parquetWriterbuilder.withRowGroupSize(parquetConfig.getBlockSize());
    parquetWriterbuilder.withPageSize(parquetConfig.getPageSize());
    parquetWriterbuilder.withDictionaryPageSize(parquetConfig.getPageSize());
    parquetWriterbuilder.withDictionaryEncoding(parquetConfig.isDictionaryEnabled());
    parquetWriterbuilder.withValidation(ParquetWriter.DEFAULT_IS_VALIDATING_ENABLED);
    parquetWriterbuilder.withWriterVersion(ParquetWriter.DEFAULT_WRITER_VERSION);
    parquetWriterbuilder.withConf(writerConf);
    // withConf does not populate the builder's encoding properties.
    applyPageSizeCheckRowCount(parquetWriterbuilder, hadoopConf, INTERNAL_MIN_ROW_COUNT_FOR_PAGE_SIZE_CHECK,
        MIN_ROW_COUNT_FOR_PAGE_SIZE_CHECK_SETTER, MIN_ROW_COUNT_SKIP_WARNED, ParquetProperties.DEFAULT_MINIMUM_RECORD_COUNT_FOR_CHECK);
    applyPageSizeCheckRowCount(parquetWriterbuilder, hadoopConf, INTERNAL_MAX_ROW_COUNT_FOR_PAGE_SIZE_CHECK,
        MAX_ROW_COUNT_FOR_PAGE_SIZE_CHECK_SETTER, MAX_ROW_COUNT_SKIP_WARNED, ParquetProperties.DEFAULT_MAXIMUM_RECORD_COUNT_FOR_CHECK);
    handleColumnConfigs(parquetWriterbuilder, hadoopConf);

    parquetWriter = parquetWriterbuilder.build();
    // We cannot accurately measure the snappy compressed output file size. We are choosing a
    // conservative 10%
    // TODO - compute this compression ratio dynamically by looking at the bytes written to the
    // stream and the actual file size reported by HDFS
    this.maxFileSize = parquetConfig.getMaxFileSize()
        + Math.round(parquetConfig.getMaxFileSize() * parquetConfig.getCompressionRatio());
    this.recordCountForNextSizeCheck = ParquetProperties.DEFAULT_MINIMUM_RECORD_COUNT_FOR_CHECK;
  }

  /**
   * Once we get parquet version >= 1.12 among all engines we can cleanup the reflexion hack.
   */
  private static void handleParquetBloomFilter(ParquetWriter.Builder parquetWriterbuilder, Map.Entry<String, String> conf) {
    // inspired from https://github.com/apache/parquet-mr/blob/master/parquet-hadoop/src/main/java/org/apache/parquet/hadoop/ParquetOutputFormat.java#L458-L464
    String key = conf.getKey();
    if (key.startsWith(BLOOM_FILTER_ENABLED)) {
      String column = key.substring(BLOOM_FILTER_ENABLED.length() + 1);
      try {
        Method method = parquetWriterbuilder.getClass().getMethod("withBloomFilterEnabled", String.class, boolean.class);
        method.invoke(parquetWriterbuilder, column, Boolean.valueOf(conf.getValue()).booleanValue());
      } catch (NoSuchMethodException | IllegalAccessException | InvocationTargetException e) {
        // skip
      }
    }
    if (key.startsWith(BLOOM_FILTER_EXPECTED_NDV)) {
      String column = key.substring(BLOOM_FILTER_EXPECTED_NDV.length() + 1);
      try {
        Method method = parquetWriterbuilder.getClass().getMethod("withBloomFilterNDV", String.class, long.class);
        method.invoke(parquetWriterbuilder, column, Long.valueOf(conf.getValue()).longValue());
      } catch (NoSuchMethodException | IllegalAccessException | InvocationTargetException e) {
        // skip
      }
    }
  }

  /** Whether this Parquet has a per-column statistics switch (1.15 or later). */
  public static boolean supportsColumnStatisticsSwitch() {
    return COLUMN_STATISTICS_SWITCH.isPresent();
  }

  private static Option<Method> columnStatisticsSwitch() {
    try {
      return Option.of(ParquetWriter.Builder.class.getMethod("withStatisticsEnabled", String.class, boolean.class));
    } catch (NoSuchMethodException e) {
      return Option.empty();
    }
  }

  private static Option<Method> builderIntSetter(String name) {
    try {
      return Option.of(ParquetWriter.Builder.class.getMethod(name, int.class));
    } catch (NoSuchMethodException e) {
      return Option.empty();
    }
  }

  private static void applyPageSizeCheckRowCount(ParquetWriter.Builder parquetWriterbuilder, Configuration hadoopConf, String key,
                                                 Option<Method> setter, AtomicBoolean skipWarned, int defaultValue) {
    if (hadoopConf.get(key) == null) {
      return;
    }
    if (!setter.isPresent()) {
      if (skipWarned.compareAndSet(false, true)) {
        log.warn("{} is set but the Parquet version on the classpath has no ParquetWriter.Builder setter for it (Parquet 1.12.3 or later); "
            + "the page-check cadence is not applied", key);
      }
      return;
    }
    try {
      setter.get().invoke(parquetWriterbuilder, hadoopConf.getInt(key, defaultValue));
    } catch (IllegalAccessException | InvocationTargetException e) {
      throw new HoodieException("Cannot apply " + key + "=" + hadoopConf.get(key), e);
    }
  }

  private static void handleColumnConfigs(ParquetWriter.Builder parquetWriterbuilder, Configuration hadoopConf) {
    String statisticsPrefix = COLUMN_STATISTICS_ENABLED + "#";
    String dictionaryPrefix = COLUMN_DICTIONARY_ENABLED + "#";
    for (Map.Entry<String, String> conf : hadoopConf) {
      handleParquetBloomFilter(parquetWriterbuilder, conf);
      if (conf.getKey().startsWith(dictionaryPrefix)) {
        parquetWriterbuilder.withDictionaryEncoding(conf.getKey().substring(dictionaryPrefix.length()),
            Boolean.parseBoolean(conf.getValue()));
      } else if (conf.getKey().startsWith(statisticsPrefix)) {
        applyColumnStatistics(parquetWriterbuilder, conf, conf.getKey().substring(statisticsPrefix.length()));
      }
    }
  }

  private static void applyColumnStatistics(ParquetWriter.Builder parquetWriterbuilder, Map.Entry<String, String> conf, String column) {
    boolean enabled = Boolean.parseBoolean(conf.getValue());
    if (!COLUMN_STATISTICS_SWITCH.isPresent()) {
      if (enabled) {
        // what an older Parquet does anyway
        return;
      }
      throw new HoodieNotSupportedException(conf.getKey() + "=false needs Parquet 1.15 or later, which has per-column "
          + "statistics; this Parquet has none");
    }
    try {
      COLUMN_STATISTICS_SWITCH.get().invoke(parquetWriterbuilder, column, enabled);
    } catch (IllegalAccessException | InvocationTargetException e) {
      throw new HoodieException("Cannot apply " + conf.getKey() + "=" + conf.getValue(), e);
    }
  }

  public boolean canWrite() {
    long writtenCount = getWrittenRecordCount();
    // An empty handle always admits one row, even when the file target is smaller.
    if (writtenCount > 0 && (sizeCheckEveryRecord || writtenCount >= recordCountForNextSizeCheck)) {
      long dataSize = getDataSize();
      // In some very extreme cases, like all records are same value, then it's possible
      // the dataSize is much lower than the writtenRecordCount(high compression ratio),
      // causing avgRecordSize to 0, we'll force the avgRecordSize to 1 for such cases.
      long avgRecordSize = Math.max(dataSize / writtenCount, 1);
      // Follow the parquet block size check logic here, return false
      // if it is within ~2 records of the limit
      if (dataSize > (maxFileSize - avgRecordSize * 2)) {
        return false;
      }
      recordCountForNextSizeCheck = writtenCount + Math.min(
          // Do check it in the halfway
          Math.max(ParquetProperties.DEFAULT_MINIMUM_RECORD_COUNT_FOR_CHECK, (maxFileSize / avgRecordSize - writtenCount) / 2),
          ParquetProperties.DEFAULT_MAXIMUM_RECORD_COUNT_FOR_CHECK);
    }
    return true;
  }

  public long getDataSize() {
    return this.parquetWriter.getDataSize();
  }

  public void write(R object) throws IOException {
    this.parquetWriter.write(object);
    writtenRecordCount.incrementAndGet();
  }

  private static boolean isRequiredFieldNullError(String errorMessage) {
    return errorMessage.contains("null") && errorMessage.contains("required");
  }

  protected long getWrittenRecordCount() {
    return writtenRecordCount.get();
  }

  @VisibleForTesting
  protected long getRecordCountForNextSizeCheck() {
    return recordCountForNextSizeCheck;
  }

  @Override
  public void close() throws IOException {
    this.parquetWriter.close();
  }

  public Object getFileFormatMetadata() {
    return this.parquetWriter.getFooter();
  }

  public Option<Long> getWrittenFileSize() {
    return outputFile.getClosedLength();
  }
}
