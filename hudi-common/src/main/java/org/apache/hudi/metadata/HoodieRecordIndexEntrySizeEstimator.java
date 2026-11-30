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

package org.apache.hudi.metadata;

import org.apache.hudi.common.engine.HoodieEngineContext;
import org.apache.hudi.common.model.HoodieBaseFile;
import org.apache.hudi.common.model.HoodieFileFormat;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.util.FileFormatUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.core.io.storage.HoodieIOFactory;
import org.apache.hudi.metadata.model.FileSliceAndPartition;
import org.apache.hudi.metadata.stats.HoodieColumnRangeMetadata;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StoragePath;

import lombok.AccessLevel;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.Value;
import lombok.extern.slf4j.Slf4j;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.apache.hudi.metadata.HoodieTableMetadataUtil.RECORD_INDEX_AVERAGE_RECORD_SIZE;

/**
 * Estimates the bytes an entry takes in the global record index, so that its file group count follows the tables it
 * indexes rather than a fixed entry size.
 *
 * <p>An entry is estimated as {@code v + keyFactor * r * keyBytes}:
 * <ul>
 *   <li>{@code keyBytes} and {@code r} are the average size and the compression ratio of the record keys, from the
 *   {@code _hoodie_record_key} column of the footers of a few large base files.</li>
 *   <li>{@code keyFactor} scales the compressed key size of the base files to the size the keys take in the record index
 *   HFiles, which compress them with GZ in key order. It depends on the codec of the base files, and is calibrated for
 *   ZSTD, GZIP, Snappy and LZ4.</li>
 *   <li>{@code v} is a fixed allowance for the value and the HFile framing of an entry once compressed.</li>
 * </ul>
 *
 * <p>A table without meta fields has no record key column in its footers, so its entries, like those of a table whose
 * footers do not report the key size, or whose base files use another codec, are estimated at
 * {@link HoodieTableMetadataUtil#RECORD_INDEX_AVERAGE_RECORD_SIZE} bytes.
 */
@Slf4j
public class HoodieRecordIndexEntrySizeEstimator {

  // Parquet stores each BYTE_ARRAY value after its length, as a 4-byte integer, which the footer counts in the size of
  // the column.
  static final int PARQUET_BYTE_ARRAY_LENGTH_BYTES = 4;

  // Most base files whose footers are read for the record key size and compression ratio.
  static final int SAMPLE_FILE_COUNT = 3;

  // Base files at least this large hold enough keys for their footers to give stable key stats.
  static final long MIN_SAMPLE_FILE_SIZE_BYTES = 20L * 1024 * 1024;

  // Compressed bytes the value and the HFile framing add to an entry: measured at 3 to 3.4 bytes with a few file groups
  // and 9 bytes with 4000 file groups in 1000 partitions, as neighbouring entries repeat fewer partitions and file ids.
  // Data tables of that many file groups are those whose index needs more than its minimum file group count, and there
  // the margin of the key factors covers the byte this leaves out.
  static final double VALUE_BYTES = 8;

  // Factors that scale the compressed key size of the base files to that of the record index HFiles, by base file codec,
  // each a little above the largest factor measured for keys of random UUIDs, hex or base64 strings, UUIDs with a
  // sequence number or timestamp, and one shape of keys of 12 fields. Keys whose neighbours differ in a few characters
  // can compress better in the base files than in the HFiles, and come out short. Snappy and LZ4 do not entropy code, so their keys take about
  // as many bytes compressed as plain, and the factor carries all of what GZ saves. Uncompressed base files tell
  // nothing of how the keys compress.
  private static final Map<String, Double> KEY_FACTOR_BY_CODEC = createKeyFactorByCodec();

  /**
   * Estimates the size of a global record index entry for the table, given its latest file slices.
   *
   * @param engineContext engine context to read the base file footers with
   * @param metaClient    meta client of the data table
   * @param fileSlices    latest file slices of the data table, which the record index is initialized from
   * @return the estimated bytes per entry
   */
  public static int estimateEntrySize(HoodieEngineContext engineContext, HoodieTableMetaClient metaClient,
                                      List<FileSliceAndPartition> fileSlices) {
    if (!metaClient.getTableConfig().populateMetaFields()) {
      log.info("Estimating record index entries of table {} at {} bytes, as it has no record key column to size its keys from",
          metaClient.getBasePath(), RECORD_INDEX_AVERAGE_RECORD_SIZE);
      return RECORD_INDEX_AVERAGE_RECORD_SIZE;
    }
    Option<KeyStats> keyStats = readKeyStatsFromFooters(engineContext, metaClient, fileSlices);
    if (!keyStats.isPresent()) {
      log.info("Estimating record index entries of table {} at {} bytes, as no base file footer reports the record key size",
          metaClient.getBasePath(), RECORD_INDEX_AVERAGE_RECORD_SIZE);
      return RECORD_INDEX_AVERAGE_RECORD_SIZE;
    }
    Option<Double> keyFactor = keyFactor(keyStats.get().getCodec());
    if (!keyFactor.isPresent()) {
      log.info("Estimating record index entries of table {} at {} bytes, as the record keys of its base files are compressed with {}",
          metaClient.getBasePath(), RECORD_INDEX_AVERAGE_RECORD_SIZE, keyStats.get().getCodec());
      return RECORD_INDEX_AVERAGE_RECORD_SIZE;
    }
    int entrySize = entrySize(keyStats.get(), keyFactor.get());
    log.info("Estimating record index entries of table {} at {} bytes: {} key bytes compressing to a ratio of {} with {}",
        metaClient.getBasePath(), entrySize, keyStats.get().getKeyBytes(), keyStats.get().getCompressionRatio(), keyStats.get().getCodec());
    return entrySize;
  }

  static int entrySize(KeyStats keyStats, double keyFactor) {
    return Math.max(1, (int) Math.ceil(VALUE_BYTES + keyFactor * keyStats.getCompressionRatio() * keyStats.getKeyBytes()));
  }

  /**
   * Returns the factor for record keys compressed with the given base file codec, or empty when it is not calibrated
   * for the codec, or the base files mix codecs.
   */
  static Option<Double> keyFactor(String codec) {
    return codec == null ? Option.empty() : Option.ofNullable(KEY_FACTOR_BY_CODEC.get(codec.toUpperCase(Locale.ROOT)));
  }

  private static Map<String, Double> createKeyFactorByCodec() {
    Map<String, Double> keyFactors = new HashMap<>();
    keyFactors.put("ZSTD", 1.3);
    keyFactors.put("GZIP", 1.15);
    keyFactors.put("SNAPPY", 0.75);
    keyFactors.put("LZ4", 0.75);
    keyFactors.put("LZ4_RAW", 0.75);
    return Collections.unmodifiableMap(keyFactors);
  }

  /**
   * Reads the average size and the compression ratio of the record keys from the {@code _hoodie_record_key} column of
   * the footers of up to {@link #SAMPLE_FILE_COUNT} of the Parquet base files of the given file slices.
   *
   * @return the record key stats, or empty when no footer reports the size of plainly encoded keys
   */
  static Option<KeyStats> readKeyStatsFromFooters(HoodieEngineContext engineContext, HoodieTableMetaClient metaClient,
                                                  List<FileSliceAndPartition> fileSlices) {
    List<HoodieBaseFile> parquetBaseFiles = fileSlices.stream()
        .map(fileSliceAndPartition -> fileSliceAndPartition.getFileSlice().getBaseFile())
        .filter(baseFile -> baseFile.isPresent() && baseFile.get().getPath().endsWith(HoodieFileFormat.PARQUET.getFileExtension()))
        .map(Option::get)
        .collect(Collectors.toList());
    if (parquetBaseFiles.isEmpty()) {
      return Option.empty();
    }
    List<String> sampledFiles = selectFooterFiles(parquetBaseFiles);
    List<KeyColumnSizes> columnSizes = engineContext.map(sampledFiles,
        path -> readRecordKeyColumnSizes(metaClient.getStorage(), new StoragePath(path)), sampledFiles.size());
    return KeyStats.of(columnSizes);
  }

  /**
   * Picks the base files to read the key stats from: up to {@link #SAMPLE_FILE_COUNT} of those of at least
   * {@link #MIN_SAMPLE_FILE_SIZE_BYTES}, spread over their paths, or the largest base file when none is that large, or
   * up to {@link #SAMPLE_FILE_COUNT} of all of them when their sizes are not known.
   */
  static List<String> selectFooterFiles(List<HoodieBaseFile> baseFiles) {
    List<String> largeFiles = baseFiles.stream()
        .filter(baseFile -> baseFile.getFileSize() >= MIN_SAMPLE_FILE_SIZE_BYTES)
        .map(HoodieBaseFile::getPath)
        .sorted()
        .collect(Collectors.toList());
    if (!largeFiles.isEmpty()) {
      return spreadSample(largeFiles, SAMPLE_FILE_COUNT);
    }
    HoodieBaseFile largest = Collections.max(baseFiles, Comparator.comparingLong(HoodieBaseFile::getFileSize));
    if (largest.getFileSize() <= 0) {
      // the file sizes are not known, so the files are picked spread over their paths
      return spreadSample(baseFiles.stream().map(HoodieBaseFile::getPath).sorted().collect(Collectors.toList()), SAMPLE_FILE_COUNT);
    }
    return Collections.singletonList(largest.getPath());
  }

  /**
   * Returns the uncompressed size, the compressed size, the value count and the codec of the record key column of a
   * Parquet file, or zeros when the footer cannot be read or its size does not follow the length of the keys.
   */
  private static KeyColumnSizes readRecordKeyColumnSizes(HoodieStorage storage, StoragePath path) {
    FileFormatUtils parquetUtils = HoodieIOFactory.getIOFactory(storage).getFileFormatUtils(HoodieFileFormat.PARQUET);
    List<HoodieColumnRangeMetadata<Comparable>> columnStats;
    Set<String> codecs;
    try {
      columnStats = parquetUtils.readColumnStatsFromMetadata(storage, path,
          Collections.singletonList(HoodieRecord.RECORD_KEY_METADATA_FIELD), HoodieIndexVersion.V1);
      codecs = parquetUtils.readColumnCompressionCodecs(storage, path, HoodieRecord.RECORD_KEY_METADATA_FIELD);
    } catch (Exception e) {
      log.warn("Skipping the footer of {} in the record key size estimate, as it cannot be read", path, e);
      return KeyColumnSizes.NONE;
    }
    String codec = codecs.size() == 1 ? codecs.iterator().next() : null;
    return columnStats.stream()
        .filter(stats -> HoodieRecord.RECORD_KEY_METADATA_FIELD.equals(stats.getColumnName()) && stats.getValueCount() > 0)
        .filter(HoodieRecordIndexEntrySizeEstimator::isPlainEncodedSize)
        .findFirst()
        .map(stats -> new KeyColumnSizes(stats.getTotalUncompressedSize(), stats.getTotalSize(), stats.getValueCount(), codec))
        .orElse(KeyColumnSizes.NONE);
  }

  /**
   * Whether the column size follows the length of the keys, as it does for plainly encoded values. A dictionary encoded
   * column of repeated keys takes far fewer bytes per value than its keys are long, which shows against the length of
   * its smallest and largest keys.
   */
  static boolean isPlainEncodedSize(HoodieColumnRangeMetadata<Comparable> stats) {
    if (stats.getMinValue() == null || stats.getMaxValue() == null) {
      return true;
    }
    int shorterBoundKeyBytes = Math.min(stats.getMinValue().toString().getBytes(StandardCharsets.UTF_8).length,
        stats.getMaxValue().toString().getBytes(StandardCharsets.UTF_8).length);
    double keyBytesPerValue = (double) stats.getTotalUncompressedSize() / stats.getValueCount() - PARQUET_BYTE_ARRAY_LENGTH_BYTES;
    return keyBytesPerValue >= shorterBoundKeyBytes / 2.0;
  }

  /**
   * Picks up to {@code count} of the items, spread evenly over the list.
   */
  static <T> List<T> spreadSample(List<T> items, int count) {
    if (items.size() <= count) {
      return items;
    }
    return IntStream.range(0, count)
        .mapToObj(i -> items.get((int) ((long) i * items.size() / count)))
        .collect(Collectors.toList());
  }

  /**
   * Uncompressed size, compressed size, value count and codec of the record key column of one base file footer.
   */
  @Value
  static class KeyColumnSizes implements Serializable {
    private static final long serialVersionUID = 1L;
    static final KeyColumnSizes NONE = new KeyColumnSizes(0, 0, 0, null);

    long uncompressedSize;
    long compressedSize;
    long valueCount;
    // null when the column chunks of the file mix codecs
    String codec;
  }

  /**
   * Average size, compression ratio and codec of the record keys, as the base file footers report them.
   */
  @Getter
  @AllArgsConstructor(access = AccessLevel.PACKAGE)
  static class KeyStats {
    private final double keyBytes;
    private final double compressionRatio;
    // null when the footers mix codecs
    private final String codec;

    /**
     * Sums the uncompressed sizes, compressed sizes and value counts of the record key column across footers.
     *
     * @return the stats, or empty when no footer counted a key
     */
    static Option<KeyStats> of(List<KeyColumnSizes> columnSizes) {
      List<KeyColumnSizes> withKeys = columnSizes.stream().filter(sizes -> sizes.getValueCount() > 0).collect(Collectors.toList());
      long uncompressed = withKeys.stream().mapToLong(KeyColumnSizes::getUncompressedSize).sum();
      long compressed = withKeys.stream().mapToLong(KeyColumnSizes::getCompressedSize).sum();
      long valueCount = withKeys.stream().mapToLong(KeyColumnSizes::getValueCount).sum();
      if (valueCount == 0 || uncompressed == 0) {
        return Option.empty();
      }
      double keyBytes = (double) uncompressed / valueCount - PARQUET_BYTE_ARRAY_LENGTH_BYTES;
      Set<String> codecs = withKeys.stream().map(KeyColumnSizes::getCodec).collect(Collectors.toSet());
      String codec = codecs.size() == 1 ? codecs.iterator().next() : null;
      return keyBytes > 0 ? Option.of(new KeyStats(keyBytes, (double) compressed / uncompressed, codec)) : Option.empty();
    }
  }
}
