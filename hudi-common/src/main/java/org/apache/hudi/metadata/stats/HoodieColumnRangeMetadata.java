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

package org.apache.hudi.metadata.stats;

import org.apache.hudi.avro.model.HoodieMetadataColumnStats;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.table.HoodieTableVersion;
import org.apache.hudi.common.util.ValidationUtils;
import org.apache.hudi.metadata.HoodieIndexVersion;

import lombok.EqualsAndHashCode;
import lombok.ToString;
import lombok.Value;

import javax.annotation.Nullable;

import java.io.Serializable;

import static org.apache.hudi.metadata.stats.ValueMetadata.getEmptyValueMetadata;

/**
 * Hoodie metadata for the column range of data stored in columnar format (like Parquet)
 *
 * NOTE: {@link Comparable} is used as raw-type so that we can handle polymorphism, where
 *        caller apriori is not aware of the type {@link HoodieColumnRangeMetadata} is
 *        associated with
 *
 * <p>A null min / max with a known null count means that every value of the column is null. A file
 * may hold no statistics for a column though (see {@link #createWithoutStats}): the range then has an
 * unknown null count and no min / max, and its column stats record stores a null null count, which
 * readers take as missing statistics.
 */
@SuppressWarnings("rawtype")
@Value
public class HoodieColumnRangeMetadata<T extends Comparable> implements Serializable {

  String filePath;
  String columnName;
  @Nullable
  T minValue;
  @Nullable
  T maxValue;
  long nullCount;
  long valueCount;
  long totalSize;
  long totalUncompressedSize;
  @EqualsAndHashCode.Exclude
  @ToString.Exclude
  ValueMetadata valueMetadata;

  /**
   * Null count of a range without statistics, see {@link #hasStats()}.
   */
  public static final long UNKNOWN_NULL_COUNT = -1L;

  /**
   * Whether the file holds statistics for the column. Without them the column may hold any value: the
   * range has no min / max, and its null count is unknown.
   */
  public boolean hasStats() {
    return nullCount >= 0;
  }

  public Object getMinValueWrapped() {
    return getValueMetadata().wrapValue(getMinValue());
  }

  public Object getMaxValueWrapped() {
    return getValueMetadata().wrapValue(getMaxValue());
  }

  public static <T extends Comparable<T>> HoodieColumnRangeMetadata<T> create(String filePath,
                                                                              String columnName,
                                                                              @Nullable T minValue,
                                                                              @Nullable T maxValue,
                                                                              long nullCount,
                                                                              long valueCount,
                                                                              long totalSize,
                                                                              long totalUncompressedSize,
                                                                              ValueMetadata valueMetadata) throws IllegalArgumentException {
    valueMetadata.validate(minValue, maxValue);
    return new HoodieColumnRangeMetadata<>(filePath, columnName, minValue, maxValue, nullCount, valueCount, totalSize, totalUncompressedSize, valueMetadata);
  }

  /**
   * The range of a column the file holds no statistics for. For ex, Parquet drops the statistics of a
   * column chunk whose min and max reach 4 KB together, null count included, and the min / max of a
   * FLOAT / DOUBLE chunk holding NaN.
   */
  public static <T extends Comparable<T>> HoodieColumnRangeMetadata<T> createWithoutStats(String filePath,
                                                                                          String columnName,
                                                                                          long valueCount,
                                                                                          long totalSize,
                                                                                          long totalUncompressedSize,
                                                                                          ValueMetadata valueMetadata) {
    return new HoodieColumnRangeMetadata<>(filePath, columnName, null, null, UNKNOWN_NULL_COUNT, valueCount, totalSize, totalUncompressedSize, valueMetadata);
  }

  /**
   * Converts instance of {@link HoodieMetadataColumnStats} to {@link HoodieColumnRangeMetadata}. Statistics with a
   * null null count, or with {@link #hasUnknownValues unknown values}, give a range without statistics.
   */
  public static HoodieColumnRangeMetadata<Comparable> fromColumnStats(HoodieMetadataColumnStats columnStats) {
    return fromStoredStats(columnStats.getFileName(), columnStats.getColumnName(), columnStats.getMinValue(), columnStats.getMaxValue(),
        columnStats.getNullCount(), columnStats.getValueCount(), columnStats.getTotalSize(), columnStats.getTotalUncompressedSize(),
        ValueMetadata.getValueMetadata(columnStats.getValueType()));
  }

  /**
   * Same as {@link #fromColumnStats} for the fields of column stats, with the minimum and the maximum
   * in their wrappers and the metadata of their value type.
   */
  public static HoodieColumnRangeMetadata<Comparable> fromStoredStats(String fileName, String columnName, Object minValueWrapper, Object maxValueWrapper,
                                                                      Long nullCount, Long valueCount, Long totalSize, Long totalUncompressedSize,
                                                                      ValueMetadata valueMetadata) {
    boolean hasStats = nullCount != null && !hasUnknownValues(minValueWrapper, maxValueWrapper, nullCount, valueCount);
    return HoodieColumnRangeMetadata.<Comparable>create(
        fileName,
        columnName,
        valueMetadata.unwrapValue(minValueWrapper),
        valueMetadata.unwrapValue(maxValueWrapper),
        hasStats ? nullCount : UNKNOWN_NULL_COUNT,
        valueCount,
        totalSize,
        totalUncompressedSize,
        valueMetadata);
  }

  /**
   * Whether a column stats record holds no min / max while some values are not null. Writers stored such records
   * for column chunks Parquet gives no min / max for, for ex INT96 and other types without a column order, or
   * legacy binary statistics Parquet drops as corrupt. The values are then unknown, the same as for a record with a
   * null null count, whatever the null count says.
   */
  public static boolean hasUnknownValues(HoodieMetadataColumnStats columnStats) {
    return hasUnknownValues(columnStats.getMinValue(), columnStats.getMaxValue(), columnStats.getNullCount(), columnStats.getValueCount());
  }

  /**
   * Same as {@link #hasUnknownValues(HoodieMetadataColumnStats)} for the fields of a record.
   */
  public static boolean hasUnknownValues(@Nullable Object minValue, @Nullable Object maxValue, @Nullable Long nullCount, @Nullable Long valueCount) {
    return minValue == null && maxValue == null && hasUnknownValues(nullCount, valueCount);
  }

  /**
   * Same as {@link #hasUnknownValues(HoodieMetadataColumnStats)} for a record without min / max.
   */
  public static boolean hasUnknownValues(@Nullable Long nullCount, @Nullable Long valueCount) {
    return nullCount != null && valueCount != null && nullCount >= 0 && nullCount < valueCount;
  }

  /**
   * Whether readers can use the column stats and partition stats of every column of a table at the given version.
   * Writers below table version 10 stored statistics that look valid but are not for FLOAT / DOUBLE column chunks
   * holding NaN (min = max = 0.0) and for chunks Parquet writes no statistics for, for example a string of 4 KB (every
   * value null). Below version 10, readers thus ignore the statistics of FLOAT, DOUBLE, string and binary columns, but for
   * those {@link #isMetaColumnWithReliableStats} names. Upgrading a table to version 10 rebuilds the indexes.
   */
  public static boolean hasReliableStatsOfAllTypes(HoodieTableVersion tableVersion) {
    return tableVersion.greaterThanOrEquals(HoodieTableVersion.TEN);
  }

  /**
   * Whether the column is a meta column that writers below table version 10 stored right statistics for although it is
   * a string column. The values of these columns, such as commit times and partition paths, are too short for Parquet
   * to leave out their statistics. A record key can be long enough, so its column is not one of them.
   */
  public static boolean isMetaColumnWithReliableStats(String columnName) {
    return HoodieRecord.HOODIE_META_COLUMNS.contains(columnName) && !HoodieRecord.RECORD_KEY_METADATA_FIELD.equals(columnName);
  }

  @SuppressWarnings("rawtype")
  public static HoodieColumnRangeMetadata<Comparable> stub(String filePath,
                                                           String columnName,
                                                           HoodieIndexVersion indexVersion) {
    return new HoodieColumnRangeMetadata<>(filePath, columnName, null, null, -1, -1, -1, -1, getEmptyValueMetadata(indexVersion));
  }

  public static HoodieColumnRangeMetadata<Comparable> createEmpty(String filePath,
                                                                  String columnName,
                                                                  HoodieIndexVersion indexVersion) {
    return new HoodieColumnRangeMetadata(filePath, columnName, null, null, 0L, 0L, 0L, 0L, getEmptyValueMetadata(indexVersion));
  }

  /**
   * Merges the given two column range metadata.
   */
  public static <T extends Comparable<T>> HoodieColumnRangeMetadata<T> merge(
      HoodieColumnRangeMetadata<T> left,
      HoodieColumnRangeMetadata<T> right) {
    if (left == null || right == null) {
      return left == null ? right : left;
    }

    if (left.getValueMetadata().getValueType() != right.getValueMetadata().getValueType()) {
      throw new IllegalArgumentException("Value types should be the same for merging column ranges");
    } else if (left.getValueMetadata().getValueType() != ValueType.V1) {
      if (left.minValue != null && right.minValue != null && left.minValue.getClass() != right.minValue.getClass()) {
        throw new IllegalArgumentException("Value types should be the same for merging column ranges");
      } else if (left.maxValue != null && right.maxValue != null && left.maxValue.getClass() != right.maxValue.getClass()) {
        throw new IllegalArgumentException("Value types should be the same for merging column ranges");
      }
    }

    ValidationUtils.checkArgument(left.getColumnName().equals(right.getColumnName()),
        "Column names should be the same for merging column ranges");
    String filePath = left.getFilePath();
    String columnName = left.getColumnName();
    long valueCount = left.getValueCount() + right.getValueCount();
    long totalSize = left.getTotalSize() + right.getTotalSize();
    long totalUncompressedSize = left.getTotalUncompressedSize() + right.getTotalUncompressedSize();
    if (!left.hasStats() || !right.hasStats()) {
      // The values of one side are unknown, so are those of the merged range
      return createWithoutStats(filePath, columnName, valueCount, totalSize, totalUncompressedSize, left.getValueMetadata());
    }
    T min = minVal(left.getMinValue(), right.getMinValue());
    T max = maxVal(left.getMaxValue(), right.getMaxValue());
    long nullCount = left.getNullCount() + right.getNullCount();

    return new HoodieColumnRangeMetadata<>(filePath, columnName, min, max, nullCount, valueCount, totalSize, totalUncompressedSize, left.getValueMetadata());
  }

  private static <T extends Comparable<T>> T minVal(T val1, T val2) {
    if (val1 == null) {
      return val2;
    }
    if (val2 == null) {
      return val1;
    }
    return val1.compareTo(val2) < 0 ? val1 : val2;
  }

  private static <T extends Comparable<T>> T maxVal(T val1, T val2) {
    if (val1 == null) {
      return val2;
    }
    if (val2 == null) {
      return val1;
    }
    return val1.compareTo(val2) > 0 ? val1 : val2;
  }
}
