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

package org.apache.hudi.metadata.stats;

import org.apache.hudi.avro.model.DoubleWrapper;
import org.apache.hudi.avro.model.HoodieMetadataColumnStats;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.metadata.HoodieMetadataPayload;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests {@link HoodieColumnRangeMetadata} for a column a file holds no statistics for.
 */
public class TestHoodieColumnRangeMetadata {

  private static final String COL = "v";

  private static HoodieColumnRangeMetadata<Double> range(Double min, Double max, long nullCount, long valueCount) {
    return HoodieColumnRangeMetadata.create("f.parquet", COL, min, max, nullCount, valueCount, 1L, 2L, ValueMetadata.V1EmptyMetadata.get());
  }

  private static HoodieColumnRangeMetadata<Double> withoutStats(long valueCount) {
    return HoodieColumnRangeMetadata.createWithoutStats("f.parquet", COL, valueCount, 1L, 2L, ValueMetadata.V1EmptyMetadata.get());
  }

  @Test
  public void testMergeWithoutStatsOnEitherSide() {
    HoodieColumnRangeMetadata<Double> bounded = range(100.0, 200.0, 1L, 10L);
    for (HoodieColumnRangeMetadata<Double> merged : Arrays.asList(
        HoodieColumnRangeMetadata.merge(bounded, withoutStats(5L)),
        HoodieColumnRangeMetadata.merge(withoutStats(5L), bounded))) {
      // The other side's bounds would drop the values of the side without statistics
      assertFalse(merged.hasStats());
      assertNull(merged.getMinValue());
      assertNull(merged.getMaxValue());
      assertEquals(15L, merged.getValueCount());
      assertEquals(2L, merged.getTotalSize());
      assertEquals(4L, merged.getTotalUncompressedSize());
    }
  }

  @Test
  public void testMergeKeepsBoundsOfAllNullSide() {
    // Null bounds with every value null are statistics: the bounds of the other side hold
    HoodieColumnRangeMetadata<Double> merged = HoodieColumnRangeMetadata.merge(range(100.0, 200.0, 0L, 10L), range(null, null, 5L, 5L));
    assertTrue(merged.hasStats());
    assertEquals(100.0, merged.getMinValue());
    assertEquals(200.0, merged.getMaxValue());
    assertEquals(5L, merged.getNullCount());
    assertEquals(15L, merged.getValueCount());
  }

  @Test
  public void testMergeOrdersStringsByUtf8Bytes() {
    // U+FF21 sorts before U+1F600 in UTF-8, but after it in UTF-16
    String fullwidth = new String(Character.toChars(0xFF21));
    String emoji = new String(Character.toChars(0x1F600));
    HoodieColumnRangeMetadata<String> left =
        HoodieColumnRangeMetadata.create("f1.parquet", COL, fullwidth, fullwidth, 0L, 1L, 1L, 2L, ValueMetadata.V1EmptyMetadata.get());
    HoodieColumnRangeMetadata<String> right =
        HoodieColumnRangeMetadata.create("f2.parquet", COL, emoji, emoji, 0L, 1L, 1L, 2L, ValueMetadata.V1EmptyMetadata.get());
    for (HoodieColumnRangeMetadata<String> merged : Arrays.asList(
        HoodieColumnRangeMetadata.merge(left, right), HoodieColumnRangeMetadata.merge(right, left))) {
      assertEquals(fullwidth, merged.getMinValue());
      assertEquals(emoji, merged.getMaxValue());
    }
  }

  @Test
  public void testColumnStatsRecordWithoutStats() {
    HoodieColumnRangeMetadata<Comparable> range = HoodieColumnRangeMetadata.createWithoutStats("f.parquet", COL, 5L, 1L, 2L, ValueMetadata.V1EmptyMetadata.get());
    HoodieMetadataColumnStats stats = HoodieMetadataPayload.createColumnStatsRecords("p", Collections.singletonList(range), false)
        .map(record -> ((HoodieMetadataPayload) record.getData()).getColumnStatMetadata().get())
        .findFirst().get();
    // Readers take a null null count as missing statistics
    assertNull(stats.getNullCount());
    assertNull(stats.getMinValue());
    assertNull(stats.getMaxValue());
    assertEquals(5L, stats.getValueCount());

    HoodieColumnRangeMetadata<Comparable> restored = HoodieColumnRangeMetadata.fromColumnStats(stats);
    assertFalse(restored.hasStats());
    assertEquals(5L, restored.getValueCount());

    HoodieMetadataColumnStats partitionStats = HoodieMetadataPayload.createPartitionStatsRecords("p", Collections.singletonList(restored),
            false, true, Option.empty())
        .map(record -> ((HoodieMetadataPayload) record.getData()).getColumnStatMetadata().get())
        .findFirst().get();
    assertNull(partitionStats.getNullCount());
  }

  @Test
  public void testColumnStatsRecordWithNullBoundsForNonNullValues() {
    // No min / max while some values are not null, for ex for INT96: the values are unknown
    for (HoodieMetadataColumnStats stats : Arrays.asList(columnStats(null, null, 2L, 5L), columnStats(null, null, 0L, 5L))) {
      assertTrue(HoodieColumnRangeMetadata.hasUnknownValues(stats));
      HoodieColumnRangeMetadata<Comparable> range = HoodieColumnRangeMetadata.fromColumnStats(stats);
      assertFalse(range.hasStats());
      assertNull(range.getMinValue());
      assertEquals(5L, range.getValueCount());
    }
    // Every value null, an empty file, bounded values, or a null count already unknown
    assertFalse(HoodieColumnRangeMetadata.hasUnknownValues(columnStats(null, null, 5L, 5L)));
    assertTrue(HoodieColumnRangeMetadata.fromColumnStats(columnStats(null, null, 5L, 5L)).hasStats());
    assertFalse(HoodieColumnRangeMetadata.hasUnknownValues(columnStats(null, null, 0L, 0L)));
    assertFalse(HoodieColumnRangeMetadata.hasUnknownValues(columnStats(1.0, 2.0, 2L, 5L)));
    assertTrue(HoodieColumnRangeMetadata.fromColumnStats(columnStats(1.0, 2.0, 2L, 5L)).hasStats());
    assertFalse(HoodieColumnRangeMetadata.hasUnknownValues(columnStats(null, null, null, 5L)));
  }

  private static HoodieMetadataColumnStats columnStats(Double min, Double max, Long nullCount, Long valueCount) {
    return HoodieMetadataColumnStats.newBuilder()
        .setFileName("f.parquet")
        .setColumnName(COL)
        .setMinValue(min == null ? null : DoubleWrapper.newBuilder().setValue(min).build())
        .setMaxValue(max == null ? null : DoubleWrapper.newBuilder().setValue(max).build())
        .setNullCount(nullCount)
        .setValueCount(valueCount)
        .setTotalSize(1L)
        .setTotalUncompressedSize(2L)
        .setIsDeleted(false)
        .build();
  }
}
