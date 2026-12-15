/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hudi.adapter;

import org.apache.hudi.exception.HoodieNotSupportedException;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.memory.MemorySegment;
import org.apache.flink.runtime.io.disk.iomanager.IOManager;
import org.apache.flink.runtime.io.disk.iomanager.IOManagerAsync;
import org.apache.flink.runtime.memory.MemoryManager;
import org.apache.flink.runtime.memory.MemoryManagerBuilder;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.binary.BinaryRowData;
import org.apache.flink.table.runtime.generated.NormalizedKeyComputer;
import org.apache.flink.table.runtime.generated.RecordComparator;
import org.apache.flink.table.runtime.operators.sort.BinaryExternalSorter;
import org.apache.flink.table.runtime.typeutils.AbstractRowDataSerializer;
import org.apache.flink.table.runtime.typeutils.BinaryRowDataSerializer;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.util.MutableObjectIterator;
import org.junit.jupiter.api.Test;

import java.util.Random;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Test cases for {@link Utils}.
 */
public class TestAdapterUtils {

  private static final RecordComparator COMPARATOR = (row1, row2) -> Integer.compare(row1.getInt(0), row2.getInt(0));

  @Test
  void testNewSorterWithComparatorConstructor() {
    ComparatorSorter sorter = newSorter(ComparatorSorter.class);
    assertSame(COMPARATOR, sorter.comparator);
    assertEquals(128, sorter.maxNumFileHandles);
    assertTrue(sorter.compressionEnabled);
    assertEquals(64, sorter.compressionBlockSize);
    assertFalse(sorter.asyncMergeEnabled);
  }

  @Test
  void testNewSorterWithSupplierConstructor() {
    SupplierSorter sorter = newSorter(SupplierSorter.class);
    // the constructor asks the supplier twice, as Flink does for the sort and the merge comparator
    assertSame(COMPARATOR, sorter.sortComparator);
    assertSame(COMPARATOR, sorter.mergeComparator);
    assertEquals(128, sorter.maxNumFileHandles);
    assertTrue(sorter.compressionEnabled);
    assertEquals(64, sorter.compressionBlockSize);
    assertFalse(sorter.asyncMergeEnabled);
  }

  @Test
  void testNewSorterWithoutSupportedConstructor() {
    assertThrows(HoodieNotSupportedException.class, () -> newSorter(UnsupportedSorter.class));
  }

  @Test
  void testNewSorterRethrowsConstructorFailure() {
    IllegalStateException exception = assertThrows(IllegalStateException.class, () -> newSorter(FailingSorter.class));
    assertEquals("fails on purpose", exception.getMessage());
  }

  /**
   * Runs against the {@code BinaryExternalSorter} of the Flink version on the class path, whichever
   * constructor form it has. With 1 MB of sort memory the rows spill, so the merge path is covered too.
   */
  @Test
  void testBinaryExternalSorterSortsRows() throws Exception {
    MemoryManager memoryManager = MemoryManagerBuilder.newBuilder().setMemorySize(64L * 1024 * 1024).build();
    IOManager ioManager = new IOManagerAsync();
    BinaryRowDataSerializer serializer = new BinaryRowDataSerializer(1);
    AtomicLong comparisons = new AtomicLong();
    RecordComparator comparator = (row1, row2) -> {
      comparisons.incrementAndGet();
      return Integer.compare(row1.getInt(0), row2.getInt(0));
    };
    BinaryExternalSorter sorter = Utils.getBinaryExternalSorter(
        this, memoryManager, 1024L * 1024, ioManager, new RowDataSerializer(new IntType()),
        serializer, new NoKeyComputer(), comparator, new Configuration());
    try {
      sorter.startThreads();
      int numRows = 200_000;
      Random random = new Random(1L);
      long expectedSum = 0;
      for (int i = 0; i < numRows; i++) {
        int value = random.nextInt();
        expectedSum += value;
        sorter.write(GenericRowData.of(value));
      }
      MutableObjectIterator<BinaryRowData> iterator = sorter.getIterator();
      BinaryRowData row = serializer.createInstance();
      int count = 0;
      long sum = 0;
      int previous = Integer.MIN_VALUE;
      while ((row = iterator.next(row)) != null) {
        int value = row.getInt(0);
        assertTrue(value >= previous, "rows should come back in ascending order");
        previous = value;
        sum += value;
        count++;
      }
      assertEquals(numRows, count);
      assertEquals(expectedSum, sum);
      assertTrue(sorter.getNumSpillFiles() > 0, "the rows should not fit into the sort memory");
      assertTrue(comparisons.get() > 0, "the sorter should order the rows with the given comparator");
    } finally {
      sorter.close();
      ioManager.close();
      memoryManager.shutdown();
    }
  }

  private static <T> T newSorter(Class<T> sorterClass) {
    return Utils.newSorter(sorterClass, new Object(), null, 1024L, null, null, null, null,
        COMPARATOR, 128, true, 64, false);
  }

  /**
   * A normalized key computer without key bytes, every comparison then goes to the record comparator.
   */
  private static class NoKeyComputer implements NormalizedKeyComputer {
    @Override
    public void putKey(RowData record, MemorySegment target, int offset) {
    }

    @Override
    public int compareKey(MemorySegment segI, int offsetI, MemorySegment segJ, int offsetJ) {
      return 0;
    }

    @Override
    public void swapKey(MemorySegment segI, int offsetI, MemorySegment segJ, int offsetJ) {
    }

    @Override
    public int getNumKeyBytes() {
      return 0;
    }

    @Override
    public boolean isKeyFullyDetermines() {
      return false;
    }

    @Override
    public boolean invertKey() {
      return false;
    }
  }

  /**
   * Has the constructor parameters of {@code BinaryExternalSorter} in Flink 2.3.0.
   */
  public static class ComparatorSorter {
    final RecordComparator comparator;
    final int maxNumFileHandles;
    final boolean compressionEnabled;
    final int compressionBlockSize;
    final boolean asyncMergeEnabled;

    public ComparatorSorter(
        Object owner,
        MemoryManager memoryManager,
        long reservedMemorySize,
        IOManager ioManager,
        AbstractRowDataSerializer<RowData> inputSerializer,
        BinaryRowDataSerializer serializer,
        NormalizedKeyComputer normalizedKeyComputer,
        RecordComparator comparator,
        int maxNumFileHandles,
        boolean compressionEnabled,
        int compressionBlockSize,
        boolean asyncMergeEnabled) {
      this.comparator = comparator;
      this.maxNumFileHandles = maxNumFileHandles;
      this.compressionEnabled = compressionEnabled;
      this.compressionBlockSize = compressionBlockSize;
      this.asyncMergeEnabled = asyncMergeEnabled;
    }
  }

  /**
   * Has the constructor parameters of {@code BinaryExternalSorter} in Flink 2.3.1.
   */
  public static class SupplierSorter {
    final RecordComparator sortComparator;
    final RecordComparator mergeComparator;
    final int maxNumFileHandles;
    final boolean compressionEnabled;
    final int compressionBlockSize;
    final boolean asyncMergeEnabled;

    public SupplierSorter(
        Object owner,
        MemoryManager memoryManager,
        long reservedMemorySize,
        IOManager ioManager,
        AbstractRowDataSerializer<RowData> inputSerializer,
        BinaryRowDataSerializer serializer,
        NormalizedKeyComputer normalizedKeyComputer,
        Supplier<RecordComparator> comparatorFactory,
        int maxNumFileHandles,
        boolean compressionEnabled,
        int compressionBlockSize,
        boolean asyncMergeEnabled) {
      this.sortComparator = comparatorFactory.get();
      this.mergeComparator = comparatorFactory.get();
      this.maxNumFileHandles = maxNumFileHandles;
      this.compressionEnabled = compressionEnabled;
      this.compressionBlockSize = compressionBlockSize;
      this.asyncMergeEnabled = asyncMergeEnabled;
    }
  }

  /**
   * Has 12 constructor parameters, but neither a comparator nor a supplier at the comparator position.
   */
  public static class UnsupportedSorter {
    public UnsupportedSorter(
        Object owner,
        MemoryManager memoryManager,
        long reservedMemorySize,
        IOManager ioManager,
        AbstractRowDataSerializer<RowData> inputSerializer,
        BinaryRowDataSerializer serializer,
        NormalizedKeyComputer normalizedKeyComputer,
        String comparator,
        int maxNumFileHandles,
        boolean compressionEnabled,
        int compressionBlockSize,
        boolean asyncMergeEnabled) {
    }
  }

  /**
   * A constructor of the Flink 2.3.0 form that fails.
   */
  public static class FailingSorter {
    public FailingSorter(
        Object owner,
        MemoryManager memoryManager,
        long reservedMemorySize,
        IOManager ioManager,
        AbstractRowDataSerializer<RowData> inputSerializer,
        BinaryRowDataSerializer serializer,
        NormalizedKeyComputer normalizedKeyComputer,
        RecordComparator comparator,
        int maxNumFileHandles,
        boolean compressionEnabled,
        int compressionBlockSize,
        boolean asyncMergeEnabled) {
      throw new IllegalStateException("fails on purpose");
    }
  }
}
