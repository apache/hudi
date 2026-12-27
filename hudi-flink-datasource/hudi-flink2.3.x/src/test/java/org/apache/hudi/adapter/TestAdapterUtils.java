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
import org.apache.flink.table.api.config.ExecutionConfigOptions;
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
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.util.MutableObjectIterator;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Test cases for {@link Utils}.
 */
public class TestAdapterUtils {

  /**
   * The comparators the factory handed out, in the order of the calls.
   */
  private final List<FirstFieldComparator> createdComparators = Collections.synchronizedList(new ArrayList<>());

  @Test
  void testNewSorterWithComparatorConstructor() throws Exception {
    ComparatorSorter sorter = newSorter(ComparatorSorter.class);
    // Flink 2.3.0 uses its one comparator on the sort thread and on the merge thread, so behind it
    // every thread has to get a comparator of its own
    RowData row1 = GenericRowData.of(1);
    RowData row2 = GenericRowData.of(2);
    assertTrue(sorter.comparator.compare(row1, row2) < 0);
    assertTrue(sorter.comparator.compare(row2, row1) > 0);
    Thread otherThread = new Thread(() -> sorter.comparator.compare(row1, row2));
    otherThread.start();
    otherThread.join();
    assertEquals(2, createdComparators.size());
    assertNotSame(createdComparators.get(0), createdComparators.get(1));
    assertEquals(2, createdComparators.get(0).calls);
    assertEquals(1, createdComparators.get(1).calls);
    assertEquals(128, sorter.maxNumFileHandles);
    assertTrue(sorter.compressionEnabled);
    assertEquals(64, sorter.compressionBlockSize);
    assertFalse(sorter.asyncMergeEnabled);
  }

  @Test
  void testNewSorterWithSupplierConstructor() {
    SupplierSorter sorter = newSorter(SupplierSorter.class);
    // the constructor asks the factory twice, as Flink 2.3.1 does for the sort and the merge
    // comparator, and the two must not be the same instance
    assertEquals(2, createdComparators.size());
    assertSame(createdComparators.get(0), sorter.sortComparator);
    assertSame(createdComparators.get(1), sorter.mergeComparator);
    assertNotSame(sorter.sortComparator, sorter.mergeComparator);
    assertEquals(128, sorter.maxNumFileHandles);
    assertTrue(sorter.compressionEnabled);
    assertEquals(64, sorter.compressionBlockSize);
    assertFalse(sorter.asyncMergeEnabled);
  }

  @Test
  void testNewSorterWithoutSupportedConstructor() {
    assertThrows(HoodieNotSupportedException.class, () -> newSorter(UnsupportedSorter.class));
    assertTrue(createdComparators.isEmpty());
  }

  @Test
  void testSorterConstructorIsLookedUpOnce() {
    Utils.SorterConstructor supplierForm = Utils.sorterConstructor(SupplierSorter.class);
    assertSame(supplierForm, Utils.sorterConstructor(SupplierSorter.class));
    assertNotSame(supplierForm, Utils.sorterConstructor(ComparatorSorter.class));
    // a class without a supported constructor is not remembered, it fails every time
    assertThrows(HoodieNotSupportedException.class, () -> Utils.sorterConstructor(UnsupportedSorter.class));
    assertThrows(HoodieNotSupportedException.class, () -> Utils.sorterConstructor(UnsupportedSorter.class));
  }

  @Test
  void testNewSorterRethrowsConstructorFailure() {
    IllegalStateException exception = assertThrows(IllegalStateException.class, () -> newSorter(FailingSorter.class));
    assertEquals("fails on purpose", exception.getMessage());
  }

  /**
   * Runs against the {@code BinaryExternalSorter} of the Flink version on the class path, whichever
   * constructor form it has. The rows spill, and with four file handles the merge thread merges spill
   * files while the sort thread still sorts. The comparator keeps the state of a call in instance
   * fields, so the rows come back out of order when the two threads share one.
   */
  @Test
  void testBinaryExternalSorterSortsRows() throws Exception {
    int numColumns = 11;
    LogicalType[] types = new LogicalType[numColumns];
    Arrays.fill(types, new IntType());
    Configuration conf = new Configuration();
    conf.set(ExecutionConfigOptions.TABLE_EXEC_SORT_MAX_NUM_FILE_HANDLES, 4);
    MemoryManager memoryManager = MemoryManagerBuilder.newBuilder().setMemorySize(64L * 1024 * 1024).build();
    IOManager ioManager = new IOManagerAsync();
    BinaryRowDataSerializer serializer = new BinaryRowDataSerializer(numColumns);
    AtomicInteger numComparators = new AtomicInteger();
    Supplier<RecordComparator> comparatorFactory = () -> {
      numComparators.incrementAndGet();
      return new StatefulComparator(numColumns);
    };
    BinaryExternalSorter sorter = Utils.getBinaryExternalSorter(
        this, memoryManager, 1024L * 1024, ioManager, new RowDataSerializer(types),
        serializer, new NoKeyComputer(), comparatorFactory, conf);
    try {
      sorter.startThreads();
      int numRows = 300_000;
      Random random = new Random(1L);
      long expectedChecksum = 0;
      int[] current = new int[numColumns];
      for (int i = 0; i < numRows; i++) {
        Object[] values = new Object[numColumns];
        for (int column = 0; column < numColumns; column++) {
          current[column] = random.nextInt(3);
          values[column] = current[column];
        }
        expectedChecksum += Arrays.hashCode(current);
        sorter.write(GenericRowData.of(values));
      }
      MutableObjectIterator<BinaryRowData> iterator = sorter.getIterator();
      BinaryRowData row = serializer.createInstance();
      int count = 0;
      int outOfOrder = 0;
      long checksum = 0;
      int[] previous = new int[numColumns];
      while ((row = iterator.next(row)) != null) {
        for (int column = 0; column < numColumns; column++) {
          current[column] = row.getInt(column);
        }
        if (compare(previous, current) > 0) {
          outOfOrder++;
        }
        checksum += Arrays.hashCode(current);
        int[] swap = previous;
        previous = current;
        current = swap;
        count++;
      }
      assertEquals(0, outOfOrder, "rows that come back before a smaller row");
      assertEquals(numRows, count);
      assertEquals(expectedChecksum, checksum);
      assertTrue(sorter.getNumSpillFiles() > 4, "the merge thread should have spill files to merge");
      assertTrue(numComparators.get() > 1, "the sort thread and the merge thread should not share a comparator");
    } finally {
      sorter.close();
      ioManager.close();
      memoryManager.shutdown();
    }
  }

  private static int compare(int[] row1, int[] row2) {
    for (int column = 0; column < row1.length; column++) {
      if (row1[column] != row2[column]) {
        return Integer.compare(row1[column], row2[column]);
      }
    }
    return 0;
  }

  private <T> T newSorter(Class<T> sorterClass) {
    Supplier<RecordComparator> comparatorFactory = () -> {
      FirstFieldComparator comparator = new FirstFieldComparator();
      createdComparators.add(comparator);
      return comparator;
    };
    return Utils.newSorter(sorterClass, new Object(), null, 1024L, null, null, null, null,
        comparatorFactory, 128, true, 64, false);
  }

  /**
   * A class and not a lambda: every {@code new} gives an instance of its own. Counts its calls.
   */
  private static class FirstFieldComparator implements RecordComparator {
    private int calls;

    @Override
    public int compare(RowData row1, RowData row2) {
      calls++;
      return Integer.compare(row1.getInt(0), row2.getInt(0));
    }
  }

  /**
   * Compares rows of INT columns and keeps the result of every column in an instance field between
   * two steps, as a generated comparator does once Flink has split its code. Two threads that call
   * the same instance at the same time get wrong results.
   */
  private static class StatefulComparator implements RecordComparator {
    private final int[] columnResults;

    private StatefulComparator(int numColumns) {
      this.columnResults = new int[numColumns];
    }

    @Override
    public int compare(RowData row1, RowData row2) {
      for (int column = 0; column < columnResults.length; column++) {
        columnResults[column] = Integer.compare(row1.getInt(column), row2.getInt(column));
      }
      for (int columnResult : columnResults) {
        if (columnResult != 0) {
          return columnResult;
        }
      }
      return 0;
    }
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
