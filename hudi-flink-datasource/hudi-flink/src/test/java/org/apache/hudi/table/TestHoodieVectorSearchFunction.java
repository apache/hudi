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

package org.apache.hudi.table;

import org.apache.hudi.adapter.CollectionInputFormatAdapter;
import org.apache.hudi.table.lookup.HoodieLookupTableReader;

import org.apache.flink.api.common.io.InputFormat;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.io.GenericInputSplit;
import org.apache.flink.core.io.InputSplit;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.GenericArrayData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.binary.BinaryArrayData;
import org.apache.flink.table.runtime.typeutils.InternalSerializers;
import org.apache.flink.table.types.logical.RowType;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Tests for the shared exact vector search implementation. */
class TestHoodieVectorSearchFunction {

  private static final RowType TABLE_ROW_TYPE =
      (RowType)
          DataTypes.ROW(
                  DataTypes.FIELD("id", DataTypes.INT()),
                  DataTypes.FIELD("embedding", DataTypes.ARRAY(DataTypes.FLOAT())))
              .notNull()
              .getLogicalType();

  private static final RowType DOUBLE_ROW_TYPE =
      (RowType)
          DataTypes.ROW(
                  DataTypes.FIELD("id", DataTypes.INT()),
                  DataTypes.FIELD("embedding", DataTypes.ARRAY(DataTypes.DOUBLE())))
              .notNull()
              .getLogicalType();

  private static final int SEARCH_COLUMN_INDEX = 1;

  @Test
  void testEmptyTableReturnsNoRows() throws Exception {
    HoodieVectorSearchFunction function = function();
    function.open();

    Collection<RowData> results = function.vectorSearch(5, query(1.0f, 0.0f));

    assertTrue(results.isEmpty());
  }

  @Test
  void testEmptyInputFormatWithoutSerializerReturnsNoRows() throws Exception {
    HoodieVectorSearchFunction function =
        new HoodieVectorSearchFunction(
            () ->
                (InputFormat<RowData, ?>)
                    new CollectionInputFormatAdapter<RowData>(
                        Collections.emptyList(), null),
            new Configuration(),
            TABLE_ROW_TYPE,
            SEARCH_COLUMN_INDEX);
    function.open();

    assertTrue(function.vectorSearch(5, query(1.0f, 0.0f)).isEmpty());
  }

  @Test
  void testTopKTruncatesResults() throws Exception {
    HoodieVectorSearchFunction function =
        function(
            row(1, 1.0f, 0.0f),
            row(2, 0.9f, 0.1f),
            row(3, 0.5f, 0.5f),
            row(4, 0.0f, 1.0f),
            row(5, -1.0f, 0.0f));
    function.open();

    List<RowData> results = new ArrayList<>(function.vectorSearch(3, query(1.0f, 0.0f)));

    assertEquals(3, results.size());
    assertEquals(1, results.get(0).getInt(0));
    assertEquals(2, results.get(1).getInt(0));
    assertEquals(3, results.get(2).getInt(0));
    assertEquals(1.0d, results.get(0).getDouble(2), 1e-6);
    assertEquals(3, results.get(0).getArity());
    assertTrue(results.get(0).getDouble(2) > results.get(1).getDouble(2));
    assertTrue(results.get(1).getDouble(2) > results.get(2).getDouble(2));
  }

  @Test
  void testTopKLargerThanRowCountReturnsAllRows() throws Exception {
    HoodieVectorSearchFunction function =
        function(row(1, 1.0f, 0.0f), row(2, 0.0f, 1.0f));
    function.open();

    List<RowData> results = new ArrayList<>(function.vectorSearch(10, query(1.0f, 0.0f)));

    assertEquals(2, results.size());
    assertEquals(1, results.get(0).getInt(0));
    assertEquals(2, results.get(1).getInt(0));
  }

  @Test
  void testDoubleVectorSearch() throws Exception {
    HoodieVectorSearchFunction function =
        function(
            DOUBLE_ROW_TYPE,
            doubleRow(1, 1.0d, 0.0d),
            doubleRow(2, 0.0d, 1.0d));
    function.open();

    List<RowData> results =
        new ArrayList<>(function.vectorSearch(2, doubleQuery(1.0d, 0.0d)));

    assertEquals(2, results.size());
    assertEquals(1, results.get(0).getInt(0));
    assertEquals(1.0d, results.get(0).getDouble(2), 1e-6);
  }

  @Test
  void testLargeFiniteDoubleVectorsStayFinite() throws Exception {
    HoodieVectorSearchFunction function =
        function(
            DOUBLE_ROW_TYPE,
            doubleRow(1, Double.MAX_VALUE, Double.MAX_VALUE),
            doubleRow(2, Double.MAX_VALUE, 0.0d));
    function.open();

    List<RowData> results =
        new ArrayList<>(
            function.vectorSearch(2, doubleQuery(Double.MAX_VALUE, 0.0d)));

    assertEquals(2, results.size());
    assertEquals(2, results.get(0).getInt(0));
    assertEquals(1, results.get(1).getInt(0));
    assertTrue(Double.isFinite(results.get(0).getDouble(2)));
    assertTrue(Double.isFinite(results.get(1).getDouble(2)));
    assertEquals(1.0d, results.get(0).getDouble(2), 1e-9);
  }

  @Test
  void testDecimalQueryVectorUsesElementValues() throws Exception {
    HoodieVectorSearchFunction function = function(row(1, 0.0f, 1.0f));
    function.open();

    RowData decimalQuery =
        GenericRowData.of(
            new GenericArrayData(
                new Object[] {new BigDecimal("0.0"), new BigDecimal("1.0")}));
    List<RowData> results = new ArrayList<>(function.vectorSearch(1, decimalQuery));

    assertEquals(1, results.size());
    assertEquals(1, results.get(0).getInt(0));
    assertEquals(1.0d, results.get(0).getDouble(2), 1e-6);
  }

  @Test
  void testSnapshotLoadedOnceAndReusedForQueries() throws Exception {
    CountingInputFormat input =
        new CountingInputFormat(
            Arrays.asList(row(1, 1.0f, 0.0f), row(2, 0.0f, 1.0f)));
    HoodieVectorSearchFunction function =
        new HoodieVectorSearchFunction(
            () -> input, new Configuration(), TABLE_ROW_TYPE, SEARCH_COLUMN_INDEX);
    function.open();

    List<RowData> first =
        new ArrayList<>(function.vectorSearch(1, query(1.0f, 0.0f)));
    List<RowData> second =
        new ArrayList<>(function.vectorSearch(1, query(0.0f, 1.0f)));

    assertEquals(1, input.splitCalls);
    assertEquals(1, input.openCalls);
    assertEquals(1, input.closeCalls);
    assertEquals(1, first.get(0).getInt(0));
    assertEquals(2, second.get(0).getInt(0));
  }

  @Test
  void testPinnedSplitsAreReusedByFunctionCopies() throws Exception {
    CountingInputFormat input =
        new CountingInputFormat(
            Arrays.asList(row(1, 1.0f, 0.0f), row(2, 0.0f, 1.0f)));
    Configuration conf = new Configuration();
    input.configure(conf);
    List<InputSplit> splits = Arrays.asList(input.createInputSplits(1));

    HoodieVectorSearchFunction first =
        new HoodieVectorSearchFunction(
            () -> input, conf, TABLE_ROW_TYPE, SEARCH_COLUMN_INDEX, splits);
    HoodieVectorSearchFunction second =
        new HoodieVectorSearchFunction(
            () -> input, conf, TABLE_ROW_TYPE, SEARCH_COLUMN_INDEX, splits);
    first.open();
    second.open();

    assertEquals(1, input.splitCalls);
    assertEquals(2, input.openCalls);
    assertEquals(2, first.vectorSearch(2, query(1.0f, 0.0f)).size());
    assertEquals(2, second.vectorSearch(2, query(0.0f, 1.0f)).size());
  }

  @Test
  void testNullVectorsAreSkipped() throws Exception {
    HoodieVectorSearchFunction function =
        function(row(1, 1.0f, 0.0f), nullRow(2), row(3, 0.0f, 1.0f));
    function.open();

    List<RowData> results = new ArrayList<>(function.vectorSearch(5, query(1.0f, 0.0f)));

    assertEquals(2, results.size());
    assertEquals(1, results.get(0).getInt(0));
    assertEquals(3, results.get(1).getInt(0));
  }

  @Test
  void testZeroVectorScoresZero() throws Exception {
    HoodieVectorSearchFunction function = function(row(1, 0.0f, 0.0f), row(2, 1.0f, 0.0f));
    function.open();

    List<RowData> results = new ArrayList<>(function.vectorSearch(2, query(1.0f, 0.0f)));

    assertEquals(2, results.size());
    assertEquals(2, results.get(0).getInt(0));
    assertEquals(0.0d, results.get(1).getDouble(2), 1e-6);
  }

  @Test
  void testNonFiniteReferenceVectorIsSkippedBeforeExactMatch() throws Exception {
    HoodieVectorSearchFunction function =
        function(row(1, Float.NaN, 0.0f), row(2, 1.0f, 0.0f));
    function.open();

    List<RowData> results = new ArrayList<>(function.vectorSearch(1, query(1.0f, 0.0f)));

    assertEquals(1, results.size());
    assertEquals(2, results.get(0).getInt(0));
    assertEquals(1.0d, results.get(0).getDouble(2), 1e-6);
  }

  @Test
  void testNonFiniteQueryVectorIsRejected() throws Exception {
    HoodieVectorSearchFunction function = function(row(1, 1.0f, 0.0f));
    function.open();

    assertThrows(
        IllegalArgumentException.class,
        () -> function.vectorSearch(1, query(Float.NaN, 0.0f)));
  }

  @Test
  void testDimensionMismatchFails() throws Exception {
    HoodieVectorSearchFunction function = function(row(1, 1.0f, 0.0f));
    function.open();

    assertThrows(
        IllegalArgumentException.class, () -> function.vectorSearch(2, query(1.0f, 0.0f, 0.0f)));
  }

  @Test
  void testAllZeroBinaryFloatQueryStaysOnFloatPath() throws Exception {
    HoodieVectorSearchFunction function = function(row(1, 1.0f, 0.0f), row(2, 0.0f, 1.0f));
    function.open();

    RowData query = GenericRowData.of(BinaryArrayData.fromPrimitiveArray(new float[] {0.0f, 0.0f}));
    List<RowData> results = new ArrayList<>(function.vectorSearch(2, query));

    assertEquals(2, results.size());
    assertEquals(0.0d, results.get(0).getDouble(2), 1e-9);
    assertEquals(0.0d, results.get(1).getDouble(2), 1e-9);
  }

  @Test
  void testEmptyQueryVectorFailsDimensionCheck() throws Exception {
    HoodieVectorSearchFunction function = function(row(1, 1.0f, 0.0f));
    function.open();

    assertThrows(
        IllegalArgumentException.class,
        () -> function.vectorSearch(1, query(new float[0])));
  }

  @Test
  void testReadFailureIsNotMaskedByCloseFailure() {
    FailingReadInputFormat input = new FailingReadInputFormat();
    HoodieVectorSearchFunction function =
        new HoodieVectorSearchFunction(
            () -> input, new Configuration(), TABLE_ROW_TYPE, SEARCH_COLUMN_INDEX);

    IOException exception = assertThrows(IOException.class, function::open);

    assertEquals("read failed", exception.getMessage());
    assertEquals(1, input.closeCalls);
    assertEquals(1, exception.getSuppressed().length);
    assertEquals("close failed", exception.getSuppressed()[0].getMessage());
  }

  @Test
  void testSnapshotFormatIsConstructedOnce() throws Exception {
    AtomicInteger constructions = new AtomicInteger();
    HoodieVectorSearchFunction function =
        new HoodieVectorSearchFunction(
            () -> {
              constructions.incrementAndGet();
              return new CollectionInputFormatAdapter<RowData>(
                  Arrays.asList(row(1, 1.0f, 0.0f)), InternalSerializers.create(TABLE_ROW_TYPE));
            },
            new Configuration(),
            TABLE_ROW_TYPE,
            SEARCH_COLUMN_INDEX);
    function.open();

    assertEquals(1, constructions.get());
  }

  @Test
  void testReaderCloseFailureOnLastSplitIsNotRetried() throws Exception {
    FailingCloseInputFormat input = new FailingCloseInputFormat();
    HoodieLookupTableReader reader =
        new HoodieLookupTableReader(() -> input, new Configuration());
    reader.open();

    assertNotNull(reader.read(null));
    assertThrows(IOException.class, () -> reader.read(null));
    assertEquals(1, input.closeCalls);

    reader.close();
    assertEquals(1, input.closeCalls);
  }

  @Test
  void testPartialOpenClosesSplitAndPreservesOriginalException() throws Exception {
    FailingOpenInputFormat input = new FailingOpenInputFormat();
    HoodieVectorSearchFunction function =
        new HoodieVectorSearchFunction(
            () -> input, new Configuration(), TABLE_ROW_TYPE, SEARCH_COLUMN_INDEX);

    IOException exception = assertThrows(IOException.class, function::open);

    assertEquals("open failed", exception.getMessage());
    assertEquals(1, input.closeCalls);
    assertEquals(1, exception.getSuppressed().length);
    assertEquals("close failed", exception.getSuppressed()[0].getMessage());
  }

  private static final class FailingReadInputFormat
      extends CollectionInputFormatAdapter<RowData> {
    private int closeCalls;

    private FailingReadInputFormat() {
      super(
          Collections.singletonList(row(1, 1.0f, 0.0f)),
          InternalSerializers.create(TABLE_ROW_TYPE));
    }

    @Override
    public RowData nextRecord(RowData reuse) throws IOException {
      throw new IOException("read failed");
    }

    @Override
    public void close() throws IOException {
      closeCalls++;
      throw new IOException("close failed");
    }
  }

  private static final class FailingCloseInputFormat
      extends CollectionInputFormatAdapter<RowData> {
    private int closeCalls;

    private FailingCloseInputFormat() {
      super(
          Collections.singletonList(row(1, 1.0f, 0.0f)),
          InternalSerializers.create(TABLE_ROW_TYPE));
    }

    @Override
    public void close() throws IOException {
      closeCalls++;
      throw new IOException("close failed");
    }
  }

  private static final class CountingInputFormat
      extends CollectionInputFormatAdapter<RowData> {
    private int splitCalls;
    private int openCalls;
    private int closeCalls;

    private CountingInputFormat(Collection<RowData> data) {
      super(data, InternalSerializers.create(TABLE_ROW_TYPE));
    }

    @Override
    public GenericInputSplit[] createInputSplits(int minNumSplits) throws IOException {
      splitCalls++;
      return super.createInputSplits(minNumSplits);
    }

    @Override
    public void open(GenericInputSplit split) throws IOException {
      openCalls++;
      super.open(split);
    }

    @Override
    public void close() throws IOException {
      closeCalls++;
      super.close();
    }
  }

  private static final class FailingOpenInputFormat
      extends CollectionInputFormatAdapter<RowData> {
    private int closeCalls;

    private FailingOpenInputFormat() {
      super(
          Collections.singletonList(row(1, 1.0f, 0.0f)),
          InternalSerializers.create(TABLE_ROW_TYPE));
    }

    @Override
    public void open(GenericInputSplit split) throws IOException {
      throw new IOException("open failed");
    }

    @Override
    public void close() throws IOException {
      closeCalls++;
      throw new IOException("close failed");
    }
  }

  private static HoodieVectorSearchFunction function(RowData... rows) {
    return function(TABLE_ROW_TYPE, rows);
  }

  private static HoodieVectorSearchFunction function(RowType rowType, RowData... rows) {
    List<RowData> data = Arrays.asList(rows);
    return new HoodieVectorSearchFunction(
        () ->
            (InputFormat<RowData, ?>)
                new CollectionInputFormatAdapter<RowData>(
                    data, InternalSerializers.create(rowType)),
        new Configuration(),
        rowType,
        SEARCH_COLUMN_INDEX);
  }

  private static RowData row(int id, float... vector) {
    return GenericRowData.of(id, new GenericArrayData(vector));
  }

  private static RowData doubleRow(int id, double... vector) {
    return GenericRowData.of(id, new GenericArrayData(vector));
  }

  private static RowData nullRow(int id) {
    return GenericRowData.of(id, null);
  }

  private static RowData query(float... vector) {
    return GenericRowData.of(new GenericArrayData(vector));
  }

  private static RowData doubleQuery(double... vector) {
    return GenericRowData.of(new GenericArrayData(vector));
  }
}
