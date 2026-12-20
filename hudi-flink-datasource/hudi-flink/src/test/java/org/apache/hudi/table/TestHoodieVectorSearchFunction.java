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
import org.apache.hudi.util.InputFormats;

import org.apache.flink.api.common.io.InputFormat;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.io.GenericInputSplit;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.GenericArrayData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.binary.BinaryArrayData;
import org.apache.flink.table.runtime.typeutils.InternalSerializers;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.InstantiationUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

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
  void testSerializedEmptySnapshotReturnsNoRows() throws Exception {
    HoodieVectorSearchFunction function = function(InputFormats.EMPTY_INPUT_FORMAT, TABLE_ROW_TYPE);
    function = InstantiationUtil.clone(function);
    function.loadSnapshot();

    RowData queryRow = mock(RowData.class);
    assertTrue(function.vectorSearch(5, queryRow).isEmpty());
    verifyNoInteractions(queryRow);
    assertTrue(function.search(5, query(Double.NaN)).isEmpty());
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
    function.loadSnapshot();

    List<RowData> results = new ArrayList<>(function.search(3, query(1.0f, 0.0f)));

    assertEquals(3, results.size());
    assertEquals(1, results.get(0).getInt(0));
    assertEquals(2, results.get(1).getInt(0));
    assertEquals(3, results.get(2).getInt(0));
    assertEquals(1.0d, results.get(0).getDouble(2), 1e-6);
    assertEquals(3, results.get(0).getArity());
    assertTrue(results.get(0).getDouble(2) > results.get(1).getDouble(2));
    assertTrue(results.get(1).getDouble(2) > results.get(2).getDouble(2));
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 2})
  void testPositiveZeroRanksAheadOfNegativeZero(int topK) throws Exception {
    // The first score underflows to -0.0 when divided by sqrt(5); the second is +0.0.
    HoodieVectorSearchFunction function = function(DOUBLE_ROW_TYPE,
        doubleRow(1, -Double.MIN_VALUE, 1, 1, 1, 1, 1),
        doubleRow(2, 0, 1, 1, 1, 1, 1));
    function.loadSnapshot();

    RowData best = function.search(topK, query(1, 0, 0, 0, 0, 0)).iterator().next();
    assertEquals(2, best.getInt(0));
  }

  @Test
  void testTopKKeepsEarlierRowsForTiedScores() throws Exception {
    HoodieVectorSearchFunction function = function(row(1, 0.0f), row(2, 0.0f), row(3, 0.0f), row(4, 1.0f));
    function.loadSnapshot();

    List<RowData> hits = new ArrayList<>(function.search(3, query(1.0d)));
    assertEquals(4, hits.get(0).getInt(0));
    assertEquals(1, hits.get(1).getInt(0));
    assertEquals(2, hits.get(2).getInt(0));
  }

  @Test
  void testTopOneKeepsEarlierRowForEqualNegativeScores() throws Exception {
    HoodieVectorSearchFunction function = function(row(1, -1.0f), row(2, -2.0f));
    function.loadSnapshot();

    Collection<RowData> hits = function.search(1, query(1.0d));
    assertEquals(1, hits.size());
    RowData best = hits.iterator().next();
    assertEquals(1, best.getInt(0));
    assertEquals(-1.0d, best.getDouble(2));
  }

  @ParameterizedTest
  @ValueSource(doubles = {Double.MAX_VALUE, Double.MIN_VALUE})
  void testExtremeFiniteDoubleVectors(double magnitude) throws Exception {
    HoodieVectorSearchFunction function =
        function(
            DOUBLE_ROW_TYPE,
            doubleRow(1, magnitude, magnitude),
            doubleRow(2, magnitude, 0.0d));
    function.loadSnapshot();

    List<RowData> results =
        new ArrayList<>(
            function.search(2, query(magnitude, 0.0d)));

    assertEquals(2, results.size());
    assertEquals(2, results.get(0).getInt(0));
    assertEquals(1, results.get(1).getInt(0));
    assertEquals(magnitude, results.get(0).getArray(1).getDouble(0));
    assertEquals(1.0d, results.get(0).getDouble(2), 1e-9);
    assertEquals(1.0d / Math.sqrt(2.0d), results.get(1).getDouble(2), 1e-9);
  }

  @Test
  void testSnapshotLoadedOnceAndReusedForQueries() throws Exception {
    float[] embedding = {1.0f, 0.0f};
    CountingInputFormat input =
        new CountingInputFormat(
            Arrays.asList(row(1, embedding), row(2, 0.0f, 1.0f)));
    HoodieVectorSearchFunction function = function(input, TABLE_ROW_TYPE);
    assertEquals(0, input.splitCalls);
    function.loadSnapshot();
    embedding[0] = -1.0f; // Mutating the input must not change the cached result row.

    List<RowData> first =
        new ArrayList<>(function.search(1, query(1.0f, 0.0f)));
    List<RowData> second =
        new ArrayList<>(function.search(1, query(0.0f, 1.0f)));

    assertEquals(1, input.splitCalls);
    assertEquals(1, input.openCalls);
    assertEquals(1, input.closeCalls);
    assertEquals(1, first.get(0).getInt(0));
    assertTrue(first.get(0).getArray(1) instanceof BinaryArrayData);
    assertEquals(1.0f, first.get(0).getArray(1).getFloat(0));
    assertEquals(2, second.get(0).getInt(0));
  }

  @Test
  void testTopKLargerThanTableReturnsAllNonNullVectors() throws Exception {
    HoodieVectorSearchFunction function =
        function(row(1, 1.0f, 0.0f), nullRow(2), row(3, 0.0f, 1.0f));
    function.loadSnapshot();

    List<RowData> results = new ArrayList<>(function.search(5, query(1.0f, 0.0f)));

    assertEquals(2, results.size());
    assertEquals(1, results.get(0).getInt(0));
    assertEquals(3, results.get(1).getInt(0));
  }

  @Test
  void testZeroVectorScoresZero() throws Exception {
    HoodieVectorSearchFunction function = function(row(1, 0.0f, 0.0f), row(2, 1.0f, 0.0f));
    function.loadSnapshot();

    List<RowData> results = new ArrayList<>(function.search(2, query(1.0f, 0.0f)));

    assertEquals(2, results.size());
    assertEquals(2, results.get(0).getInt(0));
    assertEquals(0.0d, results.get(1).getDouble(2), 1e-6);
  }

  @Test
  void testNonFiniteReferenceVectorIsSkippedBeforeExactMatch() throws Exception {
    HoodieVectorSearchFunction function =
        function(row(1, Float.NaN, 0.0f), row(2, 1.0f, 0.0f));
    function.loadSnapshot();

    List<RowData> results = new ArrayList<>(function.search(1, query(1.0f, 0.0f)));

    assertEquals(1, results.size());
    assertEquals(2, results.get(0).getInt(0));
    assertEquals(1.0d, results.get(0).getDouble(2), 1e-6);
  }

  @Test
  void testNonFiniteQueryVectorIsRejected() throws Exception {
    HoodieVectorSearchFunction function = function(row(1, 1.0f, 0.0f));
    function.loadSnapshot();

    assertThrows(
        IllegalArgumentException.class,
        () -> function.search(1, query(Float.NaN, 0.0f)));
  }

  @Test
  void testAllInvalidReferenceVectorsStillValidateQuery() throws Exception {
    RowData skipped = mock(RowData.class, delegatesTo(nullRow(1)));
    HoodieVectorSearchFunction function = function(skipped,
        GenericRowData.of(2, new GenericArrayData(new Float[] {1.0f, null})),
        row(3, Float.POSITIVE_INFINITY));
    function.loadSnapshot();

    verify(skipped, never()).getInt(0); // The ID of an ineligible row need not be copied.
    assertTrue(function.search(1, query(1.0d)).isEmpty());
    assertThrows(IllegalArgumentException.class, () -> function.search(1, query(Double.NaN)));
  }

  @Test
  void testDimensionMismatchFails() throws Exception {
    HoodieVectorSearchFunction function = function(row(1, 1.0f, 0.0f), row(2, 1.0f));
    function.loadSnapshot();

    assertThrows(IllegalArgumentException.class, () -> function.search(2, query(1.0f, 0.0f, 0.0f)));
    assertThrows(IllegalArgumentException.class, () -> function.search(1, query()));
    // An exact first match must not hide a dimension mismatch in a later row.
    assertThrows(IllegalArgumentException.class, () -> function.search(1, query(1.0f, 0.0f)));
  }

  @Test
  void testReadFailureIsNotMaskedByCloseFailure() throws Exception {
    FailingCloseInputFormat input = new FailingReadInputFormat();
    HoodieVectorSearchFunction function = function(input, TABLE_ROW_TYPE);

    IOException exception = assertThrows(IOException.class, function::loadSnapshot);

    assertEquals("read failed", exception.getMessage());
    assertEquals(1, input.closeCalls);
    assertEquals(1, exception.getSuppressed().length);
    Throwable splitClose = exception.getSuppressed()[0];
    assertEquals("close failed", splitClose.getMessage());
    assertEquals(1, splitClose.getSuppressed().length);
    assertEquals("format close failed", splitClose.getSuppressed()[0].getMessage());
  }

  @Test
  void testCloseFailureOnLastSplitIsNotRetried() throws Exception {
    FailingCloseInputFormat input = new FailingCloseInputFormat();
    HoodieVectorSearchFunction function = function(input, TABLE_ROW_TYPE);

    IOException error = assertThrows(IOException.class, function::loadSnapshot);
    assertEquals("close failed", error.getMessage());
    function.close();
    assertEquals(1, input.closeCalls);
  }

  private static final class FailingReadInputFormat extends FailingCloseInputFormat {

    @Override
    public RowData nextRecord(RowData reuse) throws IOException {
      throw new IOException("read failed");
    }

    @Override
    public void closeInputFormat() throws IOException {
      throw new IOException("format close failed");
    }
  }

  private static class FailingCloseInputFormat extends CollectionInputFormatAdapter<RowData> {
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

  private static HoodieVectorSearchFunction function(RowData... rows) {
    return function(TABLE_ROW_TYPE, rows);
  }

  private static HoodieVectorSearchFunction function(RowType rowType, RowData... rows) {
    List<RowData> data = Arrays.asList(rows);
    return function(new CollectionInputFormatAdapter<RowData>(data, InternalSerializers.create(rowType)), rowType);
  }

  private static HoodieVectorSearchFunction function(InputFormat<RowData, ?> input, RowType rowType) {
    return HoodieVectorSearchFunction.create(new HoodieLookupTableReader(() -> input, new Configuration()), rowType, SEARCH_COLUMN_INDEX);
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

  private static double[] query(double... vector) {
    return vector;
  }
}
