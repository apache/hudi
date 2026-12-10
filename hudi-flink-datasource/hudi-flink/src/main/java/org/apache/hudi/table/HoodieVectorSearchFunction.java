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

import org.apache.hudi.common.function.SerializableSupplier;
import org.apache.hudi.common.vector.HoodieVectorSearchAlgorithm;
import org.apache.hudi.table.lookup.HoodieLookupTableReader;

import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.common.io.InputFormat;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.io.InputSplit;
import org.apache.flink.table.data.ArrayData;
import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.GenericArrayData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.binary.BinaryArrayData;
import org.apache.flink.table.runtime.typeutils.InternalSerializers;
import org.apache.flink.table.types.logical.ArrayType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.table.types.logical.RowType;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.Serializable;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.PriorityQueue;

/**
 * Synchronous exact vector search over a Hudi table snapshot.
 *
 * <p>The function reads the table once when it is opened and keeps the reference rows in memory.
 * Every {@link #vectorSearch(int, RowData)} call scores those rows by cosine similarity and returns
 * the top-K matches. This is intended for small reference tables; it does not use an index.
 *
 * <p>The returned rows have the projected table columns in table order followed by a {@code score}
 * column of type {@code DOUBLE}, which is the row type Flink derives for {@code VECTOR_SEARCH}.
 *
 * <p>Rows whose search column is null, contains a null element, or contains a non-finite value are
 * skipped. A zero-norm vector scores {@code 0.0}. A vector whose dimension differs from the query
 * dimension fails the search.
 *
 * <p>This class has no Flink 2.2 vector search API dependency; the version-specific module wraps it
 * in a {@code VectorSearchFunction}.
 */
@Slf4j
public class HoodieVectorSearchFunction
    implements HoodieVectorSearchAlgorithm, Serializable {

  private static final long serialVersionUID = 1L;

  private final SerializableSupplier<InputFormat<RowData, ?>> snapshotReader;
  private final Configuration conf;
  private final RowType tableRowType;
  private final int searchColumnIndex;
  private final boolean floatVector;
  private final List<InputSplit> inputSplits;

  private transient Object[][] rows;
  private transient double[][] vectors;
  private transient double[] vectorNorms;
  private transient RowData.FieldGetter[] fieldGetters;

  public HoodieVectorSearchFunction(
      SerializableSupplier<InputFormat<RowData, ?>> snapshotReader,
      Configuration conf,
      RowType tableRowType,
      int searchColumnIndex) {
    this(snapshotReader, conf, tableRowType, searchColumnIndex, null);
  }

  public HoodieVectorSearchFunction(
      SerializableSupplier<InputFormat<RowData, ?>> snapshotReader,
      Configuration conf,
      RowType tableRowType,
      int searchColumnIndex,
      @Nullable List<InputSplit> inputSplits) {
    this.snapshotReader = snapshotReader;
    this.conf = conf;
    this.tableRowType = tableRowType;
    this.searchColumnIndex = searchColumnIndex;
    this.floatVector = resolveFloatVector(tableRowType, searchColumnIndex);
    this.inputSplits = inputSplits;
  }

  public void open() throws Exception {
    this.fieldGetters = new RowData.FieldGetter[tableRowType.getFieldCount()];
    for (int i = 0; i < fieldGetters.length; i++) {
      fieldGetters[i] = RowData.createFieldGetter(tableRowType.getTypeAt(i), i);
    }
    loadSnapshot();
  }

  @Override
  public Collection<?> vectorSearch(int topK, Object queryData) throws Exception {
    if (!(queryData instanceof RowData)) {
      throw new IllegalArgumentException("Query data must be a Flink RowData");
    }
    return vectorSearch(topK, (RowData) queryData);
  }

  public Collection<RowData> vectorSearch(int topK, RowData queryData) throws IOException {
    if (rows == null) {
      throw new IllegalStateException("open() must be called before vectorSearch()");
    }
    if (topK <= 0 || rows.length == 0 || queryData == null || queryData.isNullAt(0)) {
      return Collections.emptyList();
    }

    ArrayData queryArray = queryData.getArray(0);
    if (queryArray == null) {
      return Collections.emptyList();
    }
    double[] query = toQueryVector(queryArray);
    if (query == null) {
      return Collections.emptyList();
    }
    validateQueryDimension(query);
    query = normalize(query);
    double queryNorm = norm(query);

    int heapSize = Math.min(topK, rows.length);
    PriorityQueue<Hit> top =
        new PriorityQueue<>(
            heapSize,
            Comparator.comparingDouble((Hit h) -> h.score)
                .thenComparingInt(h -> -h.index));
    for (int i = 0; i < vectors.length; i++) {
      double[] vector = vectors[i];
      if (vector == null) {
        continue;
      }
      if (vector.length != query.length) {
        throw new IllegalArgumentException(
            String.format(
                "Vector dimension mismatch: the query has %d dimensions but row %d has %d",
                query.length, i, vector.length));
      }
      double score = cosine(query, queryNorm, vector, vectorNorms[i]);
      if (!Double.isFinite(score)) {
        continue;
      }
      if (top.size() < heapSize) {
        top.add(new Hit(i, score));
      } else if (top.peek() != null && top.peek().score < score) {
        top.poll();
        top.add(new Hit(i, score));
      }
    }

    List<Hit> hits = new ArrayList<>(top);
    hits.sort(
        Comparator.comparingDouble((Hit h) -> h.score).reversed().thenComparingInt(h -> h.index));
    List<RowData> results = new ArrayList<>(hits.size());
    for (Hit hit : hits) {
      results.add(toResultRow(hit.index, hit.score));
    }
    return results;
  }

  public void close() {
    this.rows = null;
    this.vectors = null;
    this.vectorNorms = null;
    this.fieldGetters = null;
  }

  private void loadSnapshot() throws IOException {
    List<Object[]> loadedRows = new ArrayList<>();
    List<double[]> loadedVectors = new ArrayList<>();
    List<Double> loadedNorms = new ArrayList<>();
    TypeSerializer<RowData> serializer = InternalSerializers.create(tableRowType);
    try (HoodieLookupTableReader reader =
        new HoodieLookupTableReader(snapshotReader, conf, inputSplits)) {
      reader.open();
      RowData record;
      while ((record = reader.read(null)) != null) {
        RowData copied = serializer.copy(record);
        Object[] values = new Object[fieldGetters.length];
        for (int i = 0; i < fieldGetters.length; i++) {
          values[i] = fieldGetters[i].getFieldOrNull(copied);
        }
        loadedRows.add(values);
        double[] vector = toVector(copied);
        if (vector != null) {
          vector = normalize(vector);
        }
        loadedVectors.add(vector);
        loadedNorms.add(vector == null ? 0.0d : norm(vector));
      }
    }

    this.rows = loadedRows.toArray(new Object[0][]);
    this.vectors = loadedVectors.toArray(new double[0][]);
    this.vectorNorms = new double[loadedNorms.size()];
    for (int i = 0; i < loadedNorms.size(); i++) {
      this.vectorNorms[i] = loadedNorms.get(i);
    }
    log.info("Loaded {} row(s) for exact vector search", this.rows.length);
  }

  private void validateQueryDimension(double[] query) {
    if (query.length == 0) {
      for (double[] vector : vectors) {
        if (vector != null && vector.length != 0) {
          throw new IllegalArgumentException(
              String.format(
                  "Vector dimension mismatch: the query has 0 dimensions but the reference table has %d",
                  vector.length));
        }
      }
    }
  }

  private RowData toResultRow(int rowIndex, double score) {
    Object[] values = rows[rowIndex];
    GenericRowData row = new GenericRowData(values.length + 1);
    for (int i = 0; i < values.length; i++) {
      row.setField(i, values[i]);
    }
    row.setField(values.length, score);
    return row;
  }

  private double[] toVector(RowData row) {
    if (row.isNullAt(searchColumnIndex)) {
      return null;
    }
    ArrayData array = row.getArray(searchColumnIndex);
    return array == null ? null : toVector(array);
  }

  private double[] toVector(ArrayData array) {
    int size = array.size();
    if (size == 0) {
      return new double[0];
    }
    double[] vector = new double[size];
    for (int i = 0; i < size; i++) {
      if (array.isNullAt(i)) {
        return null;
      }
      double value = floatVector ? array.getFloat(i) : array.getDouble(i);
      if (!Double.isFinite(value)) {
        return null;
      }
      vector[i] = value;
    }
    return vector;
  }

  /**
   * Converts the query array using its actual element representation. A SQL literal such as
   * {@code ARRAY[0.0, 1.0]} is DECIMAL even when the search column is ARRAY&lt;FLOAT&gt;.
   */
  @Nullable
  private double[] toQueryVector(ArrayData array) {
    int size = array.size();
    if (size == 0) {
      return new double[0];
    }
    if (array instanceof GenericArrayData) {
      Object[] boxed = ((GenericArrayData) array).toObjectArray();
      double[] vector = new double[size];
      for (int i = 0; i < size; i++) {
        if (array.isNullAt(i)) {
          return null;
        }
        Double converted = toDouble(boxed[i]);
        if (converted == null || !Double.isFinite(converted)) {
          throw new IllegalArgumentException("Query vector contains an unsupported or non-finite value");
        }
        vector[i] = converted;
      }
      return vector;
    }
    if (array instanceof BinaryArrayData) {
      return toBinaryQueryVector((BinaryArrayData) array);
    }

    double[] vector = new double[size];
    for (int i = 0; i < size; i++) {
      if (array.isNullAt(i)) {
        return null;
      }
      double value = floatVector ? array.getFloat(i) : array.getDouble(i);
      if (!Double.isFinite(value)) {
        throw new IllegalArgumentException("Query vector contains a non-finite value");
      }
      vector[i] = value;
    }
    return vector;
  }

  /**
   * Flink 2.2 does not pass the query column's logical type to {@code VectorSearchFunction}; the
   * query reaches the function as an {@link ArrayData}. Decode a binary query from its element
   * width, which is the only layout information carried by the value: 4 bytes is FLOAT, 8 bytes is
   * DOUBLE for a DOUBLE search column or an unscaled DECIMAL for a FLOAT search column, and 16
   * bytes is a wide DECIMAL.
   */
  private double[] toBinaryQueryVector(BinaryArrayData array) {
    int size = array.size();
    int header = BinaryArrayData.calculateHeaderInBytes(size);
    int elementWidth = (array.getSizeInBytes() - header) / size;
    double[] vector = new double[size];
    for (int i = 0; i < size; i++) {
      if (array.isNullAt(i)) {
        return null;
      }
      double value;
      if (elementWidth == Float.BYTES) {
        value = array.getFloat(i);
      } else if (elementWidth == Long.BYTES) {
        value = floatVector ? (double) array.getLong(i) : array.getDouble(i);
      } else if (elementWidth == 2 * Long.BYTES) {
        value = array.getDecimal(i, 38, 0).toBigDecimal().doubleValue();
      } else {
        throw new IllegalArgumentException(
            "Unsupported query vector element width: " + elementWidth);
      }
      if (!Double.isFinite(value)) {
        throw new IllegalArgumentException("Query vector contains a non-finite value");
      }
      vector[i] = value;
    }
    return vector;
  }

  @Nullable
  private static Double toDouble(Object value) {
    if (value instanceof Number) {
      return ((Number) value).doubleValue();
    }
    if (value instanceof DecimalData) {
      return ((DecimalData) value).toBigDecimal().doubleValue();
    }
    if (value instanceof BigDecimal) {
      return ((BigDecimal) value).doubleValue();
    }
    return null;
  }

  private static double norm(double[] vector) {
    double sum = 0.0d;
    for (double value : vector) {
      sum += value * value;
    }
    return Math.sqrt(sum);
  }

  private static double[] normalize(double[] vector) {
    double scale = 0.0d;
    for (double value : vector) {
      scale = Math.max(scale, Math.abs(value));
    }
    if (scale == 0.0d) {
      return vector;
    }
    double[] normalized = new double[vector.length];
    for (int i = 0; i < vector.length; i++) {
      normalized[i] = vector[i] / scale;
    }
    return normalized;
  }

  private static double cosine(double[] left, double leftNorm, double[] right, double rightNorm) {
    if (leftNorm == 0.0d || rightNorm == 0.0d) {
      return 0.0d;
    }
    double dot = 0.0d;
    for (int i = 0; i < left.length; i++) {
      dot += left[i] * right[i];
    }
    double similarity = dot / (leftNorm * rightNorm);
    return Math.max(-1.0d, Math.min(1.0d, similarity));
  }

  private static boolean resolveFloatVector(RowType rowType, int searchColumnIndex) {
    if (searchColumnIndex < 0 || searchColumnIndex >= rowType.getFieldCount()) {
      throw new IllegalArgumentException(
          "Search column index " + searchColumnIndex + " is out of range for " + rowType);
    }
    LogicalType searchType = rowType.getTypeAt(searchColumnIndex);
    if (!(searchType instanceof ArrayType)) {
      throw new IllegalArgumentException("Search column must be an ARRAY but was " + searchType);
    }
    LogicalType elementType = ((ArrayType) searchType).getElementType();
    if (elementType.is(LogicalTypeRoot.FLOAT)) {
      return true;
    }
    if (elementType.is(LogicalTypeRoot.DOUBLE)) {
      return false;
    }
    throw new IllegalArgumentException(
        "Search column element type must be FLOAT or DOUBLE but was " + elementType);
  }

  private static final class Hit {
    private final int index;
    private final double score;

    private Hit(int index, double score) {
      this.index = index;
      this.score = score;
    }
  }
}
