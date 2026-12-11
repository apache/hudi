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

import org.apache.hudi.common.util.ValidationUtils;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.table.lookup.HoodieLookupTableReader;

import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.table.data.ArrayData;
import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.utils.JoinedRowData;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.table.functions.SpecializedFunction;
import org.apache.flink.table.runtime.typeutils.InternalSerializers;
import org.apache.flink.table.types.logical.ArrayType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.table.types.logical.RowType;

import javax.annotation.Nullable;

import java.io.IOException;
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
 * the top-K matches. Each task keeps its snapshot until it restarts and opens the reader again.
 * This exhaustive search is intended for small reference tables.
 *
 * <p>The returned rows have the projected table columns in table order followed by a {@code score}
 * column of type {@code DOUBLE}, which is the row type Flink derives for {@code VECTOR_SEARCH}.
 *
 * <p>Rows whose search column is null, contains a null element, or contains a non-finite value are
 * skipped. A zero-norm vector scores {@code 0.0}. A vector whose dimension differs from the query
 * dimension fails the search.
 */
@Slf4j
public class HoodieVectorSearchFunction extends HoodieVectorSearchFunctionAdapter implements SpecializedFunction {

  private static final long serialVersionUID = 1L;

  private final HoodieLookupTableReader tableReader;
  private final RowType tableRowType;
  private final int searchColumnIndex;
  private final boolean floatVector;
  private final ArrayData.ElementGetter queryElementGetter;

  private transient long snapshotRowCount;
  private transient RowData[] rows;
  private transient double[][] vectors;
  private transient double[] vectorNorms;

  static HoodieVectorSearchFunction create(
      HoodieLookupTableReader tableReader, RowType tableRowType, int searchColumnIndex) {
    return new HoodieVectorSearchFunction(tableReader, tableRowType, searchColumnIndex, null);
  }

  private HoodieVectorSearchFunction(
      HoodieLookupTableReader tableReader,
      RowType tableRowType,
      int searchColumnIndex,
      @Nullable ArrayData.ElementGetter queryElementGetter) {
    this.queryElementGetter = queryElementGetter;
    this.tableReader = tableReader;
    this.tableRowType = tableRowType;
    this.searchColumnIndex = searchColumnIndex;
    ArrayType searchType = (ArrayType) tableRowType.getTypeAt(searchColumnIndex);
    this.floatVector = searchType.getElementType().is(LogicalTypeRoot.FLOAT);
  }

  @Override
  public HoodieVectorSearchFunction specialize(SpecializedContext context) {
    // Flink specializes eval(topK, query) before wrapping the query in a one-field RowData.
    LogicalType queryType = context.getCallContext().getArgumentDataTypes().get(1).getLogicalType();
    LogicalType elementType = queryType instanceof ArrayType ? ((ArrayType) queryType).getElementType() : queryType;
    ArrayData.ElementGetter getter = elementType.is(LogicalTypeRoot.NULL)
        ? (array, pos) -> null : ArrayData.createElementGetter(elementType);
    return new HoodieVectorSearchFunction(tableReader, tableRowType, searchColumnIndex, getter);
  }

  @Override
  public void open(FunctionContext context) throws IOException {
    ValidationUtils.checkState(queryElementGetter != null,
        "Flink must specialize the vector search function with its query type before opening it");
    loadSnapshot();
  }

  @Override
  public Collection<RowData> vectorSearch(int topK, RowData queryData) throws IOException {
    try {
      ValidationUtils.checkState(rows != null, "open() must be called before vectorSearch()");
      if (snapshotRowCount == 0) {
        return Collections.emptyList();
      }
      return search(topK, decodeQuery(queryData));
    } catch (RuntimeException e) {
      throw new HoodieException("Hudi vector search failed", e);
    }
  }

  @Nullable
  private double[] decodeQuery(RowData queryData) {
    if (queryData == null || queryData.isNullAt(0)) {
      return null;
    }
    ArrayData array = queryData.getArray(0);
    double[] values = new double[array.size()];
    for (int i = 0; i < values.length; i++) {
      Object element = queryElementGetter.getElementOrNull(array, i);
      if (element == null) {
        return null;
      }
      values[i] = element instanceof DecimalData
          ? ((DecimalData) element).toBigDecimal().doubleValue() : ((Number) element).doubleValue();
    }
    return values;
  }

  /** Takes ownership of the decoded query array and scales it in place. */
  Collection<RowData> search(int topK, double[] query) {
    if (topK <= 0 || snapshotRowCount == 0 || query == null) {
      return Collections.emptyList();
    }
    double queryNorm = scaleInPlaceAndGetNorm(query);
    // A nonempty snapshot still validates the query even if all its reference vectors were skipped.
    if (rows.length == 0) {
      return Collections.emptyList();
    }

    int heapSize = Math.min(topK, rows.length);
    if (heapSize == 1) {
      return searchTop1(query, queryNorm);
    }
    PriorityQueue<Hit> top =
        new PriorityQueue<>(
            heapSize,
            Comparator.comparingDouble((Hit h) -> h.score)
                .thenComparingInt(h -> -h.index));
    for (int i = 0; i < vectors.length; i++) {
      double score = cosine(query, queryNorm, vectors[i], vectorNorms[i]);
      if (top.size() < heapSize) {
        top.add(new Hit(i, score));
      } else if (Double.compare(score, top.element().score) > 0) {
        top.poll();
        top.add(new Hit(i, score));
      }
    }

    List<Hit> hits = new ArrayList<>(top);
    hits.sort(
        Comparator.comparingDouble((Hit h) -> h.score).reversed().thenComparingInt(h -> h.index));
    List<RowData> results = new ArrayList<>(hits.size());
    for (Hit hit : hits) {
      results.add(resultRow(hit.index, hit.score));
    }
    return results;
  }

  private Collection<RowData> searchTop1(double[] query, double queryNorm) {
    int bestIndex = 0;
    double bestScore = cosine(query, queryNorm, vectors[0], vectorNorms[0]);
    for (int i = 1; i < vectors.length; i++) {
      double score = cosine(query, queryNorm, vectors[i], vectorNorms[i]);
      if (Double.compare(score, bestScore) > 0) {
        bestIndex = i;
        bestScore = score;
      }
    }
    return Collections.singletonList(resultRow(bestIndex, bestScore));
  }

  private RowData resultRow(int index, double score) {
    return new JoinedRowData(rows[index], GenericRowData.of(score));
  }

  @Override
  public void close() {
    this.rows = null;
    this.vectors = null;
    this.vectorNorms = null;
  }

  void loadSnapshot() throws IOException {
    List<RowData> loadedRows = new ArrayList<>();
    List<double[]> loadedVectors = new ArrayList<>();
    List<Double> loadedNorms = new ArrayList<>();
    TypeSerializer<RowData> serializer = InternalSerializers.create(tableRowType);
    long rowCount = 0;
    try (HoodieLookupTableReader reader = tableReader) {
      reader.open();
      RowData record;
      while ((record = reader.read(null)) != null) {
        rowCount++;
        double[] vector = toVector(record);
        if (vector == null) {
          continue;
        }
        loadedRows.add(serializer.copy(record));
        loadedNorms.add(scaleInPlaceAndGetNorm(vector));
        loadedVectors.add(vector);
      }
    }

    this.snapshotRowCount = rowCount;
    this.rows = loadedRows.toArray(new RowData[0]);
    this.vectors = loadedVectors.toArray(new double[0][]);
    this.vectorNorms = new double[loadedNorms.size()];
    for (int i = 0; i < loadedNorms.size(); i++) {
      this.vectorNorms[i] = loadedNorms.get(i);
    }
    log.info("Cached {} of {} snapshot rows for exact vector search", rows.length, snapshotRowCount);
  }

  private double[] toVector(RowData row) {
    if (row.isNullAt(searchColumnIndex)) {
      return null;
    }
    ArrayData array = row.getArray(searchColumnIndex);
    double[] vector = new double[array.size()];
    for (int i = 0; i < vector.length; i++) {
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

  /** Scales by the largest magnitude to avoid overflow and returns the L2 norm of the scaled vector. */
  private static double scaleInPlaceAndGetNorm(double[] vector) {
    double scale = 0.0d;
    for (double value : vector) {
      scale = Math.max(scale, Math.abs(value));
    }
    ValidationUtils.checkArgument(Double.isFinite(scale), "Query vector contains a non-finite value");
    if (scale == 0.0d) {
      return 0.0d;
    }
    double sum = 0.0d;
    for (int i = 0; i < vector.length; i++) {
      double scaled = vector[i] / scale;
      vector[i] = scaled;
      sum += scaled * scaled;
    }
    return Math.sqrt(sum);
  }

  private static double cosine(double[] left, double leftNorm, double[] right, double rightNorm) {
    ValidationUtils.checkArgument(left.length == right.length, () -> String.format(
        "Vector dimension mismatch: the query has %d dimensions but the reference vector has %d",
        left.length, right.length));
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

  private static final class Hit {
    private final int index;
    private final double score;

    private Hit(int index, double score) {
      this.index = index;
      this.score = score;
    }
  }
}
