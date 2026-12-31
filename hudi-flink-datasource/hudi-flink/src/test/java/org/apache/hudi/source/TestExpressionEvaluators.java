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

package org.apache.hudi.source;

import org.apache.hudi.source.stats.ColumnStats;
import org.apache.hudi.utils.TestData;

import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.expressions.CallExpression;
import org.apache.flink.table.expressions.FieldReferenceExpression;
import org.apache.flink.table.expressions.ResolvedExpression;
import org.apache.flink.table.expressions.ValueLiteralExpression;
import org.apache.flink.table.functions.BuiltInFunctionDefinition;
import org.apache.flink.table.functions.BuiltInFunctionDefinitions;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.RowType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.apache.hudi.source.ExpressionEvaluators.fromExpression;
import static org.apache.hudi.source.prune.ColumnStatsProbe.convertColumnStats;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Test cases for {@link org.apache.hudi.source.ExpressionEvaluators.Evaluator}.
 */
public class TestExpressionEvaluators {
  private static final DataType ROW_DATA_TYPE = DataTypes.ROW(
      DataTypes.FIELD("f_tinyint", DataTypes.TINYINT()),
      DataTypes.FIELD("f_smallint", DataTypes.SMALLINT()),
      DataTypes.FIELD("f_int", DataTypes.INT()),
      DataTypes.FIELD("f_long", DataTypes.BIGINT()),
      DataTypes.FIELD("f_float", DataTypes.FLOAT()),
      DataTypes.FIELD("f_double", DataTypes.DOUBLE()),
      DataTypes.FIELD("f_boolean", DataTypes.BOOLEAN()),
      DataTypes.FIELD("f_decimal", DataTypes.DECIMAL(10, 2)),
      DataTypes.FIELD("f_bytes", DataTypes.VARBINARY(10)),
      DataTypes.FIELD("f_string", DataTypes.VARCHAR(10)),
      DataTypes.FIELD("f_time", DataTypes.TIME(3)),
      DataTypes.FIELD("f_date", DataTypes.DATE()),
      DataTypes.FIELD("f_timestamp", DataTypes.TIMESTAMP(3))
  ).notNull();
  private static final DataType INDEX_ROW_DATA_TYPE = DataTypes.ROW(
      DataTypes.FIELD("file_name", DataTypes.STRING()),
      DataTypes.FIELD("value_cnt", DataTypes.BIGINT()),
      DataTypes.FIELD("f_int_min", DataTypes.INT()),
      DataTypes.FIELD("f_int_max", DataTypes.INT()),
      DataTypes.FIELD("f_int_null_cnt", DataTypes.BIGINT()),
      DataTypes.FIELD("f_string_min", DataTypes.VARCHAR(10)),
      DataTypes.FIELD("f_string_max", DataTypes.VARCHAR(10)),
      DataTypes.FIELD("f_string_null_cnt", DataTypes.BIGINT()),
      DataTypes.FIELD("f_timestamp_min", DataTypes.TIMESTAMP(3)),
      DataTypes.FIELD("f_timestamp_max", DataTypes.TIMESTAMP(3)),
      DataTypes.FIELD("f_timestamp_null_cnt", DataTypes.BIGINT())
  ).notNull();

  private static final RowType INDEX_ROW_TYPE = (RowType) INDEX_ROW_DATA_TYPE.getLogicalType();

  @Test
  void testEqualTo() {
    ExpressionEvaluators.EqualTo equalTo = ExpressionEvaluators.EqualTo.getInstance();
    FieldReferenceExpression rExpr = new FieldReferenceExpression("f_int", DataTypes.INT(), 2, 2);
    ValueLiteralExpression vExpr = new ValueLiteralExpression(12);

    equalTo.bindVal(vExpr)
        .bindFieldReference(rExpr);
    RowData indexRow1 = intIndexRow(11, 13);
    Map<String, ColumnStats> stats1 = convertColumnStats(indexRow1, queryFields(2));
    assertTrue(equalTo.eval(stats1), "11 < 12 < 13");

    RowData indexRow2 = intIndexRow(12, 13);
    Map<String, ColumnStats> stats2 = convertColumnStats(indexRow2, queryFields(2));
    assertTrue(equalTo.eval(stats2), "12 <= 12 < 13");

    RowData indexRow3 = intIndexRow(11, 12);
    Map<String, ColumnStats> stats3 = convertColumnStats(indexRow3, queryFields(2));
    assertTrue(equalTo.eval(stats3), "11 < 12 <= 12");

    RowData indexRow4 = intIndexRow(10, 11);
    Map<String, ColumnStats> stats4 = convertColumnStats(indexRow4, queryFields(2));
    assertFalse(equalTo.eval(stats4), "11 < 12");

    RowData indexRow5 = intIndexRow(13, 14);
    Map<String, ColumnStats> stats5 = convertColumnStats(indexRow5, queryFields(2));
    assertFalse(equalTo.eval(stats5), "12 < 13");

    RowData indexRow6 = intIndexRow(null, null);
    Map<String, ColumnStats> stats6 = convertColumnStats(indexRow6, queryFields(2));
    assertFalse(equalTo.eval(stats6), "12 <> null");

    equalTo.bindVal(new ValueLiteralExpression(null, DataTypes.INT()));
    assertFalse(equalTo.eval(stats1), "It is not possible to test for NULL values with '=' operator");
  }

  @Test
  void testNotEqualTo() {
    ExpressionEvaluators.NotEqualTo notEqualTo = ExpressionEvaluators.NotEqualTo.getInstance();
    FieldReferenceExpression rExpr = new FieldReferenceExpression("f_int", DataTypes.INT(), 2, 2);
    ValueLiteralExpression vExpr = new ValueLiteralExpression(12);

    RowData indexRow1 = intIndexRow(11, 13);
    notEqualTo.bindVal(vExpr)
        .bindFieldReference(rExpr);
    Map<String, ColumnStats> stats1 = convertColumnStats(indexRow1, queryFields(2));
    assertTrue(notEqualTo.eval(stats1), "11 <> 12 && 12 <> 13");

    RowData indexRow2 = intIndexRow(12, 13);
    Map<String, ColumnStats> stats2 = convertColumnStats(indexRow2, queryFields(2));
    assertTrue(notEqualTo.eval(stats2), "12 <> 13");

    RowData indexRow3 = intIndexRow(11, 12);
    Map<String, ColumnStats> stats3 = convertColumnStats(indexRow3, queryFields(2));
    assertTrue(notEqualTo.eval(stats3), "11 <> 12");

    RowData indexRow4 = intIndexRow(10, 11);
    Map<String, ColumnStats> stats4 = convertColumnStats(indexRow4, queryFields(2));
    assertTrue(notEqualTo.eval(stats4), "10 <> 12 and 11 < 12");

    RowData indexRow5 = intIndexRow(13, 14);
    Map<String, ColumnStats> stats5 = convertColumnStats(indexRow5, queryFields(2));
    assertTrue(notEqualTo.eval(stats5), "12 <> 13 and 12 <> 14");

    RowData indexRow6 = intIndexRow(null, null);
    Map<String, ColumnStats> stats6 = convertColumnStats(indexRow6, queryFields(2));
    assertFalse(notEqualTo.eval(stats6), "12 <> null");

    RowData indexRow7 = intIndexRow(12, 12);
    Map<String, ColumnStats> stats7 = convertColumnStats(indexRow7, queryFields(2));
    assertFalse(notEqualTo.eval(stats7), "12 == 12 == 12");

    notEqualTo.bindVal(new ValueLiteralExpression(null, DataTypes.INT()));
    assertFalse(notEqualTo.eval(stats1), "It is not possible to test for NULL values with '<>' operator");
  }

  @Test
  void testIsNull() {
    ExpressionEvaluators.IsNull isNull = ExpressionEvaluators.IsNull.getInstance();
    FieldReferenceExpression rExpr = new FieldReferenceExpression("f_int", DataTypes.INT(), 2, 2);

    RowData indexRow1 = intIndexRow(11, 13);
    isNull.bindFieldReference(rExpr);
    Map<String, ColumnStats> stats1 = convertColumnStats(indexRow1, queryFields(2));
    assertTrue(isNull.eval(stats1), "2 nulls");

    RowData indexRow2 = intIndexRow(12, 13, 0L);
    Map<String, ColumnStats> stats2 = convertColumnStats(indexRow2, queryFields(2));
    assertFalse(isNull.eval(stats2), "0 nulls");
  }

  @Test
  void testIsNotNull() {
    ExpressionEvaluators.IsNotNull isNotNull = ExpressionEvaluators.IsNotNull.getInstance();
    FieldReferenceExpression rExpr = new FieldReferenceExpression("f_int", DataTypes.INT(), 2, 2);

    RowData indexRow1 = intIndexRow(11, 13);
    isNotNull.bindFieldReference(rExpr);
    Map<String, ColumnStats> stats1 = convertColumnStats(indexRow1, queryFields(2));
    assertTrue(isNotNull.eval(stats1), "min 11 is not null");

    RowData indexRow2 = intIndexRow(null, null, 0L);
    Map<String, ColumnStats> stats2 = convertColumnStats(indexRow2, queryFields(2));
    assertTrue(isNotNull.eval(stats2), "min is null and 0 nulls");
  }

  @Test
  void testLessThan() {
    ExpressionEvaluators.LessThan lessThan = ExpressionEvaluators.LessThan.getInstance();
    FieldReferenceExpression rExpr = new FieldReferenceExpression("f_int", DataTypes.INT(), 2, 2);
    ValueLiteralExpression vExpr = new ValueLiteralExpression(12);

    RowData indexRow1 = intIndexRow(11, 13);
    lessThan.bindVal(vExpr)
        .bindFieldReference(rExpr);
    Map<String, ColumnStats> stats1 = convertColumnStats(indexRow1, queryFields(2));
    assertTrue(lessThan.eval(stats1), "12 < 13");

    RowData indexRow2 = intIndexRow(12, 13);
    Map<String, ColumnStats> stats2 = convertColumnStats(indexRow2, queryFields(2));
    assertFalse(lessThan.eval(stats2), "min 12 = 12");

    RowData indexRow3 = intIndexRow(11, 12);
    Map<String, ColumnStats> stats3 = convertColumnStats(indexRow3, queryFields(2));
    assertTrue(lessThan.eval(stats3), "11 < 12");

    RowData indexRow4 = intIndexRow(10, 11);
    Map<String, ColumnStats> stats4 = convertColumnStats(indexRow4, queryFields(2));
    assertTrue(lessThan.eval(stats4), "11 < 12");

    RowData indexRow5 = intIndexRow(13, 14);
    Map<String, ColumnStats> stats5 = convertColumnStats(indexRow5, queryFields(2));
    assertFalse(lessThan.eval(stats5), "12 < min 13");

    RowData indexRow6 = intIndexRow(null, null);
    Map<String, ColumnStats> stats6 = convertColumnStats(indexRow6, queryFields(2));
    assertFalse(lessThan.eval(stats6), "12 <> null");

    lessThan.bindVal(new ValueLiteralExpression(null, DataTypes.INT()));
    assertFalse(lessThan.eval(stats1), "It is not possible to test for NULL values with '<' operator");
  }

  @Test
  void testGreaterThan() {
    ExpressionEvaluators.GreaterThan greaterThan = ExpressionEvaluators.GreaterThan.getInstance();
    FieldReferenceExpression rExpr = new FieldReferenceExpression("f_int", DataTypes.INT(), 2, 2);
    ValueLiteralExpression vExpr = new ValueLiteralExpression(12);

    RowData indexRow1 = intIndexRow(11, 13);
    greaterThan.bindVal(vExpr)
        .bindFieldReference(rExpr);
    Map<String, ColumnStats> stats1 = convertColumnStats(indexRow1, queryFields(2));
    assertTrue(greaterThan.eval(stats1), "12 < 13");

    RowData indexRow2 = intIndexRow(12, 13);
    Map<String, ColumnStats> stats2 = convertColumnStats(indexRow2, queryFields(2));
    assertTrue(greaterThan.eval(stats2), "12 < 13");

    RowData indexRow3 = intIndexRow(11, 12);
    Map<String, ColumnStats> stats3 = convertColumnStats(indexRow3, queryFields(2));
    assertFalse(greaterThan.eval(stats3), "max 12 = 12");

    RowData indexRow4 = intIndexRow(10, 11);
    Map<String, ColumnStats> stats4 = convertColumnStats(indexRow4, queryFields(2));
    assertFalse(greaterThan.eval(stats4), "max 11 < 12");

    RowData indexRow5 = intIndexRow(13, 14);
    Map<String, ColumnStats> stats5 = convertColumnStats(indexRow5, queryFields(2));
    assertTrue(greaterThan.eval(stats5), "12 < 13");

    RowData indexRow6 = intIndexRow(null, null);
    Map<String, ColumnStats> stats6 = convertColumnStats(indexRow6, queryFields(2));
    assertFalse(greaterThan.eval(stats6), "12 <> null");

    greaterThan.bindVal(new ValueLiteralExpression(null, DataTypes.INT()));
    assertFalse(greaterThan.eval(stats1), "It is not possible to test for NULL values with '>' operator");
  }

  @Test
  void testLessThanOrEqual() {
    ExpressionEvaluators.LessThanOrEqual lessThanOrEqual = ExpressionEvaluators.LessThanOrEqual.getInstance();
    FieldReferenceExpression rExpr = new FieldReferenceExpression("f_int", DataTypes.INT(), 2, 2);
    ValueLiteralExpression vExpr = new ValueLiteralExpression(12);

    RowData indexRow1 = intIndexRow(11, 13);
    lessThanOrEqual.bindVal(vExpr)
        .bindFieldReference(rExpr);
    Map<String, ColumnStats> stats1 = convertColumnStats(indexRow1, queryFields(2));
    assertTrue(lessThanOrEqual.eval(stats1), "11 < 12");

    RowData indexRow2 = intIndexRow(12, 13);
    Map<String, ColumnStats> stats2 = convertColumnStats(indexRow2, queryFields(2));
    assertTrue(lessThanOrEqual.eval(stats2), "min 12 = 12");

    RowData indexRow3 = intIndexRow(11, 12);
    Map<String, ColumnStats> stats3 = convertColumnStats(indexRow3, queryFields(2));
    assertTrue(lessThanOrEqual.eval(stats3), "max 12 = 12");

    RowData indexRow4 = intIndexRow(10, 11);
    Map<String, ColumnStats> stats4 = convertColumnStats(indexRow4, queryFields(2));
    assertTrue(lessThanOrEqual.eval(stats4), "max 11 < 12");

    RowData indexRow5 = intIndexRow(13, 14);
    Map<String, ColumnStats> stats5 = convertColumnStats(indexRow5, queryFields(2));
    assertFalse(lessThanOrEqual.eval(stats5), "12 < 13");

    RowData indexRow6 = intIndexRow(null, null);
    Map<String, ColumnStats> stats6 = convertColumnStats(indexRow6, queryFields(2));
    assertFalse(lessThanOrEqual.eval(stats6), "12 <> null");

    lessThanOrEqual.bindVal(new ValueLiteralExpression(null, DataTypes.INT()));
    assertFalse(lessThanOrEqual.eval(stats1), "It is not possible to test for NULL values with '<=' operator");
  }

  @Test
  void testGreaterThanOrEqual() {
    ExpressionEvaluators.GreaterThanOrEqual greaterThanOrEqual = ExpressionEvaluators.GreaterThanOrEqual.getInstance();
    FieldReferenceExpression rExpr = new FieldReferenceExpression("f_int", DataTypes.INT(), 2, 2);
    ValueLiteralExpression vExpr = new ValueLiteralExpression(12);

    RowData indexRow1 = intIndexRow(11, 13);
    greaterThanOrEqual.bindVal(vExpr)
        .bindFieldReference(rExpr);
    Map<String, ColumnStats> stats1 = convertColumnStats(indexRow1, queryFields(2));
    assertTrue(greaterThanOrEqual.eval(stats1), "12 < 13");

    RowData indexRow2 = intIndexRow(12, 13);
    Map<String, ColumnStats> stats2 = convertColumnStats(indexRow2, queryFields(2));
    assertTrue(greaterThanOrEqual.eval(stats2), "min 12 = 12");

    RowData indexRow3 = intIndexRow(11, 12);
    Map<String, ColumnStats> stats3 = convertColumnStats(indexRow3, queryFields(2));
    assertTrue(greaterThanOrEqual.eval(stats3), "max 12 = 12");

    RowData indexRow4 = intIndexRow(10, 11);
    Map<String, ColumnStats> stats4 = convertColumnStats(indexRow4, queryFields(2));
    assertFalse(greaterThanOrEqual.eval(stats4), "max 11 < 12");

    RowData indexRow5 = intIndexRow(13, 14);
    Map<String, ColumnStats> stats5 = convertColumnStats(indexRow5, queryFields(2));
    assertTrue(greaterThanOrEqual.eval(stats5), "12 < 13");

    RowData indexRow6 = intIndexRow(null, null);
    Map<String, ColumnStats> stats6 = convertColumnStats(indexRow6, queryFields(2));
    assertFalse(greaterThanOrEqual.eval(stats6), "12 <> null");

    greaterThanOrEqual.bindVal(new ValueLiteralExpression(null, DataTypes.INT()));
    assertFalse(greaterThanOrEqual.eval(stats1), "It is not possible to test for NULL values with '>=' operator");
  }

  @Test
  void testIn() {
    ExpressionEvaluators.In in = ExpressionEvaluators.In.getInstance();
    FieldReferenceExpression rExpr = new FieldReferenceExpression("f_int", DataTypes.INT(), 2, 2);

    RowData indexRow1 = intIndexRow(11, 13);
    in.bindFieldReference(rExpr);
    in.bindVals(11, 12);
    Map<String, ColumnStats> stats1 = convertColumnStats(indexRow1, queryFields(2));
    assertTrue(in.eval(stats1), "11 < 12 < 13");

    RowData indexRow2 = intIndexRow(12, 13);
    Map<String, ColumnStats> stats2 = convertColumnStats(indexRow2, queryFields(2));
    assertTrue(in.eval(stats2), "min 12 = 12");

    RowData indexRow3 = intIndexRow(11, 12);
    Map<String, ColumnStats> stats3 = convertColumnStats(indexRow3, queryFields(2));
    assertTrue(in.eval(stats3), "max 12 = 12");

    RowData indexRow4 = intIndexRow(10, 11);
    Map<String, ColumnStats> stats4 = convertColumnStats(indexRow4, queryFields(2));
    assertTrue(in.eval(stats4), "max 11 = 11");

    RowData indexRow5 = intIndexRow(13, 14);
    Map<String, ColumnStats> stats5 = convertColumnStats(indexRow5, queryFields(2));
    assertFalse(in.eval(stats5), "12 < 13");

    RowData indexRow6 = intIndexRow(null, null);
    Map<String, ColumnStats> stats6 = convertColumnStats(indexRow6, queryFields(2));
    assertFalse(in.eval(stats6), "12 <> null");

    in.bindVals(12, null);
    assertTrue(in.eval(stats1), "A NULL candidate must not hide a matching value");
    assertFalse(in.eval(stats5), "A NULL candidate does not match non-null values");
    assertFalse(in.eval(stats6), "NULL column values do not match");

    in.bindVals((Object) null);
    assertFalse(in.eval(stats1), "An all-NULL list cannot match");

    Object[] largeList = new Object[201];
    in.bindVals(largeList);
    assertFalse(in.eval(stats1), "Even a large all-NULL list cannot match");
    largeList[0] = 12;
    assertTrue(in.eval(stats1), "A large list with a non-null value is retained");
  }

  @Test
  void testInExpressionWithNull() {
    FieldReferenceExpression ref = new FieldReferenceExpression("f_int", DataTypes.INT(), 2, 2);
    ValueLiteralExpression twelve = new ValueLiteralExpression(12);
    for (DataType nullType : Arrays.asList(DataTypes.INT(), DataTypes.NULL())) {
      ValueLiteralExpression nullLiteral = new ValueLiteralExpression(null, nullType);
      CallExpression expression = CallExpression.permanent(
          BuiltInFunctionDefinitions.IN, Arrays.asList(ref, nullLiteral, twelve), DataTypes.BOOLEAN());
      ExpressionEvaluators.Evaluator evaluator = fromExpression(expression);

      assertTrue(evaluator.eval(convertColumnStats(intIndexRow(11, 13), queryFields(2))));
      assertFalse(evaluator.eval(convertColumnStats(intIndexRow(13, 14), queryFields(2))));
      assertFalse(evaluator.eval(convertColumnStats(intIndexRow(null, null), queryFields(2))));
      CallExpression allNull = CallExpression.permanent(
          BuiltInFunctionDefinitions.IN, Arrays.asList(ref, nullLiteral), DataTypes.BOOLEAN());
      assertFalse(fromExpression(allNull).eval(convertColumnStats(intIndexRow(11, 13), queryFields(2))));
    }
  }

  @Test
  void testDoubleEvaluatorsMatchBigDecimalReference() {
    List<ColumnStats> intervals = Arrays.asList(
        new ColumnStats(-0.0d, 0.0d, 1L),
        new ColumnStats(0.0d, -0.0d, 0L),
        new ColumnStats(-0.0d, -0.0d, 2L),
        new ColumnStats(0.0d, 0.0d, 0L),
        new ColumnStats(0.125d, 0.125d, 0L),
        new ColumnStats(0.125d, Math.nextUp(0.125d), 1L),
        new ColumnStats(Math.nextDown(0.125d), 0.125d, 1L),
        new ColumnStats(0.1d, 0.3d, 0L),
        new ColumnStats(Double.MIN_VALUE, Double.MIN_VALUE, 1L),
        new ColumnStats(-Double.MIN_VALUE, Double.MIN_VALUE, 0L),
        new ColumnStats(-Double.MAX_VALUE, Double.MAX_VALUE, 0L),
        new ColumnStats(Double.MAX_VALUE, Double.MAX_VALUE, 0L),
        new ColumnStats(-Double.MAX_VALUE, -Double.MAX_VALUE, 0L),
        new ColumnStats(Math.nextDown(Double.MAX_VALUE), Double.MAX_VALUE, 0L),
        new ColumnStats(-Double.MAX_VALUE, Math.nextDown(Double.MAX_VALUE), 0L),
        new ColumnStats(null, null, 2L),
        new ColumnStats(0.125d, null, 1L),
        new ColumnStats(null, 0.125d, 1L),
        new ColumnStats(Double.NaN, Double.NaN, 0L),
        new ColumnStats(Double.NEGATIVE_INFINITY, Double.POSITIVE_INFINITY, 0L),
        new ColumnStats(0.125d, Double.POSITIVE_INFINITY, 0L));
    List<Object> literals = Arrays.asList(
        0.125d, -0.0d, 0.0d, 0.1d, 0.3d,
        Math.nextUp(0.125d), Math.nextDown(0.125d),
        Math.nextUp(0.0d), -Math.nextUp(0.0d),
        Double.MIN_VALUE, -Double.MIN_VALUE, Double.MIN_VALUE * 2,
        Double.MAX_VALUE, -Double.MAX_VALUE,
        Math.nextDown(Double.MAX_VALUE), -Math.nextDown(Double.MAX_VALUE),
        Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY,
        null, 0.125f, new BigDecimal("0.125"), 0L, 0, (short) 0, (byte) 0,
        // Rounds to 0.125d if the mixed-type comparison loses precision.
        new BigDecimal("0.12500000000000001"));
    for (ColumnStats stats : intervals) {
      for (Object literal : literals) {
        assertDoubleEvaluatorsMatchReference(stats, literal);
      }
    }
  }

  @Test
  void testDoubleInMatchesBigDecimalReference() {
    List<ColumnStats> intervals = Arrays.asList(
        new ColumnStats(-0.0d, 0.0d, 0L),
        new ColumnStats(0.125d, 0.25d, 1L),
        new ColumnStats(Double.MIN_VALUE, Double.MAX_VALUE, 0L),
        new ColumnStats(null, 0.25d, 1L),
        new ColumnStats(null, null, 1L));
    Object[][] literalSets = {
        {0.125d, 0.25d},
        {-0.0d, 0.125d},
        {0.0d, null, 0.25d},
        {null},
        {Double.NaN, 0.125d},
        {0.125d, Double.NaN},
        {0.125f, new BigDecimal("0.25")},
        {new BigDecimal("0.25000000000000001"), 0.5d}
    };
    for (ColumnStats stats : intervals) {
      for (Object[] values : literalSets) {
        Map<String, ColumnStats> statsMap = Collections.singletonMap("f_double", stats);
        ExpressionEvaluators.Evaluator actual = doubleFilter(BuiltInFunctionDefinitions.IN, values);
        boolean expected;
        try {
          expected = referenceIn(stats, values);
        } catch (NumberFormatException e) {
          assertThrows(NumberFormatException.class, () -> actual.eval(statsMap),
              "IN " + Arrays.toString(values) + " on " + stats);
          continue;
        }
        assertEquals(expected, actual.eval(statsMap),
            "IN " + Arrays.toString(values) + " on " + stats);
      }
    }
  }

  @Test
  void testAlwaysFalse() {
    FieldReferenceExpression ref = new FieldReferenceExpression("f_int", DataTypes.INT(), 2, 2);
    RowData indexRow = intIndexRow(11, 13);
    Map<String, ColumnStats> stats = convertColumnStats(indexRow, queryFields(2));
    BuiltInFunctionDefinition[] funDefs = new BuiltInFunctionDefinition[] {
        BuiltInFunctionDefinitions.EQUALS,
        BuiltInFunctionDefinitions.NOT_EQUALS,
        BuiltInFunctionDefinitions.LESS_THAN,
        BuiltInFunctionDefinitions.GREATER_THAN,
        BuiltInFunctionDefinitions.LESS_THAN_OR_EQUAL,
        BuiltInFunctionDefinitions.GREATER_THAN_OR_EQUAL,
        BuiltInFunctionDefinitions.IN};
    for (DataType nullType : Arrays.asList(DataTypes.INT(), DataTypes.NULL())) {
      ValueLiteralExpression nullLiteral = new ValueLiteralExpression(null, nullType);
      for (BuiltInFunctionDefinition funDef : funDefs) {
        CallExpression expr = CallExpression.permanent(
            funDef, Arrays.asList(ref, nullLiteral), DataTypes.BOOLEAN());
        assertFalse(fromExpression(expr).eval(stats));
      }
    }
  }

  @Test
  void testStringsAreOrderedByUtf8Bytes() {
    // U+FF21 sorts before U+1F600 in UTF-8, but after it in UTF-16
    String fullwidth = new String(Character.toChars(0xFF21));
    String emoji = new String(Character.toChars(0x1F600));
    FieldReferenceExpression ref = new FieldReferenceExpression("f_string", DataTypes.VARCHAR(10), 9, 9);
    RowData indexRow = TestData.insertRow(
        (RowType) DataTypes.ROW(
            DataTypes.FIELD("file_name", DataTypes.STRING()),
            DataTypes.FIELD("value_cnt", DataTypes.BIGINT()),
            DataTypes.FIELD("f_string_min", DataTypes.VARCHAR(10)),
            DataTypes.FIELD("f_string_max", DataTypes.VARCHAR(10)),
            DataTypes.FIELD("f_string_null_cnt", DataTypes.BIGINT())).notNull().getLogicalType(),
        StringData.fromString("f1"), 2L, StringData.fromString(fullwidth), StringData.fromString(emoji), 0L);
    Map<String, ColumnStats> stats = convertColumnStats(indexRow, queryFields(9));

    for (String value : Arrays.asList(fullwidth, emoji)) {
      assertTrue(fromExpression(call(BuiltInFunctionDefinitions.EQUALS, ref, new ValueLiteralExpression(value))).eval(stats));
    }
    assertTrue(fromExpression(call(BuiltInFunctionDefinitions.GREATER_THAN, ref, new ValueLiteralExpression(fullwidth))).eval(stats));
    assertFalse(fromExpression(call(BuiltInFunctionDefinitions.GREATER_THAN, ref, new ValueLiteralExpression(emoji))).eval(stats));
  }

  @Test
  void testFromExpressionBuildsCompositeEvaluators() {
    FieldReferenceExpression ref = new FieldReferenceExpression("f_int", DataTypes.INT(), 2, 2);
    ValueLiteralExpression twelve = new ValueLiteralExpression(12);
    ValueLiteralExpression thirteen = new ValueLiteralExpression(13);
    CallExpression equals = call(BuiltInFunctionDefinitions.EQUALS, ref, twelve);
    CallExpression greaterThan = call(BuiltInFunctionDefinitions.GREATER_THAN, ref, thirteen);
    Map<String, ColumnStats> stats = convertColumnStats(intIndexRow(12, 12, 0L), queryFields(2));

    ExpressionEvaluators.Evaluator not = fromExpression(CallExpression.permanent(
        BuiltInFunctionDefinitions.NOT, List.of(equals), DataTypes.BOOLEAN()));
    ExpressionEvaluators.Evaluator and = fromExpression(CallExpression.permanent(
        BuiltInFunctionDefinitions.AND, Arrays.asList(equals, greaterThan), DataTypes.BOOLEAN()));
    ExpressionEvaluators.Evaluator or = fromExpression(CallExpression.permanent(
        BuiltInFunctionDefinitions.OR, Arrays.asList(equals, greaterThan), DataTypes.BOOLEAN()));

    assertFalse(not.eval(stats));
    assertFalse(and.eval(stats));
    assertTrue(or.eval(stats));
    assertEquals(2, ((ExpressionEvaluators.Or) or).getEvaluators().length);
    assertEquals(2, fromExpression(Arrays.<ResolvedExpression>asList(equals, greaterThan)).size());
  }

  @Test
  void testFromExpressionHandlesUnaryInAndReversedComparison() {
    FieldReferenceExpression ref = new FieldReferenceExpression("f_int", DataTypes.INT(), 2, 2);
    ValueLiteralExpression eleven = new ValueLiteralExpression(11);
    ValueLiteralExpression twelve = new ValueLiteralExpression(12);
    Map<String, ColumnStats> stats = convertColumnStats(intIndexRow(12, 13), queryFields(2));

    assertInstanceOf(ExpressionEvaluators.IsNull.class, fromExpression(CallExpression.permanent(
        BuiltInFunctionDefinitions.IS_NULL, List.of(ref), DataTypes.BOOLEAN())));
    assertInstanceOf(ExpressionEvaluators.IsNotNull.class, fromExpression(CallExpression.permanent(
        BuiltInFunctionDefinitions.IS_NOT_NULL, List.of(ref), DataTypes.BOOLEAN())));

    ExpressionEvaluators.Evaluator in = fromExpression(CallExpression.permanent(
        BuiltInFunctionDefinitions.IN, Arrays.asList(ref, eleven, twelve), DataTypes.BOOLEAN()));
    assertTrue(in.eval(stats));

    assertInstanceOf(ExpressionEvaluators.GreaterThan.class, fromExpression(CallExpression.permanent(
        BuiltInFunctionDefinitions.LESS_THAN, Arrays.asList(eleven, ref), DataTypes.BOOLEAN())));
    assertInstanceOf(ExpressionEvaluators.LessThan.class, fromExpression(CallExpression.permanent(
        BuiltInFunctionDefinitions.GREATER_THAN, Arrays.asList(eleven, ref), DataTypes.BOOLEAN())));
    assertInstanceOf(ExpressionEvaluators.GreaterThanOrEqual.class, fromExpression(CallExpression.permanent(
        BuiltInFunctionDefinitions.LESS_THAN_OR_EQUAL, Arrays.asList(eleven, ref), DataTypes.BOOLEAN())));
    assertInstanceOf(ExpressionEvaluators.LessThanOrEqual.class, fromExpression(CallExpression.permanent(
        BuiltInFunctionDefinitions.GREATER_THAN_OR_EQUAL, Arrays.asList(eleven, ref), DataTypes.BOOLEAN())));
  }

  @ParameterizedTest
  @MethodSource("twelveObjects")
  void testAllNumericDataTypes(Object twelve) {
    ExpressionEvaluators.GreaterThan greaterThan = ExpressionEvaluators.GreaterThan.getInstance();
    FieldReferenceExpression rExpr = new FieldReferenceExpression("f_int", DataTypes.INT(), 2, 2);
    ValueLiteralExpression vExpr = new ValueLiteralExpression(twelve);

    RowData indexRow = intIndexRow(11, 13);
    greaterThan.bindVal(vExpr).bindFieldReference(rExpr);
    Map<String, ColumnStats> stats = convertColumnStats(indexRow, queryFields(2));
    assertTrue(greaterThan.eval(stats), "12 < 13");
  }

  public static Stream<Object> twelveObjects() {
    return Stream.of((byte) 12, (short) 12, 12, 12L, new BigDecimal(12), 12f, 12d);
  }

  private static void assertDoubleEvaluatorsMatchReference(ColumnStats stats, Object literal) {
    Map<String, ColumnStats> statsMap = Collections.singletonMap("f_double", stats);
    List<BuiltInFunctionDefinition> functions = Arrays.asList(
        BuiltInFunctionDefinitions.EQUALS,
        BuiltInFunctionDefinitions.NOT_EQUALS,
        BuiltInFunctionDefinitions.LESS_THAN,
        BuiltInFunctionDefinitions.GREATER_THAN,
        BuiltInFunctionDefinitions.LESS_THAN_OR_EQUAL,
        BuiltInFunctionDefinitions.GREATER_THAN_OR_EQUAL);
    for (BuiltInFunctionDefinition def : functions) {
      ExpressionEvaluators.Evaluator actual = doubleFilter(def, literal);
      boolean expected;
      try {
        expected = referenceBinary(def, stats, literal);
      } catch (NumberFormatException e) {
        assertThrows(NumberFormatException.class, () -> actual.eval(statsMap),
            def + " " + literal + " on " + stats);
        continue;
      }
      assertEquals(expected, actual.eval(statsMap), def + " " + literal + " on " + stats);
    }
  }

  private static ExpressionEvaluators.Evaluator doubleFilter(
      BuiltInFunctionDefinition def, Object... literals) {
    List<ResolvedExpression> children = new ArrayList<>();
    children.add(new FieldReferenceExpression("f_double", DataTypes.DOUBLE(), 0, 0));
    for (Object literal : literals) {
      children.add(literal == null
          ? new ValueLiteralExpression(null, DataTypes.DOUBLE())
          : new ValueLiteralExpression(literal));
    }
    return fromExpression(CallExpression.permanent(def, children, DataTypes.BOOLEAN()));
  }

  private static boolean referenceBinary(
      BuiltInFunctionDefinition def, ColumnStats stats, Object literal) {
    if (literal == null) {
      return false;
    }
    Object minVal = stats.getMinVal();
    Object maxVal = stats.getMaxVal();
    if (BuiltInFunctionDefinitions.EQUALS.equals(def)) {
      return minVal != null && maxVal != null
          && compareToBigDecimal(minVal, literal) <= 0 && compareToBigDecimal(maxVal, literal) >= 0;
    } else if (BuiltInFunctionDefinitions.NOT_EQUALS.equals(def)) {
      return minVal != null && maxVal != null
          && (compareToBigDecimal(minVal, literal) != 0 || compareToBigDecimal(maxVal, literal) != 0);
    } else if (BuiltInFunctionDefinitions.LESS_THAN.equals(def)) {
      return minVal != null && compareToBigDecimal(minVal, literal) < 0;
    } else if (BuiltInFunctionDefinitions.GREATER_THAN.equals(def)) {
      return maxVal != null && compareToBigDecimal(maxVal, literal) > 0;
    } else if (BuiltInFunctionDefinitions.LESS_THAN_OR_EQUAL.equals(def)) {
      return minVal != null && compareToBigDecimal(minVal, literal) <= 0;
    } else if (BuiltInFunctionDefinitions.GREATER_THAN_OR_EQUAL.equals(def)) {
      return maxVal != null && compareToBigDecimal(maxVal, literal) >= 0;
    }
    throw new IllegalArgumentException("Unexpected function definition: " + def);
  }

  private static boolean referenceIn(ColumnStats stats, Object[] values) {
    if (Arrays.stream(values).allMatch(value -> value == null)) {
      return false;
    }
    Object minVal = stats.getMinVal();
    Object maxVal = stats.getMaxVal();
    if (minVal == null) {
      return false;
    }
    return Arrays.stream(values).filter(value -> value != null)
        .anyMatch(value -> compareToBigDecimal(minVal, value) <= 0
            && compareToBigDecimal(maxVal, value) >= 0);
  }

  private static int compareToBigDecimal(Object left, Object right) {
    return toBigDecimal(left).compareTo(toBigDecimal(right));
  }

  private static BigDecimal toBigDecimal(Object value) {
    if (value instanceof BigDecimal) {
      return (BigDecimal) value;
    } else if (value instanceof Double) {
      return BigDecimal.valueOf((Double) value);
    } else if (value instanceof Float) {
      return BigDecimal.valueOf(((Float) value).doubleValue());
    } else if (value instanceof Long) {
      return new BigDecimal((Long) value);
    } else if (value instanceof Integer) {
      return new BigDecimal((Integer) value);
    } else if (value instanceof Short) {
      return new BigDecimal((Short) value);
    } else if (value instanceof Byte) {
      return new BigDecimal((Byte) value);
    }
    throw new IllegalArgumentException("Unexpected value: " + value);
  }

  private static CallExpression call(
      BuiltInFunctionDefinition definition, ResolvedExpression left, ResolvedExpression right) {
    return CallExpression.permanent(definition, Arrays.asList(left, right), DataTypes.BOOLEAN());
  }

  private static RowData intIndexRow(Integer minVal, Integer maxVal) {
    return intIndexRow(minVal, maxVal, 2L);
  }

  private static RowData intIndexRow(Integer minVal, Integer maxVal, Long nullCnt) {
    return indexRow(StringData.fromString("f1"), 100L,
        minVal, maxVal, nullCnt,
        StringData.fromString("1"), StringData.fromString("100"), 5L,
        TimestampData.fromEpochMillis(1), TimestampData.fromEpochMillis(100), 3L);
  }

  private static RowData indexRow(Object... fields) {
    return TestData.insertRow(INDEX_ROW_TYPE, fields);
  }

  private static RowType.RowField[] queryFields(int... pos) {
    List<RowType.RowField> fields = ((RowType) ROW_DATA_TYPE.getLogicalType()).getFields();
    return Arrays.stream(pos).mapToObj(fields::get).toArray(RowType.RowField[]::new);
  }
}
