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

package org.apache.hudi.cli;

import org.apache.hudi.common.util.JsonUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.StringUtils;

import com.jakewharton.fliptables.FlipTable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Helper class to render table for hoodie-cli.
 */
public class HoodiePrintHelper {

  /**
   * Print header and raw rows.
   *
   * @param header Header
   * @param rows Raw Rows
   * @return output
   */
  public static String print(String[] header, String[][] rows) {
    if (HoodieCLI.isJsonOutput()) {
      return toJson(Arrays.asList(header),
          Arrays.stream(rows).map(row -> Arrays.<Object>asList((Object[]) row)).collect(Collectors.toList()));
    }
    return printTextTable(header, rows);
  }

  /**
   * Render rows as a single line of JSON: the column names, then one object per row keyed by
   * column name. Values keep their original types (a byte count stays a number) so that
   * scripts and agents do not have to parse display strings.
   */
  static String toJson(List<String> columns, List<? extends List<?>> rows) {
    List<Map<String, Object>> jsonRows = new ArrayList<>(rows.size());
    for (List<?> row : rows) {
      Map<String, Object> jsonRow = new LinkedHashMap<>();
      for (int i = 0; i < columns.size(); i++) {
        jsonRow.put(columns.get(i), row.get(i));
      }
      jsonRows.add(jsonRow);
    }
    Map<String, Object> output = new LinkedHashMap<>();
    output.put("columns", columns);
    output.put("rows", jsonRows);
    output.put("row_count", jsonRows.size());
    return JsonUtils.toString(output);
  }

  /**
   * Serialize Table to printable string.
   *
   * @param rowHeader Row Header
   * @param fieldNameToConverterMap Field Specific Converters
   * @param sortByField Sorting field
   * @param isDescending Order
   * @param limit Limit
   * @param headerOnly Headers only
   * @param rows List of rows
   * @return Serialized form for printing
   */
  public static String print(
      TableHeader rowHeader, Map<String, Function<Object, String>> fieldNameToConverterMap,
      String sortByField, boolean isDescending, Integer limit, boolean headerOnly, List<Comparable[]> rows) {
    return print(rowHeader, fieldNameToConverterMap, false, sortByField, isDescending, limit, headerOnly, rows);
  }

  /**
   * Serialize Table to printable string.
   *
   * @param rowHeader               Row Header
   * @param fieldNameToConverterMap Field Specific Converters
   * @param withRowNo               Whether to add row number
   * @param sortByField             Sorting field
   * @param isDescending            Order
   * @param limit                   Limit
   * @param headerOnly              Headers only
   * @param rows                    List of rows
   * @return Serialized form for printing
   */
  public static String print(
      TableHeader rowHeader, Map<String, Function<Object, String>> fieldNameToConverterMap, boolean withRowNo,
      String sortByField, boolean isDescending, Integer limit, boolean headerOnly, List<Comparable[]> rows) {
    return print(rowHeader, fieldNameToConverterMap, withRowNo, sortByField, isDescending, limit, headerOnly, rows, "");
  }

  /**
   * Serialize Table to printable string and also export a temporary view to easily write sql queries.
   * <p>
   * Ideally, exporting view needs to be outside PrintHelper, but all commands use this. So this is easy
   * way to add support for all commands
   *
   * @param rowHeader               Row Header
   * @param fieldNameToConverterMap Field Specific Converters
   * @param sortByField             Sorting field
   * @param isDescending            Order
   * @param limit                   Limit
   * @param headerOnly              Headers only
   * @param rows                    List of rows
   * @param tempTableName           table name to export
   * @return Serialized form for printing
   */
  public static String print(
      TableHeader rowHeader, Map<String, Function<Object, String>> fieldNameToConverterMap,
      String sortByField, boolean isDescending, Integer limit, boolean headerOnly,
      List<Comparable[]> rows, String tempTableName) {
    return print(rowHeader, fieldNameToConverterMap, false, sortByField, isDescending, limit,
        headerOnly, rows, tempTableName);
  }

  /**
   * Serialize Table to printable string and also export a temporary view to easily write sql queries.
   * <p>
   * Ideally, exporting view needs to be outside PrintHelper, but all commands use this. So this is easy
   * way to add support for all commands
   *
   * @param rowHeader               Row Header
   * @param fieldNameToConverterMap Field Specific Converters
   * @param withRowNo               Whether to add row number
   * @param sortByField             Sorting field
   * @param isDescending            Order
   * @param limit                   Limit
   * @param headerOnly              Headers only
   * @param rows                    List of rows
   * @param tempTableName           table name to export
   * @return Serialized form for printing
   */
  public static String print(
      TableHeader rowHeader, Map<String, Function<Object, String>> fieldNameToConverterMap,
      boolean withRowNo, String sortByField, boolean isDescending, Integer limit, boolean headerOnly,
      List<Comparable[]> rows, String tempTableName) {

    if (headerOnly) {
      return HoodiePrintHelper.print(rowHeader);
    }

    if (!StringUtils.isNullOrEmpty(tempTableName)) {
      HoodieCLI.getTempViewProvider().createOrReplace(tempTableName, rowHeader.getFieldNames(),
          rows.stream().map(columns -> Arrays.asList(columns)).collect(Collectors.toList()));
    }

    if (!sortByField.isEmpty() && !rowHeader.containsField(sortByField)) {
      return String.format("Field[%s] is not in table, given columns[%s]", sortByField, rowHeader.getFieldNames());
    }

    Table table =
        new Table(rowHeader, fieldNameToConverterMap, withRowNo,
            Option.ofNullable(sortByField.isEmpty() ? null : sortByField),
            Option.ofNullable(isDescending), Option.ofNullable(limit <= 0 ? null : limit)).addAllRows(rows).flip();

    return HoodiePrintHelper.print(table);
  }

  /**
   * Render rows in Table.
   *
   * @param buffer Table
   * @return output
   */
  private static String print(Table buffer) {
    if (HoodieCLI.isJsonOutput()) {
      return toJson(buffer.getFieldNames(), buffer.getOrderedRawRows());
    }
    String[] header = new String[buffer.getFieldNames().size()];
    buffer.getFieldNames().toArray(header);

    String[][] rows =
        buffer.getRenderRows().stream().map(l -> l.toArray(new String[l.size()])).toArray(String[][]::new);
    return printTextTable(header, rows);
  }

  /**
   * Render only header of the table.
   *
   * @param header Table Header
   * @return output
   */
  private static String print(TableHeader header) {
    if (HoodieCLI.isJsonOutput()) {
      return toJson(header.getFieldNames(), new ArrayList<>());
    }
    String[] head = new String[header.getFieldNames().size()];
    header.getFieldNames().toArray(head);
    return printTextTable(head, new String[][] {});
  }

  /**
   * Print Text table.
   *
   * @param headers Headers
   * @param data Table
   */
  private static String printTextTable(String[] headers, String[][] data) {
    return FlipTable.of(headers, data);
  }
}
