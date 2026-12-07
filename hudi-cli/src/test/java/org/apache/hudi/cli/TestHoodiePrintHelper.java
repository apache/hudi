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

import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests the JSON rendering of {@link HoodiePrintHelper}.
 */
public class TestHoodiePrintHelper {

  private static final String BYTES = "Total Bytes Written";

  @AfterEach
  public void resetOutputFormat() {
    HoodieCLI.outputFormat = HoodieCLI.OutputFormat.TABLE;
  }

  private static String render(String sortBy, boolean descending, int limit, boolean headerOnly) {
    TableHeader header = new TableHeader().addTableHeaderField("CommitTime").addTableHeaderField(BYTES);
    List<Comparable[]> rows = new ArrayList<>();
    rows.add(new Comparable[] {"001", 2048L});
    rows.add(new Comparable[] {"003", 512L});
    rows.add(new Comparable[] {"002", 4096L});
    Map<String, Function<Object, String>> converters = new HashMap<>();
    converters.put(BYTES, value -> value + " bytes");
    return HoodiePrintHelper.print(header, converters, sortBy, descending, limit, headerOnly, rows);
  }

  @Test
  public void testTableOutputIsTheDefaultAndAppliesConverters() {
    String output = render("", false, -1, false);
    assertTrue(output.contains("2048 bytes"));
    assertFalse(output.trim().startsWith("{"));
  }

  @Test
  public void testJsonOutputKeepsRawValuesAndHonorsSortAndLimit() throws Exception {
    HoodieCLI.outputFormat = HoodieCLI.OutputFormat.JSON;
    String output = render(BYTES, true, 2, false);

    assertFalse(output.contains("\n"), "the result must be a single line");
    JsonNode json = JsonUtils.getObjectMapper().readTree(output);
    assertEquals("CommitTime", json.get("columns").get(0).asText());
    assertEquals(BYTES, json.get("columns").get(1).asText());
    assertEquals(2, json.get("row_count").asInt());
    JsonNode rows = json.get("rows");
    assertEquals(2, rows.size());
    // Sorted by bytes descending, limited to two; the converter is not applied.
    assertEquals("002", rows.get(0).get("CommitTime").asText());
    assertTrue(rows.get(0).get(BYTES).isNumber());
    assertEquals(4096L, rows.get(0).get(BYTES).asLong());
    assertEquals(2048L, rows.get(1).get(BYTES).asLong());
  }

  @Test
  public void testJsonOutputForHeaderOnlyAndRawRows() throws Exception {
    HoodieCLI.outputFormat = HoodieCLI.OutputFormat.JSON;

    JsonNode headerOnly = JsonUtils.getObjectMapper().readTree(render("", false, -1, true));
    assertEquals(2, headerOnly.get("columns").size());
    assertEquals(0, headerOnly.get("row_count").asInt());

    JsonNode raw = JsonUtils.getObjectMapper().readTree(
        HoodiePrintHelper.print(new String[] {"a", "b"}, new String[][] {{"1", "2"}}));
    assertEquals("2", raw.get("rows").get(0).get("b").asText());
  }
}
