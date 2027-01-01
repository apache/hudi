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

package org.apache.hudi.utilities.unstructured.embedding.compute;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;

class TestRetryAfter {

  @ParameterizedTest(name = "retry-after-ms {0}, Retry-After {1}")
  @CsvSource(nullValues = "null", value = {
      "1500, 9, 1500",
      "null, 2, 2000",
      "null, 'Mon, 20 Jul 2026 10:00:03 GMT', 3000",
      "null, 'Mon, 20 Jul 2026 09:59:00 GMT', 0",
      "x, 2, 2000",
      "null, soon, -1",
      "null, -5, -1",
      "x, null, -1",
      "null, null, -1",
      // saturates instead of overflowing
      "null, 922337203685477580, 9223372036854775807"})
  void hintMillis(String retryAfterMs, String retryAfter, long expected) {
    assertEquals(expected, RetryAfter.hintMillis(retryAfterMs, retryAfter, Instant.parse("2026-07-20T10:00:00Z").toEpochMilli()));
  }
}
