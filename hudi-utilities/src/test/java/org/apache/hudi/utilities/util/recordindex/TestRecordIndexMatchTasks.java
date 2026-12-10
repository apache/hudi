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

package org.apache.hudi.utilities.util.recordindex;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class TestRecordIndexMatchTasks {

  @Test
  void sizesFromTwiceTheEstimate() {
    assertEquals(20, RecordIndexDimension.matchTasks(100, 4, 10));
    assertEquals(21, RecordIndexDimension.matchTasks(101, 4, 10));
    assertEquals(1, RecordIndexDimension.matchTasks(1, 4, 2_000_000L));
  }

  @Test
  void withoutAnEstimateUsesTwoTasksPerFileGroup() {
    assertEquals(8, RecordIndexDimension.matchTasks(0, 4, 10));
    assertEquals(1, RecordIndexDimension.matchTasks(0, 0, 10));
  }

  @Test
  void capsAtIntMax() {
    assertEquals(Integer.MAX_VALUE, RecordIndexDimension.matchTasks(Long.MAX_VALUE / 4, 1, 1));
  }
}
