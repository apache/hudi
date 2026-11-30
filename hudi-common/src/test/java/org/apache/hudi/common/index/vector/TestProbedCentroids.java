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

package org.apache.hudi.common.index.vector;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** The posting scan ships only the probed clusters' centroids to executors. */
class TestProbedCentroids {

  private static final float[][] CENTROIDS = {{0f, 1f}, {2f, 3f}, {4f, 5f}, {6f, 7f}};

  @Test
  void keepsOnlyProbedRowsAtTheirClusterIds() {
    float[][] probed = VectorIndexMdtSearchUtils.probedCentroids(CENTROIDS, new int[] {3, 1});

    assertEquals(CENTROIDS.length, probed.length);
    assertNull(probed[0]);
    assertArrayEquals(CENTROIDS[1], probed[1]);
    assertNull(probed[2]);
    assertArrayEquals(CENTROIDS[3], probed[3]);
  }

  @Test
  void rejectsProbedClusterOutsideCodebook() {
    assertThrows(IllegalArgumentException.class,
        () -> VectorIndexMdtSearchUtils.probedCentroids(CENTROIDS, new int[] {4}));
    assertThrows(IllegalArgumentException.class,
        () -> VectorIndexMdtSearchUtils.probedCentroids(CENTROIDS, new int[] {-1}));
  }

  @Test
  void passesThroughMissingCodebook() {
    assertNull(VectorIndexMdtSearchUtils.probedCentroids(null, new int[] {0}));
  }
}
