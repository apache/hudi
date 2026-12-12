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

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.Arrays;
import java.util.HashSet;
import java.util.Random;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Multi-bit residual RaBitQ must rank by the configured metric, not only by L2: candidate recall
 * against each metric's exact top-K on clustered vectors with varying norms and
 * {@code assumeNormalized=false}, every cluster scored and no exact rerank.
 */
class TestMultibitMetricRecall {

  private static final int DIM = 128;
  private static final int CLUSTERS = 32;
  private static final int PER_CLUSTER = 100;
  private static final int N = CLUSTERS * PER_CLUSTER;
  private static final int QUERIES = 50;
  private static final int K = 10;

  @ParameterizedTest
  @CsvSource({
      "L2, 1, 0.7", "COSINE, 1, 0.5", "DOT_PRODUCT, 1, 0.75",
      "L2, 4, 0.8", "COSINE, 4, 0.8", "DOT_PRODUCT, 4, 0.8",
      "L2, 8, 0.95", "COSINE, 8, 0.95", "DOT_PRODUCT, 8, 0.95"})
  void candidateRecallFollowsTheConfiguredMetric(VectorDistanceMetric metric, int bits, double floor) {
    Random random = new Random(11);
    float[][] centers = new float[CLUSTERS][];
    for (int c = 0; c < CLUSTERS; c++) {
      centers[c] = gaussian(random, 1.0);
    }
    float[][] data = new float[N][];
    int[] cluster = new int[N];
    for (int i = 0; i < N; i++) {
      cluster[i] = i / PER_CLUSTER;
      // Unit-ish direction around the center, then a norm in [0.5, 2) so cosine != dot != l2.
      data[i] = scale(add(centers[cluster[i]], gaussian(random, 0.7)), 0.5f + 1.5f * random.nextFloat());
    }
    RaBitQEncoder encoder = new RaBitQEncoder(DIM, bits, 42L, false);
    QuantizedVector[] codes = new QuantizedVector[N];
    for (int i = 0; i < N; i++) {
      codes[i] = encoder.encodeResidual(data[i], centers[cluster[i]]);
    }

    double recallSum = 0;
    for (int qi = 0; qi < QUERIES; qi++) {
      float[] query = add(data[random.nextInt(N)], gaussian(random, 0.1));
      float[] exact = new float[N];
      for (int i = 0; i < N; i++) {
        exact[i] = exactDistance(metric, query, data[i]);
      }
      MetricQueryState state = MetricQueryState.create(metric, encoder::rotateVector, query, false);
      MetricQueryState.ClusterQuery[] perCluster = new MetricQueryState.ClusterQuery[CLUSTERS];
      for (int c = 0; c < CLUSTERS; c++) {
        perCluster[c] = state.forRotatedCentroid(state.rotateCentroid(centers[c]));
      }
      float[] approximate = new float[N];
      for (int i = 0; i < N; i++) {
        QuantizedVector code = codes[i];
        MetricQueryState.ClusterQuery clusterQuery = perCluster[cluster[i]];
        float dotTerm = RaBitQEncoder.multibitDotTerm(
            clusterQuery.rotatedQuery, clusterQuery.querySum, code.code, code.extendedCode, DIM, bits);
        double rip = code.rescaleFactor * (double) dotTerm;
        approximate[i] = (float) state.rankingDistance(
            rip, code.additiveFactor, code.scalar, code.vectorNorm, clusterQuery);
      }
      recallSum += overlap(topK(approximate), topK(exact));
    }
    double recall = recallSum / QUERIES;
    assertTrue(recall >= floor, metric + " " + bits + "-bit candidate recall@" + K + " was " + recall
        + ", expected at least " + floor);
  }

  private static float exactDistance(VectorDistanceMetric metric, float[] left, float[] right) {
    float dot = 0;
    float leftNorm = 0;
    float rightNorm = 0;
    float squared = 0;
    for (int i = 0; i < left.length; i++) {
      dot += left[i] * right[i];
      leftNorm += left[i] * left[i];
      rightNorm += right[i] * right[i];
      float difference = left[i] - right[i];
      squared += difference * difference;
    }
    switch (metric) {
      case L2:
        return squared;
      case DOT_PRODUCT:
        return -dot;
      default:
        return 1f - dot / (float) Math.sqrt((double) leftNorm * rightNorm);
    }
  }

  private static float[] gaussian(Random random, double sigma) {
    float[] vector = new float[DIM];
    for (int i = 0; i < DIM; i++) {
      vector[i] = (float) (random.nextGaussian() * sigma);
    }
    return vector;
  }

  private static float[] add(float[] left, float[] right) {
    float[] sum = new float[left.length];
    for (int i = 0; i < left.length; i++) {
      sum[i] = left[i] + right[i];
    }
    return sum;
  }

  private static float[] scale(float[] vector, float factor) {
    float[] scaled = new float[vector.length];
    for (int i = 0; i < vector.length; i++) {
      scaled[i] = vector[i] * factor;
    }
    return scaled;
  }

  private static Set<Integer> topK(float[] distances) {
    Integer[] order = new Integer[distances.length];
    for (int i = 0; i < order.length; i++) {
      order[i] = i;
    }
    Arrays.sort(order, (a, b) -> Float.compare(distances[a], distances[b]));
    return new HashSet<>(Arrays.asList(order).subList(0, K));
  }

  private static double overlap(Set<Integer> approximate, Set<Integer> exact) {
    Set<Integer> shared = new HashSet<>(approximate);
    shared.retainAll(exact);
    return (double) shared.size() / K;
  }
}
