/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to You under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hudi.metadata;

import org.apache.hudi.avro.model.HoodieVectorIndexManifest;
import org.apache.hudi.common.index.vector.VectorDistanceMetric;
import org.apache.hudi.common.index.vector.VectorIndexPruner;
import org.apache.hudi.exception.HoodieMetadataException;
import org.apache.hudi.spark.index.vector.TwoLevelKMeansBootstrap;
import org.apache.hudi.spark.index.vector.TwoLevelKMeansBootstrap$;

import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class TestVectorRoutingModelRestore {

  @Test
  void restoredTwoLevelAssignmentDiffersFromFlatNearestLeaf() {
    // At the coarse level x=0 selects cell 0; leaf 1 is nearer but belongs to cell 1.
    TwoLevelKMeansBootstrap.TwoLevelModel model = TwoLevelKMeansBootstrap$.MODULE$.restore(
        new float[][] {{0.0f, 0.0f}, {10.0f, 0.0f}},
        new float[][] {{100.0f, 0.0f}, {11.0f, 0.0f}},
        new int[] {0, 1, 2}, VectorDistanceMetric.L2);

    assertEquals(0, TwoLevelKMeansBootstrap$.MODULE$.assignOne(
        model, new float[] {0.0f, 0.0f}, 1.1f));
    assertEquals(1, TwoLevelKMeansBootstrap$.MODULE$.assignOne(
        model, new float[] {10.0f, 0.0f}, 1.1f));
  }

  @Test
  void serializedRoutingGeometryRestoresAndChangesDigestWhenAssignmentChanges() {
    float[][] coarse = {{0.0f, 0.0f}, {10.0f, 0.0f}};
    float[][] leaves = {{100.0f, 0.0f}, {11.0f, 0.0f}};
    int[] offsets = {0, 1, 2};
    ByteBuffer coarseBytes = VectorRoutingArtifacts.serializeFloatMatrix(coarse);
    ByteBuffer offsetBytes = VectorRoutingArtifacts.serializeIntArray(offsets);
    TwoLevelKMeansBootstrap.TwoLevelModel restored = VectorRoutingArtifacts.restore(VectorRoutingArtifacts.ROUTING_VERSION,
        coarseBytes, offsetBytes, 1.1f, 2, VectorDistanceMetric.L2, leaves);

    assertEquals(0, TwoLevelKMeansBootstrap$.MODULE$.assignOne(
        restored, new float[] {0.0f, 0.0f}, 1.1f));
    assertEquals(coarseBytes.position(), 0, "Restoration must not consume persisted bytes");
    assertEquals(offsetBytes.position(), 0, "Restoration must not consume persisted bytes");
    String digest = VectorRoutingArtifacts.digest(coarse, leaves, offsets, 1.1f);
    assertEquals(64, digest.length());
    assertEquals(digest, VectorRoutingArtifacts.digest(coarse, leaves, offsets, 1.1f));
    assertNotEquals(digest, VectorRoutingArtifacts.digest(coarse, leaves, offsets, 1.2f));
    assertNotEquals(digest, VectorRoutingArtifacts.digest(coarse, leaves, new int[] {0, 2, 2}, 1.1f));
    assertNotEquals(digest, VectorRoutingArtifacts.digest(coarse,
        new float[][] {{100.0f, 0.0f}, {12.0f, 0.0f}}, offsets, 1.1f));
  }

  @Test
  void rejectsInvalidSerializedRoutingGeometry() {
    float[][] leaves = {{1.0f}, {11.0f}};
    ByteBuffer validOffsets = VectorRoutingArtifacts.serializeIntArray(new int[] {0, 1, 2});
    assertThrows(HoodieMetadataException.class, () -> VectorRoutingArtifacts.restore(
        VectorRoutingArtifacts.ROUTING_VERSION + 1,
        VectorRoutingArtifacts.serializeFloatMatrix(new float[][] {{0.0f}, {10.0f}}),
        validOffsets, 1.1f, 1, VectorDistanceMetric.L2, leaves));
    assertThrows(HoodieMetadataException.class, () -> VectorRoutingArtifacts.restore(
        VectorRoutingArtifacts.ROUTING_VERSION, ByteBuffer.wrap(new byte[] {1}),
        validOffsets, 1.1f, 1, VectorDistanceMetric.L2, leaves));
    assertThrows(HoodieMetadataException.class, () -> VectorRoutingArtifacts.restore(
        VectorRoutingArtifacts.ROUTING_VERSION,
        VectorRoutingArtifacts.serializeFloatMatrix(new float[][] {{0.0f}, {10.0f}}),
        VectorRoutingArtifacts.serializeIntArray(new int[] {0, 2, 1}), 1.1f, 1, VectorDistanceMetric.L2, leaves));
    assertThrows(HoodieMetadataException.class, () -> VectorRoutingArtifacts.restore(
        VectorRoutingArtifacts.ROUTING_VERSION,
        VectorRoutingArtifacts.serializeFloatMatrix(new float[][] {{0.0f}, {10.0f}}),
        validOffsets, 1.1f, 1, null, leaves));
  }

  @Test
  void manifestRestoreRejectsMissingOrMismatchedArtifacts() {
    HoodieVectorIndexManifest manifest = new HoodieVectorIndexManifest();
    manifest.setDimension(2);
    manifest.setMetric("L2");
    float[][] coarse = {{0.0f, 0.0f}, {10.0f, 0.0f}};
    float[][] leaves = {{100.0f, 0.0f}, {11.0f, 0.0f}};
    int[] offsets = {0, 1, 2};
    assertThrows(HoodieMetadataException.class, () -> VectorRoutingArtifacts.restore(manifest, leaves));

    manifest.setRoutingVersion(VectorRoutingArtifacts.ROUTING_VERSION);
    manifest.setRoutingCoarseCentroids(VectorRoutingArtifacts.serializeFloatMatrix(coarse));
    manifest.setRoutingLeafOffsets(VectorRoutingArtifacts.serializeIntArray(offsets));
    manifest.setRoutingExpandRatio(1.1f);
    manifest.setRoutingArtifactDigest(VectorRoutingArtifacts.digest(coarse, leaves, offsets, 1.1f));
    assertEquals(0, TwoLevelKMeansBootstrap$.MODULE$.assignOne(
        VectorRoutingArtifacts.restore(manifest, leaves), new float[] {0.0f, 0.0f}, 1.1f));

    manifest.setRoutingArtifactDigest("wrong");
    assertThrows(HoodieMetadataException.class, () -> VectorRoutingArtifacts.restore(manifest, leaves));
  }

  @Test
  void rejectsInvalidPersistedLeafOffsets() {
    assertThrows(IllegalArgumentException.class, () ->
        TwoLevelKMeansBootstrap$.MODULE$.restore(
            new float[][] {{0.0f}, {10.0f}},
            new float[][] {{1.0f}, {11.0f}},
            new int[] {0, 2, 1}, VectorDistanceMetric.L2));
  }

  @Test
  void cosineAssignmentStoresAVectorWhereTheCosinePrunerProbesFirst() {
    // Leaf 0 = 0.5*u1, leaf 1 = 0.95*u2; v has cosine 0.25 to u1 and 0.30 to u2. Squared L2 favours
    // the short leaf 0, cosine favours leaf 1: a cosine index must store v in leaf 1.
    float[][] leaves = {{0.5f, 0.0f, 0.0f}, {0.0f, 0.95f, 0.0f}};
    float[] v = {0.25f, 0.30f, (float) Math.sqrt(1.0 - 0.25 * 0.25 - 0.30 * 0.30)};

    assertEquals(1, assign(VectorDistanceMetric.COSINE, leaves, v));
    assertEquals(0, assign(VectorDistanceMetric.L2, leaves, v));
  }

  @Test
  void dotProductAssignmentStoresAVectorWhereTheDotProductPrunerProbesFirst() {
    // Leaf 0 = 0.5*u1, leaf 1 = 0.95*u2; w has cosine 0.6 to u1 and 0.5 to u2. Cosine and squared L2
    // favour leaf 0, but the longer leaf 1 has the larger inner product (0.475 vs 0.3).
    float[][] leaves = {{0.5f, 0.0f, 0.0f}, {0.0f, 0.95f, 0.0f}};
    float[] w = {0.6f, 0.5f, (float) Math.sqrt(1.0 - 0.6 * 0.6 - 0.5 * 0.5)};

    assertEquals(1, new VectorIndexPruner(leaves, VectorDistanceMetric.DOT_PRODUCT).findTopClusters(w, 1)[0]);
    assertEquals(1, assign(VectorDistanceMetric.DOT_PRODUCT, leaves, w));
    assertEquals(0, assign(VectorDistanceMetric.COSINE, leaves, w));
    assertEquals(0, assign(VectorDistanceMetric.L2, leaves, w));
  }

  @Test
  void manifestMetricSelectsTheAssignmentRanking() {
    float[][] coarse = {{0.0f, 0.0f, 1.0f}};
    float[][] leaves = {{0.5f, 0.0f, 0.0f}, {0.0f, 0.95f, 0.0f}};
    int[] offsets = {0, 2};
    float[] v = {0.25f, 0.30f, (float) Math.sqrt(1.0 - 0.25 * 0.25 - 0.30 * 0.30)};
    HoodieVectorIndexManifest manifest = new HoodieVectorIndexManifest();
    manifest.setDimension(3);
    manifest.setRoutingVersion(VectorRoutingArtifacts.ROUTING_VERSION);
    manifest.setRoutingCoarseCentroids(VectorRoutingArtifacts.serializeFloatMatrix(coarse));
    manifest.setRoutingLeafOffsets(VectorRoutingArtifacts.serializeIntArray(offsets));
    manifest.setRoutingExpandRatio(1.1f);
    manifest.setRoutingArtifactDigest(VectorRoutingArtifacts.digest(coarse, leaves, offsets, 1.1f));

    manifest.setMetric("COSINE");
    assertEquals(1, TwoLevelKMeansBootstrap$.MODULE$.assignOne(
        VectorRoutingArtifacts.restore(manifest, leaves), v, 1.1f));
    manifest.setMetric("L2");
    assertEquals(0, TwoLevelKMeansBootstrap$.MODULE$.assignOne(
        VectorRoutingArtifacts.restore(manifest, leaves), v, 1.1f));
    // Bootstrap persists DOT_PRODUCT as "DOT"; only the inner product sends w to the longer leaf 1.
    float[] w = {0.6f, 0.5f, (float) Math.sqrt(1.0 - 0.6 * 0.6 - 0.5 * 0.5)};
    manifest.setMetric("COSINE");
    assertEquals(0, TwoLevelKMeansBootstrap$.MODULE$.assignOne(
        VectorRoutingArtifacts.restore(manifest, leaves), w, 1.1f));
    manifest.setMetric("DOT");
    assertEquals(1, TwoLevelKMeansBootstrap$.MODULE$.assignOne(
        VectorRoutingArtifacts.restore(manifest, leaves), w, 1.1f));
    manifest.setMetric("UNKNOWN");
    assertThrows(HoodieMetadataException.class, () -> VectorRoutingArtifacts.restore(manifest, leaves));
  }

  @Test
  void assignedLeafIsThePrunersFirstProbeForEveryRoutedMetric() {
    // One coarse cell, so two-level routing cannot hide a ranking disagreement: for every vector
    // the stored leaf must be the leaf a query with that same vector probes first.
    Random random = new Random(7);
    int dimension = 16;
    float[][] leaves = new float[64][];
    for (int leaf = 0; leaf < leaves.length; leaf++) {
      leaves[leaf] = scaled(randomVector(random, dimension), 0.2f + 1.8f * random.nextFloat());
    }
    for (VectorDistanceMetric metric : VectorDistanceMetric.values()) {
      VectorIndexPruner pruner = new VectorIndexPruner(leaves, metric);
      for (int i = 0; i < 500; i++) {
        float[] v = scaled(randomVector(random, dimension), 0.1f + 3.0f * random.nextFloat());
        assertEquals(pruner.findTopClusters(v, 1)[0], assign(metric, leaves, v), metric + " vector " + i);
      }
    }
  }

  private static int assign(VectorDistanceMetric metric, float[][] leaves, float[] v) {
    float[][] coarse = {new float[leaves[0].length]};
    coarse[0][coarse[0].length - 1] = 1.0f;
    TwoLevelKMeansBootstrap.TwoLevelModel model = VectorRoutingArtifacts.restore(VectorRoutingArtifacts.ROUTING_VERSION,
        VectorRoutingArtifacts.serializeFloatMatrix(coarse),
        VectorRoutingArtifacts.serializeIntArray(new int[] {0, leaves.length}),
        1.1f, leaves[0].length, metric, leaves);
    return TwoLevelKMeansBootstrap$.MODULE$.assignOne(model, v, 1.1f);
  }

  private static float[] randomVector(Random random, int dimension) {
    float[] v = new float[dimension];
    for (int i = 0; i < dimension; i++) {
      v[i] = (float) random.nextGaussian();
    }
    return v;
  }

  private static float[] scaled(float[] v, float length) {
    double norm = 0;
    for (float x : v) {
      norm += x * x;
    }
    float factor = (float) (length / Math.sqrt(norm));
    float[] out = new float[v.length];
    for (int i = 0; i < v.length; i++) {
      out[i] = v[i] * factor;
    }
    return out;
  }
}
