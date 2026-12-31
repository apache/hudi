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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hudi.metadata;

import org.apache.hudi.avro.model.HoodieVectorIndexManifest;
import org.apache.hudi.common.index.vector.VectorArtifactIdentity;
import org.apache.hudi.common.index.vector.VectorDistanceMetric;
import org.apache.hudi.exception.HoodieMetadataException;
import org.apache.hudi.spark.index.vector.TwoLevelKMeansBootstrap;
import org.apache.hudi.spark.index.vector.TwoLevelKMeansBootstrap$;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;

/** Serialization and validation for generation-scoped two-level routing artifacts. */
public final class VectorRoutingArtifacts {

  public static final int ROUTING_VERSION = VectorArtifactIdentity.ROUTING_VERSION;

  private VectorRoutingArtifacts() {
  }

  public static String digest(
      float[][] coarseCentroids,
      float[][] leafCentroids,
      int[] leafOffsets,
      float expandRatio) {
    return VectorArtifactIdentity.routingDigest(
        coarseCentroids, leafCentroids, leafOffsets, expandRatio);
  }

  static ByteBuffer serializeFloatMatrix(float[][] values) {
    int columns = values.length == 0 ? 0 : values[0].length;
    ByteBuffer buffer = ByteBuffer.allocate(values.length * columns * Float.BYTES).order(ByteOrder.LITTLE_ENDIAN);
    for (float[] row : values) {
      if (row.length != columns) {
        throw new IllegalArgumentException("Routing centroid rows must have a consistent dimension");
      }
      for (float value : row) {
        if (!Float.isFinite(value)) {
          throw new IllegalArgumentException("Routing centroids must contain only finite values");
        }
        buffer.putFloat(value);
      }
    }
    buffer.flip();
    return buffer;
  }

  static ByteBuffer serializeIntArray(int[] values) {
    ByteBuffer buffer = ByteBuffer.allocate(values.length * Integer.BYTES).order(ByteOrder.LITTLE_ENDIAN);
    for (int value : values) {
      buffer.putInt(value);
    }
    buffer.flip();
    return buffer;
  }

  public static TwoLevelKMeansBootstrap.TwoLevelModel restore(HoodieVectorIndexManifest manifest, float[][] leafCentroids) {
    if (manifest.getRoutingVersion() == null
        || manifest.getRoutingCoarseCentroids() == null
        || manifest.getRoutingLeafOffsets() == null
        || manifest.getRoutingExpandRatio() == null
        || manifest.getRoutingArtifactDigest() == null
        || manifest.getRoutingArtifactDigest().toString().isEmpty()) {
      throw new HoodieMetadataException("ACTIVE vector generation lacks persisted two-level routing geometry; rebuild before updating");
    }
    TwoLevelKMeansBootstrap.TwoLevelModel model = restore(manifest.getRoutingVersion(), manifest.getRoutingCoarseCentroids(),
        manifest.getRoutingLeafOffsets(), manifest.getRoutingExpandRatio(), manifest.getDimension(),
        routingMetric(manifest.getMetric()), leafCentroids);
    String actual = digest(model.coarseCentroids(), leafCentroids, model.leafOffsets(),
        manifest.getRoutingExpandRatio());
    if (!actual.equals(manifest.getRoutingArtifactDigest().toString())) {
      throw new HoodieMetadataException("ACTIVE vector generation routing artifact digest does not match persisted centroids");
    }
    return model;
  }

  public static TwoLevelKMeansBootstrap.TwoLevelModel restore(
      int routingVersion,
      ByteBuffer coarseCentroidBytes,
      ByteBuffer leafOffsetBytes,
      float routingExpandRatio,
      int dimension,
      VectorDistanceMetric metric,
      float[][] leafCentroids) {
    if (routingVersion != ROUTING_VERSION
        || !Float.isFinite(routingExpandRatio)
        || routingExpandRatio < 1.0f
        || metric == null) {
      throw new HoodieMetadataException("ACTIVE vector generation has unsupported routing geometry");
    }
    float[][] coarseCentroids = decodeFloatMatrix(
        coarseCentroidBytes, dimension, "routing coarse centroids");
    int[] leafOffsets = decodeIntArray(leafOffsetBytes, "routing leaf offsets");
    try {
      return TwoLevelKMeansBootstrap$.MODULE$.restore(
          coarseCentroids, leafCentroids, leafOffsets, metric);
    } catch (IllegalArgumentException exception) {
      throw new HoodieMetadataException("ACTIVE vector generation has invalid routing artifacts", exception);
    }
  }

  /** Maps the manifest's metric name (bootstrap writes DOT_PRODUCT as "DOT"); unknown names are not routable. */
  private static VectorDistanceMetric routingMetric(CharSequence manifestMetric) {
    String name = manifestMetric == null ? "" : manifestMetric.toString();
    if ("DOT".equals(name)) {
      return VectorDistanceMetric.DOT_PRODUCT;
    }
    for (VectorDistanceMetric metric : VectorDistanceMetric.values()) {
      if (metric.name().equals(name)) {
        return metric;
      }
    }
    return null;
  }

  private static float[][] decodeFloatMatrix(ByteBuffer source, int columns, String name) {
    ByteBuffer values = source.duplicate().order(ByteOrder.LITTLE_ENDIAN);
    int rowBytes = columns * Float.BYTES;
    if (columns <= 0 || values.remaining() == 0 || values.remaining() % rowBytes != 0) {
      throw new HoodieMetadataException("Invalid " + name + " payload size");
    }
    float[][] result = new float[values.remaining() / rowBytes][columns];
    for (int row = 0; row < result.length; row++) {
      for (int column = 0; column < columns; column++) {
        float value = values.getFloat();
        if (!Float.isFinite(value)) {
          throw new HoodieMetadataException(name + " contains a non-finite value");
        }
        result[row][column] = value;
      }
    }
    return result;
  }

  private static int[] decodeIntArray(ByteBuffer source, String name) {
    ByteBuffer values = source.duplicate().order(ByteOrder.LITTLE_ENDIAN);
    if (values.remaining() == 0 || values.remaining() % Integer.BYTES != 0) {
      throw new HoodieMetadataException("Invalid " + name + " payload size");
    }
    int[] result = new int[values.remaining() / Integer.BYTES];
    for (int index = 0; index < result.length; index++) {
      result[index] = values.getInt();
    }
    return result;
  }
}
