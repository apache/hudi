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

import org.apache.hudi.common.vector.HoodieVectorSearchAlgorithm;

import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.configuration.ExecutionOptions;
import org.apache.flink.table.api.TableException;
import org.apache.flink.table.connector.source.VectorSearchTableSource;
import org.apache.flink.table.connector.source.search.VectorSearchFunctionProvider;

import java.io.IOException;
import java.util.Arrays;

/**
 * Version-specific hook that exposes a Hudi table source as a Flink {@link VectorSearchTableSource}.
 *
 * <p>Flink only added {@code VectorSearchTableSource} in 2.2. The interface lives in the version
 * module so that the shared {@code hudi-flink} module can implement a marker with the same name on
 * older Flink versions without importing the 2.2 API.
 */
public interface HoodieVectorSearchSupport extends VectorSearchTableSource {

  /**
   * Builds the shared algorithm with snapshot splits pinned by the table source.
   */
  HoodieVectorSearchAlgorithm getVectorSearchAlgorithm(int searchColumnIndex) throws IOException;

  boolean isSnapshotRead();

  boolean isStreamingRead();

  boolean isStreamingExecution();

  @Override
  default VectorSearchRuntimeProvider getSearchRuntimeProvider(VectorSearchContext context) {
    if (!isSnapshotRead()) {
      throw new TableException("VECTOR_SEARCH on a Hudi table requires query.type=snapshot");
    }
    if (isStreamingRead()) {
      throw new TableException(
          "VECTOR_SEARCH on a Hudi table does not support read.streaming.enabled=true");
    }
    if (isStreamingExecution()) {
      throw new TableException(
          "VECTOR_SEARCH on a Hudi table supports batch execution only");
    }
    RuntimeExecutionMode runtimeMode =
        context.runtimeConfig().getOptional(ExecutionOptions.RUNTIME_MODE).orElse(null);
    if (runtimeMode == RuntimeExecutionMode.STREAMING) {
      throw new TableException(
          "VECTOR_SEARCH on a Hudi table supports batch execution only");
    }
    int[][] searchColumns = context.getSearchColumns();
    if (searchColumns.length != 1 || searchColumns[0].length != 1) {
      throw new TableException(
          "Hudi vector search supports exactly one search column, but got "
              + Arrays.deepToString(searchColumns));
    }
    try {
      return VectorSearchFunctionProvider.of(
          new HoodieVectorSearchFunctionAdapter(
              getVectorSearchAlgorithm(searchColumns[0][0])));
    } catch (IOException e) {
      throw new TableException("Failed to resolve the Hudi snapshot for VECTOR_SEARCH", e);
    }
  }
}
