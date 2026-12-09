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
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExecutionOptions;
import org.apache.flink.table.api.TableException;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.VectorSearchTableSource.VectorSearchContext;
import org.apache.flink.table.connector.source.VectorSearchTableSource.VectorSearchRuntimeProvider;
import org.apache.flink.table.connector.source.search.VectorSearchFunctionProvider;
import org.apache.flink.table.functions.VectorSearchFunction;
import org.apache.flink.table.runtime.connector.source.VectorSearchRuntimeProviderContext;
import org.junit.jupiter.api.Test;

import java.util.Collection;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Tests for the vector search provider wiring in {@link HoodieVectorSearchSupport}. */
class TestHoodieVectorSearchSupport {

  @Test
  void testProviderCreatesSyncFunction() {
    HoodieVectorSearchSupport support = support(true, false, false);
    VectorSearchContext context = context(RuntimeExecutionMode.BATCH);

    VectorSearchRuntimeProvider provider = support.getSearchRuntimeProvider(context);

    VectorSearchFunctionProvider functionProvider =
        assertInstanceOf(VectorSearchFunctionProvider.class, provider);
    VectorSearchFunction function = functionProvider.createVectorSearchFunction();
    assertInstanceOf(HoodieVectorSearchFunctionAdapter.class, function);
  }

  @Test
  void testNonSnapshotReadIsRejected() {
    HoodieVectorSearchSupport support = support(false, false, false);
    VectorSearchContext context = context(RuntimeExecutionMode.BATCH);

    assertThrows(TableException.class, () -> support.getSearchRuntimeProvider(context));
  }

  @Test
  void testStreamingReadIsRejected() {
    HoodieVectorSearchSupport support = support(true, true, false);
    VectorSearchContext context = context(RuntimeExecutionMode.BATCH);

    assertThrows(TableException.class, () -> support.getSearchRuntimeProvider(context));
  }

  @Test
  void testStreamingRuntimeModeIsRejected() {
    HoodieVectorSearchSupport support = support(true, false, false);
    VectorSearchContext context = context(RuntimeExecutionMode.STREAMING);

    TableException exception =
        assertThrows(
            TableException.class, () -> support.getSearchRuntimeProvider(context));
    assertTrue(exception.getMessage().contains("batch execution only"));
  }

  @Test
  void testStreamingExecutionIsRejected() {
    HoodieVectorSearchSupport support = support(true, false, true);
    VectorSearchContext context = context(RuntimeExecutionMode.BATCH);

    TableException exception =
        assertThrows(
            TableException.class, () -> support.getSearchRuntimeProvider(context));
    assertTrue(exception.getMessage().contains("batch execution only"));
  }

  @Test
  void testMultipleSearchColumnsAreRejected() {
    HoodieVectorSearchSupport support = support(true, false, false);
    VectorSearchContext context =
        new VectorSearchRuntimeProviderContext(
            new int[][] {{1}, {0}}, batchConfig());

    assertThrows(TableException.class, () -> support.getSearchRuntimeProvider(context));
  }

  private static VectorSearchContext context(RuntimeExecutionMode runtimeMode) {
    Configuration config = batchConfig();
    config.set(ExecutionOptions.RUNTIME_MODE, runtimeMode);
    return new VectorSearchRuntimeProviderContext(new int[][] {{1}}, config);
  }

  private static Configuration batchConfig() {
    Configuration config = new Configuration();
    config.set(ExecutionOptions.RUNTIME_MODE, RuntimeExecutionMode.BATCH);
    return config;
  }

  private static HoodieVectorSearchSupport support(boolean snapshotRead, boolean streamingRead, boolean streamingExecution) {
    return new HoodieVectorSearchSupport() {
      @Override
      public HoodieVectorSearchAlgorithm getVectorSearchAlgorithm(int searchColumnIndex) {
        return new HoodieVectorSearchAlgorithm() {
          @Override
          public void open() {
          }

          @Override
          public Collection<?> vectorSearch(int topK, Object queryData) {
            return Collections.emptyList();
          }

          @Override
          public void close() {
          }
        };
      }

      @Override
      public boolean isSnapshotRead() {
        return snapshotRead;
      }

      @Override
      public boolean isStreamingRead() {
        return streamingRead;
      }

      @Override
      public boolean isStreamingExecution() {
        return streamingExecution;
      }

      @Override
      public DynamicTableSource copy() {
        return this;
      }

      @Override
      public String asSummaryString() {
        return "test-vector-search-source";
      }
    };
  }
}


