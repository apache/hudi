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

import org.apache.flink.table.data.RowData;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.table.functions.VectorSearchFunction;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;

/** Adapts the shared Hudi vector search algorithm to Flink's synchronous function API. */
public class HoodieVectorSearchFunctionAdapter extends VectorSearchFunction {

  private static final long serialVersionUID = 1L;

  private final HoodieVectorSearchAlgorithm delegate;

  public HoodieVectorSearchFunctionAdapter(HoodieVectorSearchAlgorithm delegate) {
    this.delegate = delegate;
  }

  @Override
  public void open(FunctionContext context) throws Exception {
    delegate.open();
  }

  @Override
  public Collection<RowData> vectorSearch(int topK, RowData queryData) throws IOException {
    Collection<?> results;
    try {
      results = delegate.vectorSearch(topK, queryData);
    } catch (IOException e) {
      throw e;
    } catch (Exception e) {
      throw new IOException("Hudi vector search failed", e);
    }
    Collection<RowData> rows = new ArrayList<>(results.size());
    for (Object result : results) {
      rows.add((RowData) result);
    }
    return rows;
  }

  @Override
  public void close() throws Exception {
    delegate.close();
    super.close();
  }
}
