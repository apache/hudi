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

package org.apache.hudi.common.vector;

import java.util.Collection;

/**
 * Version-neutral exact vector search algorithm.
 *
 * <p>The shared Flink module implements this with Flink's {@code RowData}; the Flink 2.2 module
 * adapts it to {@code VectorSearchFunction}. Keeping the contract in {@code hudi-common} avoids a
 * circular dependency between {@code hudi-flink} and the version-specific Flink module.
 */
public interface HoodieVectorSearchAlgorithm {

  void open() throws Exception;

  Collection<?> vectorSearch(int topK, Object queryData) throws Exception;

  void close() throws Exception;
}
