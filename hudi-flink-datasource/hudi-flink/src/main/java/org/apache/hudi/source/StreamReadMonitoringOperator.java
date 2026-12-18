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

package org.apache.hudi.source;

import org.apache.hudi.utils.SourceContextUtils;

import org.apache.flink.runtime.io.network.api.writer.ResultPartitionWriter;
import org.apache.flink.streaming.api.operators.StreamSource;

/** Initializes split assignment with the reader's runtime parallelism. */
public class StreamReadMonitoringOperator extends StreamSource<SplitBatch, StreamReadMonitoringFunction> {
  private static final long serialVersionUID = 1L;

  public StreamReadMonitoringOperator(StreamReadMonitoringFunction function) {
    super(function);
  }

  @Override
  public void open() throws Exception {
    // The monitor's only output feeds split_reader. Flink's keyBy uses this writer's key-group
    // count, which may come from a checkpoint after rescaling.
    ResultPartitionWriter writer = getContainingTask().getEnvironment().getWriter(0);
    getUserFunction().initializeSplitAssigner(writer.getNumberOfSubpartitions(), writer.getNumTargetKeyGroups(),
        SourceContextUtils.isUnalignedCheckpointsEnabled(getContainingTask()));
    super.open();
  }
}
