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

package org.apache.hudi.table.action.bootstrap;

import org.apache.hudi.common.util.Option;
import org.apache.hudi.table.action.HoodieWriteMetadata;

import lombok.AllArgsConstructor;
import lombok.Getter;

import java.util.Collections;
import java.util.List;

/**
 * Write Result for a bootstrap operation.
 */
@AllArgsConstructor
@Getter
public class HoodieBootstrapWriteMetadata<O> {

  private final Option<HoodieWriteMetadata<O>> metadataBootstrapResult;
  private final Option<HoodieWriteMetadata<O>> fullBootstrapResult;
  /**
   * Partitions selected for {@link org.apache.hudi.client.bootstrap.BootstrapMode#REGISTER_ONLY}, which the write client
   * registers in place once the rest of the bootstrap completed.
   */
  private final List<String> registerOnlyPartitions;

  public HoodieBootstrapWriteMetadata(Option<HoodieWriteMetadata<O>> metadataBootstrapResult, Option<HoodieWriteMetadata<O>> fullBootstrapResult) {
    this(metadataBootstrapResult, fullBootstrapResult, Collections.emptyList());
  }
}
