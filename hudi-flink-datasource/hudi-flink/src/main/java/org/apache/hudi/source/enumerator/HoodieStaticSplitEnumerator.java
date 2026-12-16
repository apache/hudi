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

package org.apache.hudi.source.enumerator;

import org.apache.hudi.source.HoodieScanContext;
import org.apache.hudi.source.split.HoodieSourceSplit;
import org.apache.hudi.source.split.HoodieSplitProvider;

import org.apache.flink.api.connector.source.SplitEnumeratorContext;

import javax.annotation.Nullable;

/**
 *  Static Hoodie split enumerator that only handles with a bounded number of hudi commits.
 */
public class HoodieStaticSplitEnumerator extends AbstractHoodieSplitEnumerator {

  public HoodieStaticSplitEnumerator(
      String tableName, SplitEnumeratorContext<HoodieSourceSplit> enumeratorContext, HoodieSplitProvider provider) {
    this(tableName, enumeratorContext, provider, null, false);
  }

  public HoodieStaticSplitEnumerator(String tableName, SplitEnumeratorContext<HoodieSourceSplit> enumeratorContext,
                                     HoodieSplitProvider provider, @Nullable HoodieScanContext scanContext, boolean restored) {
    super(tableName, enumeratorContext, provider, scanContext, restored);
  }

  @Override
  protected boolean shouldWaitForMoreSplits() {
    return false;
  }
}
