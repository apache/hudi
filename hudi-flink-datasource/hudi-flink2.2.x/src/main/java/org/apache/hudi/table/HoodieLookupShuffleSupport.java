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

import org.apache.hudi.common.util.Option;

import org.apache.flink.api.common.TaskInfo;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.table.api.config.ExecutionConfigOptions;
import org.apache.flink.table.connector.source.LookupTableSource;
import org.apache.flink.table.connector.source.abilities.SupportsLookupCustomShuffle;
import org.apache.flink.table.functions.FunctionContext;

/** Access to the lookup shuffle API introduced in Flink 2.0. */
public interface HoodieLookupShuffleSupport extends SupportsLookupCustomShuffle {

  /** Flink 2.1 introduced this option to preserve per-key ordering in async lookup joins. */
  Option<ConfigOption<Boolean>> ASYNC_LOOKUP_KEY_ORDERED =
      Option.of(ExecutionConfigOptions.TABLE_EXEC_ASYNC_LOOKUP_KEY_ORDERED);

  static boolean preferCustomShuffle(LookupTableSource.LookupContext context) {
    return context.preferCustomShuffle();
  }

  static TaskInfo getTaskInfo(FunctionContext context) {
    return context.getTaskInfo();
  }
}
