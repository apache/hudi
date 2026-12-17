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

package org.apache.hudi.source.split.assign;

import org.apache.hudi.configuration.OptionsResolver;

import org.apache.flink.configuration.Configuration;

/**
 * Factory class for creating {@link HoodieSplitAssigner}.
 */
public class HoodieSplitAssigners {

  public static boolean isFileIdRouting(Configuration config) {
    return !OptionsResolver.isMorWithBucketIndexUpsert(config) && !OptionsResolver.isAppendMode(config);
  }

  public static HoodieSplitAssigner createHoodieSplitAssigner(Configuration config, int parallelism) {
    return createHoodieSplitAssigner(config, parallelism, -1);
  }

  /** Legacy file-ID routing uses the reader's runtime key-group count. */
  public static HoodieSplitAssigner createHoodieSplitAssigner(Configuration config, int parallelism, int maxParallelism) {
    if (isFileIdRouting(config)) {
      return new DefaultHoodieSplitAssigner(parallelism, maxParallelism);
    }
    if (OptionsResolver.isMorWithBucketIndexUpsert(config)) {
      return new HoodieSplitBucketAssigner(parallelism, config);
    }
    return new HoodieSplitNumberAssigner(parallelism);
  }
}
