/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.spark.sql.hudi.common

import org.apache.hudi.common.util.PartitionPathEncodeUtils
import org.apache.hudi.sync.common.model.PartitionValueExtractor

import java.util

/**
 * Extracts the value of a single partition column from a partition path that is not hive-style,
 * reading the default partition back as an empty value.
 */
class MockEmptyDefaultPartitionValueExtractor extends PartitionValueExtractor {

  override def extractPartitionValuesInPath(partitionPath: String): util.List[String] = {
    util.Collections.singletonList(
      if (partitionPath == PartitionPathEncodeUtils.DEFAULT_PARTITION_PATH) "" else partitionPath)
  }
}
