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

package org.apache.hudi.client.bootstrap;

import org.apache.hudi.storage.StoragePath;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Unit tests of {@link ZeroCopyBootstrapPartitionRegistrar} that need no table.
 */
public class TestZeroCopyBootstrapPartitionRegistrar {

  @ParameterizedTest
  @CsvSource({
      "s3://bucket/table, s3://bucket/table, true",
      "s3://bucket/table, s3a://bucket/table/source/, true",
      "s3://bucket/db/table, s3://bucket/db, true",
      "s3://bucket/table, s3://bucket/, true",
      "file:/tmp/table, /tmp/table/source, true",
      "hdfs://nn/table, hdfs:///table/source, true",
      "s3://bucket/table, s3://bucket/table_source, false",
      "s3://bucket/table, s3://other/table, false",
      "s3://bucket/table, gs://bucket/table, false"})
  public void testOverlaps(String tableBasePath, String sourceBasePath, boolean expected) {
    assertEquals(expected, ZeroCopyBootstrapPartitionRegistrar.overlaps(new StoragePath(tableBasePath), new StoragePath(sourceBasePath)));
    assertEquals(expected, ZeroCopyBootstrapPartitionRegistrar.overlaps(new StoragePath(sourceBasePath), new StoragePath(tableBasePath)));
  }
}
