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

package org.apache.hudi.utilities.unstructured.embedding.balance;

import org.apache.hudi.utilities.sources.blob.BlobTableSchema;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;

import java.util.ArrayList;
import java.util.List;

/**
 * The plan an {@code AssignmentBalancingStrategy} makes for a batch: {@code numPartitions} and a Dataset with, for each source
 * version ({@link BlobTableSchema#KEY_COLUMNS}), its {@link #PARTITION} (INT in [0, numPartitions)).
 */
public class BalancingAssignment {

  public static final String PARTITION = "_balance_partition";

  private final int numPartitions;
  private final Dataset<Row> assignment;

  public BalancingAssignment(int numPartitions, Dataset<Row> assignment) {
    if (numPartitions <= 0) {
      throw new IllegalArgumentException("numPartitions must be positive, got " + numPartitions);
    }
    this.numPartitions = numPartitions;
    this.assignment = assignment;
  }

  /**
   * @return the assignment schema for {@code rows}: its source version key columns ({@link BlobTableSchema#KEY_COLUMNS}), with
   *     their own types, then {@link #PARTITION}, so the assignment joins back to the rows column for column
   */
  public static StructType schemaFor(StructType rows) {
    List<StructField> fields = new ArrayList<>();
    for (String key : BlobTableSchema.KEY_COLUMNS) {
      fields.add(rows.apply(key));
    }
    fields.add(DataTypes.createStructField(PARTITION, DataTypes.IntegerType, false));
    return DataTypes.createStructType(fields);
  }

  public int getNumPartitions() {
    return numPartitions;
  }

  public Dataset<Row> getAssignment() {
    return assignment;
  }
}
