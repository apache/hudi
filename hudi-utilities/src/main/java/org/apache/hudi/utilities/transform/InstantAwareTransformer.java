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

package org.apache.hudi.utilities.transform;

import org.apache.hudi.ApiMaturityLevel;
import org.apache.hudi.PublicAPIClass;
import org.apache.hudi.PublicAPIMethod;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.table.HoodieTableMetaClient;

import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

/**
 * A {@link Transformer} that writes files for the instant of the round, and so is given that instant.
 *
 * <p>A transformer chain with one makes the streamer start the round's commit (REQUESTED) once the source returned data, and move
 * it to INFLIGHT right before the instant-aware transformer runs ({@link #apply(JavaSparkContext, SparkSession, Dataset,
 * TypedProperties, String, Runnable)}), so every file the transformer writes for the instant follows the write protocol: its
 * CREATE marker first, then the file, under an inflight instant, and a rollback of the instant removes it. The round's write then
 * takes the instant that is already INFLIGHT. A chain without one runs as before: no instant exists while it transforms.
 *
 * <p>Files the transformer writes are not in the commit's write stats, so they survive the commit only under the table's meta
 * folder; marker reconciliation deletes them anywhere else.
 *
 * <p>An instant-aware transformer also takes the streamer's commit hooks ({@link #onPreCommit}, {@link #onCommit}) and is closed
 * with the streamer ({@link #close()}). One that needs only those and writes no file for the instant answers false to
 * {@link #needsInstant()}, so its round runs as stock.
 */
@PublicAPIClass(maturity = ApiMaturityLevel.EVOLVING)
public interface InstantAwareTransformer extends Transformer, AutoCloseable {

  /** Releases driver resources owned by this transformer when the streamer stops or rebuilds it. */
  @Override
  @PublicAPIMethod(maturity = ApiMaturityLevel.EVOLVING)
  default void close() {
  }

  /**
   * Transforms the source dataset for the round that writes to {@code instantTime}.
   *
   * @param jsc          JavaSparkContext
   * @param sparkSession Spark Session
   * @param rowDataset   Source DataSet
   * @param properties   Config properties
   * @param instantTime  the INFLIGHT instant of the round
   * @return Transformed Dataset
   */
  @PublicAPIMethod(maturity = ApiMaturityLevel.EVOLVING)
  Dataset<Row> apply(JavaSparkContext jsc, SparkSession sparkSession, Dataset<Row> rowDataset, TypedProperties properties, String instantTime);

  /**
   * Transforms the source dataset for the round that writes to {@code instantTime}, which is still REQUESTED: {@code toInflight}
   * moves it to INFLIGHT, and must run before this transformer writes any file for the instant (running it again does nothing).
   * The default moves it at once and calls {@link #apply(JavaSparkContext, SparkSession, Dataset, TypedProperties, String)}.
   *
   * @param toInflight moves the instant to INFLIGHT
   * @return Transformed Dataset
   */
  @PublicAPIMethod(maturity = ApiMaturityLevel.EVOLVING)
  default Dataset<Row> apply(JavaSparkContext jsc, SparkSession sparkSession, Dataset<Row> rowDataset, TypedProperties properties,
                             String instantTime, Runnable toInflight) {
    toInflight.run();
    return apply(jsc, sparkSession, rowDataset, properties, instantTime);
  }

  /**
   * Whether this transformer writes files for the round's instant, so the streamer starts the instant before it. True; a
   * transformer that wraps others (a chain) answers for what it wraps, and one that only takes the commit hooks answers false.
   */
  @PublicAPIMethod(maturity = ApiMaturityLevel.EVOLVING)
  default boolean needsInstant() {
    return true;
  }

  /**
   * Invoked on the driver after a durable table commit and the source's commit callback, in a round that starts its instant before
   * the transformer ({@link #needsInstant()}); any other round runs as stock and is not called back. The default performs no
   * action. A failure stops post-commit processing; the completed table commit is retained.
   */
  @PublicAPIMethod(maturity = ApiMaturityLevel.EVOLVING)
  default void onCommit(JavaSparkContext jsc, SparkSession sparkSession, TypedProperties properties, String instantTime) {
  }

  /**
   * Invoked on the driver inside the data-table commit transaction, after the write and before the instant completes; a failure
   * aborts the commit, so nothing of the round becomes durable. It is invoked in every round of a stream with this transformer,
   * including a round that is not called back by {@link #onCommit}, so work staged here must not depend on {@link #onCommit} to be
   * published or cleaned up. The default performs no action. Implementations must not acquire
   * the table lock again: the commit already holds it when the writer's configuration requires one (a single writer without a
   * lock provider commits unlocked). To refuse the round, throw
   * {@link org.apache.hudi.utilities.exception.HoodiePreCommitRefusalException}: the streamer then rolls the refused instant back
   * before it rethrows. Any other failure also aborts the commit, but leaves the instant to the failed-writes cleaner.
   *
   * @param jsc          the job's JavaSparkContext
   * @param sparkSession the job's SparkSession
   * @param properties   the commit's write config properties, a copy this call may change
   * @param instantTime  the instant being committed
   * @param metaClient   the meta client of the table being committed, as the write client's commit sees it. Its timeline is
   *                     loaded before the commit takes the lock and is not reloaded inside it (conflict resolution uses a table
   *                     of its own), so an implementation must reload it before reading the timeline.
   */
  @PublicAPIMethod(maturity = ApiMaturityLevel.EVOLVING)
  default void onPreCommit(JavaSparkContext jsc, SparkSession sparkSession, TypedProperties properties, String instantTime,
                           HoodieTableMetaClient metaClient) {
  }
}
