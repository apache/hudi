/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.spark

import org.apache.spark.executor.CommitDeniedException

/**
 * Asks the driver's output commit coordinator whether the current task attempt may commit its
 * output, the way Spark's own file writers do (`SparkHadoopMapRedUtil.commitTask`).
 *
 * The coordinator authorizes at most one attempt per partition of a stage, and denies every attempt
 * that asks after the stage has finished. Writers that put files at their final paths use it so
 * that an attempt Spark will not use (a superseded attempt of a resubmitted stage, a speculative
 * duplicate, or an attempt still running after its job ended) discards its files instead of keeping
 * them.
 *
 * Lives in the `org.apache.spark` package because the coordinator and [[CommitDeniedException]]
 * are `private[spark]`.
 */
object HoodieTaskCommitCoordination {

  /**
   * Spark's switch for output commit coordination; honored here the same way Spark's writers do.
   */
  val COORDINATION_ENABLED_KEY = "spark.hadoop.outputCommitCoordination.enabled"

  /**
   * Returns normally if the current task attempt is authorized to commit, or if coordination is
   * disabled or there is no task context. Otherwise throws [[CommitDeniedException]], which Spark
   * reports as `TaskCommitDenied`: it does not count towards the task's failures.
   *
   * A task attempt must call this at most once: the coordinator denies a second request even from
   * the attempt it authorized. Call it as the last step before returning the attempt's results,
   * since a failure of the authorized attempt after this point fails the stage on Spark 3.4.
   */
  def authorizeCommit(): Unit = {
    val ctx = TaskContext.get()
    val env = SparkEnv.get
    if (ctx == null || env == null || !env.conf.getBoolean(COORDINATION_ENABLED_KEY, defaultValue = true)) {
      return
    }
    val authorized = env.outputCommitCoordinator.canCommit(
      ctx.stageId(), ctx.stageAttemptNumber(), ctx.partitionId(), ctx.attemptNumber())
    if (!authorized) {
      throw new CommitDeniedException(
        s"Commit denied for stage ${ctx.stageId()}.${ctx.stageAttemptNumber()}, partition ${ctx.partitionId()}, "
          + s"attempt ${ctx.attemptNumber()}: another attempt was authorized, or the stage has finished",
        ctx.stageId(), ctx.partitionId(), ctx.attemptNumber())
    }
  }
}
