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

package org.apache.hudi.sink.utils;

import org.apache.hudi.common.model.HoodieKey;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.sink.StreamWriteOperatorCoordinator;
import org.apache.hudi.sink.common.AbstractWriteFunction;
import org.apache.hudi.sink.event.WriteMetadataEvent;
import org.apache.hudi.sink.partitioner.BucketAssignFunction;

import org.apache.flink.runtime.operators.coordination.MockOperatorCoordinatorContext;
import org.apache.flink.runtime.operators.coordination.OperatorEvent;

import java.util.List;
import java.util.Map;

/**
 * Define the common interfaces for test function wrappers.
 */
public interface TestFunctionWrapper<I> {
  /**
   * Closes all the given resources in order and preserves any subsequent failures as suppressed exceptions.
   */
  static void closeAll(AutoCloseable... closeables) throws Exception {
    Exception firstException = null;
    for (AutoCloseable closeable : closeables) {
      if (closeable == null) {
        continue;
      }
      try {
        closeable.close();
      } catch (Exception e) {
        if (firstException == null) {
          firstException = e;
        } else {
          firstException.addSuppressed(e);
        }
      }
    }
    if (firstException != null) {
      throw firstException;
    }
  }

  /**
   * Open all the functions within this wrapper.
   */
  void openFunction() throws Exception;

  /**
   * Process the given input record {@code record}.
   */
  void invoke(I record) throws Exception;

  /**
   * Whether the function wrapper support streaming write index data to metadata table.
   */
  default boolean supportStreamingWriteIndex() {
    return false;
  }

  static WriteMetadataEvent[] dataEvents(PendingTransaction transaction) {
    return transaction.getBuffer().getDataWriteEventBuffer();
  }

  static WriteMetadataEvent[] indexEvents(PendingTransaction transaction) {
    return transaction.getBuffer().getIndexWriteEventBuffer();
  }

  /**
   * Returns the latest index event buffer sent by the index write tasks.
   */
  default WriteMetadataEvent[] getIndexEventBuffer() {
    throw new UnsupportedOperationException("Not supported yet.");
  }

  /**
   * Returns the latest event buffer sent by the write tasks.
   */
  default WriteMetadataEvent[] getEventBuffer() {
    return Option.ofNullable(getCoordinator().getPendingTransaction()).map(TestFunctionWrapper::dataEvents).orElse(null);
  }

  /**
   * Returns the event buffer sent by the write tasks with given checkpoint ID.
   */
  default WriteMetadataEvent[] getEventBuffer(long checkpointId) {
    return Option.ofNullable(getCoordinator().getPendingTransaction(checkpointId)).map(TestFunctionWrapper::dataEvents).orElse(null);
  }

  /**
   * Returns the next event sent to Coordinator.
   */
  OperatorEvent getNextEvent();

  /**
   * Returns the next event sent to subtask.
   */
  default OperatorEvent getNextSubTaskEvent() {
    throw new UnsupportedOperationException();
  }

  /**
   * Snapshot all the functions in the wrapper.
   */
  void checkpointFunction(long checkpointId) throws Exception;

  /**
   * End inputs for all the operators in the wrapper.
   */
  void endInput();

  /**
   * Mark checkpoint with id {code checkpointId} as success.
   */
  void checkpointComplete(long checkpointId);

  /**
   * Keep this interface for batch inline compaction job. The batch pipeline triggers the commit of Hudi table
   * with "endInput" events in the coordinator whereas there is no good chance to plug in the compaction sub-pipeline.
   */
  default void inlineCompaction() {
    throw new UnsupportedOperationException();
  }

  /**
   * Triggers the job failover, including the coordinator and the write tasks.
   */
  default void jobFailover() throws Exception {
    throw new UnsupportedOperationException();
  }

  /**
   * Triggers the coordinator failover separately.
   */
  default void coordinatorFails() throws Exception {
    throw new UnsupportedOperationException();
  }

  /**
   * Triggers Job level fail, so the coordinator need re-create a new instance.
   * @throws Exception
   */
  default void restartCoordinator() throws Exception {
    throw new UnsupportedOperationException();
  }

  /**
   * Returns the operator coordinator.
   */
  StreamWriteOperatorCoordinator getCoordinator();

  /**
   * Returns the write function.
   */
  AbstractWriteFunction getWriteFunction();

  /**
   * Returns the bucket assigner function
   */
  default BucketAssignFunction getBucketAssignFunction() {
    throw new UnsupportedOperationException();
  }

  /**
   * Returns the data buffer of the write task.
   */
  default Map<String, List<HoodieRecord>> getDataBuffer() {
    throw new UnsupportedOperationException();
  }

  /**
   * Returns the data buffer of the index write task.
   */
  default List<HoodieRecord> getIndexDataBuffer() {
    throw new UnsupportedOperationException();
  }

  /**
   * Mark checkpoint with id {code checkpointId} as failed.
   */
  default void checkpointFails(long checkpointId) {
    throw new UnsupportedOperationException();
  }

  /**
   * Returns the context of the coordinator.
   */
  default MockOperatorCoordinatorContext getCoordinatorContext() {
    throw new UnsupportedOperationException();
  }

  /**
   * Mark sub-task with id {@code taskId} as failed.
   */
  default void subTaskFails(int taskId, int attemptNumber) throws Exception {
    throw new UnsupportedOperationException();
  }

  /**
   * Returns whether the given key {@code key} is in the state store.
   */
  default boolean isKeyInState(HoodieKey key) {
    throw new UnsupportedOperationException();
  }

  /**
   * Returns whether the bootstrap function already bootstrapped.
   */
  default boolean isAlreadyBootstrap() throws Exception {
    throw new UnsupportedOperationException();
  }

  /**
   * Close this function wrapper.
   */
  void close() throws Exception;
}
