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

package org.apache.hudi.common;

import java.io.Serializable;

/**
 * A deletion vector a {@link DeletionVectorWriter} wrote for a data file. It travels from the task to the driver in the
 * write stat, where {@link HoodieTableFormat#commit} reads it, and holds what that commit needs, such as the deletion
 * vector it replaces. It is not stored in the timeline.
 */
public interface DeletionVectorWriteResult extends Serializable {

  /**
   * Returns the full path of the base file the deletion vector is for.
   */
  String dataFilePath();

  /**
   * Returns the reference to the deletion vector, which {@link DeletionVectorSupport#read} reads before the commit too.
   */
  DeletionVectorRef ref();

  /**
   * Returns the number of bytes written for the deletion vector.
   */
  long sizeInBytes();
}
