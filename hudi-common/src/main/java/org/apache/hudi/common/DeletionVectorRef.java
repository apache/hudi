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
 * Reference to the deletion vector of one base file, created by the table format that stores it.
 *
 * <p>Hudi does not read what a reference holds, such as where the deletion vector is stored: it carries the reference
 * from the driver to the reader of the base file and reads the deleted positions through
 * {@link DeletionVectorSupport#read}.
 */
public interface DeletionVectorRef extends Serializable {

  /**
   * Returns whether the base file has no live row in the format state the reference was resolved for, in which case
   * the base file is not read at all.
   */
  boolean deletesAllRows();
}
