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

package org.apache.hudi.common.table.view;

import org.apache.hudi.common.config.EnumDescription;
import org.apache.hudi.common.config.EnumFieldDescription;

/**
 * What to do when a file group replaced by clustering holds a committed write that clustering did not read.
 */
@EnumDescription("Whether to look for committed writes that clustering has hidden, when loading a file system view. Clustering "
    + "replaces a file group as a whole, so a write that reaches the file group while it is being clustered is never read. "
    + "The check reads the clustering plan of each replaced file group. It covers the views of writers, table services and the "
    + "timeline server, but not queries.")
public enum LostWriteCheckMode {

  @EnumFieldDescription("Do not check.")
  OFF,

  @EnumFieldDescription("Log a warning with the file group and the hidden files.")
  WARN,

  @EnumFieldDescription("Fail the loading of the partition. This blocks writers and table services on the partition until the "
      + "check is relaxed, so it is meant for tests. Incremental timeline sync and stateless reads only warn.")
  FAIL
}
