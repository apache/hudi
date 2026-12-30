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

package org.apache.hudi.common.model;

import org.apache.hudi.common.DeletionVectorRef;
import org.apache.hudi.common.DeletionVectorWriteResult;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.Getter;
import lombok.Setter;
import org.apache.avro.reflect.AvroIgnore;

import java.util.ArrayList;
import java.util.List;

/**
 * Statistics about a single Hoodie delta log operation.
 */
@Getter
@Setter
@JsonIgnoreProperties(ignoreUnknown = true)
@SuppressWarnings("rawtypes")
public class HoodieDeltaWriteStat extends HoodieWriteStat {

  private int logVersion;
  private long logOffset;
  private String baseFile;
  private List<String> logFiles = new ArrayList<>();
  /**
   * The deletion vectors the write produced, for the commit of the table format. Not stored in the timeline, as the
   * table format is the only record of where a deletion vector is, and left out by {@link #copy}, as are the three fields below.
   */
  @JsonIgnore
  @AvroIgnore
  private List<DeletionVectorWriteResult> deletionVectors = new ArrayList<>();
  /**
   * The file the deletion vectors were written to, as passed to the writer of the table format, and the state of the
   * table format they were resolved for before the write. Not stored in the timeline either.
   */
  @JsonIgnore
  @AvroIgnore
  private String deletionVectorFile;
  @JsonIgnore
  @AvroIgnore
  private String deletionVectorStateId;
  /**
   * The deletion vector that the one in {@link #deletionVectors} replaces, null if the base file had none. The rows only
   * the new one deletes are the deletes of the write. Not stored in the timeline either.
   */
  @JsonIgnore
  @AvroIgnore
  private DeletionVectorRef previousDeletionVector;

  public void addLogFiles(String logFile) {
    logFiles.add(logFile);
  }

  /**
   * Make a new write status and copy basic fields from current object
   * @return copy write status
   */
  public HoodieDeltaWriteStat copy() {
    HoodieDeltaWriteStat copy = new HoodieDeltaWriteStat();
    copy.setFileId(getFileId());
    copy.setPartitionPath(getPartitionPath());
    copy.setPrevCommit(getPrevCommit());
    copy.setBaseFile(getBaseFile());
    copy.setLogFiles(new ArrayList<>(getLogFiles()));
    return copy;
  }
}
