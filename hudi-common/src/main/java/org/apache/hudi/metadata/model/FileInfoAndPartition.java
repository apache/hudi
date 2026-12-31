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

package org.apache.hudi.metadata.model;

import org.apache.hudi.common.DeletionVectorRef;
import org.apache.hudi.common.model.BaseFile;
import org.apache.hudi.common.util.Option;

import lombok.Getter;
import lombok.experimental.Accessors;

import java.io.Serializable;

/**
 * Immutable descriptor for a file that should be scanned during index bootstrap.
 */
@Getter
@Accessors(fluent = true)
public class FileInfoAndPartition implements Serializable {
  private static final long serialVersionUID = 1L;

  private final String partitionPath;
  private final String filePath;
  private final long size;
  // Bootstrap source file of a METADATA_ONLY bootstrap skeleton base file, which holds the data columns
  private final Option<BaseFile> bootstrapBaseFile;
  /**
   * Deletion vector of a base file as the file group reader takes it: empty when the base file has none, null when it
   * was not resolved, which a table with deletion vectors refuses to read.
   */
  private final Option<DeletionVectorRef> deletionVector;

  private FileInfoAndPartition(String partitionPath, String filePath, long size, Option<BaseFile> bootstrapBaseFile,
                               Option<DeletionVectorRef> deletionVector) {
    this.partitionPath = partitionPath;
    this.filePath = filePath;
    this.size = size;
    this.bootstrapBaseFile = bootstrapBaseFile;
    this.deletionVector = deletionVector;
  }

  public static FileInfoAndPartition of(String partition, String filePath, long size) {
    return new FileInfoAndPartition(partition, filePath, size, Option.empty(), null);
  }

  public static FileInfoAndPartition of(String partition, String filePath, long size, Option<BaseFile> bootstrapBaseFile,
                                        Option<DeletionVectorRef> deletionVector) {
    return new FileInfoAndPartition(partition, filePath, size, bootstrapBaseFile, deletionVector);
  }
}
