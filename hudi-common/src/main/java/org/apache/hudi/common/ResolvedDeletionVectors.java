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

import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.model.HoodieBaseFile;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.exception.HoodieException;

import lombok.Getter;

import java.io.Serializable;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

/**
 * The deletion vectors of a set of base files as of one state of the table format, see
 * {@link DeletionVectorSupport#resolve}.
 */
@Getter
public final class ResolvedDeletionVectors implements Serializable {

  private static final long serialVersionUID = 1L;

  /**
   * One entry per base file passed to {@link DeletionVectorSupport#resolve}, keyed by the full path of the base file
   * ({@link HoodieBaseFile#getPath}): its deletion vector, or empty for a base file with no deleted row. A caller fails
   * on a base file without an entry rather than read it as a file with no deleted row.
   */
  private final Map<String, Option<DeletionVectorRef>> refs;

  /**
   * Identifier of the state of the table format the deletion vectors were resolved for, opaque to Hudi and never null.
   * A table service that rewrites base files commits with it, see
   * {@link org.apache.hudi.common.HoodieTableFormat#validateCommit}.
   */
  private final String stateId;

  public ResolvedDeletionVectors(Map<String, Option<DeletionVectorRef>> refs, String stateId) {
    this.refs = Collections.unmodifiableMap(new HashMap<>(refs));
    this.stateId = Objects.requireNonNull(stateId, "The state id of resolved deletion vectors cannot be null");
  }

  /**
   * Returns the file slices with the deletion vector of each base file attached, replacing any deletion vector a slice
   * carries; a slice without a base file is returned as it is.
   *
   * @throws HoodieException if a base file of the slices has no entry
   */
  public List<FileSlice> attachTo(List<FileSlice> fileSlices) {
    return fileSlices.stream().map(this::attachTo).collect(Collectors.toList());
  }

  private FileSlice attachTo(FileSlice fileSlice) {
    if (!fileSlice.getBaseFile().isPresent()) {
      return fileSlice;
    }
    // A copy even without a deletion vector, as it records that the deletion vector was resolved
    return fileSlice.withDeletionVector(getRef(fileSlice.getBaseFile().get().getPath()).orElse(null));
  }

  /**
   * Returns the deletion vector of a base file, or empty when it has none.
   *
   * @param baseFilePath the full path of the base file
   * @throws HoodieException if the base file has no entry
   */
  public Option<DeletionVectorRef> getRef(String baseFilePath) {
    Option<DeletionVectorRef> ref = refs.get(baseFilePath);
    if (ref == null) {
      throw new HoodieException("The table format resolved no deletion vector entry for base file " + baseFilePath);
    }
    return ref;
  }
}
