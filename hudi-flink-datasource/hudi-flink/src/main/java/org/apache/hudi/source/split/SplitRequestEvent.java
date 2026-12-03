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

package org.apache.hudi.source.split;

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.connector.source.SourceEvent;

import java.util.Collection;
import java.util.Collections;

/**
 * SourceEvent for hoodie split request passed between the SourceReaders and Enumerators.
 */
@Internal
public class SplitRequestEvent implements SourceEvent {
  private static final long serialVersionUID = 1L;

  private final Collection<String> finishedSplitIds;
  private final Collection<String> finishedSplitKeys;
  private final String requesterHostname;

  public SplitRequestEvent() {
    this(Collections.emptyList());
  }

  public SplitRequestEvent(Collection<String> finishedSplitIds) {
    this(finishedSplitIds, finishedSplitIds, null);
  }

  public SplitRequestEvent(Collection<String> finishedSplitIds, String requesterHostname) {
    this(finishedSplitIds, finishedSplitIds, requesterHostname);
  }

  public SplitRequestEvent(
      Collection<String> finishedSplitIds,
      Collection<String> finishedSplitKeys,
      String requesterHostname) {
    this.finishedSplitIds = finishedSplitIds;
    this.finishedSplitKeys = finishedSplitKeys;
    this.requesterHostname = requesterHostname;
  }

  public Collection<String> finishedSplitIds() {
    return finishedSplitIds;
  }

  public Collection<String> finishedSplitKeys() {
    return finishedSplitKeys;
  }

  public String requesterHostname() {
    return requesterHostname;
  }
}