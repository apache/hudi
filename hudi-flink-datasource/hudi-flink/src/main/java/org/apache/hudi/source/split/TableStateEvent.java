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

import lombok.ToString;
import lombok.Value;
import org.apache.flink.api.connector.source.SourceEvent;

import java.util.Collection;
import java.util.List;
import java.util.Map;

/** Delivery of a planning snapshot to one reader attempt, not one split. */
@Value
public class TableStateEvent implements SourceEvent {
  private static final long serialVersionUID = 1L;

  long snapshotId;
  @ToString.Exclude
  byte[] payload;
  Collection<Long> retired;

  /** Also used after registration to claim splits restored directly to the reader. */
  @Value
  public static class Request implements SourceEvent {
    private static final long serialVersionUID = 1L;

    Map<Long, List<String>> splitKeys;
    Collection<Long> cached;
  }
}
