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

import org.apache.hudi.common.table.read.TableState;

import lombok.Value;
import org.apache.flink.api.connector.source.SourceEvent;
import org.apache.flink.util.CompressedSerializedValue;
import org.apache.flink.util.FlinkRuntimeException;
import org.apache.flink.util.SerializedValue;

import java.io.IOException;

/** Serialized once per refresh and delivered before splits to readers that need it. */
@Value
public class TableStateEvent implements SourceEvent {
  private static final long serialVersionUID = 1L;

  SerializedValue<TableState> payload;

  public TableStateEvent(TableState tableState) {
    try {
      this.payload = CompressedSerializedValue.fromObject(tableState);
    } catch (IOException e) {
      throw new FlinkRuntimeException("Cannot serialize reader table state", e);
    }
  }

  public TableState getTableState() {
    try {
      return payload.deserializeValue(getClass().getClassLoader());
    } catch (ClassNotFoundException | IOException e) {
      throw new FlinkRuntimeException("Cannot deserialize reader table state", e);
    }
  }
}
