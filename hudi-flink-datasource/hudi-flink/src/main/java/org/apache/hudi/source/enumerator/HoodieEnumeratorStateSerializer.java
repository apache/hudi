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

package org.apache.hudi.source.enumerator;

import org.apache.hudi.common.table.log.InstantRange;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.source.split.HoodieSourceSplitSerializer;
import org.apache.hudi.source.split.HoodieSourceSplitState;
import org.apache.hudi.source.split.HoodieSourceSplitStatus;

import org.apache.flink.annotation.Internal;
import org.apache.flink.core.io.SimpleVersionedSerializer;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;

/**
 * Serializer of Hoodie enumerator state.
 */
@Internal
public class HoodieEnumeratorStateSerializer implements SimpleVersionedSerializer<HoodieSplitEnumeratorState> {
  private static final int VERSION = 2;
  private static final int NO_INSTANT_RANGE = -1;
  private final HoodieSourceSplitSerializer splitSerializer = new HoodieSourceSplitSerializer();

  @Override
  public int getVersion() {
    return VERSION;
  }

  @Override
  public byte[] serialize(HoodieSplitEnumeratorState obj) throws IOException {
    try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
         DataOutputStream out = new DataOutputStream(baos)) {

      Collection<HoodieSourceSplitState> splitStates = obj.getPendingSplitStates();
      // Splits from the same incremental planning round share one range instance.
      Map<InstantRange, Integer> rangeIndexes = new IdentityHashMap<>();
      List<InstantRange> ranges = new ArrayList<>();
      for (HoodieSourceSplitState state : splitStates) {
        state.getSplit().getInstantRange().ifPresent(range -> rangeIndexes.computeIfAbsent(range, shared -> {
          ranges.add(shared);
          return ranges.size() - 1;
        }));
      }
      out.writeInt(ranges.size());
      for (InstantRange range : ranges) {
        HoodieSourceSplitSerializer.writeInstantRange(out, range);
      }

      out.writeInt(splitStates.size());
      for (HoodieSourceSplitState splitState : splitStates) {
        int rangeIndex = splitState.getSplit().getInstantRange().map(rangeIndexes::get).orElse(NO_INSTANT_RANGE);
        out.writeInt(rangeIndex);
        byte[] splitBytes = splitSerializer.serializeWithoutInstantRange(splitState.getSplit());
        out.writeInt(splitBytes.length);
        out.write(splitBytes);
        out.writeUTF(splitState.getStatus().name());
      }

      // Serialize lastEnumeratedInstant
      out.writeBoolean(obj.getLastEnumeratedInstant().isPresent());
      if (obj.getLastEnumeratedInstant().isPresent()) {
        out.writeUTF(obj.getLastEnumeratedInstant().get());
      }

      // Serialize lastEnumeratedInstantOffset
      out.writeBoolean(obj.getLastEnumeratedInstantOffset().isPresent());
      if (obj.getLastEnumeratedInstantOffset().isPresent()) {
        out.writeUTF(obj.getLastEnumeratedInstantOffset().get());
      }

      out.flush();
      return baos.toByteArray();
    }
  }

  @Override
  public HoodieSplitEnumeratorState deserialize(int version, byte[] serialized) throws IOException {
    if (version != 1 && version != VERSION) {
      throw new IOException("Unsupported Hoodie enumerator state version: " + version);
    }
    try (ByteArrayInputStream bais = new ByteArrayInputStream(serialized);
         DataInputStream in = new DataInputStream(bais)) {

      List<InstantRange> ranges = new ArrayList<>();
      if (version == VERSION) {
        int rangeCount = in.readInt();
        if (rangeCount < 0) {
          throw new IOException("Negative instant range count: " + rangeCount);
        }
        for (int i = 0; i < rangeCount; i++) {
          ranges.add(HoodieSourceSplitSerializer.readInstantRange(in));
        }
      }

      int splitCount = in.readInt();
      List<HoodieSourceSplitState> splitStates = new ArrayList<>(splitCount);
      for (int i = 0; i < splitCount; i++) {
        Option<InstantRange> instantRange = Option.empty();
        if (version == VERSION) {
          int rangeIndex = in.readInt();
          if (rangeIndex >= 0 && rangeIndex < ranges.size()) {
            instantRange = Option.of(ranges.get(rangeIndex));
          } else if (rangeIndex != NO_INSTANT_RANGE) {
            throw new IOException("Invalid instant range index: " + rangeIndex);
          }
        }
        int splitBytesLength = in.readInt();
        byte[] splitBytes = new byte[splitBytesLength];
        in.readFully(splitBytes);
        String statusName = in.readUTF();
        splitStates.add(new HoodieSourceSplitState(
            version == 1 ? splitSerializer.deserialize(1, splitBytes)
                : splitSerializer.deserializeWithInstantRange(splitBytes, instantRange),
            HoodieSourceSplitStatus.valueOf(statusName)));
      }

      // Deserialize lastEnumeratedInstant
      Option<String> lastEnumeratedInstant;
      if (in.readBoolean()) {
        lastEnumeratedInstant = Option.of(in.readUTF());
      } else {
        lastEnumeratedInstant = Option.empty();
      }

      // Deserialize lastEnumeratedInstantOffset
      Option<String> lastEnumeratedInstantOffset;
      if (in.readBoolean()) {
        lastEnumeratedInstantOffset = Option.of(in.readUTF());
      } else {
        lastEnumeratedInstantOffset = Option.empty();
      }

      return new HoodieSplitEnumeratorState(splitStates, lastEnumeratedInstant, lastEnumeratedInstantOffset);
    }
  }
}
