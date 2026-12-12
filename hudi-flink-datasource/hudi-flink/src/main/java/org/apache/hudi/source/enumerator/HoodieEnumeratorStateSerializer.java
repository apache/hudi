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
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Serializer of Hoodie enumerator state.
 */
@Internal
public class HoodieEnumeratorStateSerializer implements SimpleVersionedSerializer<HoodieSplitEnumeratorState> {
  private static final int VERSION_2 = 2;
  // Both enumerator formats embed fields from the v1 standalone split format.
  private static final int SPLIT_VERSION = 1;

  @Override
  public int getVersion() {
    return VERSION_2;
  }

  @Override
  public byte[] serialize(HoodieSplitEnumeratorState obj) throws IOException {
    try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
         DataOutputStream out = new DataOutputStream(baos)) {

      // Serialize pending split states
      Collection<HoodieSourceSplitState> splitStates = obj.getPendingSplitStates();
      // V1 ignores the serializer version and treats the first int as a list capacity.
      // A negative count makes every V2 checkpoint fail fast on rollback, including an empty one.
      out.writeInt(~splitStates.size());
      CheckpointSplitWriter splitSerializer = new CheckpointSplitWriter();
      for (HoodieSourceSplitState splitState : splitStates) {
        byte[] splitBytes = splitSerializer.serialize(splitState.getSplit());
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
    try (ByteArrayInputStream bais = new ByteArrayInputStream(serialized);
         DataInputStream in = new DataInputStream(bais)) {

      // Deserialize pending split states
      int countHeader = in.readInt();
      int splitCount;
      HoodieSourceSplitSerializer splitSerializer;
      switch (version) {
        case 1:
          splitCount = countHeader;
          splitSerializer = new LegacySplitReader();
          break;
        case VERSION_2:
          splitCount = ~countHeader;
          splitSerializer = new CheckpointSplitReader();
          break;
        default:
          throw new IOException("Unsupported enumerator checkpoint version: " + version);
      }
      if (splitCount < 0) {
        throw new IOException("Invalid split count in version " + version + " checkpoint: " + countHeader);
      }
      List<HoodieSourceSplitState> splitStates = new ArrayList<>(splitCount);
      for (int i = 0; i < splitCount; i++) {
        int splitBytesLength = in.readInt();
        byte[] splitBytes = new byte[splitBytesLength];
        in.readFully(splitBytes);
        String statusName = in.readUTF();
        splitStates.add(new HoodieSourceSplitState(
            splitSerializer.deserialize(SPLIT_VERSION, splitBytes),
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

  /** A range's first occurrence defines its index. Later splits only write the index. */
  private static class CheckpointSplitWriter extends HoodieSourceSplitSerializer {
    private final Map<InstantRange, Integer> rangeIds = new IdentityHashMap<>();

    @Override
    protected void writeInstantRange(DataOutputStream out, InstantRange range) throws IOException {
      Integer id = rangeIds.get(range);
      if (id != null) {
        out.writeInt(id);
        return;
      }
      int nextId = rangeIds.size();
      rangeIds.put(range, nextId);
      out.writeInt(nextId);
      super.writeInstantRange(out, range);
    }
  }

  private static class CheckpointSplitReader extends HoodieSourceSplitSerializer {
    private final List<InstantRange> ranges = new ArrayList<>();

    @Override
    protected InstantRange readInstantRange(DataInputStream in) throws IOException {
      int id = in.readInt();
      if (id < 0 || id > ranges.size()) {
        throw new IOException("Invalid checkpoint instant range index: " + id);
      }
      if (id == ranges.size()) {
        ranges.add(super.readInstantRange(in));
      }
      return ranges.get(id);
    }
  }

  /** V1 encoded the same incremental instant set independently for every pending split. */
  private static class LegacySplitReader extends HoodieSourceSplitSerializer {
    private final Map<Set<String>, InstantRange> exactRanges = new HashMap<>();

    @Override
    protected InstantRange readInstantRange(DataInputStream in) throws IOException {
      InstantRange range = super.readInstantRange(in);
      if (range instanceof InstantRange.ExactMatchRange) {
        Set<String> instants = ((InstantRange.ExactMatchRange) range).getInstants();
        return exactRanges.computeIfAbsent(instants, ignored -> range);
      }
      return range;
    }
  }
}
