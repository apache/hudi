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

import org.apache.hudi.common.util.Option;
import org.apache.hudi.source.split.HoodieSourceSplitSerializer;
import org.apache.hudi.source.split.HoodieSourceSplitState;
import org.apache.hudi.source.split.HoodieSourceSplitStatus;

import org.apache.flink.annotation.Internal;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.core.memory.ByteArrayOutputStreamWithPos;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;

/**
 * Serializer of Hoodie enumerator state.
 */
@Internal
public class HoodieEnumeratorStateSerializer implements SimpleVersionedSerializer<HoodieSplitEnumeratorState> {
  private static final int VERSION = 1;
  private final HoodieSourceSplitSerializer splitSerializer = new HoodieSourceSplitSerializer();

  @Override
  public int getVersion() {
    return VERSION;
  }

  @Override
  public byte[] serialize(HoodieSplitEnumeratorState obj) throws IOException {
    Collection<HoodieSourceSplitState> splitStates = obj.getPendingSplitStates();
    // Pre-size for the pending splits and let this buffer grow at 1.5x with an explicit
    // byte-array limit: ByteArrayOutputStreamWithPos doubles capacity, so a checkpoint near
    // 1 GiB overflows the doubled capacity instead of failing cleanly.
    CheckpointByteArrayOutputStream baos = new CheckpointByteArrayOutputStream(splitStates.size());
    DataOutputStream out = new DataOutputStream(baos);

    // Serialize pending split states
    out.writeInt(splitStates.size());
    for (HoodieSourceSplitState splitState : splitStates) {
      // Write the split directly into the checkpoint buffer: reserve its length, write the split,
      // backfill the length and restore the end position before writing its status.
      int lengthPos = baos.getPosition();
      out.writeInt(0);
      int splitStart = baos.getPosition();
      HoodieSourceSplitSerializer.writeSplit(splitState.getSplit(), out);
      int splitEnd = baos.getPosition();
      baos.setPosition(lengthPos);
      out.writeInt(splitEnd - splitStart);
      baos.setPosition(splitEnd);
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

  @Override
  public HoodieSplitEnumeratorState deserialize(int version, byte[] serialized) throws IOException {
    try (ByteArrayInputStream bais = new ByteArrayInputStream(serialized);
         DataInputStream in = new DataInputStream(bais)) {

      // Deserialize pending split states
      int splitCount = in.readInt();
      List<HoodieSourceSplitState> splitStates = new ArrayList<>(splitCount);
      for (int i = 0; i < splitCount; i++) {
        int splitBytesLength = in.readInt();
        byte[] splitBytes = new byte[splitBytesLength];
        in.readFully(splitBytes);
        String statusName = in.readUTF();
        splitStates.add(new HoodieSourceSplitState(
            splitSerializer.deserialize(version, splitBytes),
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

  /**
   * Checkpoint buffer with a bounded initial capacity for the pending splits and 1.5x growth
   * guarded by the maximum byte-array size. The 1.5x factor keeps the transient copy of a
   * large checkpoint smaller than the 2x spike of {@link ByteArrayOutputStreamWithPos}, and
   * the explicit limit turns an oversized state into a clear error instead of a capacity
   * overflow.
   */
  private static final class CheckpointByteArrayOutputStream extends ByteArrayOutputStreamWithPos {
    private static final int MAX_ARRAY_SIZE = Integer.MAX_VALUE - 8;
    private static final long INITIAL_BYTES_PER_SPLIT = 512L;
    private static final int MAX_INITIAL_CAPACITY = 1 << 24;

    CheckpointByteArrayOutputStream(int splitCount) {
      super(initialCapacity(splitCount));
    }

    private static int initialCapacity(int splitCount) {
      long estimate = Math.max(splitCount, 1L) * INITIAL_BYTES_PER_SPLIT;
      return (int) Math.min(estimate, MAX_INITIAL_CAPACITY);
    }

    @Override
    public void write(int b) {
      growIfNeeded(count + 1);
      super.write(b);
    }

    @Override
    public void write(byte[] bytes, int offset, int length) {
      growIfNeeded(count + length);
      super.write(bytes, offset, length);
    }

    private void growIfNeeded(int minCapacity) {
      if (minCapacity <= buffer.length) {
        return;
      }
      long grown = Math.max((long) minCapacity, (long) buffer.length + (buffer.length >> 1));
      int newCapacity = (int) Math.min(grown, MAX_ARRAY_SIZE);
      if (newCapacity < minCapacity) {
        throw new OutOfMemoryError(
            "Checkpoint state exceeds the maximum byte array size of " + MAX_ARRAY_SIZE + " bytes");
      }
      buffer = Arrays.copyOf(buffer, newCapacity);
    }
  }
}
