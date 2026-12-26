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

import org.apache.hudi.common.table.cdc.HoodieCDCFileSplit;
import org.apache.hudi.common.table.log.InstantRange;
import org.apache.hudi.common.util.Option;

import org.apache.avro.util.ReusableByteArrayInputStream;
import org.apache.flink.annotation.Internal;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.core.memory.ByteArrayOutputStreamWithPos;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Serializer for Hoodie source split.
 */
@Internal
public class HoodieSourceSplitSerializer implements SimpleVersionedSerializer<HoodieSourceSplit> {
  private static final int VERSION = 1;
  private static final int MAX_RETAINED_BUFFER_SIZE = 1024 * 1024;
  private static final ThreadLocal<ByteArrayOutputStreamWithPos> OUTPUT_BUFFER =
      ThreadLocal.withInitial(ByteArrayOutputStreamWithPos::new);

  @Override
  public int getVersion() {
    return VERSION;
  }

  @Override
  public byte[] serialize(HoodieSourceSplit obj) throws IOException {
    ByteArrayOutputStreamWithPos buffer = OUTPUT_BUFFER.get();
    try {
      writeSplit(obj, buffer);
      return buffer.toByteArray();
    } finally {
      releaseBuffer(buffer);
    }
  }

  /**
   * Serializes the split and writes its byte length followed by its bytes to the given stream.
   *
   * <p>The serialized form is identical to {@link #serialize(HoodieSourceSplit)}. Callers that
   * serialize many splits into one checkpoint stream can use this method to avoid allocating a
   * byte array per split.
   */
  public void serialize(HoodieSourceSplit obj, DataOutputStream out) throws IOException {
    ByteArrayOutputStreamWithPos buffer = OUTPUT_BUFFER.get();
    try {
      writeSplit(obj, buffer);
      out.writeInt(buffer.size());
      out.write(buffer.getBuf(), 0, buffer.size());
    } finally {
      releaseBuffer(buffer);
    }
  }

  private void writeSplit(HoodieSourceSplit obj, ByteArrayOutputStreamWithPos buffer) throws IOException {
    try (DataOutputStream out = new DataOutputStream(buffer)) {

      // Serialize splitNum
      out.writeInt(obj.getSplitNum());

      // Serialize basePath (Option<String>)
      out.writeBoolean(obj.getBasePath().isPresent());
      if (obj.getBasePath().isPresent()) {
        out.writeUTF(obj.getBasePath().get());
      }

      // Serialize logPaths (Option<List<String>>)
      out.writeBoolean(obj.getLogPaths().isPresent());
      if (obj.getLogPaths().isPresent()) {
        List<String> logPaths = obj.getLogPaths().get();
        out.writeInt(logPaths.size());
        for (String logPath : logPaths) {
          out.writeUTF(logPath);
        }
      }

      // Serialize tablePath
      out.writeUTF(obj.getTablePath());
      // Serialize partitionPath
      out.writeUTF(obj.getPartitionPath());
      // Serialize mergeType
      out.writeUTF(obj.getMergeType());
      // Serialize latest commit
      out.writeUTF(obj.getLatestCommit());
      // Serialize fileId
      out.writeUTF(obj.getFileId());
      // Serialize consumed
      out.writeLong(obj.getConsumed());
      // Serialize fileOffset
      out.writeInt(obj.getFileOffset());

      // Serialize instant range (Option<InstantRange>)
      out.writeBoolean(obj.getInstantRange().isPresent());
      if (obj.getInstantRange().isPresent()) {
        InstantRange instantRange = obj.getInstantRange().get();
        out.writeUTF(instantRange.getRangeType().name());

        if (instantRange instanceof InstantRange.CompositionRange) {
          throw new UnsupportedOperationException("Composition Range is not supported.");
        } else if (instantRange instanceof InstantRange.ClosedClosedRangeNullableBoundary
                || instantRange instanceof InstantRange.OpenClosedRangeNullableBoundary) {
          out.writeBoolean(true);
        } else {
          out.writeBoolean(false);
        }

        out.writeBoolean(instantRange.getStartInstantOpt().isPresent());
        if (instantRange.getStartInstantOpt().isPresent()) {
          out.writeUTF(instantRange.getStartInstantOpt().get());
        }
        out.writeBoolean(instantRange.getEndInstantOpt().isPresent());
        if (instantRange.getEndInstantOpt().isPresent()) {
          out.writeUTF(instantRange.getEndInstantOpt().get());
        }

        if (instantRange.getRangeType().equals(InstantRange.RangeType.EXACT_MATCH)) {
          InstantRange.ExactMatchRange exactMatchRange = (InstantRange.ExactMatchRange) instantRange;
          out.writeInt(exactMatchRange.getInstants().size());
          for (String instant : exactMatchRange.getInstants()) {
            out.writeUTF(instant);
          }
        }
      }

      // Serialize CDC-specific fields if this is a HoodieCdcSourceSplit
      boolean isCdcSplit = obj instanceof HoodieCdcSourceSplit;
      out.writeBoolean(isCdcSplit);
      if (isCdcSplit) {
        HoodieCdcSourceSplit cdcSplit = (HoodieCdcSourceSplit) obj;
        out.writeLong(cdcSplit.getMaxCompactionMemoryInBytes());
        HoodieCDCFileSplit[] changes = cdcSplit.getChanges();
        out.writeInt(changes.length);
        if (changes.length > 0) {
          writeChanges(out, changes);
        }
      }

      out.flush();
    }
  }

  private static void releaseBuffer(ByteArrayOutputStreamWithPos buffer) {
    if (buffer.getBuf().length > MAX_RETAINED_BUFFER_SIZE) {
      OUTPUT_BUFFER.remove();
    } else {
      buffer.reset();
    }
  }

  private static void writeChanges(DataOutputStream out, HoodieCDCFileSplit[] changes) throws IOException {
    ByteArrayOutputStreamWithPos buffer = new ByteArrayOutputStreamWithPos(32);
    try (ObjectOutputStream changeOut = new ObjectOutputStream(buffer)) {
      changeOut.flush();
      int headerEnd = buffer.getPosition();
      for (int i = 0; i < changes.length; i++) {
        if (i > 0) {
          // Clear object references, then discard the previous payload and TC_RESET while keeping the v1 stream header.
          changeOut.reset();
          changeOut.flush();
          buffer.setPosition(headerEnd);
        }
        changeOut.writeObject(changes[i]);
        changeOut.flush();
        out.writeInt(buffer.size());
        out.write(buffer.getBuf(), 0, buffer.size());
      }
    }
  }

  @Override
  public HoodieSourceSplit deserialize(int version, byte[] serialized) throws IOException {
    try (ByteArrayInputStream bais = new ByteArrayInputStream(serialized);
         DataInputStream in = new DataInputStream(bais)) {

      // Deserialize splitNum
      int splitNum = in.readInt();

      // Deserialize basePath (Option<String>)
      String basePath = null;
      if (in.readBoolean()) {
        basePath = in.readUTF();
      }

      // Deserialize logPaths (Option<List<String>>)
      Option<List<String>> logPaths;
      if (in.readBoolean()) {
        int logPathsCount = in.readInt();
        List<String> logPathsList = new ArrayList<>(logPathsCount);
        for (int i = 0; i < logPathsCount; i++) {
          logPathsList.add(in.readUTF());
        }
        logPaths = Option.of(logPathsList);
      } else {
        logPaths = Option.empty();
      }

      // Deserialize tablePath
      String tablePath = in.readUTF();
      // Deserialize partitionPath
      String partitionPath = in.readUTF();
      // Deserialize mergeType
      String mergeType = in.readUTF();
      // Deserialize latestCommit
      String latestCommit = in.readUTF();
      // Deserialize fileId
      String fileId = in.readUTF();
      // Deserialize consumed
      long consumed = in.readLong();
      // Deserialize fileOffset
      int fileOffset = in.readInt();

      // Deserialize instantRange (Option<InstantRange>)
      Option<InstantRange> instantRangeOption;
      if (in.readBoolean()) {
        InstantRange.Builder builder = InstantRange.builder();
        InstantRange.RangeType rangeType = InstantRange.RangeType.valueOf(in.readUTF());

        if (rangeType.equals(InstantRange.RangeType.COMPOSITION)) {
          throw new UnsupportedOperationException("Composition Range is not supported.");
        }

        boolean nullableBoundary = in.readBoolean();
        builder.nullableBoundary(nullableBoundary);

        // Deserialize startInstant
        if (in.readBoolean()) {
          builder.startInstant(in.readUTF());
        }

        // Deserialize endInstant
        if (in.readBoolean()) {
          builder.endInstant(in.readUTF());
        }

        if (rangeType.equals(InstantRange.RangeType.EXACT_MATCH)) {
          Set<String> instants = new HashSet<>();
          int size = in.readInt();
          for (int i = 0; i < size; i++) {
            instants.add(in.readUTF());
          }
          builder.explicitInstants(instants);
        }

        builder.rangeType(rangeType);
        instantRangeOption = Option.of(builder.build());
      } else {
        instantRangeOption = Option.empty();
      }

      // Create HoodieSourceSplit object
      boolean isCdcSplit = in.readBoolean();
      if (isCdcSplit) {
        long maxCompactionMemoryInBytes = in.readLong();
        HoodieCDCFileSplit[] changes = readChanges(in, serialized);
        HoodieCdcSourceSplit cdcSplit = new HoodieCdcSourceSplit(splitNum, tablePath,
            maxCompactionMemoryInBytes, fileId, partitionPath, changes, mergeType, latestCommit);
        cdcSplit.updatePosition(fileOffset, consumed);
        return cdcSplit;
      }

      HoodieSourceSplit split = new HoodieSourceSplit(
              splitNum,
              basePath,
              logPaths,
              tablePath,
              partitionPath,
              mergeType,
              latestCommit,
              fileId,
              instantRangeOption);

      // Update position to restore consumed and fileOffset
      split.updatePosition(fileOffset, consumed);

      return split;
    } catch (ClassNotFoundException e) {
      throw new IOException("Failed to deserialize HoodieCDCFileSplit", e);
    }
  }

  private static HoodieCDCFileSplit[] readChanges(DataInputStream in, byte[] serialized) throws IOException, ClassNotFoundException {
    int count = in.readInt();
    HoodieCDCFileSplit[] changes = new HoodieCDCFileSplit[count];
    if (count == 0) {
      return changes;
    }

    // Each v1 change is a standalone object stream. Reuse the byte array view without copying the payload.
    ReusableByteArrayInputStream change = new ReusableByteArrayInputStream();
    for (int i = 0; i < count; i++) {
      int length = in.readInt();
      int offset = serialized.length - in.available();
      if (length < 0 || in.skipBytes(length) != length) {
        throw new IOException("Invalid CDC change length " + length);
      }
      change.setByteArray(serialized, offset, length);
      try (ObjectInputStream objects = new ObjectInputStream(change)) {
        changes[i] = (HoodieCDCFileSplit) objects.readObject();
      }
    }
    return changes;
  }
}
