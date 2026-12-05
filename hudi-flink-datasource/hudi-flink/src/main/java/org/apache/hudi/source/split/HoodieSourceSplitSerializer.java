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

import org.apache.flink.annotation.Internal;
import org.apache.flink.core.io.SimpleVersionedSerializer;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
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

  @Override
  public int getVersion() {
    return VERSION;
  }

  @Override
  public byte[] serialize(HoodieSourceSplit obj) throws IOException {
    return serialize(obj, true);
  }

  public byte[] serializeWithoutInstantRange(HoodieSourceSplit split) throws IOException {
    return serialize(split, false);
  }

  private byte[] serialize(HoodieSourceSplit obj, boolean includeInstantRange) throws IOException {
    try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
         DataOutputStream out = new DataOutputStream(baos)) {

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

      if (includeInstantRange) {
        out.writeBoolean(obj.getInstantRange().isPresent());
        if (obj.getInstantRange().isPresent()) {
          writeInstantRange(out, obj.getInstantRange().get());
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
        for (HoodieCDCFileSplit change : changes) {
          ByteArrayOutputStream changeBaos = new ByteArrayOutputStream();
          try (ObjectOutputStream oos = new ObjectOutputStream(changeBaos)) {
            oos.writeObject(change);
          }
          byte[] changeBytes = changeBaos.toByteArray();
          out.writeInt(changeBytes.length);
          out.write(changeBytes);
        }
      }

      out.flush();
      return baos.toByteArray();
    }
  }

  public static void writeInstantRange(DataOutputStream out, InstantRange instantRange) throws IOException {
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

  @Override
  public HoodieSourceSplit deserialize(int version, byte[] serialized) throws IOException {
    return deserialize(serialized, true, Option.empty());
  }

  public HoodieSourceSplit deserializeWithInstantRange(byte[] serialized, Option<InstantRange> instantRange) throws IOException {
    return deserialize(serialized, false, instantRange);
  }

  private HoodieSourceSplit deserialize(byte[] serialized, boolean readInlineInstantRange, Option<InstantRange> instantRange) throws IOException {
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

      Option<InstantRange> instantRangeOption = readInlineInstantRange
          ? (in.readBoolean() ? Option.of(readInstantRange(in)) : Option.empty())
          : instantRange;

      // Create HoodieSourceSplit object
      boolean isCdcSplit = in.readBoolean();
      if (isCdcSplit) {
        long maxCompactionMemoryInBytes = in.readLong();
        int changesCount = in.readInt();
        HoodieCDCFileSplit[] changes = new HoodieCDCFileSplit[changesCount];
        for (int i = 0; i < changesCount; i++) {
          int changeLen = in.readInt();
          byte[] changeBytes = new byte[changeLen];
          in.readFully(changeBytes);
          try (ObjectInputStream ois = new ObjectInputStream(new ByteArrayInputStream(changeBytes))) {
            changes[i] = (HoodieCDCFileSplit) ois.readObject();
          } catch (ClassNotFoundException e) {
            throw new IOException("Failed to deserialize HoodieCDCFileSplit", e);
          }
        }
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
    }
  }

  public static InstantRange readInstantRange(DataInputStream in) throws IOException {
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
    return builder.build();
  }
}
