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

package org.apache.hudi.io.compress;

import org.apache.hudi.io.compress.airlift.HoodieAirliftGzipCompressor;
import org.apache.hudi.io.compress.airlift.HoodieAirliftLz4Compressor;
import org.apache.hudi.io.compress.airlift.HoodieAirliftSnappyCompressor;
import org.apache.hudi.io.compress.airlift.HoodieAirliftZstdCompressor;
import org.apache.hudi.io.compress.builtin.HoodieNoneCompressor;
import org.apache.hudi.io.util.IOUtils;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.Arrays;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Tests all implementation of {@link HoodieCompressor}.
 */
public class TestHoodieCompressor {
  private static final int INPUT_LENGTH = 394850;
  private static final int[] READ_PART_SIZE_LIST =
      new int[] {1200, 30956, 204958, INPUT_LENGTH + 50};
  private static final byte[] INPUT_BYTES = generateRandomBytes(INPUT_LENGTH);
  // ZSTD frame magic number 0xFD2FB528, stored little-endian (RFC 8878).
  private static final byte[] ZSTD_FRAME_MAGIC = {(byte) 0x28, (byte) 0xB5, (byte) 0x2F, (byte) 0xFD};

  @ParameterizedTest
  @EnumSource(CompressionCodec.class)
  public void testDefaultDecompressors(CompressionCodec codec) throws IOException {
    switch (codec) {
      case NONE:
      case GZIP:
      case ZSTD:
      case LZ4:
      case SNAPPY:
        HoodieCompressor decompressor = HoodieCompressorFactory.getCompressor(codec);
        byte[] actualOutput = new byte[INPUT_LENGTH + 100];
        try (InputStream stream = prepareInputStream(codec)) {
          for (int sizeToRead : READ_PART_SIZE_LIST) {
            stream.mark(INPUT_LENGTH);
            int actualSizeRead =
                decompressor.decompress(stream, actualOutput, 4, sizeToRead);
            assertEquals(actualSizeRead, Math.min(INPUT_LENGTH, sizeToRead));
            assertEquals(0, IOUtils.compareTo(
                actualOutput, 4, actualSizeRead, INPUT_BYTES, 0, actualSizeRead));
            stream.reset();
          }
        }
        break;
      default:
        assertThrows(
            IllegalArgumentException.class, () -> HoodieCompressorFactory.getCompressor(codec));
    }
  }

  /**
   * Round-trips the full payload through each supported codec, so a codec that decompresses
   * to subtly wrong bytes fails here rather than silently corrupting HFile blocks.
   */
  @ParameterizedTest
  @EnumSource(value = CompressionCodec.class, names = {"NONE", "GZIP", "ZSTD", "LZ4", "SNAPPY"})
  public void testRoundTripPreservesBytes(CompressionCodec codec) throws IOException {
    HoodieCompressor compressor = HoodieCompressorFactory.getCompressor(codec);
    byte[] compressed = compressor.compress(INPUT_BYTES);
    byte[] roundTripped = new byte[INPUT_LENGTH];
    try (InputStream stream = new ByteArrayInputStream(compressed)) {
      int sizeRead = compressor.decompress(stream, roundTripped, 0, INPUT_LENGTH);
      assertEquals(INPUT_LENGTH, sizeRead);
    }
    assertArrayEquals(INPUT_BYTES, roundTripped);
  }

  /**
   * HBase compresses HFile blocks with the Hadoop codecs, whose stream formats differ from the
   * codecs' own framing formats: Hadoop LZ4 and Snappy prefix each chunk with its big-endian
   * uncompressed length followed by the compressed length, while Hadoop ZSTD writes standard ZSTD
   * frames. Pinning the leading bytes keeps the compressors on the formats HBase reads and writes.
   */
  @ParameterizedTest
  @EnumSource(value = CompressionCodec.class, names = {"ZSTD", "LZ4", "SNAPPY"})
  public void testOutputUsesHadoopCodecStreamFormat(CompressionCodec codec) throws IOException {
    int length = 1000;
    byte[] input = Arrays.copyOf(INPUT_BYTES, length);
    byte[] compressed = HoodieCompressorFactory.getCompressor(codec).compress(input);
    if (codec == CompressionCodec.ZSTD) {
      assertArrayEquals(ZSTD_FRAME_MAGIC, Arrays.copyOf(compressed, ZSTD_FRAME_MAGIC.length));
    } else {
      assertEquals(length, IOUtils.readInt(compressed, 0));
      assertEquals(compressed.length - 2 * Integer.BYTES, IOUtils.readInt(compressed, Integer.BYTES));
    }
  }

  private static InputStream prepareInputStream(CompressionCodec codec) throws IOException {
    switch (codec) {
      case NONE:
        return new ByteArrayInputStream(
            new HoodieNoneCompressor().compress(INPUT_BYTES));
      case GZIP:
        return new ByteArrayInputStream(
            new HoodieAirliftGzipCompressor().compress(INPUT_BYTES));
      case ZSTD:
        return new ByteArrayInputStream(
            new HoodieAirliftZstdCompressor().compress(INPUT_BYTES));
      case LZ4:
        return new ByteArrayInputStream(
            new HoodieAirliftLz4Compressor().compress(INPUT_BYTES));
      case SNAPPY:
        return new ByteArrayInputStream(
            new HoodieAirliftSnappyCompressor().compress(INPUT_BYTES));
      default:
        throw new IllegalArgumentException("Not supported in tests.");
    }
  }

  private static byte[] generateRandomBytes(int length) {
    Random random = new Random(0x8e96);
    byte[] result = new byte[length];
    int chunkSize = 16384;
    int numChunks = length / chunkSize;
    // Fill in the same bytes in all chunks
    if (numChunks > 0) {
      byte[] chunk = new byte[chunkSize];
      random.nextBytes(chunk);
      for (int i = 0; i < numChunks; i++) {
        System.arraycopy(chunk, 0, result, chunkSize * i, chunkSize);
      }
    }
    // Fill in random bytes in the remaining
    for (int i = numChunks * chunkSize; i < length; i++) {
      result[i] = (byte) (random.nextInt() & 0xff);
    }
    return result;
  }
}
