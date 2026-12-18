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

package org.apache.hudi.io.hfile;

import org.apache.hudi.io.ByteArraySeekableDataInputStream;
import org.apache.hudi.io.ByteBufferBackedInputStream;
import org.apache.hudi.io.compress.CompressionCodec;

import io.airlift.compress.hadoop.HadoopInputStream;
import io.airlift.compress.hadoop.HadoopOutputStream;
import io.airlift.compress.hadoop.HadoopStreams;
import io.airlift.compress.lz4.Lz4HadoopStreams;
import io.airlift.compress.snappy.SnappyHadoopStreams;
import io.airlift.compress.zstd.ZstdHadoopStreams;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellComparatorImpl;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.io.compress.Compression;
import org.apache.hadoop.hbase.io.hfile.CacheConfig;
import org.apache.hadoop.hbase.io.hfile.HFile;
import org.apache.hadoop.hbase.io.hfile.HFileContextBuilder;
import org.apache.hadoop.hbase.io.hfile.HFileScanner;
import org.apache.hadoop.io.compress.CompressionInputStream;
import org.apache.hadoop.io.compress.CompressionOutputStream;
import org.apache.hadoop.io.compress.Compressor;
import org.apache.hadoop.io.compress.Decompressor;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Checks that compressed HFiles are interchangeable between the native Hudi HFile reader/writer
 * and the HBase HFile reader/writer, for every codec the native side supports.
 *
 * <p>HBase 2.4 loads the Hadoop codecs ({@code ZStandardCodec}, {@code Lz4Codec},
 * {@code SnappyCodec}) by name, and on Hadoop 2.x those need the native Hadoop library, which is
 * not available in unit tests. The test therefore serves Hadoop codecs built on aircompressor's
 * Hadoop streams, the same streams the native compressors use, under those class names through
 * the thread context class loader that HBase consults. The aircompressor Hadoop streams are
 * byte-compatible with the native Hadoop codecs, so this
 * exercises what matters for interoperability on the HFile side: the codec id recorded in the
 * trailer, the per-block compressed payload bounds, and the trailing checksum bytes that HBase
 * writes after every block.
 */
class TestHFileCodecCompatibility {
  private static final int NUM_RECORDS = 2000;
  // Small enough that the file spans many blocks.
  private static final int BLOCK_SIZE = 4 * 1024;
  private static final Map<String, Class<?>> HADOOP_CODEC_SUBSTITUTES;

  static {
    Map<String, Class<?>> substitutes = new HashMap<>();
    substitutes.put("org.apache.hadoop.io.compress.ZStandardCodec", ZstdStreamsCodec.class);
    substitutes.put("org.apache.hadoop.io.compress.Lz4Codec", Lz4StreamsCodec.class);
    substitutes.put("org.apache.hadoop.io.compress.SnappyCodec", SnappyStreamsCodec.class);
    HADOOP_CODEC_SUBSTITUTES = Collections.unmodifiableMap(substitutes);
  }

  @TempDir
  java.nio.file.Path tempDir;

  /**
   * The codec id is persisted in the HFile trailer; it must equal the ordinal of the matching
   * HBase {@link Compression.Algorithm}, or files written by one side are decoded with the wrong
   * codec by the other.
   */
  @ParameterizedTest
  @EnumSource(CompressionCodec.class)
  void testCodecIdMatchesHBaseAlgorithmOrdinal(CompressionCodec codec) {
    assertEquals(toHBaseAlgorithm(codec).ordinal(), codec.getId());
    assertEquals(codec, CompressionCodec.decodeCompressionCodec(toHBaseAlgorithm(codec).ordinal()));
  }

  @ParameterizedTest
  @EnumSource(value = CompressionCodec.class, names = {"GZIP", "ZSTD", "LZ4", "SNAPPY"})
  void testNativeReaderReadsHBaseWrittenFile(CompressionCodec codec) throws Exception {
    java.nio.file.Path file = tempDir.resolve("hbase-" + codec + ".hfile");
    withHadoopCodecSubstitutes(() -> writeWithHBase(new Path(file.toUri()), toHBaseAlgorithm(codec)));
    byte[] bytes = Files.readAllBytes(file);

    try (HFileReaderImpl reader = new HFileReaderImpl(
        new ByteArraySeekableDataInputStream(new ByteBufferBackedInputStream(bytes)), bytes.length)) {
      reader.initializeMetadata();
      assertEquals(NUM_RECORDS, reader.getNumKeyValueEntries());
      assertTrue(reader.seekTo());
      for (int i = 0; i < NUM_RECORDS; i++) {
        KeyValue kv = reader.getKeyValue().get();
        assertEquals(key(i), kv.getKey().getContentInString(), "key " + i);
        assertEquals(value(i), HFileByteUtils.getValue(kv), "value " + i);
        assertEquals(i < NUM_RECORDS - 1, reader.next());
      }
      // Point lookups jump across blocks, each located through the index and decompressed on its
      // own. The reader only seeks forward, so rewind first.
      assertTrue(reader.seekTo());
      for (int i = 0; i < NUM_RECORDS; i += 131) {
        assertEquals(HFileReader.SEEK_TO_FOUND, reader.seekTo(new UTF8StringKey(key(i))), "seek to key " + i);
        assertEquals(value(i), HFileByteUtils.getValue(reader.getKeyValue().get()), "value at key " + i);
      }
    }
  }

  /**
   * ZSTD is left out here: HBase 2.4 hands the decoder each block's trailing checksum bytes along
   * with the compressed payload, which Hadoop's native ZSTD codec ignores but the aircompressor
   * ZSTD stream used as its stand-in tries to parse as another frame. The native reader bounds the
   * payload itself, so the opposite direction above does cover ZSTD.
   */
  @ParameterizedTest
  @EnumSource(value = CompressionCodec.class, names = {"GZIP", "LZ4", "SNAPPY"})
  void testHBaseReaderReadsNativeWrittenFile(CompressionCodec codec) throws Exception {
    java.nio.file.Path file = tempDir.resolve("native-" + codec + ".hfile");
    Files.write(file, writeWithNativeWriter(codec));

    withHadoopCodecSubstitutes(() -> {
      Configuration conf = new Configuration();
      try (HFile.Reader reader = HFile.createReader(
          FileSystem.getLocal(conf), new Path(file.toUri()), new CacheConfig(conf), true, conf)) {
        assertEquals(toHBaseAlgorithm(codec), reader.getTrailer().getCompressionCodec());
        assertEquals(NUM_RECORDS, reader.getEntries());
        HFileScanner scanner = reader.getScanner(false, false);
        assertTrue(scanner.seekTo());
        for (int i = 0; i < NUM_RECORDS; i++) {
          Cell cell = scanner.getCell();
          assertArrayEquals(bytes(key(i)), CellUtil.cloneRow(cell), "key " + i);
          assertArrayEquals(bytes(value(i)), CellUtil.cloneValue(cell), "value " + i);
          assertEquals(i < NUM_RECORDS - 1, scanner.next());
        }
      }
    });
  }

  private static void writeWithHBase(Path path, Compression.Algorithm algorithm) throws IOException {
    Configuration conf = new Configuration();
    org.apache.hadoop.hbase.io.hfile.HFileContext context = new HFileContextBuilder()
        .withBlockSize(BLOCK_SIZE)
        .withCompression(algorithm)
        .withCellComparator(CellComparatorImpl.COMPARATOR)
        .withIncludesMvcc(true)
        .build();
    try (HFile.Writer writer = HFile.getWriterFactory(conf, new CacheConfig(conf))
        .withPath(FileSystem.getLocal(conf), path).withFileContext(context).create()) {
      for (int i = 0; i < NUM_RECORDS; i++) {
        writer.append(new org.apache.hadoop.hbase.KeyValue(
            bytes(key(i)), new byte[0], new byte[0], HConstants.LATEST_TIMESTAMP, bytes(value(i))));
      }
    }
  }

  private static byte[] writeWithNativeWriter(CompressionCodec codec) throws IOException {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    HFileContext context = HFileContext.builder().compressionCodec(codec).blockSize(BLOCK_SIZE).build();
    try (HFileWriter writer = new HFileWriterImpl(context, out)) {
      for (int i = 0; i < NUM_RECORDS; i++) {
        writer.append(key(i), bytes(value(i)));
      }
    }
    return out.toByteArray();
  }

  /**
   * Runs the action with a thread context class loader that resolves the Hadoop codec class
   * names HBase loads to aircompressor's pure-Java adapters. HBase caches a codec per algorithm
   * once built, so the substitutes stay in effect for the rest of the JVM; nothing else in this
   * module uses HBase with these codecs.
   */
  private static void withHadoopCodecSubstitutes(IOAction action) throws Exception {
    Thread thread = Thread.currentThread();
    ClassLoader original = thread.getContextClassLoader();
    thread.setContextClassLoader(new ClassLoader(original) {
      @Override
      public Class<?> loadClass(String name) throws ClassNotFoundException {
        Class<?> substitute = HADOOP_CODEC_SUBSTITUTES.get(name);
        return substitute != null ? substitute : super.loadClass(name);
      }
    });
    try {
      action.run();
    } finally {
      thread.setContextClassLoader(original);
    }
  }

  private static Compression.Algorithm toHBaseAlgorithm(CompressionCodec codec) {
    switch (codec) {
      case NONE:
        return Compression.Algorithm.NONE;
      case BZIP2:
        return Compression.Algorithm.BZIP2;
      case GZIP:
        return Compression.Algorithm.GZ;
      case LZ4:
        return Compression.Algorithm.LZ4;
      case LZO:
        return Compression.Algorithm.LZO;
      case SNAPPY:
        return Compression.Algorithm.SNAPPY;
      case ZSTD:
        return Compression.Algorithm.ZSTD;
      default:
        throw new UnsupportedOperationException("No HBase algorithm mapped for " + codec);
    }
  }

  private static String key(int i) {
    return String.format("key%06d", i);
  }

  private static String value(int i) {
    return String.format("value-for-record-%06d-padded-for-compressibility", i);
  }

  private static byte[] bytes(String s) {
    return s.getBytes(StandardCharsets.UTF_8);
  }

  /**
   * A Hadoop {@link org.apache.hadoop.io.compress.CompressionCodec} over aircompressor's {@link HadoopStreams} that HBase can drive.
   * aircompressor's own codec adapters cannot be used: their compressor and decompressor tokens throw
   * on the {@code finished()} and {@code reset()} calls HBase makes when borrowing them from the pool.
   */
  private abstract static class StreamsCodec extends Configured implements org.apache.hadoop.io.compress.CompressionCodec {
    private final HadoopStreams streams;

    StreamsCodec(HadoopStreams streams) {
      this.streams = streams;
    }

    @Override
    public CompressionOutputStream createOutputStream(OutputStream out) throws IOException {
      HadoopOutputStream compressed = streams.createOutputStream(out);
      return new CompressionOutputStream(compressed) {
        @Override
        public void write(int b) throws IOException {
          compressed.write(b);
        }

        @Override
        public void write(byte[] b, int off, int len) throws IOException {
          compressed.write(b, off, len);
        }

        @Override
        public void finish() throws IOException {
          compressed.finish();
        }

        @Override
        public void resetState() {
          // The aircompressor stream starts a new frame or chunk on the next write after finish().
        }
      };
    }

    @Override
    public CompressionOutputStream createOutputStream(OutputStream out, Compressor compressor) throws IOException {
      return createOutputStream(out);
    }

    @Override
    public Class<? extends Compressor> getCompressorType() {
      return NoOpCompressor.class;
    }

    @Override
    public Compressor createCompressor() {
      return new NoOpCompressor();
    }

    @Override
    public CompressionInputStream createInputStream(InputStream in) throws IOException {
      HadoopInputStream decompressed = streams.createInputStream(in);
      return new CompressionInputStream(decompressed) {
        @Override
        public int read() throws IOException {
          return decompressed.read();
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
          return decompressed.read(b, off, len);
        }

        @Override
        public void resetState() throws IOException {
          decompressed.resetState();
        }
      };
    }

    @Override
    public CompressionInputStream createInputStream(InputStream in, Decompressor decompressor) throws IOException {
      return createInputStream(in);
    }

    @Override
    public Class<? extends Decompressor> getDecompressorType() {
      return NoOpDecompressor.class;
    }

    @Override
    public Decompressor createDecompressor() {
      return new NoOpDecompressor();
    }

    @Override
    public String getDefaultExtension() {
      return streams.getDefaultFileExtension();
    }
  }

  public static class ZstdStreamsCodec extends StreamsCodec {
    public ZstdStreamsCodec() {
      super(new ZstdHadoopStreams());
    }
  }

  public static class Lz4StreamsCodec extends StreamsCodec {
    public Lz4StreamsCodec() {
      super(new Lz4HadoopStreams());
    }
  }

  public static class SnappyStreamsCodec extends StreamsCodec {
    public SnappyStreamsCodec() {
      super(new SnappyHadoopStreams());
    }
  }

  /** Pool token only: the streams above do the compression, so none of these methods do any work. */
  private static class NoOpCompressor implements Compressor {
    @Override
    public void setInput(byte[] b, int off, int len) {
    }

    @Override
    public boolean needsInput() {
      return false;
    }

    @Override
    public void setDictionary(byte[] b, int off, int len) {
    }

    @Override
    public long getBytesRead() {
      return 0;
    }

    @Override
    public long getBytesWritten() {
      return 0;
    }

    @Override
    public void finish() {
    }

    @Override
    public boolean finished() {
      return false;
    }

    @Override
    public int compress(byte[] b, int off, int len) {
      return 0;
    }

    @Override
    public void reset() {
    }

    @Override
    public void end() {
    }

    @Override
    public void reinit(Configuration conf) {
    }
  }

  /** Pool token only: the streams above do the decompression, so none of these methods do any work. */
  private static class NoOpDecompressor implements Decompressor {
    @Override
    public void setInput(byte[] b, int off, int len) {
    }

    @Override
    public boolean needsInput() {
      return false;
    }

    @Override
    public void setDictionary(byte[] b, int off, int len) {
    }

    @Override
    public boolean needsDictionary() {
      return false;
    }

    @Override
    public boolean finished() {
      return false;
    }

    @Override
    public int decompress(byte[] b, int off, int len) {
      return 0;
    }

    @Override
    public int getRemaining() {
      return 0;
    }

    @Override
    public void reset() {
    }

    @Override
    public void end() {
    }
  }

  @FunctionalInterface
  private interface IOAction {
    void run() throws IOException;
  }
}
