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

package org.apache.hudi.io.compress.airlift;

import org.apache.hudi.io.compress.CompressionCodec;
import org.apache.hudi.io.compress.HoodieCompressor;

import io.airlift.compress.zstd.ZstdHadoopStreams;

/**
 * Implementation of {@link HoodieCompressor} for {@link CompressionCodec#ZSTD} compression
 * codec using airlift aircompressor's ZSTD codec.
 *
 * <p>ZSTD decompresses much faster than GZIP at a comparable compression ratio, which suits
 * read-heavy HFiles where a whole block is inflated to serve a single key lookup.
 */
public class HoodieAirliftZstdCompressor extends HoodieAirliftCompressor {
  public HoodieAirliftZstdCompressor() {
    super(new ZstdHadoopStreams());
  }
}
