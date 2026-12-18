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

package org.apache.hudi.utilities.unstructured.embedding.text;

import lombok.AccessLevel;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.experimental.Accessors;

/**
 * One chunk as cut by {@link ChunkPacker}: the text (chunk prefix + overlap + new text, the prefix empty for the PDF chunker,
 * so its text is an exact slice of the stream) and its bookkeeping. A mark is what the caller appended the text under: a
 * 1-based page for the PDF chunker.
 */
@Getter
@Accessors(fluent = true)
@AllArgsConstructor(access = AccessLevel.PACKAGE)
public final class PackedChunk {

  /** The chunk text: {@link #prefixChars()} chars of chunk prefix, then {@link #overlapChars()} chars of overlap, then new text. */
  private final String text;
  /** Chars of overlap carried from the previous chunk, after the prefix. */
  private final int overlapChars;
  /** Chars of the chunk prefix at the start of {@link #text()}; 0 for the PDF chunker, which puts no prefix before a chunk. */
  private final int prefixChars;
  /** The mark of the chunk's first stream char (its overlap's first char, else its first new char). */
  private final int firstMark;
  /** The mark of the chunk's last char. */
  private final int lastMark;
  /** Tokens of {@link #text()} under the budget's tokenizer, re-counted after the cut. */
  private final int tokenCount;
  /** Words of {@link #text()}. */
  private final int wordCount;
}
