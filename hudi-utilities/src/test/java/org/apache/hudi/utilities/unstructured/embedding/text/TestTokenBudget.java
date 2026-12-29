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

import org.apache.hudi.exception.HoodieException;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.ToIntFunction;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * The prefix search of {@link TokenBudget} and the forced in-word split of {@link ChunkPacker} that uses it, with
 * tokenizers whose counts are known exactly.
 */
class TestTokenBudget {

  private static final PackFailures FAILURES = (kind, message, cause) -> new PackingFailure(kind, message);

  /** Counts code points: monotone, so the search finds the largest end. */
  private static final Tokenizer CODE_POINTS = new FixedTokenizer("code-points", text -> text.codePointCount(0, text.length()));

  /**
   * Counts code points, plus 2 when the text ends with {@code A}: like a BPE character that only a merge with the next
   * one makes cheap, {@code xA} counts 4 while {@code xAB} counts 3.
   */
  private static final Tokenizer MERGING = new FixedTokenizer("merging",
      text -> text.codePointCount(0, text.length()) + (text.endsWith("A") ? 2 : 0));

  /** Counts code points, plus 100 when the text ends with {@code A}. */
  private static final Tokenizer NEVER_ENDS_IN_A = new FixedTokenizer("never-ends-in-a",
      text -> text.codePointCount(0, text.length()) + (text.endsWith("A") ? 100 : 0));

  @Test
  void checkedPrefixEndIsTheLargestFittingEndForMonotoneCounts() {
    String text = "ab\uD83D\uDE00cd\uD83D\uDE00\uD83D\uDE00e";   // 8 code points, 11 chars
    for (int max = 0; max <= 9; max++) {
      int end = budget(CODE_POINTS, max).checkedPrefixEnd("", text);
      assertEquals(text.offsetByCodePoints(0, Math.min(max, 8)), end, "max " + max);
    }
    assertEquals(2, budget(CODE_POINTS, 5).checkedPrefixEnd("abc", text), "the head counts against the limit");
    assertEquals(0, budget(CODE_POINTS, 5).checkedPrefixEnd("", ""));
    assertEquals(0, budget(CODE_POINTS, 2).checkedPrefixEnd("abc", ""), "a head that does not fit leaves no end");
  }

  @Test
  void singleCodePointThatExceedsTheBudgetFailsThroughThePacker() {
    TokenBudget budget = budget(CODE_POINTS, 2);
    for (String word : Arrays.asList("A", "\uD83D\uDE00")) { // an emoji: one code point, two chars
      assertEquals(0, budget.checkedPrefixEnd("P:", word));
      ChunkPacker packer = ChunkPacker.withDeclaredBoundaries(budget, 0, (mark, start) -> "P:");
      packer.appendSegment(word, 1, ChunkPacker.Boundary.SENTENCE);
      PackingFailure failure = assertThrows(PackingFailure.class, () -> packer.cut(true));
      assertEquals(PackFailures.Kind.TOKENIZER_ERROR, failure.kind);
    }
  }

  @Test
  void checkedPrefixEndFindsALongerPrefixWhenTheFirstCodePointDoesNotFit() {
    // "P:A" counts 5 and "P:AB" counts 4 under a limit of 4, so the search alone would stop at 0
    assertEquals(2, budget(MERGING, 4).checkedPrefixEnd("P:", "ABx"));
    // a prefix ending in A never fits: the first fitting end is found up to the probe bound and not past it
    int bound = TokenBudget.MAX_PROBED_CODE_POINTS;
    String atBound = repeat('A', bound - 1) + "B";
    assertEquals(atBound.length(), budget(NEVER_ENDS_IN_A, 2 + bound).checkedPrefixEnd("P:", atBound + "x"));
    String pastBound = repeat('A', bound) + "B";
    assertEquals(0, budget(NEVER_ENDS_IN_A, 2 + bound + 1).checkedPrefixEnd("P:", pastBound + "x"));
  }

  @Test
  void forcedSplitPacksAWordWhoseFirstCodePointDoesNotFit() {
    TokenBudget budget = budget(MERGING, 4);
    ChunkPacker packer = ChunkPacker.withDeclaredBoundaries(budget, 0, (mark, start) -> "P:");
    packer.appendSegment("ABx", 1, ChunkPacker.Boundary.SENTENCE);
    List<String> chunks = new ArrayList<>();
    for (PackedChunk chunk = packer.cut(true); chunk != null; chunk = packer.cut(true)) {
      chunks.add(chunk.text());
      assertEquals(MERGING.countTokens(chunk.text()), chunk.tokenCount());
    }
    assertEquals(Arrays.asList("P:AB", "P:x"), chunks);
  }

  @Test
  void negativeCountIsATokenizerFailure() {
    TokenBudget budget = budget(new FixedTokenizer("negative", text -> -1), 4);
    PackingFailure failure = assertThrows(PackingFailure.class, () -> budget.count("abc"));
    assertEquals(PackFailures.Kind.TOKENIZER_ERROR, failure.kind);
    assertEquals("tokenizer negative counted -1 tokens for a text of 3 chars", failure.getMessage());
  }

  private static TokenBudget budget(Tokenizer tokenizer, int maxTokens) {
    return new TokenBudget(tokenizer, maxTokens, Integer.MAX_VALUE, 1024, FAILURES);
  }

  private static String repeat(char c, int times) {
    char[] chars = new char[times];
    Arrays.fill(chars, c);
    return new String(chars);
  }

  private static final class PackingFailure extends HoodieException {
    private final PackFailures.Kind kind;

    PackingFailure(PackFailures.Kind kind, String message) {
      super(message);
      this.kind = kind;
    }
  }

  private static final class FixedTokenizer implements Tokenizer {
    private final String id;
    private final ToIntFunction<String> counts;

    FixedTokenizer(String id, ToIntFunction<String> counts) {
      this.id = id;
      this.counts = counts;
    }

    @Override
    public int countTokens(String text) {
      return text == null ? 0 : counts.applyAsInt(text);
    }

    @Override
    public String id() {
      return id;
    }
  }
}
