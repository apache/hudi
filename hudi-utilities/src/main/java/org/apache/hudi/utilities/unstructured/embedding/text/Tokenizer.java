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

import org.apache.hudi.ApiMaturityLevel;
import org.apache.hudi.PublicAPIClass;
import org.apache.hudi.PublicAPIMethod;

/**
 * Counts tokens the way the target embedding model would, so chunks are cut below its input limit
 * (a configurable tokenizer computes the token count of the current chunk). The packer decides every cut from
 * {@link #countTokens} alone, so the chunks of a text depend only on its counts.
 * Implementations need a public no-arg constructor.
 */
@PublicAPIClass(maturity = ApiMaturityLevel.EVOLVING)
public interface Tokenizer {

  /**
   * The tokens of {@code text} under the target model's tokenizer: 0 for null or empty text, never negative, and the same
   * for the same text on every call (the chunks of a table depend on it). A failure to count throws a
   * {@link TokenizerException}; a negative count fails the file like one.
   */
  @PublicAPIMethod(maturity = ApiMaturityLevel.EVOLVING)
  int countTokens(String text);

  /**
   * Stable identity of this tokenizer; recorded in the preprocessing style text as {@code tokenizer=<id>} and pinned on the
   * table as {@code hoodie.table.embedding.prep.tokenizer.id} (the class is not pinned: another class with the same id is the same
   * tokenizer). A custom tokenizer's settings live outside the prep prefixes (an undeclared key there is refused at job start),
   * and a setting that changes its counts must change this id. Counts follow the running JDK's text handling, so the same id
   * can count slightly differently on a different JDK.
   */
  @PublicAPIMethod(maturity = ApiMaturityLevel.EVOLVING)
  String id();

  /**
   * Whether counts are additive at a word space: {@code countTokens(a + b) == countTokens(a) + countTokens(b)} whenever
   * {@code b} starts with U+0020 and {@code a} ends with a char that is whitespace in no sense a tokenizer may use (not
   * {@link Character#isWhitespace}, not {@link Character#isSpaceChar}, not U+0085). It lets the packer count a growing
   * text by its new part only. False (the default) makes every count a full count of the text, which is always correct;
   * claiming it falsely makes the packer's counts wrong, so its chunks differ from those of full counting or fail their
   * re-count.
   */
  @PublicAPIMethod(maturity = ApiMaturityLevel.EVOLVING)
  default boolean isAdditiveAtWordSpaces() {
    return false;
  }
}
