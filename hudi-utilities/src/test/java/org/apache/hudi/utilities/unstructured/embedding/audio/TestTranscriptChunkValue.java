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

package org.apache.hudi.utilities.unstructured.embedding.audio;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * The transcript chunk value type: it keeps what it was built from, and its speaker list is its own, unmodifiable copy.
 */
class TestTranscriptChunkValue {

  private static TranscriptChunkValue chunk(List<String> speakers) {
    return new TranscriptChunkValue(3, "[spk_0] hello\n[spk_1] hi", 7, new TranscriptChunkValue.Range(1200, 2500), speakers,
        new TranscriptChunkValue.Range(4, 5));
  }

  @Test
  void chunkKeepsItsFields() {
    TranscriptChunkValue chunk = chunk(Arrays.asList("spk_0", "spk_1"));
    assertEquals(3, chunk.ordinal());
    assertEquals("[spk_0] hello\n[spk_1] hi", chunk.text());
    assertEquals(7, chunk.tokenCount());
    assertEquals(1200, chunk.startMs());
    assertEquals(2500, chunk.endMs());
    assertEquals(Arrays.asList("spk_0", "spk_1"), chunk.speakers());
    assertEquals(4, chunk.firstSegment());
    assertEquals(5, chunk.lastSegment());
    assertEquals(chunk(Arrays.asList("spk_0", "spk_1")), chunk);
    assertEquals(chunk(Arrays.asList("spk_0", "spk_1")).hashCode(), chunk.hashCode());
    assertNotEquals(chunk(Arrays.asList("spk_0")), chunk);
  }

  @Test
  void speakersAreCopiedAndUnmodifiable() {
    List<String> speakers = new ArrayList<>(Arrays.asList("spk_0", "spk_1"));
    TranscriptChunkValue chunk = chunk(speakers);
    // a chunker that reuses its accumulator for the next chunk must not change this one
    speakers.clear();
    assertEquals(Arrays.asList("spk_0", "spk_1"), chunk.speakers());
    assertThrows(UnsupportedOperationException.class, () -> chunk.speakers().add("spk_2"));
  }
}
