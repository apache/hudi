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

package org.apache.hudi.metadata;

import org.junit.jupiter.api.Test;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Tests that closing the sources of a keyed lookup closes each of them, whichever of them fail.
 */
class TestMetadataKeyedLookupClose {

  @Test
  void testEverySourceIsClosedAndTheFirstFailureIsThrown() {
    List<String> closed = new ArrayList<>();
    IOException first = new IOException("first");
    IllegalStateException second = new IllegalStateException("second");
    IOException third = new IOException("third");
    List<Closeable> sources = Arrays.asList(
        () -> closed.add("a"),
        () -> {
          closed.add("b");
          throw first;
        },
        () -> closed.add("c"),
        () -> {
          closed.add("d");
          throw second;
        },
        () -> {
          closed.add("e");
          throw third;
        },
        () -> closed.add("f"));

    IOException thrown = assertThrows(IOException.class, () -> MetadataKeyedLookup.closeAll(sources));

    assertSame(first, thrown);
    assertArrayEquals(new Throwable[] {second, third}, thrown.getSuppressed());
    assertEquals(Arrays.asList("a", "b", "c", "d", "e", "f"), closed);
  }

  @Test
  void testAFailureThatIsNotOfTheStorageIsThrownAsItIs() {
    List<String> closed = new ArrayList<>();
    IllegalStateException failure = new IllegalStateException("failure");
    List<Closeable> sources = Arrays.asList(
        () -> {
          closed.add("a");
          throw failure;
        },
        () -> closed.add("b"));

    assertSame(failure, assertThrows(IllegalStateException.class, () -> MetadataKeyedLookup.closeAll(sources)));
    assertEquals(Arrays.asList("a", "b"), closed);
    assertDoesNotThrow(() -> MetadataKeyedLookup.closeAll(new ArrayList<>()));
  }
}
