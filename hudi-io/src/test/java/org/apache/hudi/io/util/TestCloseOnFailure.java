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

package org.apache.hudi.io.util;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

class TestCloseOnFailure {

  @Test
  void stepMarkedSuccessfulReleasesNothing() throws IOException {
    List<String> released = new ArrayList<>();
    try (CloseOnFailure<IOException> guard = new CloseOnFailure<>(() -> released.add("source"))) {
      guard.markSuccessful();
    }
    assertEquals(0, released.size());
  }

  @Test
  void failureAfterTheStepIsMarkedSuccessfulReleasesNothing() {
    List<String> released = new ArrayList<>();
    IllegalStateException later = new IllegalStateException("after the step");
    IllegalStateException thrown = assertThrows(IllegalStateException.class, () -> {
      try (CloseOnFailure<IOException> guard = new CloseOnFailure<>(() -> released.add("source"))) {
        guard.markSuccessful();
        throw later;
      }
    });
    assertSame(later, thrown);
    assertEquals(0, released.size());
    assertEquals(0, thrown.getSuppressed().length);
  }

  @Test
  void failedStepReleasesAndKeepsItsOwnFailure() {
    List<String> released = new ArrayList<>();
    IllegalStateException stepFailure = new IllegalStateException("step");
    IOException releaseFailure = new IOException("release");
    IllegalStateException thrown = assertThrows(IllegalStateException.class, () -> {
      try (CloseOnFailure<IOException> guard = new CloseOnFailure<>(() -> {
        released.add("source");
        throw releaseFailure;
      })) {
        throw stepFailure;
      }
    });
    assertSame(stepFailure, thrown);
    assertEquals(1, released.size());
    assertArrayEquals(new Throwable[] {releaseFailure}, thrown.getSuppressed());
  }

  @Test
  void stepLeftUnmarkedReleasesAndThrowsTheReleaseFailure() {
    IOException releaseFailure = new IOException("release");
    IOException thrown = assertThrows(IOException.class, () -> {
      try (CloseOnFailure<IOException> guard = new CloseOnFailure<>(() -> {
        throw releaseFailure;
      })) {
        // left without markSuccessful
      }
    });
    assertSame(releaseFailure, thrown);
  }

  @Test
  void releasesRunInReverseOrderAndLaterFailuresAreSuppressed() {
    List<String> released = new ArrayList<>();
    IllegalStateException second = new IllegalStateException("second");
    IllegalStateException first = new IllegalStateException("first");
    IllegalStateException thrown = assertThrows(IllegalStateException.class, () -> {
      try (Release<RuntimeException> a = () -> {
        released.add("a");
        throw first;
      }; Release<RuntimeException> b = () -> {
        released.add("b");
        throw second;
      }) {
        released.add("block");
      }
    });
    assertEquals(Arrays.asList("block", "b", "a"), released);
    assertSame(second, thrown);
    assertArrayEquals(new Throwable[] {first}, thrown.getSuppressed());
  }
}
