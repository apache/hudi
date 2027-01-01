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

package org.apache.hudi.utilities.unstructured.embedding.compute;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TestSingleTokenReader {

  private static final String CONFIG_KEY = "hoodie.model.m.credential";
  /** A key made of letters, digits and an underscore, as some providers issue: it reads as a variable name and as a path. */
  private static final String PASTED_KEY = "jina_0123456789abcdef";

  @TempDir
  Path directory;

  @Test
  void readsTheTrimmedTokenOfAFileOrAVariable() throws IOException {
    Path file = Files.write(directory.resolve("token"), "  secret-1\n".getBytes(StandardCharsets.UTF_8));
    assertEquals("secret-1", read(file.toString(), null, null));
    assertEquals("secret-2", read(null, "MY_KEY", "secret-2 "));
  }

  /** A token pasted where the name of its variable or file belongs must not reach a message. */
  @Test
  void tokenPastedIntoTheSettingIsNotEchoed() {
    assertDoesNotThrow(() -> SingleTokenReader.checkEnvName(CONFIG_KEY, PASTED_KEY), "it cannot be told from a variable name");
    assertNamesTheKeyOnly(assertThrows(EmbeddingClientConfigException.class, () -> read(null, PASTED_KEY, null)), PASTED_KEY);
    assertNamesTheKeyOnly(assertThrows(EmbeddingClientConfigException.class, () -> read(PASTED_KEY, null, null)), PASTED_KEY);
    String notAPath = PASTED_KEY + "\0";
    assertNamesTheKeyOnly(assertThrows(EmbeddingClientConfigException.class, () -> read(notAPath, null, null)), PASTED_KEY);
    String notAName = "sk-0123";
    assertNamesTheKeyOnly(assertThrows(IllegalArgumentException.class, () -> SingleTokenReader.checkEnvName(CONFIG_KEY, notAName)), notAName);
  }

  @ParameterizedTest
  @ValueSource(strings = {"", "  ", "two tokens", "line1\nline2", "tab\tinside"})
  void refusesAValueThatIsNotOneTokenWithoutEchoingIt(String value) {
    RuntimeException refused = assertThrows(EmbeddingClientConfigException.class, () -> read(null, "MY_KEY", value));
    assertTrue(refused.getMessage().contains(CONFIG_KEY), refused.getMessage());
    assertFalse(!value.trim().isEmpty() && refused.getMessage().contains(value), refused.getMessage());
  }

  private static String read(String file, String env, String variable) {
    return SingleTokenReader.read(file, env, name -> variable, "API key", CONFIG_KEY, EmbeddingClientConfigException::new);
  }

  private static void assertNamesTheKeyOnly(RuntimeException failure, String secret) {
    assertTrue(failure.getMessage().contains(CONFIG_KEY), failure.getMessage());
    for (Throwable t = failure; t != null; t = t.getCause()) {
      assertFalse(String.valueOf(t.getMessage()).contains(secret), t.toString());
    }
  }
}
