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

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.Paths;
import java.util.function.Function;
import java.util.function.UnaryOperator;
import java.util.regex.Pattern;

/**
 * Reads one secret token (an API key, an access token) from a file (e.g. a mounted Kubernetes secret) or an environment
 * variable named by config, for every provider client. A message names the config key only, never what the key is set to: a token
 * pasted there by mistake can look like a variable name or a path.
 */
public final class SingleTokenReader {

  private static final Pattern ENV_VAR_NAME = Pattern.compile("[A-Za-z_]\\w*");

  private SingleTokenReader() {
  }

  /**
   * Refuses a {@code .credential.env} value that is not an environment variable name, without echoing it. A key or token of
   * letters, digits and underscores alone passes, so no other message may echo the value either.
   *
   * @param key the config key, named in the message
   * @throws IllegalArgumentException when {@code name} is not letters, digits and underscores, not starting with a digit
   */
  public static void checkEnvName(String key, String name) {
    if (!ENV_VAR_NAME.matcher(name).matches()) {
      throw new IllegalArgumentException(key + " must be an environment variable NAME (letters, digits, underscores), never "
          + "the key itself");
    }
  }

  /**
   * @param file        the file holding the token, or null to read {@code env}
   * @param env         the environment variable holding the token, read when {@code file} is null
   * @param environment looks up an environment variable ({@code System::getenv} in production)
   * @param what        the token's name in messages ("API key", "Jina API key", ...)
   * @param configKey   the config key that names the file or the variable, for messages
   * @param failure     the caller's exception for a message
   * @return the trimmed token
   * @throws RuntimeException from {@code failure} when the source is unreadable, empty or holds anything but one printable ASCII
   *     token (a multi-line file, an inner space)
   */
  public static String read(String file, String env, UnaryOperator<String> environment, String what, String configKey,
                            Function<String, ? extends RuntimeException> failure) {
    String source = (file == null ? "the environment variable" : "the file") + " named by " + configKey;
    String value;
    if (file != null) {
      try {
        value = new String(Files.readAllBytes(Paths.get(file)), StandardCharsets.UTF_8);
      } catch (IOException | InvalidPathException e) {
        throw failure.apply("Cannot read the " + what + " from " + source + ": " + e.getClass().getSimpleName());
      }
    } else {
      value = environment.apply(env);
    }
    if (value == null || value.trim().isEmpty()) {
      throw failure.apply("No " + what + " in " + source);
    }
    String trimmed = value.trim();
    if (!isSinglePrintableToken(trimmed)) {
      // an HTTP client would echo such a token in its "invalid header value" error; never name the character or value
      throw failure.apply("The " + what + " in " + source + " contains whitespace, control or non-ASCII characters; it must be "
          + "a single printable token");
    }
    return trimmed;
  }

  /**
   * One printable ASCII token, nothing else: an HTTP client echoes an invalid header value in its error, so a value that fails
   * this is never sent and never quoted.
   */
  public static boolean isSinglePrintableToken(String value) {
    if (value.isEmpty()) {
      return false;
    }
    for (int i = 0; i < value.length(); i++) {
      char c = value.charAt(i);
      if (c < '!' || c > '~') {
        return false;
      }
    }
    return true;
  }
}
