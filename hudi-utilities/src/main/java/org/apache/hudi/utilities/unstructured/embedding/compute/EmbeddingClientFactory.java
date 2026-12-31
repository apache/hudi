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

import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.util.ReflectionUtils;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.utilities.unstructured.embedding.EmbeddingModelSpec;

/**
 * Resolves configured text embedding clients and validates their static configuration.
 */
public final class EmbeddingClientFactory {

  private EmbeddingClientFactory() {
  }

  /**
   * Instantiates and {@link EmbeddingClient#init initializes} the client of {@code spec}.
   *
   * @throws UnsupportedOperationException if no client class is set and the provider has no built-in client
   * @throws HoodieException if the client class cannot be instantiated or is not an {@link EmbeddingClient}
   */
  public static EmbeddingClient create(EmbeddingModelSpec spec, TypedProperties props) {
    EmbeddingClient client = newClient(spec);
    try {
      client.init(spec, props);
    } catch (RuntimeException e) {
      // a client whose init fails is closed; a failing close is kept on the init failure
      try {
        client.close();
      } catch (RuntimeException closeFailure) {
        e.addSuppressed(closeFailure);
      }
      throw e;
    }
    return client;
  }

  /**
   * The client class of {@code spec}, loaded and checked but not instantiated.
   *
   * @throws IllegalArgumentException if the configured {@code .client.class} does not load or is not an
   *     {@link EmbeddingClient}
   * @throws UnsupportedOperationException if no client class is set and the provider has no built-in client
   */
  public static String clientClassName(EmbeddingModelSpec spec) {
    return EmbeddingClientNames.clientClassName(spec);
  }

  /**
   * Validates on the driver the static configuration of a model, so a misconfigured model fails the run before any Spark work
   * rather than leaving every task's rows untouched: the rate-limit keys ({@link RequestRateLimiter}) of every model, then
   * the client's own check ({@link EmbeddingClient#checkConfig}) on an instance that is never initialized.
   *
   * @throws IllegalArgumentException naming the offending key
   * @throws EmbeddingClientConfigException naming a bad rate-limit key
   */
  public static void checkConfig(EmbeddingModelSpec spec, TypedProperties props) {
    // every model, whatever its client: a bad rate or burst is configuration, refused before any provider call
    RequestRateLimiter.validate(spec, props);
    newClient(spec).checkConfig(spec, props);
  }

  private static EmbeddingClient newClient(EmbeddingModelSpec spec) {
    String className = clientClassName(spec);
    Object instance = ReflectionUtils.loadClass(className);
    if (!(instance instanceof EmbeddingClient)) {
      throw new HoodieException("Embedding client class " + className + " of model " + spec.getAlias()
          + " is not an " + EmbeddingClient.class.getName());
    }
    return (EmbeddingClient) instance;
  }
}
