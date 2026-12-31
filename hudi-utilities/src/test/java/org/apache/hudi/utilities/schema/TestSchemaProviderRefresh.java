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

package org.apache.hudi.utilities.schema;

import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.util.Option;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Checks that schema providers wrapping other providers pass {@link SchemaProvider#refresh()} on.
 */
class TestSchemaProviderRefresh {

  @Test
  void testDelegatingSchemaProviderRefreshesSourceAndTarget() {
    RefreshCountingSchemaProvider source = new RefreshCountingSchemaProvider();
    RefreshCountingSchemaProvider target = new RefreshCountingSchemaProvider();
    new DelegatingSchemaProvider(new TypedProperties(), null, source, target).refresh();
    assertEquals(1, source.refreshes);
    assertEquals(1, target.refreshes);

    RefreshCountingSchemaProvider shared = new RefreshCountingSchemaProvider();
    new DelegatingSchemaProvider(new TypedProperties(), null, shared, shared).refresh();
    assertEquals(1, shared.refreshes);
  }

  @Test
  void testSchemaProviderWithPostProcessorRefreshesWrappedProvider() {
    RefreshCountingSchemaProvider wrapped = new RefreshCountingSchemaProvider();
    new SchemaProviderWithPostProcessor(wrapped, Option.empty()).refresh();
    assertEquals(1, wrapped.refreshes);
  }

  private static class RefreshCountingSchemaProvider extends SchemaProvider {
    private int refreshes;

    RefreshCountingSchemaProvider() {
      super(new TypedProperties());
    }

    @Override
    public void refresh() {
      refreshes++;
    }
  }
}
