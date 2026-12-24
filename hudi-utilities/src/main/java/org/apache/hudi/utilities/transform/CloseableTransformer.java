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

package org.apache.hudi.utilities.transform;

import org.apache.hudi.ApiMaturityLevel;
import org.apache.hudi.PublicAPIClass;
import org.apache.hudi.PublicAPIMethod;

/**
 * A {@link Transformer} that holds driver resources, which the streamer releases when it stops or rebuilds its transformers. It
 * takes them when it runs, not when it is constructed: a transformer chain that cannot be built is not closed.
 */
@PublicAPIClass(maturity = ApiMaturityLevel.EVOLVING)
public interface CloseableTransformer extends Transformer, AutoCloseable {

  @Override
  @PublicAPIMethod(maturity = ApiMaturityLevel.EVOLVING)
  void close();
}
