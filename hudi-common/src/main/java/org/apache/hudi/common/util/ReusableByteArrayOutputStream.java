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

package org.apache.hudi.common.util;

import java.io.ByteArrayOutputStream;

/**
 * A {@link ByteArrayOutputStream} meant to be cached per thread. {@link #reset()} drops a backing array that grew
 * past {@link #MAX_RETAINED_CAPACITY}, so an idle pool thread does not hold on to the largest value it ever wrote.
 * Call {@link #reset()} after each use, not only before the next one.
 */
public class ReusableByteArrayOutputStream extends ByteArrayOutputStream {

  static final int INITIAL_CAPACITY = 1024 * 1024;
  public static final int MAX_RETAINED_CAPACITY = 4 * 1024 * 1024;

  public ReusableByteArrayOutputStream() {
    super(INITIAL_CAPACITY);
  }

  @Override
  public synchronized void reset() {
    super.reset();
    if (buf.length > MAX_RETAINED_CAPACITY) {
      buf = new byte[INITIAL_CAPACITY];
    }
  }

  public synchronized int capacity() {
    return buf.length;
  }
}
