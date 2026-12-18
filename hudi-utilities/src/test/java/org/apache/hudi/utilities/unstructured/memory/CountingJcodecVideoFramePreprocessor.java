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

package org.apache.hudi.utilities.unstructured.memory;

import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.utilities.unstructured.embedding.prep.Chunk;
import org.apache.hudi.utilities.unstructured.embedding.prep.JcodecVideoFramePreprocessor;
import org.apache.hudi.utilities.unstructured.embedding.source.BlobInputStreamSupplier;
import org.apache.hudi.utilities.unstructured.embedding.source.SourceFileMetadata;
import org.apache.hudi.utilities.unstructured.embedding.text.Tokenizer;

import java.io.IOException;

/** The JCodec frame preprocessor, unchanged, with each decode counted by {@link VideoDecodeConcurrency} (same name, same rows). */
public class CountingJcodecVideoFramePreprocessor extends JcodecVideoFramePreprocessor {

  @Override
  public ClosableIterator<Chunk> open(BlobInputStreamSupplier bytes, SourceFileMetadata file, Tokenizer tokenizer, TypedProperties props)
      throws IOException {
    return VideoDecodeConcurrency.track(super.open(bytes, file, tokenizer, props));
  }
}
