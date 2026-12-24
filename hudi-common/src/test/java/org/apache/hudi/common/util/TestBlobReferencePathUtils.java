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

package org.apache.hudi.common.util;

import org.apache.hudi.storage.StoragePath;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TestBlobReferencePathUtils {

  @ParameterizedTest
  @CsvSource({
      ".hoodie/.blob/a.bin, true",
      "rel/key.pdf, true",
      "/abs/key.pdf, false",
      "s3a://bucket/key.pdf, false",
      "file:/abs/key.pdf, false"
  })
  void classifiesTableRelativePaths(String externalPath, boolean expected) {
    assertEquals(expected, BlobReferencePathUtils.isTableRelative(externalPath));
  }

  @ParameterizedTest
  @ValueSource(strings = {"s3a://bucket/key.pdf", "file:/abs/key.pdf", "/abs/key.pdf"})
  void returnsAbsolutePathsUnchangedWithOrWithoutBasePath(String path) {
    assertEquals(path, BlobReferencePathUtils.resolveReferencePath(path, null));
    assertEquals(path, BlobReferencePathUtils.resolveReferencePath(path, "/tmp/t"));
    assertEquals(path, BlobReferencePathUtils.resolveReferencePath(path, "s3a://bucket/tables/t"));
  }

  @Test
  void resolvesRelativePathsAgainstTableBase() {
    assertEquals(new StoragePath("/tmp/t/rel/key.pdf"),
        new StoragePath(BlobReferencePathUtils.resolveReferencePath("rel/key.pdf", "/tmp/t")));
    assertEquals(new StoragePath("/tmp/t/rel/key.pdf"),
        new StoragePath(BlobReferencePathUtils.resolveReferencePath("rel/key.pdf", "/tmp/t/")));
    assertEquals(new StoragePath("s3a://bucket/tables/t/rel/key.pdf"),
        new StoragePath(BlobReferencePathUtils.resolveReferencePath("rel/key.pdf", "s3a://bucket/tables/t")));
    assertEquals(new StoragePath("s3a://bucket/a.bin"),
        new StoragePath(BlobReferencePathUtils.resolveReferencePath("a.bin", "s3a://bucket")));
  }

  @Test
  void rejectsMissingEmptyUnknownBaseAndEscapingPaths() {
    assertThrows(IllegalArgumentException.class, () -> BlobReferencePathUtils.resolveReferencePath(null, "/tmp/t"));
    assertThrows(IllegalArgumentException.class, () -> BlobReferencePathUtils.resolveReferencePath("", "/tmp/t"));
    for (String base : new String[] {null, "", "   "}) {
      IllegalArgumentException unknown = assertThrows(IllegalArgumentException.class,
          () -> BlobReferencePathUtils.resolveReferencePath("rel/key.pdf", base), String.valueOf(base));
      assertTrue(unknown.getMessage().contains("which is unknown here"), unknown.getMessage());
    }

    for (String escaping : new String[] {"../t2/key.pdf", ".hoodie/../../other/key.pdf", ".", "./", "dir/.."}) {
      IllegalArgumentException escaped = assertThrows(IllegalArgumentException.class,
          () -> BlobReferencePathUtils.resolveReferencePath(escaping, "/tmp/t"), escaping);
      assertTrue(escaped.getMessage().contains("outside the table base path"), escaped.getMessage());
    }
  }
}
