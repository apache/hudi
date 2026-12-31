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

package org.apache.hudi.common;

import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.model.HoodieBaseFile;
import org.apache.hudi.common.model.HoodieFileGroupId;
import org.apache.hudi.common.testutils.FixedDeletionVectorRef;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.exception.HoodieException;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests {@link ResolvedDeletionVectors}.
 */
class TestResolvedDeletionVectors {

  private static final String PARTITION = "p1";

  @Test
  void testAttachToReplacesClearsAndKeepsSlices() {
    FileSlice deleted = slice("f1", null);
    FileSlice previouslyDeleted = slice("f2", FixedDeletionVectorRef.of(1L));
    FileSlice replaced = slice("f3", FixedDeletionVectorRef.of(1L));
    FileSlice untouched = slice("f4", null);
    FileSlice withoutBaseFile = new FileSlice(PARTITION, "001", "f5");
    Map<String, Option<DeletionVectorRef>> refs = new HashMap<>();
    refs.put(path("f1"), Option.of(FixedDeletionVectorRef.of(2L)));
    refs.put(path("f2"), Option.empty());
    refs.put(path("f3"), Option.of(FixedDeletionVectorRef.of(3L)));
    refs.put(path("f4"), Option.empty());

    List<FileSlice> attached = new ResolvedDeletionVectors(refs, "s1")
        .attachTo(Arrays.asList(deleted, previouslyDeleted, replaced, untouched, withoutBaseFile));

    assertEquals(Option.of(FixedDeletionVectorRef.of(2L)), attached.get(0).getDeletionVector());
    assertFalse(attached.get(1).getDeletionVector().isPresent());
    assertEquals(Option.of(FixedDeletionVectorRef.of(3L)), attached.get(2).getDeletionVector());
    // A base file without a deletion vector is resolved too; a slice without a base file has nothing to resolve
    assertEquals(untouched, attached.get(3));
    assertFalse(attached.get(3).getDeletionVector().isPresent());
    assertTrue(attached.subList(0, 4).stream().allMatch(FileSlice::isDeletionVectorResolved));
    assertSame(withoutBaseFile, attached.get(4));
    assertFalse(attached.get(4).isDeletionVectorResolved());
    // The input slices are not changed
    assertFalse(untouched.isDeletionVectorResolved());
    assertFalse(deleted.getDeletionVector().isPresent());
    assertEquals(Option.of(FixedDeletionVectorRef.of(1L)), replaced.getDeletionVector());
  }

  @Test
  void testStateIdIsRequired() {
    NullPointerException exception = assertThrows(NullPointerException.class,
        () -> new ResolvedDeletionVectors(Collections.emptyMap(), null));
    assertEquals("The state id of resolved deletion vectors cannot be null", exception.getMessage());
  }

  @Test
  void testAttachToFailsOnBaseFileWithoutEntry() {
    ResolvedDeletionVectors resolved = new ResolvedDeletionVectors(Collections.singletonMap(path("f1"), Option.empty()), "s1");
    HoodieException error = assertThrows(HoodieException.class,
        () -> resolved.attachTo(Arrays.asList(slice("f1", null), slice("f2", null))));
    assertTrue(error.getMessage().contains(path("f2")), error.getMessage());
  }

  @Test
  void testRefsAreCopied() {
    Map<String, Option<DeletionVectorRef>> refs = new HashMap<>();
    ResolvedDeletionVectors resolved = new ResolvedDeletionVectors(refs, "s1");
    refs.put(path("f1"), Option.empty());
    assertTrue(resolved.getRefs().isEmpty());
    assertThrows(UnsupportedOperationException.class, () -> resolved.getRefs().put(path("f1"), Option.empty()));
  }

  private static String path(String fileId) {
    return "file:/tmp/table/" + PARTITION + "/" + fileId + "_1-0-1_001.parquet";
  }

  private static FileSlice slice(String fileId, DeletionVectorRef ref) {
    FileSlice slice = new FileSlice(new HoodieFileGroupId(PARTITION, fileId), "001", new HoodieBaseFile(path(fileId)),
        Collections.emptyList());
    return ref == null ? slice : slice.withDeletionVector(ref);
  }
}
