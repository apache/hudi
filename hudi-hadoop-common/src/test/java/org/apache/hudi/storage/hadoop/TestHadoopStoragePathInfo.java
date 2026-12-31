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

package org.apache.hudi.storage.hadoop;

import org.apache.hudi.storage.StoragePath;

import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.Path;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

class TestHadoopStoragePathInfo {

  private static final Path PATH = new Path("file:///bucket/object");

  @Test
  void statusWithoutVersionAttributesHasNoContentVersion() throws IOException {
    FileStatus status = new FileStatus(7L, false, 1, 64L, 1000L, PATH);
    HadoopStoragePathInfo info = new HadoopStoragePathInfo(status);
    assertNull(info.getContentVersion());
    assertSame(status, info.getFileStatus());
    assertEquals(new StoragePath("file:///bucket/object"), info.getPath());
    assertEquals(7L, info.getLength());
    assertEquals(1000L, info.getModificationTime());
    assertEquals(64L, info.getBlockSize());
    assertFalse(info.isDirectory());
  }

  @Test
  void contentVersionFollowsEachConnectorAttribute() throws IOException {
    String base = version(new VersionedStatus("v1", "e1", "g1"));
    assertEquals(base, version(new VersionedStatus("v1", "e1", "g1")));
    assertNotEquals(base, version(new VersionedStatus("v2", "e1", "g1")));
    assertNotEquals(base, version(new VersionedStatus("v1", "e2", "g1")));
    assertNotEquals(base, version(new VersionedStatus("v1", "e1", "g2")));
    assertNotEquals(base, version(new VersionedStatus(null, "e1", "g1")));
  }

  /** S3 reports the text "null" as the version of an unversioned object: it is a value, not an absent attribute. */
  @Test
  void absentAttributeDiffersFromAnyValue() throws IOException {
    assertNotEquals(version(new VersionedStatus("null", "e1", null)), version(new VersionedStatus(null, "e1", null)));
    assertNotEquals(version(new VersionedStatus("a,etag=1:b", null, null)), version(new VersionedStatus("a", "b", null)));
    // an empty attribute is an absent one
    assertEquals(version(new VersionedStatus("", "e1", null)), version(new VersionedStatus(null, "e1", null)));
    assertNull(version(new VersionedStatus("", "", "")));
  }

  @Test
  void etagIsReadUnderEitherSpelling() throws IOException {
    assertEquals(version(new VersionedStatus(null, "e1", null)), version(new LowerCaseEtagStatus("e1")));
  }

  @Test
  void attributeTheConnectorDoesNotSupportIsAbsentAndAFailingOneFails() {
    assertThrows(IOException.class, () -> new HadoopStoragePathInfo(new FailingStatus(new IllegalStateException("injected"))));
    assertEquals("versionId=-,etag=2:e1,generation=-", assertDoesNotThrowVersion(new UnsupportedVersionStatus("e1")));
  }

  @Test
  void serializedInfoKeepsItsContentVersionAndDropsTheStatus() throws Exception {
    HadoopStoragePathInfo info = new HadoopStoragePathInfo(new VersionedStatus("v1", "e1", null));
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
      out.writeObject(info);
    }
    HadoopStoragePathInfo read;
    try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
      read = (HadoopStoragePathInfo) in.readObject();
    }
    assertEquals(info.getContentVersion(), read.getContentVersion());
    assertEquals(info.getLength(), read.getLength());
    assertNull(read.getFileStatus());
  }

  private static String version(FileStatus status) throws IOException {
    return new HadoopStoragePathInfo(status).getContentVersion();
  }

  private static String assertDoesNotThrowVersion(FileStatus status) {
    try {
      return version(status);
    } catch (IOException e) {
      throw new AssertionError(e);
    }
  }

  public static class VersionedStatus extends FileStatus {
    private final String versionId;
    private final String etag;
    private final String generation;

    VersionedStatus(String versionId, String etag, String generation) {
      super(3L, false, 1, 64L, 1000L, PATH);
      this.versionId = versionId;
      this.etag = etag;
      this.generation = generation;
    }

    public String getVersionId() {
      return versionId;
    }

    public String getETag() {
      return etag;
    }

    public String getGeneration() {
      return generation;
    }
  }

  public static class LowerCaseEtagStatus extends FileStatus {
    private final String etag;

    LowerCaseEtagStatus(String etag) {
      super(3L, false, 1, 64L, 1000L, PATH);
      this.etag = etag;
    }

    public String getEtag() {
      return etag;
    }
  }

  public static class UnsupportedVersionStatus extends FileStatus {
    private final String etag;

    UnsupportedVersionStatus(String etag) {
      super(3L, false, 1, 64L, 1000L, PATH);
      this.etag = etag;
    }

    public String getVersionId() {
      throw new UnsupportedOperationException("no versions on this store");
    }

    public String getETag() {
      return etag;
    }
  }

  public static class FailingStatus extends FileStatus {
    private final RuntimeException failure;

    FailingStatus(RuntimeException failure) {
      super(3L, false, 1, 64L, 1000L, PATH);
      this.failure = failure;
    }

    public String getETag() {
      throw failure;
    }
  }
}
