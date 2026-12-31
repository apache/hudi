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

import net.bytebuddy.ByteBuddy;
import org.apache.hadoop.fs.UnsupportedFileSystemException;
import org.apache.hadoop.security.AccessControlException;
import org.junit.jupiter.api.Test;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.file.AccessDeniedException;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TestHadoopStorageFailures {

  @Test
  void accessDenialsOfEachConnectorAreRecognized() {
    assertTrue(HadoopStorageFailures.isAccessDenied(new AccessDeniedException("s3a://bucket/key")));
    assertTrue(HadoopStorageFailures.isAccessDenied(new AccessControlException("Permission denied: user=reader")));
    assertTrue(HadoopStorageFailures.isAccessDenied(new HttpResponseException("403 Forbidden\n{\"reason\": \"forbidden\"}")));
    assertTrue(HadoopStorageFailures.isAccessDenied(new JsonResponseException("403 Forbidden")));
  }

  @Test
  void rateLimitsAndOtherFailuresAreNotAccessDenials() {
    assertFalse(HadoopStorageFailures.isAccessDenied(
        new HttpResponseException("403 Forbidden\n{\"reason\": \"rateLimitExceeded\"}")));
    assertFalse(HadoopStorageFailures.isAccessDenied(
        new HttpResponseException("403 Forbidden\n{\"reason\": \"userRateLimitExceeded\"}")));
    assertFalse(HadoopStorageFailures.isAccessDenied(new HttpResponseException("404 Not Found")));
    assertFalse(HadoopStorageFailures.isAccessDenied(new HttpResponseException(null)));
    assertFalse(HadoopStorageFailures.isAccessDenied(new FileNotFoundException("gone")));
    // only the failure itself is looked at, never its cause
    assertFalse(HadoopStorageFailures.isAccessDenied(new IOException("wrapped", new AccessDeniedException("key"))));
  }

  @Test
  void unsupportedFileSystemIsRecognized() {
    assertTrue(HadoopStorageFailures.isUnsupportedFileSystem(new UnsupportedFileSystemException("No FileSystem for scheme: s4")));
    assertFalse(HadoopStorageFailures.isUnsupportedFileSystem(new IOException("No FileSystem for scheme: s4")));
  }

  @Test
  void onlyTheS3aChangedFileFailureIsAnObjectChange() throws Exception {
    // S3A is not on this classpath: a class of its exception's name
    assertTrue(HadoopStorageFailures.isObjectChanged(new ByteBuddy().subclass(IOException.class)
        .name("org.apache.hadoop.fs.s3a.RemoteFileChangedException").make().load(getClass().getClassLoader()).getLoaded()
        .getConstructor(String.class).newInstance("ETag changed")));
    assertFalse(HadoopStorageFailures.isObjectChanged(new IOException("RemoteFileChangedException")));
    assertFalse(HadoopStorageFailures.isObjectChanged(new FileNotFoundException("gone")));
  }

  /** Named as the response exception of the GCS connector, which is recognized by its simple name. */
  private static class HttpResponseException extends IOException {
    HttpResponseException(String message) {
      super(message);
    }
  }

  private static final class JsonResponseException extends HttpResponseException {
    JsonResponseException(String message) {
      super(message);
    }
  }
}
