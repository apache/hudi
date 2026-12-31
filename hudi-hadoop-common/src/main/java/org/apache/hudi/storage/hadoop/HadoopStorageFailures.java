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

import org.apache.hadoop.fs.UnsupportedFileSystemException;
import org.apache.hadoop.security.AccessControlException;

import java.nio.file.AccessDeniedException;

/**
 * Classifies failures of the Hadoop file systems and their object-store connectors, whose exception types and
 * messages differ per connector, so callers above {@link HoodieHadoopStorage} do not name connector classes.
 */
public final class HadoopStorageFailures {

  /** The simple name of the HTTP response exception the GCS connector's refused requests are caused by. */
  private static final String GCS_HTTP_RESPONSE_EXCEPTION = "HttpResponseException";
  /** The HTTP status of a refused request. */
  private static final int HTTP_FORBIDDEN = 403;
  /**
   * The reasons of a GCS 403 that refuses a request for its rate, not its access: the JSON error names one of them
   * ({@code "reason": "rateLimitExceeded"}), and a later attempt may pass.
   */
  private static final String[] GCS_RATE_LIMIT_REASONS = {"\"rateLimitExceeded\"", "\"userRateLimitExceeded\""};
  /** How S3A reports an object that changed under a read pinned to its ETag or version. */
  private static final String S3A_REMOTE_FILE_CHANGED_EXCEPTION = "org.apache.hadoop.fs.s3a.RemoteFileChangedException";

  private HadoopStorageFailures() {
  }

  /**
   * Whether {@code cause} itself is an access denial: {@link AccessDeniedException} (how S3A reports a 403 or a KMS denial),
   * Hadoop's {@link AccessControlException} (an HDFS permission check), or the GCS connector's HTTP 403 response unless it
   * names a rate-limit reason ({@code rateLimitExceeded}, {@code userRateLimitExceeded}): such a 403 is a quota a later attempt
   * may pass. The GCS connector raises an IOException caused by its JSON error response, whose class is relocated under the
   * connector's own package in the shaded connector jar, so it is recognized by its class's simple name in the hierarchy
   * ({@code HttpResponseException}) and its message, which starts with the status code and carries the JSON error with its
   * reason.
   */
  public static boolean isAccessDenied(Throwable cause) {
    if (cause instanceof AccessDeniedException || cause instanceof AccessControlException) {
      return true;
    }
    for (Class<?> type = cause.getClass(); type != null; type = type.getSuperclass()) {
      if (GCS_HTTP_RESPONSE_EXCEPTION.equals(type.getSimpleName())) {
        String message = cause.getMessage();
        return message != null && message.startsWith(HTTP_FORBIDDEN + " ") && !namesRateLimit(message);
      }
    }
    return false;
  }

  private static boolean namesRateLimit(String message) {
    for (String reason : GCS_RATE_LIMIT_REASONS) {
      if (message.contains(reason)) {
        return true;
      }
    }
    return false;
  }

  /** Whether {@code cause} itself reports that an object changed under a read pinned to the version it was opened with. */
  public static boolean isObjectChanged(Throwable cause) {
    return S3A_REMOTE_FILE_CHANGED_EXCEPTION.equals(cause.getClass().getName());
  }

  /** Whether {@code cause} itself reports a scheme that no file system of this deployment serves. */
  public static boolean isUnsupportedFileSystem(Throwable cause) {
    return cause instanceof UnsupportedFileSystemException;
  }
}
