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

/**
 * Shared rule for resolving a blob reference's {@code external_path} across readers and writers.
 *
 * <p>A path with a URI scheme or a leading slash is opened as given; any other path is relative to its table's base path
 * and must stay inside that base directory.
 */
public final class BlobReferencePathUtils {

  private BlobReferencePathUtils() {
  }

  /**
   * Whether {@code externalPath} is relative to its table's base path: it has no URI scheme and no leading slash.
   *
   * @throws IllegalArgumentException if the path does not parse
   */
  public static boolean isTableRelative(String externalPath) {
    return !externalPath.startsWith(StoragePath.SEPARATOR)
        && new StoragePath(externalPath).toUri().getScheme() == null;
  }

  /**
   * Resolves a blob reference's {@code external_path}: an absolute path (with a URI scheme or leading slash) is returned
   * as given; a table-relative path is resolved against {@code tableBasePath} and verified to remain inside it.
   *
   * @throws IllegalArgumentException if {@code externalPath} is null or empty, if a relative path has no base path,
   *     if the path does not parse, or if the resolved path escapes {@code tableBasePath}
   */
  public static String resolveReferencePath(String externalPath, String tableBasePath) {
    if (externalPath == null || externalPath.isEmpty()) {
      throw new IllegalArgumentException("Blob reference must have a non-empty external_path");
    }
    if (!isTableRelative(externalPath)) {
      return externalPath;
    }
    if (tableBasePath == null || tableBasePath.trim().isEmpty()) {
      throw new IllegalArgumentException(
          "Blob reference '" + externalPath + "' is relative to its table's base path, which is unknown here");
    }
    StoragePath basePath = new StoragePath(tableBasePath);
    String resolved = new StoragePath(basePath, externalPath).toString();
    String baseString = basePath.toString();
    String basePrefix = baseString.endsWith(StoragePath.SEPARATOR)
        ? baseString
        : baseString + StoragePath.SEPARATOR;
    if (!resolved.startsWith(basePrefix) || resolved.length() <= basePrefix.length()) {
      throw new IllegalArgumentException(
          "Blob reference '" + externalPath + "' resolves to '" + resolved
              + "', outside the table base path '" + tableBasePath + "'");
    }
    return resolved;
  }
}
