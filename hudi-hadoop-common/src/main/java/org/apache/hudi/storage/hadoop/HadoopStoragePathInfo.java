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

import org.apache.hudi.storage.StoragePathInfo;

import org.apache.hadoop.fs.FileStatus;

import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;

import static org.apache.hudi.hadoop.fs.HadoopFSUtils.convertToStoragePath;

/**
 * The {@link StoragePathInfo} of a Hadoop {@link FileStatus} that keeps the status and the content version its
 * connector reports, as {@link HoodieHadoopStorage#getVersionedPathInfo} returns it. The status is not serialized: an
 * instance that was shipped keeps its content version and opens like a plain {@link StoragePathInfo}.
 */
public class HadoopStoragePathInfo extends StoragePathInfo {

  private static final long serialVersionUID = 1L;

  private final transient FileStatus fileStatus;
  private final String contentVersion;

  public HadoopStoragePathInfo(FileStatus fileStatus) throws IOException {
    super(convertToStoragePath(fileStatus.getPath()), fileStatus.getLen(), fileStatus.isDirectory(),
        fileStatus.getReplication(), fileStatus.getBlockSize(), fileStatus.getModificationTime());
    this.fileStatus = fileStatus;
    this.contentVersion = contentVersion(fileStatus);
  }

  /** The status this info was built from, with the connector's own fields; null on an instance that was deserialized. */
  FileStatus getFileStatus() {
    return fileStatus;
  }

  @Override
  public String getContentVersion() {
    return contentVersion;
  }

  /** The version id, ETag and generation a connector's status carries, as one string; null when it carries none. */
  private static String contentVersion(FileStatus status) throws IOException {
    String versionId = attribute(status, "getVersionId");
    String etag = attribute(status, "getETag", "getEtag");
    String generation = attribute(status, "getGeneration");
    if (versionId == null && etag == null && generation == null) {
      return null;
    }
    return "versionId=" + encode(versionId) + ",etag=" + encode(etag) + ",generation=" + encode(generation);
  }

  /** A value with its length, so no value reads as another field or as an absent one. */
  private static String encode(String value) {
    return value == null ? "-" : value.length() + ":" + value;
  }

  /** A status attribute of a connector, absent on others; read reflectively, as this module compiles against Hadoop 2. */
  private static String attribute(FileStatus status, String... aliases) throws IOException {
    for (String getter : aliases) {
      try {
        Object value = getter(status.getClass(), getter).invoke(status);
        if (value != null && !value.toString().isEmpty()) {
          return value.toString();
        }
      } catch (NoSuchMethodException absent) {
        // No readable version attribute: retain the connector’s mtime and length checks.
      } catch (InvocationTargetException e) {
        if (e.getCause() instanceof UnsupportedOperationException) {
          continue;
        }
        throw new IOException("Cannot inspect the content version of " + status.getPath(), e);
      } catch (IllegalAccessException e) {
        throw new IOException("Cannot inspect the content version of " + status.getPath(), e);
      }
    }
    return null;
  }

  /** ABFS can return a non-public status implementation; invoke its public interface instead of its concrete getter. */
  private static Method getter(Class<?> type, String name) throws NoSuchMethodException {
    Method method = type.getMethod(name);
    if (Modifier.isPublic(method.getDeclaringClass().getModifiers())) {
      return method;
    }
    for (Class<?> contract : type.getInterfaces()) {
      try {
        return getter(contract, name);
      } catch (NoSuchMethodException absent) {
        // Another public contract or superclass may expose this attribute.
      }
    }
    if (type.getSuperclass() != null) {
      return getter(type.getSuperclass(), name);
    }
    throw new NoSuchMethodException(name);
  }
}
