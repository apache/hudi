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

package org.apache.hudi.core.io.storage;

import org.apache.hudi.common.config.HoodieConfig;
import org.apache.hudi.common.fs.FSUtils;
import org.apache.hudi.common.model.HoodieFileFormat;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.StoragePathInfo;

import java.io.IOException;

import static org.apache.hudi.common.model.HoodieFileFormat.HFILE;
import static org.apache.hudi.common.model.HoodieFileFormat.LANCE;
import static org.apache.hudi.common.model.HoodieFileFormat.ORC;
import static org.apache.hudi.common.model.HoodieFileFormat.PARQUET;
import static org.apache.hudi.common.model.HoodieFileFormat.VORTEX;

/**
 * Factory methods to create Hudi file reader.
 */
public class HoodieFileReaderFactory {

  protected final HoodieStorage storage;
  public HoodieFileReaderFactory(HoodieStorage storage) {
    this.storage = storage;
  }

  public HoodieFileReader getFileReader(HoodieConfig hoodieConfig, StoragePath path) throws IOException {
    final String extension = FSUtils.getFileExtension(path.toString());
    if (PARQUET.getFileExtension().equals(extension)) {
      return getFileReader(hoodieConfig, path, PARQUET, Option.empty());
    }
    if (HFILE.getFileExtension().equals(extension)) {
      return getFileReader(hoodieConfig, path, HFILE, Option.empty());
    }
    if (ORC.getFileExtension().equals(extension)) {
      return getFileReader(hoodieConfig, path, ORC, Option.empty());
    }
    if (LANCE.getFileExtension().equals(extension)) {
      return getFileReader(hoodieConfig, path, LANCE, Option.empty());
    }
    if (VORTEX.getFileExtension().equals(extension)) {
      return getFileReader(hoodieConfig, path, VORTEX, Option.empty());
    }
    throw new UnsupportedOperationException(extension + " format not supported yet.");
  }

  /**
   * Returns a reader of the file at the given path whose length is known, so that formats that need the length to
   * locate the footer do not look it up.
   */
  public HoodieFileReader getFileReader(HoodieConfig hoodieConfig, StoragePathInfo pathInfo) throws IOException {
    if (PARQUET.getFileExtension().equals(FSUtils.getFileExtension(pathInfo.getPath().toString()))) {
      return newParquetFileReader(pathInfo);
    }
    return getFileReader(hoodieConfig, pathInfo.getPath());
  }

  public HoodieFileReader getFileReader(HoodieConfig hoodieConfig, StoragePath path, HoodieFileFormat format)
      throws IOException {
    return getFileReader(hoodieConfig, path, format, Option.empty());
  }

  public HoodieFileReader getFileReader(HoodieConfig hoodieConfig, StoragePath path, HoodieFileFormat format,
                                        Option<HoodieSchema> schemaOption) throws IOException {
    switch (format) {
      case PARQUET:
        return newParquetFileReader(path);
      case HFILE:
        return newHFileFileReader(hoodieConfig, path, schemaOption);
      case ORC:
        return newOrcFileReader(path);
      case LANCE:
        return newLanceFileReader(hoodieConfig, path);
      case VORTEX:
        return newVortexFileReader(hoodieConfig, path);
      default:
        throw new UnsupportedOperationException(format + " format not supported yet.");
    }
  }

  public HoodieFileReader getFileReader(HoodieConfig hoodieConfig, StoragePathInfo pathInfo, HoodieFileFormat format,
                                        Option<HoodieSchema> schemaOption) throws IOException {
    switch (format) {
      case PARQUET:
        return newParquetFileReader(pathInfo);
      case HFILE:
        return newHFileFileReader(hoodieConfig, pathInfo, schemaOption);
      case ORC:
        return newOrcFileReader(pathInfo.getPath());
      case LANCE:
        return newLanceFileReader(hoodieConfig, pathInfo.getPath());
      case VORTEX:
        return newVortexFileReader(hoodieConfig, pathInfo.getPath());
      default:
        throw new UnsupportedOperationException(format + " format not supported yet.");
    }
  }

  public HoodieFileReader getContentReader(HoodieConfig hoodieConfig, StoragePath path, HoodieFileFormat format,
                                           HoodieStorage storage, byte[] content,
                                           Option<HoodieSchema> schemaOption) throws IOException {
    switch (format) {
      case HFILE:
        return newHFileFileReader(hoodieConfig, path, storage, content, schemaOption);
      default:
        throw new UnsupportedOperationException(format + " format not supported yet.");
    }
  }

  protected HoodieFileReader newParquetFileReader(StoragePath path) {
    throw new UnsupportedOperationException();
  }

  protected HoodieFileReader newParquetFileReader(StoragePathInfo pathInfo) {
    return newParquetFileReader(pathInfo.getPath());
  }

  protected HoodieFileReader newHFileFileReader(HoodieConfig hoodieConfig, StoragePath path,
                                                Option<HoodieSchema> schemaOption) throws IOException {
    throw new UnsupportedOperationException();
  }

  protected HoodieFileReader newHFileFileReader(HoodieConfig hoodieConfig, StoragePathInfo pathInfo,
                                                Option<HoodieSchema> schemaOption) throws IOException {
    throw new UnsupportedOperationException();
  }

  protected HoodieFileReader newHFileFileReader(HoodieConfig hoodieConfig, StoragePath path,
                                                HoodieStorage storage, byte[] content, Option<HoodieSchema> schemaOption)
      throws IOException {
    throw new UnsupportedOperationException();
  }

  protected HoodieFileReader newOrcFileReader(StoragePath path) {
    throw new UnsupportedOperationException();
  }

  protected HoodieFileReader newLanceFileReader(HoodieConfig hoodieConfig, StoragePath path) {
    throw new UnsupportedOperationException(HoodieFileFormat.LANCE_UNSUPPORTED_ERROR_MSG);
  }

  protected HoodieFileReader newVortexFileReader(HoodieConfig hoodieConfig, StoragePath path) {
    throw new UnsupportedOperationException(HoodieFileFormat.VORTEX_SPARK_ONLY_ERROR_MSG);
  }

  public HoodieFileReader newBootstrapFileReader(HoodieFileReader skeletonFileReader,
                                                 HoodieFileReader dataFileReader,
                                                 Option<String[]> partitionFields,
                                                 Object[] partitionValues) {
    throw new UnsupportedOperationException();
  }

}
