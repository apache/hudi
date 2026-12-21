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

package org.apache.hudi.io.storage.hadoop;

import org.apache.hudi.common.config.HoodieConfig;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.core.io.storage.HFileReaderFactory;
import org.apache.hudi.core.io.storage.HoodieAvroBootstrapFileReader;
import org.apache.hudi.core.io.storage.HoodieFileReader;
import org.apache.hudi.core.io.storage.HoodieFileReaderFactory;
import org.apache.hudi.core.io.storage.HoodieNativeAvroHFileReader;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.StoragePathInfo;

import java.io.IOException;

public class HoodieAvroFileReaderFactory extends HoodieFileReaderFactory {

  public HoodieAvroFileReaderFactory(HoodieStorage storage) {
    super(storage);
  }

  @Override
  protected HoodieFileReader newParquetFileReader(StoragePath path) {
    return new HoodieAvroParquetReader(storage, path);
  }

  @Override
  protected HoodieFileReader newParquetFileReader(StoragePathInfo pathInfo, Option<HoodieSchema> schemaOption) {
    return new HoodieAvroParquetReader(storage, pathInfo, schemaOption);
  }

  @Override
  protected HoodieFileReader newHFileFileReader(HoodieConfig hoodieConfig,
                                                StoragePath path,
                                                Option<HoodieSchema> schemaOption) throws IOException {
    HFileReaderFactory readerFactory = HFileReaderFactory.builder()
        .withStorage(storage).withProps(hoodieConfig.getProps())
        .withPath(path).build();
    return newNativeHFileReader(hoodieConfig, readerFactory, path, schemaOption);
  }

  protected HoodieFileReader newHFileFileReader(HoodieConfig hoodieConfig, StoragePathInfo pathInfo,
                                                Option<HoodieSchema> schemaOption) {
    HFileReaderFactory readerFactory = HFileReaderFactory.builder()
        .withStorage(storage).withProps(hoodieConfig.getProps())
        .withPath(pathInfo.getPath()).withFileSize(pathInfo.getLength()).build();
    return newNativeHFileReader(hoodieConfig, readerFactory, pathInfo.getPath(), schemaOption);
  }

  @Override
  protected HoodieFileReader newHFileFileReader(HoodieConfig hoodieConfig,
                                                StoragePath path,
                                                HoodieStorage storage,
                                                byte[] content,
                                                Option<HoodieSchema> schemaOption) throws IOException {
    HFileReaderFactory.Builder readerFactoryBuilder = HFileReaderFactory.builder()
        .withStorage(storage).withProps(hoodieConfig.getProps())
        .withContent(content);
    return newNativeHFileReader(hoodieConfig, readerFactoryBuilder.build(), path, schemaOption);
  }

  private HoodieNativeAvroHFileReader newNativeHFileReader(HoodieConfig hoodieConfig,
                                                           HFileReaderFactory readerFactory,
                                                           StoragePath path,
                                                           Option<HoodieSchema> schemaOption) {
    return HoodieNativeAvroHFileReader.builder()
        .readerFactory(readerFactory)
        .path(path)
        .schema(schemaOption)
        .useBloomFilter(hoodieConfig.getBoolean(HoodieMetadataConfig.BLOOM_FILTER_ENABLE))
        .build();
  }

  @Override
  protected HoodieFileReader newOrcFileReader(StoragePath path) {
    return new HoodieAvroOrcReader(storage, path);
  }

  @Override
  public HoodieFileReader newBootstrapFileReader(HoodieFileReader skeletonFileReader, HoodieFileReader dataFileReader, Option<String[]> partitionFields, Object[] partitionValues) {
    return new HoodieAvroBootstrapFileReader(skeletonFileReader, dataFileReader, partitionFields, partitionValues);
  }
}
