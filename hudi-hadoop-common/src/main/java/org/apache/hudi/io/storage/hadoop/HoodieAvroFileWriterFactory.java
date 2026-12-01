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

import org.apache.hudi.avro.HoodieAvroWriteSupport;
import org.apache.hudi.common.NativeTableFormat;
import org.apache.hudi.common.avro.AvroVariantSampleExtractor;
import org.apache.hudi.common.avro.VariantSchemaUtils;
import org.apache.hudi.common.avro.VariantShreddingRuntime;
import org.apache.hudi.common.avro.VariantShreddingSchemaInferrer;
import org.apache.hudi.common.bloom.BloomFilter;
import org.apache.hudi.common.config.HoodieConfig;
import org.apache.hudi.common.config.HoodieParquetConfig;
import org.apache.hudi.common.config.HoodieStorageConfig;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.engine.TaskContextSupplier;
import org.apache.hudi.common.fs.FSUtils;
import org.apache.hudi.common.model.MetaFieldsMode;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.ParquetUtils;
import org.apache.hudi.common.util.ReflectionUtils;
import org.apache.hudi.common.util.StringUtils;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.core.io.storage.HoodieAvroHFileReaderImplBase;
import org.apache.hudi.core.io.storage.HoodieFileWriter;
import org.apache.hudi.core.io.storage.HoodieFileWriterFactory;
import org.apache.hudi.core.io.storage.HoodieHFileConfig;
import org.apache.hudi.core.io.storage.HoodieOrcConfig;
import org.apache.hudi.core.io.storage.VariantShreddingInferenceFileWriter;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.io.compress.CompressionCodec;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StorageConfiguration;
import org.apache.hudi.storage.StoragePath;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.orc.CompressionKind;
import org.apache.parquet.avro.AvroWriteSupport;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.schema.MessageType;

import java.io.IOException;
import java.io.OutputStream;
import java.util.List;
import java.util.Properties;

import static org.apache.hudi.common.config.HoodieStorageConfig.HFILE_WRITER_TO_ALLOW_DUPLICATES;
import static org.apache.hudi.common.config.HoodieStorageConfig.PARQUET_VARIANT_SHREDDING_PROVIDER_CLASS;
import static org.apache.parquet.avro.HoodieAvroParquetSchemaConverter.getAvroSchemaConverter;

public class HoodieAvroFileWriterFactory extends HoodieFileWriterFactory {

  public HoodieAvroFileWriterFactory(HoodieStorage storage) {
    super(storage);
  }

  @Override
  protected HoodieFileWriter newParquetFileWriter(
      String instantTime, StoragePath path, HoodieConfig config, HoodieSchema schema,
      TaskContextSupplier taskContextSupplier) throws IOException {
    List<String> inferableColumns = VariantSchemaUtils.getInferableVariantColumns(config, schema);
    if (!inferableColumns.isEmpty() && isShreddingProviderAvailable(config)) {
      Option<VariantShreddingSchemaInferrer> inferrer = VariantShreddingRuntime.lookupInferrer();
      if (inferrer.isPresent()) {
        // The Avro write support derives its shredding from the schema argument, so the deferred
        // creation below splices the inferred typed_value into it; the config stays untouched.
        return new VariantShreddingInferenceFileWriter<>(
            inferableColumns,
            new AvroVariantSampleExtractor(inferableColumns),
            inferrer.get(),
            inferred -> createParquetFileWriter(instantTime, path, config,
                VariantSchemaUtils.applyInferredShredding(schema, inferred), taskContextSupplier),
            config.getLongOrDefault(HoodieStorageConfig.PARQUET_MAX_FILE_SIZE));
      }
    }
    return createParquetFileWriter(instantTime, path, config, schema, taskContextSupplier);
  }

  /**
   * Whether a {@link org.apache.hudi.common.avro.VariantShreddingProvider} will be available to the
   * write support; the Avro path cannot shred without one, so inference must decline up front
   * instead of failing at writer materialization (e.g. when the provider class is explicitly
   * configured empty, which also disables auto-detection).
   */
  private static boolean isShreddingProviderAvailable(HoodieConfig config) {
    if (config.contains(PARQUET_VARIANT_SHREDDING_PROVIDER_CLASS.key())) {
      return !StringUtils.isNullOrEmpty(config.getString(PARQUET_VARIANT_SHREDDING_PROVIDER_CLASS));
    }
    return VariantShreddingRuntime.getProviderClass().isPresent();
  }

  private HoodieFileWriter createParquetFileWriter(
      String instantTime, StoragePath path, HoodieConfig config, HoodieSchema schema,
      TaskContextSupplier taskContextSupplier) throws IOException {
    MetaFieldsMode metaFieldsMode = MetaFieldsMode.resolve(config);

    // The list layout default goes before the config injectors, so that a layout the user-defined injector sets in the
    // storage configuration wins
    Pair<StorageConfiguration, HoodieConfig> injectedConfigs =
        ParquetUtils.injectParquetWriterConfigs(path, withListLayout(storage.getConf(), config), config);
    StorageConfiguration storageConfiguration = injectedConfigs.getLeft();
    HoodieConfig hoodieConfig = injectedConfigs.getRight();

    HoodieAvroWriteSupport writeSupport = getHoodieAvroWriteSupport(schema, hoodieConfig, storageConfiguration,
        enableBloomFilter(metaFieldsMode, hoodieConfig, path));

    String compressionCodecName = hoodieConfig.getString(HoodieStorageConfig.PARQUET_COMPRESSION_CODEC_NAME);
    // Support PARQUET_COMPRESSION_CODEC_NAME is ""
    if (compressionCodecName.isEmpty()) {
      compressionCodecName = null;
    }
    HoodieParquetConfig<HoodieAvroWriteSupport> parquetConfig = new HoodieParquetConfig<>(writeSupport,
        CompressionCodecName.fromConf(compressionCodecName),
        hoodieConfig.getIntOrDefault(HoodieStorageConfig.PARQUET_BLOCK_SIZE),
        hoodieConfig.getIntOrDefault(HoodieStorageConfig.PARQUET_PAGE_SIZE),
        hoodieConfig.getLongOrDefault(HoodieStorageConfig.PARQUET_MAX_FILE_SIZE),
        storageConfiguration, hoodieConfig.getDoubleOrDefault(HoodieStorageConfig.PARQUET_COMPRESSION_RATIO_FRACTION),
        hoodieConfig.getBooleanOrDefault(HoodieStorageConfig.PARQUET_DICTIONARY_ENABLED));
    return new HoodieAvroParquetWriter(path, parquetConfig, instantTime, taskContextSupplier, metaFieldsMode);
  }

  protected HoodieFileWriter newParquetFileWriter(
      OutputStream outputStream, HoodieConfig config, HoodieSchema schema) throws IOException {
    String configInjectorClass = config.getStringOrDefault(HoodieStorageConfig.HOODIE_PARQUET_CONFIG_INJECTOR_CLASS, StringUtils.EMPTY_STRING);
    if (!StringUtils.isNullOrEmpty(configInjectorClass)) {
      throw new HoodieException("hoodie.parquet.write.config.injector.class is not supported with streaming writes with parquet");
    }
    StorageConfiguration storageConfiguration = withListLayout(storage.getConf(), config);
    HoodieAvroWriteSupport writeSupport = getHoodieAvroWriteSupport(schema, config, storageConfiguration, false);
    HoodieParquetConfig<HoodieAvroWriteSupport> parquetConfig = new HoodieParquetConfig<>(writeSupport,
        CompressionCodecName.fromConf(config.getString(HoodieStorageConfig.PARQUET_COMPRESSION_CODEC_NAME)),
        config.getInt(HoodieStorageConfig.PARQUET_BLOCK_SIZE),
        config.getInt(HoodieStorageConfig.PARQUET_PAGE_SIZE),
        config.getLong(HoodieStorageConfig.PARQUET_MAX_FILE_SIZE), // todo: 1024*1024*1024
        storageConfiguration, config.getDouble(HoodieStorageConfig.PARQUET_COMPRESSION_RATIO_FRACTION),
        config.getBoolean(HoodieStorageConfig.PARQUET_DICTIONARY_ENABLED));
    return new HoodieParquetStreamWriter(new FSDataOutputStream(outputStream, null), parquetConfig);
  }

  protected HoodieFileWriter newHFileFileWriter(
      String instantTime, StoragePath path, HoodieConfig config, HoodieSchema schema,
      TaskContextSupplier taskContextSupplier) throws IOException {
    BloomFilter filter = config.getBooleanOrDefault(HoodieStorageConfig.HFILE_WITH_BLOOM_FILTER_ENABLED)
        ? createBloomFilter(config) : null;
    HoodieHFileConfig hfileConfig = new HoodieHFileConfig(
        storage.getConf(),
        CompressionCodec.findCodecByName(
            config.getString(HoodieStorageConfig.HFILE_COMPRESSION_ALGORITHM_NAME)),
        config.getInt(HoodieStorageConfig.HFILE_BLOCK_SIZE),
        config.getLong(HoodieStorageConfig.HFILE_MAX_FILE_SIZE),
        HoodieAvroHFileReaderImplBase.KEY_FIELD_NAME,
        filter,
        config.getBoolean(HFILE_WRITER_TO_ALLOW_DUPLICATES));
    return new HoodieAvroHFileWriter(instantTime, path, hfileConfig, schema, taskContextSupplier, config.getBoolean(HoodieTableConfig.POPULATE_META_FIELDS));
  }

  protected HoodieFileWriter newOrcFileWriter(
      String instantTime, StoragePath path, HoodieConfig config, HoodieSchema schema,
      TaskContextSupplier taskContextSupplier) throws IOException {
    // bloom indexes only consume base files; native ORC log readers do not use this filter.
    BloomFilter filter = FSUtils.isNativeLogFile(path.getName()) ? null : createBloomFilter(config);
    HoodieOrcConfig orcConfig = new HoodieOrcConfig(storage.getConf(),
        CompressionKind.valueOf(config.getString(HoodieStorageConfig.ORC_COMPRESSION_CODEC_NAME)),
        config.getInt(HoodieStorageConfig.ORC_STRIPE_SIZE),
        config.getInt(HoodieStorageConfig.ORC_BLOCK_SIZE),
        config.getLong(HoodieStorageConfig.ORC_FILE_MAX_SIZE), filter);
    return new HoodieAvroOrcWriter(instantTime, path, orcConfig, schema, taskContextSupplier);
  }

  /**
   * Defaults the Parquet list layout of a table whose format is not native to the standard three-level layout,
   * which the Spark row writer also writes by default and which can hold a null array element, unlike the legacy
   * two-level layout parquet-avro defaults to. As in the Spark row writer, an explicit
   * {@link HoodieStorageConfig#PARQUET_WRITE_LEGACY_FORMAT_ENABLED} wins, then the layout the storage configuration
   * sets, then the one the write config asks for; native tables keep the parquet-avro default.
   */
  private static StorageConfiguration withListLayout(StorageConfiguration storageConf, HoodieConfig config) {
    if (NativeTableFormat.TABLE_FORMAT.equalsIgnoreCase(config.getStringOrDefault(HoodieTableConfig.TABLE_FORMAT))
        || (!config.contains(HoodieStorageConfig.PARQUET_WRITE_LEGACY_FORMAT_ENABLED)
            && storageConf.getString(AvroWriteSupport.WRITE_OLD_LIST_STRUCTURE).isPresent())) {
      return storageConf;
    }
    StorageConfiguration listLayoutStorageConf = storageConf.newInstance();
    listLayoutStorageConf.set(AvroWriteSupport.WRITE_OLD_LIST_STRUCTURE,
        String.valueOf(ParquetUtils.isLegacyListFormatConfigured(config)));
    return listLayoutStorageConf;
  }

  private HoodieAvroWriteSupport getHoodieAvroWriteSupport(HoodieSchema schema,
                                                           HoodieConfig config,
                                                           StorageConfiguration storageConf,
                                                           boolean enableBloomFilter) {
    Option<BloomFilter> filter = enableBloomFilter ? Option.of(createBloomFilter(config)) : Option.empty();
    HoodieSchema effectiveSchema = HoodieAvroWriteSupport.generateEffectiveSchema(schema, config);
    // Work on a copy so we never mutate the shared config's internal Properties.
    Properties props = TypedProperties.copy(config.getProps());
    // Auto-detect variant shredding provider from classpath if not explicitly configured
    if (!props.containsKey(PARQUET_VARIANT_SHREDDING_PROVIDER_CLASS.key())) {
      VariantShreddingRuntime.getProviderClass().ifPresent(detected ->
          props.setProperty(PARQUET_VARIANT_SHREDDING_PROVIDER_CLASS.key(), detected));
    }
    return (HoodieAvroWriteSupport) ReflectionUtils.loadClass(
        config.getStringOrDefault(HoodieStorageConfig.HOODIE_AVRO_WRITE_SUPPORT_CLASS),
        new Class<?>[] {MessageType.class, HoodieSchema.class, Option.class, Properties.class},
        // Build the Parquet schema from the effective (possibly shredded) schema so the message type
        // matches the records actually written - a shredded variant has a nullable value and a
        // typed_value column; converting the original schema would mark value REQUIRED and drop
        // typed_value, failing the write with "Null-value for required field: value".
        getAvroSchemaConverter((Configuration) storageConf.unwrapAs(Configuration.class)).convert(effectiveSchema), schema, filter, props);
  }
}
