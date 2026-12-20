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

package org.apache.hudi.table.format;

import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.model.HoodieBaseFile;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.read.HoodieFileGroupReader;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.util.FlinkWriteClients;
import org.apache.hudi.util.HoodieSchemaConverter;
import org.apache.hudi.util.StreamerUtil;
import org.apache.hudi.utils.TestConfigurations;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.data.RowData;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Collections;

import static org.apache.hudi.common.util.TestConfigUtils.TEST_BOOLEAN_CONFIG_PROPERTY;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Tests {@link FormatUtils}
 */
public class TestFormatUtils {
  @Test
  @SuppressWarnings("deprecation")
  void testLegacyFactoryReturnsGeneralReaderForLsmTable(@TempDir Path tablePath) throws Exception {
    Configuration conf = TestConfigurations.getDefaultConf(tablePath.toString());
    conf.set(FlinkOptions.TABLE_TYPE, FlinkOptions.TABLE_TYPE_MERGE_ON_READ);
    conf.setString(HoodieTableConfig.TABLE_STORAGE_LAYOUT.key(), HoodieTableConfig.TableStorageLayout.LSM_TREE.configValue());
    HoodieTableMetaClient metaClient = StreamerUtil.initTableIfNotExists(conf);
    HoodieSchema schema = HoodieSchemaConverter.convertToSchema(TestConfigurations.ROW_TYPE);
    FileSlice slice = new FileSlice("", "001", "file1");
    slice.setBaseFile(new HoodieBaseFile(tablePath.resolve("file1_1-0-1_001.parquet").toString()));
    try (HoodieFileGroupReader<RowData> reader = FormatUtils.createFileGroupReader(metaClient, FlinkWriteClients.getHoodieClientConfig(conf),
        InternalSchemaManager.DISABLED, slice, schema, schema, "001", FlinkOptions.REALTIME_PAYLOAD_COMBINE, false, Collections.emptyList(), Option.empty())) {
      assertEquals(HoodieFileGroupReader.class, reader.getClass());
    }
  }

  @Test
  public void testGetRawValueWithAltKeys() {
    Configuration flinkConf = new Configuration();
    assertEquals(Option.empty(),
        FormatUtils.getRawValueWithAltKeys(flinkConf, TEST_BOOLEAN_CONFIG_PROPERTY));

    boolean setValue = !Boolean.parseBoolean(TEST_BOOLEAN_CONFIG_PROPERTY.defaultValue());
    flinkConf.setString(TEST_BOOLEAN_CONFIG_PROPERTY.key(), setValue + "");
    assertEquals(Option.of(String.valueOf(setValue)),
        FormatUtils.getRawValueWithAltKeys(flinkConf, TEST_BOOLEAN_CONFIG_PROPERTY));

    flinkConf = new Configuration();
    flinkConf.setString(TEST_BOOLEAN_CONFIG_PROPERTY.getAlternatives().get(0), setValue + "");
    assertEquals(Option.of(String.valueOf(setValue)),
        FormatUtils.getRawValueWithAltKeys(flinkConf, TEST_BOOLEAN_CONFIG_PROPERTY));
  }

  @Test
  public void testGetBooleanWithAltKeys() {
    Configuration flinkConf = new Configuration();
    assertEquals(Boolean.parseBoolean(TEST_BOOLEAN_CONFIG_PROPERTY.defaultValue()),
        FormatUtils.getBooleanWithAltKeys(flinkConf, TEST_BOOLEAN_CONFIG_PROPERTY));

    boolean setValue = !Boolean.parseBoolean(TEST_BOOLEAN_CONFIG_PROPERTY.defaultValue());
    flinkConf.setString(TEST_BOOLEAN_CONFIG_PROPERTY.key(), setValue + "");
    assertEquals(setValue,
        FormatUtils.getBooleanWithAltKeys(flinkConf, TEST_BOOLEAN_CONFIG_PROPERTY));

    flinkConf = new Configuration();
    flinkConf.setString(TEST_BOOLEAN_CONFIG_PROPERTY.getAlternatives().get(0), setValue + "");
    assertEquals(setValue,
        FormatUtils.getBooleanWithAltKeys(flinkConf, TEST_BOOLEAN_CONFIG_PROPERTY));
  }
}
