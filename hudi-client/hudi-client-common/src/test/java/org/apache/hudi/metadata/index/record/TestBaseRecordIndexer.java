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

package org.apache.hudi.metadata.index.record;

import org.apache.hudi.common.data.HoodieData;
import org.apache.hudi.common.engine.HoodieEngineContext;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.TableSchemaResolver;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.metadata.HoodieRecordIndexEntrySizeEstimator;
import org.apache.hudi.metadata.HoodieTableMetadataUtil;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;

import java.util.Collections;

import static org.apache.hudi.metadata.HoodieTableMetadataUtil.RECORD_INDEX_AVERAGE_RECORD_SIZE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyFloat;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.when;

class TestBaseRecordIndexer {

  private static final String SIMPLE_SCHEMA_JSON =
      "{\"type\":\"record\",\"name\":\"Test\",\"namespace\":\"test\","
          + "\"fields\":[{\"name\":\"id\",\"type\":\"string\"}]}";

  @Test
  void resolveDataSchemaForRLIBootstrap_usesConfigSchemaWhenPresent() throws Exception {
    HoodieTableMetaClient metaClient = mock(HoodieTableMetaClient.class);
    HoodieWriteConfig writeConfig = mock(HoodieWriteConfig.class);
    when(writeConfig.getWriteSchema()).thenReturn(SIMPLE_SCHEMA_JSON);
    when(writeConfig.allowOperationMetadataField()).thenReturn(false);

    HoodieSchema result = BaseRecordIndexer.resolveDataSchemaForRLIBootstrap(metaClient, writeConfig);

    assertNotNull(result);
    assertTrue(result.getFields().stream().anyMatch(f -> f.name().startsWith("_hoodie_")));
  }

  @Test
  void resolveDataSchemaForRLIBootstrap_fallsBackToTableSchemaResolverWhenNull() throws Exception {
    HoodieTableMetaClient metaClient = mock(HoodieTableMetaClient.class);
    HoodieWriteConfig writeConfig = mock(HoodieWriteConfig.class);
    when(writeConfig.getWriteSchema()).thenReturn(null);
    when(writeConfig.allowOperationMetadataField()).thenReturn(false);

    HoodieSchema tableSchema = HoodieSchema.parse(SIMPLE_SCHEMA_JSON);
    try (MockedConstruction<TableSchemaResolver> mockedResolver =
        mockConstruction(TableSchemaResolver.class,
            (resolver, ctx) -> when(resolver.getTableSchema(false)).thenReturn(tableSchema))) {

      HoodieSchema result = BaseRecordIndexer.resolveDataSchemaForRLIBootstrap(metaClient, writeConfig);

      assertNotNull(result);
      assertTrue(result.getFields().stream().anyMatch(f -> f.name().startsWith("_hoodie_")));
      assertEquals(1, mockedResolver.constructed().size());
    }
  }

  @ParameterizedTest
  @CsvSource({"0,true", "1,false"})
  void entrySizeFallsBackToTheFixedSizeWhenTheEstimateFailsOrDoesNotApply(int fileIdEncoding, boolean estimated) {
    HoodieTableMetaClient metaClient = mock(HoodieTableMetaClient.class, RETURNS_DEEP_STUBS);
    when(metaClient.getTableConfig().hasRecordKey()).thenReturn(true);
    HoodieWriteConfig writeConfig = mock(HoodieWriteConfig.class);
    when(writeConfig.isRecordLevelIndexEnabled()).thenReturn(false);
    when(writeConfig.getGlobalRecordLevelIndexMinFileGroupCount()).thenReturn(1);
    when(writeConfig.getGlobalRecordLevelIndexMaxFileGroupCount()).thenReturn(100);
    when(writeConfig.getIndexEntrySizeBytes()).thenReturn(Option.empty());
    when(writeConfig.getWritesFileIdEncoding()).thenReturn(fileIdEncoding);

    try (MockedStatic<HoodieRecordIndexEntrySizeEstimator> mockedEstimator = mockStatic(HoodieRecordIndexEntrySizeEstimator.class);
         MockedStatic<HoodieTableMetadataUtil> mockedUtil = mockStatic(HoodieTableMetadataUtil.class, CALLS_REAL_METHODS)) {
      mockedEstimator.when(() -> HoodieRecordIndexEntrySizeEstimator.estimateEntrySize(any(), any(), any()))
          .thenThrow(new IllegalStateException("not a Parquet file"));
      mockedUtil.when(() -> HoodieTableMetadataUtil.estimateFileGroupCount(any(), any(), eq(RECORD_INDEX_AVERAGE_RECORD_SIZE), eq(1), eq(100),
          anyFloat(), anyLong())).thenReturn(5);

      int fileGroupCount = new RecordIndexer(mock(HoodieEngineContext.class), writeConfig, metaClient)
          .estimateFileGroupCount(mock(HoodieData.class), Collections.emptyList());
      // a failed estimate, or file ids stored as strings, fall back to the fixed entry size
      assertEquals(5, fileGroupCount);
      mockedEstimator.verify(() -> HoodieRecordIndexEntrySizeEstimator.estimateEntrySize(any(), any(), any()), times(estimated ? 1 : 0));
    }
  }

  @Test
  void configuredEntrySizeTakesThePlaceOfTheEstimate() {
    HoodieWriteConfig writeConfig = mock(HoodieWriteConfig.class);
    when(writeConfig.isRecordLevelIndexEnabled()).thenReturn(false);
    when(writeConfig.getGlobalRecordLevelIndexMinFileGroupCount()).thenReturn(1);
    when(writeConfig.getGlobalRecordLevelIndexMaxFileGroupCount()).thenReturn(100);
    when(writeConfig.getIndexEntrySizeBytes()).thenReturn(Option.of(120));

    try (MockedStatic<HoodieRecordIndexEntrySizeEstimator> mockedEstimator = mockStatic(HoodieRecordIndexEntrySizeEstimator.class);
         MockedStatic<HoodieTableMetadataUtil> mockedUtil = mockStatic(HoodieTableMetadataUtil.class, CALLS_REAL_METHODS)) {
      mockedUtil.when(() -> HoodieTableMetadataUtil.estimateFileGroupCount(any(), any(), eq(120), eq(1), eq(100), anyFloat(), anyLong()))
          .thenReturn(9);

      int fileGroupCount = new RecordIndexer(mock(HoodieEngineContext.class), writeConfig, mock(HoodieTableMetaClient.class))
          .estimateFileGroupCount(mock(HoodieData.class), Collections.emptyList());
      assertEquals(9, fileGroupCount);
      mockedEstimator.verifyNoInteractions();
    }
  }

  @Test
  void fixedFileGroupCountNeedsNoEntrySize() {
    HoodieWriteConfig writeConfig = mock(HoodieWriteConfig.class);
    when(writeConfig.isRecordLevelIndexEnabled()).thenReturn(false);
    when(writeConfig.getGlobalRecordLevelIndexMinFileGroupCount()).thenReturn(7);
    when(writeConfig.getGlobalRecordLevelIndexMaxFileGroupCount()).thenReturn(7);
    when(writeConfig.getIndexEntrySizeBytes()).thenThrow(new IllegalArgumentException("invalid entry size"));

    try (MockedStatic<HoodieRecordIndexEntrySizeEstimator> mockedEstimator = mockStatic(HoodieRecordIndexEntrySizeEstimator.class)) {
      assertEquals(7, new RecordIndexer(mock(HoodieEngineContext.class), writeConfig, mock(HoodieTableMetaClient.class))
          .estimateFileGroupCount(mock(HoodieData.class), Collections.emptyList()));
      mockedEstimator.verifyNoInteractions();
    }
  }
}
