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

package org.apache.hudi.utilities.streamer;

import org.apache.hudi.client.common.HoodieSparkEngineContext;
import org.apache.hudi.common.config.RecordMergeMode;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.testutils.HoodieTestDataGenerator;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.keygen.SimpleKeyGenerator;
import org.apache.hudi.utilities.schema.FilebasedSchemaProvider;
import org.apache.hudi.utilities.schema.SchemaProvider;
import org.apache.hudi.utilities.sources.ParquetDFSSource;
import org.apache.hudi.utilities.testutils.UtilitiesTestBase;

import org.apache.hadoop.fs.Path;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

/**
 * Checks that a sync refreshes the user's schema provider, so the next sync of a continuous streamer sees a rewritten
 * schema file.
 */
class TestStreamSyncSchemaRefresh extends UtilitiesTestBase {

  @BeforeAll
  static void initClass() throws Exception {
    UtilitiesTestBase.initTestServices();
  }

  @AfterAll
  static void cleanupClass() {
    UtilitiesTestBase.cleanUpUtilitiesTestServices();
  }

  @Test
  void testSyncRefreshesSchemaFileForNextSync() throws Exception {
    String schemaFile = basePath + "/schema_refresh_source.avsc";
    String sourceRoot = basePath + "/schema_refresh_src";
    Helpers.copyToDFS("streamer-config/source.avsc", storage, schemaFile);
    HoodieTestDataGenerator dataGenerator = new HoodieTestDataGenerator();
    Helpers.saveParquetToDFS(Helpers.toGenericRecords(dataGenerator.generateInserts("000", 10)), new Path(sourceRoot + "/1.parquet"));

    HoodieStreamer.Config cfg = new HoodieStreamer.Config();
    cfg.targetBasePath = basePath + "/schema_refresh_table";
    cfg.targetTableName = "schema_refresh_table";
    cfg.tableType = HoodieTableType.COPY_ON_WRITE.name();
    cfg.sourceClassName = ParquetDFSSource.class.getName();
    cfg.sourceOrderingFields = "timestamp";
    cfg.recordMergeMode = RecordMergeMode.EVENT_TIME_ORDERING;
    TypedProperties userProps = new TypedProperties();
    userProps.setProperty("hoodie.datasource.write.recordkey.field", "_row_key");
    userProps.setProperty("hoodie.datasource.write.partitionpath.field", "partition_path");
    userProps.setProperty("hoodie.datasource.write.keygenerator.class", SimpleKeyGenerator.class.getName());
    userProps.setProperty("hoodie.streamer.source.dfs.root", sourceRoot);
    userProps.setProperty("hoodie.streamer.schemaprovider.source.schema.file", schemaFile);
    userProps.setProperty("hoodie.embed.timeline.server", "false");
    TypedProperties props = HoodieStreamer.combineProperties(cfg, Option.of(userProps), jsc.hadoopConfiguration());
    SchemaProvider schemaProvider = new FilebasedSchemaProvider(props, jsc);
    HoodieSchema originalSchema = schemaProvider.getSourceHoodieSchema();

    try (StreamSync streamSync = new StreamSync(cfg, sparkSession, props, new HoodieSparkEngineContext(jsc), fs,
        jsc.hadoopConfiguration(), client -> true, new DefaultStreamContext(schemaProvider, Option.empty()))) {
      // the schema file is rewritten while the streamer runs
      Helpers.copyToDFS("streamer-config/source_evolved.avsc", storage, schemaFile);
      HoodieSchema rewrittenSchema = new FilebasedSchemaProvider(props, jsc).getSourceHoodieSchema();
      assertNotEquals(originalSchema, rewrittenSchema);

      streamSync.syncOnce();

      assertEquals(rewrittenSchema, schemaProvider.getSourceHoodieSchema(), "the next sync must read the rewritten schema file");
    }
  }
}
