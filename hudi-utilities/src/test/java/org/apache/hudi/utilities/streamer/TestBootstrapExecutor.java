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

import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.exception.HoodieNotSupportedException;
import org.apache.hudi.keygen.constant.KeyGeneratorOptions;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.spark.api.java.JavaSparkContext;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Tests the table initialization of {@link BootstrapExecutor}, which runs no Spark job.
 */
class TestBootstrapExecutor {

  @Test
  void testOverwriteRefusesSeveralOrderingFieldsBeforeDelete(@TempDir Path tempDir) throws IOException {
    Path oldFile = Files.createFile(Files.createDirectory(tempDir.resolve("table")).resolve("old"));
    HoodieStreamer.Config cfg = new HoodieStreamer.Config();
    cfg.targetBasePath = oldFile.getParent().toString();
    cfg.targetTableName = "bootstrap_overwrite_test";
    cfg.tableType = HoodieTableType.COPY_ON_WRITE.name();
    cfg.bootstrapOverwrite = true;

    TypedProperties props = new TypedProperties();
    props.setProperty(HoodieTableConfig.BOOTSTRAP_BASE_PATH.key(), tempDir.resolve("source").toString());
    props.setProperty(KeyGeneratorOptions.RECORDKEY_FIELD_NAME.key(), "id");
    props.setProperty(HoodieTableConfig.ORDERING_FIELDS.key(), "ts,seq");
    props.setProperty(HoodieWriteConfig.WRITE_TABLE_VERSION.key(), "8");
    Configuration conf = new Configuration();
    JavaSparkContext jssc = mock(JavaSparkContext.class);
    when(jssc.hadoopConfiguration()).thenReturn(conf);
    BootstrapExecutor executor =
        new BootstrapExecutor(cfg, jssc, FileSystem.getLocal(conf), conf, props);

    assertThrows(HoodieNotSupportedException.class, executor::execute);
    assertTrue(Files.exists(oldFile), "the existing files are deleted");
  }
}
