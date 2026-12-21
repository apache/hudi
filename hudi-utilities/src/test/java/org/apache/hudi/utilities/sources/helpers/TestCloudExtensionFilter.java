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

package org.apache.hudi.utilities.sources.helpers;

import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.utilities.config.CloudSourceConfig;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.junit.jupiter.api.Assertions.assertEquals;

class TestCloudExtensionFilter {
  @ParameterizedTest
  @CsvSource({"json,s3.object.size > 0 and s3.object.key like '%json'", "' pdf, , docx ',s3.object.size > 0 and (s3.object.key like '%pdf' or s3.object.key like '%docx')",
      "' , , ',s3.object.size > 0 and s3.object.key like '%json'", "' ',s3.object.size > 0 and s3.object.key like '%json'"})
  void selectsConfiguredExtensionsOrFallsBack(String extensions, String expected) {
    TypedProperties props = new TypedProperties();
    props.setProperty(CloudSourceConfig.CLOUD_DATAFILE_EXTENSION.key(), extensions);
    props.setProperty(CloudSourceConfig.DATAFILE_FORMAT.key(), "json");
    assertEquals(expected, CloudObjectsSelectorCommon.generateFilter(CloudObjectsSelectorCommon.Type.S3, props));
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {"csv,gz|size > 0 and name like '%csv,gz'", "' json '|size > 0 and name like '%json'", "' '|size > 0"})
  void usesFileFormatAsOneTrimmedExtension(String fileFormat, String expected) {
    TypedProperties props = new TypedProperties();
    props.setProperty(CloudSourceConfig.DATAFILE_FORMAT.key(), fileFormat);
    assertEquals(expected, CloudObjectsSelectorCommon.generateFilter(CloudObjectsSelectorCommon.Type.GCS, props));
  }

  @Test
  void appliesExtensionAlternativesToGcs() {
    TypedProperties props = new TypedProperties();
    props.setProperty(CloudSourceConfig.CLOUD_DATAFILE_EXTENSION.key(), "pdf,docx");
    assertEquals("size > 0 and (name like '%pdf' or name like '%docx')",
        CloudObjectsSelectorCommon.generateFilter(CloudObjectsSelectorCommon.Type.GCS, props));
  }

  @Test
  void missingExtensionUsesFileFormat() {
    TypedProperties props = new TypedProperties();
    props.setProperty(CloudSourceConfig.DATAFILE_FORMAT.key(), "json");
    assertEquals("size > 0 and name like '%json'",
        CloudObjectsSelectorCommon.generateFilter(CloudObjectsSelectorCommon.Type.GCS, props));
  }
}
