/*
 *
 *  * Licensed to the Apache Software Foundation (ASF) under one
 *  * or more contributor license agreements.  See the NOTICE file
 *  * distributed with this work for additional information
 *  * regarding copyright ownership.  The ASF licenses this file
 *  * to you under the Apache License, Version 2.0 (the
 *  * "License"); you may not use this file except in compliance
 *  * with the License.  You may obtain a copy of the License at
 *  *
 *  *      http://www.apache.org/licenses/LICENSE-2.0
 *  *
 *  * Unless required by applicable law or agreed to in writing, software
 *  * distributed under the License is distributed on an "AS IS" BASIS,
 *  * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  * See the License for the specific language governing permissions and
 *  * limitations under the License.
 *
 */

package org.apache.hudi.utils;

import org.apache.hudi.common.model.HoodieFileFormat;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableVersion;
import org.apache.hudi.common.table.log.block.HoodieLogBlock;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.exception.HoodieNotSupportedException;
import org.apache.hudi.util.CommonClientUtils;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.stream.Stream;

import static org.apache.hudi.util.CommonClientUtils.areTableVersionsCompatible;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class TestCommonClientUtils {

  @Test
  void testDisallowPartialUpdatesPreVersion8() {
    // given:
    HoodieWriteConfig wConfig = mock(HoodieWriteConfig.class);
    HoodieTableConfig tConfig = mock(HoodieTableConfig.class);
    when(wConfig.getWriteVersion()).thenReturn(HoodieTableVersion.SIX);
    when(tConfig.getTableVersion()).thenReturn(HoodieTableVersion.SIX);
    when(wConfig.shouldWritePartialUpdates()).thenReturn(true);

    // when-then:
    assertThrows(HoodieNotSupportedException.class, () -> CommonClientUtils.validateTableVersion(tConfig, wConfig));
  }

  @Test
  void testDisallowNBCCPreVersion8() {
    // given:
    HoodieWriteConfig wConfig = mock(HoodieWriteConfig.class);
    HoodieTableConfig tConfig = mock(HoodieTableConfig.class);
    when(wConfig.getWriteVersion()).thenReturn(HoodieTableVersion.SIX);
    when(tConfig.getTableVersion()).thenReturn(HoodieTableVersion.SIX);
    when(wConfig.isNonBlockingConcurrencyControl()).thenReturn(true);

    // when-then:
    assertThrows(HoodieNotSupportedException.class, () -> CommonClientUtils.validateTableVersion(tConfig, wConfig));
  }

  @ParameterizedTest(name = "LSM-tree layout, writer version {0} should throw: {1}")
  @MethodSource("provideLSMTreeVersionExpectations")
  void testLSMTreeStorageLayoutRequiresVersionTen(HoodieTableVersion writeVersion, boolean expectThrow) {
    HoodieWriteConfig wConfig = mock(HoodieWriteConfig.class);
    HoodieTableConfig tConfig = mock(HoodieTableConfig.class);
    when(wConfig.getWriteVersion()).thenReturn(writeVersion);
    when(tConfig.getTableVersion()).thenReturn(writeVersion);
    when(tConfig.isLSMTreeStorageLayout()).thenReturn(true);

    if (expectThrow) {
      assertThrows(HoodieNotSupportedException.class, () -> CommonClientUtils.validateTableVersion(tConfig, wConfig));
    } else {
      CommonClientUtils.validateTableVersion(tConfig, wConfig);
    }
  }

  private static Stream<Arguments> provideLSMTreeVersionExpectations() {
    return Stream.of(
        Arguments.of(HoodieTableVersion.EIGHT, true),
        Arguments.of(HoodieTableVersion.NINE, true),
        Arguments.of(HoodieTableVersion.TEN, false)
    );
  }

  @ParameterizedTest(name = "Write version {0} should write native log format: {1}")
  @MethodSource("provideWriteVersionNativeLogExpectations")
  void testShouldWriteNativeLogs(HoodieTableVersion writeVersion, boolean expected) {
    HoodieWriteConfig writeConfig = mock(HoodieWriteConfig.class);
    when(writeConfig.getWriteVersion()).thenReturn(writeVersion);

    assertEquals(expected, CommonClientUtils.shouldWriteNativeLogs(writeConfig));
  }

  private static Stream<Arguments> provideWriteVersionNativeLogExpectations() {
    // Native log format is the default for write version >= TEN.
    return Stream.of(
        Arguments.of(HoodieTableVersion.SIX, false),
        Arguments.of(HoodieTableVersion.EIGHT, false),
        Arguments.of(HoodieTableVersion.NINE, false),
        Arguments.of(HoodieTableVersion.TEN, true)
    );
  }

  /**
   * Every base file format needs a case in the getLogBlockType switch; a missing one only surfaces as a
   * HoodieException on the inline log write path (write version below TEN).
   */
  @ParameterizedTest
  @EnumSource(value = HoodieFileFormat.class, mode = EnumSource.Mode.EXCLUDE, names = {"HOODIE_LOG"})
  void testGetLogBlockTypeMapsEveryBaseFileFormat(HoodieFileFormat format) {
    HoodieWriteConfig writeConfig = mock(HoodieWriteConfig.class);
    HoodieTableConfig tableConfig = mock(HoodieTableConfig.class);
    when(writeConfig.getLogDataBlockFormat()).thenReturn(Option.empty());
    when(tableConfig.getBaseFileFormat()).thenReturn(format);

    assertEquals(expectedLogBlockType(format), CommonClientUtils.getLogBlockType(writeConfig, tableConfig));
  }

  @Test
  void testGetBaseFileFormatMultiFormatUsesTableDefaultWhenWriteFormatUnset() {
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder().withPath("/tmp/test").build();
    HoodieTableConfig tableConfig = mock(HoodieTableConfig.class);
    when(tableConfig.isMultipleBaseFileFormatsEnabled()).thenReturn(true);
    when(tableConfig.getBaseFileFormat()).thenReturn(HoodieFileFormat.ORC);

    assertEquals(HoodieFileFormat.ORC, CommonClientUtils.getBaseFileFormat(writeConfig, tableConfig));
  }

  @ParameterizedTest
  @EnumSource(value = HoodieFileFormat.class, names = {"PARQUET", "ORC", "LANCE", "VORTEX"})
  void testGetBaseFileFormatMultiFormatRespectsExplicitWriteFormat(HoodieFileFormat explicitFormat) {
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath("/tmp/test")
        .withProps(java.util.Collections.singletonMap(HoodieWriteConfig.BASE_FILE_FORMAT.key(), explicitFormat.name()))
        .build();
    HoodieTableConfig tableConfig = mock(HoodieTableConfig.class);
    when(tableConfig.isMultipleBaseFileFormatsEnabled()).thenReturn(true);
    when(tableConfig.getBaseFileFormat()).thenReturn(HoodieFileFormat.PARQUET);

    assertEquals(explicitFormat, CommonClientUtils.getBaseFileFormat(writeConfig, tableConfig));
  }

  @Test
  void testGetBaseFileFormatMultiFormatDisabledIgnoresWriteFormat() {
    HoodieWriteConfig writeConfig = HoodieWriteConfig.newBuilder()
        .withPath("/tmp/test")
        .withProps(java.util.Collections.singletonMap(HoodieWriteConfig.BASE_FILE_FORMAT.key(), HoodieFileFormat.ORC.name()))
        .build();
    HoodieTableConfig tableConfig = mock(HoodieTableConfig.class);
    when(tableConfig.isMultipleBaseFileFormatsEnabled()).thenReturn(false);
    when(tableConfig.getBaseFileFormat()).thenReturn(HoodieFileFormat.PARQUET);

    assertEquals(HoodieFileFormat.PARQUET, CommonClientUtils.getBaseFileFormat(writeConfig, tableConfig));
  }

  @Test
  void testGetBaseFileFormatRejectsHFileWhenMultiFormatEnabled() {
    HoodieWriteConfig writeConfigWithHFile = HoodieWriteConfig.newBuilder()
        .withPath("/tmp/test")
        .withProps(java.util.Collections.singletonMap(HoodieWriteConfig.BASE_FILE_FORMAT.key(), HoodieFileFormat.HFILE.name()))
        .build();
    HoodieTableConfig multiFormatTableConfig = mock(HoodieTableConfig.class);
    when(multiFormatTableConfig.isMultipleBaseFileFormatsEnabled()).thenReturn(true);
    when(multiFormatTableConfig.getBaseFileFormat()).thenReturn(HoodieFileFormat.PARQUET);

    assertThrows(HoodieNotSupportedException.class,
        () -> CommonClientUtils.getBaseFileFormat(writeConfigWithHFile, multiFormatTableConfig));

    // When multi-format is disabled, HFILE table format remains allowed (e.g. metadata table).
    HoodieTableConfig singleFormatHFileTable = mock(HoodieTableConfig.class);
    when(singleFormatHFileTable.isMultipleBaseFileFormatsEnabled()).thenReturn(false);
    when(singleFormatHFileTable.getBaseFileFormat()).thenReturn(HoodieFileFormat.HFILE);
    assertEquals(HoodieFileFormat.HFILE, CommonClientUtils.getBaseFileFormat(
        HoodieWriteConfig.newBuilder().withPath("/tmp/test").build(), singleFormatHFileTable));
  }

  private static HoodieLogBlock.HoodieLogBlockType expectedLogBlockType(HoodieFileFormat format) {
    switch (format) {
      case PARQUET:
      case ORC:
      case LANCE:
      case VORTEX:
        return HoodieLogBlock.HoodieLogBlockType.AVRO_DATA_BLOCK;
      case HFILE:
        return HoodieLogBlock.HoodieLogBlockType.HFILE_DATA_BLOCK;
      default:
        throw new IllegalArgumentException("No expected log block type for " + format
            + "; add it here and to CommonClientUtils#getLogBlockType");
    }
  }

  @ParameterizedTest(name = "Table version {0} with write version {1} should be valid: {2}")
  @MethodSource("provideValidTableVersionWriteVersionPairs")
  void testValidTableVersionWriteVersionPairs(
      HoodieTableVersion tableVersion, HoodieTableVersion writeVersion, boolean expectedResult) throws Exception {
    boolean result = areTableVersionsCompatible(tableVersion, writeVersion);
    assertEquals(expectedResult, result);
  }

  private static Stream<Arguments> provideValidTableVersionWriteVersionPairs() {
    return Stream.concat(
        Stream.concat(
            // Rule 1: writer > table version - always allowed
            generateWriterGreaterThanTableCases(),
            // Rule 2: same versions - always allowed  
            generateSameVersionCases()
        ),
        Stream.of(
            // Rule 3: downgrade scenarios
            Arguments.of(HoodieTableVersion.SEVEN, HoodieTableVersion.SIX, true),
            Arguments.of(HoodieTableVersion.EIGHT, HoodieTableVersion.SIX, true),
            Arguments.of(HoodieTableVersion.NINE, HoodieTableVersion.SIX, true),
            Arguments.of(HoodieTableVersion.NINE, HoodieTableVersion.EIGHT, true),
            Arguments.of(HoodieTableVersion.EIGHT, HoodieTableVersion.SEVEN, true),
            Arguments.of(HoodieTableVersion.SEVEN, HoodieTableVersion.SIX, true),
            // Rule 4: disallowed scenarios
            Arguments.of(HoodieTableVersion.NINE, HoodieTableVersion.FIVE, false),
            Arguments.of(HoodieTableVersion.EIGHT, HoodieTableVersion.FIVE, false),
            Arguments.of(HoodieTableVersion.SEVEN, HoodieTableVersion.FIVE, false),
            Arguments.of(HoodieTableVersion.SIX, HoodieTableVersion.FIVE, false)
        )
    );
  }

  private static Stream<Arguments> generateWriterGreaterThanTableCases() {
    HoodieTableVersion[] allVersions = HoodieTableVersion.values();
    return Stream.of(allVersions)
        .flatMap(tableVersion -> 
            Stream.of(allVersions)
                .filter(writeVersion -> writeVersion.greaterThan(tableVersion))
                .map(writeVersion -> Arguments.of(tableVersion, writeVersion, true))
        );
  }

  private static Stream<Arguments> generateSameVersionCases() {
    return Stream.of(HoodieTableVersion.values())
        .map(version -> Arguments.of(version, version, true));
  }
}
