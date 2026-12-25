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

package org.apache.hudi.common.table.timeline;

import org.apache.hudi.common.config.HoodieTimeGeneratorConfig;
import org.apache.hudi.common.model.HoodieTimelineTimeZone;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.storage.StorageConfiguration;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.Date;
import java.util.Iterator;
import java.util.TimeZone;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class TestHoodieInstantTimeGenerator {

  private final TimeZone defaultTimeZone = TimeZone.getDefault();

  @AfterEach
  void resetTimeZones() {
    TimeZone.setDefault(defaultTimeZone);
    HoodieInstantTimeGenerator.setCommitTimeZone(HoodieTimelineTimeZone.LOCAL);
  }

  @Test
  void formatDateBasedOnTimeZone() {
    long timestampMillis = 1750205942000L;
    String expectedFormattedTimeUTC = "20250618001902000";
    // Test with UTC timezone
    HoodieInstantTimeGenerator.setCommitTimeZone(HoodieTimelineTimeZone.UTC);
    String formattedTimeUTC = HoodieInstantTimeGenerator.formatDateBasedOnTimeZone(new Date(timestampMillis));
    assertEquals(expectedFormattedTimeUTC, formattedTimeUTC);
  }

  @ParameterizedTest
  @CsvSource({"GMT+05:30,LOCAL,UTC", "GMT-08:00,UTC,LOCAL"})
  void testTablesWithDifferentTimeZones(String jvmTimeZone, HoodieTimelineTimeZone laterZone, HoodieTimelineTimeZone earlierZone) {
    TimeZone.setDefault(TimeZone.getTimeZone(jvmTimeZone));
    String basePath = "/tmp/" + UUID.randomUUID();
    TimeGenerator laterTable = getTimeGenerator(basePath + "/later");
    TimeGenerator earlierTable = getTimeGenerator(basePath + "/earlier");

    // the clock of the first table is hours ahead, which must not hold back the second table
    for (int i = 0; i < 2; i++) {
      HoodieInstantTimeGenerator.setCommitTimeZone(laterZone);
      createNewInstantTimeWithTimeout(laterTable);
      HoodieInstantTimeGenerator.setCommitTimeZone(earlierZone);
      createNewInstantTimeWithTimeout(earlierTable);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"%s", "file:%s/", "%s/.hoodie/metadata"})
  void testInstantTimesOfOneTableAreUnique(String samePathFormat) {
    HoodieInstantTimeGenerator.setCommitTimeZone(HoodieTimelineTimeZone.UTC);
    String basePath = "/tmp/" + UUID.randomUUID();
    long timestampMillis = 1750205942000L;

    assertEquals("20250618001902000", createNewInstantTime(basePath, timestampMillis));
    // the clock returns the same millisecond once more before it moves on
    assertEquals("20250618001902001", createNewInstantTime(String.format(samePathFormat, basePath), timestampMillis, timestampMillis + 1));
    assertEquals("20250618001902000", createNewInstantTime(basePath + "_other", timestampMillis));
  }

  @ParameterizedTest
  @CsvSource({"GMT+05:30,UTC,LOCAL", "GMT+05:30,LOCAL,UTC", "GMT-08:00,UTC,LOCAL", "GMT-08:00,LOCAL,UTC"})
  void testTableTimeZoneOverridesJvmTimeZone(String jvmTimeZone, HoodieTimelineTimeZone tableTimeZone, HoodieTimelineTimeZone jvmTimelineTimeZone) {
    TimeZone.setDefault(TimeZone.getTimeZone(jvmTimeZone));
    HoodieInstantTimeGenerator.setCommitTimeZone(jvmTimelineTimeZone);
    String basePath = "/tmp/" + UUID.randomUUID();
    long timestampMillis = 1750205942000L;

    HoodieInstantTimeGenerator.setTableTimeZone(basePath, tableTimeZone, Option.empty());
    assertEquals(format(timestampMillis, tableTimeZone), createNewInstantTime(basePath, timestampMillis));
    // the metadata table follows its data table
    assertEquals(format(timestampMillis + 1, tableTimeZone), createNewInstantTime(basePath + "/.hoodie/metadata", timestampMillis + 1));
    // a table without a loaded meta client uses the timezone of the JVM
    assertEquals(format(timestampMillis, jvmTimelineTimeZone), createNewInstantTime(basePath + "_other", timestampMillis));
  }

  @ParameterizedTest
  @CsvSource({
      // now is 20250618001902000 in UTC, 20250618054902000 in GMT+05:30 and 20250617161902000 in GMT-08:00
      "GMT+05:30,UTC,20250618054802000,LOCAL",
      "GMT+05:30,UTC,20250618001802000,UTC",
      "GMT+05:30,UTC,20250618001932000,UTC",
      "GMT+05:30,UTC,20991231000000000,UTC",
      "GMT+05:30,UTC,001,UTC",
      "GMT+05:30,LOCAL,20250618001802000,LOCAL",
      "GMT+05:30,LOCAL,20250618054802000,LOCAL",
      "GMT-08:00,LOCAL,20250618001802000,UTC",
      "GMT-08:00,LOCAL,20250617161802000,LOCAL",
      "GMT-08:00,UTC,20250617161802000,UTC"})
  void testChooseTimeZone(String jvmTimeZone, HoodieTimelineTimeZone tableTimeZone, String latestInstantTime, HoodieTimelineTimeZone expected) {
    TimeZone.setDefault(TimeZone.getTimeZone(jvmTimeZone));
    assertEquals(expected, HoodieInstantTimeGenerator.chooseTimeZone(tableTimeZone, latestInstantTime, 1750205942000L));
  }

  @Test
  void testTableKeepsTimeZoneOfItsInstants() {
    TimeZone.setDefault(TimeZone.getTimeZone("GMT+05:30"));
    HoodieInstantTimeGenerator.setCommitTimeZone(HoodieTimelineTimeZone.UTC);
    String basePath = "/tmp/" + UUID.randomUUID();
    long now = System.currentTimeMillis();

    // a writer that did not set the timezone of the UTC table created its latest instant in local time
    HoodieInstantTimeGenerator.setTableTimeZone(basePath, HoodieTimelineTimeZone.UTC, Option.of(format(now - 60_000, HoodieTimelineTimeZone.LOCAL)));
    assertEquals(format(now, HoodieTimelineTimeZone.LOCAL), createNewInstantTime(basePath, now));
    // a meta client that does not load the timeline keeps it
    HoodieInstantTimeGenerator.setTableTimeZone(basePath, HoodieTimelineTimeZone.UTC, Option.empty());
    assertEquals(format(now + 1, HoodieTimelineTimeZone.LOCAL), createNewInstantTime(basePath, now + 1));
    // the timeline of the metadata table does not change it
    HoodieInstantTimeGenerator.setTableTimeZone(basePath + "/.hoodie/metadata", HoodieTimelineTimeZone.UTC, Option.of(format(now, HoodieTimelineTimeZone.UTC)));
    assertEquals(format(now + 2, HoodieTimelineTimeZone.LOCAL), createNewInstantTime(basePath, now + 2));
  }

  private static String format(long timestampMillis, HoodieTimelineTimeZone timeZone) {
    ZoneId zoneId = timeZone == HoodieTimelineTimeZone.UTC ? ZoneOffset.UTC : ZoneId.systemDefault();
    return HoodieInstantTimeGenerator.MILLIS_INSTANT_TIME_FORMATTER.format(Instant.ofEpochMilli(timestampMillis).atZone(zoneId).toLocalDateTime());
  }

  private static TimeGenerator getTimeGenerator(String basePath) {
    return TimeGenerators.getTimeGenerator(HoodieTimeGeneratorConfig.defaultConfig(basePath), mock(StorageConfiguration.class));
  }

  private static void createNewInstantTimeWithTimeout(TimeGenerator timeGenerator) {
    assertTimeoutPreemptively(Duration.ofSeconds(10), () -> HoodieInstantTimeGenerator.createNewInstantTime(false, timeGenerator, 0));
  }

  /**
   * Creates an instant time with a clock that returns the given times and fails after the last one.
   */
  private static String createNewInstantTime(String basePath, Long... times) {
    Iterator<Long> clock = Arrays.asList(times).iterator();
    TimeGenerator timeGenerator = mock(TimeGenerator.class);
    when(timeGenerator.getBasePath()).thenReturn(basePath);
    when(timeGenerator.generateTime(anyBoolean())).thenAnswer(invocation -> clock.next());
    return HoodieInstantTimeGenerator.createNewInstantTime(false, timeGenerator, 0);
  }
}
