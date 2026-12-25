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

package org.apache.hudi.common.table.timeline;

import org.apache.hudi.common.model.HoodieTimelineTimeZone;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.StringUtils;
import org.apache.hudi.common.util.VisibleForTesting;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.metadata.HoodieTableMetadata;
import org.apache.hudi.storage.StoragePath;

import lombok.extern.slf4j.Slf4j;

import java.text.ParseException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoField;
import java.time.temporal.TemporalAccessor;
import java.util.Date;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

import static org.apache.hudi.common.table.timeline.InstantComparison.LESSER_THAN_OR_EQUALS;
import static org.apache.hudi.common.table.timeline.InstantComparison.compareTimestamps;

/**
 * Utility class to generate and parse timestamps used in Instants.
 */
@Slf4j
public class HoodieInstantTimeGenerator {
  // Format of the timestamp used for an Instant
  public static final String SECS_INSTANT_TIMESTAMP_FORMAT = "yyyyMMddHHmmss";
  public static final int SECS_INSTANT_ID_LENGTH = SECS_INSTANT_TIMESTAMP_FORMAT.length();
  public static final String MILLIS_INSTANT_TIMESTAMP_FORMAT = "yyyyMMddHHmmssSSS";
  public static final int MILLIS_INSTANT_ID_LENGTH = MILLIS_INSTANT_TIMESTAMP_FORMAT.length();
  public static final int MILLIS_INSTANT_TIMESTAMP_FORMAT_LENGTH = MILLIS_INSTANT_TIMESTAMP_FORMAT.length();
  // Formatter to generate Instant timestamps
  // Unfortunately millisecond format is not parsable as is https://bugs.openjdk.java.net/browse/JDK-8031085. hence have to do appendValue()
  public static final DateTimeFormatter MILLIS_INSTANT_TIME_FORMATTER = new DateTimeFormatterBuilder().appendPattern(SECS_INSTANT_TIMESTAMP_FORMAT)
      .appendValue(ChronoField.MILLI_OF_SECOND, 3).toFormatter();
  private static final String MILLIS_GRANULARITY_DATE_FORMAT = "yyyy-MM-dd HH:mm:ss.SSS";
  private static final DateTimeFormatter MILLIS_GRANULARITY_DATE_FORMATTER = DateTimeFormatter.ofPattern(MILLIS_GRANULARITY_DATE_FORMAT);

  // The last Instant timestamp generated for each table. Tables can use different timeline timezones, so the timestamps
  // of one table say nothing about the timestamps of another one.
  private static final Map<String, AtomicReference<String>> LAST_INSTANT_TIMES = new ConcurrentHashMap<>();
  // The timeline timezone of each table whose meta client was loaded, see setTableTimeZone.
  private static final Map<String, TableTimeZone> TABLE_TIME_ZONES = new ConcurrentHashMap<>();
  // The clocks of writers are much closer than this, and real timezones are UTC or at least 15 minutes away from it.
  private static final long MAX_CLOCK_SKEW_MS = 60_000L;

  // The default number of milliseconds that we add if they are not present
  // We prefer the max timestamp as it mimics the current behavior with second granularity
  // when performing comparisons such as LESS_THAN_OR_EQUAL_TO
  public static final String DEFAULT_MILLIS_EXT = "999";

  private static HoodieTimelineTimeZone commitTimeZone = HoodieTimelineTimeZone.LOCAL;

  /**
   * Returns next instant time in the correct format.
   * Ensures each instant time of a table is at least 1 millisecond apart since we create instant times at millisecond granularity.
   *
   * @param shouldLock    Whether the lock should be enabled to get the instant time.
   * @param timeGenerator TimeGenerator used to generate the instant time.
   * @param milliseconds  Milliseconds to add to current time while generating the new instant time
   */
  public static String createNewInstantTime(boolean shouldLock, TimeGenerator timeGenerator, long milliseconds) {
    String tablePath = getTablePath(timeGenerator.getBasePath());
    TableTimeZone tableTimeZone = TABLE_TIME_ZONES.get(tablePath);
    HoodieTimelineTimeZone timeZone = tableTimeZone == null ? commitTimeZone : tableTimeZone.used;
    return getLastInstantTimeReference(tablePath).updateAndGet((oldVal) -> {
      String newCommitTime;
      do {
        Date d = new Date(timeGenerator.generateTime(!shouldLock) + milliseconds);
        newCommitTime = formatDate(d, timeZone);
      } while (compareTimestamps(newCommitTime, LESSER_THAN_OR_EQUALS, oldVal));
      return newCommitTime;
    });
  }

  public static Date parseDateFromInstantTime(String timestamp) throws ParseException {
    try {
      String timestampInMillis = fixInstantTimeCompatibility(timestamp);
      LocalDateTime dt = LocalDateTime.parse(timestampInMillis, MILLIS_INSTANT_TIME_FORMATTER);
      return Date.from(dt.atZone(ZoneId.systemDefault()).toInstant());
    } catch (DateTimeParseException e) {
      throw new ParseException(e.getMessage(), e.getErrorIndex());
    }
  }

  public static String instantTimePlusMillis(String timestamp, long milliseconds) {
    final String timestampInMillis = fixInstantTimeCompatibility(timestamp);
    try {
      LocalDateTime dt = LocalDateTime.parse(timestampInMillis, MILLIS_INSTANT_TIME_FORMATTER);
      ZoneId zoneId = HoodieTimelineTimeZone.UTC.equals(commitTimeZone) ? ZoneId.of("UTC") : ZoneId.systemDefault();
      return MILLIS_INSTANT_TIME_FORMATTER.format(dt.atZone(zoneId).toInstant().plusMillis(milliseconds).atZone(zoneId).toLocalDateTime());
    } catch (DateTimeParseException e) {
      // To work with tests, that generate arbitrary timestamps, we need to pad the timestamp with 0s.
      if (isValidInstantTime(timestamp)) {
        return String.format("%0" + MILLIS_INSTANT_TIMESTAMP_FORMAT_LENGTH + "d", Long.parseLong(timestamp) + milliseconds);
      } else {
        throw new HoodieException(e);
      }
    }
  }

  public static String instantTimeMinusMillis(String timestamp, long milliseconds) {
    final String timestampInMillis = fixInstantTimeCompatibility(timestamp);
    try {
      LocalDateTime dt = LocalDateTime.parse(timestampInMillis, MILLIS_INSTANT_TIME_FORMATTER);
      ZoneId zoneId = HoodieTimelineTimeZone.UTC.equals(commitTimeZone) ? ZoneId.of("UTC") : ZoneId.systemDefault();
      return MILLIS_INSTANT_TIME_FORMATTER.format(dt.atZone(zoneId).toInstant().minusMillis(milliseconds).atZone(zoneId).toLocalDateTime());
    } catch (DateTimeParseException e) {
      // To work with tests, that generate arbitrary timestamps, we need to pad the timestamp with 0s.
      if (isValidInstantTime(timestamp)) {
        return String.format("%0" + MILLIS_INSTANT_TIMESTAMP_FORMAT_LENGTH + "d", Long.parseLong(timestamp) - milliseconds);
      } else {
        throw new HoodieException(e);
      }
    }
  }

  public static String fixInstantTimeCompatibility(String instantTime) {
    // Enables backwards compatibility with non-millisecond granularity instants
    if (isSecondGranularity(instantTime)) {
      // Add milliseconds to the instant in order to parse successfully
      return instantTime + DEFAULT_MILLIS_EXT;
    } else if (instantTime.length() > MILLIS_INSTANT_TIMESTAMP_FORMAT_LENGTH) {
      // compaction and cleaning in metadata has special format. handling it by trimming extra chars and treating it with ms granularity
      return instantTime.substring(0, MILLIS_INSTANT_TIMESTAMP_FORMAT_LENGTH);
    } else {
      return instantTime;
    }
  }

  private static boolean isSecondGranularity(String instant) {
    return instant.length() == SECS_INSTANT_ID_LENGTH;
  }

  public static String formatDate(Date timestamp) {
    return getInstantFromTemporalAccessor(convertDateToTemporalAccessor(timestamp));
  }

  public static String formatDateBasedOnTimeZone(Date timestamp) {
    return formatDate(timestamp, commitTimeZone);
  }

  private static String formatDate(Date timestamp, HoodieTimelineTimeZone timeZone) {
    if (timeZone.equals(HoodieTimelineTimeZone.UTC)) {
      return timestamp.toInstant().atZone(HoodieTimelineTimeZone.UTC.getZoneId())
          .toLocalDateTime().format(MILLIS_INSTANT_TIME_FORMATTER);
    } else {
      return MILLIS_INSTANT_TIME_FORMATTER.format(convertDateToTemporalAccessor(timestamp));
    }
  }

  public static String getInstantFromTemporalAccessor(TemporalAccessor temporalAccessor) {
    return MILLIS_INSTANT_TIME_FORMATTER.format(temporalAccessor);
  }

  public static String getCurrentInstantTimeStr() {
    return Instant.now().atZone(commitTimeZone.getZoneId()).toLocalDateTime().format(MILLIS_INSTANT_TIME_FORMATTER);
  }

  @VisibleForTesting
  public static String getLastInstantTime(String basePath) {
    return getLastInstantTimeReference(getTablePath(basePath)).get();
  }

  private static AtomicReference<String> getLastInstantTimeReference(String tablePath) {
    return LAST_INSTANT_TIMES.computeIfAbsent(tablePath, path -> new AtomicReference<>(String.valueOf(Integer.MIN_VALUE)));
  }

  /**
   * Returns the key of the table in the maps above. The metadata table shares the entry of its data table, since its
   * timeline is ordered together with the timeline of the data table.
   */
  private static String getTablePath(String basePath) {
    if (StringUtils.isNullOrEmpty(basePath)) {
      return "";
    }
    String tablePath = new StoragePath(basePath).getPathWithoutSchemeAndAuthority().toString();
    return HoodieTableMetadata.isMetadataTable(tablePath) ? HoodieTableMetadata.getDataTableBasePathFromMetadataTable(tablePath) : tablePath;
  }

  /**
   * Sets the timeline timezone that the instant times of a table use, so that they follow the table config and not
   * the timezone that happens to be set for the JVM. A table that has no meta client loaded uses the one of the JVM.
   *
   * <p>If the latest instant of the table is later than now in the table's timezone but not in the other one, the
   * instants were created in the other timezone, by a writer that did not set the table's timezone. The table then
   * keeps the other timezone so that its instant times do not go back. It moves to its own timezone once the latest
   * instant is no longer ahead of it.
   *
   * @param basePath          Base path of the table. A metadata table is ignored, since it follows its data table.
   * @param timeZone          Timeline timezone in the table config.
   * @param latestInstantTime The latest instant time on the active timeline, if the caller has loaded it.
   */
  public static void setTableTimeZone(String basePath, HoodieTimelineTimeZone timeZone, Option<String> latestInstantTime) {
    if (StringUtils.isNullOrEmpty(basePath) || HoodieTableMetadata.isMetadataTable(basePath)) {
      return;
    }
    String tablePath = getTablePath(basePath);
    TABLE_TIME_ZONES.compute(tablePath, (path, current) -> {
      if (latestInstantTime.isEmpty()) {
        return current != null && current.configured == timeZone ? current : new TableTimeZone(timeZone, timeZone);
      }
      HoodieTimelineTimeZone used = chooseTimeZone(timeZone, latestInstantTime.get(), System.currentTimeMillis());
      if (used != timeZone && (current == null || current.used != used)) {
        log.warn("The latest instant {} of table {} is later than now in its timeline timezone {}, so the instants were created "
            + "in timezone {}. New instant times of the table use {} as well, so that they keep increasing.",
            latestInstantTime.get(), path, timeZone, used, used);
      }
      return new TableTimeZone(timeZone, used);
    });
  }

  /**
   * Returns the timezone in which new instant times of a table go after its latest instant time, given the timezone in
   * the table config and the current time.
   */
  @VisibleForTesting
  static HoodieTimelineTimeZone chooseTimeZone(HoodieTimelineTimeZone timeZone, String latestInstantTime, long currentTimeMillis) {
    LocalDateTime latest;
    try {
      latest = LocalDateTime.parse(fixInstantTimeCompatibility(latestInstantTime), MILLIS_INSTANT_TIME_FORMATTER);
    } catch (DateTimeParseException e) {
      return timeZone;
    }
    HoodieTimelineTimeZone otherTimeZone = timeZone == HoodieTimelineTimeZone.UTC ? HoodieTimelineTimeZone.LOCAL : HoodieTimelineTimeZone.UTC;
    boolean aheadInTimeZone = toEpochMillis(latest, timeZone) > currentTimeMillis + MAX_CLOCK_SKEW_MS;
    boolean aheadInOtherTimeZone = toEpochMillis(latest, otherTimeZone) > currentTimeMillis + MAX_CLOCK_SKEW_MS;
    return aheadInTimeZone && !aheadInOtherTimeZone ? otherTimeZone : timeZone;
  }

  private static long toEpochMillis(LocalDateTime dateTime, HoodieTimelineTimeZone timeZone) {
    ZoneId zoneId = timeZone == HoodieTimelineTimeZone.UTC ? HoodieTimelineTimeZone.UTC.getZoneId() : ZoneId.systemDefault();
    return dateTime.atZone(zoneId).toInstant().toEpochMilli();
  }

  private static class TableTimeZone {
    private final HoodieTimelineTimeZone configured;
    private final HoodieTimelineTimeZone used;

    private TableTimeZone(HoodieTimelineTimeZone configured, HoodieTimelineTimeZone used) {
      this.configured = configured;
      this.used = used;
    }
  }

  /**
   * Creates an instant string given a valid date-time string.
   * @param dateString A date-time string in the format yyyy-MM-dd HH:mm:ss[.SSS]
   * @return A timeline instant
   * @throws ParseException If we cannot parse the date string
   */
  public static String getInstantForDateString(String dateString) {
    try {
      return getInstantFromTemporalAccessor(LocalDateTime.parse(dateString, MILLIS_GRANULARITY_DATE_FORMATTER));
    } catch (Exception e) {
      // Attempt to add the milliseconds in order to complete parsing
      return getInstantFromTemporalAccessor(LocalDateTime.parse(
          String.format("%s.%s", dateString, DEFAULT_MILLIS_EXT), MILLIS_GRANULARITY_DATE_FORMATTER));
    }
  }

  private static TemporalAccessor convertDateToTemporalAccessor(Date d) {
    return d.toInstant().atZone(ZoneId.systemDefault()).toLocalDateTime();
  }

  public static void setCommitTimeZone(HoodieTimelineTimeZone commitTimeZone) {
    HoodieInstantTimeGenerator.commitTimeZone = commitTimeZone;
  }

  public static boolean isValidInstantTime(String instantTime) {
    try {
      Long.parseLong(instantTime);
      return true;
    } catch (NumberFormatException e) {
      return false;
    }
  }
}
