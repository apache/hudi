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

package org.apache.hudi.source.split;

import org.apache.hudi.common.model.HoodieFileGroupId;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.HoodieWriteStat;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.cdc.HoodieCDCFileSplit;
import org.apache.hudi.common.table.log.InstantRange;
import org.apache.hudi.common.table.read.IncrementalQueryAnalyzer;
import org.apache.hudi.common.table.timeline.CompletionTimeQueryView;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieInstantTimeGenerator;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.table.timeline.TimelineUtils;
import org.apache.hudi.common.util.StringUtils;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.source.HoodieScanContext;
import org.apache.hudi.source.split.HoodieContinuousSplitDiscover.SplitLagInfo;
import org.apache.hudi.source.split.HoodieContinuousSplitDiscover.UndiscoveredCommits;

import lombok.extern.slf4j.Slf4j;

import javax.annotation.Nullable;

import java.io.IOException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeParseException;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import static org.apache.hudi.common.table.timeline.InstantComparison.LESSER_THAN_OR_EQUALS;
import static org.apache.hudi.common.table.timeline.InstantComparison.compareTimestamps;

/** Resolves commit completion times and commit sets for the Flink streaming source's read lag metrics. */
@Slf4j
final class SplitReadLagUtils {
  private SplitReadLagUtils() {
  }

  static UndiscoveredCommits getUndiscoveredCommits(HoodieTableMetaClient client, HoodieScanContext scanContext, String offset) {
    // filter by completion time before applying user skip configs, so skipClustering and
    // skipInsertOverwrite do not read replace-commit metadata for already-consumed commits
    String endCommit = scanContext.getConf().get(FlinkOptions.READ_END_COMMIT);
    // MOR changelogs are produced on compaction, so changelog-only reads skip delta commits.
    boolean skipDeltaCommits = client.getTableType() == HoodieTableType.MERGE_ON_READ
        && client.getTableConfig().isCDCEnabled() && scanContext.getConf().get(FlinkOptions.READ_CDC_FROM_CHANGELOG);
    HoodieTimeline candidateTimeline = client.getCommitsAndCompactionTimeline()
        .filterCompletedInstants()
        .filter(instant -> {
          String completionTime = instant.getCompletionTime();
          return completionTime != null
              && completionTime.compareTo(offset) > 0
              && !(skipDeltaCommits && HoodieTimeline.DELTA_COMMIT_ACTION.equals(instant.getAction()))
              && (endCommit == null || compareTimestamps(completionTime, LESSER_THAN_OR_EQUALS, endCommit));
        });
    if (candidateTimeline.empty()) {
      return UndiscoveredCommits.EMPTY;
    }
    HoodieTimeline timeline = IncrementalQueryAnalyzer.filterInstantsAsPerUserConfigs(
        client,
        candidateTimeline,
        scanContext.isSkipCompaction(),
        scanContext.isSkipClustering(),
        scanContext.isSkipInsertOverwrite());
    ZoneId zone = client.getTableConfig().getTimelineTimezone().getZoneId();
    Instant oldest = timeline.getInstantsAsStream().map(instant -> completionTime(instant, zone))
        .filter(Objects::nonNull).min(Instant::compareTo).orElse(null);
    return new UndiscoveredCommits(timeline.countInstants(), oldest);
  }

  static Map<String, SplitLagInfo> getSplitLagInfo(HoodieTableMetaClient client, Collection<HoodieSourceSplit> splits) {
    Map<HoodieSourceSplit, Set<String>> ranges = new IdentityHashMap<>();
    Set<Set<String>> seenRanges = Collections.newSetFromMap(new IdentityHashMap<>());
    Map<String, Set<String>> singleCommitRanges = new HashMap<>();
    Set<String> requested = new HashSet<>();
    Set<String> needWriteStats = new HashSet<>();
    Set<String> writeStatsPartitions = new HashSet<>();
    for (HoodieSourceSplit split : splits) {
      Set<String> range = getRangeCommits(split, singleCommitRanges);
      ranges.put(split, range);
      boolean needsStats = range.size() > 1 && isExactMatch(split);
      if (needsStats) {
        writeStatsPartitions.add(split.getPartitionPath());
      }
      if (seenRanges.add(range)) {
        requested.addAll(range);
        if (needsStats) {
          needWriteStats.addAll(range);
        }
      }
    }
    ZoneId zone = client.getTableConfig().getTimelineTimezone().getZoneId();
    Map<String, Instant> times = new HashMap<>();
    Map<HoodieFileGroupId, Set<String>> writes = new HashMap<>();
    readTimeline(client.getCommitsTimeline(), zone, requested, needWriteStats, writeStatsPartitions, times, writes);
    // Only multi-commit exact-match splits need archived write metadata.
    needWriteStats.stream().filter(commit -> !times.containsKey(commit)).min(String::compareTo).ifPresent(oldest -> {
      try {
        readTimeline(
            client.getArchivedTimeline(oldest, false).getCommitsTimeline(),
            zone, requested, needWriteStats, writeStatsPartitions, times, writes);
      } catch (RuntimeException e) {
        log.warn("Failed to look up archived write metadata after {}", oldest, e);
      }
    });
    requested.removeAll(times.keySet());
    if (!requested.isEmpty()) {
      try (CompletionTimeQueryView view = client.getTableFormat().getTimelineFactory().createCompletionTimeQueryView(client)) {
        for (String commit : requested) {
          view.getCompletionTime(commit).ifPresent(time -> times.put(commit, parseCompletionTime(time, zone)));
        }
      } catch (Exception e) {
        log.warn("Failed to look up archived split completion times", e);
      }
    }

    Map<Set<String>, Instant> oldestByRange = new IdentityHashMap<>();
    // CDC and deserialized splits have distinct sets even when they cover the same commits.
    Map<Set<String>, SplitLagInfo> infoByRange = new HashMap<>();
    Map<SplitLagInfo, SplitLagInfo> internedInfos = new HashMap<>();
    Map<String, SplitLagInfo> result = new HashMap<>();
    ranges.forEach((split, range) -> {
      SplitLagInfo info = null;
      if (range.size() > 1 && isExactMatch(split)) {
        Set<String> fgCommits = writes.getOrDefault(new HoodieFileGroupId(split.getPartitionPath(), split.getFileId()), Collections.emptySet());
        Set<String> matched = fgCommits;
        if (!needWriteStats.isEmpty() && fgCommits.size() + needWriteStats.size() < range.size()) {
          // For sparse writes, filter the candidate commits instead of scanning the whole range per split.
          matched = new HashSet<>(fgCommits);
          matched.addAll(needWriteStats);
          matched.retainAll(range);
        } else if (!needWriteStats.isEmpty() || fgCommits.size() > range.size() || !range.containsAll(fgCommits)) {
          // Restored batches can overlap. A commit with unavailable metadata may also have written this file group.
          matched = new HashSet<>();
          for (String commit : range) {
            if (fgCommits.contains(commit) || needWriteStats.contains(commit)) {
              matched.add(commit);
            }
          }
        }
        // Reuse the range below when every commit wrote this file group or no writes could be matched.
        if (!matched.isEmpty() && matched.size() < range.size()) {
          Instant oldest = oldestCompletionTime(matched, times);
          if (oldest == null) {
            oldest = oldestByRange.computeIfAbsent(range, r -> oldestCompletionTime(r, times));
          }
          info = internedInfos.computeIfAbsent(
              new SplitLagInfo(Collections.unmodifiableSet(matched), oldest),
              k -> k);
        }
      }
      if (info == null) {
        info = infoByRange.computeIfAbsent(range, r ->
            new SplitLagInfo(Collections.unmodifiableSet(r), oldestByRange.computeIfAbsent(r, k -> oldestCompletionTime(k, times))));
      }
      if (!info.getCommits().isEmpty() || info.getOldestCompletionTime() != null) {
        result.put(split.trackingKey(), info);
      }
    });
    return result;
  }

  @Nullable
  private static Instant oldestCompletionTime(Set<String> commits, Map<String, Instant> times) {
    return commits.stream().map(times::get).filter(Objects::nonNull).min(Instant::compareTo).orElse(null);
  }

  private static void readTimeline(
      HoodieTimeline timeline, ZoneId zone, Set<String> requested, Set<String> needWriteStats,
      Set<String> partitions, Map<String, Instant> times, Map<HoodieFileGroupId, Set<String>> writes) {
    for (HoodieInstant instant : timeline.filterCompletedInstants().getInstants()) {
      String commit = instant.requestedTime();
      if (!requested.contains(commit)) {
        continue;
      }
      times.computeIfAbsent(commit, k -> completionTime(instant, zone));
      if (needWriteStats.contains(commit)) {
        try {
          TimelineUtils.getCommitMetadata(instant, timeline).getPartitionToWriteStats().forEach((partition, stats) -> {
            if (!partitions.contains(partition)) {
              return;
            }
            for (HoodieWriteStat stat : stats) {
              HoodieFileGroupId group = new HoodieFileGroupId(partition, stat.getFileId());
              writes.computeIfAbsent(group, k -> new HashSet<>()).add(commit);
            }
          });
          needWriteStats.remove(commit);
        } catch (IOException | RuntimeException e) {
          log.warn("Failed to resolve file groups written by {}", commit, e);
        }
      }
    }
  }

  private static boolean isExactMatch(HoodieSourceSplit split) {
    return split.getInstantRange().isPresent() && split.getInstantRange().get() instanceof InstantRange.ExactMatchRange;
  }

  private static Set<String> getRangeCommits(HoodieSourceSplit split, Map<String, Set<String>> singleCommitRanges) {
    if (split instanceof HoodieCdcSourceSplit) {
      HoodieCDCFileSplit[] changes = ((HoodieCdcSourceSplit) split).getChanges();
      if (changes != null && changes.length > 0) {
        Set<String> instants = new HashSet<>();
        for (HoodieCDCFileSplit change : changes) {
          if (!StringUtils.isNullOrEmpty(change.getInstant())) {
            instants.add(change.getInstant());
          }
        }
        if (!instants.isEmpty()) {
          return instants;
        }
      }
    }
    if (isExactMatch(split)) {
      return ((InstantRange.ExactMatchRange) split.getInstantRange().get()).getInstants();
    }
    String latestCommit = split.getLatestCommit();
    return StringUtils.isNullOrEmpty(latestCommit)
        ? Collections.emptySet()
        : singleCommitRanges.computeIfAbsent(latestCommit, Collections::singleton);
  }

  @Nullable
  private static Instant completionTime(HoodieInstant instant, ZoneId zone) {
    return parseCompletionTime(instant.getCompletionTime(), instant.isLegacy() ? ZoneId.systemDefault() : zone);
  }

  @Nullable
  private static Instant parseCompletionTime(@Nullable String completionTime, ZoneId timelineZone) {
    if (completionTime == null) {
      return null;
    }
    try {
      LocalDateTime dateTime = LocalDateTime.parse(
          HoodieInstantTimeGenerator.fixInstantTimeCompatibility(completionTime),
          HoodieInstantTimeGenerator.MILLIS_INSTANT_TIME_FORMATTER);
      return dateTime.atZone(timelineZone).toInstant();
    } catch (DateTimeParseException e) {
      log.warn("Invalid commit completion time: {}", completionTime);
      return null;
    }
  }
}
