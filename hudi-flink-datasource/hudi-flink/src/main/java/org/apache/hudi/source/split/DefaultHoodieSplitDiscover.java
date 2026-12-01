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
import org.apache.hudi.common.util.VisibleForTesting;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.configuration.HadoopConfigurations;
import org.apache.hudi.source.HoodieScanContext;
import org.apache.hudi.source.IncrementalInputSplits;
import org.apache.hudi.util.StreamerUtil;

import lombok.extern.slf4j.Slf4j;
import org.apache.flink.core.fs.Path;
import org.apache.hadoop.conf.Configuration;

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
import java.util.stream.Stream;

import static org.apache.hudi.common.table.timeline.InstantComparison.LESSER_THAN_OR_EQUALS;
import static org.apache.hudi.common.table.timeline.InstantComparison.compareTimestamps;

/**
 * Default implementation of HoodieContinuousSplitDiscover.
 */
@Slf4j
public class DefaultHoodieSplitDiscover implements HoodieContinuousSplitDiscover {
  private final HoodieScanContext scanContext;
  private final IncrementalInputSplits incrementalInputSplits;
  private final Configuration hadoopConf;
  private HoodieTableMetaClient metaClient;

  public DefaultHoodieSplitDiscover(
      HoodieScanContext scanContext) {
    this.scanContext = scanContext;
    this.hadoopConf = HadoopConfigurations.getHadoopConf(scanContext.getConf());
    this.incrementalInputSplits = IncrementalInputSplits.builder()
        .conf(scanContext.getConf())
        .path(new Path(scanContext.getPath().toUri()))
        .rowType(scanContext.getRowType())
        .maxCompactionMemoryInBytes(scanContext.getMaxCompactionMemoryInBytes())
        .skipCompaction(scanContext.isSkipCompaction())
        .skipClustering(scanContext.isSkipClustering())
        .skipInsertOverwrite(scanContext.isSkipInsertOverwrite())
        .partitionPruner(scanContext.getPartitionPruner()).build();
  }

  @Override
  public HoodieContinuousSplitBatch discoverSplits(String lastInstant) {
    HoodieTableMetaClient client = getOrCreateMetaClient();
    if (client == null) {
      return HoodieContinuousSplitBatch.EMPTY;
    }

    return incrementalInputSplits.inputHoodieSourceSplits(client, lastInstant, scanContext.isCdcEnabled());
  }

  @Override
  @Nullable
  public Instant getOldestUndiscovered(@Nullable String offset, boolean reloadTimeline) {
    HoodieTableMetaClient client = getOrCreateMetaClient();
    if (client == null || offset == null) {
      return null;
    }
    if (reloadTimeline) {
      client.reloadActiveTimeline();
    }
    // filter by completion time before applying user skip configs, so skipClustering and
    // skipInsertOverwrite do not read replace-commit metadata for already-consumed commits
    String endCommit = scanContext.getConf().get(FlinkOptions.READ_END_COMMIT);
    HoodieTimeline candidateTimeline = client.getCommitsAndCompactionTimeline()
        .filterCompletedInstants()
        .filter(instant -> {
          String completionTime = instant.getCompletionTime();
          return completionTime != null
              && completionTime.compareTo(offset) > 0
              && (endCommit == null || compareTimestamps(completionTime, LESSER_THAN_OR_EQUALS, endCommit));
        });
    HoodieTimeline timeline = IncrementalQueryAnalyzer.filterInstantsAsPerUserConfigs(
        client,
        candidateTimeline,
        scanContext.isSkipCompaction(),
        scanContext.isSkipClustering(),
        scanContext.isSkipInsertOverwrite());
    ZoneId zone = client.getTableConfig().getTimelineTimezone().getZoneId();
    return timeline.getInstantsAsStream().map(instant -> completionTime(instant, zone))
        .filter(Objects::nonNull).min(Instant::compareTo).orElse(null);
  }

  @Override
  public Map<String, Instant> getSplitCompletionTimes(Collection<HoodieSourceSplit> splits) {
    HoodieTableMetaClient client = getOrCreateMetaClient();
    if (client == null || splits.isEmpty()) {
      return Collections.emptyMap();
    }
    Map<HoodieSourceSplit, Collection<String>> ranges = new IdentityHashMap<>();
    Set<Collection<String>> seenRanges = Collections.newSetFromMap(new IdentityHashMap<>());
    Set<String> requested = new HashSet<>();
    Set<String> needWriteStats = new HashSet<>();
    for (HoodieSourceSplit split : splits) {
      Collection<String> range = getRangeCommits(split);
      ranges.put(split, range);
      if (seenRanges.add(range)) {
        requested.addAll(range);
        if (range.size() > 1 && isExactMatch(split)) {
          needWriteStats.addAll(range);
        }
      }
    }
    ZoneId zone = client.getTableConfig().getTimelineTimezone().getZoneId();
    Map<String, Instant> times = new HashMap<>();
    Map<HoodieFileGroupId, Set<String>> writes = new HashMap<>();
    readTimeline(client.getCommitsTimeline(), zone, requested, needWriteStats, times, writes);
    // Only multi-commit exact-match splits need archived write metadata.
    needWriteStats.stream().filter(commit -> !times.containsKey(commit)).min(String::compareTo).ifPresent(oldest -> {
      try {
        readTimeline(client.getArchivedTimeline(oldest, false).getCommitsTimeline(), zone, requested, needWriteStats, times, writes);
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

    Map<Collection<String>, Instant> oldestByRange = new IdentityHashMap<>();
    Map<String, Instant> result = new HashMap<>();
    ranges.forEach((split, range) -> {
      Instant oldest = null;
      if (range.size() > 1 && isExactMatch(split)) {
        // A commit with unavailable metadata might also have written this file group.
        Set<String> commits = writes.getOrDefault(new HoodieFileGroupId(split.getPartitionPath(), split.getFileId()), Collections.emptySet());
        oldest = Stream.concat(commits.stream(), needWriteStats.stream())
            .filter(range::contains).map(times::get).filter(Objects::nonNull).min(Instant::compareTo).orElse(null);
      }
      if (oldest == null) {
        oldest = oldestByRange.computeIfAbsent(range, r ->
            r.stream().map(times::get).filter(Objects::nonNull).min(Instant::compareTo).orElse(null));
      }
      if (oldest != null) {
        result.put(split.trackingKey(), oldest);
      }
    });
    return result;
  }

  private static void readTimeline(
      HoodieTimeline timeline, ZoneId zone, Set<String> requested, Set<String> needWriteStats,
      Map<String, Instant> times, Map<HoodieFileGroupId, Set<String>> writes) {
    for (HoodieInstant instant : timeline.filterCompletedInstants().getInstants()) {
      String commit = instant.requestedTime();
      if (!requested.contains(commit)) {
        continue;
      }
      times.computeIfAbsent(commit, k -> completionTime(instant, zone));
      if (needWriteStats.contains(commit)) {
        try {
          TimelineUtils.getCommitMetadata(instant, timeline).getPartitionToWriteStats().forEach((partition, stats) -> {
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

  private static Collection<String> getRangeCommits(HoodieSourceSplit split) {
    if (split instanceof HoodieCdcSourceSplit) {
      HoodieCDCFileSplit[] changes = ((HoodieCdcSourceSplit) split).getChanges();
      if (changes != null && changes.length > 0) {
        Set<String> instants = new HashSet<>();
        for (HoodieCDCFileSplit change : changes) {
          instants.add(change.getInstant());
        }
        return instants;
      }
    }
    if (isExactMatch(split)) {
      return ((InstantRange.ExactMatchRange) split.getInstantRange().get()).getInstants();
    }
    return Collections.singletonList(split.getLatestCommit());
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

  @VisibleForTesting
  @Nullable
  HoodieTableMetaClient getOrCreateMetaClient() {
    if (metaClient == null && StreamerUtil.tableExists(scanContext.getPath().toString(), hadoopConf)) {
      metaClient = StreamerUtil.createMetaClient(scanContext.getPath().toString(), hadoopConf);
    }
    return metaClient;
  }
}
