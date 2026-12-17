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

package org.apache.hudi.table.action.compact;

import org.apache.hudi.avro.model.HoodieCompactionPlan;
import org.apache.hudi.common.engine.EngineType;
import org.apache.hudi.common.engine.HoodieEngineContext;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.common.table.HoodieTableVersion;
import org.apache.hudi.common.table.timeline.HoodieActiveTimeline;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.table.timeline.TimelineUtils;
import org.apache.hudi.common.util.CompactionUtils;
import org.apache.hudi.common.util.ConfigUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.ReflectionUtils;
import org.apache.hudi.common.util.ValidationUtils;
import org.apache.hudi.common.util.VisibleForTesting;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.config.HoodieCompactionConfig;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.exception.HoodieCompactionException;
import org.apache.hudi.exception.HoodieNotSupportedException;
import org.apache.hudi.table.HoodieTable;
import org.apache.hudi.table.action.BaseTableServicePlanActionExecutor;
import org.apache.hudi.table.action.compact.plan.generators.BaseHoodieCompactionPlanGenerator;
import org.apache.hudi.table.action.compact.plan.generators.HoodieLogCompactionPlanGenerator;

import lombok.extern.slf4j.Slf4j;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

import static org.apache.hudi.common.table.timeline.InstantComparison.GREATER_THAN;
import static org.apache.hudi.common.table.timeline.InstantComparison.compareTimestamps;
import static org.apache.hudi.common.util.CollectionUtils.nonEmpty;
import static org.apache.hudi.common.util.ValidationUtils.checkArgument;

@Slf4j
public class ScheduleCompactionActionExecutor<T, I, K, O> extends BaseTableServicePlanActionExecutor<T, I, K, O, Option<HoodieCompactionPlan>> {
  private final WriteOperationType operationType;
  private final Option<Map<String, String>> extraMetadata;
  private BaseHoodieCompactionPlanGenerator planGenerator;

  public ScheduleCompactionActionExecutor(HoodieEngineContext context,
                                          HoodieWriteConfig config,
                                          HoodieTable<T, I, K, O> table,
                                          String instantTime,
                                          Option<Map<String, String>> extraMetadata,
                                          WriteOperationType operationType) {
    super(context, config, table, instantTime);
    this.extraMetadata = extraMetadata;
    this.operationType = operationType;
    checkArgument(operationType == WriteOperationType.COMPACT || operationType == WriteOperationType.LOG_COMPACT,
        "Only COMPACT and LOG_COMPACT is supported");
    if (operationType == WriteOperationType.LOG_COMPACT && config.shouldWriteUpdatesAsDeletesAndInserts()) {
      // Log compaction rewrites the logged deletes (inline delete blocks or native delete log files),
      // which breaks the delete-only, positionally consistent log layout this mode maintains
      throw new HoodieNotSupportedException("Log compaction is not supported when "
          + HoodieWriteConfig.WRITE_UPDATES_AS_DELETES_AND_INSERTS.key() + " is enabled");
    }
    initPlanGenerator(context, config, table);
  }

  private void initPlanGenerator(HoodieEngineContext context, HoodieWriteConfig config, HoodieTable<T, I, K, O> table) {
    if (WriteOperationType.COMPACT.equals(operationType)) {
      String planGeneratorClass = ConfigUtils.getStringWithAltKeys(config.getProps(), HoodieCompactionConfig.COMPACTION_PLAN_GENERATOR, true);
      planGenerator = createCompactionPlanGenerator(planGeneratorClass, table, context, config);
    } else {
      planGenerator = new HoodieLogCompactionPlanGenerator(table, context, config, this);
    }
  }

  @Override
  public Option<HoodieCompactionPlan> execute() {
    ValidationUtils.checkArgument(this.table.getMetaClient().getTableType() == HoodieTableType.MERGE_ON_READ,
        "Can only compact table of type " + HoodieTableType.MERGE_ON_READ + " and not "
            + this.table.getMetaClient().getTableType().name());
    if (!table.getMetaClient().getTableConfig().getTableVersion().greaterThanOrEquals(HoodieTableVersion.EIGHT)
        && !config.getWriteConcurrencyMode().supportsMultiWriter()
        && !config.getFailedWritesCleanPolicy().isLazy()) {
      // TODO(yihua): this validation is removed for Java client used by kafka-connect.  Need to revisit this.
      if (config.getEngineType() == EngineType.SPARK) {
        // if there are inflight writes, their instantTime must not be less than that of compaction instant time
        Option<HoodieInstant> earliestInflightOpt = table.getActiveTimeline().getCommitsTimeline().filterPendingExcludingCompactionAndLogCompaction().firstInstant();
        if (earliestInflightOpt.isPresent() && !compareTimestamps(earliestInflightOpt.get().requestedTime(), GREATER_THAN, instantTime)) {
          log.info("Earliest write inflight instant time must be later than compaction time. Earliest :{}, Compaction scheduled at {}. Hence skipping to schedule compaction",
              earliestInflightOpt.get(), instantTime);
          return Option.empty();
        }
      }
    }
    if (config.shouldWriteUpdatesAsDeletesAndInserts()) {
      // A delta commit started before this compaction tombstones rows the plan misses, so the compacted base
      // file would keep them under a later instant than the new copies, while this write mode treats the copy
      // with the latest base file instant as the live one: the next update of such a key would delete the
      // dead copy and leave the live one next to the new version
      Option<HoodieInstant> earliestPendingDeltaCommit = table.getActiveTimeline().getDeltaCommitTimeline().filterInflightsAndRequested().firstInstant();
      if (earliestPendingDeltaCommit.isPresent() && !compareTimestamps(earliestPendingDeltaCommit.get().requestedTime(), GREATER_THAN, instantTime)) {
        log.info("Skipping to schedule compaction at {} since delta commit {} started earlier and is pending", instantTime, earliestPendingDeltaCommit.get());
        return Option.empty();
      }
    }

    HoodieCompactionPlan plan = scheduleCompaction();
    Option<HoodieCompactionPlan> option = Option.empty();
    if (plan != null && nonEmpty(plan.getOperations())) {
      mergeExtraMetadata(plan, extraMetadata);
      if (operationType.equals(WriteOperationType.COMPACT)) {
        HoodieInstant compactionInstant = instantGenerator.createNewInstant(HoodieInstant.State.REQUESTED,
            HoodieTimeline.COMPACTION_ACTION, instantTime);
        table.getActiveTimeline().saveToCompactionRequested(compactionInstant, plan);
      } else {
        HoodieInstant logCompactionInstant = instantGenerator.createNewInstant(HoodieInstant.State.REQUESTED,
            HoodieTimeline.LOG_COMPACTION_ACTION, instantTime);
        table.getActiveTimeline().saveToLogCompactionRequested(logCompactionInstant, plan);
      }
      option = Option.of(plan);
    }

    return option;
  }

  /**
   * Adds the caller-provided extra metadata to the plan without discarding what the plan
   * generator already recorded there. Those entries carry state only the generator can
   * reconstruct, so they take precedence on a key collision; every other caller entry is kept.
   */
  @VisibleForTesting
  static void mergeExtraMetadata(HoodieCompactionPlan plan, Option<Map<String, String>> extraMetadata) {
    if (!extraMetadata.isPresent()) {
      return;
    }
    Map<String, String> merged = new HashMap<>(extraMetadata.get());
    if (plan.getExtraMetadata() != null) {
      merged.putAll(plan.getExtraMetadata());
    }
    plan.setExtraMetadata(merged);
  }

  @Nullable
  private HoodieCompactionPlan scheduleCompaction() {
    log.info("Checking if compaction needs to be run on {}", config.getBasePath());
    // judge if we need to compact according to num delta commits and time elapsed
    boolean compactable = needCompact(config.getInlineCompactTriggerStrategy());
    if (compactable) {
      log.info("Generating compaction plan for merge on read table {}", config.getBasePath());
      try {
        context.setJobStatus(this.getClass().getSimpleName(), "Compaction: generating compaction plan");
        return planGenerator.generateCompactionPlan(instantTime);
      } catch (IOException e) {
        throw new HoodieCompactionException("Could not schedule compaction " + config.getBasePath(), e);
      }
    }
    return new HoodieCompactionPlan();
  }

  private Option<Pair<Integer, String>> getLatestDeltaCommitInfoSinceCompaction() {
    Option<Pair<HoodieTimeline, HoodieInstant>> deltaCommitsInfo =
        CompactionUtils.getCompletedDeltaCommitsSinceLatestCompaction(table.getActiveTimeline());
    if (deltaCommitsInfo.isPresent()) {
      return Option.of(Pair.of(
          deltaCommitsInfo.get().getLeft().countInstants(),
          deltaCommitsInfo.get().getRight().requestedTime()));
    }
    return Option.empty();
  }

  private Option<Pair<Integer, String>> getLatestDeltaCommitInfoSinceLastCompactionRequest() {
    Option<Pair<HoodieTimeline, HoodieInstant>> deltaCommitsInfo =
          CompactionUtils.getDeltaCommitsSinceLatestCompactionRequest(table.getActiveTimeline());
    if (deltaCommitsInfo.isPresent()) {
      return Option.of(Pair.of(
            deltaCommitsInfo.get().getLeft().countInstants(),
            deltaCommitsInfo.get().getRight().requestedTime()));
    }
    return Option.empty();
  }

  private Option<Pair<Integer, String>> getLatestDeltaCommitInfoSinceLogCompaction() {
    HoodieActiveTimeline rawActiveTimeline = table.getMetaClient().getTableFormat()
        .getTimelineFactory().createActiveTimeline(table.getMetaClient(), false);
    Option<Pair<HoodieTimeline, HoodieInstant>> deltaCommitsInfo =
        CompactionUtils.getDeltaCommitsSinceLatestCompletedLogCompaction(
            table.getActiveTimeline().getDeltaCommitTimeline(), rawActiveTimeline);
    if (deltaCommitsInfo.isPresent()) {
      return Option.of(Pair.of(
          deltaCommitsInfo.get().getLeft().countInstants(),
          deltaCommitsInfo.get().getRight().requestedTime()));
    }
    return Option.empty();
  }

  /**
   * Number of delta commits the trigger counts when empty delta commits are ignored. Once the total, empty ones included,
   * reaches {@link HoodieWriteConfig#getInlineCompactMaxTotalDeltaCommits()}, every delta commit counts again so that log
   * files and the active timeline stay bounded.
   */
  @VisibleForTesting
  int countDeltaCommitsForTrigger(HoodieTimeline deltaCommits) {
    int totalDeltaCommits = deltaCommits.countInstants();
    if (totalDeltaCommits >= config.getInlineCompactMaxTotalDeltaCommits()) {
      log.info("{} delta commits since the last compaction reached the cap of {}; counting empty delta commits too.",
          totalDeltaCommits, config.getInlineCompactMaxTotalDeltaCommits());
      return totalDeltaCommits;
    }
    // The trigger only compares against max.delta.commits, so stop reading commit metadata once that many are found.
    int nonEmptyDeltaCommits = CompactionUtils.countNonEmptyDeltaCommits(
        table.getMetaClient(), deltaCommits, config.getInlineCompactDeltaCommitMax());
    log.info("{} of {} delta commits since the last compaction wrote files (counted up to {}); empty delta commits are not counted.",
        nonEmptyDeltaCommits, totalDeltaCommits, config.getInlineCompactDeltaCommitMax());
    return nonEmptyDeltaCommits;
  }

  @VisibleForTesting
  boolean needCompact(CompactionTriggerStrategy compactionTriggerStrategy) {
    boolean compactable;
    // get deltaCommitsSinceLastCompaction and lastCompactionTs
    Option<Pair<Integer, String>> latestDeltaCommitInfoSinceCompactOption = getLatestDeltaCommitInfoSinceCompaction();
    if (!latestDeltaCommitInfoSinceCompactOption.isPresent()) {
      return false;
    }
    Pair<Integer, String> latestDeltaCommitInfoSinceCompact = latestDeltaCommitInfoSinceCompactOption.get();
    if (WriteOperationType.LOG_COMPACT.equals(operationType)) {
      return needLogCompact(latestDeltaCommitInfoSinceCompact);
    }
    if (config.isCompactionIgnoreEmptyCommits()) {
      latestDeltaCommitInfoSinceCompact = Pair.of(
          countDeltaCommitsForTrigger(CompactionUtils.getCompletedDeltaCommitsSinceLatestCompaction(table.getActiveTimeline()).get().getLeft()),
          latestDeltaCommitInfoSinceCompact.getRight());
    }
    int inlineCompactDeltaCommitMax = config.getInlineCompactDeltaCommitMax();
    int inlineCompactDeltaSecondsMax = config.getInlineCompactDeltaSecondsMax();
    switch (compactionTriggerStrategy) {
      case NUM_COMMITS:
        compactable = inlineCompactDeltaCommitMax <= latestDeltaCommitInfoSinceCompact.getLeft();
        if (compactable) {
          log.info("The delta commits >= {}, trigger compaction scheduler.", inlineCompactDeltaCommitMax);
        }
        break;
      case NUM_COMMITS_AFTER_LAST_REQUEST:
        latestDeltaCommitInfoSinceCompactOption = getLatestDeltaCommitInfoSinceLastCompactionRequest();

        if (!latestDeltaCommitInfoSinceCompactOption.isPresent()) {
          return false;
        }
        latestDeltaCommitInfoSinceCompact = latestDeltaCommitInfoSinceCompactOption.get();
        if (config.isCompactionIgnoreEmptyCommits()) {
          latestDeltaCommitInfoSinceCompact = Pair.of(
              countDeltaCommitsForTrigger(CompactionUtils.getDeltaCommitsSinceLatestCompactionRequest(table.getActiveTimeline()).get().getLeft()),
              latestDeltaCommitInfoSinceCompact.getRight());
        }
        compactable = inlineCompactDeltaCommitMax <= latestDeltaCommitInfoSinceCompact.getLeft();
        if (compactable) {
          log.info("The delta commits >= {} since the last compaction request, trigger compaction scheduler.", inlineCompactDeltaCommitMax);
        }
        break;
      case TIME_ELAPSED:
        compactable = inlineCompactDeltaSecondsMax <= parsedToSeconds(instantTime) - parsedToSeconds(latestDeltaCommitInfoSinceCompact.getRight());
        if (compactable) {
          log.info("The elapsed time >={}s, trigger compaction scheduler.", inlineCompactDeltaSecondsMax);
        }
        break;
      case NUM_OR_TIME:
        compactable = inlineCompactDeltaCommitMax <= latestDeltaCommitInfoSinceCompact.getLeft()
            || inlineCompactDeltaSecondsMax <= parsedToSeconds(instantTime) - parsedToSeconds(latestDeltaCommitInfoSinceCompact.getRight());
        if (compactable) {
          log.info("The delta commits >= {} or elapsed_time >={}s, trigger compaction scheduler.", inlineCompactDeltaCommitMax,
              inlineCompactDeltaSecondsMax);
        }
        break;
      case NUM_AND_TIME:
        compactable = inlineCompactDeltaCommitMax <= latestDeltaCommitInfoSinceCompact.getLeft()
            && inlineCompactDeltaSecondsMax <= parsedToSeconds(instantTime) - parsedToSeconds(latestDeltaCommitInfoSinceCompact.getRight());
        if (compactable) {
          log.info("The delta commits >= {} and elapsed_time >={}s, trigger compaction scheduler.", inlineCompactDeltaCommitMax,
              inlineCompactDeltaSecondsMax);
        }
        break;
      default:
        throw new HoodieCompactionException("Unsupported compaction trigger strategy: " + config.getInlineCompactTriggerStrategy());
    }
    return compactable;
  }

  /**
   * Determines whether log compaction should be scheduled based on the number of delta commits
   * since the last compaction and the last log compaction, compared against the
   * {@code hoodie.log.compaction.blocks.threshold} config.
   */
  private boolean needLogCompact(Pair<Integer, String> latestDeltaCommitInfoSinceCompact) {
    Option<Pair<Integer, String>> latestDeltaCommitInfoSinceLogCompactOption = getLatestDeltaCommitInfoSinceLogCompaction();
    int numDeltaCommitsSinceLatestCompaction = latestDeltaCommitInfoSinceCompact.getLeft();
    int numDeltaCommitsSinceLatestLogCompaction = latestDeltaCommitInfoSinceLogCompactOption.isPresent()
        ? latestDeltaCommitInfoSinceLogCompactOption.get().getLeft()
        : 0;

    int numDeltaCommitsSince = Math.min(numDeltaCommitsSinceLatestCompaction, numDeltaCommitsSinceLatestLogCompaction);
    boolean shouldLogCompact = numDeltaCommitsSince >= config.getLogCompactionBlocksThreshold();
    if (shouldLogCompact) {
      log.info("There have been {} delta commits since last compaction or log compaction, triggering log compaction.", numDeltaCommitsSince);
    }
    return shouldLogCompact;
  }

  private Long parsedToSeconds(String time) {
    return TimelineUtils.parseDateFromInstantTimeSafely(time).orElseThrow(() -> new HoodieCompactionException("Failed to parse timestamp " + time))
            .getTime() / 1000;
  }

  private BaseHoodieCompactionPlanGenerator createCompactionPlanGenerator(String planGeneratorClass, HoodieTable table, HoodieEngineContext context, HoodieWriteConfig config) {
    return (BaseHoodieCompactionPlanGenerator) ReflectionUtils.loadClass(planGeneratorClass,
        new Class<?>[] {HoodieTable.class, HoodieEngineContext.class, HoodieWriteConfig.class, BaseTableServicePlanActionExecutor.class}, table, context, config, this);
  }
}
