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

package org.apache.hudi.source;

import org.apache.hudi.common.function.SerializableSupplier;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.ValidationUtils;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.source.enumerator.HoodieContinuousSplitEnumerator;
import org.apache.hudi.source.enumerator.HoodieEnumeratorStateSerializer;
import org.apache.hudi.source.enumerator.HoodieSplitEnumeratorState;
import org.apache.hudi.source.enumerator.HoodieStaticSplitEnumerator;
import org.apache.hudi.source.reader.CommitBoundaryWatermarkEmitter;
import org.apache.hudi.source.reader.HoodieRecordEmitter;
import org.apache.hudi.source.reader.HoodieRecordWithPosition;
import org.apache.hudi.source.reader.HoodieSourceReader;
import org.apache.hudi.source.reader.function.SplitReaderFunction;
import org.apache.hudi.source.split.DefaultHoodieSplitDiscover;
import org.apache.hudi.source.split.DefaultHoodieSplitProvider;
import org.apache.hudi.source.split.GlobalHoodieSplitProvider;
import org.apache.hudi.source.split.HoodieContinuousSplitDiscover;
import org.apache.hudi.source.split.HoodieSourceSplit;
import org.apache.hudi.source.split.HoodieSourceSplitComparator;
import org.apache.hudi.source.split.HoodieSourceSplitSerializer;
import org.apache.hudi.source.split.HoodieSourceSplitState;
import org.apache.hudi.source.split.HoodieSplitProvider;
import org.apache.hudi.source.split.SerializableComparator;
import org.apache.hudi.source.split.assign.HoodieSplitAssigner;
import org.apache.hudi.source.split.assign.HoodieSplitAssigners;
import org.apache.hudi.util.FileIndexReader;

import lombok.extern.slf4j.Slf4j;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.source.reader.RecordEmitter;
import org.apache.flink.core.fs.Path;
import org.apache.flink.core.io.SimpleVersionedSerializer;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

/**
 * Hudi Flink Source V2 implementation for Flink streaming and batch reads.
 *
 * <p>This source supports both bounded (batch) and unbounded (streaming) modes
 * based on the configuration. It uses Flink's new Source API @see FLIP-27 to
 * provide efficient reading of Hudi tables.
 *
 * <p>Bounded reads of base-file only splits can emit event-time watermarks at commit boundaries:
 * pass a {@link WatermarkStrategy} to the constructor and {@link WatermarkStrategy#noWatermarks()}
 * to {@code StreamExecutionEnvironment#fromSource}, see {@link CommitBoundaryWatermarkEmitter}.
 *
 * @param <T> the record type to emit
 */
@Slf4j
public class HoodieSource<T> extends FileIndexReader implements Source<T, HoodieSourceSplit, HoodieSplitEnumeratorState> {
  private final HoodieScanContext scanContext;
  private final SerializableSupplier<SplitReaderFunction<T>> readerFunctionSupplier;
  private final SerializableComparator<HoodieSourceSplit> splitComparator;
  private final HoodieTableMetaClient metaClient;
  private final HoodieRecordEmitter<T> recordEmitter;
  @Nullable
  private final WatermarkStrategy<T> watermarkStrategy;
  private final String tableName;

  public HoodieSource(
      HoodieScanContext scanContext,
      SerializableSupplier<SplitReaderFunction<T>> readerFunctionSupplier,
      SerializableComparator<HoodieSourceSplit> splitComparator,
      @Nullable HoodieTableMetaClient metaClient,
      HoodieRecordEmitter<T> recordEmitter) {
    this(scanContext, readerFunctionSupplier, splitComparator, metaClient, recordEmitter, null);
  }

  /**
   * Creates a source that, when {@code watermarkStrategy} is set, assigns event timestamps and
   * emits watermarks itself, advancing them only at commit boundaries.
   *
   * <p>Requires a bounded read whose splits are base-file only (a copy-on-write table, or a
   * read-optimized query), without CDC, ordered by {@link HoodieSourceSplitComparator}. Pass
   * {@link WatermarkStrategy#noWatermarks()} to {@code fromSource}: a real strategy there would
   * advance the watermark with every record. Watermarks emitted by a source are ignored in
   * {@code BATCH} runtime mode, so the job must run in {@code STREAMING} mode. Watermark alignment
   * is not supported. The generator receives one periodic callback per eligible commit boundary,
   * independent of the job's auto-watermark interval.
   *
   * @param watermarkStrategy the strategy whose timestamp assigner and watermark generator run in
   *                          each reader, or null to emit no watermarks other than {@code MAX} at
   *                          end of input
   */
  public HoodieSource(
      HoodieScanContext scanContext,
      SerializableSupplier<SplitReaderFunction<T>> readerFunctionSupplier,
      SerializableComparator<HoodieSourceSplit> splitComparator,
      @Nullable HoodieTableMetaClient metaClient,
      HoodieRecordEmitter<T> recordEmitter,
      @Nullable WatermarkStrategy<T> watermarkStrategy) {
    ValidationUtils.checkArgument(scanContext != null, "scanContext can't be null.");
    ValidationUtils.checkArgument(readerFunctionSupplier != null, "readerFunctionSupplier can't be null.");
    ValidationUtils.checkArgument(splitComparator != null, "splitComparator can't be null.");
    ValidationUtils.checkArgument(scanContext.isStreaming() || metaClient != null, "Bounded reads require a meta client.");
    ValidationUtils.checkArgument(recordEmitter != null, "recordEmitter can't be null.");
    if (watermarkStrategy != null) {
      validateCommitBoundaryWatermarks(scanContext, splitComparator, metaClient, watermarkStrategy);
    }

    this.scanContext = scanContext;
    this.readerFunctionSupplier = readerFunctionSupplier;
    this.splitComparator = splitComparator;
    this.metaClient = metaClient;
    this.recordEmitter = recordEmitter;
    this.watermarkStrategy = watermarkStrategy;
    this.tableName = metaClient == null
        ? scanContext.getConf().get(FlinkOptions.TABLE_NAME)
        : metaClient.getTableConfig().getTableName();
  }

  @Override
  public Boundedness getBoundedness() {
    return scanContext.isStreaming() ? Boundedness.CONTINUOUS_UNBOUNDED : Boundedness.BOUNDED;
  }

  @Override
  public SplitEnumerator<HoodieSourceSplit, HoodieSplitEnumeratorState> createEnumerator(SplitEnumeratorContext<HoodieSourceSplit> enumContext) throws Exception {
    return createEnumerator(enumContext, null);
  }

  @Override
  public SplitEnumerator<HoodieSourceSplit, HoodieSplitEnumeratorState> restoreEnumerator(SplitEnumeratorContext<HoodieSourceSplit> enumContext, HoodieSplitEnumeratorState enumeratorState)
      throws Exception {
    return createEnumerator(enumContext, enumeratorState);
  }

  @Override
  public SimpleVersionedSerializer<HoodieSourceSplit> getSplitSerializer() {
    return new HoodieSourceSplitSerializer();
  }

  @Override
  public SimpleVersionedSerializer<HoodieSplitEnumeratorState> getEnumeratorCheckpointSerializer() {
    return new HoodieEnumeratorStateSerializer();
  }

  @Override
  public SourceReader<T, HoodieSourceSplit> createReader(SourceReaderContext readerContext) throws Exception {
    RecordEmitter<HoodieRecordWithPosition<T>, T, HoodieSourceSplit> emitter = watermarkStrategy == null
        ? recordEmitter : CommitBoundaryWatermarkEmitter.create(recordEmitter, watermarkStrategy, readerContext.metricGroup());
    return new HoodieSourceReader<>(tableName, emitter, scanContext, readerContext, readerFunctionSupplier, splitComparator);
  }

  /**
   * Checks the conditions under which every reader sees splits in commit order and every split
   * holds the records of one commit only.
   */
  private static void validateCommitBoundaryWatermarks(
      HoodieScanContext scanContext,
      SerializableComparator<HoodieSourceSplit> splitComparator,
      HoodieTableMetaClient metaClient,
      WatermarkStrategy<?> watermarkStrategy) {
    // Flink takes the alignment parameters from the strategy passed to fromSource, not from this one.
    ValidationUtils.checkArgument(!watermarkStrategy.getAlignmentParameters().isEnabled(),
        "Commit boundary watermarks do not support watermark alignment.");
    ValidationUtils.checkArgument(!scanContext.isStreaming(),
        "Commit boundary watermarks support bounded reads only.");
    ValidationUtils.checkArgument(!scanContext.isCdcEnabled(),
        "Commit boundary watermarks do not support CDC reads.");
    // The bounded split pool always sorts by HoodieSourceSplitComparator; the comparator passed in
    // orders the splits a reader holds, e.g. after a restore, and must agree with it.
    ValidationUtils.checkArgument(splitComparator.getClass() == HoodieSourceSplitComparator.class,
        () -> "Commit boundary watermarks require splits ordered by "
            + HoodieSourceSplitComparator.class.getSimpleName() + ", got " + splitComparator.getClass().getName());
    // Bounded reads have a meta client, checked by the constructor. Its table type decides, not the
    // table.type option: incremental reads take log files according to the meta client, and a
    // DataStream caller can leave the option at its copy-on-write default for a merge-on-read table.
    HoodieTableType tableType = metaClient.getTableType();
    String queryType = scanContext.getConf().get(FlinkOptions.QUERY_TYPE);
    boolean baseFileOnly = FlinkOptions.QUERY_TYPE_READ_OPTIMIZED.equals(queryType)
        || tableType == HoodieTableType.COPY_ON_WRITE;
    ValidationUtils.checkArgument(baseFileOnly,
        () -> "Commit boundary watermarks support base-file only reads (copy-on-write tables or the "
            + FlinkOptions.QUERY_TYPE_READ_OPTIMIZED + " query type), got table type "
            + tableType + " and query type " + queryType + ".");
  }

  private SplitEnumerator<HoodieSourceSplit, HoodieSplitEnumeratorState> createEnumerator(
      SplitEnumeratorContext<HoodieSourceSplit> enumContext,
      @Nullable HoodieSplitEnumeratorState enumeratorState) {
    final boolean streaming = scanContext.isStreaming();

    // Streaming keeps per-subtask assignment (DefaultHoodieSplitProvider) so that a file id's
    // successive incremental splits stay affine to one reader. Bounded reads instead use a shared
    // work-stealing pool: the full split set is known up front and each split is independent and
    // order-free (one split per file group, no cross-commit continuation), so any reader can read
    // any split. Serving from one pool keeps every reader busy until it is drained, which removes
    // the straggler tail that count-balanced, non-stealing assignment produces.
    HoodieSplitProvider splitProvider;
    if (streaming) {
      HoodieSplitAssigner splitAssigner = HoodieSplitAssigners.createHoodieSplitAssigner(
          scanContext.getConf(), enumContext.currentParallelism());
      splitProvider = new DefaultHoodieSplitProvider(splitAssigner);
    } else {
      // Commit boundary watermarks need splits handed back by a failed reader to stay with its
      // subtask; other bounded reads let any reader take them.
      splitProvider = new GlobalHoodieSplitProvider(watermarkStrategy != null);
    }

    if (enumeratorState != null) {
      log.info(
          "Hoodie source restored {} splits from state for table {}",
          enumeratorState.getPendingSplitStates().size(), tableName);
      List<HoodieSourceSplit> pendingSplits =
          enumeratorState.getPendingSplitStates().stream().map(HoodieSourceSplitState::getSplit).collect(Collectors.toList());
      splitProvider.onDiscoveredSplits(pendingSplits);
    }

    if (streaming) {
      HoodieContinuousSplitDiscover discover = new DefaultHoodieSplitDiscover(
          scanContext);

      return new HoodieContinuousSplitEnumerator(
              tableName, enumContext, splitProvider, discover, scanContext,
              enumeratorState == null ? Option.empty() : Option.of(enumeratorState));
    } else {
      HoodieStaticSplitEnumerator enumerator = new HoodieStaticSplitEnumerator(
          tableName, enumContext, splitProvider, scanContext, enumeratorState != null);
      if (enumeratorState == null) {
        List<HoodieSourceSplit> splits = createBatchHoodieSplits();
        if (!splits.isEmpty()) {
          enumerator.addDiscoveredSplits(splits, scanContext.captureReaderTableState(metaClient));
        }
      }
      return enumerator;
    }
  }

  @VisibleForTesting
  List<HoodieSourceSplit> createBatchHoodieSplits() {
    final Configuration flinkConf = this.scanContext.getConf();
    final String queryType = flinkConf.get(FlinkOptions.QUERY_TYPE);
    switch (queryType) {
      case FlinkOptions.QUERY_TYPE_SNAPSHOT:
        final HoodieTableType tableType = HoodieTableType.valueOf(flinkConf.get(FlinkOptions.TABLE_TYPE));
        switch (tableType) {
          case MERGE_ON_READ:
            List<HoodieSourceSplit> splits = buildHoodieSplits(metaClient, flinkConf);
            if (splits.isEmpty()) {
              // When there is no input splits, just return an empty source.
              log.info("No input splits generate for MERGE_ON_READ input format. Returning empty collection");
            }
            return splits;
          case COPY_ON_WRITE:
            return baseFileOnlyHoodieSourceSplits(metaClient, scanContext.getPath(), flinkConf.get(FlinkOptions.MERGE_TYPE));
          default:
            throw new HoodieException("Unexpected table type: " + flinkConf.get(FlinkOptions.TABLE_TYPE));
        }
      case FlinkOptions.QUERY_TYPE_READ_OPTIMIZED:
        return baseFileOnlyHoodieSourceSplits(metaClient, scanContext.getPath(), flinkConf.get(FlinkOptions.MERGE_TYPE));
      case FlinkOptions.QUERY_TYPE_INCREMENTAL:
        IncrementalInputSplits incrementalInputSplits = IncrementalInputSplits.builder()
            .conf(scanContext.getConf())
            .path(new Path(scanContext.getPath().toUri()))
            .rowType(scanContext.getRowType())
            .maxCompactionMemoryInBytes(scanContext.getMaxCompactionMemoryInBytes())
            .skipCompaction(scanContext.isSkipCompaction())
            .skipClustering(scanContext.isSkipClustering())
            .partitionPruner(scanContext.getPartitionPruner())
            .skipInsertOverwrite(scanContext.isSkipInsertOverwrite()).build();
        return new ArrayList<>(incrementalInputSplits.batchHoodieSourceSplits(metaClient, scanContext.isCdcEnabled()).getSplits());
      default:
        throw new HoodieException("Unsupported query type: " + queryType);
    }
  }

  @Override
  protected FileIndex buildFileIndex() {
    return FileIndex.builder()
        .path(scanContext.getPath())
        .conf(this.scanContext.getConf())
        .rowType(scanContext.getRowType())
        .metaClient(metaClient)
        .columnStatsProbe(scanContext.getColumnStatsProbe())
        .partitionPruner(scanContext.getPartitionPruner())
        .partitionBucketIdFunc(scanContext.getPartitionBucketIdFunc())
        .build();
  }
}
