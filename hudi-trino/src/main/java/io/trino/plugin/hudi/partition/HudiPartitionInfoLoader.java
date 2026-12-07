/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.plugin.hudi.partition;

import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.log.Logger;
import io.trino.plugin.hive.HivePartitionKey;
import io.trino.plugin.hive.util.AsyncQueue;
import io.trino.plugin.hive.util.ResumableTask;
import io.trino.plugin.hive.util.ResumableTask.TaskStatus;
import io.trino.plugin.hudi.query.HudiDirectoryLister;
import io.trino.plugin.hudi.split.HudiSplitFactory;
import io.trino.spi.connector.ConnectorSplit;
import org.apache.hudi.common.model.FileSlice;

import java.util.Deque;
import java.util.Iterator;
import java.util.List;
import java.util.function.BooleanSupplier;

import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static java.util.Collections.emptyIterator;

public class HudiPartitionInfoLoader
        implements ResumableTask
{
    private static final Logger log = Logger.get(HudiPartitionInfoLoader.class);

    private final HudiDirectoryLister hudiDirectoryLister;
    private final HudiSplitFactory hudiSplitFactory;
    private final AsyncQueue<ConnectorSplit> asyncQueue;
    private final Deque<HiveHudiPartitionInfo> partitionQueue;
    private final String commitTime;
    private final boolean useIndex;
    private final Deque<Iterator<ConnectorSplit>> splitIterators;

    private final BooleanSupplier stopped;

    /**
     * Creates a new split loader.
     *
     * @param hudiDirectoryLister Service for listing files in a partition.
     * @param commitTime The latest Hudi commit time for snapshot isolation.
     * @param hudiSplitFactory Factory to generate {@link ConnectorSplit}s.
     * @param asyncQueue The output queue to send generated splits to.
     * @param partitionQueue The input queue of partitions to process.
     * @param useIndex Whether to use the metadata index for file listing.
     * @param splitIterators A deque, private to this worker, used to store
     * partially processed split iterators. This allows the task to save
     * its state when yielding (e.g., when the asyncQueue is full) and
     * resume processing from the same point.
     * @param stopped Shared cancellation or failure signal for all workers.
     */
    public HudiPartitionInfoLoader(
            HudiDirectoryLister hudiDirectoryLister,
            String commitTime,
            HudiSplitFactory hudiSplitFactory,
            AsyncQueue<ConnectorSplit> asyncQueue,
            Deque<HiveHudiPartitionInfo> partitionQueue,
            boolean useIndex,
            Deque<Iterator<ConnectorSplit>> splitIterators,
            BooleanSupplier stopped)
    {
        this.hudiDirectoryLister = hudiDirectoryLister;
        this.commitTime = commitTime;
        this.hudiSplitFactory = hudiSplitFactory;
        this.asyncQueue = asyncQueue;
        this.partitionQueue = partitionQueue;
        this.useIndex = useIndex;
        this.splitIterators = splitIterators;
        this.stopped = stopped;
    }

    @Override
    public TaskStatus process()
    {
        while (!stopped.getAsBoolean() && (!partitionQueue.isEmpty() || !splitIterators.isEmpty())) {
            try {
                ListenableFuture<Void> future = loadSplits();
                if (!future.isDone()) {
                    return TaskStatus.continueOn(future);
                }
            }
            catch (Exception e) {
                throw new RuntimeException("Error loading splits", e);
            }
        }

        splitIterators.clear();
        return TaskStatus.finished();
    }

    private ListenableFuture<Void> loadSplits()
    {
        Iterator<ConnectorSplit> splits = splitIterators.poll();
        if (splits == null) {
            HiveHudiPartitionInfo partition = partitionQueue.poll();
            if (partition == null) {
                return immediateVoidFuture();
            }
            splits = generateSplitsFromPartition(partition);
        }

        while (!stopped.getAsBoolean() && splits.hasNext()) {
            ConnectorSplit split = splits.next();
            ListenableFuture<Void> future = asyncQueue.offer(split);
            if (!future.isDone()) {
                log.debug("AsyncQueue is full, yielding split loader task");
                splitIterators.addFirst(splits);
                return future;
            }
        }

        return immediateVoidFuture();
    }

    private Iterator<ConnectorSplit> generateSplitsFromPartition(HiveHudiPartitionInfo hudiPartitionInfo)
    {
        if (stopped.getAsBoolean()) {
            return emptyIterator();
        }
        List<HivePartitionKey> partitionKeys = hudiPartitionInfo.getHivePartitionKeys();
        if (stopped.getAsBoolean()) {
            return emptyIterator();
        }
        List<FileSlice> partitionFileSlices = hudiDirectoryLister.listStatus(hudiPartitionInfo, useIndex);
        return partitionFileSlices.stream()
                .flatMap(slice -> hudiSplitFactory.createSplits(partitionKeys, slice, this.commitTime).stream())
                .map(ConnectorSplit.class::cast)
                .iterator();
    }

}
