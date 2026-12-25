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
package io.trino.plugin.hudi;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.airlift.units.Duration;
import io.trino.metastore.Partition;
import io.trino.metastore.StorageFormat;
import io.trino.plugin.hive.HiveColumnHandle;
import io.trino.plugin.hive.HiveTransactionHandle;
import io.trino.plugin.hive.parquet.ParquetReaderConfig;
import io.trino.plugin.hive.util.AsyncQueue;
import io.trino.plugin.hive.util.ThrottledAsyncQueue;
import io.trino.plugin.hudi.partition.HudiPartitionInfo;
import io.trino.plugin.hudi.query.HudiDirectoryLister;
import io.trino.plugin.hudi.split.HudiBackgroundSplitLoader;
import io.trino.plugin.hudi.split.HudiSplitWeightProvider;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorSplit;
import io.trino.spi.connector.ConnectorSplitSource;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.DynamicFilterSnapshot;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.predicate.TupleDomain;
import io.trino.testing.TestingConnectorSession;
import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.util.Lazy;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static io.trino.testing.TestingConnectorSession.SESSION;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Timeout(10)
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
public class TestHudiSplitSource
{
    private static final SchemaTableName TABLE = new SchemaTableName("tests", "split_source_test");
    private static final Duration TIMEOUT = new Duration(10, SECONDS);
    private static final ConnectorSplit DUMMY_SPLIT = new ConnectorSplit() {};

    private final ExecutorService executor = Executors.newCachedThreadPool();
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();

    @AfterAll
    public void tearDown()
    {
        executor.shutdownNow();
        scheduler.shutdownNow();
    }

    @Test
    public void testNoneDynamicFilterTerminatesSource()
            throws Exception
    {
        AsyncQueue<ConnectorSplit> queue = new ThrottledAsyncQueue<>(100, 100, executor);
        CountDownLatch release = new CountDownLatch(1);
        scheduler.submit(() -> await(release));
        queue.offer(DUMMY_SPLIT);
        try (HudiSplitSource splitSource = new HudiSplitSource(queue, scheduler,
                (q, errorListener) -> createLoader(q, Lazy.eagerly(Map.of()), errorListener), TABLE, TIMEOUT)) {
            CompletableFuture<List<ConnectorSplit>> batch =
                    splitSource.getNextBatch(10, new DynamicFilterSnapshot(TupleDomain.none(), true));

            assertThat(batch).isCompletedWithValueMatching(List::isEmpty);
            assertThat(splitSource.isFinished()).isTrue();
        }
        finally {
            release.countDown();
        }
    }

    @Test
    public void testNonePredicateYieldsEmptySplitSource()
    {
        // A none() predicate must short-circuit before the metastore is consulted: the split manager would
        // otherwise hand it to computePartitionKeyFilter, which rejects a none() domain
        HudiSplitManager splitManager = new HudiSplitManager(
                (identity, transaction) -> {
                    throw new AssertionError("metastore must not be consulted for a none() predicate");
                },
                executor,
                scheduler);

        for (HudiTableHandle tableHandle : List.of(
                createTableHandle(TupleDomain.none(), TupleDomain.all()),
                createTableHandle(TupleDomain.all(), TupleDomain.none()))) {
            ConnectorSplitSource splitSource = splitManager.getSplits(
                    new HiveTransactionHandle(false), SESSION, tableHandle, ImmutableSet.of(), Constraint.alwaysTrue());

            assertThat(splitSource.isFinished()).isTrue();
            assertThat(splitSource.getNextBatch(10, new DynamicFilterSnapshot(TupleDomain.all(), false)).join()).isEmpty();
        }
    }

    @Test
    public void testLoaderFailureBlocksFinishedAndSurfaces()
            throws Exception
    {
        AsyncQueue<ConnectorSplit> queue = new ThrottledAsyncQueue<>(100, 100, executor);
        HudiSplitSource splitSource = new HudiSplitSource(
                queue,
                scheduler,
                (q, errorListener) -> createLoader(q, Lazy.lazily(() -> {
                    throw new RuntimeException("boom");
                }), errorListener),
                TABLE,
                TIMEOUT);
        awaitQueueFinished(queue);

        // The failed load finished the queue, but the source must not claim finished while the
        // failure is undelivered; the next batch is what surfaces it
        assertThat(splitSource.isFinished()).isFalse();
        CompletableFuture<List<ConnectorSplit>> batch =
                splitSource.getNextBatch(10, new DynamicFilterSnapshot(TupleDomain.all(), false));
        assertThatThrownBy(batch::join)
                .hasCauseInstanceOf(TrinoException.class)
                .hasMessageContaining("Failed to generate splits");
    }

    @Test
    public void testLoaderErrorSurfaces()
            throws Exception
    {
        ConnectorSession session = TestingConnectorSession.builder()
                .setPropertyMetadata(new HudiSessionProperties(new HudiConfig(), new ParquetReaderConfig()).getSessionProperties())
                .build();
        AsyncQueue<ConnectorSplit> queue = new ThrottledAsyncQueue<>(100, 100, executor);
        HudiSplitSource splitSource = new HudiSplitSource(
                queue,
                scheduler,
                (q, errorListener) -> Optional.of(new HudiBackgroundSplitLoader(
                        session,
                        createTableHandle(TupleDomain.all(), TupleDomain.all()),
                        new HudiDirectoryLister()
                        {
                            @Override
                            public List<FileSlice> listStatus(HudiPartitionInfo partitionInfo, boolean useIndex)
                            {
                                throw new AssertionError("no partition is expected to be listed");
                            }

                            @Override
                            public void close() {}
                        },
                        q,
                        executor,
                        HudiSplitWeightProvider.uniformStandardWeightProvider(),
                        Lazy.lazily(() -> {
                            throw new NoClassDefFoundError("io/airlift/compress/hadoop/HadoopInputStream");
                        }),
                        false,
                        Lazy.lazily(() -> {
                            throw new AssertionError("the metadata table is expected to stay unread");
                        }),
                        errorListener)),
                TABLE,
                TIMEOUT);
        awaitQueueFinished(queue);

        assertThat(splitSource.isFinished()).isFalse();
        CompletableFuture<List<ConnectorSplit>> batch =
                splitSource.getNextBatch(10, new DynamicFilterSnapshot(TupleDomain.all(), false));
        assertThatThrownBy(batch::join)
                .hasCauseInstanceOf(TrinoException.class)
                .hasRootCauseInstanceOf(NoClassDefFoundError.class);
    }

    @Test
    public void testLoaderFactoryErrorSurfaces()
            throws Exception
    {
        AsyncQueue<ConnectorSplit> queue = new ThrottledAsyncQueue<>(100, 100, executor);
        HudiSplitSource splitSource = new HudiSplitSource(queue, scheduler,
                (q, errorListener) -> {
                    throw new NoClassDefFoundError("io/airlift/compress/hadoop/HadoopInputStream");
                }, TABLE, TIMEOUT);
        awaitQueueFinished(queue);

        assertThat(splitSource.isFinished()).isFalse();
        CompletableFuture<List<ConnectorSplit>> batch =
                splitSource.getNextBatch(10, new DynamicFilterSnapshot(TupleDomain.all(), false));
        assertThatThrownBy(batch::join)
                .hasCauseInstanceOf(TrinoException.class)
                .hasRootCauseInstanceOf(NoClassDefFoundError.class);
    }

    @Test
    public void testCompletedLoaderFinishesNormally()
            throws Exception
    {
        AsyncQueue<ConnectorSplit> queue = new ThrottledAsyncQueue<>(100, 100, executor);
        HudiSplitSource splitSource = new HudiSplitSource(
                queue,
                scheduler,
                (q, errorListener) -> createLoader(q, Lazy.eagerly(Map.of()), errorListener),
                TABLE,
                TIMEOUT);
        awaitQueueFinished(queue);

        CompletableFuture<List<ConnectorSplit>> batch =
                splitSource.getNextBatch(10, new DynamicFilterSnapshot(TupleDomain.all(), false));
        assertThat(batch.join()).isEmpty();
        scheduler.submit(() -> {}).get(5, SECONDS);
        assertThat(splitSource.isFinished()).isTrue();
    }

    @Test
    public void testFailureReachesPendingBatch()
            throws Exception
    {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AsyncQueue<ConnectorSplit> queue = new ThrottledAsyncQueue<>(100, 100, executor);
        try (HudiSplitSource splitSource = new HudiSplitSource(queue, scheduler,
                (q, errorListener) -> createLoader(q, Lazy.lazily(() -> {
                    entered.countDown();
                    await(release);
                    throw new RuntimeException("late failure");
                }), errorListener), TABLE, TIMEOUT)) {
            assertThat(entered.await(5, SECONDS)).isTrue();
            CompletableFuture<List<ConnectorSplit>> batch =
                    splitSource.getNextBatch(10, new DynamicFilterSnapshot(TupleDomain.all(), false));
            assertThat(batch).isNotDone();
            release.countDown();
            assertThatThrownBy(() -> batch.get(5, SECONDS))
                    .hasCauseInstanceOf(TrinoException.class)
                    .hasRootCauseMessage("late failure");
            assertThat(splitSource.isFinished()).isFalse();
        }
        finally {
            release.countDown();
        }
    }

    @Test
    public void testRejectedStartDoesNotBuildLoader()
    {
        try (ScheduledExecutorService stoppedScheduler = Executors.newSingleThreadScheduledExecutor()) {
            stoppedScheduler.shutdown();
            AsyncQueue<ConnectorSplit> queue = new ThrottledAsyncQueue<>(100, 100, executor);
            AtomicInteger builds = new AtomicInteger();
            assertThatThrownBy(() -> new HudiSplitSource(queue, stoppedScheduler,
                    (q, errorListener) -> {
                        builds.incrementAndGet();
                        return createLoader(q, Lazy.eagerly(Map.of()), errorListener);
                    }, TABLE, TIMEOUT))
                    .isInstanceOf(RejectedExecutionException.class);
            assertThat(builds).hasValue(0);
        }
    }

    @Test
    public void testCloseBeforeStartDoesNotBuildLoader()
            throws Exception
    {
        CountDownLatch release = new CountDownLatch(1);
        scheduler.submit(() -> await(release));
        AsyncQueue<ConnectorSplit> queue = new ThrottledAsyncQueue<>(100, 100, executor);
        AtomicInteger builds = new AtomicInteger();
        HudiSplitSource splitSource = new HudiSplitSource(queue, scheduler,
                (q, errorListener) -> {
                    builds.incrementAndGet();
                    return createLoader(q, Lazy.eagerly(Map.of()), errorListener);
                }, TABLE, TIMEOUT);
        splitSource.close();
        release.countDown();
        scheduler.submit(() -> {}).get(5, SECONDS);

        assertThat(builds).hasValue(0);
        assertThat(splitSource.isFinished()).isTrue();
    }

    @Test
    public void testCloseWhileLoaderIsBuiltClosesItWithoutRunning()
            throws Exception
    {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AsyncQueue<ConnectorSplit> queue = new ThrottledAsyncQueue<>(100, 100, executor);
        TestingLister lister = new TestingLister();
        Lazy<Map<String, Partition>> partitions = Lazy.lazily(Map::of);
        try {
            HudiSplitSource splitSource = new HudiSplitSource(queue, scheduler,
                    (q, errorListener) -> {
                        entered.countDown();
                        await(release);
                        return createLoader(q, partitions, errorListener, lister);
                    }, TABLE, TIMEOUT);
            assertThat(entered.await(5, SECONDS)).isTrue();
            splitSource.close();
            assertThat(splitSource.isFinished()).isFalse();
            release.countDown();
            scheduler.submit(() -> {}).get(5, SECONDS);

            assertThat(partitions.isInitialized()).isFalse();
            assertThat(lister.closes).isEqualTo(1);
            assertThat(splitSource.isFinished()).isTrue();
        }
        finally {
            release.countDown();
        }
    }

    @Test
    public void testClosedSourceFinishesAfterRunningGenerator()
            throws Exception
    {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AsyncQueue<ConnectorSplit> queue = new ThrottledAsyncQueue<>(100, 100, executor);
        TestingLister lister = new TestingLister()
        {
            @Override
            public List<FileSlice> listStatus(HudiPartitionInfo partition, boolean useIndex)
            {
                entered.countDown();
                await(release);
                return List.of();
            }
        };
        Partition partition = Partition.builder()
                .setDatabaseName(TABLE.getSchemaName())
                .setTableName(TABLE.getTableName())
                .setColumns(List.of())
                .setValues(List.of())
                .withStorage(storage -> storage.setLocation("/test/path/partition").setStorageFormat(StorageFormat.NULL_STORAGE_FORMAT))
                .build();
        try {
            HudiSplitSource splitSource = new HudiSplitSource(queue, scheduler,
                    (q, errorListener) -> createLoader(q, Lazy.eagerly(Map.of("partition", partition)), errorListener, lister), TABLE, TIMEOUT);
            assertThat(entered.await(5, SECONDS)).isTrue();
            // The loader task returns once the generator is submitted
            scheduler.submit(() -> {}).get(5, SECONDS);
            splitSource.close();

            assertThat(queue.isFinished()).isTrue();
            assertThat(splitSource.isFinished()).isFalse();
            assertThat(lister.closes).isZero();

            release.countDown();
            for (int i = 0; i < 500 && !splitSource.isFinished(); i++) {
                Thread.sleep(10);
            }
            assertThat(splitSource.isFinished()).isTrue();
            assertThat(lister.closes).isEqualTo(1);
        }
        finally {
            release.countDown();
        }
    }

    @Test
    public void testCloseCancelsStartedLoader()
            throws Exception
    {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AsyncQueue<ConnectorSplit> queue = new ThrottledAsyncQueue<>(100, 100, executor);
        TestingLister lister = new TestingLister();
        try {
            HudiSplitSource splitSource = new HudiSplitSource(queue, scheduler,
                    (q, errorListener) -> createLoader(q, Lazy.lazily(() -> {
                        entered.countDown();
                        await(release);
                        throw new RuntimeException("failure after close");
                    }), errorListener, lister), TABLE, TIMEOUT);
            assertThat(entered.await(5, SECONDS)).isTrue();
            splitSource.close();
            release.countDown();
            scheduler.submit(() -> {}).get(5, SECONDS);

            assertThat(splitSource.isFinished()).isTrue();
            assertThat(lister.closes).isEqualTo(1);
        }
        finally {
            release.countDown();
        }
    }

    private Optional<HudiBackgroundSplitLoader> createLoader(AsyncQueue<ConnectorSplit> queue, Lazy<Map<String, Partition>> partitions, Consumer<Throwable> errorListener)
    {
        return createLoader(queue, partitions, errorListener, new TestingLister());
    }

    private Optional<HudiBackgroundSplitLoader> createLoader(
            AsyncQueue<ConnectorSplit> queue,
            Lazy<Map<String, Partition>> partitions,
            Consumer<Throwable> errorListener,
            TestingLister lister)
    {
        var session = TestingConnectorSession.builder()
                .setPropertyMetadata(new HudiSessionProperties(new HudiConfig(), new ParquetReaderConfig()).getSessionProperties())
                .build();
        return Optional.of(new HudiBackgroundSplitLoader(session, createTableHandle(TupleDomain.all(), TupleDomain.all()), lister,
                queue, executor, HudiSplitWeightProvider.uniformStandardWeightProvider(), partitions, false,
                Lazy.lazily(() -> { throw new AssertionError("metadata must remain lazy"); }), errorListener));
    }

    private static void await(CountDownLatch latch)
    {
        try {
            assertThat(latch.await(5, SECONDS)).isTrue();
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
    }

    private static class TestingLister
            implements HudiDirectoryLister
    {
        private int closes;

        @Override
        public List<FileSlice> listStatus(HudiPartitionInfo partition, boolean useIndex)
        {
            throw new AssertionError("listing must remain lazy");
        }

        @Override
        public void close()
        {
            closes++;
        }
    }

    private static void awaitQueueFinished(AsyncQueue<ConnectorSplit> queue)
            throws InterruptedException
    {
        for (int i = 0; i < 500 && !queue.isFinished(); i++) {
            Thread.sleep(10);
        }
        assertThat(queue.isFinished()).isTrue();
    }

    private static HudiTableHandle createTableHandle(
            TupleDomain<HiveColumnHandle> partitionPredicates,
            TupleDomain<HiveColumnHandle> regularPredicates)
    {
        return new HudiTableHandle(
                TABLE.getSchemaName(),
                TABLE.getTableName(),
                "/test/path",
                HoodieTableType.COPY_ON_WRITE,
                ImmutableList.of(),
                ImmutableList.of(),
                partitionPredicates,
                regularPredicates,
                OptionalLong.empty(),
                "",
                "101");
    }
}
