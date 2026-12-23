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
package io.trino.plugin.hudi.split;

import io.airlift.units.DataSize;
import io.trino.filesystem.memory.MemoryFileSystem;
import io.trino.metastore.Partition;
import io.trino.metastore.StorageFormat;
import io.trino.plugin.hive.HiveColumnHandle;
import io.trino.plugin.hive.parquet.ParquetReaderConfig;
import io.trino.plugin.hive.util.AsyncQueue;
import io.trino.plugin.hudi.HudiConfig;
import io.trino.plugin.hudi.HudiSessionProperties;
import io.trino.plugin.hudi.HudiSplit;
import io.trino.plugin.hudi.HudiTableHandle;
import io.trino.plugin.hudi.partition.HudiPartitionInfo;
import io.trino.plugin.hudi.query.HudiDirectoryLister;
import io.trino.plugin.hudi.storage.TrinoStorageConfiguration;
import io.trino.plugin.hudi.testing.HudiTestUtils;
import io.trino.spi.connector.ConnectorSplit;
import io.trino.spi.predicate.TupleDomain;
import io.trino.testing.TestingConnectorSession;
import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.model.HoodieBaseFile;
import org.apache.hudi.common.model.HoodieFileGroupId;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.util.Lazy;
import org.apache.hudi.metadata.HoodieTableMetadata;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.StoragePathInfo;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.reflect.Proxy;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Queue;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static io.trino.metastore.HiveType.HIVE_STRING;
import static io.trino.plugin.hive.HiveColumnHandle.ColumnType.PARTITION_KEY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.util.concurrent.Executors.newSingleThreadExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.hudi.common.model.HoodieTableType.COPY_ON_WRITE;
import static org.assertj.core.api.Assertions.assertThat;

@Timeout(10)
class TestHudiSplitLoaderLifecycle
{
    @Test
    void testBackpressureResumesWithoutLosingSplits()
            throws Exception
    {
        TestingExecutor executor = new TestingExecutor();
        TestingLister lister = new TestingLister();
        AsyncQueue<ConnectorSplit> queue = new AsyncQueue<>(1, executor);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        try (HudiBackgroundSplitLoader loader = loader(lister, queue, executor, partitions(), failure)) {
            loader.run();
            executor.runAll();
            assertThat(queue.size()).isEqualTo(1);
            assertThat(lister.listed).containsExactly("first");
            assertThat(loader.isFinished()).isFalse();
            List<String> markers = new ArrayList<>();
            executor.execute(() -> markers.add("other-query"));
            executor.runAll();
            assertThat(markers).containsExactly("other-query");

            List<HudiSplit> splits = new ArrayList<>();
            while (!queue.isFinished()) {
                splits.add((HudiSplit) queue.getBatchAsync(1).get(1, SECONDS).getFirst());
                executor.runAll();
            }
            assertThat(splits).hasSize(6);
            assertThat(splits).extracting(split -> split.getBaseFile().orElseThrow().getStart())
                    .containsExactly(0L, 100L, 200L, 0L, 100L, 200L);
            assertThat(lister.listed).containsExactly("first", "second");
            assertThat(loader.isFinished()).isTrue();
            assertThat(failure).hasNullValue();
        }
        assertThat(lister.closes).isEqualTo(1);
    }

    @Test
    void testCloseStopsSuspendedGenerators()
    {
        TestingExecutor executor = new TestingExecutor();
        TestingLister lister = new TestingLister();
        AsyncQueue<ConnectorSplit> queue = new AsyncQueue<>(1, executor);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        HudiBackgroundSplitLoader loader = loader(lister, queue, executor, partitions(), failure);
        loader.run();
        executor.runAll();
        loader.close();
        executor.runAll();
        loader.close();
        assertThat(lister.listed).containsExactly("first");
        assertThat(queue.size()).isEqualTo(1);
        assertThat(loader.isFinished()).isTrue();
        assertThat(lister.closes).isEqualTo(1);
        assertThat(failure).hasNullValue();
    }

    @Test
    void testCloseBeforeStartDoesNotLoadPartitions()
    {
        TestingExecutor executor = new TestingExecutor();
        TestingLister lister = new TestingLister();
        AsyncQueue<ConnectorSplit> queue = new AsyncQueue<>(1, executor);
        Lazy<Map<String, Partition>> partitions = Lazy.lazily(() -> { throw new AssertionError("cancelled discovery"); });
        HudiBackgroundSplitLoader loader = loader(lister, queue, executor, partitions, new AtomicReference<>());
        loader.close();
        loader.run();
        executor.runAll();
        loader.close();
        assertThat(partitions.isInitialized()).isFalse();
        assertThat(lister.listed).isEmpty();
        assertThat(lister.closes).isEqualTo(1);
        assertThat(loader.isFinished()).isTrue();
    }

    @Test
    void testCloseDuringPartitionDiscoveryDoesNotBlockOrStartListing()
            throws Exception
    {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        TestingLister lister = new TestingLister();
        Lazy<Map<String, Partition>> partitions = Lazy.lazily(() -> {
            entered.countDown();
            await(release);
            return partitions().get();
        });
        try (var executor = newSingleThreadExecutor()) {
            AsyncQueue<ConnectorSplit> queue = new AsyncQueue<>(1, executor);
            HudiBackgroundSplitLoader loader = loader(lister, queue, executor, partitions, new AtomicReference<>());
            var running = executor.submit(loader);
            try {
                assertThat(entered.await(5, SECONDS)).isTrue();
                loader.close();
                assertThat(lister.closes).isZero();
            }
            finally {
                release.countDown();
            }
            running.get(5, SECONDS);
            assertThat(lister.listed).isEmpty();
            assertThat(lister.closes).isEqualTo(1);
            assertThat(loader.isFinished()).isTrue();
        }
    }

    @Test
    void testMetadataTablePartitionDiscoveryStartsListing()
            throws Exception
    {
        TestingLister lister = new TestingLister()
        {
            @Override
            public List<FileSlice> listStatus(HudiPartitionInfo partition, boolean useIndex)
            {
                super.listStatus(partition, useIndex);
                // The table has no commits to create splits for
                return List.of();
            }
        };
        AtomicReference<Throwable> failure = new AtomicReference<>();
        try (ExecutorService executor = newSingleThreadExecutor()) {
            AsyncQueue<ConnectorSplit> queue = new AsyncQueue<>(100, executor);
            HudiBackgroundSplitLoader loader = metadataTableLoader(lister, queue, executor, Lazy.lazily(TestHudiSplitLoaderLifecycle::createPartitionedTable),
                    Lazy.eagerly(metadata(() -> List.of("part=first", "part=second"))), Lazy.lazily(() -> { throw new AssertionError("metastore must not be read"); }), failure);
            loader.run();
            executor.submit(() -> {}).get(5, SECONDS);
            assertThat(failure).hasNullValue();
            assertThat(lister.listed).containsExactlyInAnyOrder("part=first", "part=second");
            assertThat(loader.isFinished()).isTrue();
            assertThat(lister.closes).isEqualTo(1);
        }
    }

    @ParameterizedTest
    @EnumSource(MetadataTableListing.class)
    void testCloseDuringMetadataTablePartitionDiscoveryDoesNotStartListing(MetadataTableListing listing)
            throws Exception
    {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Lazy<HoodieTableMetadata> metadata = Lazy.eagerly(metadata(() -> {
            entered.countDown();
            await(release);
            return switch (listing) {
                case PARTITIONS -> List.of("part=first", "part=second");
                // Both make an active loader list the partitions of the metastore instead
                case EMPTY -> List.of();
                case FAILURE -> throw new IOException("metadata table is corrupted");
            };
        }));
        assertCloseDuringDiscoveryDoesNotStartListing(entered, release, Lazy.lazily(TestHudiSplitLoaderLifecycle::createPartitionedTable), metadata);
    }

    @Test
    void testCloseBeforeMetadataTablePartitionDiscoveryDoesNotReadMetadata()
            throws Exception
    {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Lazy<HoodieTableMetaClient> metaClient = Lazy.lazily(() -> {
            entered.countDown();
            await(release);
            return createPartitionedTable();
        });
        Lazy<HoodieTableMetadata> metadata = Lazy.lazily(() -> metadata(List::of));
        assertCloseDuringDiscoveryDoesNotStartListing(entered, release, metaClient, metadata);
        assertThat(metadata.isInitialized()).isFalse();
    }

    private static void assertCloseDuringDiscoveryDoesNotStartListing(
            CountDownLatch entered,
            CountDownLatch release,
            Lazy<HoodieTableMetaClient> metaClient,
            Lazy<HoodieTableMetadata> metadata)
            throws Exception
    {
        TestingLister lister = new TestingLister();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Lazy<Map<String, Partition>> metastorePartitions = Lazy.lazily(() -> partitions().get());
        try (ExecutorService executor = newSingleThreadExecutor()) {
            AsyncQueue<ConnectorSplit> queue = new AsyncQueue<>(100, executor);
            HudiBackgroundSplitLoader loader = metadataTableLoader(lister, queue, executor, metaClient, metadata, metastorePartitions, failure);
            var running = executor.submit(loader);
            try {
                assertThat(entered.await(5, SECONDS)).isTrue();
                loader.close();
                assertThat(lister.closes).isZero();
            }
            finally {
                release.countDown();
            }
            running.get(5, SECONDS);
            executor.submit(() -> {}).get(5, SECONDS);
            assertThat(metastorePartitions.isInitialized()).isFalse();
            assertThat(lister.listed).isEmpty();
            assertThat(lister.closes).isEqualTo(1);
            assertThat(loader.isFinished()).isTrue();
            assertThat(failure).hasNullValue();
        }
    }

    @Test
    void testCloseWaitsForActiveListing()
            throws Exception
    {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        TestingLister lister = new TestingLister()
        {
            @Override
            public List<FileSlice> listStatus(HudiPartitionInfo partition, boolean useIndex)
            {
                entered.countDown();
                await(release);
                return super.listStatus(partition, useIndex);
            }
        };
        try (var executor = newSingleThreadExecutor()) {
            AsyncQueue<ConnectorSplit> queue = new AsyncQueue<>(1, executor);
            HudiBackgroundSplitLoader loader = loader(lister, queue, executor, partitions(), new AtomicReference<>());
            loader.run();
            try {
                assertThat(entered.await(5, SECONDS)).isTrue();
                loader.close();
                assertThat(lister.closes).isZero();
            }
            finally {
                release.countDown();
            }
            executor.submit(() -> {}).get(5, SECONDS);
            assertThat(lister.listed).containsExactly("first");
            assertThat(lister.closes).isEqualTo(1);
            assertThat(queue.size()).isZero();
            assertThat(loader.isFinished()).isTrue();
        }
    }

    @Test
    void testFailureStopsListingAndClosesOnce()
    {
        TestingExecutor executor = new TestingExecutor();
        RuntimeException expected = new RuntimeException("listing failed");
        TestingLister lister = new TestingLister()
        {
            @Override
            public List<FileSlice> listStatus(HudiPartitionInfo partition, boolean useIndex)
            {
                if (partition.getRelativePartitionPath().equals("second")) {
                    throw expected;
                }
                return super.listStatus(partition, useIndex);
            }
        };
        AsyncQueue<ConnectorSplit> queue = new AsyncQueue<>(1, executor);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        try (HudiBackgroundSplitLoader loader = loader(lister, queue, executor, partitions("first", "second", "third"), failure, 2)) {
            loader.run();
            executor.runAll();
            assertThat(failure.get()).hasCause(expected);
            assertThat(lister.listed).containsExactly("first");
            assertThat(lister.closes).isEqualTo(1);
            assertThat(loader.isFinished()).isTrue();
        }
        assertThat(lister.closes).isEqualTo(1);
    }

    @Test
    void testFailureIsReportedBeforeLoaderFinishes()
            throws Exception
    {
        TestingLister lister = new TestingLister()
        {
            @Override
            public List<FileSlice> listStatus(HudiPartitionInfo partition, boolean useIndex)
            {
                throw new RuntimeException("listing failed");
            }
        };
        // The first generator fails on another thread, which stops on its way to the listener
        CountDownLatch reporting = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicBoolean firstReport = new AtomicBoolean(true);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Consumer<Throwable> errorListener = throwable -> {
            if (firstReport.getAndSet(false)) {
                reporting.countDown();
                await(release);
            }
            failure.compareAndSet(null, throwable);
        };
        try (ExecutorService otherThread = newSingleThreadExecutor()) {
            AtomicReference<Runnable> firstGenerator = new AtomicReference<>();
            Executor executor = task -> {
                if (firstGenerator.compareAndSet(null, task)) {
                    return;
                }
                otherThread.execute(firstGenerator.get());
                await(reporting);
                task.run();
            };
            AsyncQueue<ConnectorSplit> queue = new AsyncQueue<>(100, otherThread);
            HudiBackgroundSplitLoader loader = loader(lister, queue, executor, partitions(), errorListener, 2);
            try {
                loader.run();
                // The second generator has exited, so the loader finishes without the paused thread
                assertThat(loader.isFinished()).isTrue();
                assertThat(failure.get()).hasRootCauseMessage("listing failed");
            }
            finally {
                release.countDown();
            }
        }
    }

    @Test
    void testRejectedSubmissionClosesResources()
    {
        TestingExecutor executor = new TestingExecutor();
        TestingLister lister = new TestingLister();
        AsyncQueue<ConnectorSplit> queue = new AsyncQueue<>(1, executor);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        try (HudiBackgroundSplitLoader loader = loader(lister, queue, task -> { throw new RejectedExecutionException(); }, partitions(), failure)) {
            loader.run();
            executor.runAll();
            assertThat(failure.get()).isInstanceOf(RejectedExecutionException.class);
            assertThat(lister.closes).isEqualTo(1);
            assertThat(loader.isFinished()).isTrue();
        }
    }

    @Test
    void testCloseFailureIsReported()
    {
        TestingExecutor executor = new TestingExecutor();
        TestingLister lister = new TestingLister()
        {
            @Override
            public void close()
                    throws IOException
            {
                super.close();
                throw new IOException("close failed");
            }
        };
        AsyncQueue<ConnectorSplit> queue = new AsyncQueue<>(100, executor);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        try (HudiBackgroundSplitLoader loader = loader(lister, queue, executor, Lazy.eagerly(Map.of()), failure)) {
            loader.run();
            assertThat(failure.get()).isInstanceOf(IOException.class).hasMessage("close failed");
            assertThat(loader.isFinished()).isTrue();
        }
    }

    @Test
    void testCloseErrorIsReported()
    {
        TestingExecutor executor = new TestingExecutor();
        TestingLister lister = new TestingLister()
        {
            @Override
            public void close()
            {
                throw new NoClassDefFoundError("close failed");
            }
        };
        AsyncQueue<ConnectorSplit> queue = new AsyncQueue<>(100, executor);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        try (HudiBackgroundSplitLoader loader = loader(lister, queue, executor, partitions(), failure)) {
            loader.run();
            executor.runAll();
            assertThat(failure.get()).isInstanceOf(NoClassDefFoundError.class).hasMessage("close failed");
            assertThat(loader.isFinished()).isTrue();
        }
    }

    @Test
    void testRejectedResumptionClosesResources()
    {
        TestingExecutor executor = new TestingExecutor();
        TestingLister lister = new TestingLister();
        AsyncQueue<ConnectorSplit> queue = new AsyncQueue<>(1, Runnable::run);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        try (HudiBackgroundSplitLoader loader = loader(lister, queue, executor, partitions(), failure)) {
            loader.run();
            executor.runAll();
            assertThat(queue.size()).isEqualTo(1);
            executor.reject = true;
            queue.getBatchAsync(1);
            assertThat(failure.get()).isInstanceOf(RejectedExecutionException.class);
            assertThat(lister.closes).isEqualTo(1);
            assertThat(loader.isFinished()).isTrue();
            assertThat(lister.listed).containsExactly("first");
        }
    }

    @Test
    void testErrorOnResumptionClosesResources()
    {
        TestingExecutor generators = new TestingExecutor();
        AtomicBoolean broken = new AtomicBoolean();
        Executor executor = task -> {
            if (broken.get()) {
                throw new NoClassDefFoundError("executor failed");
            }
            generators.execute(task);
        };
        TestingLister lister = new TestingLister();
        AsyncQueue<ConnectorSplit> queue = new AsyncQueue<>(1, Runnable::run);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        try (HudiBackgroundSplitLoader loader = loader(lister, queue, executor, partitions(), failure)) {
            loader.run();
            generators.runAll();
            assertThat(queue.size()).isEqualTo(1);
            broken.set(true);
            queue.getBatchAsync(1);
            assertThat(failure.get()).isInstanceOf(NoClassDefFoundError.class).hasMessage("executor failed");
            assertThat(lister.closes).isEqualTo(1);
            assertThat(loader.isFinished()).isTrue();
        }
    }

    private static HudiBackgroundSplitLoader loader(
            TestingLister lister,
            AsyncQueue<ConnectorSplit> queue,
            Executor executor,
            Lazy<Map<String, Partition>> partitions,
            AtomicReference<Throwable> failure)
    {
        return loader(lister, queue, executor, partitions, failure, 1);
    }

    private static HudiBackgroundSplitLoader loader(
            TestingLister lister,
            AsyncQueue<ConnectorSplit> queue,
            Executor executor,
            Lazy<Map<String, Partition>> partitions,
            AtomicReference<Throwable> failure,
            int generators)
    {
        return loader(lister, queue, executor, partitions, throwable -> failure.compareAndSet(null, throwable), generators);
    }

    private static HudiBackgroundSplitLoader loader(
            TestingLister lister,
            AsyncQueue<ConnectorSplit> queue,
            Executor executor,
            Lazy<Map<String, Partition>> partitions,
            Consumer<Throwable> errorListener,
            int generators)
    {
        var session = TestingConnectorSession.builder()
                .setPropertyMetadata(new HudiSessionProperties(new HudiConfig().setSplitGeneratorParallelism(generators).setTargetSplitSize(DataSize.ofBytes(100)), new ParquetReaderConfig()).getSessionProperties())
                .build();
        HudiTableHandle table = new HudiTableHandle("schema", "table", "memory:///table", COPY_ON_WRITE, List.of(), List.of(),
                TupleDomain.all(), TupleDomain.all(), OptionalLong.empty(), "", "101");
        return new HudiBackgroundSplitLoader(session, table, lister, queue, executor, HudiSplitWeightProvider.uniformStandardWeightProvider(),
                partitions, false, Lazy.lazily(() -> { throw new AssertionError("metadata must remain lazy"); }), errorListener);
    }

    private static HudiBackgroundSplitLoader metadataTableLoader(
            TestingLister lister,
            AsyncQueue<ConnectorSplit> queue,
            Executor executor,
            Lazy<HoodieTableMetaClient> metaClient,
            Lazy<HoodieTableMetadata> metadata,
            Lazy<Map<String, Partition>> metastorePartitions,
            AtomicReference<Throwable> failure)
    {
        // Partition stats pruning would load the meta client in the constructor of the loader
        var session = TestingConnectorSession.builder()
                .setPropertyMetadata(new HudiSessionProperties(new HudiConfig().setPartitionStatsIndexEnabled(false), new ParquetReaderConfig()).getSessionProperties())
                .build();
        HiveColumnHandle partitionColumn = new HiveColumnHandle("part", 0, HIVE_STRING, VARCHAR, Optional.empty(), PARTITION_KEY, Optional.empty());
        HudiTableHandle table = HudiTestUtils.createTableHandle(metaClient, "memory:///table", List.of(partitionColumn), TupleDomain.all());
        return new HudiBackgroundSplitLoader(session, table, lister, queue, executor, HudiSplitWeightProvider.uniformStandardWeightProvider(),
                metastorePartitions, true, metadata, throwable -> failure.compareAndSet(null, throwable));
    }

    private static HoodieTableMetaClient createPartitionedTable()
    {
        try {
            return HoodieTableMetaClient.newTableBuilder()
                    .setTableName("table")
                    .setTableType(COPY_ON_WRITE)
                    .setPartitionFields("part")
                    .setHiveStylePartitioningEnable(true)
                    .initTable(new TrinoStorageConfiguration(new MemoryFileSystem()), "memory:///table");
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static HoodieTableMetadata metadata(Callable<List<String>> partitionPaths)
    {
        return (HoodieTableMetadata) Proxy.newProxyInstance(
                HoodieTableMetadata.class.getClassLoader(), new Class<?>[] {HoodieTableMetadata.class},
                (_, method, _) -> {
                    if (method.getName().equals("getAllPartitionPaths")) {
                        return partitionPaths.call();
                    }
                    throw new AssertionError("Unexpected metadata call: " + method.getName());
                });
    }

    private static Lazy<Map<String, Partition>> partitions()
    {
        return partitions("first", "second");
    }

    private static Lazy<Map<String, Partition>> partitions(String... names)
    {
        Map<String, Partition> partitions = new LinkedHashMap<>();
        for (String name : names) {
            partitions.put(name, Partition.builder().setDatabaseName("schema").setTableName("table")
                    .setColumns(List.of()).setValues(List.of())
                    .withStorage(storage -> storage.setLocation("memory:///table/" + name).setStorageFormat(StorageFormat.NULL_STORAGE_FORMAT)).build());
        }
        return Lazy.eagerly(partitions);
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

    private enum MetadataTableListing
    {
        PARTITIONS,
        EMPTY,
        FAILURE,
    }

    private static class TestingExecutor
            implements Executor
    {
        private final Queue<Runnable> tasks = new ArrayDeque<>();
        private boolean reject;

        @Override
        public void execute(Runnable task)
        {
            if (reject) {
                throw new RejectedExecutionException();
            }
            tasks.add(task);
        }

        void runAll()
        {
            int executions = 0;
            while (!tasks.isEmpty()) {
                assertThat(++executions).isLessThan(100);
                tasks.remove().run();
            }
        }
    }

    private static class TestingLister
            implements HudiDirectoryLister
    {
        private final List<String> listed = new ArrayList<>();
        private volatile int closes;

        @Override
        public List<FileSlice> listStatus(HudiPartitionInfo partition, boolean useIndex)
        {
            assertThat(closes).isZero();
            String name = partition.getRelativePartitionPath();
            listed.add(name);
            HoodieBaseFile file = new HoodieBaseFile(new StoragePathInfo(
                    new StoragePath("memory:///table/" + name + "/file_0_101.parquet"), 300, false, (short) 1, 300, 0));
            return List.of(new FileSlice(new HoodieFileGroupId(name, "file"), "101", file, List.of()));
        }

        @Override
        public void close()
                throws IOException
        {
            closes++;
        }
    }
}
