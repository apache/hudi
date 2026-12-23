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
package io.trino.plugin.hudi.query;

import io.trino.filesystem.memory.MemoryFileSystem;
import io.trino.plugin.hive.HiveColumnHandle;
import io.trino.plugin.hive.HivePartitionKey;
import io.trino.plugin.hive.parquet.ParquetReaderConfig;
import io.trino.plugin.hudi.HudiConfig;
import io.trino.plugin.hudi.HudiSessionProperties;
import io.trino.plugin.hudi.HudiTableHandle;
import io.trino.plugin.hudi.partition.HudiPartitionInfo;
import io.trino.plugin.hudi.storage.TrinoStorageConfiguration;
import io.trino.plugin.hudi.testing.HudiTestUtils;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.testing.TestingConnectorSession;
import org.apache.hudi.common.model.HoodieIndexDefinition;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.view.HoodieTableFileSystemView;
import org.apache.hudi.common.util.Lazy;
import org.apache.hudi.metadata.HoodieIndexVersion;
import org.apache.hudi.metadata.HoodieTableMetadata;
import org.apache.hudi.metadata.HoodieTableMetadataUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.atomic.AtomicInteger;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.metastore.HiveType.HIVE_STRING;
import static io.trino.plugin.hive.HiveColumnHandle.ColumnType.REGULAR;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

@Timeout(10)
class TestHudiSnapshotDirectoryLister
{
    private static final String BASE_PATH = "memory:///table";
    private static final ConnectorSession SESSION = TestingConnectorSession.builder()
            .setPropertyMetadata(new HudiSessionProperties(new HudiConfig(), new ParquetReaderConfig()).getSessionProperties())
            .build();
    private static final HiveColumnHandle KEY = new HiveColumnHandle("key", 0, HIVE_STRING, VARCHAR, Optional.empty(), REGULAR, Optional.empty());

    @Test
    void testCloseWithoutUseLeavesMetadataUninitialized()
            throws IOException
    {
        Lazy<HoodieTableMetadata> metadata = Lazy.lazily(() -> { throw new AssertionError("metadata must remain lazy"); });
        HudiTableHandle table = tableHandle(Lazy.lazily(() -> { throw new AssertionError("meta client must remain lazy"); }), TupleDomain.all());
        new HudiSnapshotDirectoryLister(SESSION, table, false, metadata).close();
        assertThat(metadata.isInitialized()).isFalse();
    }

    @Test
    void testCloseMetadataInitializedWithoutFileSystemView()
            throws IOException
    {
        // Partition discovery can initialize the metadata before a file system view is needed
        TestingMetadata metadata = new TestingMetadata();
        new HudiSnapshotDirectoryLister(SESSION, tableHandle(Lazy.eagerly(createTable()), TupleDomain.all()), false, Lazy.eagerly(metadata.get())).close();
        assertThat(metadata.closes).hasValue(1);
    }

    @Test
    void testCloseMetadataBackedView()
            throws IOException
    {
        TestingMetadata metadata = new TestingMetadata();
        TestingViews views = new TestingViews();
        HudiSnapshotDirectoryLister lister = views.lister(Lazy.eagerly(metadata.get()));

        assertThat(lister.listStatus(new TestingPartition(), false)).isEmpty();
        lister.close();

        assertThat(views.metadataView.closes).isEqualTo(1);
        assertThat(views.directListingView).isNull();
        assertThat(metadata.closes).hasValue(1);
    }

    @Test
    void testCloseBothViewsAfterPartitionLoadFailure()
            throws IOException
    {
        // The metadata opens, but loadAllPartitions fails, so files are listed directly. The failed view still
        // holds the shared metadata.
        TestingMetadata metadata = new TestingMetadata();
        metadata.partitionListingFailure = new IOException("metadata table is corrupted");
        TestingViews views = new TestingViews();
        HudiSnapshotDirectoryLister lister = views.lister(Lazy.eagerly(metadata.get()));

        assertThat(lister.listStatus(new TestingPartition(), false)).isEmpty();
        assertThat(views.metadataView.closes).isZero();
        assertThat(metadata.closes).hasValue(0);
        lister.close();

        assertThat(views.metadataView.closes).isEqualTo(1);
        assertThat(views.directListingView.closes).isEqualTo(1);
        assertThat(metadata.closes).hasValue(1);
    }

    @Test
    void testCloseDirectListingViewWhenMetadataFailsToOpen()
            throws IOException
    {
        TestingViews views = new TestingViews();
        HudiSnapshotDirectoryLister lister = views.lister(Lazy.lazily(() -> { throw new RuntimeException("cannot open the metadata table"); }));

        assertThat(lister.listStatus(new TestingPartition(), false)).isEmpty();
        lister.close();

        assertThat(views.metadataView).isNull();
        assertThat(views.directListingView.closes).isEqualTo(1);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            HoodieTableMetadataUtil.PARTITION_NAME_COLUMN_STATS,
            HoodieTableMetadataUtil.PARTITION_NAME_RECORD_INDEX,
            HoodieTableMetadataUtil.PARTITION_NAME_SECONDARY_INDEX_PREFIX + "key"})
    void testCloseWaitsForRunningIndexLookup(String index)
            throws Exception
    {
        TestingMetadata metadata = new TestingMetadata();
        HudiSnapshotDirectoryLister lister = new HudiSnapshotDirectoryLister(
                SESSION, tableHandle(Lazy.eagerly(createTable(index)), keyPredicate()), true, Lazy.eagerly(metadata.get()));
        try {
            assertThat(metadata.lookupStarted.await(5, SECONDS)).isTrue();
            // Returns while the lookup is still blocked
            lister.close();
            assertThat(metadata.closes).hasValue(0);
        }
        finally {
            metadata.finishLookup.countDown();
        }
        assertThat(metadata.closed.await(5, SECONDS)).isTrue();
        assertThat(metadata.closes).hasValue(1);
    }

    @Test
    void testRepeatedCloseClosesOnce()
            throws IOException
    {
        TestingMetadata metadata = new TestingMetadata();
        metadata.partitionListingFailure = new IOException("metadata table is corrupted");
        TestingViews views = new TestingViews();
        HudiSnapshotDirectoryLister lister = views.lister(Lazy.eagerly(metadata.get()));

        assertThat(lister.listStatus(new TestingPartition(), false)).isEmpty();
        lister.close();
        lister.close();

        assertThat(views.metadataView.closes).isEqualTo(1);
        assertThat(views.directListingView.closes).isEqualTo(1);
        assertThat(metadata.closes).hasValue(1);
    }

    @Test
    void testRepeatedCloseDuringIndexLookupClosesOnce()
            throws Exception
    {
        TestingMetadata metadata = new TestingMetadata();
        HudiSnapshotDirectoryLister lister = new HudiSnapshotDirectoryLister(
                SESSION, tableHandle(Lazy.eagerly(createTable(HoodieTableMetadataUtil.PARTITION_NAME_RECORD_INDEX)), keyPredicate()), true, Lazy.eagerly(metadata.get()));
        try {
            assertThat(metadata.lookupStarted.await(5, SECONDS)).isTrue();
            lister.close();
            lister.close();
        }
        finally {
            metadata.finishLookup.countDown();
        }
        assertThat(metadata.closed.await(5, SECONDS)).isTrue();
        lister.close();
        // The deferred close runs on the common pool together with the lookup
        ForkJoinPool.commonPool().awaitQuiescence(5, SECONDS);
        assertThat(metadata.closes).hasValue(1);
    }

    @Test
    void testCloseWaitsForIndexLookupThatOpensMetadata()
            throws Exception
    {
        CountDownLatch opening = new CountDownLatch(1);
        CountDownLatch open = new CountDownLatch(1);
        TestingMetadata metadata = new TestingMetadata();
        metadata.finishLookup.countDown();
        Lazy<HoodieTableMetadata> lazyMetadata = Lazy.lazily(() -> {
            opening.countDown();
            await(open);
            return metadata.get();
        });
        HudiSnapshotDirectoryLister lister = new HudiSnapshotDirectoryLister(
                SESSION, tableHandle(Lazy.eagerly(createTable(HoodieTableMetadataUtil.PARTITION_NAME_RECORD_INDEX)), keyPredicate()), true, lazyMetadata);
        try {
            assertThat(opening.await(5, SECONDS)).isTrue();
            lister.close();
            assertThat(lazyMetadata.isInitialized()).isFalse();
        }
        finally {
            open.countDown();
        }
        assertThat(metadata.closed.await(5, SECONDS)).isTrue();
        assertThat(metadata.closes).hasValue(1);
    }

    @Test
    void testUnusedIndexDoesNotReadMetadata()
            throws IOException
    {
        // The predicate covers the record key, but the table has no index to look it up in
        AtomicInteger reads = new AtomicInteger();
        Lazy<HoodieTableMetadata> metadata = Lazy.lazily(() -> {
            reads.incrementAndGet();
            throw new AssertionError("metadata must remain lazy");
        });
        new HudiSnapshotDirectoryLister(SESSION, tableHandle(Lazy.eagerly(createTable()), keyPredicate()), true, metadata).close();
        // Index lookups run on the common pool
        ForkJoinPool.commonPool().awaitQuiescence(5, SECONDS);
        assertThat(reads).hasValue(0);
    }

    private static HudiTableHandle tableHandle(Lazy<HoodieTableMetaClient> metaClient, TupleDomain<HiveColumnHandle> regularPredicates)
    {
        return HudiTestUtils.createTableHandle(metaClient, BASE_PATH, List.of(), regularPredicates);
    }

    private static TupleDomain<HiveColumnHandle> keyPredicate()
    {
        return TupleDomain.withColumnDomains(Map.of(KEY, Domain.singleValue(VARCHAR, utf8Slice("a"))));
    }

    private static HoodieTableMetaClient createTable(String... indexes)
            throws IOException
    {
        HoodieTableMetaClient metaClient = HoodieTableMetaClient.newTableBuilder()
                .setTableName("table")
                .setTableType(HoodieTableType.COPY_ON_WRITE)
                .setRecordKeyFields("key")
                .setMetadataPartitions(String.join(",", indexes))
                .initTable(new TrinoStorageConfiguration(new MemoryFileSystem()), BASE_PATH);
        for (String index : indexes) {
            metaClient.buildIndexDefinition(HoodieIndexDefinition.newBuilder()
                    .withIndexName(index)
                    .withIndexType(index)
                    .withSourceFields(List.of("key"))
                    .withVersion(HoodieIndexVersion.getCurrentVersion(metaClient.getTableConfig().getTableVersion(), index))
                    .build());
        }
        return metaClient;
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

    /**
     * Table metadata of an empty table. Index lookups block until {@code finishLookup} is released.
     */
    private static class TestingMetadata
    {
        private final CountDownLatch lookupStarted = new CountDownLatch(1);
        private final CountDownLatch finishLookup = new CountDownLatch(1);
        private final CountDownLatch closed = new CountDownLatch(1);
        private final AtomicInteger closes = new AtomicInteger();
        private IOException partitionListingFailure;

        HoodieTableMetadata get()
        {
            return (HoodieTableMetadata) Proxy.newProxyInstance(
                    HoodieTableMetadata.class.getClassLoader(), new Class<?>[] {HoodieTableMetadata.class},
                    (_, method, _) -> switch (method.getName()) {
                        case "getAllPartitionPaths" -> {
                            if (partitionListingFailure != null) {
                                throw partitionListingFailure;
                            }
                            yield List.of();
                        }
                        case "getAllFilesInPartition" -> List.of();
                        case "getRecordsByKeyPrefixes", "readRecordIndexLocationsWithKeys", "readSecondaryIndexLocationsWithKeys" -> {
                            lookupStarted.countDown();
                            await(finishLookup);
                            throw new RuntimeException("no index data");
                        }
                        case "close" -> {
                            closes.incrementAndGet();
                            closed.countDown();
                            yield null;
                        }
                        default -> throw new AssertionError("Unexpected metadata call: " + method.getName());
                    });
        }
    }

    private static class TestingPartition
            implements HudiPartitionInfo
    {
        @Override
        public String getRelativePartitionPath()
        {
            return "";
        }

        @Override
        public List<HivePartitionKey> getHivePartitionKeys()
        {
            return List.of();
        }

        @Override
        public boolean doesMatchPredicates()
        {
            return true;
        }
    }

    private static class TestingViews
    {
        private CountingView metadataView;
        private CountingView directListingView;

        HudiSnapshotDirectoryLister lister(Lazy<HoodieTableMetadata> metadata)
                throws IOException
        {
            return new HudiSnapshotDirectoryLister(SESSION, tableHandle(Lazy.eagerly(createTable()), TupleDomain.all()), true, metadata,
                    (tableMetadata, metaClient) -> metadataView = new CountingView(tableMetadata, metaClient),
                    metaClient -> directListingView = new CountingView(new TestingMetadata().get(), metaClient));
        }
    }

    private static class CountingView
            extends HoodieTableFileSystemView
    {
        private int closes;

        private CountingView(HoodieTableMetadata metadata, HoodieTableMetaClient metaClient)
        {
            super(metadata, metaClient, metaClient.getActiveTimeline().getCommitsTimeline().filterCompletedInstants());
        }

        @Override
        public void close()
        {
            closes++;
            super.close();
        }
    }
}
