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

import io.trino.plugin.hive.HiveColumnHandle;
import io.trino.plugin.hive.parquet.ParquetReaderConfig;
import io.trino.plugin.hive.util.AsyncQueue;
import io.trino.plugin.hive.util.ThrottledAsyncQueue;
import io.trino.plugin.hudi.split.HudiBackgroundSplitLoader;
import io.trino.plugin.hudi.testing.HudiTableUnzipper;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorSplit;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.testing.TestingConnectorSession;
import org.apache.hadoop.conf.Configuration;
import org.apache.hudi.common.engine.HoodieLocalEngineContext;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.util.Lazy;
import org.apache.hudi.common.util.collection.Pair;
import org.apache.hudi.metadata.FileSystemBackedTableMetadata;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.StoragePathInfo;
import org.apache.hudi.storage.hadoop.HadoopStorageConfiguration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.metastore.HiveType.HIVE_STRING;
import static io.trino.plugin.hive.HiveColumnHandle.ColumnType.PARTITION_KEY;
import static io.trino.plugin.hive.HiveColumnHandle.createBaseColumn;
import static io.trino.plugin.hudi.split.HudiSplitWeightProvider.uniformStandardWeightProvider;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

public class TestHudiPartitionFileListing
{
    private static final HiveColumnHandle DATE_KEY = createBaseColumn("dt", -1, HIVE_STRING, VARCHAR, PARTITION_KEY, Optional.empty());
    private static final HiveColumnHandle HOUR_KEY = createBaseColumn("hh", -1, HIVE_STRING, VARCHAR, PARTITION_KEY, Optional.empty());
    private static final String FIRST = "dt=2021-12-09/hh=10";
    private static final String SECOND = "dt=2021-12-09/hh=11";

    @Test
    public void testPartitionFileListing(@TempDir Path directory)
            throws Exception
    {
        HudiTableUnzipper.unzipAllItemsInResource("hudi-testing-data", directory);
        Path table = directory.resolve("hudi_cow_pt_tbl");
        List<HiveColumnHandle> columns = List.of(DATE_KEY, HOUR_KEY);
        TupleDomain<HiveColumnHandle> firstHour = equalTo(HOUR_KEY, "10");
        assertListing(table, columns, firstHour, false, List.of(FIRST));
        assertListing(table, columns, equalTo(DATE_KEY, "2021-12-09"), false, List.of(FIRST, SECOND));
        assertListing(table, columns, TupleDomain.all(), false, List.of(FIRST, SECOND));
        assertListing(table, columns, equalTo(HOUR_KEY, "12"), false, List.of());
        assertListing(table, columns, firstHour, true, List.of(FIRST));
        assertListing(directory.resolve("hudi_cow_table_with_field_names_in_caps"), List.of(), TupleDomain.all(), false, List.of(""));
    }

    private static TupleDomain<HiveColumnHandle> equalTo(HiveColumnHandle column, String value)
    {
        return TupleDomain.withColumnDomains(Map.of(column, Domain.singleValue(VARCHAR, utf8Slice(value))));
    }

    private static void assertListing(Path table, List<HiveColumnHandle> columns, TupleDomain<HiveColumnHandle> predicate, boolean failListing, List<String> expected)
            throws Exception
    {
        String basePath = "file://" + table;
        HoodieTableMetaClient client = HoodieTableMetaClient.builder()
                .setConf(new HadoopStorageConfiguration(new Configuration()))
                .setBasePath(basePath)
                .build();
        HudiTableHandle handle = new HudiTableHandle(
                Optional.empty(), Optional.of(Lazy.eagerly(client)), "test", table.getFileName().toString(), basePath, client.getTableType(),
                columns, Lazy.eagerly(List.of()), Set.of(), predicate, TupleDomain.all(), OptionalLong.empty(), Optional.empty(),
                () -> client.getCommitsTimeline().filterCompletedInstants().lastInstant().get().requestedTime());
        HudiConfig config = new HudiConfig().setMetadataEnabled(true).setMetadataPartitionListingEnabled(true);
        ConnectorSession session = TestingConnectorSession.builder()
                .setPropertyMetadata(new HudiSessionProperties(config, new ParquetReaderConfig()).getSessionProperties())
                .build();
        try (var executor = Executors.newCachedThreadPool();
                RecordingMetadata metadata = new RecordingMetadata(client, failListing)) {
            AsyncQueue<ConnectorSplit> queue = new ThrottledAsyncQueue<>(100, 100, executor);
            AtomicReference<Throwable> error = new AtomicReference<>();
            new HudiBackgroundSplitLoader(
                    session, handle, queue, executor, uniformStandardWeightProvider(), Lazy.eagerly(Map.of()), true, Lazy.eagerly(metadata),
                    failure -> {
                        error.set(failure);
                        queue.finish();
                    }).run();

            List<Path> files = new ArrayList<>();
            while (!queue.isFinished()) {
                for (ConnectorSplit split : queue.getBatchAsync(10).get(10, SECONDS)) {
                    files.add(Path.of(URI.create(((HudiSplit) split).getBaseFile().orElseThrow().getPath())));
                }
            }
            assertThat(error.get()).isNull();
            List<Path> expectedFiles = new ArrayList<>();
            for (String partition : expected) {
                try (var paths = Files.list(table.resolve(partition))) {
                    paths.filter(path -> path.toString().endsWith(".parquet")).forEach(expectedFiles::add);
                }
            }
            assertThat(files).containsExactlyInAnyOrderElementsOf(expectedFiles);
            assertThat(metadata.listed).containsExactlyInAnyOrderElementsOf(expected);
            assertThat(metadata.enumerations).isEqualTo(1);
        }
    }

    private static class RecordingMetadata
            extends FileSystemBackedTableMetadata
    {
        private final boolean failListing;
        private final List<String> listed = new ArrayList<>();
        private int enumerations;

        RecordingMetadata(HoodieTableMetaClient client, boolean failListing)
        {
            super(new HoodieLocalEngineContext(client.getStorage().getConf()), client.getStorage(), client.getBasePath().toString());
            this.failListing = failListing;
        }

        @Override
        public List<String> getAllPartitionPaths()
                throws IOException
        {
            enumerations++;
            return super.getAllPartitionPaths();
        }

        @Override
        public Map<Pair<String, StoragePath>, List<StoragePathInfo>> listPartitions(List<Pair<String, StoragePath>> partitions)
                throws IOException
        {
            partitions.forEach(partition -> listed.add(partition.getLeft()));
            if (failListing) {
                throw new IOException("Simulated metadata listing failure");
            }
            return super.listPartitions(partitions);
        }
    }
}
