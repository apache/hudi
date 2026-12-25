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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.io.Closer;
import io.airlift.log.Logger;
import io.trino.plugin.hudi.HudiTableHandle;
import io.trino.plugin.hudi.HudiUtil;
import io.trino.plugin.hudi.partition.HudiPartitionInfo;
import io.trino.plugin.hudi.query.index.HudiIndexSupport;
import io.trino.plugin.hudi.query.index.IndexSupportFactory;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SchemaTableName;
import org.apache.hudi.common.engine.HoodieLocalEngineContext;
import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.view.HoodieTableFileSystemView;
import org.apache.hudi.common.util.HoodieTimer;
import org.apache.hudi.common.util.Lazy;
import org.apache.hudi.metadata.HoodieTableMetadata;

import java.io.IOException;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;

public class HudiSnapshotDirectoryLister
        implements HudiDirectoryLister
{
    private static final Logger log = Logger.get(HudiSnapshotDirectoryLister.class);
    private final HudiTableHandle tableHandle;
    private final Lazy<HoodieTableFileSystemView> lazyFileSystemView;
    private final Lazy<HoodieTableMetadata> lazyTableMetadata;
    private final Optional<HudiIndexSupport> indexSupportOpt;
    private final CompletableFuture<?> indexLookup;
    private final AtomicBoolean closed = new AtomicBoolean();
    private HoodieTableFileSystemView metadataFileSystemView;

    public HudiSnapshotDirectoryLister(
            ConnectorSession session,
            HudiTableHandle tableHandle,
            boolean enableMetadataTable,
            Lazy<HoodieTableMetadata> lazyTableMetadata)
    {
        this(session, tableHandle, enableMetadataTable, lazyTableMetadata,
                HudiUtil::getFileSystemView, HudiSnapshotDirectoryLister::createDirectListingFileSystemView);
    }

    @VisibleForTesting
    HudiSnapshotDirectoryLister(
            ConnectorSession session,
            HudiTableHandle tableHandle,
            boolean enableMetadataTable,
            Lazy<HoodieTableMetadata> lazyTableMetadata,
            BiFunction<HoodieTableMetadata, HoodieTableMetaClient, HoodieTableFileSystemView> metadataViewFactory,
            Function<HoodieTableMetaClient, HoodieTableFileSystemView> directListingViewFactory)
    {
        this.tableHandle = tableHandle;
        this.lazyTableMetadata = lazyTableMetadata;
        SchemaTableName schemaTableName = tableHandle.getSchemaTableName();
        this.lazyFileSystemView = Lazy.lazily(() -> {
            HoodieTimer timer = HoodieTimer.start();
            HoodieTableMetaClient metaClient = tableHandle.getMetaClient();
            HoodieTableFileSystemView fileSystemView;
            try {
                fileSystemView = metadataViewFactory.apply(lazyTableMetadata.get(), metaClient);
                metadataFileSystemView = fileSystemView;
                if (enableMetadataTable) {
                    fileSystemView.loadAllPartitions();
                }
            }
            catch (Exception e) {
                // A failure here is a metadata-table read failure (the metastore/table itself is
                // fine), so fall back to direct file listing instead of failing the query. The
                // failed view is kept until all split generators exit: closing it would close the shared
                // HoodieTableMetadata behind lazyTableMetadata, which the split loader and the
                // index supports still read through.
                log.error(e, "Failed to load the file system view of table %s via the metadata table, falling back to direct file listing",
                        schemaTableName);
                fileSystemView = directListingViewFactory.apply(metaClient);
            }
            log.info("Created file system view of table %s in %s ms", schemaTableName, timer.endTimer());
            return fileSystemView;
        });

        Lazy<HoodieTableMetaClient> lazyMetaClient = Lazy.lazily(tableHandle::getMetaClient);
        this.indexSupportOpt = enableMetadataTable ?
                IndexSupportFactory.createIndexSupport(tableHandle, lazyMetaClient, lazyTableMetadata, tableHandle.getRegularPredicates(), session) : Optional.empty();
        this.indexLookup = indexSupportOpt.map(HudiIndexSupport::startLookup)
                .orElseGet(() -> CompletableFuture.completedFuture(null));
    }

    /**
     * Builds a file system view that lists files directly from storage, bypassing the metadata table.
     * Used as the fallback when the metadata-table-backed view cannot be loaded (e.g. an MDT read
     * failure); it lists lazily per partition, so no {@code loadAllPartitions()} here.
     */
    private static HoodieTableFileSystemView createDirectListingFileSystemView(HoodieTableMetaClient metaClient)
    {
        return HoodieTableFileSystemView.fileListingBasedFileSystemView(
                new HoodieLocalEngineContext(metaClient.getStorage().getConf()),
                metaClient,
                metaClient.getActiveTimeline().getCommitsTimeline().filterCompletedInstants());
    }

    @Override
    public List<FileSlice> listStatus(HudiPartitionInfo partitionInfo, boolean useIndex)
    {
        HoodieTimer timer = HoodieTimer.start();
        Stream<FileSlice> slices = lazyFileSystemView.get().getLatestFileSlicesBeforeOrOn(
                partitionInfo.getRelativePartitionPath(),
                tableHandle.getLatestCommitTime(),
                false);

        if (!useIndex) {
            return slices.collect(toImmutableList());
        }

        ImmutableList<FileSlice> collect = slices
                .filter(slice -> indexSupportOpt
                        .map(indexSupport -> !indexSupport.shouldSkipFileSlice(slice))
                        .orElse(true))
                .collect(toImmutableList());
        log.info("Listed partition [%s] on table %s.%s in %s ms",
                partitionInfo, tableHandle.getSchemaName(), tableHandle.getTableName(), timer.endTimer());
        return collect;
    }

    @Override
    public void close()
            throws IOException
    {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        if (indexLookup.isDone()) {
            closeResources();
            return;
        }
        // The caller has stopped waiting for the index lookup, because it timed out or the query was cancelled,
        // but the lookup can still read or even initialize the shared metadata. Close the metadata once the lookup
        // exits instead of blocking the caller. The scan is over by then, so a failure can only be logged.
        indexLookup.whenComplete((_, _) -> {
            try {
                closeResources();
            }
            catch (Throwable e) {
                log.warn(e, "Failed to close the metadata of table %s after the index lookup", tableHandle.getSchemaTableName());
            }
        });
    }

    private void closeResources()
            throws IOException
    {
        try (Closer closer = Closer.create()) {
            // The metadata-backed view owns the shared metadata. When no such view was
            // created, partition discovery or index pruning may still have initialized it.
            if (metadataFileSystemView != null) {
                closer.register(metadataFileSystemView::close);
            }
            else if (lazyTableMetadata.isInitialized()) {
                closer.register(() -> {
                    try {
                        lazyTableMetadata.get().close();
                    }
                    catch (Exception e) {
                        throw new IOException("Failed to close Hudi table metadata", e);
                    }
                });
            }
            if (lazyFileSystemView.isInitialized() && lazyFileSystemView.get() != metadataFileSystemView) {
                closer.register(lazyFileSystemView.get()::close);
            }
        }
    }
}
