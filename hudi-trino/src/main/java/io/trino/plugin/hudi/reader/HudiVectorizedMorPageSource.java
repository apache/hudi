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
package io.trino.plugin.hudi.reader;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.plugin.hive.HiveColumnHandle;
import io.trino.plugin.hudi.util.HudiAvroSerializer;
import io.trino.plugin.hudi.util.PrefilledColumnValues;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.metrics.Metric;
import io.trino.spi.metrics.Metrics;
import org.apache.avro.Schema;
import org.apache.avro.generic.IndexedRecord;
import org.apache.hudi.common.config.RecordMergeMode;
import org.apache.hudi.common.engine.RecordContext;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.schema.HoodieSchemaField;
import org.apache.hudi.common.table.read.BufferedRecord;
import org.apache.hudi.common.table.read.BufferedRecordMerger;
import org.apache.hudi.common.table.read.BufferedRecords;
import org.apache.hudi.common.util.ObjectSizeCalculator;
import org.apache.hudi.common.util.Option;

import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.ObjLongConsumer;
import java.util.function.UnaryOperator;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.trino.plugin.hudi.HudiErrorCode.HUDI_CURSOR_ERROR;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.util.Objects.requireNonNull;

/**
 * The page source of a vectorized MOR read: the pages of the base file pass through as they are read, minus the rows a
 * log record replaces or deletes, and the merged log records are appended to pages of their own.
 * <p>
 * The log records of the file slice are loaded before the base file is opened. With positional merge they are keyed by
 * the base file row they replace and matched through the parquet row index, so a base page with no log position
 * between its first and last row index is returned without looking at its rows, and the record key is never read.
 * Without positions they are matched by the {@code _hoodie_record_key} of each base row.
 */
public final class HudiVectorizedMorPageSource
        implements ConnectorPageSource
{
    /**
     * Connector metric counting the splits read by the vectorized MOR read.
     */
    public static final String VECTORIZED_MOR_SPLITS = "hudiVectorizedMorSplits";

    /**
     * Connector metric counting the vectorized MOR splits whose log records matched base rows by position.
     */
    public static final String POSITION_MERGE_SPLITS = "hudiPositionMergeSplits";

    /**
     * Connector metric counting the vectorized MOR splits that read the base file opened while their log records loaded.
     */
    public static final String EARLY_BASE_OPEN_SPLITS = "hudiEarlyBaseOpenSplits";

    /**
     * Connector metric counting the vectorized MOR splits that dropped a base file opened while their log records loaded,
     * because the records matched base rows by key.
     */
    public static final String EARLY_BASE_DISCARDED_SPLITS = "hudiEarlyBaseDiscardedSplits";

    /**
     * Whether a split opened its base file while its log records loaded, and whether it read that page source.
     */
    public enum EarlyBaseOpen
    {
        NONE,
        USED,
        DISCARDED,
    }

    // Log records whose deep size is measured to estimate the memory of all of them
    private static final int SIZE_SAMPLES = 16;

    private final ConnectorPageSource basePageSource;
    private final LogRecordMatcher matcher;
    private final int matchChannel;
    private final RecordMergeMode mergeMode;
    private final BufferedRecordMerger<IndexedRecord> merger;
    private final Optional<BaseOrderingValues> baseOrderingValues;
    private final Optional<UnaryOperator<IndexedRecord>> outputConverter;
    private final List<HiveColumnHandle> outputColumns;
    // Output channel to base page channel, or -1 for a prefilled column
    private final int[] outputToBaseChannel;
    private final PrefilledColumnValues prefilledColumnValues;
    private final PageBuilder pageBuilder;
    private final HudiAvroSerializer serializer;
    private final long logRecordsRetainedBytes;
    private final Metrics metrics;
    private final ArrayDeque<SourcePage> ready = new ArrayDeque<>();

    private boolean baseFinished;
    private Iterator<BufferedRecord<IndexedRecord>> leftovers;
    private boolean finished;

    private HudiVectorizedMorPageSource(
            ConnectorPageSource basePageSource,
            LogRecordMatcher matcher,
            int matchChannel,
            RecordMergeMode mergeMode,
            BufferedRecordMerger<IndexedRecord> merger,
            Optional<BaseOrderingValues> baseOrderingValues,
            Optional<UnaryOperator<IndexedRecord>> outputConverter,
            List<HiveColumnHandle> outputColumns,
            int[] outputToBaseChannel,
            PrefilledColumnValues prefilledColumnValues,
            EarlyBaseOpen earlyBaseOpen)
    {
        this.basePageSource = requireNonNull(basePageSource, "basePageSource is null");
        this.matcher = requireNonNull(matcher, "matcher is null");
        this.matchChannel = matchChannel;
        this.mergeMode = requireNonNull(mergeMode, "mergeMode is null");
        this.merger = requireNonNull(merger, "merger is null");
        this.baseOrderingValues = requireNonNull(baseOrderingValues, "baseOrderingValues is null");
        this.outputConverter = requireNonNull(outputConverter, "outputConverter is null");
        this.outputColumns = List.copyOf(outputColumns);
        this.outputToBaseChannel = outputToBaseChannel.clone();
        this.prefilledColumnValues = requireNonNull(prefilledColumnValues, "prefilledColumnValues is null");
        this.pageBuilder = new PageBuilder(outputColumns.stream().map(HiveColumnHandle::getType).toList());
        this.serializer = new HudiAvroSerializer(this.outputColumns, prefilledColumnValues);
        this.logRecordsRetainedBytes = matcher.retainedSizeInBytes();
        Map<String, Metric<?>> metrics = new HashMap<>();
        metrics.put(VECTORIZED_MOR_SPLITS, new LongCount(1));
        // A split without log records takes the positional path, but merges nothing by position
        if (matcher instanceof PositionMatcher positionMatcher && positionMatcher.positions.length > 0) {
            metrics.put(POSITION_MERGE_SPLITS, new LongCount(1));
        }
        switch (earlyBaseOpen) {
            case USED -> metrics.put(EARLY_BASE_OPEN_SPLITS, new LongCount(1));
            case DISCARDED -> metrics.put(EARLY_BASE_DISCARDED_SPLITS, new LongCount(1));
            case NONE -> {}
        }
        this.metrics = new Metrics(metrics);
    }

    /**
     * The log records of a file slice, as {@link org.apache.hudi.common.table.read.HoodieFileGroupReader#getLogRecordsByPositionOrKey}
     * returns them, ready to be matched to base rows: by row position when {@code byPosition} and every key is a
     * position, by record key when every key is a record key. Empty when the keys mix the two, as after a fallback to
     * key-based merging that kept position deletes, or when a record's schema lacks a field of {@code requiredSchema},
     * as the records of a partial update block do.
     */
    public static Optional<LogRecordMatcher> logRecordMatcher(Map<Serializable, BufferedRecord<IndexedRecord>> records, boolean byPosition, HoodieSchema requiredSchema)
    {
        Set<Schema> completeSchemas = Collections.newSetFromMap(new IdentityHashMap<>());
        for (BufferedRecord<IndexedRecord> record : records.values()) {
            IndexedRecord data = record.getRecord();
            if (data != null && !completeSchemas.contains(data.getSchema())) {
                for (HoodieSchemaField field : requiredSchema.getFields()) {
                    if (data.getSchema().getField(field.name()) == null) {
                        return Optional.empty();
                    }
                }
                completeSchemas.add(data.getSchema());
            }
        }
        if (byPosition) {
            return PositionMatcher.of(records).map(LogRecordMatcher.class::cast);
        }
        return KeyMatcher.of(records).map(LogRecordMatcher.class::cast);
    }

    /**
     * @param basePageSource the base file read in channels that hold the output data columns, the match column at
     * {@code matchChannel} (the parquet row index for a position matcher, {@code _hoodie_record_key} for a key matcher)
     * and, under event-time ordering, the ordering fields {@code baseOrderingValues} reads
     * @param outputToBaseChannel for each output column, its base page channel, or -1 for a column of
     * {@code prefilledColumnValues}
     */
    public static HudiVectorizedMorPageSource create(
            ConnectorPageSource basePageSource,
            LogRecordMatcher matcher,
            int matchChannel,
            RecordMergeMode mergeMode,
            BufferedRecordMerger<IndexedRecord> merger,
            Optional<BaseOrderingValues> baseOrderingValues,
            Option<UnaryOperator<IndexedRecord>> outputConverter,
            List<HiveColumnHandle> outputColumns,
            int[] outputToBaseChannel,
            PrefilledColumnValues prefilledColumnValues,
            EarlyBaseOpen earlyBaseOpen)
    {
        if (mergeMode != RecordMergeMode.COMMIT_TIME_ORDERING && mergeMode != RecordMergeMode.EVENT_TIME_ORDERING) {
            throw new IllegalArgumentException("The vectorized MOR read merges by commit time or event time, not " + mergeMode);
        }
        if (mergeMode == RecordMergeMode.EVENT_TIME_ORDERING && baseOrderingValues.isEmpty()) {
            throw new IllegalArgumentException("An event time merge needs the ordering values of base rows");
        }
        return new HudiVectorizedMorPageSource(
                basePageSource,
                matcher,
                matchChannel,
                mergeMode,
                merger,
                baseOrderingValues,
                outputConverter.isPresent() ? Optional.of(outputConverter.get()) : Optional.empty(),
                outputColumns,
                outputToBaseChannel,
                prefilledColumnValues,
                earlyBaseOpen);
    }

    @Override
    public long getCompletedBytes()
    {
        return basePageSource.getCompletedBytes();
    }

    @Override
    public OptionalLong getCompletedPositions()
    {
        return basePageSource.getCompletedPositions();
    }

    @Override
    public long getReadTimeNanos()
    {
        return basePageSource.getReadTimeNanos();
    }

    @Override
    public boolean isFinished()
    {
        return finished;
    }

    @Override
    public SourcePage getNextSourcePage()
    {
        while (true) {
            if (!ready.isEmpty()) {
                return ready.poll();
            }
            if (!baseFinished) {
                SourcePage page = basePageSource.getNextSourcePage();
                if (page == null) {
                    if (!basePageSource.isFinished()) {
                        return null;
                    }
                    baseFinished = true;
                    leftovers = matcher.leftovers();
                }
                else {
                    mergeBasePage(page);
                }
                continue;
            }
            // Log records no base row took: base rows the base read skipped, or records without a base row
            while (leftovers.hasNext() && !pageBuilder.isFull()) {
                appendLogRecord(leftovers.next());
            }
            if (!pageBuilder.isEmpty()) {
                return flushLogRows();
            }
            if (!leftovers.hasNext()) {
                finished = true;
                return null;
            }
        }
    }

    private void mergeBasePage(SourcePage page)
    {
        int positionCount = page.getPositionCount();
        if (positionCount == 0) {
            return;
        }
        Block matchBlock = page.getBlock(matchChannel);
        int[] dropped = matcher.matchPage(matchBlock, positionCount, this::mergeRow, page);
        if (dropped == null || dropped[0] == 0) {
            ready.add(new OutputPage(page, outputToBaseChannel, outputColumns, prefilledColumnValues));
        }
        else {
            int droppedCount = dropped[0];
            int kept = positionCount - droppedCount;
            if (kept > 0) {
                int[] keep = new int[kept];
                int keepCount = 0;
                int next = 1;
                for (int position = 0; position < positionCount; position++) {
                    if (next <= droppedCount && dropped[next] == position) {
                        next++;
                    }
                    else {
                        keep[keepCount++] = position;
                    }
                }
                page.selectPositions(keep, 0, kept);
                ready.add(new OutputPage(page, outputToBaseChannel, outputColumns, prefilledColumnValues));
            }
        }
        if (pageBuilder.isFull()) {
            ready.add(flushLogRows());
        }
    }

    /**
     * Merges the log record of base row {@code position} into the output and returns whether the base row stays.
     */
    private boolean mergeRow(SourcePage page, int position, BufferedRecord<IndexedRecord> logRecord)
    {
        try {
            if (mergeMode == RecordMergeMode.COMMIT_TIME_ORDERING) {
                appendLogRecord(logRecord);
                return false;
            }
            BufferedRecord<IndexedRecord> baseRecord = baseOrderingValues.orElseThrow().baseRecord(page, position);
            BufferedRecord<IndexedRecord> result = merger.finalMerge(baseRecord, logRecord);
            if (result == baseRecord) {
                return true;
            }
            appendLogRecord(result);
            return false;
        }
        catch (IOException e) {
            throw new TrinoException(HUDI_CURSOR_ERROR, "Failed to merge a log record into a base row", e);
        }
    }

    private void appendLogRecord(BufferedRecord<IndexedRecord> record)
    {
        if (record.isDelete() || record.getRecord() == null) {
            return;
        }
        IndexedRecord data = record.getRecord();
        serializer.buildRecordInPage(pageBuilder, outputConverter.isPresent() ? outputConverter.get().apply(data) : data);
    }

    private SourcePage flushLogRows()
    {
        Page page = pageBuilder.build();
        pageBuilder.reset();
        return SourcePage.create(page);
    }

    @Override
    public long getMemoryUsage()
    {
        return basePageSource.getMemoryUsage() + pageBuilder.getRetainedSizeInBytes() + logRecordsRetainedBytes;
    }

    @Override
    public void close()
            throws IOException
    {
        basePageSource.close();
    }

    @Override
    public CompletableFuture<?> isBlocked()
    {
        return basePageSource.isBlocked();
    }

    @Override
    public Metrics getMetrics()
    {
        return basePageSource.getMetrics().mergeWith(metrics);
    }

    @FunctionalInterface
    interface RowMerger
    {
        boolean merge(SourcePage page, int position, BufferedRecord<IndexedRecord> logRecord);
    }

    /**
     * Finds the log records of the rows of base pages.
     */
    public sealed interface LogRecordMatcher
            permits PositionMatcher, KeyMatcher
    {
        /**
         * Hands each base row of the page that has a log record to {@code merger}, and returns the rows the merger
         * drops as {@code [count, position...]} in ascending order, or null when no row of the page can have one.
         */
        int[] matchPage(Block matchBlock, int positionCount, RowMerger merger, SourcePage page);

        /**
         * The log records no base row took.
         */
        Iterator<BufferedRecord<IndexedRecord>> leftovers();

        long retainedSizeInBytes();
    }

    /**
     * Positional merge: the log records sorted by the base file row they replace, walked with the row index of the base
     * pages, which ascends through the file.
     */
    static final class PositionMatcher
            implements LogRecordMatcher
    {
        private static final long MAX_PACKED_POSITION = Integer.MAX_VALUE;

        private final long[] positions;
        private final BufferedRecord<IndexedRecord>[] records;
        private final long retainedSizeInBytes;
        private int cursor;

        private PositionMatcher(long[] positions, BufferedRecord<IndexedRecord>[] records)
        {
            this.positions = positions;
            this.records = records;
            this.retainedSizeInBytes = estimateRetainedSize(Arrays.asList(records)) + (long) Long.BYTES * positions.length;
        }

        @SuppressWarnings("unchecked")
        static Optional<PositionMatcher> of(Map<Serializable, BufferedRecord<IndexedRecord>> records)
        {
            int count = records.size();
            BufferedRecord<IndexedRecord>[] unsorted = new BufferedRecord[count];
            // Each position is packed above its index into the unsorted records, so one primitive sort orders both
            long[] packed = new long[count];
            int index = 0;
            for (Map.Entry<Serializable, BufferedRecord<IndexedRecord>> entry : records.entrySet()) {
                if (!(entry.getKey() instanceof Long position) || position < 0 || position > MAX_PACKED_POSITION) {
                    return Optional.empty();
                }
                unsorted[index] = entry.getValue();
                packed[index] = (position << 32) | index;
                index++;
            }
            Arrays.sort(packed);
            long[] positions = new long[count];
            BufferedRecord<IndexedRecord>[] sorted = new BufferedRecord[count];
            for (int i = 0; i < count; i++) {
                positions[i] = packed[i] >>> 32;
                sorted[i] = unsorted[(int) packed[i]];
            }
            return Optional.of(new PositionMatcher(positions, sorted));
        }

        @Override
        public int[] matchPage(Block rowIndexBlock, int positionCount, RowMerger merger, SourcePage page)
        {
            long first = BIGINT.getLong(rowIndexBlock, 0);
            long last = BIGINT.getLong(rowIndexBlock, positionCount - 1);
            while (cursor < positions.length && positions[cursor] < first) {
                cursor++;
            }
            if (cursor >= positions.length || positions[cursor] > last) {
                return null;
            }
            // A page of consecutive rows, as without page pruning, maps a row index to its position directly
            boolean consecutive = last - first == positionCount - 1;
            int[] dropped = null;
            int droppedCount = 0;
            int low = 0;
            for (; cursor < positions.length && positions[cursor] <= last; cursor++) {
                int position = consecutive
                        ? (int) (positions[cursor] - first)
                        : find(rowIndexBlock, low, positionCount, positions[cursor]);
                if (position < 0) {
                    // The base read skipped this row: its log record stays a leftover
                    continue;
                }
                low = position + 1;
                BufferedRecord<IndexedRecord> record = records[cursor];
                records[cursor] = null;
                if (!merger.merge(page, position, record)) {
                    if (dropped == null) {
                        dropped = new int[Math.min(positionCount, positions.length - cursor) + 1];
                    }
                    dropped[++droppedCount] = position;
                }
            }
            if (dropped == null) {
                return new int[] {0};
            }
            dropped[0] = droppedCount;
            return dropped;
        }

        private static int find(Block rowIndexBlock, int low, int high, long rowIndex)
        {
            int left = low;
            int right = high - 1;
            while (left <= right) {
                int middle = (left + right) >>> 1;
                long value = BIGINT.getLong(rowIndexBlock, middle);
                if (value < rowIndex) {
                    left = middle + 1;
                }
                else if (value > rowIndex) {
                    right = middle - 1;
                }
                else {
                    return middle;
                }
            }
            return -1;
        }

        @Override
        public Iterator<BufferedRecord<IndexedRecord>> leftovers()
        {
            return Arrays.stream(records).filter(record -> record != null).iterator();
        }

        @Override
        public long retainedSizeInBytes()
        {
            return retainedSizeInBytes;
        }
    }

    /**
     * Key-based merge: a hash lookup of the record key of each base row. A delete stays in the map after a base row
     * takes it, so every base row with the key merges with it, as the merge read applies a delete to each of them.
     */
    static final class KeyMatcher
            implements LogRecordMatcher
    {
        private final Map<Slice, BufferedRecord<IndexedRecord>> byKey;
        private final long retainedSizeInBytes;

        private KeyMatcher(Map<Slice, BufferedRecord<IndexedRecord>> byKey)
        {
            this.byKey = byKey;
            this.retainedSizeInBytes = estimateRetainedSize(byKey.values());
        }

        static Optional<KeyMatcher> of(Map<Serializable, BufferedRecord<IndexedRecord>> records)
        {
            Map<Slice, BufferedRecord<IndexedRecord>> byKey = new HashMap<>(records.size() * 2);
            for (Map.Entry<Serializable, BufferedRecord<IndexedRecord>> entry : records.entrySet()) {
                if (!(entry.getKey() instanceof String key)) {
                    return Optional.empty();
                }
                byKey.put(Slices.utf8Slice(key), entry.getValue());
            }
            return Optional.of(new KeyMatcher(byKey));
        }

        @Override
        public int[] matchPage(Block recordKeyBlock, int positionCount, RowMerger merger, SourcePage page)
        {
            if (byKey.isEmpty()) {
                return null;
            }
            int[] dropped = null;
            int droppedCount = 0;
            for (int position = 0; position < positionCount; position++) {
                if (recordKeyBlock.isNull(position)) {
                    continue;
                }
                Slice key = VARCHAR.getSlice(recordKeyBlock, position);
                BufferedRecord<IndexedRecord> record = byKey.get(key);
                if (record == null) {
                    continue;
                }
                if (!record.isDelete()) {
                    byKey.remove(key);
                }
                if (!merger.merge(page, position, record)) {
                    if (dropped == null) {
                        dropped = new int[positionCount + 1];
                    }
                    dropped[++droppedCount] = position;
                }
            }
            if (dropped == null) {
                return new int[] {0};
            }
            dropped[0] = droppedCount;
            return dropped;
        }

        @Override
        public Iterator<BufferedRecord<IndexedRecord>> leftovers()
        {
            return byKey.values().iterator();
        }

        @Override
        public long retainedSizeInBytes()
        {
            return retainedSizeInBytes;
        }
    }

    /**
     * The memory of {@code records}, from the deep size of the first few, without the schema their Avro records share.
     */
    private static long estimateRetainedSize(Collection<BufferedRecord<IndexedRecord>> records)
    {
        long sampledBytes = 0;
        int samples = 0;
        int count = 0;
        Schema lastSchema = null;
        long lastSchemaBytes = 0;
        for (BufferedRecord<IndexedRecord> record : records) {
            if (record == null) {
                continue;
            }
            count++;
            if (samples < SIZE_SAMPLES) {
                sampledBytes += ObjectSizeCalculator.getObjectSize(record);
                if (record.getRecord() != null) {
                    if (record.getRecord().getSchema() != lastSchema) {
                        lastSchema = record.getRecord().getSchema();
                        lastSchemaBytes = ObjectSizeCalculator.getObjectSize(lastSchema);
                    }
                    sampledBytes -= lastSchemaBytes;
                }
                samples++;
            }
        }
        return samples == 0 ? 0 : Math.max(0, sampledBytes) / samples * count;
    }

    /**
     * Builds the record of a base row an event time merge compares with its log record. The row's ordering fields are
     * read from their base page channels into an Avro record by {@link HudiAvroSerializer#serialize}, as the merge read
     * builds its base records, and the ordering value is taken from it by the reader context's {@link RecordContext}, so
     * it has the type of the ordering values of the log records.
     */
    public static final class BaseOrderingValues
    {
        private final RecordContext<IndexedRecord> recordContext;
        private final HoodieSchema orderingSchema;
        private final HudiAvroSerializer serializer;
        private final int[] channels;
        private final List<String> orderingFieldNames;
        private SourcePage currentPage;
        private Page currentOrderingPage;

        /**
         * @param orderingSchema a record schema of the ordering fields, typed as in the table schema
         * @param orderingColumns the column of each ordering field, in the order of {@code channels}
         * @param channels the base page channel of each ordering field
         */
        public BaseOrderingValues(
                RecordContext<IndexedRecord> recordContext,
                HoodieSchema orderingSchema,
                List<HiveColumnHandle> orderingColumns,
                PrefilledColumnValues prefilledColumnValues,
                int[] channels,
                List<String> orderingFieldNames)
        {
            this.recordContext = requireNonNull(recordContext, "recordContext is null");
            this.orderingSchema = requireNonNull(orderingSchema, "orderingSchema is null");
            this.serializer = new HudiAvroSerializer(orderingColumns, prefilledColumnValues, orderingSchema.toAvroSchema());
            this.channels = channels.clone();
            this.orderingFieldNames = List.copyOf(orderingFieldNames);
        }

        BufferedRecord<IndexedRecord> baseRecord(SourcePage page, int position)
        {
            if (page != currentPage) {
                Block[] blocks = new Block[channels.length];
                for (int field = 0; field < channels.length; field++) {
                    blocks[field] = page.getBlock(channels[field]);
                }
                currentOrderingPage = new Page(page.getPositionCount(), blocks);
                currentPage = page;
            }
            IndexedRecord record = serializer.serialize(currentOrderingPage, position);
            Comparable<?> orderingValue = recordContext.getOrderingValue(record, orderingSchema, orderingFieldNames);
            return BufferedRecords.fromEngineRecord(record, orderingSchema, recordContext, orderingValue, null, false);
        }
    }

    /**
     * A base page in output channels: data columns are base page channels, loaded on first access, and the other columns
     * are constant blocks of the split's prefilled values.
     */
    private static final class OutputPage
            implements SourcePage
    {
        private static final long INSTANCE_SIZE = instanceSize(OutputPage.class);

        private final SourcePage basePage;
        private final int[] outputToBaseChannel;
        private final List<HiveColumnHandle> outputColumns;
        private final PrefilledColumnValues prefilledColumnValues;
        private final Block[] prefilledBlocks;

        private OutputPage(SourcePage basePage, int[] outputToBaseChannel, List<HiveColumnHandle> outputColumns, PrefilledColumnValues prefilledColumnValues)
        {
            this.basePage = basePage;
            this.outputToBaseChannel = outputToBaseChannel;
            this.outputColumns = outputColumns;
            this.prefilledColumnValues = prefilledColumnValues;
            this.prefilledBlocks = new Block[outputToBaseChannel.length];
        }

        @Override
        public int getPositionCount()
        {
            return basePage.getPositionCount();
        }

        @Override
        public long getSizeInBytes()
        {
            return basePage.getSizeInBytes();
        }

        @Override
        public long getRetainedSizeInBytes()
        {
            return INSTANCE_SIZE + basePage.getRetainedSizeInBytes();
        }

        @Override
        public void retainedBytesForEachPart(ObjLongConsumer<Object> consumer)
        {
            consumer.accept(this, INSTANCE_SIZE);
            basePage.retainedBytesForEachPart(consumer);
        }

        @Override
        public int getChannelCount()
        {
            return outputToBaseChannel.length;
        }

        @Override
        public Block getBlock(int channel)
        {
            int baseChannel = outputToBaseChannel[channel];
            if (baseChannel >= 0) {
                return basePage.getBlock(baseChannel);
            }
            Block block = prefilledBlocks[channel];
            if (block == null) {
                block = prefilledColumnValues.toRleBlock(outputColumns.get(channel), basePage.getPositionCount());
                prefilledBlocks[channel] = block;
            }
            return block;
        }

        @Override
        public Page getPage()
        {
            Block[] blocks = new Block[outputToBaseChannel.length];
            for (int channel = 0; channel < blocks.length; channel++) {
                blocks[channel] = getBlock(channel);
            }
            return new Page(getPositionCount(), blocks);
        }

        @Override
        public void selectPositions(int[] positions, int offset, int size)
        {
            basePage.selectPositions(positions, offset, size);
            Arrays.fill(prefilledBlocks, null);
        }
    }
}
