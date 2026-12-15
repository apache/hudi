// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! A native Hudi table scan, reading file slices through hudi-rs.
//!
//! The Spark driver plans the read (file listing, partition pruning, slice
//! grouping as of the query instant) and ships each task its file slices plus
//! the table base URI. hudi-rs opens the table from `hoodie.properties` under
//! that URI, so merge mode, ordering field, and table version never travel in
//! the plan; this operator only reads the named slices and projects the
//! requested columns. The tasks of one process share the opened table and its
//! readers for as long as the driver's timeline is unchanged.

use std::collections::HashMap;
use std::fmt;
use std::hash::Hash;
use std::sync::{Arc, LazyLock, Mutex, PoisonError};

use arrow::array::{Array as _, RecordBatch, RecordBatchOptions};
use arrow::compute::cast;
use arrow::datatypes::SchemaRef;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result as DFResult};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
};
use futures::future::{BoxFuture, FutureExt, Shared};
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use hudi::file_group::reader::FileGroupReader;
use hudi::table::builder::TableBuilder;
use hudi::table::{ReadOptions, Table};
use object_store::ObjectStore;
use tokio::sync::{mpsc, Semaphore};
use tokio::task::AbortHandle;

/// Opened tables kept by this process. A task that finds its table here skips
/// reading `hoodie.properties`, the global config file and the timeline.
const TABLE_CACHE_CAPACITY: usize = 32;
/// Readers kept by this process. A reader holds the table schema it resolved
/// from the latest commit, which a task finding one here does not read again.
const READER_CACHE_CAPACITY: usize = 64;
/// File slices a partition reads at once: the one being consumed, and the next
/// one, which opens and reads ahead meanwhile if it has no log files, and opens
/// ahead if it has log files and a permit is free.
const SLICES_IN_FLIGHT: usize = 2;
/// Batches a slice read may produce ahead of its consumer.
const SLICE_READ_AHEAD: usize = 2;

/// Slices with log files this process opens ahead of their consumer. Each holds
/// a merge buffer on top of the one its partition is reading, so the count, a
/// quarter of the runtime's workers (sized from the executor's cores, not the
/// node's), bounds that extra memory for the whole executor rather than adding a
/// buffer per task. First used inside the runtime, which `read_slice` checks.
static LOG_SLICES_OPENED_AHEAD: LazyLock<Arc<Semaphore>> = LazyLock::new(|| {
    let workers = tokio::runtime::Handle::current().metrics().num_workers();
    Arc::new(Semaphore::new((workers / 4).max(1)))
});

/// What a task's table is opened from. The timeline snapshot changes with every
/// instant added to, completed on or removed from the active timeline the
/// driver planned against, and with every table config change, so an entry
/// never serves a plan newer than the timeline and config it read.
#[derive(Clone, PartialEq, Eq, Hash)]
struct TableKey {
    base_uri: String,
    timeline_snapshot: String,
    options: Vec<(String, String)>,
    object_store_options: Vec<(String, String)>,
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct ReaderKey {
    table: TableKey,
    projection: Vec<String>,
    batch_size: usize,
}

/// A bounded map; the least recently used entry goes first.
struct Lru<K, V> {
    capacity: usize,
    clock: u64,
    entries: HashMap<K, (u64, Arc<V>)>,
}

impl<K: Clone + Eq + Hash, V> Lru<K, V> {
    fn new(capacity: usize) -> Self {
        Self {
            capacity,
            clock: 0,
            entries: HashMap::new(),
        }
    }

    fn get(&mut self, key: &K) -> Option<Arc<V>> {
        self.clock += 1;
        let clock = self.clock;
        self.entries.get_mut(key).map(|(used, value)| {
            *used = clock;
            Arc::clone(value)
        })
    }

    fn insert(&mut self, key: K, value: Arc<V>) {
        if self.entries.len() >= self.capacity && !self.entries.contains_key(&key) {
            let oldest = self
                .entries
                .iter()
                .min_by_key(|(_, (used, _))| *used)
                .map(|(key, _)| key.clone());
            if let Some(oldest) = oldest {
                self.entries.remove(&oldest);
            }
        }
        self.entries.insert(key, (self.clock, value));
    }

    /// Removes the entry only if it is still `value`, so a failed open never
    /// evicts a newer one stored under the same key.
    fn remove_if_same(&mut self, key: &K, value: &Arc<V>) {
        if matches!(self.entries.get(key), Some((_, current)) if Arc::ptr_eq(current, value)) {
            self.entries.remove(key);
        }
    }
}

/// An open in progress or done, shared by every task that asks for the same
/// key while it runs, so concurrent first users open once. A failed open is
/// removed from the cache: the tasks already waiting on it get its error at
/// once, and the next task opens afresh.
type Opening<V> = Shared<BoxFuture<'static, Result<Arc<V>, Arc<str>>>>;
type Cache<K, V> = Mutex<Lru<K, Opening<V>>>;

static TABLES: LazyLock<Cache<TableKey, Table>> =
    LazyLock::new(|| Mutex::new(Lru::new(TABLE_CACHE_CAPACITY)));
static READERS: LazyLock<Cache<ReaderKey, FileGroupReader>> =
    LazyLock::new(|| Mutex::new(Lru::new(READER_CACHE_CAPACITY)));

async fn open_shared<K, V>(
    cache: &'static Cache<K, V>,
    key: &K,
    open: impl FnOnce() -> BoxFuture<'static, DFResult<V>>,
) -> DFResult<Arc<V>>
where
    K: Clone + Eq + Hash,
    V: Send + Sync + 'static,
{
    let opening = {
        let mut lru = cache.lock().unwrap_or_else(PoisonError::into_inner);
        match lru.get(key) {
            Some(opening) => opening,
            None => {
                let open = open();
                let opening: Arc<Opening<V>> = Arc::new(
                    async move {
                        open.await
                            .map(Arc::new)
                            .map_err(|e| Arc::<str>::from(e.to_string()))
                    }
                    .boxed()
                    .shared(),
                );
                lru.insert(key.clone(), Arc::clone(&opening));
                opening
            }
        }
    };
    match (*opening).clone().await {
        Ok(value) => Ok(value),
        Err(message) => {
            cache
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove_if_same(key, &opening);
            Err(DataFusionError::Execution(message.to_string()))
        }
    }
}

fn sorted_entries(map: &HashMap<String, String>) -> Vec<(String, String)> {
    let mut entries: Vec<_> = map.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
    entries.sort();
    entries
}

async fn open_table(key: TableKey, object_store: Option<Arc<dyn ObjectStore>>) -> DFResult<Table> {
    // hudi-rs takes the read options (the query instant) per read, not on the
    // table.
    let table_opts: Vec<(&str, &str)> = key
        .options
        .iter()
        .filter(|(k, _)| !k.starts_with("hoodie.read."))
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    let mut builder = TableBuilder::from_base_uri(&key.base_uri).with_options(table_opts);
    if let Some(store) = object_store {
        builder = builder.with_object_store(store);
    }
    builder.build().await.map_err(|e| {
        DataFusionError::Execution(format!("failed to open Hudi table {}: {e}", key.base_uri))
    })
}

async fn create_reader(table: Arc<Table>, read_options: ReadOptions) -> DFResult<FileGroupReader> {
    table
        .create_file_group_reader_with_options(
            Some(&read_options),
            std::iter::empty::<(&str, String)>(),
        )
        .await
        .map_err(|e| {
            DataFusionError::Execution(format!(
                "failed to create a reader for Hudi table {}: {e}",
                table.base_url()
            ))
        })
}

/// The reader comes from an opened table rather than from the base URI alone
/// so that it knows the table's current schema: a base file written before a
/// column was added lacks that column, and only a reader holding the table
/// schema null-fills it (and casts a widened column) as the JVM reader does.
async fn file_group_reader(
    key: &ReaderKey,
    object_store: Option<Arc<dyn ObjectStore>>,
    read_options: &ReadOptions,
) -> DFResult<Arc<FileGroupReader>> {
    let read_options = read_options.clone();
    // Without a snapshot of the timeline the driver planned against, nothing
    // tells a cached table from a stale one.
    if key.table.timeline_snapshot.is_empty() {
        let table = Arc::new(open_table(key.table.clone(), object_store).await?);
        return Ok(Arc::new(create_reader(table, read_options).await?));
    }
    let table_key = key.table.clone();
    open_shared(LazyLock::force(&READERS), key, move || {
        async move {
            let cache_key = table_key.clone();
            let table = open_shared(LazyLock::force(&TABLES), &cache_key, move || {
                open_table(table_key, object_store).boxed()
            })
            .await?;
            create_reader(table, read_options).await
        }
        .boxed()
    })
    .await
}

/// 1582-10-15, the first day of the Gregorian calendar, in days since the epoch.
const FIRST_GREGORIAN_DAY: i64 = -141_427;
/// 1900-01-01T00:00:00Z in seconds since the epoch.
const FIRST_UNREBASED_TIMESTAMP_SECONDS: i64 = -2_208_988_800;

/// Spark rebases dates before the Gregorian switch and timestamps before 1900 that a writer
/// stored in the hybrid Julian calendar, and on a slice with log files hudi-rs merges values as
/// stored. Every later value reads the same under every rebase policy, so a merged read that
/// meets an earlier one stops rather than return a value the JVM read could differ on.
fn check_rebase_free(batch: &RecordBatch, base_file_path: &str) -> DFResult<()> {
    use arrow::array::{AsArray, PrimitiveArray};
    use arrow::datatypes::{
        ArrowPrimitiveType, DataType, Date32Type, Date64Type, TimeUnit, TimestampMicrosecondType,
        TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType,
    };
    fn min_below<T: ArrowPrimitiveType>(array: &PrimitiveArray<T>, bound: i64) -> bool
    where
        T::Native: Into<i64>,
    {
        arrow::compute::min(array).is_some_and(|m| m.into() < bound)
    }
    for (field, column) in batch.schema().fields().iter().zip(batch.columns()) {
        let early = match field.data_type() {
            DataType::Date32 => min_below(column.as_primitive::<Date32Type>(), FIRST_GREGORIAN_DAY),
            DataType::Date64 => min_below(
                column.as_primitive::<Date64Type>(),
                FIRST_GREGORIAN_DAY * 86_400_000,
            ),
            DataType::Timestamp(unit, _) => {
                let s = FIRST_UNREBASED_TIMESTAMP_SECONDS;
                match unit {
                    TimeUnit::Second => min_below(column.as_primitive::<TimestampSecondType>(), s),
                    TimeUnit::Millisecond => {
                        min_below(column.as_primitive::<TimestampMillisecondType>(), s * 1_000)
                    }
                    TimeUnit::Microsecond => min_below(
                        column.as_primitive::<TimestampMicrosecondType>(),
                        s * 1_000_000,
                    ),
                    TimeUnit::Nanosecond => min_below(
                        column.as_primitive::<TimestampNanosecondType>(),
                        s * 1_000_000_000,
                    ),
                }
            }
            _ => false,
        };
        if early {
            return Err(DataFusionError::Execution(format!(
                "Hudi file slice {base_file_path} holds a {} value in column '{}' early enough \
                 for Spark to rebase it between calendars, which the native scan does not do. \
                 Set spark.comet.scan.hudi.enabled=false to read it on the JVM.",
                field.data_type(),
                field.name()
            )));
        }
    }
    Ok(())
}

/// Aborts a slice read whose consumer went away.
struct AbortOnDrop(AbortHandle);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Reads one file slice. A slice with no log files, on a Tokio runtime, reads
/// on its own task, so it opens and fetches its first batches while the
/// consumer is still on the previous slice. A slice with log files opens ahead
/// (its log scan and base footer, which are round trips) only while one of the
/// process's [`LOG_SLICES_OPENED_AHEAD`] permits is free, and otherwise when
/// consumed. On the streaming reader its merge still runs as it is consumed
/// (the row-based fallback merges during the open), and a dropped stream aborts
/// the open, so a LIMIT does not keep paying for it.
fn read_slice(
    reader: Arc<FileGroupReader>,
    read_options: ReadOptions,
    slice: HudiFileSliceSpec,
    check_calendar: bool,
) -> BoxStream<'static, DFResult<RecordBatch>> {
    let read_ahead = slice.log_file_paths.is_empty();
    let open = async move {
        let stream = reader
            .read_file_slice_from_paths_stream_with_base_file_size(
                &slice.base_file_path,
                slice.base_file_size,
                slice.log_file_paths.iter().map(|s| s.as_str()),
                &read_options,
            )
            .await
            .map_err(|e| {
                DataFusionError::Execution(format!(
                    "failed to open Hudi file slice {}: {e}",
                    slice.base_file_path
                ))
            })?;
        let base_file_path = slice.base_file_path;
        let checked = check_calendar && !slice.log_file_paths.is_empty();
        Ok::<_, DataFusionError>(stream.map(move |batch| {
            let batch = batch.map_err(|e| {
                DataFusionError::Execution(format!(
                    "failed to read Hudi file slice {base_file_path}: {e}"
                ))
            })?;
            if checked {
                check_rebase_free(&batch, &base_file_path)?;
            }
            Ok(batch)
        }))
    };
    if tokio::runtime::Handle::try_current().is_err() {
        return futures::stream::once(open).try_flatten().boxed();
    }
    if !read_ahead {
        let Ok(permit) = Arc::clone(&LOG_SLICES_OPENED_AHEAD).try_acquire_owned() else {
            return futures::stream::once(open).try_flatten().boxed();
        };
        let task = tokio::spawn(open);
        let abort = AbortOnDrop(task.abort_handle());
        // The permit covers the slice only until its consumer reaches it; from
        // then on its buffer is the one its partition reads.
        return futures::stream::once(async move {
            let _abort = abort;
            drop(permit);
            task.await.map_err(|e| {
                DataFusionError::Execution(format!("Hudi file slice open ended early: {e}"))
            })?
        })
        .try_flatten()
        .boxed();
    }
    let (tx, rx) = mpsc::channel(SLICE_READ_AHEAD);
    let task = tokio::spawn(async move {
        let mut batches = match open.await {
            Ok(batches) => batches,
            Err(e) => {
                let _ = tx.send(Err(e)).await;
                return;
            }
        };
        while let Some(batch) = batches.next().await {
            let failed = batch.is_err();
            if tx.send(batch).await.is_err() || failed {
                return;
            }
        }
    });
    let abort = AbortOnDrop(task.abort_handle());
    // The channel closes when the task ends; a task that panicked or was
    // cancelled before sending every batch surfaces as an error.
    futures::stream::unfold(
        (rx, Some(task), abort),
        |(mut rx, task, abort)| async move {
            if let Some(batch) = rx.recv().await {
                return Some((batch, (rx, task, abort)));
            }
            match task?.await {
                Ok(()) => None,
                Err(e) => Some((
                    Err(DataFusionError::Execution(format!(
                        "Hudi file slice read ended early: {e}"
                    ))),
                    (rx, None, abort),
                )),
            }
        },
    )
    .boxed()
}

/// One file slice assigned to this partition: a base file and the log files
/// whose records amend it.
#[derive(Debug, Clone)]
pub struct HudiFileSliceSpec {
    pub base_file_path: String,
    pub log_file_paths: Vec<String>,
    /// Size from the driver's listing; `None` makes the reader look it up.
    pub base_file_size: Option<u64>,
}

#[derive(Debug)]
pub struct HudiScanExec {
    table_base_uri: String,
    timeline_snapshot: String,
    options: HashMap<String, String>,
    object_store: Option<Arc<dyn ObjectStore>>,
    /// The settings `object_store` was built from; part of the cache key.
    object_store_options: HashMap<String, String>,
    output_schema: SchemaRef,
    file_slices: Vec<HudiFileSliceSpec>,
    /// Whether a slice with log files fails on a value Spark could rebase between
    /// calendars, rather than return it as stored; see [`check_rebase_free`].
    check_calendar: bool,
    plan_properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl HudiScanExec {
    pub fn new(
        table_base_uri: String,
        timeline_snapshot: String,
        options: HashMap<String, String>,
        object_store: Option<Arc<dyn ObjectStore>>,
        object_store_options: HashMap<String, String>,
        output_schema: SchemaRef,
        file_slices: Vec<HudiFileSliceSpec>,
    ) -> Self {
        let plan_properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&output_schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Self {
            table_base_uri,
            timeline_snapshot,
            options,
            object_store,
            object_store_options,
            output_schema,
            file_slices,
            check_calendar: false,
            plan_properties,
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }

    /// Fails a slice with log files on a value Spark could rebase between calendars.
    pub fn with_calendar_check(mut self, check_calendar: bool) -> Self {
        self.check_calendar = check_calendar;
        self
    }
}

/// Reorders and casts a batch's columns to the scan's output schema. hudi-rs
/// projects the requested columns but keeps the table schema's column order
/// and physical types; Spark expects its own order and logical types.
fn align_to_schema(batch: RecordBatch, schema: &SchemaRef) -> DFResult<RecordBatch> {
    let num_rows = batch.num_rows();
    let mut columns = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        let index = batch.schema().index_of(field.name()).map_err(|_| {
            DataFusionError::Execution(format!(
                "Hudi scan did not produce required column {}",
                field.name()
            ))
        })?;
        let column = batch.column(index);
        let column = if column.data_type() == field.data_type() {
            Arc::clone(column)
        } else {
            cast(column, field.data_type()).map_err(|e| {
                DataFusionError::Execution(format!(
                    "Hudi scan cannot cast column {} from {} to {}: {e}",
                    field.name(),
                    column.data_type(),
                    field.data_type()
                ))
            })?
        };
        columns.push(column);
    }
    RecordBatch::try_new_with_options(
        Arc::clone(schema),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(num_rows)),
    )
    .map_err(|e| DataFusionError::Execution(format!("Hudi scan batch assembly failed: {e}")))
}

impl DisplayAs for HudiScanExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "HudiScanExec: table={}, file_slices={}",
            self.table_base_uri,
            self.file_slices.len()
        )
    }
}

impl ExecutionPlan for HudiScanExec {
    fn name(&self) -> &str {
        "HudiScanExec"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.output_schema)
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.plan_properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(
        &self,
        _partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let table_key = TableKey {
            base_uri: self.table_base_uri.clone(),
            timeline_snapshot: self.timeline_snapshot.clone(),
            options: sorted_entries(&self.options),
            object_store_options: sorted_entries(&self.object_store_options),
        };
        let object_store = self.object_store.clone();
        let schema = Arc::clone(&self.output_schema);
        let slices = self.file_slices.clone();
        let check_calendar = self.check_calendar;
        let projection: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();
        let batch_size = context.session_config().batch_size();
        let baseline = BaselineMetrics::new(&self.metrics, 0);

        let batches = futures::stream::once(async move {
            // The projection is pushed into the base file read, and each slice
            // streams in batches of the session's batch size instead of being
            // read whole.
            let read_opts = table_key
                .options
                .iter()
                .filter(|(k, _)| k.starts_with("hoodie.read."))
                .map(|(k, v)| (k.as_str(), v.as_str()));
            let read_options = ReadOptions::new()
                .with_hudi_options(read_opts)
                .with_projection(projection.clone())
                .with_batch_size(batch_size)
                .map_err(|e| DataFusionError::Execution(format!("Hudi scan batch size: {e}")))?;
            let reader_key = ReaderKey {
                table: table_key,
                projection,
                batch_size,
            };
            let reader = file_group_reader(&reader_key, object_store, &read_options).await?;
            // Slices come out in order; buffering yields the next slice's
            // stream, already reading on its own task if it has no log files
            // or opening on one if it has log files and a permit is free,
            // while this one drains.
            let slice_streams = futures::stream::iter(slices)
                .map(move |slice| {
                    futures::future::ready(read_slice(
                        Arc::clone(&reader),
                        read_options.clone(),
                        slice,
                        check_calendar,
                    ))
                })
                .buffered(SLICES_IN_FLIGHT)
                .flatten();
            Ok::<_, DataFusionError>(slice_streams)
        })
        .try_flatten()
        .map(move |result| {
            let aligned = align_to_schema(result?, &schema)?;
            baseline.record_output(aligned.num_rows());
            Ok(aligned)
        });

        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.output_schema),
            batches.boxed(),
        )))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

#[cfg(test)]
mod rebase_free_tests {
    use super::*;
    use arrow::array::{Date32Array, TimestampMicrosecondArray};
    use arrow::datatypes::{DataType, Field, Schema, TimeUnit};

    fn batch(column: Arc<dyn arrow::array::Array>, data_type: DataType) -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("c", data_type, true)])),
            vec![column],
        )
        .unwrap()
    }

    #[test]
    fn hudi_merged_dates_from_the_gregorian_switch_read_as_stored() {
        let first = FIRST_GREGORIAN_DAY as i32;
        let ok = batch(
            Arc::new(Date32Array::from(vec![Some(first), None, Some(20_000)])),
            DataType::Date32,
        );
        assert!(check_rebase_free(&ok, "f").is_ok());
        let early = batch(
            Arc::new(Date32Array::from(vec![Some(first - 1)])),
            DataType::Date32,
        );
        let message = check_rebase_free(&early, "f").unwrap_err().to_string();
        assert!(
            message.contains("spark.comet.scan.hudi.enabled=false"),
            "{message}"
        );
    }

    #[test]
    fn hudi_merged_timestamps_from_1900_read_as_stored() {
        let first = FIRST_UNREBASED_TIMESTAMP_SECONDS * 1_000_000;
        let data_type = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        let ok = batch(
            Arc::new(TimestampMicrosecondArray::from(vec![first, 0]).with_timezone("UTC")),
            data_type.clone(),
        );
        assert!(check_rebase_free(&ok, "f").is_ok());
        let early = batch(
            Arc::new(TimestampMicrosecondArray::from(vec![first - 1]).with_timezone("UTC")),
            data_type,
        );
        assert!(check_rebase_free(&early, "f").is_err());
    }
}
