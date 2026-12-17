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

//! Native Hudi scan for the JVM-planned Hudi contrib, dispatched from the generic
//! `OpStruct::ContribScan` arm and compiled only under the `contrib-hudi` feature.
//!
//! The Hudi file index has already listed and pruned the file slices by the time the scan reaches
//! Comet, so the envelope carries each task's file slices. A slice with log files is read and merged
//! through hudi-rs; a slice that is only a base file is read by Comet's own Parquet scan when the
//! driver allows it.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::physical_plan::ExecutionPlan;
use datafusion_comet_proto::spark_operator::{
    self, ContribScan, HudiScan, Operator, SparkFilePartition,
};
use prost::Message;

use crate::execution::operators::ExecutionError::GeneralError;
use crate::execution::operators::{
    HudiBaseFileRouteExec, HudiBaseFileSlices, HudiFileSliceSpec, HudiScanExec, HudiScanFactory,
    HUDI_BASE_FILE_METADATA_SIZE_HINT,
};
use crate::execution::planner::{
    convert_spark_types_to_arrow_schema, PhysicalPlanner, PlanCreationResult,
};
use crate::execution::spark_plan::SparkPlan;
use crate::parquet::datetime_rebase::{RebaseReadMode, SessionRebaseModes};
use crate::parquet::parquet_support::prepare_object_store_with_configs;

/// Type name the Hudi contrib claims within the `ContribScan` envelope. The JVM packs a `HudiScan`
/// with a `type_url` of `type.googleapis.com/comet.contrib.hudi.HudiScan`; dispatch keys on the
/// contrib-owned suffix.
const HUDI_SCAN_TYPE_NAME: &str = "comet.contrib.hudi.HudiScan";

/// Contrib entry point for the `OpStruct::ContribScan` dispatcher. Returns `Some(result)` when the
/// envelope carries a Hudi scan, or `None` when the `type_url` belongs to some other contrib.
/// Plan option turning on the operator's check for values Spark could rebase
/// between calendars, on slices with log files. Taken out of the options here so it
/// never reaches hudi-rs.
const CHECK_CALENDAR_OPTION: &str = "comet.hudi.calendar.check";

pub(crate) fn try_plan_contrib_scan(
    planner: &PhysicalPlanner,
    spark_plan: &Operator,
    contrib: &ContribScan,
) -> Option<PlanCreationResult> {
    if !contrib.type_url.ends_with(HUDI_SCAN_TYPE_NAME) {
        return None;
    }
    Some(
        HudiScan::decode(contrib.value.as_slice())
            .map_err(|e| GeneralError(format!("Failed to decode HudiScan from contrib_scan: {e}")))
            .and_then(|scan| plan_hudi_scan(planner, spark_plan, &scan)),
    )
}

fn plan_hudi_scan(
    planner: &PhysicalPlanner,
    spark_plan: &Operator,
    scan: &HudiScan,
) -> PlanCreationResult {
    let common = scan
        .common
        .as_ref()
        .ok_or_else(|| GeneralError("HudiScan missing common data".into()))?;
    let required_schema = convert_spark_types_to_arrow_schema(common.required_schema.as_slice());
    let mut options: HashMap<String, String> = common
        .options
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    let check_calendar = options
        .remove(CHECK_CALENDAR_OPTION)
        .is_some_and(|v| v == "true");
    // Comet builds S3 and ABFS stores from the Hadoop settings its own native scan
    // receives; those tables are read through that store. Any other scheme keeps the
    // store hudi-rs builds from its storage options and environment.
    let scheme = common
        .table_base_uri
        .split_once(':')
        .map(|(scheme, _)| scheme.to_ascii_lowercase());
    let object_store_options: HashMap<String, String> = common
        .object_store_options
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    let object_store = match scheme.as_deref() {
        Some("s3" | "s3a" | "abfs" | "abfss") => {
            let (object_store_url, _, _) = prepare_object_store_with_configs(
                planner.session_ctx.runtime_env(),
                common.table_base_uri.clone(),
                &object_store_options,
            )?;
            Some(
                planner
                    .session_ctx
                    .runtime_env()
                    .object_store(&object_store_url)?,
            )
        }
        _ => None,
    };
    let table_base_uri = common.table_base_uri.clone();
    let timeline_snapshot = common.timeline_snapshot.clone();
    let output_schema = Arc::clone(&required_schema);
    let hudi_scan: HudiScanFactory = Arc::new(move |file_slices: Vec<HudiFileSliceSpec>| {
        Arc::new(
            HudiScanExec::new(
                table_base_uri.clone(),
                timeline_snapshot.clone(),
                options.clone(),
                object_store.clone(),
                object_store_options.clone(),
                Arc::clone(&required_schema),
                file_slices,
            )
            .with_calendar_check(check_calendar),
        ) as Arc<dyn ExecutionPlan>
    });
    // A slice the driver gave a base file URI holds no log files, and the JVM
    // scan reads it as a plain Parquet file; Comet's Parquet scan reads those.
    let mut base_files = Vec::new();
    let mut base_file_slices = Vec::new();
    let mut merged_slices = Vec::new();
    for slice in &scan.file_slices {
        let spec = HudiFileSliceSpec {
            base_file_path: slice.base_file_path.clone(),
            log_file_paths: slice.log_file_paths.clone(),
            base_file_size: (slice.base_file_size > 0).then_some(slice.base_file_size as u64),
        };
        if common.parquet_scan.is_some()
            && slice.log_file_paths.is_empty()
            && !slice.base_file_uri.is_empty()
            && slice.base_file_size > 0
        {
            base_files.push(spark_operator::SparkPartitionedFile {
                file_path: slice.base_file_uri.clone(),
                start: 0,
                length: slice.base_file_size,
                file_size: slice.base_file_size,
                partition_values: vec![],
            });
            base_file_slices.push(spec);
        } else {
            merged_slices.push(spec);
        }
    }
    let parquet_common = match common.parquet_scan.as_ref() {
        Some(parquet_common) if !base_files.is_empty() => parquet_common,
        Some(_) => {
            // Every slice of this partition has log files.
            let route = HudiBaseFileRouteExec::new(output_schema, None, merged_slices, hudi_scan);
            return Ok((
                vec![],
                vec![],
                Arc::new(SparkPlan::new(spark_plan.plan_id, Arc::new(route), vec![])),
            ));
        }
        None => {
            return Ok((
                vec![],
                vec![],
                Arc::new(SparkPlan::new(
                    spark_plan.plan_id,
                    hudi_scan(merged_slices),
                    vec![],
                )),
            ));
        }
    };
    let (object_store_url, object_store_backend, mut files) = planner
        .prepare_scan_store_and_files(
            parquet_common,
            &SparkFilePartition {
                partitioned_file: base_files,
            },
        )?;
    for file in &mut files {
        file.metadata_size_hint = Some(HUDI_BASE_FILE_METADATA_SIZE_HINT);
    }
    let runtime_env = planner.session_ctx.runtime_env();
    let base_file_store = runtime_env.object_store(&object_store_url)?;
    let metadata_cache = runtime_env.cache_manager.get_file_metadata_cache();
    let parquet_scan = Arc::clone(
        &planner
            .build_parquet_scan_plan(
                spark_plan.plan_id,
                parquet_common,
                object_store_url,
                object_store_backend,
                files.clone(),
                true,
                &common.datetime_rebase_mode_in_read,
                &common.int96_rebase_mode_in_read,
            )?
            .native_plan,
    );
    let case_sensitive = parquet_common.case_sensitive;
    let table_data_columns: std::collections::HashSet<String> = common
        .table_data_columns
        .iter()
        .map(|name| {
            if case_sensitive {
                name.clone()
            } else {
                name.to_lowercase()
            }
        })
        .collect();
    let route = HudiBaseFileRouteExec::new(
        output_schema,
        Some(HudiBaseFileSlices {
            slices: base_file_slices.into_iter().zip(files).collect(),
            parquet_scan: Arc::clone(&parquet_scan),
            object_store: base_file_store,
            metadata_cache,
            case_sensitive,
            table_data_columns: Arc::new(table_data_columns),
            rebase_modes: SessionRebaseModes {
                datetime: RebaseReadMode::from_conf_value(&common.datetime_rebase_mode_in_read),
                int96: RebaseReadMode::from_conf_value(&common.int96_rebase_mode_in_read),
            },
        }),
        merged_slices,
        hudi_scan,
    );
    // The Parquet scan runs inside the route, so its metrics are collected
    // alongside the route's.
    Ok((
        vec![],
        vec![],
        Arc::new(SparkPlan::new_with_additional(
            spark_plan.plan_id,
            Arc::new(route),
            vec![],
            vec![parquet_scan],
        )),
    ))
}
