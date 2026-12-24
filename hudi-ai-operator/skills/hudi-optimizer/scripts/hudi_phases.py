# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Spark job labels from HudiPhaseResolver and HudiOperationResolver, in matching order."""

import re

# Hudi appends table names, paths and other values. Keep prefix matching narrow.
ACTIVITY = {
    "fetching next batch: ": ("SOURCE_READ_AND_TRANSFORM", "sourceFetch"),
    "checking if input is empty: ": ("SOURCE_READ_AND_TRANSFORM", "emptyInputCheck"),
    "tagging: ": ("DEDUP_AND_INDEX_TAGGING", "tagging"),
    "obtain key ranges for file slices": ("DEDUP_AND_INDEX_TAGGING", "bloomRangePruning"),
    "load meta index key ranges for file slices: ": ("DEDUP_AND_INDEX_TAGGING", "bloomMetaIndexRanges"),
    "compute all comparisons needed between records and files: ": ("DEDUP_AND_INDEX_TAGGING", "bloomComparisonFanout"),
    "load latest base files from all partitions: ": ("DEDUP_AND_INDEX_TAGGING", "baseFileListing"),
    "building workload profile:": ("DEDUP_AND_INDEX_TAGGING", "workloadProfile"),
    "doing partition and writing data: ": ("DATA_TABLE_WRITE", "write"),
    "commit write status collect: ": ("DATA_TABLE_WRITE", "writeStatusCollect"),
    "committing stats: ": ("DATA_TABLE_WRITE", "commitStats"),
    "getting small files from partitions: ": ("DATA_TABLE_WRITE", "smallFileProbe"),
    "getting existingfileids of all partitions": ("DATA_TABLE_WRITE", "partitionReplace"),
    "getting existingfileids of matching static partitions": ("DATA_TABLE_WRITE", "partitionReplace"),
    "resolving file groups being replaced across all partitions": ("DATA_TABLE_WRITE", "partitionReplace"),
    "gather all file ids from all deleting partitions.": ("DATA_TABLE_WRITE", "partitionReplace"),
    "committing to metadata table: ": ("METADATA_TABLE_WRITE", None),
    "dropping partitions from metadata table: ": ("METADATA_TABLE_WRITE", None),
    "creating records for metadata files partition": ("METADATA_TABLE_WRITE", "filesPartition"),
    "record index: reading record keys from ": ("METADATA_TABLE_WRITE", "recordIndex"),
    "secondary index: reading secondary keys from ": ("METADATA_TABLE_WRITE", "secondaryIndex"),
    "bulk inserting at ": ("METADATA_TABLE_WRITE", None),
    "upserting at ": ("METADATA_TABLE_WRITE", None),
    "upserting with instant ": ("METADATA_TABLE_WRITE", None),
    "obtaining marker files for all created, merged paths": ("MARKER_RECONCILIATION", None),
    "deleting marker directory: ": ("MARKER_RECONCILIATION", None),
    "cleaning up marker directories for commit ": ("MARKER_RECONCILIATION", None),
    "delete all partially written files: ": ("MARKER_RECONCILIATION", None),
    "delete invalid files generated during the write operation: ": ("MARKER_RECONCILIATION", None),
    "wait for all files to appear/disappear:": ("MARKER_RECONCILIATION", None),
    "preparing data for missing files to assist with generating write stats": ("MARKER_RECONCILIATION", "missingFileStats"),
    "generating writestat for missing log files": ("MARKER_RECONCILIATION", "missingFileStats"),
    "compaction: generating compaction plan": ("PLANNING", "compactionPlan"),
    "looking for files to compact: ": ("PLANNING", "compactionCandidateScan"),
    "validate compaction operations: ": ("PLANNING", "compactionValidation"),
    "execute unschedule operations: ": ("PLANNING", "compactionUnschedule"),
    "compacting file slices: ": ("EXECUTION", "compaction"),
    "preparing compaction metadata: ": ("EXECUTION", "compactionMetadata"),
    "collect compaction write status and commit compaction: ": ("EXECUTION", "compactionCommit"),
    "collect log compaction write status and commit compaction": ("EXECUTION", "logCompactionCommit"),
    "clustering records for ": ("EXECUTION", "clustering"),
    "handling updates which are under clustering: ": ("EXECUTION", "clusteringUpdateHandling"),
    "collect clustering write status and commit clustering": ("EXECUTION", "clusteringCommit"),
    "obtaining list of partitions to be cleaned: ": ("PLANNING", "cleanPartitionScan"),
    "generating list of file slices to be cleaned: ": ("PLANNING", "cleanFileSliceScan"),
    "perform cleaning of table: ": ("EXECUTION", "cleaning"),
    "creating listing rollback plan: ": ("PLANNING", "rollbackInstantListing"),
    "perform rollback actions: ": ("EXECUTION", "rollback"),
    "collect rollback stats: ": ("EXECUTION", "rollbackStats"),
    "collect rollback stats for upgrade/downgrade: ": ("EXECUTION", "rollbackStatsUpgradeDowngrade"),
    "collecting latest files for savepoint ": ("PLANNING", "savepointFileListing"),
    "run metadata-only bootstrap operation: ": ("EXECUTION", "bootstrap"),
    "delete archived instants: ": ("ARCHIVAL", "archivedInstantDelete"),
}
PREFIXES = sorted(ACTIVITY, key=len, reverse=True)
COUNTED = re.compile(r"listing \d+ partitions from filesystem|creating \d+ file groups for partition ")
MODULE = {
    "insertoverwritetablecommitactionexecutor": "WRITE_OPERATION",
    "insertoverwritecommitactionexecutor": "WRITE_OPERATION",
    "deletepartitioncommitactionexecutor": "WRITE_OPERATION",
    "schedulecompactionactionexecutor": "COMPACTION",
    "compactionplangenerator": "COMPACTION",
    "runcompactionactionexecutor": "COMPACTION",
    "logcompaction": "LOG_COMPACTION",
    "compactionadminclient": "COMPACTION",
    "hoodiecompactor": "COMPACTION",
    "clusteringcommitactionexecutor": "CLUSTERING",
    "clusteringexecutionstrategy": "CLUSTERING",
    "executionstrategy": "CLUSTERING",
    "cleanplanactionexecutor": "CLEANING",
    "cleanactionexecutor": "CLEANING",
    "restoreactionexecutor": "RESTORE",
    "listingbasedrollbackstrategy": "ROLLBACK",
    "rollbackhelper": "ROLLBACK",
    "savepointactionexecutor": "SAVEPOINT",
    "bootstrapcommitactionexecutor": "BOOTSTRAP",
    "timelinearchiver": "ARCHIVAL",
    "streamsync": "STREAMER_SYNC",
    "recordindexer": "INDEXING",
    "secondaryindex": "INDEXING",
    "filesindexer": "INDEXING",
    "metadatawriteclient": "INDEXING",
    "backedtablemetadatawriter": "INDEXING",
    "upsertpartitioner": "WRITE_OPERATION",
    "commitactionexecutor": "WRITE_OPERATION",
    "writehelper": "WRITE_OPERATION",
    "writeclient": "WRITE_OPERATION",
}
SUB_PHASE = {
    "recordindexlookup": "WRITE_OPERATION",
    "metadatalisting": "INDEXING",
    "logcompaction": "LOG_COMPACTION",
    "compaction": "COMPACTION",
    "clustering": "CLUSTERING",
    "clean": "CLEANING",
    "rollback": "ROLLBACK",
    "savepoint": "SAVEPOINT",
    "bootstrap": "BOOTSTRAP",
}
PHASE = {
    "ARCHIVAL": "ARCHIVAL",
    "METADATA_TABLE_WRITE": "INDEXING",
    "SOURCE_READ_AND_TRANSFORM": "STREAMER_SYNC",
    "DEDUP_AND_INDEX_TAGGING": "WRITE_OPERATION",
    "DATA_TABLE_WRITE": "WRITE_OPERATION",
    "MARKER_RECONCILIATION": "WRITE_OPERATION",
}


def _activity(text):
    lower = text.lower()
    for prefix in PREFIXES:
        if lower.startswith(prefix):
            return ACTIVITY[prefix]
    if COUNTED.match(lower):
        return "METADATA_TABLE_WRITE", None
    return None


def job_labels(properties):
    """Legacy Spark writers put the module in the group ID. New writers prefix the activity."""
    description = properties.get("spark.job.description") or ""
    module = properties.get("spark.jobGroup.id") or ""
    match = _activity(description)
    if not match:
        prefix, _, rest = description.partition(":")
        match = _activity(rest)
        if match and prefix:
            module = prefix
    if not match and "/metadata/" in description.partition("Parallel listing paths ")[2]:
        match = ("METADATA_TABLE_WRITE", "metadataListing")
    return module, match or ("UNKNOWN", None)


def refine(labels, stage_name):
    phase, sub = labels
    if phase == "DEDUP_AND_INDEX_TAGGING":
        if any(name in stage_name for name in ("SparkMetadataTableGlobalRecordLevelIndex",
                                               "SparkMetadataTableRecordLevelIndex")):
            sub = "recordIndexLookup"
        elif any(name in stage_name for name in ("SparkHoodieBloomIndexHelper", "HoodieBloomIndexCheckFunction",
                                                  "HoodieGlobalBloomIndex", "HoodieBloomIndex")):
            sub = "bloomIndexLookup"
    if phase == "UNKNOWN" and "SparkStreamingMetadataWriteHandler" in stage_name:
        sub = "streamingMetadataWrite"
    return phase, sub


def resolve_operation(module, labels):
    lower = module.lower()
    for pattern, name in MODULE.items():
        if pattern in lower:
            return name, "module"
    for _, sub in labels:
        if sub:
            for pattern, name in SUB_PHASE.items():
                if pattern in sub.lower():
                    return name, "sequence"
    for phase, _ in labels:
        if phase in PHASE:
            return PHASE[phase], "sequence"
    return "UNKNOWN", "none"


def operations(stages_by_job):
    result = {job: resolve_operation(stages[0].module, [s.labels for s in stages])
              for job, stages in stages_by_job.items()}
    # Restore emits one rollback job per instant. Count distinct jobs, never stage attempts.
    rollbacks = [job for job, (op, _) in result.items() if op == "ROLLBACK"]
    if len(rollbacks) >= 3:
        for job in rollbacks:
            result[job] = ("RESTORE", "sequence")
    return result
