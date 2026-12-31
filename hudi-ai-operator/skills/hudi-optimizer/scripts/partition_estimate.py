#!/usr/bin/env python3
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
# Tool: metadata | Formats: Hudi, Iceberg | Backends: python | Benefits from Spark: no
"""Project file counts for a candidate partition column under uniform distribution."""

from optimizer_cli import Parser, nonnegative, positive, run

COLUMNS = [
    "cardinality", "timeBuckets", "dataBytes", "targetFileBytes", "partitionCount",
    "bytesPerPartition", "filesPerPartition", "estimatedFiles", "overPartitioned",
]


def analyze(args, notes):
    partitions = args.cardinality * args.time_buckets
    # Round only the final file count, even for sub-byte averages.
    files = -(-args.data_bytes // (partitions * args.target_file_bytes))
    too_small = args.data_bytes < args.min_partition_bytes * partitions
    if too_small:
        notes.append("Average partition falls below the requested minimum size.")
    if partitions >= 10000:
        notes.append("Projected partition count reaches the architect's 10,000-partition warning.")
    notes.append("Assumes all combinations occur and bytes are evenly distributed. Check skew separately.")
    yield [args.cardinality, args.time_buckets, args.data_bytes, args.target_file_bytes,
           partitions, args.data_bytes / partitions, files, files * partitions,
           too_small or partitions > 50000]


if __name__ == "__main__":
    parser = Parser(__doc__)
    parser.add_argument("--cardinality", required=True, type=positive)
    parser.add_argument("--data-bytes", required=True, type=positive, help="Projected stored data size")
    parser.add_argument("--time-buckets", type=positive, default=1)
    parser.add_argument("--target-file-bytes", type=positive, default=120 * 1024**2)
    parser.add_argument("--min-partition-bytes", type=nonnegative, default=100 * 1024**2)
    raise SystemExit(run(parser, COLUMNS, analyze))
