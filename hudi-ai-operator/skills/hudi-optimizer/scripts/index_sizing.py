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
# Tool: metadata | Formats: Hudi | Backends: python | Benefits from Spark: no
"""Estimate Hudi record index bytes and bootstrap file groups for the chosen scope."""

import math
import struct

from optimizer_cli import Parser, ToolError, nonnegative, positive, positive_float, run

# HoodieRecordIndexEntrySizeEstimator.keyFactor, calibrated on the base file's key column.
FACTORS = {"ZSTD": 1.3, "GZIP": 1.15, "SNAPPY": 0.75, "LZ4": 0.75, "LZ4_RAW": 0.75}
COLUMNS = [
    "scope", "records", "keyBytes", "entryBytes", "estimatedBytes", "currentBytes", "bytesDelta",
    "growthFactor", "groupBytes", "minGroups", "maxGroups", "estimatedGroups", "currentGroups",
    "groupsDelta", "bound",
]


def float32(number):
    # HoodieTableMetadataUtil.estimateFileGroupCount multiplies floats before taking ceil.
    return struct.unpack("f", struct.pack("f", number))[0]


def entry_size(args, notes):
    if args.partitioned and args.key_bytes:
        raise ToolError("INVALID_ARGUMENT", "The key-column model is calibrated for the global index.",
                        "Use --entry-bytes for a measured partitioned entry or omit it for the writer fallback.")
    if (args.codec is None) != (args.compression_ratio is None) or (args.codec and not args.key_bytes):
        raise ToolError("INVALID_ARGUMENT", "Incomplete record key statistics.",
                        "Pass --key-bytes, --codec and --compression-ratio together.")
    if args.entry_bytes:
        return args.entry_bytes
    if args.file_id_encoding == "raw-string":
        notes.append("Raw file IDs bypass the UUID key model. Using Hudi's 48-byte fallback.")
        return 48
    if args.codec:
        return math.ceil(8 + FACTORS[args.codec] * args.compression_ratio * args.key_bytes)
    if args.key_bytes:
        notes.append("Assumes one stored byte per key byte plus eight bytes of value and framing. "
                     "Supply key-column codec and compression ratio for the calibrated estimate.")
        return math.ceil(8 + args.key_bytes)
    notes.append("No key statistics or entry size. Using Hudi's 48-byte fallback.")
    return 48


def analyze(args, notes):
    low = args.min_groups or (1 if args.partitioned else 10)
    high = args.max_groups or (10 if args.partitioned else 10000)
    if low > high:
        raise ToolError("INVALID_ARGUMENT", "Minimum exceeds maximum.", "Set --min-groups <= --max-groups.")
    entry = entry_size(args, notes)
    size = args.records * entry
    expected = math.ceil(float32(float32(args.records) * float32(args.growth_factor)))
    # The writer floors the quotient. This can leave less headroom than ceiling division.
    raw = expected // max(1, args.group_bytes // entry)
    groups = max(low, min(high, raw))
    if low == high:
        bound = "fixed"
    elif raw <= low:
        bound = "minimum"
    elif raw >= high:
        bound = "maximum"
    else:
        bound = None
    if expected * entry > groups * args.group_bytes:
        notes.append("Projected entries at the growth factor exceed the target bytes across these groups.")
    if args.partitioned:
        notes.append("Inputs and outputs refer to one data partition.")
    yield ["partition" if args.partitioned else "global", args.records, args.key_bytes, entry,
           size, args.current_bytes, size - args.current_bytes if args.current_bytes is not None else None,
           args.growth_factor, args.group_bytes, low, high, groups, args.current_groups,
           groups - args.current_groups if args.current_groups is not None else None, bound]


if __name__ == "__main__":
    parser = Parser(__doc__)
    parser.add_argument("--records", required=True, type=nonnegative)
    parser.add_argument("--partitioned", action="store_true", help="Estimate one partition instead of the global index")
    parser.add_argument("--file-id-encoding", choices=("uuid", "raw-string"), default="uuid",
                        help="Record index file ID encoding (default: uuid)")
    sizes = parser.add_mutually_exclusive_group()
    sizes.add_argument("--key-bytes", type=positive_float, help="Mean uncompressed record key length")
    sizes.add_argument("--entry-bytes", type=positive, help="Measured or configured entry size")
    parser.add_argument("--codec", type=str.upper, choices=FACTORS)
    parser.add_argument("--compression-ratio", type=positive_float, help="Compressed / uncompressed key column bytes")
    parser.add_argument("--group-bytes", type=positive, default=1024**3)
    parser.add_argument("--growth-factor", type=positive_float, default=2.0)
    parser.add_argument("--min-groups", type=positive)
    parser.add_argument("--max-groups", type=positive)
    parser.add_argument("--current-groups", type=nonnegative)
    parser.add_argument("--current-bytes", type=nonnegative)
    raise SystemExit(run(parser, COLUMNS, analyze))
