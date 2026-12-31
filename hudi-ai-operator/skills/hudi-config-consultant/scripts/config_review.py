#!/usr/bin/env python3
#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# Tool: metadata | Formats: Hudi | Backends: python | Benefits from Spark: no
"""Review normalized writer and table configuration without echoing supplied values."""

import sys
from pathlib import Path

from config_catalog import ENGINES, Catalog, ConfigError, effective_default, read_object
from config_cli import catalog_parser, run


def read_properties(path):
    if path is None:
        return {}
    if path == "-":
        props = read_object(sys.stdin)
    else:
        with Path(path).open(encoding="utf-8") as stream:
            props = read_object(stream)
    if any(not key.strip() or not isinstance(value, (str, int, float)) for key, value in props.items()):
        raise ConfigError("INVALID_PROPERTIES", "Expected flat, non-null properties.",
                          "Supply a JSON object mapping keys to strings, numbers or booleans.")
    return {k: str(v).lower() if isinstance(v, bool) else str(v) for k, v in props.items()}


def check_keys(catalog, props, scope, findings, *, spark=False):
    """Resolve aliases once. Never infer a value from conflicting alternatives."""
    resolved = {}
    original = {}
    for key in sorted(props):
        if spark and key in ("spark.sql.caseSensitive", "hoodie.sql.origin.keygen.class"):
            # Spark session context and the original generator behind a SQL wrapper.
            if key == "spark.sql.caseSensitive" and str(props[key]).lower() not in ("true", "false"):
                raise ConfigError("INVALID_PROPERTIES", "Expected a boolean for spark.sql.caseSensitive.",
                                  "Supply true or false from the Spark session.")
            resolved[key] = props[key]
            continue
        try:
            name = catalog.resolve(key)
        except ConfigError as exc:
            findings.append([exc.code, scope, key, None, exc.remedy])
            continue
        if name is None:
            if key.startswith(("hoodie.", "_hoodie.")):
                findings.append(["UNKNOWN_KEY", scope, key, None, "Key absent from the selected catalog."])
            else:
                findings.append(["OUT_OF_SCOPE", scope, key, None, "Outside the Hudi catalog namespace."])
            continue
        if name in resolved and resolved[name] != props[key]:
            findings.append(["CONTRADICTION", scope, key, original[name],
                             "Conflicting values for the same property."])
            resolved[name] = None
        else:
            resolved[name] = props[key]
            original[name] = key
        entry = catalog.entries[name]
        if entry.get("deprecatedAfter"):
            findings.append(["DEPRECATED", scope, key, name, "Deprecated after " + entry["deprecatedAfter"]])
        if entry.get("noExternalConsumer") or entry.get("readSites") == []:
            findings.append(["NO_CONSUMER_FOUND", scope, key, name,
                             "No external reader found by the catalog scan. Verify in source."])
    return resolved


# The review rules cover the table versions tested in #21155. A writer's
# allowed target versions do not determine which existing tables we can review.
TABLE_VERSION = "hoodie.table.version"
REVIEWED_TABLE_VERSIONS = ("6", "8", "9", "10")

TABLE_TYPE = "hoodie.table.type"
WRITE_TABLE_TYPE = "hoodie.datasource.write.table.type"
COMPACTION_TRIGGER = "hoodie.compact.inline.trigger.strategy"
CLEAN_POLICY = "hoodie.clean.policy"
CLEAN_COMMITS = "hoodie.clean.commits.retained"
ARCHIVE_MIN = "hoodie.keep.min.commits"
ARCHIVE_MAX = "hoodie.keep.max.commits"

# Cross-check datasource options with their persisted equivalents (HoodieWriterUtils).
TABLE_KEYS = {
    WRITE_TABLE_TYPE: TABLE_TYPE,
    "hoodie.datasource.write.recordkey.field": "hoodie.table.recordkey.fields",
    "hoodie.datasource.write.precombine.field": "hoodie.table.ordering.fields",
    "hoodie.datasource.write.partitionpath.field": "hoodie.table.partition.fields",
    "hoodie.datasource.partition_extractor_class": "hoodie.table.partition_extractor_class",
    "hoodie.datasource.write.table.name": "hoodie.table.name",
}
MERGE_KEYS = {
    "hoodie.write.record.merge.mode": "hoodie.record.merge.mode",
    "hoodie.write.record.merge.strategy.id": "hoodie.record.merge.strategy.id",
}
EXPRESSION_PAYLOAD = "org.apache.spark.sql.hudi.command.payload.ExpressionPayload"
WRITE_PAYLOAD = "hoodie.datasource.write.payload.class"
TABLE_PAYLOAD = "hoodie.compaction.payload.class"
META_FIELDS_MODE = "hoodie.meta.fields.mode"
POPULATE_META_FIELDS = "hoodie.populate.meta.fields"

# KeyGeneratorType.getKeyGeneratorClassName gives an explicit class precedence
# over the type. Installed skills have no Java classpath.
KEYGEN_CLASSES = {
    "SIMPLE": "org.apache.hudi.keygen.SimpleKeyGenerator",
    "SIMPLE_AVRO": "org.apache.hudi.keygen.SimpleAvroKeyGenerator",
    "COMPLEX": "org.apache.hudi.keygen.ComplexKeyGenerator",
    "COMPLEX_AVRO": "org.apache.hudi.keygen.ComplexAvroKeyGenerator",
    "TIMESTAMP": "org.apache.hudi.keygen.TimestampBasedKeyGenerator",
    "TIMESTAMP_AVRO": "org.apache.hudi.keygen.TimestampBasedAvroKeyGenerator",
    "CUSTOM": "org.apache.hudi.keygen.CustomKeyGenerator",
    "CUSTOM_AVRO": "org.apache.hudi.keygen.CustomAvroKeyGenerator",
    "NON_PARTITION": "org.apache.hudi.keygen.NonpartitionedKeyGenerator",
    "NON_PARTITION_AVRO": "org.apache.hudi.keygen.NonpartitionedAvroKeyGenerator",
    "GLOBAL_DELETE": "org.apache.hudi.keygen.GlobalDeleteKeyGenerator",
    "GLOBAL_DELETE_AVRO": "org.apache.hudi.keygen.GlobalAvroDeleteKeyGenerator",
    "AUTO_RECORD": "org.apache.hudi.keygen.AutoRecordGenWrapperKeyGenerator",
    "AUTO_RECORD_AVRO": "org.apache.hudi.keygen.AutoRecordGenWrapperAvroKeyGenerator",
    "HOODIE_TABLE_METADATA": "org.apache.hudi.metadata.HoodieTableMetadataKeyGenerator",
    "SPARK_SQL": "org.apache.spark.sql.hudi.command.SqlKeyGenerator",
    "SPARK_SQL_UUID": "org.apache.spark.sql.hudi.command.UuidKeyGenerator",
    "SPARK_SQL_MERGE_INTO": "org.apache.spark.sql.hudi.command.MergeIntoKeyGenerator",
}
WRITER_KEYGEN = "hoodie.datasource.write.keygenerator.class"
TABLE_KEYGEN = "hoodie.table.keygenerator.class"
TABLE_KEYGEN_TYPE = "hoodie.table.keygenerator.type"
PARTITION_PATH = "hoodie.datasource.write.partitionpath.field"
STRICT_SPARK_KEYS = {
    "hoodie.datasource.write.recordkey.field", "hoodie.datasource.write.precombine.field",
    "hoodie.datasource.partition_extractor_class", PARTITION_PATH,
}


def table_key_generator(table):
    return table.get(TABLE_KEYGEN) or KEYGEN_CLASSES.get(table.get(TABLE_KEYGEN_TYPE))


def spark_writer_key_generator(writer):
    requested = writer.get(WRITER_KEYGEN)
    if requested in (KEYGEN_CLASSES["SPARK_SQL"], KEYGEN_CLASSES["SPARK_SQL_MERGE_INTO"]):
        return writer.get("hoodie.sql.origin.keygen.class")
    return requested


def spark_partition_path(value, generator):
    """SparkKeyGenUtils.getPartitionColumns interprets the writer input by generator."""
    if generator in (KEYGEN_CLASSES["NON_PARTITION"], KEYGEN_CLASSES["NON_PARTITION_AVRO"],
                     KEYGEN_CLASSES["GLOBAL_DELETE"], KEYGEN_CLASSES["GLOBAL_DELETE_AVRO"]):
        return ""
    if generator in (KEYGEN_CLASSES["CUSTOM"], KEYGEN_CLASSES["CUSTOM_AVRO"]) or (
            not generator and ":" in value.split(",", 1)[0]):
        return ",".join(field.split(":", 1)[0] for field in value.split(","))
    return value


def as_int(value):
    if value is None:
        return None
    try:
        return int(value)
    except (ValueError, TypeError):
        return None


def partition_names(value):
    """Custom key generators can persist field types on either side."""
    return [field.split(":", 1)[0].strip() for field in value.split(",") if field.strip()]


# FlinkWriteClients.getHoodieClientConfig sets these primary keys from FlinkOptions
# before applying explicit writer properties. An old alias cannot replace a primary.
FLINK_SERVICE_OPTIONS = {
    COMPACTION_TRIGGER: ("compaction.trigger.strategy", "NUM_COMMITS"),
    CLEAN_POLICY: ("clean.policy", "KEEP_LATEST_COMMITS"),
    CLEAN_COMMITS: ("clean.retain_commits", "30"),
    ARCHIVE_MIN: ("archive.min_commits", "40"),
    ARCHIVE_MAX: ("archive.max_commits", "50"),
}


class ConfigSettings:
    """Resolve review inputs while keeping original keys distinct from resolved aliases."""

    def __init__(self, catalog, writer, table, engine, writer_props):
        self.catalog = catalog
        self.writer = writer
        self.table = table
        self.engine = engine
        self.raw_writer = writer_props
        self.engines = (engine,) if engine else ENGINES
        self.version = as_int(table.get(TABLE_VERSION))
        self.table_keygen = table_key_generator(table)
        self.spark = engine == "spark"
        self.writer_keygen = spark_writer_key_generator(writer) if self.spark else None
        self.case_sensitive = self.spark and str(writer.get("spark.sql.caseSensitive", "false")).lower() == "true"

    def get(self, key, engine=None, *, flink_defaults=None):
        """Resolve a rule input. None means the rule cannot assume a value."""
        engine = engine or self.engine
        if engine in (None, "flink"):
            if key in FLINK_SERVICE_OPTIONS and key not in self.raw_writer:
                return self._service_value(key, engine, flink_defaults)
            if key == "hoodie.index.type" and "index.type" in self.raw_writer and key not in self.writer:
                return None
            # flinkConf2TypedProperties gets this from the native option even if a Core key was set.
            if key in (TABLE_TYPE, WRITE_TABLE_TYPE) and "table.type" in self.raw_writer:
                return None
        return self._core_value(key, engine)

    def _service_value(self, key, engine, flink_defaults):
        native, default = FLINK_SERVICE_OPTIONS[key]
        # Native options can reveal a difference between paths, but cannot
        # establish a finding on their own while outside the catalog.
        if native in self.raw_writer and flink_defaults is None:
            return None
        if engine is None or key in self.table:
            return self._core_value(key, engine)
        if key not in self.catalog.entries or not self.catalog.source["hudiVersion"].startswith("1."):
            return None
        return flink_defaults.get(key, default) if flink_defaults else default

    def _core_value(self, key, engine):
        if key in self.writer:
            return self.writer[key]
        if key in self.table:
            return self.table[key]
        entry = self.catalog.entries.get(key)
        if entry is None or entry.get("hasInferFunction"):
            return None
        default = effective_default(entry, engine)
        if default.get("kind") in ("declared", "engine"):
            return str(default["value"])
        return None


def spark_table_key(settings, key):
    """Mirror HoodieWriterUtils.shouldIgnoreConfig and getKeyInTableConfig."""
    table, version = settings.table, settings.version
    if key == "hoodie.table.base.file.format" or (key == "hoodie.database.name" and not table.get(key)):
        return None
    if key in MERGE_KEYS or key in (WRITE_PAYLOAD, TABLE_PAYLOAD):
        payload = settings.writer.get(WRITE_PAYLOAD)
        if payload == EXPRESSION_PAYLOAD or (TABLE_VERSION in table and version is None):
            return None
        if version is None or version < 9:
            return key
        if key in MERGE_KEYS:
            return MERGE_KEYS[key]
        if key == WRITE_PAYLOAD and (table.get("hoodie.record.merge.mode") != "CUSTOM"
                                     or payload == "org.apache.spark.sql.hudi.command.ValidateDuplicateKeyPayload"):
            return None
        legacy = "hoodie.table.legacy.payload.class"
        return legacy if (table.get(legacy) or "").strip() else TABLE_PAYLOAD
    persisted = TABLE_KEYS.get(key, key)
    if persisted == "hoodie.table.ordering.fields" and persisted not in table:
        return "hoodie.table.precombine.field"
    return persisted


def check_key_generator(settings):
    requested, stored = settings.writer_keygen, settings.table_keygen
    if requested and stored and requested != stored:
        related = TABLE_KEYGEN if settings.table.get(TABLE_KEYGEN) else TABLE_KEYGEN_TYPE
        yield ["CONTRADICTION", "writer", WRITER_KEYGEN, related, "Key generator classes differ."]


def check_meta_fields(settings):
    """BaseHoodieWriteClient.validateAgainstTableProperties compares resolved modes."""
    def resolve(props):
        mode = props.get(META_FIELDS_MODE, "")
        if mode != "":
            return META_FIELDS_MODE, None if mode is None else str(mode).strip().upper()
        populate = props.get(POPULATE_META_FIELDS, "true")
        if populate is None:  # Conflicting aliases.
            return POPULATE_META_FIELDS, None
        return POPULATE_META_FIELDS, "ALL" if str(populate).lower() == "true" else "NONE"

    key, requested = resolve(settings.writer)
    if key not in settings.writer or requested is None:
        return
    related, stored = resolve(settings.table)
    # Spark can inherit the stored mode before the client sees a legacy flag.
    # Without an engine, require an explicit legacy flag on both sides in this case.
    if settings.engine is None and key == POPULATE_META_FIELDS and (related != key or key not in settings.table):
        return
    if stored is not None and requested != stored:
        yield ["CONTRADICTION", "writer", key, related,
               "Requested meta field mode differs from the existing table's mode."]


def check_missing_table_property(settings, key, persisted, value):
    """Spark checks some options even when the table has no matching property."""
    if not value:
        return
    if key == META_FIELDS_MODE:
        yield from check_meta_fields(settings)
    elif key == "hoodie.datasource.write.recordkey.field" and settings.version and settings.version > 1:
        yield ["CONTRADICTION", "writer", key, persisted, "The table has no explicit record key."]
    elif key == "hoodie.write.record.merge.strategy.id" and persisted != key:
        yield ["CONTRADICTION", "writer", key, persisted, "The table has no merge strategy ID."]


def spark_values_match(settings, key, value, stored):
    if key == PARTITION_PATH:
        writer_type = (settings.writer.get("hoodie.datasource.write.keygenerator.type") or "").upper()
        generator = settings.table_keygen or settings.writer_keygen or KEYGEN_CLASSES.get(writer_type)
        return spark_partition_path(value, generator) == ",".join(partition_names(stored))
    if not settings.case_sensitive and key not in STRICT_SPARK_KEYS:
        return value.lower() == stored.lower()
    return value == stored


def check_table(settings):
    """Compare normalized settings for an existing table, outside overwrite mode."""
    if not settings.table:
        return
    if not settings.spark:
        # Only Spark's HoodieWriterUtils compares arbitrary options with table properties.
        yield from check_meta_fields(settings)
        return

    yield from check_key_generator(settings)
    for key, value in settings.writer.items():
        if value is None:  # Conflicting aliases were already reported.
            continue
        persisted = spark_table_key(settings, key)
        if persisted is None:
            continue
        if persisted not in settings.table:
            yield from check_missing_table_property(settings, key, persisted, value)
            continue
        stored = settings.table[persisted]
        if stored is not None and not spark_values_match(settings, key, value, stored):
            yield ["CONTRADICTION", "writer", key, persisted, "Writer and table settings differ."]


def spark_record_index(settings):
    """Return the enable key and fallback for the built-in Spark record index."""
    kind = settings.writer.get("hoodie.index.type")
    if not settings.spark or kind not in ("GLOBAL_RECORD_LEVEL_INDEX", "RECORD_INDEX", "RECORD_LEVEL_INDEX"):
        return None
    # Both the SQL merge proxy and a custom index class take precedence over the type.
    prepped = settings.raw_writer.get("_hoodie.spark.sql.merge.into.prepped")
    if settings.get("hoodie.index.class") or str(prepped).lower() == "true":
        return None
    if kind == "RECORD_LEVEL_INDEX":
        return "hoodie.metadata.record.level.index.enable", "SIMPLE"
    enabled = "hoodie.metadata.global.record.level.index.enable"
    if kind == "RECORD_INDEX" and enabled not in settings.catalog.entries:
        enabled = "hoodie.metadata.record.index.enable"
    return enabled, "GLOBAL_SIMPLE"


def metadata_gates(settings):
    """Check explicitly enabled features against metadata writer and table prerequisites."""
    writer, table = settings.writer, settings.table

    def flag(key):
        return str(settings.get(key)).lower()

    metadata = "hoodie.metadata.enable"
    columns = "hoodie.metadata.index.column.stats.enable"
    partitions = "hoodie.metadata.index.partition.stats.enable"
    streaming = "hoodie.metadata.streaming.write.enabled"
    concurrency = "hoodie.metadata.write.concurrency.mode"

    record_index = spark_record_index(settings)
    if record_index:
        enabled, fallback = record_index
        if flag(metadata) == "false":
            yield ["GATE_OFF", "writer", "hoodie.index.type", metadata,
                   "The selected record index requires the metadata table."]
        elif flag(enabled) == "false":
            # Spark can still use a completed record_index partition protected from automatic deletion.
            built = table.get("hoodie.table.metadata.partitions") or ""
            retained = (flag("hoodie.metadata.auto.delete.partitions") == "false"
                        and "record_index" in map(str.strip, built.split(",")))
            if not retained:
                yield ["GATE_OFF", "writer", "hoodie.index.type", enabled,
                       "The writer does not enable the selected record index. "
                       f"Spark may fall back to {fallback} if the index is unavailable."]

    version = settings.version
    fields = table.get("hoodie.table.partition.fields", writer.get(PARTITION_PATH))
    unpartitioned = (fields is not None and not partition_names(fields)) or settings.table_keygen in (
        KEYGEN_CLASSES["NON_PARTITION"], KEYGEN_CLASSES["NON_PARTITION_AVRO"])
    file_format = table.get("hoodie.table.base.file.format", writer.get("hoodie.table.base.file.format"))
    for key in (columns, partitions, "hoodie.metadata.index.bloom.filter.enable", streaming):
        if key not in writer or flag(key) != "true":
            continue
        if flag(metadata) == "false":
            yield ["GATE_OFF", "writer", key, metadata, "The metadata table is disabled."]
        elif key in (streaming, partitions) and version is not None and version < 8:
            yield ["GATE_OFF", "writer", key, TABLE_VERSION, "Requires table version 8 or later."]
        elif key == streaming and settings.get(concurrency) in (
                "OPTIMISTIC_CONCURRENCY_CONTROL", "NON_BLOCKING_CONCURRENCY_CONTROL"):
            yield ["GATE_OFF", "writer", key, concurrency, "Multi-writer metadata tables disable streaming writes."]
        elif key in (columns, partitions) and str(file_format).upper() == "LANCE":
            yield ["GATE_OFF", "writer", key, "hoodie.table.base.file.format",
                   "Lance files do not provide column ranges."]
        elif key == partitions and flag(columns) == "false":
            yield ["GATE_OFF", "writer", key, columns, "Partition statistics require column statistics."]
        elif key == partitions and unpartitioned:
            yield ["GATE_OFF", "writer", key, "hoodie.table.partition.fields",
                   "Partition statistics require a partitioned table."]


def concurrency_conflicts(settings):
    """Apply the concurrency checks enforced by HoodieWriteConfig.Builder.validate()."""
    mode_key = "hoodie.write.concurrency.mode"
    mode = (settings.get(mode_key) or "").upper()
    early = "hoodie.write.concurrency.early.conflict.detection.enable"
    if str(settings.get(early)).lower() == "true" and mode in ("SINGLE_WRITER", "NON_BLOCKING_CONCURRENCY_CONTROL"):
        yield ["CONTRADICTION", "writer", early, mode_key,
               "Early conflict detection requires optimistic concurrency control."]

    # setDefaults() has already forced LAZY failed-write cleaning for multi-writers
    # by the time validate() checks it. The original policy cannot cause a conflict.
    if mode != "NON_BLOCKING_CONCURRENCY_CONTROL":
        return
    table_type = TABLE_TYPE
    kind = settings.get(table_type)
    if kind is None:
        table_type = WRITE_TABLE_TYPE
        kind = settings.get(table_type)
    if kind and kind.upper() != "MERGE_ON_READ":
        yield ["CONTRADICTION", "writer", mode_key, table_type,
               "Non-blocking concurrency control requires a merge-on-read table."]
        return
    if (settings.get("hoodie.base.path") or "").endswith((".hoodie/metadata", ".hoodie/metadata/")):
        return
    # With no selected engine, report only a requirement violated by every engine.
    for key, required in (("hoodie.index.type", "BUCKET"), ("hoodie.index.bucket.engine", "SIMPLE")):
        if all(settings.get(key, name) not in (None, required) for name in settings.engines):
            yield ["CONTRADICTION", "writer", mode_key, key,
                   "Non-blocking concurrency control on data tables requires the simple bucket index."]
            return


def flink_archive_windows(props):
    """Compare connector inputs before FlinkWriteClients applies explicit Core overrides."""
    if ARCHIVE_MIN in props and ARCHIVE_MAX in props:
        return None  # Both paths apply the same explicit bounds after connector setup.
    clean_key, clean_default = FLINK_SERVICE_OPTIONS[CLEAN_COMMITS]
    min_key, min_default = FLINK_SERVICE_OPTIONS[ARCHIVE_MIN]
    max_key, max_default = FLINK_SERVICE_OPTIONS[ARCHIVE_MAX]
    # Only CLEAN_RETAIN_COMMITS has a Core fallback in FlinkOptions.
    clean = as_int(props.get(clean_key, props.get(CLEAN_COMMITS, clean_default)))
    low = as_int(props.get(min_key, min_default))
    if clean is None or low is None or clean < low:
        return None
    # HoodieTableFactory.setupCompactionOptions resets both bounds for SQL.
    direct = {ARCHIVE_MIN: low, ARCHIVE_MAX: as_int(props.get(max_key, max_default)), CLEAN_COMMITS: clean}
    sql = {ARCHIVE_MIN: clean + 10, ARCHIVE_MAX: clean + 20, CLEAN_COMMITS: clean}
    return direct, sql


def compaction_rules(settings):
    writer = settings.writer
    # ScheduleCompactionActionExecutor.needCompact checks one or both thresholds.
    commits = "hoodie.compact.inline.max.delta.commits"
    seconds = "hoodie.compact.inline.max.delta.seconds"
    if commits in writer and settings.get(COMPACTION_TRIGGER) == "TIME_ELAPSED":
        yield ["GATE_OFF", "writer", commits, COMPACTION_TRIGGER, "The trigger uses only elapsed time."]
    if seconds in writer and settings.get(COMPACTION_TRIGGER) in ("NUM_COMMITS", "NUM_COMMITS_AFTER_LAST_REQUEST"):
        yield ["GATE_OFF", "writer", seconds, COMPACTION_TRIGGER, "The trigger uses only commit count."]

    inline, schedule = "hoodie.compact.inline", "hoodie.compact.schedule.inline"
    if str(settings.get(inline)).lower() == str(settings.get(schedule)).lower() == "true":
        yield ["CONTRADICTION", "writer", inline, schedule, "Inline compaction and scheduling are exclusive."]


def cleaning_rules(settings, warnings):
    """Report only findings shared by the applicable writer paths."""
    writer, table = settings.writer, settings.table
    retention = {
        CLEAN_COMMITS: "KEEP_LATEST_COMMITS",
        "hoodie.clean.hours.retained": "KEEP_LATEST_BY_HOURS",
        "hoodie.clean.fileversions.retained": "KEEP_LATEST_FILE_VERSIONS",
    }
    specified = [key for key in retention if key in writer]
    if not specified and ARCHIVE_MIN not in writer and ARCHIVE_MAX not in writer:
        return

    def policy_for(writer_engine):
        # Only Core infers the policy from a single retention option.
        if writer_engine == "flink" or CLEAN_POLICY in writer or CLEAN_POLICY in table:
            return settings.get(CLEAN_POLICY, writer_engine)
        return retention[specified[0]] if len(specified) == 1 else "KEEP_LATEST_COMMITS"

    policies = {policy_for(name) for name in settings.engines}
    for key in specified:
        if all(policy in retention.values() and policy != retention[key] for policy in policies):
            yield ["GATE_OFF", "writer", key, CLEAN_POLICY, "Retention option does not match the cleaner policy."]

    if policies != {"KEEP_LATEST_COMMITS"} or not writer.keys() & {ARCHIVE_MIN, ARCHIVE_MAX, CLEAN_COMMITS}:
        return

    def archive_checks(name, flink_defaults=None):
        # HoodieWriteConfig.validate rejects an inverted window but only warns about cleaning.
        low = as_int(settings.get(ARCHIVE_MIN, name, flink_defaults=flink_defaults))
        high = as_int(settings.get(ARCHIVE_MAX, name, flink_defaults=flink_defaults))
        clean = as_int(settings.get(CLEAN_COMMITS, name, flink_defaults=flink_defaults))
        return (low is not None and high is not None and low >= high,
                low is not None and clean is not None and low <= clean)

    checks = [archive_checks(name) for name in settings.engines]
    windows = flink_archive_windows(settings.raw_writer) if "flink" in settings.engines else None
    if windows:
        direct, sql = (archive_checks("flink", defaults) for defaults in windows)
        if sql != direct:
            checks.extend((direct, sql))
            warnings.append("Flink SQL and direct Flink writers can produce different archival findings. "
                            f"Verify the writer's resolved {ARCHIVE_MIN} and {ARCHIVE_MAX}.")
    if all(conflict for conflict, _ in checks):
        yield ["CONTRADICTION", "writer", ARCHIVE_MIN, ARCHIVE_MAX, "Maximum must exceed minimum."]
    if all(risk for _, risk in checks):
        yield ["RETENTION_WARNING", "writer", ARCHIVE_MIN, CLEAN_COMMITS,
               "Archival may adjust the minimum to keep more commits than the cleaner."]


def review(catalog, writer_props, table_config, engine):
    findings = []
    warnings = list(catalog.warnings)
    writer = check_keys(catalog, writer_props, "writer", findings, spark=engine == "spark")
    table = check_keys(catalog, table_config, "table", findings)
    version = table.get(TABLE_VERSION, table_config.get(TABLE_VERSION))
    if version is not None and str(version).strip() not in REVIEWED_TABLE_VERSIONS:
        warnings.append(f"Unsupported or invalid {TABLE_VERSION}. Skipped version-dependent checks. "
                        f"Supported table versions are {', '.join(REVIEWED_TABLE_VERSIONS)}.")
        # Preserve the distinction between a skipped version and an omitted one.
        table[TABLE_VERSION] = None
    if writer_props and engine is None:
        warnings.append("No writer engine supplied. Only shared checks apply. "
                        "Specify --engine to include engine-specific checks.")
    if writer:
        settings = ConfigSettings(catalog, writer, table, engine, writer_props)
        findings.extend(check_table(settings))
        findings.extend(metadata_gates(settings))
        findings.extend(concurrency_conflicts(settings))
        findings.extend(compaction_rules(settings))
        findings.extend(cleaning_rules(settings, warnings))
    return findings, warnings


def main(argv=None):
    parser = catalog_parser(__doc__)
    parser.add_argument("--writer-props", help="Normalized writer properties (JSON file, - for stdin)")
    parser.add_argument("--table-config", help="Persisted table properties (JSON file, - for stdin)")
    args = parser.parse_args(argv)
    if not (args.writer_props or args.table_config) or args.writer_props == args.table_config == "-":
        parser.error("Supply writer or table properties and use stdin at most once")
    catalog = Catalog.load(args.catalog)
    findings, warnings = review(catalog, read_properties(args.writer_props),
                                read_properties(args.table_config), args.engine)
    return {"catalog": catalog.source, "writer_engine": args.engine, "warnings": warnings,
            "columns": ["code", "scope", "key", "relatedKey", "reason"], "rows": findings}


if __name__ == "__main__":
    raise SystemExit(run("config_review", main))
