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

# Tool helper: catalog clients for the catalog tools.

"""Read-only access to the Hive metastore and AWS Glue for the catalog tools.

Both catalogs are reached through their own clients (``hive-metastore-client`` over Thrift,
``boto3`` for Glue) and return the same ``CatalogTable``. Nothing here creates, alters or syncs
a table. A missing client library is ``CAPABILITY_NOT_AVAILABLE``; a catalog that refuses or
cannot be reached is ``CATALOG_NOT_REACHABLE``; a table the catalog does not have is ``None``.
"""

import contextlib
import os
import re
from pathlib import Path
from urllib.parse import urlparse

import lakehouse_tool as lt

CATALOGS = ("hms", "glue")
TIMEOUT_SECONDS = 30
# The metastore's get_partitions takes the limit as a 16-bit integer.
HMS_MAX_PARTITIONS = 32766


class CatalogTable:
    """One registration: the fields the tools compare with storage."""

    def __init__(self, catalog, database, name, location, table_type, input_format, parameters,
                 columns, partition_keys, serde_parameters=None):
        self.catalog, self.database, self.name = catalog, database, name
        self.location, self.table_type, self.input_format = location, table_type, input_format
        self.parameters = dict(parameters or {})
        self.serde_parameters = dict(serde_parameters or {})
        self.columns = list(columns)            # [(name, type)]
        self.partition_keys = list(partition_keys)  # [(name, type)]

    @property
    def qualified_name(self):
        return "%s.%s" % (self.database, self.name)

    def is_hudi(self):
        provider = (self.parameters.get("spark.sql.sources.provider") or "").lower()
        return provider == "hudi" or "hoodie" in (self.input_format or "").lower()

    def query_type(self):
        """snapshot, read_optimized, or None for a table that is not Hudi. From the input
        format the sync registered, and the read-optimized flag Hive sync writes into the serde
        parameters (a table property in older syncs), as query engines read it."""
        if not self.is_hudi():
            return None
        fmt = (self.input_format or "").lower()
        if "realtime" in fmt:
            return "snapshot"
        flags = (self.serde_parameters.get("hoodie.query.as.ro.table"),
                 self.parameters.get("hoodie.query.as.ro.table"),
                 self.parameters.get("option.hoodie.query.as.ro.table"))
        if any(str(f).lower() == "true" for f in flags) or self.name.endswith("_ro"):
            return "read_optimized"
        return "snapshot"


def candidate_names(name):
    """The name and, for a merge-on-read table, its _ro and _rt registrations."""
    if name.endswith(("_ro", "_rt")):
        return [name]
    return [name, name + "_ro", name + "_rt"]


def split_name(value):
    """``database.table`` as the tools take it."""
    parts = value.split(".")
    if len(parts) != 2 or not all(re.fullmatch(r"[A-Za-z0-9_\-]+", p) for p in parts):
        raise lt.ToolError("INVALID_ARGUMENT", "Expected a table name as database.table.",
                           "Pass --table with the database and the table, such as sales.orders.")
    return parts[0], parts[1]


# How the reason starts when a catalog may be configured in a file that cannot be read.
CANNOT_READ = "cannot read"


def hive_site_uri():
    """``(uri, file, problem)``: hive.metastore.uris and the hive-site.xml that holds it, or
    Nones, with the reason when a hive-site.xml could not be read."""
    problem = None
    spark_home = os.environ.get("SPARK_HOME")
    for conf_dir in (os.environ.get("HIVE_CONF_DIR"),
                     spark_home and os.path.join(spark_home, "conf")):
        site = conf_dir and os.path.join(conf_dir, "hive-site.xml")
        if site:
            try:
                text = Path(site).read_text(encoding="utf-8", errors="replace")
            except (FileNotFoundError, NotADirectoryError, IsADirectoryError):
                continue
            except OSError as exc:
                problem = problem or "%s %s: %s" % (CANNOT_READ, site, exc.strerror)
                continue
            match = re.search(r"<name>\s*hive\.metastore\.uris\s*</name>\s*<value>\s*([^<]+?)\s*"
                              r"</value>", text)
            if match:
                return match.group(1), site, None
    return None, None, problem


def metastore_addresses(uri):
    """``[(host, port)]`` of a metastore URI, which may list several, separated by commas."""
    addresses = []
    for item in filter(None, (part.strip() for part in uri.split(","))):
        parsed = urlparse(item)                 # ValueError: a port or bracket that is not one
        if parsed.scheme != "thrift" or not parsed.hostname:
            raise ValueError("not thrift://host:port")
        addresses.append((parsed.hostname, parsed.port or 9083))
    if not addresses:
        raise ValueError("no address")
    return addresses


def add_arguments(parser):
    parser.add_argument("--metastore-uri",
                        help="Hive metastore URI, thrift://host:9083, or several separated by "
                             "commas, tried in turn. Default: HIVE_METASTORE_URIS "
                             "or hive.metastore.uris in hive-site.xml.")
    parser.add_argument("--glue-region", help="AWS region of the Glue catalog. Default: the "
                                              "AWS configuration of the session.")
    parser.add_argument("--glue-catalog-id", help="Glue catalog id (AWS account), if not the "
                                                  "session's own.")


def check_partition_limit(args):
    """Refuse, before any catalog is read, a --max-partitions the metastore cannot take."""
    if args.catalog in ("all", "hms") and args.max_partitions > HMS_MAX_PARTITIONS:
        raise lt.ToolError("INVALID_ARGUMENT",
                           "The Hive metastore returns at most %d partitions per call."
                           % HMS_MAX_PARTITIONS,
                           "Pass --max-partitions %d or less, or --catalog glue."
                           % HMS_MAX_PARTITIONS)


def set_timeout(client, seconds):
    """Give the client's Thrift socket a timeout, which it applies when it opens and keeps for
    every call, so that a stalled metastore cannot hang the tool."""
    transport = client._oprot.trans
    for _ in range(3):                          # the buffered transport wraps the socket
        if hasattr(transport, "setTimeout"):
            transport.setTimeout(seconds * 1000)
            return
        transport = next((v for k, v in vars(transport).items() if k.endswith("__trans")
                          or k == "_trans"), None)
        if transport is None:
            break
    raise RuntimeError("the metastore client has no socket to time out")


def close_quietly(client):
    """Close a metastore client, if any; that its connection is dead is not a finding."""
    if client is not None:
        with contextlib.suppress(Exception):
            client.close()


class Hms:
    name = "hms"

    def __init__(self, uri):
        try:
            self.addresses = metastore_addresses(uri)
        except ValueError:
            raise lt.ToolError("INVALID_ARGUMENT", "The metastore URI is not thrift://host:port.",
                               "Pass --metastore-uri thrift://host:9083.") from None
        self._client = None

    @property
    def where(self):
        """The address in use, or all of them before one has answered."""
        used = self.addresses[:1] if self._client else self.addresses
        return ", ".join("%s:%s" % address for address in used)

    def _connect(self):
        """The open client. The addresses are tried in turn, as Hive clients do, and the one
        that answers is tried first when a later call has to connect again."""
        if self._client is None:
            try:
                from hive_metastore_client import HiveMetastoreClient
            except ImportError:
                raise lt.ToolError("CAPABILITY_NOT_AVAILABLE",
                                   "The Hive metastore client is not installed.",
                                   "pip install 'hive-metastore-client==1.0.9'") from None
            failure = None
            for address in list(self.addresses):
                client = None
                try:
                    client = HiveMetastoreClient(*address)
                    set_timeout(client, TIMEOUT_SECONDS)
                    client.open()
                    if len(self.addresses) > 1:
                        client.get_all_databases()  # an address can take a call and not answer
                except Exception as exc:  # noqa: BLE001
                    failure = failure or exc
                    close_quietly(client)
                    continue
                self.addresses.remove(address)
                self.addresses.insert(0, address)
                self._client = client
                break
            else:
                raise unreachable("the Hive metastore at %s" % self.where, failure) from None
        return self._client

    def close(self):
        close_quietly(self._client)
        self._client = None

    def _call(self, what, fn, *args):
        """Call the metastore. After a failure the connection is dropped: the late reply of a
        call that timed out would be read as the answer to the next one."""
        try:
            return fn(*args)
        except Exception as exc:  # noqa: BLE001
            if type(exc).__name__ == "NoSuchObjectException":
                return None
            error = unreachable("the Hive metastore at %s (%s)" % (self.where, what), exc)
            self.close()
            raise error from None

    def ping(self):
        client = self._connect()
        self._call("listing databases", client.get_all_databases)

    def get_table(self, database, name):
        client = self._connect()
        table = self._call("reading %s.%s" % (database, name), client.get_table, database, name)
        if table is None:
            return None
        sd = table.sd
        serde = sd.serdeInfo if sd else None
        return CatalogTable(
            "hms", table.dbName, table.tableName, sd.location if sd else None, table.tableType,
            sd.inputFormat if sd else None, table.parameters,
            [(c.name, c.type) for c in (sd.cols if sd else [])],
            [(c.name, c.type) for c in (table.partitionKeys or [])],
            serde.parameters if serde else None)

    def partitions(self, database, name, limit):
        """[(values, location)] of at most ``limit`` partitions, and whether there are more."""
        if limit > HMS_MAX_PARTITIONS:
            raise lt.ToolError("INVALID_ARGUMENT",
                               "The Hive metastore returns at most %d partitions per call."
                               % HMS_MAX_PARTITIONS,
                               "Pass --max-partitions %d or less." % HMS_MAX_PARTITIONS)
        client = self._connect()
        parts = self._call("listing partitions of %s.%s" % (database, name),
                           client.get_partitions, database, name, limit + 1) or []
        rows = [(list(p.values), p.sd.location if p.sd else None) for p in parts]
        return rows[:limit], len(rows) > limit

    def databases(self):
        client = self._connect()
        return self._call("listing databases", client.get_all_databases) or []

    def tables(self, database):
        client = self._connect()
        return self._call("listing tables of %s" % database, client.get_all_tables, database) or []


class Glue:
    name = "glue"

    def __init__(self, region=None, catalog_id=None):
        self.region, self.catalog_id = region, catalog_id
        self._client = None

    @property
    def where(self):
        return "Glue%s%s" % (" in " + self.region if self.region else "",
                             " catalog " + self.catalog_id if self.catalog_id else "")

    def _connect(self):
        if self._client is None:
            try:
                import boto3
            except ImportError:
                raise lt.ToolError("CAPABILITY_NOT_AVAILABLE", "boto3 is not installed.",
                                   "pip install boto3") from None
            try:
                self._client = boto3.client("glue", region_name=self.region) if self.region \
                    else boto3.client("glue")
            except Exception as exc:  # noqa: BLE001 - no region or a broken profile
                raise unreachable(self.where, exc) from None
        return self._client

    def _kwargs(self, **kwargs):
        if self.catalog_id:
            kwargs["CatalogId"] = self.catalog_id
        return kwargs

    def _call(self, what, fn, **kwargs):
        try:
            return fn(**self._kwargs(**kwargs))
        except Exception as exc:  # noqa: BLE001
            code = getattr(exc, "response", {}).get("Error", {}).get("Code")
            if code == "EntityNotFoundException":
                return None
            raise unreachable("%s (%s)" % (self.where, what), exc) from None

    def close(self):
        pass

    def ping(self):
        self._call("listing databases", self._connect().get_databases, MaxResults=1)

    def get_table(self, database, name):
        out = self._call("reading %s.%s" % (database, name), self._connect().get_table,
                         DatabaseName=database, Name=name)
        if out is None:
            return None
        table = out["Table"]
        sd = table.get("StorageDescriptor") or {}
        return CatalogTable(
            "glue", table.get("DatabaseName", database), table["Name"], sd.get("Location"),
            table.get("TableType"), sd.get("InputFormat"), table.get("Parameters"),
            [(c["Name"], c.get("Type")) for c in sd.get("Columns", [])],
            [(c["Name"], c.get("Type")) for c in table.get("PartitionKeys", [])],
            (sd.get("SerdeInfo") or {}).get("Parameters"))

    def partitions(self, database, name, limit):
        client, rows, token = self._connect(), [], None
        while len(rows) <= limit:
            kwargs = {"DatabaseName": database, "TableName": name,
                      "MaxResults": min(1000, limit + 1 - len(rows))}
            if token:
                kwargs["NextToken"] = token
            out = self._call("listing partitions of %s.%s" % (database, name),
                             client.get_partitions, **kwargs) or {}
            rows += [(p["Values"], (p.get("StorageDescriptor") or {}).get("Location"))
                     for p in out.get("Partitions", [])]
            token = out.get("NextToken")
            if not token:
                break
        return rows[:limit], len(rows) > limit

    def databases(self):
        client, names, token = self._connect(), [], None
        while True:
            kwargs = {"NextToken": token} if token else {}
            out = self._call("listing databases", client.get_databases, **kwargs) or {}
            names += [d["Name"] for d in out.get("DatabaseList", [])]
            token = out.get("NextToken")
            if not token:
                return names

    def tables(self, database):
        client, names, token = self._connect(), [], None
        while True:
            kwargs = {"DatabaseName": database}
            if token:
                kwargs["NextToken"] = token
            out = self._call("listing tables of %s" % database, client.get_tables, **kwargs) or {}
            names += [t["Name"] for t in out.get("TableList", [])]
            token = out.get("NextToken")
            if not token:
                return names


def unreachable(where, exc):
    return lt.ToolError("CATALOG_NOT_REACHABLE", "Could not read %s: %s: %s"
                        % (where, type(exc).__name__, exc),
                        "Check that the catalog is reachable from this session and that its "
                        "credentials allow reading it.")


def configured(args, wanted):
    """``[(name, catalog or None, how it was configured or why not)]`` for the catalogs in
    ``wanted``. A catalog with no configuration is listed with ``None``."""
    out = []
    if "hms" in wanted:
        uri, problem = args.metastore_uri or os.environ.get("HIVE_METASTORE_URIS"), None
        if not uri:
            uri, _, problem = hive_site_uri()
        out.append(("hms", Hms(uri), "configured") if uri else
                   ("hms", None,
                    problem or "no --metastore-uri, HIVE_METASTORE_URIS or hive-site.xml"))
    if "glue" in wanted:
        region = args.glue_region or _session_region()
        if region:
            out.append(("glue", Glue(region, args.glue_catalog_id), "configured"))
        else:
            out.append(("glue", None, "no --glue-region and no AWS region in the session"))
    return out


def _session_region():
    """The AWS region the session is configured with, or None (also without boto3, which the
    Glue client then reports)."""
    try:
        import boto3
        return boto3.Session().region_name
    except Exception:  # noqa: BLE001 - no boto3 or a broken profile: no region known
        return os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION")


SCHEME_ALIASES = {"s3a": "s3", "s3n": "s3", "abfss": "abfs", "wasbs": "wasb", "gs": "gs"}


def same_location(a, b):
    """Whether two table locations name the same directory: scheme aliases (s3/s3a/s3n,
    abfs/abfss, wasb/wasbs), the default HDFS port and a trailing slash do not matter; file:
    and a bare local path are the same. A malformed location matches nothing."""
    def norm(value):
        if not value:
            return None
        value = value.rstrip("/")
        try:
            parsed = urlparse(value)
        except ValueError:
            return None
        scheme = parsed.scheme.lower()
        if scheme in ("", "file"):
            return ("file", os.path.normpath(parsed.path or value))
        scheme = SCHEME_ALIASES.get(scheme, scheme)
        netloc = parsed.netloc.lower()
        if scheme == "hdfs" and netloc.endswith(":8020"):
            netloc = netloc[:-len(":8020")]
        return (scheme, netloc, os.path.normpath(parsed.path or "/"))
    return norm(a) is not None and norm(a) == norm(b)
