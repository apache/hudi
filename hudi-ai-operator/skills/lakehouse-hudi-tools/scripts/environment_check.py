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

# Tool: metadata | Formats: Hudi, Iceberg | Backends: python | Benefits from Spark: no
# /// script
# requires-python = ">=3.10"
# dependencies = ["hudi==0.7.0", "hive-metastore-client==1.0.9", "boto3"]
# ///
"""Probe what this session can reach, once, and cache it for the other tools.

One row per component: the Python libraries (hudi-rs, PyIceberg, PyArrow, the catalog
clients), the JDK and its tools, Spark (a Spark home, launchers on the PATH, a Spark Connect
endpoint, the master, the Hudi extension), the Hive metastore, Glue credentials and, with
--path, the table's storage. The Python libraries are those of the environment the tool runs
in, which under uv run are the ones the catalog tools declare too. Nothing is installed or
changed; the only network calls are a TCP connect to a configured Spark Connect endpoint or
metastore, and reading the table version. AWS credentials are looked for, never resolved: no
credential process is run and no instance metadata is asked.
The result is cached in the user's cache directory and reused until it is older than
--max-age or --refresh is passed; one with an unreachable or error row is not cached. What to do
with Spark when it matters is decided elsewhere.
"""

import contextlib
import hashlib
import importlib
import json
import os
import platform
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from urllib.parse import urlparse

import catalog_client as cc
import lakehouse_tool as lt

COLUMNS = ["component", "status", "version", "detail"]
STATUSES = ("available", "missing", "unreachable", "not_configured", "error")
CACHE_VERSION = 1


def cache_file():
    base = os.environ.get("XDG_CACHE_HOME") or os.path.join(os.path.expanduser("~"), ".cache")
    return Path(base) / "hudi-lakehouse-skills" / "environment.json"


def row(component, status, version=None, detail=""):
    assert status in STATUSES, status
    return [component, status, version, lt.redact(detail)]


def module_row(component, module, attribute="__version__"):
    try:
        mod = importlib.import_module(module)
    except ImportError:
        return row(component, "missing", None, "pip install %s" % component)
    except Exception as exc:  # noqa: BLE001 - a broken install is still a finding
        return row(component, "error", None, "import failed: %s" % type(exc).__name__)
    return row(component, "available", str(getattr(mod, attribute, None) or "") or None)


def hudi_rs_row():
    out = module_row("hudi", "hudi")
    if out[1] == "available":
        readable = lt.readable_table_versions()
        out[3] = ("reads table versions %s" % ", ".join(map(str, readable)) if readable
                  else "this release does not list the table versions it reads")
    return out


def address(uri, default_port):
    """``(host, port)`` of a URI; the host is None when the URI has none or is malformed."""
    try:
        parsed = urlparse(uri)
        return parsed.hostname, parsed.port or default_port
    except ValueError:
        return None, default_port


def tcp_reachable(host, port, timeout=2.0):
    try:
        with contextlib.closing(socket.create_connection((host, port), timeout=timeout)):
            return True
    except (OSError, UnicodeError):             # UnicodeError: not a host name
        return False


def run_version(command, pattern):
    try:
        proc = subprocess.run(command, capture_output=True, text=True, timeout=20)
    except (OSError, subprocess.TimeoutExpired):
        return None
    match = re.search(pattern, proc.stdout + proc.stderr)
    return match.group(1) if match else None


def java_rows():
    java_home = os.environ.get("JAVA_HOME")
    java = os.path.join(java_home, "bin", "java") if java_home else shutil.which("java")
    if not java or not os.path.exists(java):
        return [row("java", "missing", None, "no JAVA_HOME and no java on the PATH")]
    version = run_version([java, "-version"], r'version "([^"]+)"')
    rows = [row("java", "available" if version else "error", version,
                "JAVA_HOME" if java_home else "PATH")]
    bin_dir = os.path.dirname(java)
    for tool in ("jcmd", "jstack", "jmap"):
        found = os.path.exists(os.path.join(bin_dir, tool)) or shutil.which(tool)
        rows.append(row(tool, "available" if found else "missing", None,
                        "" if found else "JDK tool not found beside java or on the PATH"))
    return rows


def spark_defaults(spark_home):
    """The settings of spark-defaults.conf, and why it could not be read or None."""
    conf_dir = os.environ.get("SPARK_CONF_DIR") or (spark_home and os.path.join(spark_home, "conf"))
    props = {}
    path = conf_dir and os.path.join(conf_dir, "spark-defaults.conf")
    if path:
        try:
            text = Path(path).read_text(encoding="utf-8", errors="replace")
        except (FileNotFoundError, NotADirectoryError, IsADirectoryError):
            return props, None
        except OSError as exc:
            return props, "cannot read %s: %s" % (path, exc.strerror)
        for line in text.splitlines():
            line = line.strip()
            if line and not line.startswith("#"):
                parts = re.split(r"[\s=]+", line, maxsplit=1)
                if len(parts) == 2:
                    props[parts[0]] = parts[1].strip()
    return props, None


def spark_rows():
    rows = []
    spark_home = os.environ.get("SPARK_HOME")
    version = None
    if spark_home and os.path.isfile(os.path.join(spark_home, "bin", "spark-submit")):
        jars = os.path.join(spark_home, "jars")
        cores = sorted(Path(jars).glob("spark-core_*.jar")) if os.path.isdir(jars) else []
        match = re.search(r"spark-core_[\d.]+-(.+)\.jar$", cores[0].name) if cores else None
        version = match.group(1) if match else None
        rows.append(row("spark_home", "available", version, "SPARK_HOME"))
    elif spark_home:
        rows.append(row("spark_home", "error", None, "SPARK_HOME has no bin/spark-submit"))
    else:
        rows.append(row("spark_home", "not_configured", None, "SPARK_HOME is not set"))
    launchers = [name for name in ("spark-submit", "spark-sql", "spark-shell", "pyspark")
                 if shutil.which(name)]
    rows.append(row("spark_launchers", "available" if launchers else "missing", None,
                    "on the PATH: " + ", ".join(launchers) if launchers else
                    "no spark-submit, spark-sql, spark-shell or pyspark on the PATH"))
    remote = os.environ.get("SPARK_REMOTE")
    if remote:
        host, port = address(remote, 15002)
        reachable = bool(host) and tcp_reachable(host, port)
        rows.append(row("spark_connect", "available" if reachable else "unreachable", None,
                        "SPARK_REMOTE %s:%s" % (host or "?", port)))
    else:
        rows.append(row("spark_connect", "not_configured", None, "SPARK_REMOTE is not set"))
    defaults, problem = spark_defaults(spark_home)
    master = os.environ.get("MASTER") or defaults.get("spark.master")
    if problem and not master:
        rows.append(row("spark_master", "error", None, problem))
    else:
        rows.append(row("spark_master", "available" if master else "not_configured", None,
                        master or "no spark.master in spark-defaults.conf and no MASTER; "
                        "spark-submit defaults to local[*]"))
    rows.append(hudi_extension_row(spark_home, defaults, problem))
    return rows


def hudi_extension_row(spark_home, defaults, problem):
    found = []
    jars = os.path.join(spark_home, "jars") if spark_home else None
    if jars and os.path.isdir(jars):
        found += ["jars/" + p.name for p in sorted(Path(jars).glob("hudi-spark*bundle*.jar"))]
    for key in ("spark.jars", "spark.jars.packages"):
        found += ["%s: %s" % (key, item) for item in defaults.get(key, "").split(",")
                  if "hudi" in item.lower()]
    extension = "HoodieSparkSessionExtension" in defaults.get("spark.sql.extensions", "")
    if problem:
        return row("hudi_spark_extension", "error", None, "; ".join(found + [problem]))
    if not found:
        return row("hudi_spark_extension", "missing", None,
                   "no Hudi Spark bundle in SPARK_HOME/jars or spark-defaults.conf; pass it "
                   "with --jars or --packages")
    match = re.search(r"bundle_[\d.]+-([\w.\-]+?)\.jar", found[0])
    return row("hudi_spark_extension", "available", match.group(1) if match else None,
               "; ".join(found) + ("" if extension else
                                   "; spark.sql.extensions does not name the Hudi extension"))


def metastore_uri(explicit):
    """``(uri, where it comes from, problem)``, as catalog_client.hive_site_uri."""
    if explicit:
        return explicit, "--metastore-uri", None
    if os.environ.get("HIVE_METASTORE_URIS"):
        return os.environ["HIVE_METASTORE_URIS"], "HIVE_METASTORE_URIS", None
    return cc.hive_site_uri()


def metastore_row(explicit):
    """Whether one of the metastore's addresses, tried in turn as the catalog tools do, answers."""
    uri, source, problem = metastore_uri(explicit)
    if problem:
        return row("hive_metastore", "error", None, problem)
    if not uri:
        return row("hive_metastore", "not_configured", None,
                   "no --metastore-uri, HIVE_METASTORE_URIS or hive-site.xml")
    try:
        addresses = cc.metastore_addresses(uri)
    except ValueError:
        return row("hive_metastore", "unreachable", None,
                   "the address from %s is not thrift://host:port" % source)
    for host, port in addresses:
        if tcp_reachable(host, port):
            return row("hive_metastore", "available", None, "%s:%s from %s" % (host, port, source))
    return row("hive_metastore", "unreachable", None, "%s from %s" % (
        ", ".join("%s:%s" % address for address in addresses), source))


def catalog_rows(args):
    rows = [metastore_row(args.metastore_uri)]
    try:
        import boto3
        session = boto3.Session()
        source = aws_credential_source(session)
        region = session.region_name
        if source and region:
            rows.append(row("glue", "available", None, "credentials (%s) and region %s found, "
                            "not resolved; reachability is checked by catalog_lookup.py"
                            % (source, region)))
        else:
            rows.append(row("glue", "not_configured", None,
                            "no AWS credential source in the environment or the profile (an "
                            "instance or container role is not probed)" if not source
                            else "no AWS region"))
    except ImportError:
        rows.append(row("glue", "missing", None, "boto3 is not installed"))
    except Exception as exc:  # noqa: BLE001 - a broken AWS profile is a finding
        rows.append(row("glue", "error", None, "AWS configuration: %s" % type(exc).__name__))
    return rows


AWS_CREDENTIAL_ENV = ("AWS_ACCESS_KEY_ID", "AWS_WEB_IDENTITY_TOKEN_FILE",
                      "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
                      "AWS_CONTAINER_CREDENTIALS_FULL_URI")
AWS_PROFILE_KEYS = ("aws_access_key_id", "credential_process", "role_arn", "sso_session",
                    "sso_start_url", "web_identity_token_file", "credential_source")


def aws_credential_source(session):
    """Where AWS credentials would come from, without resolving them, or None."""
    for name in AWS_CREDENTIAL_ENV:
        if os.environ.get(name):
            return "environment"
    try:
        # The profile as the config and credentials files hold it; nothing is run.
        profile = session._session.full_config.get("profiles", {}).get(session.profile_name, {})
    except Exception:  # noqa: BLE001 - an unreadable config is no source
        profile = {}
    for key in AWS_PROFILE_KEYS:
        if profile.get(key):
            return "profile %s" % session.profile_name
    return None


def storage_row(path):
    try:
        version, missing = lt.read_table_version(path)
        if version is None:
            table = lt.open_hudi_table(path)
            version = lt.table_identity(table)["version"]
        return row("table_storage", "available", None,
                   "Hudi table version %s is readable at the path" % version)
    except lt.ToolError as exc:
        status = "unreachable" if exc.code in ("TABLE_NOT_READABLE",) else "error"
        if exc.code == "UNSUPPORTED_TABLE_VERSION":
            status = "available"
        return row("table_storage", status, None, "%s: %s" % (exc.code, exc.message))


def probe(args):
    rows = [row("python", "available", platform.python_version(), sys.executable),
            hudi_rs_row(),
            module_row("pyarrow", "pyarrow"),
            module_row("pyiceberg", "pyiceberg"),
            module_row("hive-metastore-client", "hive_metastore_client", "__name__"),
            module_row("boto3", "boto3")]
    if rows[-2][1] == "available":
        rows[-2][2] = None
    rows += java_rows()
    rows += spark_rows()
    rows += catalog_rows(args)
    if args.path:
        rows.append(storage_row(args.path))
    return rows


def cache_key(args):
    relevant = {k: os.environ.get(k) for k in ("SPARK_HOME", "SPARK_REMOTE", "JAVA_HOME",
                                                "HIVE_METASTORE_URIS", "HIVE_CONF_DIR",
                                                "SPARK_CONF_DIR", "MASTER", "AWS_PROFILE",
                                                "AWS_REGION", "AWS_DEFAULT_REGION", "PATH")}
    relevant.update({k: bool(os.environ.get(k)) for k in AWS_CREDENTIAL_ENV})
    relevant.update({k: os.environ.get(k) for k in ("AWS_CONFIG_FILE",
                                                    "AWS_SHARED_CREDENTIALS_FILE")})
    relevant.update(path=args.path, metastore_uri=args.metastore_uri,
                    python=sys.executable, cache_version=CACHE_VERSION,
                    files=config_file_stamps())
    return hashlib.sha256(json.dumps(relevant, sort_keys=True).encode()).hexdigest()


def config_file_stamps():
    """Modification times of the files that configure what is probed, so that a change to any
    of them makes the cached result stale."""
    home = Path.home()
    conf_dirs = [os.environ.get("HIVE_CONF_DIR"), os.environ.get("SPARK_CONF_DIR"),
                 os.environ.get("SPARK_HOME") and os.path.join(os.environ["SPARK_HOME"], "conf")]
    files = [os.path.join(d, n) for d in conf_dirs if d
             for n in ("hive-site.xml", "spark-defaults.conf")]
    files += [os.environ.get("AWS_CONFIG_FILE") or str(home / ".aws" / "config"),
              os.environ.get("AWS_SHARED_CREDENTIALS_FILE") or str(home / ".aws" / "credentials")]
    stamps = {}
    for name in files:
        with contextlib.suppress(OSError):
            stamps[name] = os.stat(name).st_mtime_ns
    return stamps


def load_cache(path, key, max_age):
    """The cached result, or None when there is none, it is stale, or it is malformed."""
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if not isinstance(data, dict) or data.get("key") != key:
        return None
    checked_at, rows = data.get("checked_at"), data.get("rows")
    if isinstance(checked_at, bool) or not isinstance(checked_at, (int, float)) or \
            not time.time() - max_age <= checked_at <= time.time():
        return None
    if not isinstance(rows, list) or not all(
            isinstance(r, list) and len(r) == len(COLUMNS) for r in rows):
        return None
    return data


def save_cache(path, key, rows):
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile("w", dir=path.parent, delete=False,
                                         encoding="utf-8") as handle:
            json.dump({"key": key, "checked_at": time.time(), "rows": rows}, handle)
        os.chmod(handle.name, 0o600)
        os.replace(handle.name, path)
        return None
    except OSError as exc:
        return "The result could not be cached: %s." % exc.strerror


def drop_cache(path):
    try:
        path.unlink(missing_ok=True)
    except NotADirectoryError:                  # so there was no earlier result
        pass
    except OSError as exc:
        return "The earlier cached result could not be removed: %s." % exc.strerror
    return None


def execute(args):
    path = cache_file()
    key = cache_key(args)
    warnings = []
    cached = None if (args.refresh or args.no_cache) else load_cache(path, key, args.max_age)
    if cached:
        rows = cached["rows"]
        age = int(time.time() - cached["checked_at"])
        warnings.append("From the cache, checked %d seconds ago; pass --refresh to probe again."
                        % age)
    else:
        rows = probe(args)
        if not args.no_cache:
            # A failure can be over by the next run, with nothing in the key to show it. An
            # earlier success is dropped too: it no longer holds.
            failed = any(r[1] in ("unreachable", "error") for r in rows)
            problem = drop_cache(path) if failed else save_cache(path, key, rows)
            if problem:
                warnings.append(problem)
    return lt.result(COLUMNS, rows, warnings=warnings)


def parser():
    p = lt.Parser(prog="environment_check.py", description=__doc__)
    p.add_path(required=False)
    p.add_argument("--metastore-uri", help="Hive metastore URI, such as thrift://host:9083.")
    p.add_argument("--refresh", action="store_true", help="Probe again, ignoring the cache.")
    p.add_argument("--no-cache", action="store_true", help="Neither read nor write the cache.")
    p.add_argument("--max-age", type=lt.positive_int, default=12 * 3600,
                   help="Seconds a cached result is reused (default 12 hours).")
    return p


if __name__ == "__main__":
    sys.exit(lt.run("environment_check", parser(), execute))
