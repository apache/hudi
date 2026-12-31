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
# Tool helper: the output contract and opening a table, imported by every tool.

"""Shared helper of the hudi-lakehouse-skills tools: the output contract and opening a table.

Every tool prints exactly one JSON object on stdout, and exits 0 for a result, 1 for an error:

    result: {"command", "engine", "columns", "rows", "row_count", "total_rows", "truncated",
             optional "table", "warnings", "gaps"}
    error:  {"command", "engine", "error": {"code", "message", "remedy", optional "call"}}

``engine`` is the back end that produced the output (``python`` or ``spark``). The JSON Schema is
``references/output.schema.json``. A tool builds its result with ``result()``, raises
``ToolError`` for an error, and hands both to ``run()``. ``run()`` keeps stdout for that one
object (anything else printed meanwhile goes to stderr), turns anything unexpected into a
``TOOL_ERROR`` and ``--help`` into a one-column ``usage`` result.

Redaction. Free text (messages, remedies, warnings, gap details) is redacted with
``redact()``: credentials in URIs, secret-looking ``key=value`` pairs, authorization values,
private keys and access key ids. Data values in rows, and ``call``, which the user runs and
which a tool therefore builds without credentials, are only cleared of URI credentials
(``redact_uri()``), so that ordinary data is not mangled; a tool that returns configuration
pairs names its key and value columns with ``secret_pairs`` and the values of secret-looking
keys become ``***``. Exception text from hudi-rs and from bugs is not shown, only its type,
unless ``LAKEHOUSE_TOOLS_DEBUG=1``.

The tools hold no Hudi format logic. Everything that needs Hudi semantics goes through hudi-rs
(the ``hudi`` package). A capability hudi-rs lacks is reported, as a ``gaps`` entry beside a
partial result or as ``CAPABILITY_NOT_AVAILABLE``, and is not reimplemented here.

This file is identical in every skill that carries it.
"""

import argparse
import base64
import contextlib
import datetime
import decimal
import json
import math
import os
import re
import sys
import uuid

HUDI_RS_REQUIREMENT = "hudi==0.7.0"
ENGINES = ("python", "spark")
DEBUG_ENV = "LAKEHOUSE_TOOLS_DEBUG"
MASK = "***"

EXIT_OK = 0
EXIT_ERROR = 1

# The fixed error codes. A tool never invents another one; output.schema.json lists the same set.
ERROR_CODES = {
    "INVALID_ARGUMENT": "An argument is missing, malformed or contradicts another.",
    "TABLE_NOT_FOUND": "No table exists at the location, or the catalog has no such table.",
    "INSTANT_NOT_FOUND": "The timeline has no instant at the requested time.",
    "UNSUPPORTED_TABLE_VERSION": "The table version is outside what the back end reads.",
    "CAPABILITY_NOT_AVAILABLE": "The back end or an optional dependency lacks what is needed.",
    "TABLE_NOT_READABLE": "The table exists but cannot be read: access, storage or corruption.",
    "CATALOG_NOT_REACHABLE": "The catalog could not be reached or refused the request.",
    "NEEDS_SPARK": "Only Spark can answer; ``call`` holds the statement to run there.",
    "TOOL_ERROR": "The tool failed unexpectedly. This is a bug in the tool.",
}

# The metadata table of table version 6 appends 3 digits to an instant time, up to twice.
INSTANT_TIME = re.compile(r"[0-9]{14}(?:[0-9]{3}){0,3}")
TRACKED_IN = re.compile(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+#[0-9]+")
COMMAND = re.compile(r"[a-z][a-z0-9_]*")
TABLE_TYPES = ("COPY_ON_WRITE", "MERGE_ON_READ")
TABLE_KEYS = {"format": ("hudi", "iceberg", None), "name": None,
              "type": TABLE_TYPES + (None,), "version": None}
RESULT_KEYS = {"columns", "rows", "row_count", "total_rows", "truncated", "table", "warnings",
               "gaps", "engine"}


class ToolError(Exception):
    """An error the agent relays as is. ``call`` is a read-only statement to offer the user;
    ``engine`` overrides the back end ``run()`` was given, for a tool that picks it at run time."""

    def __init__(self, code, message, remedy, call=None, engine=None):
        if code not in ERROR_CODES:
            raise ValueError("unknown error code " + code)
        if not (message and message.strip() and remedy and remedy.strip()):
            raise ValueError("an error needs a message and a remedy")
        if call is not None and not (isinstance(call, str) and call.strip()):
            raise ValueError("a call is a non-blank statement")
        if (code == "NEEDS_SPARK") != (call is not None):
            raise ValueError("NEEDS_SPARK, and only NEEDS_SPARK, carries a call")
        if engine is not None and engine not in ENGINES:
            raise ValueError("unknown engine " + engine)
        super().__init__(message)
        self.code, self.message, self.remedy = code, message, remedy
        self.call, self.engine = call, engine


class _Usage(Exception):
    def __init__(self, text):
        super().__init__(text)
        self.text = text


def _secret_values(argv, actions=()):
    """The values given to secret options, so that an error does not echo them. An option is
    secret when one of its names or its destination looks secret; an unknown option when its
    name does. Covers --password X, --password=X, -p X, -pX and options that take several
    values."""
    secret = {}                                 # option string -> how many values it takes
    for action in actions:
        names = [s.lstrip("-") for s in action.option_strings]
        if action.option_strings and (any(is_secret_key(n) for n in names)
                                      or is_secret_key(action.dest)):
            count = action.nargs if isinstance(action.nargs, int) else (
                0 if action.nargs == 0 else 1 if action.nargs in (None, "?") else -1)
            for option in action.option_strings:
                secret[option] = count
    values = []
    at = 0
    while at < len(argv):
        token = argv[at]
        at += 1
        if not (isinstance(token, str) and token.startswith("-")):
            continue
        name, eq, attached = token.partition("=")
        count = secret.get(name)
        if count is None and not eq and len(token) > 2 and token[1] != "-":
            count = secret.get(token[:2])       # -pVALUE
            if count is not None:
                values.append(token[2:])
                continue
        if count is None:
            count = 1 if is_secret_key(name.lstrip("-")) else None
        if count is None:
            continue
        if eq:
            values.append(attached)
            continue
        taken = 0
        while at < len(argv) and (count < 0 or taken < count) and isinstance(argv[at], str) \
                and not (count < 0 and argv[at].startswith("-")):
            values.append(argv[at])
            at += 1
            taken += 1
    return [v for v in values if v]


class Parser(argparse.ArgumentParser):
    """argparse whose errors are ``INVALID_ARGUMENT`` and whose ``--help`` (or any other text
    argparse would print, such as ``--version``) is a ``usage`` result."""

    def __init__(self, **kwargs):
        kwargs.setdefault("allow_abbrev", False)
        super().__init__(**kwargs)

    def parse_known_args(self, args=None, namespace=None):
        argv = list(sys.argv[1:] if args is None else args)
        self._secret_values = _secret_values(argv, self._actions)
        return super().parse_known_args(argv, namespace)

    def error(self, message):
        for value in sorted(getattr(self, "_secret_values", ()), key=len, reverse=True):
            # argparse quotes some values with repr, which escapes them.
            for form in (value, repr(value)[1:-1]):
                if form:
                    message = message.replace(form, MASK)
        raise ToolError("INVALID_ARGUMENT", message, "Run %s --help for usage." % self.prog)

    def _print_message(self, message, file=None):
        if message:
            raise _Usage(message.rstrip("\n"))

    def exit(self, status=0, message=None):
        if status == 0 and not message:
            raise _Usage(self.format_usage())
        raise ToolError("INVALID_ARGUMENT", (message or "argument parsing stopped").strip(),
                        "Run %s --help for usage." % self.prog)

    def add_path(self, required=True):
        self.add_argument("--path", required=required, type=table_path,
                          help="Table base path: a local directory or a storage URI.")

    def add_limit(self):
        self.add_argument("--limit", type=positive_int, default=None,
                          help="Return at most this many rows; the result says when it is cut.")


def table_path(value):
    """A table location as hudi-rs takes it: a URI as is, a local path made absolute."""
    value = value.strip()
    if not value:
        raise argparse.ArgumentTypeError("empty table path")
    if re.match(r"file:/(?!/)", value):           # the Hadoop form file:/tmp/t
        value = value[len("file:"):]
    if re.match(r"[A-Za-z][A-Za-z0-9+.-]*://", value):
        stripped = value.rstrip("/")
        value = value if stripped.endswith(":") else stripped
    else:
        value = os.path.abspath(os.path.expanduser(value))
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        raise argparse.ArgumentTypeError("the table path is not valid UTF-8") from None
    return value


def positive_int(value):
    try:
        number = int(value)
    except ValueError:
        raise argparse.ArgumentTypeError("expected a positive integer") from None
    if number < 1:
        raise argparse.ArgumentTypeError("expected a positive integer")
    return number


def instant_time(value):
    """An instant time as the timeline writes it: 14 digits, or 17 with milliseconds, and up to
    6 more in a metadata table."""
    if not INSTANT_TIME.fullmatch(value):
        raise argparse.ArgumentTypeError("expected an instant time such as 20240101123045678")
    return value


def gap(capability, tracked_in, detail):
    """A capability hudi-rs lacks, reported beside a partial result. ``tracked_in`` names the
    issue that adds it, such as ``apache/hudi#21224``."""
    if not (isinstance(capability, str) and capability.strip()):
        raise ValueError("a gap names the capability")
    if not TRACKED_IN.fullmatch(tracked_in):
        raise ValueError("tracked_in must look like owner/repo#123")
    return {"capability": redact(capability), "tracked_in": tracked_in,
            "detail": redact(str(detail))}


def json_value(value):
    """A data value as the contract writes it. NaN and infinities become strings, which JSON
    can hold; bytes become base64; times become ISO text; a Spark Row becomes an object, as an
    Arrow struct does; strings lose URI credentials."""
    if value is None or isinstance(value, (bool, int)):
        return value
    if isinstance(value, float):
        if math.isnan(value):
            return "NaN"
        if math.isinf(value):
            return "Infinity" if value > 0 else "-Infinity"
        return value
    if isinstance(value, str):
        return redact_uri(value.encode("utf-8", "replace").decode("utf-8"))
    if isinstance(value, (datetime.datetime, datetime.date, datetime.time)):
        return value.isoformat()
    if isinstance(value, datetime.timedelta):
        return value.total_seconds()
    if isinstance(value, (decimal.Decimal, uuid.UUID, os.PathLike)):
        return redact_uri(str(value))
    if isinstance(value, (bytes, bytearray, memoryview)):
        return base64.b64encode(bytes(value)).decode("ascii")
    if hasattr(value, "asDict"):                   # a Spark Row
        return json_value(value.asDict(recursive=True))
    if isinstance(value, dict):
        return {redact_uri(str(k)): json_value(v) for k, v in value.items()}
    if isinstance(value, (set, frozenset)):
        return [json_value(v) for v in sorted(value, key=repr)]
    if isinstance(value, (list, tuple)):
        return [json_value(v) for v in value]
    if hasattr(value, "item"):                     # a numpy scalar
        return json_value(value.item())
    raise TypeError("cannot write %s as JSON" % type(value).__name__)


def result(columns, rows, table=None, warnings=None, gaps=None, limit=None, total_rows=None,
           total_unknown=False, engine=None, secret_pairs=None):
    """The fixed result form.

    ``limit`` cuts ``rows``. ``total_rows`` is for a caller that has already cut them and knows
    how many there were; ``total_unknown`` for one that stopped reading early and does not know
    (``total_rows`` is then null and ``truncated`` true). ``engine`` overrides the back end
    ``run()`` was given, for a tool that picks it at run time. ``secret_pairs`` is
    ``(key column, value column)`` for rows that hold configuration: the value of a
    secret-looking key becomes ``***``.
    """
    if limit is not None and (isinstance(limit, bool) or not isinstance(limit, int) or limit < 1):
        raise ValueError("limit must be a positive integer")
    columns = [redact(c) for c in columns]
    rows = list(rows)
    for row in rows:
        if not isinstance(row, (list, tuple)):
            raise TypeError("a row is a sequence of values in column order, not %s"
                            % type(row).__name__)
    rows = [json_value(list(row)) for row in rows]
    if secret_pairs:
        key_at, value_at = columns.index(secret_pairs[0]), columns.index(secret_pairs[1])
        for row in rows:
            if isinstance(row[key_at], str) and is_secret_key(row[key_at]) and \
                    row[value_at] is not None:
                row[value_at] = MASK
    total = len(rows) if total_rows is None else max(int(total_rows), len(rows))
    if limit is not None:
        rows = rows[:limit]
    out = {"columns": columns, "rows": rows, "row_count": len(rows),
           "total_rows": None if total_unknown else total,
           "truncated": True if total_unknown else len(rows) < total}
    if table is not None:
        table = {k: (redact(v) if isinstance(v, str) else v) for k, v in dict(table).items()}
        out["table"] = table
    if warnings:
        out["warnings"] = [redact(w) for w in warnings]
    if gaps:
        out["gaps"] = [dict(g) for g in gaps]
    if engine is not None:
        out["engine"] = engine
    return out


def _is_count(value):
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def _check_result(out):
    """What output.schema.json and the counts require of a result, checked before printing,
    so that a tool bug is a TOOL_ERROR and never a malformed output."""
    if not isinstance(out, dict) or set(out) - RESULT_KEYS:
        raise AssertionError("a result has only the contract's keys")
    if out.get("engine", "python") not in ENGINES:
        raise AssertionError("unknown engine")
    columns, rows = out.get("columns"), out.get("rows")
    if not isinstance(columns, list) or not columns or len(set(columns)) != len(columns) or \
            not all(isinstance(c, str) and c for c in columns):
        raise AssertionError("columns must be distinct non-empty strings")
    if not isinstance(rows, list) or not all(
            isinstance(row, list) and len(row) == len(columns) for row in rows):
        raise AssertionError("a row needs one value per column")
    if not _is_count(out.get("row_count")) or out["row_count"] != len(rows):
        raise AssertionError("row_count must count the rows")
    if not isinstance(out.get("truncated"), bool):
        raise AssertionError("truncated is true or false")
    total = out.get("total_rows", "missing")
    if total is None:
        if out["truncated"] is not True:
            raise AssertionError("an unknown total means a truncated result")
    elif not _is_count(total) or total < out["row_count"] or \
            out["truncated"] != (out["row_count"] < total):
        raise AssertionError("total_rows and truncated must agree with row_count")
    table = out.get("table")
    if table is not None:
        if not isinstance(table, dict):
            raise AssertionError("table is an object")
        for key, value in table.items():
            allowed = TABLE_KEYS.get(key, ())
            if key not in TABLE_KEYS or (allowed is None and value is not None
                                         and not isinstance(value, str)) or \
                    (allowed is not None and value not in allowed):
                raise AssertionError("table.%s is not allowed as %r" % (key, value))
    for warning in out.get("warnings", []):
        if not isinstance(warning, str) or not warning.strip():
            raise AssertionError("a warning is non-empty text")
    for item in out.get("gaps", []):
        if not isinstance(item, dict) or set(item) != {"capability", "tracked_in", "detail"} \
                or not all(isinstance(v, str) for v in item.values()) \
                or not item["capability"].strip() or not TRACKED_IN.fullmatch(item["tracked_in"]):
            raise AssertionError("a gap is built with gap()")


def _describe(exc):
    """An exception as the output shows it: its type, and its text only in debug mode."""
    try:
        text = str(exc)
    except BaseException:  # noqa: BLE001 - an exception whose text fails still has a type
        text = ""
    name = type(exc).__name__
    if os.environ.get(DEBUG_ENV) == "1" and text:
        return redact("%s: %s" % (name, text))
    return name


def _error_payload(command, engine, code, message, remedy, call=None):
    error = {"code": code, "message": redact(message), "remedy": redact(remedy)}
    if call is not None:
        # The user runs this, so only URI credentials go: masking a pair would change the query.
        error["call"] = redact_uri(call)
    return {"command": command, "engine": engine, "error": error}


@contextlib.contextmanager
def _stdout_to_stderr():
    """Send everything printed while the tool works to stderr, from Python and, when stdout is
    the process's own, from native code too. Yields the stream the one JSON object goes to."""
    out = sys.stdout
    saved_fd = opened = None
    try:
        if out is sys.__stdout__ and out is not None and sys.__stderr__ is not None:
            out.flush()
            saved_fd = os.dup(1)
            os.dup2(sys.__stderr__.fileno(), 1)
            out = opened = os.fdopen(os.dup(saved_fd), "w", encoding="utf-8")
    except (OSError, ValueError, AttributeError):
        if saved_fd is not None:
            os.dup2(saved_fd, 1)
            os.close(saved_fd)
        saved_fd, out = None, sys.stdout
    try:
        with contextlib.redirect_stdout(sys.stderr):
            yield out
    finally:
        if opened is not None:
            with contextlib.suppress(OSError):
                opened.close()
        if saved_fd is not None:
            sys.stdout.flush()
            os.dup2(saved_fd, 1)
            os.close(saved_fd)


def run(command, parser, execute, argv=None, engine="python"):
    """Parse the arguments, call ``execute(args)`` and print its result or the error.

    Returns the exit code; a tool ends with ``sys.exit(run(...))``.
    """
    if not COMMAND.fullmatch(command) or engine not in ENGINES:
        raise ValueError("a command is lower_snake_case and the engine python or spark")
    with _stdout_to_stderr() as out:
        code = EXIT_ERROR
        try:
            try:
                args = parser.parse_args(argv)
            except _Usage as usage:
                payload = result(["usage"], [[usage.text]])
            else:
                payload = execute(args)
            _check_result(payload)
            payload = dict(payload)
            text = json.dumps(dict({"command": command, "engine": payload.pop("engine", engine)},
                                   **payload), allow_nan=False, ensure_ascii=True)
            code = EXIT_OK
        except ToolError as exc:
            text = json.dumps(_error_payload(command, exc.engine or engine, exc.code, exc.message,
                                             exc.remedy, exc.call), ensure_ascii=True)
        except BaseException as exc:  # noqa: BLE001 - also a native panic or an interrupt
            # The caller must always get the error form, whatever went wrong.
            stopped = isinstance(exc, (SystemExit, KeyboardInterrupt))
            text = json.dumps(_error_payload(
                command, engine, "TOOL_ERROR",
                "%s %s (%s)." % (command, "was stopped" if stopped else "failed", _describe(exc)),
                "Report this with the command, its arguments and the table version. "
                "Set %s=1 to see the error text." % DEBUG_ENV), ensure_ascii=True)
        out.write(text + "\n")
        out.flush()
    return code


_SECRET_WORDS = re.compile(
    r"secret|password|passwd|passphrase|token|credential|access[_.\-]?key"
    r"|session[_.\-]?key|account[_.\-]?key|api[_.\-]?key|private[_.\-]?key"
    r"|signature|authorization|encryption[_.\-]?key|sse[_.\-]?key|customer[_.\-]?key"
    r"|(?<![a-z])sas\.", re.IGNORECASE)
# Short names (a SAS signature, a password) count only as a whole word at the end of the key.
_SHORT_SECRETS = re.compile(r"(?:^|[_.\-])(?:sig|sas|pwd|pass)$", re.IGNORECASE)
_KEY = re.compile(r"[\w.\-]+")
# What stands between a key and its value: key=value, "key": "value", 'key' => 'value',
# conf['key'] = 'value'.
_SEPARATOR = re.compile(r"\\*[\"'`]?\]?\s*(?:=>|->|:=|==?|:)")
# The same when the key is itself a value: "name": "key", "value": "value", also in YAML, in XML
# as elements or attributes, and in option(key="key", value="value").
_NAMED_VALUE = re.compile(r"\\*[\"'`]?\s*(?:(?:,|</name>)\s*)?"
                          r"(?:<value>|\\*[\"'`]?\bvalue\\*[\"'`]?\s*[=:])", re.IGNORECASE)
# <password>value</password>, also cut before its end tag; not the placeholder <password>
_ELEMENT = re.compile(r">(?=[^<]*</|[^<\s][^<]*\Z)")
_END_TAG = re.compile(r"</([\w.\-]+)>")
_BLANKS = re.compile(r"\s+(?!-)")
# option("key", "value") masks to the end of the call, since the value may be an expression.
_CALL_START = re.compile(r"(?<!select)(?<!drop)(?<!groupBy)(?<!orderBy)(?<!partitionBy)"
                         r"(\()\s*(?:key\s*=\s*)?\\*[\"'`]$")
_ARGUMENT = re.compile(r"\\*[\"'`]\s*(?:,(?!\s*\\*[\"'][^\"']*[\"']\s*:)|(?=\+))")
_VALUE_START = re.compile(r"\s*(?:(?:[|>][+\-]?|\\)\r?\n\s*)?")
_DECLARED_TYPE = re.compile(r"\]*(?:[ \t]*\|[ \t]*\w+)?[ \t]*=(?!=)[ \t]*")  # password: str = "x"
_QUOTE = re.compile(r"(\\*)([\"'`])")
_BRACKET = re.compile(r"\$?[\[({]")
_MASKED = re.compile(r"\*\*\*(?=\\*[\"'`]?(?:[\s,;&)\]}>]|\Z)|/>|</)")
_AUTHORIZATION = re.compile(r"(?:bearer|basic)\s+", re.IGNORECASE)
_BACKSLASHES = re.compile(r"\\+")
_NEXT_ITEM = re.compile(r"\s|\Z|\\*[\"'`]?[\w.\-]+\\*[\"'`]?\s*(?:[=:]|->)")
_AFTER_CLOSE = re.compile(r"[\s,;:&)\]}>\\]|\Z")
_NO_VALUE = re.compile(r"[)\]}]*(?:,\s*\\*[\"'\[{]|\Z)")                       # ["password=", "x"]
_UNQUOTED = re.compile(r"[^\s,;&}\])>]*")
_PARAMETER = re.compile(r"[^&#;\s'\"]*")
# What follows the quote that encloses a URI, a pair or an option when that quote ends it. Each
# may hold a quote itself, and a URI a comma too, so a URI needs the next string.
_NEXT_STRING = r"[}\]]*\s*[,:]\s*[\[{]*\\*[\"']"
_ENDS_PAIR = r"(?:[\s,;&)\]}>]|\Z)"
_ENDS_OPTION = r"[)\]},]*(?:\s|\Z)"


# user:password@ in a URI, up to the last '@' before the path; a password may hold an unescaped
# '/', as an AWS secret key does, but host:port/path@x is not one. Bounded, so that a long cell
# cannot make the scan quadratic.
_URI_PASSWORD = re.compile(r"[^/@\s:]{1,256}:(?![0-9]+(?:[/?#\s]|$))(?:(?!://)\S){0,1024}?@"
                           r"(?![^/@\s]*@)")
# A token as the user of an http(s) URI. https://x.com,a@b.com, also with other columns of a CSV
# row in between, and https://x.com?to=a@b.com are a host and a mail address.
_URI_TOKEN = re.compile(r"(?![\w\-]+(?:\.[\w\-]+)+(?:,(?:[^/@\s:,]*,)*|\?[^/@\s]*=)"
                        r"[\w.+\-]+@[\w\-]+\.)[^/@\s:]{1,1024}@")
_URI_HOST = re.compile(r"(?:[\w.\-]+|\[[0-9a-fA-F:.]+\])(?::[0-9]+)?(?:[/?#][^\"'`]*)?$")
_QUOTE_OR_SCHEME = re.compile(r"(?P<quote>(?<!\\)\\*[\"'`])|(?<![a-z0-9+.\-])[a-z]"
                              r"[a-z0-9+.\-]{0,31}:\\?/\\?/", re.IGNORECASE)
_QUOTE_OR_KEY = re.compile(r"(?P<quote>(?<!\\)\\*[\"'`])|" + _KEY.pattern)
# A query or fragment parameter, such as sig= or X-Amz-Signature= when its name looks secret.
_URI_PARAMETER = re.compile(r"([?&#;])([\w.\-]+)=" + _PARAMETER.pattern)
_PRIVATE_KEY = re.compile(
    r"-----BEGIN [A-Z ]*PRIVATE KEY-----.*?(-----END [A-Z ]*PRIVATE KEY-----|$)", re.DOTALL)
_AUTHORIZATIONS = [
    # an authorization value: a bearer token with a digit or punctuation, never a plain word,
    # and basic credentials, which are base64 of user:password
    (re.compile(r"(?i)\b(bearer)\s+(?=[A-Za-z]*[0-9._~+/=\-])[A-Za-z0-9._~+/=\-]{8,}"),
     r"\1 ***"),
    (re.compile(r"(?i)\b(basic)\s+([A-Za-z0-9+/]{4,}={0,2})(?![A-Za-z0-9+/=])"),
     lambda m: m.group(1) + " ***" if _is_basic_credential(m.group(2)) else m.group(0)),
]
_ACCESS_KEY_ID = re.compile(r"\b(?:AKIA|ASIA)[A-Z0-9]{16,}\b")


def _enclosing(text, quote, opener):
    """The quote that encloses the text after ``quote``, where ``opener`` enclosed it before."""
    if quote.start() == 0 or text[quote.start() - 1] in " \t\r\n:,=([{>":
        return quote.group()
    return None if quote.group() == opener else opener


def _mask_uri_users(text):
    """The text with the user and password of every URI masked. A URI ends with the quoted
    string it is in, so that the next string of a JSON object is not taken for its password;
    when it is no whole URI up to there, the quote is part of its password."""
    out, copied, opener = [], 0, None
    for token in _QUOTE_OR_SCHEME.finditer(text):
        if token.group("quote"):
            opener = _enclosing(text, token, opener)
            continue
        start, ends, user = token.end(), [len(text)], None
        if start < copied:
            continue
        closed = opener and re.compile(r"(?<!\\)" + re.escape(opener) + _NEXT_STRING).search(
            text, start, start + 1400)
        if closed:
            whole = _URI_HOST.match(text, start, closed.start())
            ends = [closed.start()] + ([] if whole else ends)
        for end in ends:
            found = _URI_PASSWORD.match(text, start, end)
            if found is None and token.group().lower().startswith("http"):
                found = _URI_TOKEN.match(text, start, end)
            user = found or user
            if user and end != ends[-1] and _URI_HOST.match(text, user.end(), end):
                break
        if user:
            out += [text[copied:start], MASK + "@"]
            copied = user.end()
    return "".join(out) + text[copied:]


def _close_quote(text, quote):
    """Where the quoted text that ``quote`` opens ends, or None when it is not closed. A quote
    escaped by more backslashes than the opening one is inside the text."""
    escapes = len(quote.group(1))
    for found in re.compile(r"(?<!\\)(\\*)" + quote.group(2)).finditer(text, quote.end()):
        count = len(found.group(1))
        if count % 2 == 0 if escapes == 0 else count <= escapes:
            return found.end()
    return None


def _close_bracket(text, at):
    """Where the bracket that opens at ``at`` ends; the end of the text when it is not closed."""
    depth = 0
    while at < len(text):
        quote = _QUOTE.match(text, at)
        if quote:
            at = _close_quote(text, quote) or len(text)
            continue
        depth += (text[at] in "[({") - (text[at] in "])}")
        at += 1
        if depth == 0:
            return at
    return at


def _value_end(text, start, option=False, line=False, opener=None):
    """Where the value that starts at ``start`` ends. A quoted or bracketed value ends where it
    closes. Any other ends at a blank, at ``opener``, the quote around the pair, or at a comma,
    semicolon, ampersand or bracket that ends the item; one inside the value does not end it.
    In doubt more is masked. A mask already there is the whole value, so that redacting again
    changes nothing.
    ``option``: a command line argument, which only a blank ends. ``line``: an Authorization
    header, which goes on to the end of the line."""
    if _MASKED.match(text, start):
        return start + len(MASK)
    at, closed = start, False
    bracket = _BRACKET.match(text, start)
    if bracket:
        at, closed = _close_bracket(text, bracket.end() - 1), not option
    if _AUTHORIZATION.match(text, start):
        at = _AUTHORIZATION.match(text, start).end()
    ends = re.compile(_ENDS_OPTION if option else _ENDS_PAIR)
    while at < len(text):
        char = text[at]
        quote = _QUOTE.match(text, at)
        if quote:
            doubled = closed and text[at - 1] == quote.group(2)       # 'it''s'
            if quote.group() == opener and not doubled and ends.match(text, quote.end()) and \
                    (at > start or (not option and _NO_VALUE.match(text, quote.end()))):
                return at
            end = _close_quote(text, quote)
            if end is None and at == start:
                return len(text)
            closed = closed or (end is not None and not option and (at == start or not line))
            at = end or quote.end()
        elif char in "\r\n" or (char.isspace() and (closed or not line)):
            return at
        elif closed and (char in ",;&)]}>" or text.startswith("/>", at)):
            return at
        elif char == "<" and _END_TAG.match(text, at) and \
                text.find("<" + _END_TAG.match(text, at).group(1), 0, start) >= 0:
            return at
        elif not (option or line) and (
                (char in ",;&" and _NEXT_ITEM.match(text, at + 1)) or
                (char in ")]}>" and _AFTER_CLOSE.match(text, at + 1))):
            return at
        else:
            at = _BACKSLASHES.match(text, at).end() if char == "\\" else at + 1
    return at


def _find_value(text, key, opener):
    """The ``(start, end)`` of the value that follows ``key``, a match of a secret key inside
    the quote ``opener``, or None."""
    name, at = key.group(), key.end()
    before = text[max(0, key.start() - 80):key.start()]
    option = name.startswith("-")
    call = _CALL_START.search(before)
    if before.endswith("<") and _ELEMENT.match(text, at):
        between = _ELEMENT.match(text, at)
    else:
        between = _SEPARATOR.match(text, at) or _NAMED_VALUE.match(text, at)
    if between is None and (option or call or "." in name):
        between = _ARGUMENT.match(text, at)
        if between and call:
            start = _VALUE_START.match(text, between.end()).end()
            end = _close_bracket(text, key.start() - len(before) + call.start(1))
            return start, end - 1 if text[end - 1] == ")" else end
        if between is None and option:
            between = _BLANKS.match(text, at)
        elif between:
            option = False
    if between is None:
        return None
    if between.group().endswith(">") and between.re is not _SEPARATOR:            # an XML element
        end = text.find("<", between.end())
        return between.end(), end if end >= 0 else len(text)
    start = _VALUE_START.match(text, between.end()).end()
    line = name.lower().endswith("authorization")
    if between.group() == "=" and before.endswith("/") and "://" in before.split()[-1]:
        slash = text.find("/", start)                                             # a partition path
        segment = text[start:slash if slash >= 0 else len(text)]
        return start, start + _value_end(segment, 0, option, line, opener)
    if _QUOTE.match(between.group()):
        opener = None                                                 # it enclosed the key only
    end = _value_end(text, start, option, line, opener)
    while between.group().endswith(":") and _DECLARED_TYPE.match(text, end):
        end = _value_end(text, _DECLARED_TYPE.match(text, end).end())
    if text.startswith("=", at) and before[-1:] in ("", "?", "&", "#", ";") and \
            not _MASKED.match(text, start):
        rest = _PARAMETER.match(text, at + 1).end()
        rest = _UNQUOTED.match(text, rest).end()
        closed = opener and text.endswith(opener, start, rest)
        end = max(end, rest - len(opener) if closed else rest)
    if name.lower() == "pass" and text[start:end].isdigit():
        return None                                                               # pass=3 fail=0
    return start, end


def _mask_secret_values(text):
    """The text with the value of every secret key masked. It is searched for keys, not for
    pairs, so that nothing in front of a secret key can hide it."""
    out, copied, at, opener = [], 0, 0, None
    while True:
        token = _QUOTE_OR_KEY.search(text, at)
        if token is None:
            return "".join(out) + text[copied:]
        at = token.end()
        if token.group("quote"):
            opener = _enclosing(text, token, opener)
        elif is_secret_key(token.group()):
            value = _find_value(text, token, opener)
            if value and value[1] > value[0]:
                out += [text[copied:value[0]], MASK]
                copied = at = value[1]


def _is_basic_credential(token):
    try:
        return b":" in base64.b64decode(token + "=" * (-len(token) % 4), validate=True)
    except ValueError:
        return False


def _valid_text(text):
    # A lone surrogate, as non-UTF-8 arguments become, is not valid JSON text for strict readers.
    return str(text).encode("utf-8", "replace").decode("utf-8")


def redact(text):
    """Free text with credentials removed: for messages, remedies and warnings."""
    if text is None:
        return None
    text = _PRIVATE_KEY.sub(MASK, _mask_uri_users(_valid_text(text)))
    for pattern, replacement in _AUTHORIZATIONS:
        text = pattern.sub(replacement, text)
    return _ACCESS_KEY_ID.sub(MASK, _mask_secret_values(text))


def redact_uri(text):
    """A data value, or a statement to run, with URI credentials removed and nothing else
    changed."""
    if text is None:
        return None
    return _URI_PARAMETER.sub(
        lambda m: "%s%s=%s" % (m.group(1), m.group(2), MASK) if is_secret_key(m.group(2))
        else m.group(), _mask_uri_users(_valid_text(text)))


def is_secret_key(key):
    """Whether a configuration key names a secret, such as fs.s3a.secret.key."""
    if not (isinstance(key, str) and _KEY.fullmatch(key)):
        return False
    return _SHORT_SECRETS.search(key) is not None or _SECRET_WORDS.search(key) is not None


def pyarrow_uri(path):
    """The path with Hadoop's names for S3, which PyArrow does not know, replaced by s3."""
    return re.sub(r"(?i)^s3[an]://", "s3://", path)


def hudi_module():
    """The ``hudi`` package (hudi-rs), or ``CAPABILITY_NOT_AVAILABLE``."""
    try:
        import hudi
    except ImportError:
        raise ToolError("CAPABILITY_NOT_AVAILABLE", "The hudi-rs Python package is not installed.",
                        "Run the tool with 'uv run', which installs it, or: pip install '%s'"
                        % HUDI_RS_REQUIREMENT) from None
    return hudi


def hudi_rs_version():
    try:
        return hudi_module().__version__
    except (ToolError, AttributeError):
        return None


def _is_hudi_error(exc):
    return type(exc).__name__.startswith("Hudi") or isinstance(exc, OSError)


_UNSUPPORTED = [re.compile(r"only support table versions?[^.]*\.\s*found:\s*(\d+)", re.I),
                re.compile(r"unsupported table version\D{0,20}(\d+)", re.I)]


def hudi_error(exc, what):
    """The fixed error for a failure that hudi-rs raised while doing ``what``. Only the facts
    the tools need are taken from its text; the text itself is not echoed."""
    text = str(exc)
    lower = text.lower()
    for pattern in _UNSUPPORTED:
        found = pattern.search(text)
        if found:
            return ToolError("UNSUPPORTED_TABLE_VERSION",
                             "hudi-rs%s does not read table version %s."
                             % (" " + hudi_rs_version() if hudi_rs_version() else "",
                                found.group(1)),
                             "Use a hudi-rs release that reads it, or the Spark SQL procedure.")
    if type(exc).__name__ == "HudiTableNotFoundError" or (
            "hoodie.properties" in lower and any(s in lower for s in (
                "not found", "no such file", "does not exist", "notfound"))):
        return ToolError("TABLE_NOT_FOUND", "No Hudi table at this location (%s)." % what,
                         "Check the base path: it is the directory that holds .hoodie.")
    return ToolError("TABLE_NOT_READABLE", "hudi-rs could not read the table (%s; %s)."
                     % (what, _describe(exc)),
                     "Check read access and the storage settings for this path. Set %s=1 to "
                     "see the storage error." % DEBUG_ENV)


def hudi_call(what, fn, *args, **kwargs):
    """Call hudi-rs; a failure it raises becomes the fixed error, any other propagates."""
    try:
        return fn(*args, **kwargs)
    except Exception as exc:  # noqa: BLE001
        if _is_hudi_error(exc):
            raise hudi_error(exc, what) from None
        raise


def latest_commit(timeline):
    """The requested time of the latest completed commit, or None when there is none yet, for
    which hudi-rs raises instead."""
    try:
        return timeline.get_latest_commit_timestamp()
    except Exception as exc:  # noqa: BLE001
        if not _is_hudi_error(exc):
            raise
        if "no completed commit" in str(exc).lower():
            return None
        raise hudi_error(exc, "finding the latest commit") from None


# The options each open table was given, which hudi_options() echoes back with the stored ones.
_PASSED_OPTIONS = {}


def open_hudi_table(path, hudi_options=None):
    """A ``HudiTable`` for ``path``; storage errors become the fixed error codes."""
    hudi = hudi_module()
    options = dict(hudi_options or {})
    # hudi-rs merges hudi-defaults.conf from $HUDI_CONF_DIR, or from /etc/hudi/conf when that is
    # unset, into the options it reports, which would then pass for stored table properties. The
    # null device is no directory, so no such file is found under it.
    conf_dir = os.environ.get("HUDI_CONF_DIR")
    os.environ["HUDI_CONF_DIR"] = os.devnull
    try:
        table = hudi_call("opening the table", hudi.HudiTable, table_path(path), options)
    finally:
        if conf_dir is None:
            del os.environ["HUDI_CONF_DIR"]
        else:
            os.environ["HUDI_CONF_DIR"] = conf_dir
    _PASSED_OPTIONS[id(table)] = (table, set(options))
    return table


SKIP_VALIDATION = "hoodie.internal.skip.config.validation"


def open_hudi_properties(path):
    """``(table, unsupported)`` for a tool that needs only the table's properties. A table whose
    version hudi-rs does not read is opened again without validation, so that its properties
    can still be shown; ``unsupported`` is then the ``UNSUPPORTED_TABLE_VERSION`` error, which
    the tool reports as a warning. Read nothing but ``table_options()`` from such a table. When
    even that fails, the ``UNSUPPORTED_TABLE_VERSION`` error is raised."""
    try:
        return open_hudi_table(path), None
    except ToolError as exc:
        if exc.code != "UNSUPPORTED_TABLE_VERSION":
            raise
        unsupported = exc
    try:
        return open_hudi_table(path, {SKIP_VALIDATION: "true"}), unsupported
    except ToolError:
        raise unsupported from None


def read_table_version(path):
    """``(version, gap)``: the table version read before the table is opened, or ``None`` with
    the gap when the installed hudi-rs has no way to read it without opening the table."""
    hudi = hudi_module()
    reader = getattr(hudi, "read_table_version", None)
    if reader is None:
        return None, gap("Read the table version without opening the table", "apache/hudi#21224",
                         "hudi-rs %s has no read_table_version()." % (hudi_rs_version() or ""))
    return int(hudi_call("reading the table version", reader, table_path(path))), None


def readable_table_versions():
    """The table versions the installed hudi-rs reads, or ``None`` when it does not say."""
    versions = getattr(hudi_module(), "READABLE_TABLE_VERSIONS", None)
    return sorted(int(v) for v in versions) if versions is not None else None


def table_options(table):
    """The table's stored properties: ``hudi_options()`` without what hudi-rs adds, which are
    the base path (it can carry credentials) and the options the table was opened with.
    ``open_hudi_table`` keeps the host's ``hudi-defaults.conf`` out of them."""
    options = dict(hudi_call("reading the table properties", table.hudi_options))
    options.pop("hoodie.base.path", None)
    _, passed = _PASSED_OPTIONS.get(id(table), (None, set()))
    for key in passed:
        options.pop(key, None)
    return options


def table_identity(table):
    """The ``table`` member of a result: name, type and version from the table's own config.
    A table type spelled otherwise than the contract's names is normalized, or left null."""
    options = table_options(table)
    kind = (options.get("hoodie.table.type") or "").upper() or None
    return {"format": "hudi", "name": options.get("hoodie.table.name"),
            "type": kind if kind in TABLE_TYPES else None,
            "version": options.get("hoodie.table.version")}
