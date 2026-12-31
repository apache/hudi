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
# /// script
# requires-python = ">=3.10"
# dependencies = []
# ///
"""Parse writer properties that the user pastes or points to, into one row per setting.

Reads a properties or spark-defaults file, spark-submit or Hudi Streamer arguments
(--conf k=v, --hoodie-conf k=v), SQL SET statements, a Flink SQL WITH clause or a flat JSON
object. Secret values are replaced by ***. Every entry is kept with its line; when a key is set
more than once, the last one is effective and a warning names the others; in Flink SQL that holds
for each WITH clause on its own, and commented-out options are left out. Lines that hold no
setting, such as writer code or XML, are counted in a warning and not shown.
"""

import json
import re
import sys

import lakehouse_tool as lt

COLUMNS = ["key", "value", "scope", "source_format", "line", "effective", "redacted"]
MAX_BYTES = 1 << 20
FORMATS = ("auto", "properties", "spark-submit", "sql-set", "flink-with", "json")
_GAP = r"\s*(?:(?:--[^\n]*\n|/\*[^*]*\*/)\s*)?"      # a comment can stand beside the =
FLINK_PAIR = re.compile(r"'((?:[^']|'')+)'" + _GAP + "=" + _GAP + r"'((?:[^']|'')*)'")
# What can open the options of a table: WITH, OPTIONS of a hint, or SET of ALTER TABLE. The text
# around the SQL can be prose or code with the same words, so a clause counts only when the first
# quoted text in it is an option.
_CLAUSE = r"(?P<clause>\b(?i:WITH|OPTIONS|SET)\s*\()"
_BLOCK = r"/\*(?!\+)"                               # /*+ starts a hint
_FLAG = r"(?!\w[\w\-]*[ =]\")"                      # --ddl "..." is an argument, not a comment
_PLAIN_PAIR = r"'(?P<key>[\w.\-]{1,200})'\s*=\s*'"
# Outside a clause: a commented-out line, a comment after something else on its line, a setting
# such as SET 'key' = 'value'.
FLINK_OUTSIDE = re.compile(
    r"(?m)^[ \t]*(?:--" + _FLAG + r"|//|#)[^\n]*|(?P<dashes>(?<![^\s;,)])--" + _FLAG +
    r")|(?P<block>(?<![^\s;,()])" + _BLOCK + ")|" + _PLAIN_PAIR + r"(?P<value>(?:[^']|'')*)'|" +
    _CLAUSE + r"|\n")
# In a clause: an option, other quoted text, a comment of SQL or of the code around it, the end.
FLINK_INSIDE = re.compile(FLINK_PAIR.pattern + r"|(?P<quote>')(?:(?:[^'\n]|'')*')?|--[^\n]*|" +
                          r"//[^\n]*|#[^\n]*|(?P<block>" + _BLOCK + r")|(?P<end>[);])|" + _CLAUSE)
# A setting that is not a Flink table option: SET a.b=c, or a.b=c on its own line.
UNQUOTED_SETTING = re.compile(r"(?im)(?:^|;)[ \t]*(?:SET[ \t]+`?[\w.\-]+`?|[\w\-]+(?:\.[\w\-]+)+)"
                              r"[ \t]*=")
SQL_SET = re.compile(r"^\s*SET\s+([^=\s]+)\s*=\s*(.*?)\s*$", re.IGNORECASE | re.DOTALL)
# Keys that hold a credential without naming it a secret, beside the helper's secret keys.
CREDENTIAL_KEY = re.compile(r"(?i)user[_.\-]?info|basic[_.\-]?auth|jaas[_.\-]?config")
# A configuration name. Anything else in its place is code or markup, which may hold a secret.
PLAIN_KEY = re.compile(r"\w[\w.\-]*")
XML = re.compile(r"(?m)^[ \t]*<(?:\?xml|configuration|property|name|value)\b")
PRIVATE_KEY = re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----.*?(?:-----END [A-Z ]*PRIVATE KEY-----"
                         r"|\Z)", re.DOTALL)
# A quoted name. In code, any expression after it can hold its value.
QUOTED_NAME = re.compile(r"[\"']([\w.\-]+)[\"']")
CONF_FLAGS = ("--conf", "-c", "--hoodie-conf", "--props-override")


def scope(key):
    """hudi, spark, hadoop, flink (a Flink SQL table option) or other."""
    if key.startswith("hoodie."):
        return "hudi"
    if key.startswith("spark.hadoop.") or key.startswith(("fs.", "hadoop.", "parquet.")):
        return "hadoop"
    if key.startswith("spark."):
        return "spark"
    return "other"


def is_secret(key):
    """A key that names a secret, also when shell quoting such as $'...' is left in it."""
    return any(lt.is_secret_key(part) for part in re.findall(r"[\w.\-]+", key) + [key]) or \
        CREDENTIAL_KEY.search(key) is not None


def detect(text):
    stripped = text.lstrip()
    if stripped.startswith("{"):
        return "json"
    if re.search(r"(^|\s)(--conf|--hoodie-conf|--props-override)(\s|=)", text) or \
            re.search(r"(?m)^[ \t]*(spark-submit|spark-sql|pyspark)\b", text):
        return "spark-submit"
    if re.search(_PLAIN_PAIR, text) and (
            re.search(r"\bWITH\s*\(", text, re.IGNORECASE) or
            (re.search(_CLAUSE, text) and not UNQUOTED_SETTING.search(text))):
        return "flink-with"
    if any(SQL_SET.match(s) for line in text.splitlines() for s in statements(line)):
        return "sql-set"
    return "properties"


def _line_of(text, offset):
    return text.count("\n", 0, offset) + 1


def parse_properties(text):
    """Java properties (also spark-defaults, which separates with whitespace):
    (entries [(key, value, line)], unparsed line numbers). A word alone on its line, base64
    padding included, is not read as a key without a value: it can be a secret that was split
    from its key. Only a dotted key may have an empty value."""
    entries, bad, logical, start = [], [], None, 0
    xml = XML.search(text)
    if xml:
        first = _line_of(text, xml.start())
        entries, bad = parse_properties(text[:xml.start()])
        return entries, bad + list(range(first, first + len(text[xml.start():].splitlines())))
    for number, raw in enumerate(text.splitlines(), 1):
        line = raw.lstrip(" \t\f")
        if logical is None:
            if not line or line[0] in "#!":
                continue
            logical, start = line, number
        else:
            logical += line
        if (len(logical) - len(logical.rstrip("\\"))) % 2 == 1:
            logical = logical[:-1]
            continue
        _add_property(logical, start, entries, bad)
        logical = None
    if logical is not None:
        _add_property(logical, start, entries, bad)
    return entries, bad


def _add_property(logical, line, entries, bad):
    key, value = _split(logical)
    # "value" is the second line of a name and value pair, whose first line names it.
    if key and _strip_key(key).lower() != "value" and (value.strip("=") or
                (not value and "." in key and logical.rstrip()[-1:] in ("=", ":"))):
        entries.append((key, value, line))
    else:
        bad.append(line)


def _split(line):
    i, escaped = 0, False
    while i < len(line):
        ch = line[i]
        if escaped:
            escaped = False
        elif ch == "\\":
            escaped = True
        elif ch in "=: \t\f":
            break
        i += 1
    key, rest = line[:i], line[i:].lstrip(" \t\f")
    if rest[:1] in ("=", ":"):
        rest = rest[1:].lstrip(" \t\f")
    return _unescape(key), _unescape(rest.rstrip())


def _unescape(value):
    out, i = [], 0
    while i < len(value):
        ch = value[i]
        if ch == "\\" and i + 1 < len(value):
            nxt = value[i + 1]
            if nxt == "u" and re.fullmatch(r"[0-9a-fA-F]{4}", value[i + 2:i + 6]):
                out.append(chr(int(value[i + 2:i + 6], 16)))
                i += 6
                continue
            out.append({"n": "\n", "t": "\t", "r": "\r", "f": "\f"}.get(nxt, nxt))
            i += 2
            continue
        out.append(ch)
        i += 1
    return "".join(out)


def _command_tokens(text):
    """(line, token) of a shell command, read in one linear pass as a POSIX shell splits words:
    single quotes keep everything, double quotes keep all but \\, \\", \\$ and \\`, a
    backslash outside quotes escapes the next character and with a newline continues the line,
    and # starts a comment only at the start of a word. A token's line is where it starts."""
    text = text.replace("\r\n", "\n")
    i, n, line = 0, len(text), 1
    word, start, quoted = None, None, False
    while i < n:
        ch = text[i]
        if ch in " \t\r\n":
            if word is not None:
                yield start, "".join(word)
                word, quoted = None, False
            if ch == "\n":
                line += 1
            i += 1
            continue
        if ch == "#" and word is None:
            end = text.find("\n", i)
            i = n if end < 0 else end
            continue
        if word is None:
            word, start = [], line
        if ch == "\\":
            if i + 1 >= n or text[i + 1] == "\n":
                line += 1 if i + 1 < n else 0   # a backslash at the end continues nothing
                if not word and not quoted:
                    word = None                 # a continuation between words
            else:
                word.append(text[i + 1])
            i += 2
            continue
        if ch in "'\"":
            quoted, close = True, i + 1
            if ch == "'":
                close = text.find("'", i + 1)
                if close < 0:
                    raise _unclosed(line)
                word.append(text[i + 1:close])
            else:
                while close < n and text[close] != '"':
                    if text[close] == "\\" and close + 1 < n and text[close + 1] in '\\"$`\n':
                        if text[close + 1] != "\n":
                            word.append(text[close + 1])
                        close += 2
                        continue
                    word.append(text[close])
                    close += 1
                if close >= n:
                    raise _unclosed(line)
            line += text.count("\n", i, close)
            i = close + 1
            continue
        word.append(ch)
        i += 1
    if word is not None:
        yield start, "".join(word)


def _unclosed(line):
    return lt.ToolError("INVALID_ARGUMENT", "The quote opened on line %d is not closed." % line,
                        "Paste the command again, complete.")


def parse_spark_submit(text):
    """--conf k=v and --hoodie-conf k=v pairs of a spark-submit or Hudi Streamer command. The
    command may span lines; a flag and its value, or a quoted value, may span lines."""
    entries, bad, pending = [], [], None
    for number, token in _command_tokens(text):
        value = None
        if pending is not None:
            value, line_no, pending = token, pending, None
        elif token in CONF_FLAGS:
            pending = number
            continue
        else:
            for flag in CONF_FLAGS:
                if token.startswith(flag + "="):
                    value, line_no = token[len(flag) + 1:], number
        if value is None:
            continue
        if "=" in value:
            key, val = value.split("=", 1)
            entries.append((key.strip(), val.strip(), line_no))
        else:
            bad.append(line_no)
    if pending is not None:
        bad.append(pending)
    return entries, bad


def statements(line):
    """The statements of one line, split on semicolons outside quotes."""
    out, current, quote = [], [], None
    for ch in line:
        if quote:
            quote = None if ch == quote else quote
        elif ch in "'\"`":
            quote = ch
        elif ch == ";":
            out.append("".join(current))
            current = []
            continue
        current.append(ch)
    out.append("".join(current))
    return [s for s in out if s.strip()]


def parse_sql_set(text):
    entries, bad = [], []
    for number, line in enumerate(text.splitlines(), 1):
        if not line.strip() or line.strip().startswith("--"):
            continue
        for statement in statements(line):
            match = SQL_SET.match(statement)
            if match:
                entries.append((match.group(1), _unquote(match.group(2)), number))
            elif statement.strip() and not statement.strip().startswith("--"):
                bad.append(number)
    return entries, bad


def parse_flink_with(text):
    """The options of every clause, as (key, value, line, clause), and the session settings, whose
    clause is 0. An option of one table does not replace the same option of another. Quotes count
    only inside a clause, so an apostrophe in the text around the SQL hides no option. An option
    that is commented out is not read; the second result has the lines of all options left out."""
    entries, spans, line, counted, clause, clauses, pos = [], [], 1, 0, 0, 0, 0
    empty = dashes = False                      # no option in the clause yet; -- on this line
    last_close = text.rfind("*/")

    def add(offset, key, value):
        nonlocal line, counted
        spans.append((offset, pos))
        line += text.count("\n", counted, offset)
        counted = offset
        entries.append((key.replace("''", "'"), value.replace("''", "'"), line, clause))

    while m := (FLINK_INSIDE if clause else FLINK_OUTSIDE).search(text, pos):
        pos = m.end()
        if m.group("block"):
            if pos <= last_close:               # without an end it is no comment
                pos = text.index("*/", pos) + 2
        elif m.group("clause"):
            clauses += 1
            clause, empty = clauses, True
        elif not clause:
            if m.group("key") and not dashes:
                add(m.start(), m.group("key"), m.group("value"))
            dashes = m.group("dashes") is not None or (dashes and m.group() != "\n")
        elif m.group("end"):
            clause, dashes = 0, False
        elif m.group("quote") or m.group(1) is not None:
            if m.group(1) and (not empty or PLAIN_KEY.fullmatch(m.group(1).strip())):
                add(m.start(), m.group(1), m.group(2))
                empty = False
            elif empty:                         # prose or code: read on after its quote
                clause, dashes, pos = 0, False, m.start() + 1
    left_out, line, counted, done = [], 1, 0, 0
    for m in re.finditer(_PLAIN_PAIR, text):
        while done < len(spans) and spans[done][1] - 1 <= m.start():
            done += 1
        if done == len(spans) or m.start() < spans[done][0]:
            line += text.count("\n", counted, m.start())
            counted = m.start()
            left_out.append(line)
    return entries, sorted(set(left_out))


def parse_json(text):
    try:
        data = json.loads(text)
    except ValueError as exc:
        raise lt.ToolError("INVALID_ARGUMENT", "The input is not valid JSON (line %d)." % exc.lineno
                           if hasattr(exc, "lineno") else "The input is not valid JSON.",
                           "Paste a flat JSON object of key to value.") from None
    if not isinstance(data, dict):
        raise lt.ToolError("INVALID_ARGUMENT", "The JSON input is not an object.",
                           "Paste a JSON object of key to value.")
    entries = []

    def walk(prefix, value):
        if isinstance(value, dict):
            names = {str(k).lower(): k for k in value}
            name = names.get("key", names.get("name"))
            if "value" in names and isinstance(value.get(name), str) and \
                    not is_secret(prefix + "." + name):
                # {"key": "a", "value": "b"} is the setting a = b
                walk(prefix if is_secret(prefix) else value[name], value[names["value"]])
                value = {k: v for k, v in value.items() if k not in (name, names["value"])}
            for k, v in value.items():
                walk(prefix + "." + str(k) if prefix else str(k), v)
        else:
            text_value = json.dumps(value) if isinstance(value, (list, bool)) or value is None \
                else str(value)
            entries.append((prefix, text_value, None))
    walk("", data)
    return entries, []


def _strip_key(key):
    key = key.strip()
    if len(key) >= 2 and key[0] == key[-1] and key[0] in "`'\"":
        key = key[1:-1].strip()
    return key


def _unquote(value):
    value = value.strip()
    if len(value) >= 2 and value[0] == value[-1] and value[0] in "'\"":
        return value[1:-1]
    return value


PARSERS = {"properties": parse_properties, "spark-submit": parse_spark_submit,
           "sql-set": parse_sql_set, "flink-with": parse_flink_with, "json": parse_json}


def _is_data(value):
    """Whether a value is a JSON object or list, or one quoted name, and so not code."""
    try:
        return isinstance(json.loads(value), (dict, list))
    except (ValueError, RecursionError):
        return QUOTED_NAME.fullmatch(value.strip()) is not None


def shown_value(key, value):
    if is_secret(key) or (not _is_data(value) and
                          any(is_secret(m.group(1)) for m in QUOTED_NAME.finditer(value))):
        return lt.MASK
    return lt.redact(value)


def read_input(args):
    if args.file:
        try:
            with open(args.file, "rb") as handle:
                data = handle.read(MAX_BYTES + 1)
        except OSError as exc:
            raise lt.ToolError(
                "INVALID_ARGUMENT", "Cannot read the file: %s." % exc.strerror,
                "Check the file path, or paste the properties with --stdin.") from None
    else:
        data = sys.stdin.buffer.read(MAX_BYTES + 1)
    if len(data) > MAX_BYTES:
        raise lt.ToolError("INVALID_ARGUMENT", "The input is larger than 1 MiB.",
                           "Pass only the writer's properties.")
    try:
        return data.decode("utf-8-sig")
    except UnicodeDecodeError:
        raise lt.ToolError("INVALID_ARGUMENT", "The input is not UTF-8 text.",
                           "Pass the properties as a text file.") from None


def execute(args):
    # A private key spans lines, each of which would pass for a property.
    text = PRIVATE_KEY.sub(lambda m: lt.MASK + "\n" * m.group().count("\n"), read_input(args))
    source = detect(text) if args.format == "auto" else args.format
    warnings = []
    try:
        entries, bad = PARSERS[source](text)
    except lt.ToolError:
        if args.format != "auto" or source != "spark-submit":
            raise
        entries, bad = [], []
        warnings.append("The text has a quote that is not closed, so it was not read as a "
                        "command.")
    if args.format == "auto" and source == "spark-submit" and not entries:
        # A properties value can mention --conf; read it as properties then.
        source = "properties"
        entries, bad = PARSERS[source](text)
    # A quoted key, as SQL writes `fs.s3a.secret.key`, is the key without its quotes. The clause
    # that holds an entry matters only in Flink SQL.
    entries = [(_strip_key(k), v, n, clause[0] if clause else 0) for k, v, n, *clause in entries]
    bad = sorted(set(bad + [n for k, _, n, _ in entries if not PLAIN_KEY.fullmatch(k) and n]))
    unnumbered = sum(1 for k, _, n, _ in entries if not PLAIN_KEY.fullmatch(k) and not n)
    entries = [e for e in entries if PLAIN_KEY.fullmatch(e[0])]
    if bad and source == "flink-with":
        warnings.append("Options on %d line(s) were left out, as commented out or not understood "
                        "(a quote may be missing): %s" % (len(bad), ", ".join(map(str, bad[:20]))))
    elif bad:
        warnings.append("%d line(s) not understood as %s and skipped: %s"
                        % (len(bad), source, ", ".join(map(str, bad[:20]))))
    if unnumbered:
        warnings.append("%d entries skipped: the key is not a configuration name." % unnumbered)
    starts = {}
    for _, _, line, clause in entries:
        if clause:
            starts.setdefault(clause, line)
    if len(starts) > 1:
        warnings.append("The input has the options of %d clauses, whose first options are on lines "
                        "%s. Each clause has its own effective rows; ALTER TABLE ... SET changes "
                        "the options of the table it names."
                        % (len(starts), ", ".join(map(str, starts.values()))))
    last = {}
    for index, (key, _, _, clause) in enumerate(entries):
        last[clause, key] = index
    seen = {}
    rows = []
    for index, (key, value, line, clause) in enumerate(entries):
        shown = shown_value(key, value)
        kind = scope(key)
        if source == "flink-with" and kind == "other":
            kind = "flink"
        rows.append([key, shown, kind, source, line, last[clause, key] == index,
                     shown != value or lt.MASK in value])
        seen.setdefault((clause, key), []).append(line)
    for (_, key), lines in seen.items():
        if len(lines) > 1:
            where = ", ".join("line %s" % n if n else "an entry" for n in lines)
            warnings.append("%s is set %d times (%s); the last one is effective."
                            % (key, len(lines), where))
    if not rows:
        warnings.append("No properties found in the input (read as %s)." % source)
    return lt.result(COLUMNS, rows, warnings=warnings, limit=args.limit)


def parser():
    p = lt.Parser(prog="writer_props_read.py", description=__doc__)
    source = p.add_mutually_exclusive_group(required=True)
    source.add_argument("--file", help="A file of writer properties.")
    source.add_argument("--stdin", action="store_true",
                        help="Read pasted properties from standard input.")
    p.add_argument("--format", choices=FORMATS, default="auto",
                   help="How to read the input; auto detects it.")
    p.add_limit()
    return p


if __name__ == "__main__":
    sys.exit(lt.run("writer_props_read", parser(), execute))
