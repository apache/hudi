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

"""Fails when a tool has no header, or a wrong one, or a copy of the shared helper differs.

Every ``.py`` file under ``skills/<skill>/scripts/`` that can be run (a shebang, a main block,
or any top-level statement beyond imports, definitions and assignments) is a tool and declares
its header in its leading comment block (the comment and blank lines before the first line of
code or docstring). A module the tools import may declare itself as a helper instead, and needs
no line when it cannot be run. The two lines:

    # Tool: <class> | Formats: <formats> | Backends: <back ends> | Benefits from Spark: <yes|no>
    # Tool helper: <what it is for>

class: metadata, data, metadata-action or data-action (RFC-119, tier 3).
formats: Hudi, Iceberg, or Hudi, Iceberg.  back ends: python, spark, or python, spark.
Metadata tools and metadata actions run on Python only and do not benefit from Spark. A data
tool has a Python back end and benefits from Spark. A data action has a Spark back end and
benefits from Spark. A file under ``scripts/`` that can run but is not ``.py`` is refused, and
so is a script that imports the shared helper without a copy of it in its own folder. A
directory with no scripts to check fails too, so that a wrong path cannot pass.

Usage: check_tool_headers.py [skills directory]; prints the problems and exits 1 if any.
"""

import ast
import hashlib
import os
import re
import sys
from pathlib import Path

HEADER = re.compile(
    r"# Tool: (?P<cls>metadata|data|metadata-action|data-action)"
    r" \| Formats: (?P<formats>Hudi|Iceberg|Hudi, Iceberg)"
    r" \| Backends: (?P<backends>python|spark|python, spark)"
    r" \| Benefits from Spark: (?P<spark>yes|no)")
HELPER_MARK = re.compile(r"# Tool helper: \S.*")
HELPER = "lakehouse_tool.py"
# A script that can be run: a main block in either order, a top-level sys.exit, or a shebang.
ENTRY_POINT = re.compile(r"__name__\s*==\s*['\"]__main__['\"]|['\"]__main__['\"]\s*==\s*__name__"
                         r"|^\s*sys\.exit\(|\A\ufeff?#!", re.MULTILINE)
MODULE = HELPER[:-3]


def _is_main_test(node):
    """``__name__ == "__main__"`` in either order, or ``__name__ in (...)``."""
    names = [n for n in ast.walk(node) if isinstance(n, ast.Name) and n.id == "__name__"]
    consts = [n for n in ast.walk(node) if isinstance(n, ast.Constant) and n.value == "__main__"]
    return bool(names and consts)


QUIET = (ast.Import, ast.ImportFrom, ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef,
         ast.Assign, ast.AnnAssign, ast.AugAssign, ast.Pass)


def _quiet(node):
    """Whether a top-level statement only imports, defines or assigns: guarded imports and
    definitions included, a docstring too."""
    if isinstance(node, QUIET):
        return True
    if isinstance(node, ast.Expr):
        return isinstance(node.value, ast.Constant)
    if isinstance(node, ast.If):
        return not _is_main_test(node.test) and all(map(_quiet, node.body + node.orelse))
    if isinstance(node, ast.Try):
        blocks = node.body + node.orelse + node.finalbody
        blocks += [s for handler in node.handlers for s in handler.body]
        return all(map(_quiet, blocks))
    return False


def runnable(text):
    """Whether a script does something when run: a shebang, a main block, or any top-level
    statement beyond imports, definitions, assignments and its docstring. A file that does not
    parse is judged by its text."""
    if text.lstrip("\ufeff").startswith("#!"):
        return True
    try:
        tree = ast.parse(text.lstrip("\ufeff"))
    except (SyntaxError, ValueError):
        return ENTRY_POINT.search(text) is not None
    return not all(map(_quiet, tree.body))


def imports_helper(text):
    """Whether a script imports the shared helper, in any form, or names it as a string (as
    importlib.import_module does). A file that does not parse is judged by its text."""
    try:
        tree = ast.parse(text.lstrip("\ufeff"))
    except (SyntaxError, ValueError):
        return re.search(r"\b" + MODULE + r"\b", text) is not None
    for node in ast.walk(tree):
        if isinstance(node, ast.Import) and any(
                MODULE in a.name.split(".") for a in node.names):
            return True
        if isinstance(node, ast.ImportFrom) and (
                MODULE in (node.module or "").split(".")
                or any(a.name == MODULE for a in node.names)):
            return True
        if isinstance(node, ast.Constant) and node.value == MODULE:
            return True
    return False


def leading_comments(text):
    lines = []
    for line in text.lstrip("\ufeff").splitlines():
        stripped = line.strip()
        if stripped and not stripped.startswith("#"):
            break
        lines.append(line.rstrip())
    return lines


def parse_header(text):
    """The header fields of a tool, {"helper": True} for a helper, None when the file declares
    neither, or {"malformed": why}."""
    lines = leading_comments(text)
    tools = [line for line in lines if line.startswith("# Tool:")]
    helpers = [line for line in lines if line.startswith("# Tool helper:")]
    if len(tools) + len(helpers) == 0:
        return None
    if len(tools) + len(helpers) > 1:
        return {"malformed": "%d header lines" % (len(tools) + len(helpers))}
    if helpers:
        return {"helper": True} if HELPER_MARK.fullmatch(helpers[0]) else \
            {"malformed": helpers[0]}
    match = HEADER.fullmatch(tools[0])
    if not match:
        return {"malformed": tools[0]}
    fields = match.groupdict()
    fields["backends"] = fields["backends"].split(", ")
    return fields


def header_problems(text):
    header = parse_header(text)
    if header is None:
        if not runnable(text):
            return []                       # a module the tools import
        return ["no '# Tool:' header and no '# Tool helper:' line before the first code line"]
    if "malformed" in header:
        return ["malformed header: %r" % header["malformed"]]
    if header.get("helper"):
        return []
    cls, backends, spark = header["cls"], header["backends"], header["spark"]
    problems = []
    if cls in ("metadata", "metadata-action"):
        if backends != ["python"]:
            problems.append("a %s tool runs on python only" % cls)
        if spark != "no":
            problems.append("a %s tool does not benefit from Spark" % cls)
    if cls == "data":
        if "python" not in backends:
            problems.append("a data tool has a python back end")
        if spark != "yes":
            problems.append("a data tool benefits from Spark")
    if cls == "data-action":
        if "spark" not in backends:
            problems.append("a data action has a spark back end")
        if spark != "yes":
            problems.append("a data action benefits from Spark")
    return problems


def scripts(skills_dir):
    """(path, text or None) of every file under a skill's scripts folder."""
    for path in sorted(Path(skills_dir).glob("*/scripts/**/*")):
        if path.is_file() and "__pycache__" not in path.parts:
            yield path


def tools(skills_dir):
    for path in scripts(skills_dir):
        if path.suffix == ".py":
            text = path.read_bytes().decode("utf-8", "replace")
            header = parse_header(text)
            if header is None and not runnable(text):
                continue
            if not (header and header.get("helper")):
                yield path, text


def problems(skills_dir):
    found = []
    for path in scripts(skills_dir):
        if path.suffix == ".py":
            text = path.read_bytes().decode("utf-8", "replace")
            found += ["%s: %s" % (path, p) for p in header_problems(text)]
            beside = (path.parent / HELPER).is_file()
            if path.name != HELPER and not beside and imports_helper(text):
                found.append("%s: imports %s but no copy of it sits beside it" % (path, HELPER))
        elif os.access(path, os.X_OK) or path.read_bytes()[:2] == b"#!":
            found.append("%s: a runnable file under scripts/ is a .py tool with a header" % path)
    copies = sorted(Path(skills_dir).glob("*/scripts/**/" + HELPER))
    digests = {hashlib.sha256(p.read_bytes()).hexdigest() for p in copies}
    if len(digests) > 1:
        found.append("the copies of %s differ: %s" % (HELPER, ", ".join(map(str, copies))))
    return found


def main(argv):
    skills_dir = Path(argv[1]) if len(argv) > 1 else Path(__file__).resolve().parents[3] / "skills"
    if not any(path.suffix == ".py" for path in scripts(skills_dir)):
        # A wrong or moved directory must not pass as "nothing to check".
        print("%s holds no skills/<skill>/scripts/*.py to check" % skills_dir)
        return 1
    found = problems(skills_dir)
    for problem in found:
        print(problem)
    count = sum(1 for _ in tools(skills_dir))
    print("%d tools checked, %d problems" % (count, len(found)))
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
