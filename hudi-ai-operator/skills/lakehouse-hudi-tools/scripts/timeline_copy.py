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
# dependencies = ["hudi==0.7.0", "pyarrow"]
# ///
"""Copy the timeline of a table, without its data, to a local folder.

Copies the table's ``.hoodie`` folder as it is on storage: ``hoodie.properties``, the active
timeline, the archived timeline and the other metadata files, but not ``.hoodie/.temp``, which
holds the markers of writes in progress and nothing of the timeline, and not the metadata table,
whose files are index data. --include-metadata-table adds the metadata table's own ``.hoodie``
folder (its timeline and properties), still without its data. The copy can be examined offline,
for example with the other tools pointed at it, or attached to a report.

--export-json also writes each instant's contents, as hudi-rs reads them from the copy, to
``instants/<instant>.<action>.<state>.json`` under the folder: the active and archived
timelines, every action unless --action narrows it. This covers hudi-cli ``export instants``,
which writes the archived instants of some actions as JSON to a local folder, and the Spark SQL
procedure ``export_instants``, which writes them through the table's storage. An instant that
hudi-rs cannot read is written with null contents and a warning.

A ``.hoodie`` that is a link is refused. Links under it are not followed; --export-json is
refused when there are any, since hudi-rs would follow them. A table hudi-rs cannot open (an
unsupported version, a damaged timeline) is still copied, with a warning; --export-json needs
hudi-rs to open it.

When a writer removes a listed file during the copy, the copy fails and keeps nothing: run it
again. It also fails when a writer archived instants during the copy, so that the archived
timeline copied is not whole. Instants added after the listing can be missing from the copy.

One row per file written. Nothing is written to the table.
"""

import contextlib
import json
import os
import re
import stat
import sys
import unicodedata

import lakehouse_tool as lt
import timeline_support as ts

COMMAND = "timeline_copy"
COLUMNS = ["relative_path", "size_bytes", "source"]
META_FOLDER = ".hoodie"
METADATA_TABLE = ".hoodie/metadata"
METADATA_TABLE_META = ".hoodie/metadata/.hoodie"
WRITE_MARKERS = (META_FOLDER + "/.temp/", METADATA_TABLE_META + "/.temp/")
DEFAULT_MAX_BYTES = 1 << 30
CHUNK = 1 << 20


def parser():
    p = lt.Parser(prog="timeline_copy.py", description=__doc__.split("\n\n")[0])
    p.add_path()
    p.add_argument("--dest", required=True,
                   help="Local folder to copy into; it must not exist yet or be empty.")
    p.add_argument("--include-metadata-table", action="store_true",
                   help="Also copy the metadata table's .hoodie folder, without its data.")
    p.add_argument("--export-json", action="store_true",
                   help="Also write each instant's contents as JSON, active and archived.")
    p.add_argument("--action", action="append", choices=ts.ACTIONS,
                   help="With --export-json: the actions to write; repeat for several.")
    p.add_argument("--max-bytes", type=lt.positive_int, default=DEFAULT_MAX_BYTES,
                   help="Refuse to copy more than this many bytes (default 1 GiB).")
    return p


def storage(path):
    """(pyarrow file system, path of the table inside it, local path of the table or None)."""
    try:
        from pyarrow import fs as pafs
    except ImportError:
        raise lt.ToolError("CAPABILITY_NOT_AVAILABLE", "The pyarrow package is not installed.",
                           "Run the tool with 'uv run', which installs it, or: pip install "
                           "pyarrow") from None
    try:
        if "://" in path:
            fs, root = pafs.FileSystem.from_uri(lt.pyarrow_uri(path))
        else:
            fs, root = pafs.LocalFileSystem(), os.path.abspath(path)
    except Exception as exc:  # noqa: BLE001 - only the type is shown, the text can hold secrets
        raise lt.ToolError("CAPABILITY_NOT_AVAILABLE",
                           "PyArrow cannot open this storage location (%s); the copy reads "
                           "storage through PyArrow, with its own credentials, because hudi-rs "
                           "has no Python storage listing." % type(exc).__name__,
                           "Use a scheme PyArrow reads (file, s3, gs, abfs, hdfs) with "
                           "credentials it finds, or copy .hoodie with the storage's own "
                           "tools.") from None
    local = os.path.realpath(root) if isinstance(fs, pafs.LocalFileSystem) else None
    return fs, root.rstrip("/"), local


def _safe_relative(relative):
    """The listed path relative to the table, or None when it could leave the copy folder."""
    parts = relative.split("/")
    if not relative or relative.startswith("/") or any(p in ("", ".", "..") for p in parts):
        return None
    return relative


def _wanted(relative, include_metadata_table):
    """Whether a path under .hoodie (relative to the table) is copied, or leads to one that is."""
    if (relative + "/").startswith(WRITE_MARKERS):
        return False
    if relative == METADATA_TABLE:
        return include_metadata_table
    if relative.startswith(METADATA_TABLE + "/"):
        return include_metadata_table and (relative + "/").startswith(METADATA_TABLE_META + "/")
    return True


def _listing(fs, root, local, include_metadata_table):
    """(path relative to the table, size) of the files under .hoodie, how many links were left
    out, and how many other entries (special files, names that are not UTF-8). A local listing
    does not follow links, so a linked folder is never walked, and it does not walk folders
    that are not copied."""
    if local is None:
        from pyarrow import fs as pafs
        infos = fs.get_file_info(pafs.FileSelector(root + "/" + META_FOLDER, recursive=True))
        return [(info.path[len(root) + 1:] if info.path.startswith(root + "/") else "",
                 info.size or 0) for info in infos if info.type == pafs.FileType.File], 0, 0
    found, links, others = [], 0, 0

    def fail(error):
        raise error

    for folder, dirs, names in os.walk(os.path.join(local, META_FOLDER), onerror=fail,
                                       followlinks=False):
        for d in list(dirs):
            path = os.path.join(folder, d)
            relative = os.path.relpath(path, local).replace(os.sep, "/")
            if os.path.islink(path):
                dirs.remove(d)
                links += 1
            elif not _wanted(relative, include_metadata_table):
                dirs.remove(d)
        for name in names:
            source = os.path.join(folder, name)
            relative = os.path.relpath(source, local).replace(os.sep, "/")
            if not _wanted(relative, include_metadata_table):
                continue
            info = os.lstat(source)  # fails when a writer has just removed the file
            if stat.S_ISLNK(info.st_mode):
                links += 1
            elif not stat.S_ISREG(info.st_mode) or not ts.is_utf8(relative):
                others += 1
            else:
                found.append((relative, info.st_size))
    return found, links, others


def _listing_error(fs, root, error):
    """The ToolError for a failed listing. A FileNotFoundError means there is no table only when
    .hoodie itself is missing; below it, a writer removed something during the listing."""
    if isinstance(error, FileNotFoundError):
        from pyarrow import fs as pafs
        try:
            kind = fs.get_file_info(root + "/" + META_FOLDER).type
        except Exception as exc:  # noqa: BLE001 - only the type is shown
            error = exc
        else:
            if kind == pafs.FileType.NotFound:
                return lt.ToolError(
                    "TABLE_NOT_FOUND",
                    "No Hudi table at this location: it has no %s folder." % META_FOLDER,
                    "Check the base path: it is the directory that holds .hoodie.")
            return lt.ToolError(
                "TABLE_NOT_READABLE",
                "The table's %s folder changed during the copy; nothing was kept." % META_FOLDER,
                "A writer removed a file or folder while it was listed: run the copy again.")
    return lt.ToolError("TABLE_NOT_READABLE", "Cannot list the table's %s folder (%s)."
                        % (META_FOLDER, type(error).__name__), "Check read access to the table.")


def timeline_files(fs, root, local, include_metadata_table):
    """((path relative to the table, size) of each file to copy, sorted by path; how many links
    were skipped; how many other entries were skipped)."""
    try:
        listed, links, others = _listing(fs, root, local, include_metadata_table)
    except Exception as exc:  # noqa: BLE001 - only the type is shown
        raise _listing_error(fs, root, exc) from None
    files = []
    for relative, size in listed:
        relative = _safe_relative(relative)
        if relative is None or not relative.startswith(META_FOLDER + "/"):
            others += 1
        elif _wanted(relative, include_metadata_table):
            files.append((relative, size))
    return sorted(files), links, others


def _inside(path, root):
    """Whether ``path`` (which need not exist yet) is ``root`` or under it, by file identity, so
    that a case-insensitive file system or a link cannot hide it."""
    current = path
    while True:
        if os.path.exists(current):
            try:
                if os.path.samefile(current, root):
                    return True
            except OSError:
                return False
        parent = os.path.dirname(current)
        if parent == current:
            return False
        current = parent


def _enclosing_table(path):
    """The nearest existing folder at or above ``path`` that holds a .hoodie folder, or None.
    This catches a table nested in another, such as the metadata table under the data table's
    .hoodie."""
    current = path
    while True:
        if os.path.isdir(os.path.join(current, META_FOLDER)):
            return current
        parent = os.path.dirname(current)
        if parent == current:
            return None
        current = parent


def check_dest(dest, local_table):
    """The absolute local folder to copy into, after checking it is usable."""
    if not dest.strip() or re.match(r"[A-Za-z][A-Za-z0-9+.\-]+:", dest):
        raise lt.ToolError("INVALID_ARGUMENT", "--dest must be a local folder, not '%s'." % dest,
                           "Give a local folder path.")
    dest = os.path.abspath(os.path.expanduser(dest))
    if local_table is not None and _inside(os.path.realpath(dest), local_table):
        raise lt.ToolError("INVALID_ARGUMENT", "--dest %s is inside the table." % dest,
                           "Copy to a folder outside the table.")
    enclosing = _enclosing_table(os.path.realpath(dest))
    if enclosing is not None:
        raise lt.ToolError("INVALID_ARGUMENT", "--dest %s is inside the table at %s."
                           % (dest, enclosing), "Copy to a folder outside any table.")
    try:
        busy = os.path.exists(dest) and (not os.path.isdir(dest) or os.listdir(dest))
    except OSError as exc:
        raise lt.ToolError("INVALID_ARGUMENT", "Cannot read --dest %s (%s)."
                           % (dest, type(exc).__name__),
                           "Give a folder that can be read.") from None
    if busy:
        raise dest_in_use(dest)
    return dest


def dest_in_use(dest):
    return lt.ToolError("INVALID_ARGUMENT", "--dest %s exists and is not an empty folder."
                        % dest, "Give a new folder, or an empty one.")


def dest_error(name, exc):
    return lt.ToolError("INVALID_ARGUMENT", "Cannot write %s in --dest (%s); nothing was kept."
                        % (name, type(exc).__name__),
                        "Give a --dest with room that can be written.")


@contextlib.contextmanager
def writing(name):
    """Report a failed write as a problem with --dest, not with the table."""
    try:
        yield
    except OSError as exc:
        raise dest_error(name, exc) from None


class Copy:
    """The folders and files this run creates for --dest. A failed run removes these and nothing
    else, since other copies can be written to the same folders at the same time."""

    def __init__(self, dest):
        self.dest = dest
        self.meta = os.path.join(dest, META_FOLDER)
        self.made = {}  # path -> the function that removes it, in the order they were created
        self.pin = None

    def start(self):
        """Create --dest and its .hoodie folder. Of several runs with one --dest, only the one
        that creates .hoodie goes on; the others get a FileExistsError."""
        missing, current = [], self.dest
        while not os.path.exists(current) and current not in missing:
            missing.append(current)
            current = os.path.dirname(current)
        for folder in reversed(missing):
            with contextlib.suppress(FileExistsError):
                self._mkdir(folder)
        self._mkdir(self.meta)
        # An open folder keeps its inode, so one created in its place cannot look the same.
        with contextlib.suppress(OSError):  # Windows cannot open a folder
            self.pin = os.open(self.meta, os.O_RDONLY)

    def _mkdir(self, folder):
        os.mkdir(folder)
        self.made[folder] = os.rmdir

    def intact(self):
        """Whether --dest still holds the .hoodie folder this run created."""
        try:
            found = os.stat(self.meta)
            return self.pin is None or os.path.samestat(os.fstat(self.pin), found)
        except OSError:
            return False

    def complete(self):
        """Whether everything this run created is still there."""
        return self.intact() and all(map(os.path.lexists, self.made))

    def open(self, name, mode, **kwargs):
        """Create a file. A folder removed since this run created it is not created again: the
        copy would lack the files it held."""
        if not self.intact():
            raise FileNotFoundError(self.meta)
        *folders, base = name.split("/")
        folder = self.dest
        for part in folders:
            folder = os.path.join(folder, part)
            if folder not in self.made:
                self._mkdir(folder)
        target = os.path.join(folder, base)
        out = open(target, mode, **kwargs)
        self.made[target] = os.remove
        return out

    def remove(self):
        if os.path.lexists(self.meta) and not self.intact():
            return  # another copy has taken the place of this one
        for path, remove in reversed(self.made.items()):
            with contextlib.suppress(OSError):  # such as a folder that holds someone else's file
                remove(path)

    def close(self):
        if self.pin is not None:
            os.close(self.pin)


def copy_file(fs, source, copy, name):
    # by default a name such as x.gz would be decompressed
    with fs.open_input_stream(source, compression=None) as src:
        with writing(name):
            out = copy.open(name, "xb")
        try:
            while chunk := src.read(CHUNK):
                with writing(name):
                    out.write(chunk)
        finally:
            with writing(name):  # closing writes what is still buffered
                out.close()
    with writing(name):
        return os.path.getsize(out.name)


def check_complete(copy):
    if not copy.complete():
        raise lt.ToolError("INVALID_ARGUMENT", "--dest %s, or files in it, were removed or "
                           "replaced during the copy." % copy.dest,
                           "Run the copy again, to a folder of its own.")


def check_archive_versions(fs, root, copy, files):
    """Warnings about the archived timelines copied. Each has a _version_ file that names its
    latest manifest, which names the files of the archive. A writer that archives during the copy
    changes all of them, and the copy can then lack a file that it names: TABLE_NOT_READABLE. When
    the table did not change and lacks the file too, the copy is as the table is, with a
    warning."""
    from pyarrow import fs as pafs
    copied, manifests, warnings = {relative for relative, _ in files}, {}, []
    for relative in copied:
        folder, _, name = relative.rpartition("/")
        if re.fullmatch(r"manifest_[0-9]+", name):
            manifests.setdefault(folder, []).append(int(name[len("manifest_"):]))
        elif name == "_version_":
            manifests.setdefault(folder, [])
    for folder, numbers in sorted(manifests.items()):
        version, named = folder + "/_version_", b""
        if version in copied:
            with open(os.path.join(copy.dest, version), "rb") as source:
                named = source.read(CHUNK).strip()
        if not named.isdigit() and not numbers:
            continue
        # Hudi takes the latest manifest there is when _version_ names none
        manifest = "%s/manifest_%d" % (folder, int(named) if named.isdigit() else max(numbers))
        missing = [n for n in [manifest] + manifest_files(copy, manifest) if n not in copied]
        if not missing:
            continue
        try:
            with fs.open_input_stream(root + "/" + version, compression=None) as source:
                now = source.read(CHUNK).strip()
        except FileNotFoundError:
            now = b""
        found = fs.get_file_info([root + "/" + name for name in missing])
        if now == named and all(info.type == pafs.FileType.NotFound for info in found):
            warnings.append("%s needs %s, which the table does not have: its archived timeline is "
                            "damaged." % (version if missing[0] == manifest else manifest,
                                          missing[0]))
            continue
        raise lt.ToolError(
            "TABLE_NOT_READABLE", "The archived timeline changed during the copy, which lacks %s; "
            "nothing was kept." % missing[0], "A writer archived instants: run the copy again.")
    return warnings


def manifest_files(copy, manifest):
    """The files that a copied manifest names; none when it was not copied or is damaged."""
    try:
        with open(os.path.join(copy.dest, manifest), encoding="utf-8") as source:
            names = [entry["fileName"] for entry in json.load(source)["files"]]
    except (FileNotFoundError, ValueError, KeyError, TypeError):
        return []
    return [manifest.rpartition("/")[0] + "/" + name for name in names if isinstance(name, str)]


def export_json(copy, actions, budget):
    """One JSON file per instant of the active and archived timelines, within ``budget``
    bytes. The instants are read from the copy, which a writer to the table does not change."""
    timeline = ts.timeline_of(ts.open_table(copy.dest, archived=True))
    entries = ts.list_entries(timeline, actions=actions)
    entries += [e for e in ts.archived_entries(timeline, completed_only=False)
                if not actions or e.action in actions]
    rows, seen, warnings = [], set(), []
    for entry in entries:
        name = "instants/%s.%s.%s.json" % (entry.instant, entry.action, entry.state)
        if name in seen:  # an instant on both timelines is written once, from the active one
            continue
        seen.add(name)
        contents, warning = ts.show_metadata(timeline, entry)
        if warning:
            warnings.append(warning)
        body = {"instant": entry.instant, "action": entry.action, "state": entry.state,
                "completion_time": entry.completion_time, "timeline": entry.timeline,
                "metadata": contents}
        try:
            with copy.open(name, "x", encoding="utf-8") as out:
                # NaN and Infinity are kept as the stored JSON of table version 6 holds them.
                json.dump(body, out, indent=2, sort_keys=True)
                out.write("\n")
            size = os.path.getsize(out.name)
        except OSError as exc:
            raise dest_error(name, exc) from None
        rows.append([name, size, "hudi-rs"])
        budget -= size
        if budget < 0:
            raise lt.ToolError("INVALID_ARGUMENT",
                               "The timeline and its exported contents hold more than "
                               "--max-bytes; nothing was kept.",
                               "Pass a larger --max-bytes if the local disk has room, or narrow "
                               "--export-json with --action.")
    return sorted(rows, key=lambda r: r[0]), entries, warnings


def check_local_table(local, path):
    """TABLE_NOT_FOUND when the local folder has no .hoodie, TABLE_NOT_READABLE when it is a link
    or cannot be looked at."""
    try:
        mode = os.lstat(os.path.join(local, META_FOLDER)).st_mode
    except (FileNotFoundError, NotADirectoryError):
        raise lt.ToolError("TABLE_NOT_FOUND", "No Hudi table at %s: it has no .hoodie folder."
                           % path,
                           "Check the base path: it is the directory that holds .hoodie.") from None
    except OSError as exc:
        raise lt.ToolError("TABLE_NOT_READABLE", "Cannot look at the table at %s (%s)."
                           % (path, type(exc).__name__),
                           "Check read access to the table.") from None
    if stat.S_ISLNK(mode):
        raise lt.ToolError("TABLE_NOT_READABLE",
                           "The .hoodie folder of the table at %s is a link; links are not "
                           "followed." % path,
                           "Replace the link with the folder it points to, or copy that folder "
                           "with other tools.")


def _check_case_collisions(files, dest):
    """Refuse paths that a local file system may take for one: the same name in two Unicode
    normal forms, which macOS file systems treat as one name, and, when --dest ignores case,
    names that differ only in case. Folders count as well as files."""
    names = {}
    for relative, _ in files:
        parts = relative.split("/")
        for end in range(1, len(parts) + 1):
            name = "/".join(parts[:end])
            names.setdefault(unicodedata.normalize("NFC", name), set()).add(name)
    by_case = {}
    for normal, forms in names.items():
        if len(forms) > 1:
            raise lt.ToolError("INVALID_ARGUMENT",
                               "%s are one name in different Unicode forms; a copy would keep "
                               "only one." % " and ".join(sorted(forms)),
                               "Copy with the storage's own tools.")
        by_case.setdefault(normal.casefold(), set()).add(normal)
    clashes = [sorted(forms) for forms in by_case.values() if len(forms) > 1]
    if clashes and _ignores_case(dest):
        raise lt.ToolError("INVALID_ARGUMENT",
                           "%s differ only in case, and --dest is on a file system that ignores "
                           "case." % " and ".join(clashes[0]),
                           "Copy to a folder on a case-sensitive file system.")


def _ignores_case(dest):
    probe = _nearest_existing(dest)
    swapped = probe.swapcase()
    return swapped != probe and os.path.exists(swapped) and os.path.samefile(probe, swapped)


def _nearest_existing(path):
    while not os.path.exists(path):
        path = os.path.dirname(path)
    return path


def execute(args):
    if args.action and not args.export_json:
        raise lt.ToolError("INVALID_ARGUMENT", "--action applies to --export-json only.",
                           "Add --export-json, or leave out --action.")
    if not ts.is_utf8(args.path):
        raise lt.ToolError("INVALID_ARGUMENT", "--path is not valid UTF-8.",
                           "Give the table's base path as UTF-8.")
    fs, root, local = storage(args.path)
    if local is not None:
        check_local_table(local, args.path)
    dest = check_dest(args.dest, local)
    # Links and special files are counted before hudi-rs reads anything: it would follow a link
    # out of the table, and wait forever on a pipe.
    files, links, others = timeline_files(fs, root, local, args.include_metadata_table)
    if args.include_metadata_table and not any(
            f.startswith(METADATA_TABLE_META + "/") for f, _ in files):
        raise lt.ToolError("TABLE_NOT_FOUND", "The table at %s has no metadata table files to "
                           "copy." % args.path, "Leave out --include-metadata-table.")
    odd = links + others
    if args.export_json and odd:
        raise lt.ToolError("TABLE_NOT_READABLE",
                           "The table's .hoodie folder holds %d links or other entries that are "
                           "not regular files; --export-json reads the instants through hudi-rs, "
                           "which would follow a link out of the table or wait on a pipe." % odd,
                           "Copy without --export-json, which leaves them out, or remove them.")
    if odd:
        table, notes = None, ["The table was not opened with hudi-rs because .hoodie holds links "
                              "or entries that are not regular files; the files were copied as "
                              "they are."]
    else:
        table, notes = open_for_copy(args, has_files=bool(files))
    _check_case_collisions(files, dest)
    total = sum(size for _, size in files)
    if total > args.max_bytes:
        raise lt.ToolError("INVALID_ARGUMENT",
                           "The timeline holds %d bytes in %d files, more than --max-bytes %d."
                           % (total, len(files), args.max_bytes),
                           "Pass a larger --max-bytes if the local disk has room.")
    copy = Copy(dest)
    try:
        try:
            copy.start()
        except FileExistsError:
            raise dest_in_use(dest) from None
        except OSError as exc:
            raise lt.ToolError("INVALID_ARGUMENT", "Cannot create or write --dest %s (%s)."
                               % (dest, type(exc).__name__),
                               "Give a folder that can be written.") from None
        rows, exported, export_warnings = [], [], []
        for relative, _ in files:
            try:
                size = copy_file(fs, root + "/" + relative, copy, relative)
            except (OSError, UnicodeError) as exc:
                raise lt.ToolError(
                    "TABLE_NOT_READABLE", "Cannot copy %s (%s); nothing was kept."
                    % (relative, type(exc).__name__),
                    "Check read access to the table. A file that a writer archived or cleaned "
                    "during the copy is gone: run the copy again.") from None
            rows.append([relative, size, "storage"])
        try:
            notes += check_archive_versions(fs, root, copy, files)
        except OSError as exc:
            raise lt.ToolError("TABLE_NOT_READABLE", "Cannot check the archived timeline that was "
                               "copied (%s); nothing was kept." % type(exc).__name__,
                               "Check read access to the table, and run the copy again.") from None
        check_complete(copy)
        if args.export_json:
            json_rows, exported, export_warnings = export_json(copy, args.action,
                                                               args.max_bytes - total)
            rows += json_rows
        check_complete(copy)
    except BaseException:
        copy.remove()
        raise
    finally:
        copy.close()
    warnings = ["Copied %d files (%d bytes) to %s." % (len(rows), sum(r[1] for r in rows), dest)]
    if links:
        warnings.append("Skipped %d links under .hoodie; links are not followed." % links)
    if others:
        warnings.append("Skipped %d entries under .hoodie that are not regular files with UTF-8 "
                        "names inside it." % others)
    warnings += notes
    warnings += export_warnings
    gaps = []
    if args.export_json:
        version = int(lt.table_options(table).get("hoodie.table.version") or 0)
        if version >= 8:
            gaps.append(lt.gap(
                "Requested and inflight entries of the archived timeline on table version %d"
                % version, ts.TRACKED["archive"],
                "hudi-rs lists the completed instants of the LSM history only, so only those "
                "are exported from the archive."))
        gaps += ts.completion_time_gaps(table, exported)
    return lt.result(COLUMNS, rows, table=lt.table_identity(table) if table else None,
                     warnings=warnings, gaps=gaps)


def open_for_copy(args, has_files):
    """(table or None, warnings). Copying the files needs no hudi-rs, so a table or metadata
    table it cannot open, such as one of an unsupported version, with a damaged timeline or
    missing its properties file, is still copied when its .hoodie holds files; --export-json
    needs the data table opened."""
    try:
        table = ts.open_table(args.path, archived=args.export_json)
        if args.export_json:
            ts.timeline_of(table)  # a damaged timeline fails here, before anything is written
    except lt.ToolError as exc:
        if args.export_json or (exc.code == "TABLE_NOT_FOUND" and not has_files):
            raise
        return None, ["hudi-rs cannot open this table (%s: %s); the files were copied as they "
                      "are, without reading them." % (exc.code, exc.message)]
    if args.include_metadata_table:
        try:
            ts.open_metadata_table(args.path)
        except lt.ToolError as exc:
            return table, ["hudi-rs cannot open the metadata table (%s: %s); its files were "
                           "copied as they are." % (exc.code, exc.message)]
    return table, []


if __name__ == "__main__":
    sys.exit(lt.run(COMMAND, parser(), execute))
