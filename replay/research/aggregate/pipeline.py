"""The ``aggregate`` stage: per-event fragments, then one content-addressed version (spec §2).

A fragment holds one event's rows of every fact table, keyed by the content identities of
its inputs. The corpus key and receipt are left out of that key, so an unchanged event is
never extracted again; its ``events`` row takes the current key at assembly time. Failed
extractions are not cached. The version directory is built by streaming fragments, in
bundle order, through one Parquet writer per table.
"""

from __future__ import annotations

import hashlib
import multiprocessing
import os
import shutil
import tempfile
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from replay.research import build as builder
from replay.research.aggregate import config as aggregate_config
from replay.research.aggregate import extract, facts
from replay.research.inputs import discover
from replay.research.jsonio import (ResearchError, dumps, file_identity, fsync_directory, identity, read_json,
                                    require, write_bytes)

MANIFEST_VERSION = 1
ROW_GROUP = 65_536
FRAGMENT_VERSION = 1
CHECK = "check.json"     # written later by aggregate-check; not part of a version's identity


# ------------------------------------------------------------------ fragments

def _fragment_dir(out, bundle, sha):
    return Path(out) / "fragments" / bundle / sha


def _write_tables(directory, rows):
    files = {}
    for name in facts.TABLES:
        data = facts.parquet_bytes(facts.table(rows[name], name))
        files[f"{name}.parquet"] = {**write_bytes(directory / f"{name}.parquet", data), "rows": len(rows[name])}
    return files


def _tables_bytes(rows):
    return {name: facts.parquet_bytes(facts.table(rows[name], name)) for name in facts.TABLES}


def write_fragment(out, inputs, sha, rows):
    """Write ``fragments/<bundle>/<sha>/`` atomically; an existing identical fragment wins."""
    final = _fragment_dir(out, inputs["bundle_id"], sha)
    final.parent.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix=".fragment-", dir=final.parent))
    try:
        files = _write_tables(staging, rows)
        write_bytes(staging / "fragment.json", dumps({
            "fragment_version": FRAGMENT_VERSION, "bundle_id": inputs["bundle_id"], "fragment_sha": sha,
            "inputs": inputs, "state": rows["events"][0]["state"], "files": files}))
        builder._sync_tree(staging)
        if final.exists():
            verify_fragment(final, inputs["bundle_id"], sha)
            shutil.rmtree(staging)
        else:
            os.rename(staging, final)
            fsync_directory(final.parent)
    finally:
        shutil.rmtree(staging, ignore_errors=True)
    return final


def verify_fragment(directory, bundle, sha):
    """Raise ``ResearchError`` unless the fragment's manifest and every file match their identities."""
    directory = Path(directory)
    where = f"fragment {bundle}/{sha}"
    manifest = read_json(directory / "fragment.json")
    require(manifest.get("fragment_version") == FRAGMENT_VERSION and manifest.get("bundle_id") == bundle
            and manifest.get("fragment_sha") == sha, f"{where}: manifest does not name this fragment")
    require(hashlib.sha256(dumps(manifest["inputs"])).hexdigest() == sha,
            f"{where}: inputs do not hash to the fragment sha")
    expected = {f"{name}.parquet" for name in facts.TABLES}
    require(set(manifest["files"]) == expected, f"{where}: file set differs from the fact tables")
    present = {p.name for p in directory.iterdir() if p.is_file()} - {"fragment.json"}
    require(present == expected, f"{where}: unexpected or missing files")
    for name, entry in manifest["files"].items():
        require(file_identity(directory / name) == {"sha256": entry["sha256"], "byte_length": entry["byte_length"]},
                f"{where}: {name} differs from its identity")
        require(pq.ParquetFile(directory / name).metadata.num_rows == entry["rows"], f"{where}: {name} row count")
    return manifest


def process(arguments):
    """Extract (or reuse) one event. Returns a small picklable summary; failed rows ride along."""
    event, research, agg, agg_sha, out = arguments
    inputs = extract.fragment_inputs(event, research, agg, agg_sha)
    sha = extract.fragment_sha(inputs)
    directory = _fragment_dir(out, event.bundle_id, sha)
    if directory.is_dir():
        manifest = verify_fragment(directory, event.bundle_id, sha)
        return {"bundle_id": event.bundle_id, "fragment_sha": sha, "state": manifest["state"], "reused": True,
                "failed": None}
    rows = extract.extract_event(event, research, agg)
    state = rows["events"][0]["state"]
    if state == "extract_failed":   # visible in the version, never cached
        return {"bundle_id": event.bundle_id, "fragment_sha": sha, "state": state, "reused": False,
                "failed": {"tables": _tables_bytes(rows), "message": rows["events"][0]["message"]}}
    write_fragment(out, inputs, sha, rows)
    return {"bundle_id": event.bundle_id, "fragment_sha": sha, "state": state, "reused": False, "failed": None}


def _process_all(events, research, agg, agg_sha, out, jobs):
    work = [(event, research, agg, agg_sha, out) for event in events]
    if jobs <= 1:
        for item in work:
            yield process(item)
        return
    with multiprocessing.get_context("spawn").Pool(jobs) as pool:
        yield from pool.imap(process, work, chunksize=1)


# ------------------------------------------------------------------ facts

class _Table:
    """One Parquet file written through a single writer in fixed-size row groups."""

    def __init__(self, path, schema):
        self.handle = Path(path).open("xb")
        self.schema, self.rows = schema, 0
        self.writer = pq.ParquetWriter(self.handle, schema, compression="zstd", compression_level=3,
                                       use_dictionary=True, write_statistics=True, data_page_size=1 << 20)
        self.pending = None

    def add(self, table):
        table = table.cast(self.schema)
        self.rows += table.num_rows
        self.pending = table if self.pending is None else pa.concat_tables([self.pending, table])
        while self.pending.num_rows >= ROW_GROUP:
            self.writer.write_table(self.pending.slice(0, ROW_GROUP), row_group_size=ROW_GROUP)
            self.pending = self.pending.slice(ROW_GROUP)

    def close(self):
        if self.pending is not None and self.pending.num_rows:
            self.writer.write_table(self.pending, row_group_size=ROW_GROUP)
        self.writer.close()
        self.handle.flush()
        os.fsync(self.handle.fileno())
        self.handle.close()


def _with_key(table, event):
    """The event row's provenance columns: the fragment holds none, the current discovery supplies them."""
    for column, value in (("corpus_key", event.corpus_key), ("key_prefix", event.key_prefix)):
        table = table.set_column(table.schema.get_field_index(column), column, pa.array([value] * table.num_rows,
                                                                                       pa.string()))
    return table


def write_facts(staging, out, events, results):
    (staging / "facts").mkdir(parents=True, exist_ok=True)
    writers = {name: _Table(staging / "facts" / f"{name}.parquet", facts.SCHEMAS[name]) for name in facts.TABLES}
    try:
        for event, result in zip(events, results):
            if result["failed"] is not None:
                source = {name: facts.read(data, name) for name, data in result["failed"]["tables"].items()}
            else:
                directory = _fragment_dir(out, event.bundle_id, result["fragment_sha"])
                source = {name: facts.read(directory / f"{name}.parquet", name) for name in facts.TABLES}
            source["events"] = _with_key(source["events"], event)
            for name in facts.TABLES:
                writers[name].add(source[name])
    finally:
        for writer in writers.values():
            writer.close()
    return {name: {"path": f"facts/{name}.parquet", **file_identity(staging / "facts" / f"{name}.parquet"),
                   "rows": writers[name].rows} for name in facts.TABLES}


# ------------------------------------------------------------------ version

def _files(root, ignore=()):
    return {p.relative_to(root).as_posix() for p in Path(root).rglob("*") if p.is_file()
            and p.relative_to(root).as_posix() not in ignore
            and not any(part.startswith("._") or part == ".DS_Store" for part in p.relative_to(root).parts)}


def _verify_existing(target, staging):
    """An existing version is reused only when it holds exactly the same bytes (a checker's ``check.json`` aside)."""
    mine, theirs = _files(staging), _files(target, ignore=(CHECK,))
    require(mine == theirs, f"existing version {target.name} differs in its file set; refusing to rewrite")
    for relative in sorted(mine):
        if file_identity(staging / relative) != file_identity(target / relative):
            raise ResearchError(f"existing version {target.name} differs at {relative}; refusing to rewrite")


def aggregate(key_dirs, out, research, agg, *, results_root, prefer_later=False, jobs=1, log=print,
              settlements=None):
    """Build into ``out``; return ``(version, failures, states)``. ``current.json`` is replaced last."""
    from replay.research.aggregate import views   # written alongside; imported lazily
    from replay.research.aggregate import settlements as settlement_facts
    normalized = settlement_facts.load(settlements) if settlements is not None else None
    results_root = builder.require_inside(results_root, key_dirs)
    key_dirs = [Path(key_dir).resolve() for key_dir in key_dirs]
    out = Path(out)
    out.mkdir(parents=True, exist_ok=True)
    events, superseded, inputs = discover(key_dirs, research, prefer_later=prefer_later)
    agg_sha, research_sha = aggregate_config.sha256(agg), aggregate_config.sha256(research)
    staging = Path(tempfile.mkdtemp(prefix=".aggregate-", dir=out))
    try:
        results = []
        for event, result in zip(events, _process_all(events, research, agg, agg_sha, out, jobs)):
            results.append(result)
            log(f"{event.bundle_id} state={result['state']} {'reused' if result['reused'] else 'extracted'}"
                + (f" error={result['failed']['message']}" if result["failed"] else ""))
        failures = [(r["bundle_id"], r["failed"]["message"]) for r in results if r["failed"]]
        files = write_facts(staging, out, events, results)
        if normalized is not None:
            files.update(settlement_facts.write_facts(staging, normalized))
            inputs = {"corpus": inputs, "settlements": normalized[2]}
        core = {"aggregates_manifest_version": MANIFEST_VERSION, "config": agg, "config_sha256": agg_sha,
                "research_config_sha256": research_sha, "inputs": inputs, "superseded": superseded,
                "fragments": {r["bundle_id"]: {"fragment_sha": r["fragment_sha"], "state": r["state"]}
                              for r in results},
                "facts": files}
        documents = views.build_views(staging, dict(core))
        manifest = {**core, "views": {}}
        for name in sorted(documents):
            ident = write_bytes(staging / "views" / f"{name}.json", dumps(documents[name]))
            manifest["views"][name] = {"path": f"views/{name}.json", **ident}
        version = hashlib.sha256(dumps(manifest)).hexdigest()[:16]
        manifest["version"] = version
        manifest_data = dumps(manifest)
        write_bytes(staging / "manifest.json", manifest_data)
        builder._sync_tree(staging)
        target = out / version
        if target.exists():
            _verify_existing(target, staging)
            shutil.rmtree(staging)
        else:
            os.rename(staging, target)
            fsync_directory(out)
        pointer = {"version": version, "manifest_key": f"{version}/manifest.json",
                   **{"manifest_" + k: v for k, v in identity(manifest_data).items()}}
        temporary = out / ".current.json.tmp"
        temporary.unlink(missing_ok=True)
        write_bytes(temporary, dumps(pointer))
        os.replace(temporary, out / "current.json")
        fsync_directory(out)
        states = {}
        for r in results:
            states[r["state"]] = states.get(r["state"], 0) + 1
        return version, failures, dict(sorted(states.items()))
    finally:
        if staging.exists():
            shutil.rmtree(staging, ignore_errors=True)
