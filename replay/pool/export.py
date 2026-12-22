"""Lay fetched pool results out the way the corpus runner commits them.

    python -m replay.pool export COPY RESULTS_ROOT

COPY is a `fetch` directory. Every finished event becomes
RESULTS_ROOT/<key[:16]>/<bundle_id>/, which corpus extraction and aggregation read.
The strategy output files are copied unchanged. The pool runs each strategy on its own,
so one attempt directory here holds what were separate runs; each run's own documents
stay under `pool/<group>/`.
"""

from __future__ import annotations

import json
import shutil
import tempfile
from pathlib import Path

from replay.corpus import results as corpus
from replay.pool import package as packages
from replay.pool.job import RESULT, job_id, read_result
from replay.pool.queue import FINAL
from replay.pool.wire import canonical, digest

VERSION = 1


def _identity(document):
    """What makes two events' jobs the same strategy run: everything but the event."""
    return {k: document[k] for k in ("group", "strategy_version", "semantics_version")}


def _load(copy, bundle_id, rows):
    """One event's checked inputs: (package directory, its manifest, {group: (row, directory, result)})."""
    identities = {row["package"] for row in rows}
    if len(identities) != 1:
        raise ValueError(f"{bundle_id}: its strategies ran on different event files")
    package = copy / "events" / rows[0]["package"]
    manifest = packages.parse((package / packages.MANIFEST).read_bytes(), rows[0]["package"])
    jobs = {}
    for row in rows:
        directory = copy / "results" / bundle_id / row["name"]
        if (job_id(row["document"]) != row["job"] or row["document"]["bundle_id"] != bundle_id
                or manifest["bundle_id"] != bundle_id or digest((directory / RESULT).read_bytes()) != row["result"]):
            raise ValueError(f"{bundle_id} {row['name']}: the copy does not match its submission")
        jobs[row["name"]] = row, directory, read_result(directory, row["document"])
    return package, manifest, jobs


def _write(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(canonical(value) + b"\n")


def _export_event(package, manifest, jobs, key, destination):
    """Commit one event under `destination`; the corpus receipt is written last, then the directory is renamed."""
    context = json.loads((package / "context/context.json").read_bytes())
    game = manifest["game_state"]
    groups, excluded, outputs, expected, inputs = [], [], {}, {}, []
    runs = {name: json.loads((directory / "run/SUCCESS.json").read_bytes())
            for name, (_, directory, result) in jobs.items() if result["status"] == "SUCCESS"}
    attempt = digest(canonical({name: run["identity"] for name, run in runs.items()}))[:32]

    def add(relative, source, sha256=None):
        inputs.append((relative, source))
        if sha256 is not None:
            expected[relative] = sha256

    for name, (row, directory, result) in jobs.items():
        entry = {"name": name, "factory": row["document"]["group"]["factory"], "checks": {}, "receipt": None}
        add(f"pool/{name}/{RESULT}", directory / RESULT, row["result"])
        if result["status"] == "EXCLUDED":
            excluded.append({"group": name, "reason": result["reason"]})
            continue
        groups.append(entry)
        if result["status"] == "GAME_STATE_UNAVAILABLE":
            entry["unavailable"] = {"status": "game_state_unavailable", "reason": game["reason"], "sha256": game["sha256"]}
            continue
        own = f"run/{runs[name]['attempt']}/{name}/"
        outputs[name] = f"{attempt}/{name}/output"
        for item in result["files"]:
            relative = (f"run/{attempt}/{name}/" + item["path"].removeprefix(own) if item["path"].startswith(own)
                        else f"pool/{name}/" + item["path"].removeprefix("run/"))
            add(relative, directory / item["path"], item["sha256"])
        # The coordinator accepted this only after the strategy's own completed reader passed.
        entry["receipt"] = json.loads((directory / own / "output/content_receipt.json").read_bytes())
    listed = {item["path"]: item["sha256"] for item in manifest["files"]}
    for relative in ("context/context.json", "context/receipt.json", *([packages.GAME_PATH] if game else [])):
        add(relative, package / relative, listed[relative])
    status = "GAME_STATE_UNAVAILABLE" if any("unavailable" in g for g in groups) else "SUCCESS"
    document = {
        "version": 1, "label": "replay.pool", "status": status, "error": None, "groups": groups,
        "context": {"snapshot_sha256": manifest["snapshot_sha256"],
                    "outcomes_provider": (context.get("outcomes") or {}).get("provider")},
        "fee_catalog_identity": manifest["catalog_identity"],
        "image": {"id": None, "built": False, "source_commit": None, "source_dirty": None},
        "started_at": None, "run_seconds": None, **({"game_state_sha256": game["sha256"]} if game else {})}
    staged = destination.with_name(f".{destination.name}.open")
    shutil.rmtree(staged, ignore_errors=True)
    with tempfile.TemporaryDirectory() as written:
        written = Path(written)
        _write(written / "result.json", document)
        _write(written / "pool/export.json", {
            "pool_export_version": VERSION, "package": next(iter(jobs.values()))[0]["package"],
            "jobs": {name: {k: row[k] for k in ("job", "result", "code")} for name, (row, _, _) in jobs.items()}})
        if outputs:
            _write(written / "run/SUCCESS.json", {"attempt": attempt, "outputs": outputs, "label": "replay.pool export"})
        corpus.commit(written, staged, corpus_key=key, bundle_id=manifest["bundle_id"], status=status, bench_exit=0,
                      game_state=game and {k: game[k] for k in ("state", "reason")}, excluded_groups=excluded, inputs=inputs)
    copied = {row["path"]: row["sha256"] for row in json.loads((staged / corpus.RECEIPT).read_bytes())["files"]}
    wrong = sorted(path for path, sha256 in expected.items() if copied[path] != sha256)
    if wrong:
        shutil.rmtree(staged)
        raise ValueError(f"{manifest['bundle_id']}: the copy is damaged, fetch it again: {wrong[0]}")
    staged.rename(destination)


def export(copy, results_root, *, log=print):
    """Export every event whose strategies all finished; return (key directory, new, already there, unfinished ids)."""
    copy, by_bundle = Path(copy), {}
    for row in json.loads((copy / "submission.json").read_bytes()):
        by_bundle.setdefault(row["bundle_id"], []).append(row)
    unfinished = sorted(b for b, rows in by_bundle.items()
                        if any(row["state"] not in FINAL.values() or row["result"] is None for row in rows))
    keys, events = set(), {}
    for bundle_id, rows in sorted(by_bundle.items()):
        if bundle_id not in unfinished:
            events[bundle_id] = package, manifest, jobs = _load(copy, bundle_id, rows)
            keys.add(digest(canonical({"pool_export_version": VERSION, "build_key": manifest["build_key"],
                                       "groups": [_identity(jobs[name][0]["document"]) for name in sorted(jobs)]})))
    if len(keys) > 1:
        raise ValueError("this submission mixes builds or strategy settings between events")
    if not keys:
        return None, 0, 0, unfinished
    key, = keys
    directory, new, kept = Path(results_root) / key[:16], 0, 0
    directory.mkdir(parents=True, exist_ok=True)
    for bundle_id, (package, manifest, jobs) in events.items():
        destination = directory / bundle_id
        if destination.exists():
            corpus.verify(destination)
            before = json.loads((destination / "pool/export.json").read_bytes())["jobs"]
            if {n: j["result"] for n, j in before.items()} != {n: jobs[n][0]["result"] for n in jobs}:
                raise ValueError(f"{destination} holds different results; export to another directory")
            kept += 1
            continue
        _export_event(package, manifest, jobs, key, destination)
        new += 1
        log(f"exported {bundle_id}")
    return directory, new, kept, unfinished
