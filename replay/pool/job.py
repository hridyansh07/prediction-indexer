"""One replay job in its own process, and the coordinator's independent check of it.

    python -m replay.pool.job run    PACKAGE JOB.json OUTPUT
    python -m replay.pool.job verify PACKAGE JOB.json OUTPUT

`run` writes OUTPUT/run and then OUTPUT/result.json. The result says nothing about
the machine or the time, so two honest runs of one job are byte-identical.
"""

from __future__ import annotations

import json
import os
import sys
import traceback
from pathlib import Path

from replay.pool import package as packages
from replay.pool.wire import canonical, digest, hash_file, safe_path

RESULT, VERSION = "result.json", 1
JOB_FIELDS = {"pool_job_version", "kind", "bundle_id", "package", "group", "strategy_version", "semantics_version"}
RESULT_FIELDS = {"pool_result_version", "job", "package", "group", "status", "reason", "files"}
STATUSES = ("SUCCESS", "EXCLUDED", "GAME_STATE_UNAVAILABLE")
MAX_RESULT_BYTES = 16 * 1024 * 1024


def job_id(document):
    return digest(canonical(document))


def replay_document(bundle_id, package, group, strategy_version, semantics_version):
    """The job's identity: inputs and declared versions, never a commit or a machine."""
    return {"pool_job_version": VERSION, "kind": "replay", "bundle_id": bundle_id, "package": package,
            "group": {k: group[k] for k in ("name", "factory", "reader", "config")},
            "strategy_version": strategy_version, "semantics_version": semantics_version}


def check_versions(document):
    """The code in this process must be the version the job was submitted for."""
    from replay import semantics
    from replay.strategies import canonical_reference
    import importlib
    module = importlib.import_module(canonical_reference(document["group"]["factory"]).split(":", 1)[0])
    actual = getattr(module, "STRATEGY_VERSION", None), semantics.REPLAY_SEMANTICS_VERSION
    if actual != (document["strategy_version"], document["semantics_version"]):
        raise ValueError(f"job is for versions {document['strategy_version'], document['semantics_version']}, "
                         f"this code is {actual}")


def result_files(output):
    rows = []
    for path in sorted(p for p in (Path(output) / "run").rglob("*") if p.is_file()):
        if path.name.startswith("._"):
            continue
        if path.is_symlink():
            raise ValueError("symlink in result")
        checksum, size = hash_file(path)
        rows.append({"path": safe_path(path.relative_to(output).as_posix()), "byte_length": size, "sha256": checksum})
    return rows


def run(package, document, output):
    """Paths in the run are relative, so this changes the working directory."""
    from replay import event_file
    from replay.corpus.pipeline import preflight_groups
    package, output = Path(package).resolve(), Path(output).resolve()
    if set(document) != JOB_FIELDS or document["kind"] != "replay":
        raise ValueError("replay job document")
    check_versions(document)
    manifest = packages.read(package, document["package"])
    os.chdir(package)
    group = dict(document["group"], config=packages.resolve(manifest, document["group"]["config"]))
    _, excluded = preflight_groups([group], lambda config: config)
    status, reason = "SUCCESS", None
    if excluded:
        reason = excluded[0]["reason"]
        status = "GAME_STATE_UNAVAILABLE" if reason.startswith("GameStateUnavailable:") else "EXCLUDED"
    else:
        event_file.run(package, output / "run", group=group["name"], factory=group["factory"],
                       revision=f"{document['strategy_version']}.{document['semantics_version']}",
                       config=group["config"])
    result = {"pool_result_version": VERSION, "job": job_id(document), "package": document["package"],
              "group": group["name"], "status": status, "reason": reason, "files": result_files(output)}
    with (output / RESULT).open("xb") as stream:
        stream.write(canonical(result) + b"\n")
        stream.flush()
        os.fsync(stream.fileno())
    return result


def read_result(output, document):
    with (Path(output) / RESULT).open("rb") as stream:
        raw = stream.read(MAX_RESULT_BYTES + 1)
    if len(raw) > MAX_RESULT_BYTES:
        raise ValueError("result document size")
    result = json.loads(raw)
    if (type(result) is not dict or set(result) != RESULT_FIELDS or result["pool_result_version"] != VERSION
            or result["job"] != job_id(document) or result["package"] != document["package"]
            or result["group"] != document["group"]["name"] or result["status"] not in STATUSES
            or (result["status"] == "SUCCESS") != (result["reason"] is None)
            or (result["status"] == "SUCCESS") != bool(result["files"])):
        raise ValueError("result does not belong to this job")
    return result


def verify(package, document, output):
    """Hash every file, then run the strategy's completed-result reader."""
    from replay.economic_sdk.completed_reader import read_completed
    from replay.strategies import load_entrypoint
    from replay.supervisor import read
    package, output = Path(package).resolve(), Path(output).resolve()
    check_versions(document)
    manifest = packages.read(package, document["package"])
    result = read_result(output, document)
    if result_files(output) != result["files"]:
        raise ValueError("result files do not match result.json")
    if result["status"] == "SUCCESS":
        os.chdir(package)
        group = document["group"]
        spec = read(output / "run/run.json")["strategies"][group["name"]]
        if (spec["factory"], spec["config"]) != (group["factory"], packages.resolve(manifest, group["config"])):
            raise ValueError("result was produced by a different configuration")
        stream = packages.event_file.read_receipt(package)
        if read(output / "run/run.json")["event_file"] != {"logical_sha256": stream["logical"]["sha256"],
                                                           "entries": stream["entries"]}:
            raise ValueError("result was produced from a different event file")
        read_completed(output / "run", group["name"], reader=load_entrypoint(group["reader"]))
    return result


def main(argv):
    if len(argv) != 4 or argv[0] not in ("run", "verify"):
        print(__doc__, file=sys.stderr)
        return 2
    from replay.pool.code import exit_with_parent
    exit_with_parent()
    try:
        document = json.loads(Path(argv[2]).read_bytes())
        {"run": run, "verify": verify}[argv[0]](argv[1], document, argv[3])
        return 0
    except Exception:
        traceback.print_exc()
        return 20


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
