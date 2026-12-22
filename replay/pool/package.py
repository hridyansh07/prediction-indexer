"""An event package: one event's stream, prepared context, fees and game state.

`package.json` lists every file and is written last. Its SHA-256 is the package's
identity. Paths inside a run are relative to the package root, so every machine
produces the same run documents.
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

from replay import event_file
from replay.corpus.spec import substitute
from replay.pool.wire import PoolError, canonical, digest, hash_file, safe_path

MANIFEST, VERSION = "package.json", 1
MAX_MANIFEST_BYTES = 64 * 1024 * 1024
FIELDS = {"event_package_version", "bundle_id", "build_key", "event_input_sha256", "needs", "snapshot_sha256",
          "catalog_identity", "blocks", "game_state", "files"}
GAME_PATH = "game_state/game_state.json"


def _files(directory):
    found = []
    for path in sorted(p for p in Path(directory).rglob("*") if p.is_file()):
        relative = path.relative_to(directory).as_posix()
        if path.is_symlink():
            raise ValueError(f"symlink in event package: {relative}")
        if relative != MANIFEST and not path.name.startswith("._"):
            checksum, size = hash_file(path)
            found.append({"path": safe_path(relative), "byte_length": size, "sha256": checksum})
    return found


def commit(directory, **facts):
    """Hash every file, then write the manifest last; return the package identity."""
    directory = Path(directory)
    manifest = {"event_package_version": VERSION, **facts, "files": _files(directory)}
    if set(manifest) != FIELDS:
        raise ValueError("event package facts")
    raw = canonical(manifest) + b"\n"
    temporary = directory / (MANIFEST + ".open")
    with temporary.open("xb") as stream:
        stream.write(raw)
        stream.flush()
        os.fsync(stream.fileno())
    temporary.rename(directory / MANIFEST)
    event_file.supervisor.fsync_directory(directory)
    return digest(raw)


def parse(raw, expected=None):
    if len(raw) > MAX_MANIFEST_BYTES or expected is not None and digest(raw) != expected:
        raise ValueError("event package identity mismatch")
    manifest = json.loads(raw)
    if type(manifest) is not dict or set(manifest) != FIELDS or manifest["event_package_version"] != VERSION:
        raise ValueError("unsupported event package: rebuild it")
    paths = [safe_path(row["path"]) for row in manifest["files"] if set(row) == {"path", "byte_length", "sha256"}]
    if len(paths) != len(manifest["files"]) or paths != sorted(set(paths)):
        raise ValueError("event package file list")
    return manifest


def read(directory, expected=None):
    with (Path(directory) / MANIFEST).open("rb") as stream:
        return parse(stream.read(MAX_MANIFEST_BYTES + 1), expected)


def size(manifest):
    return sum(row["byte_length"] for row in manifest["files"])


def verify(directory, expected=None):
    """Every listed file hashes; nothing is unlisted; the parts agree with each other."""
    from replay.fees.artifacts import load_catalog
    from replay.preparation import load_snapshot
    from replay.strategy_sdk import plain
    directory = Path(directory)
    manifest = read(directory, expected)
    if _files(directory) != manifest["files"]:
        raise ValueError("event package files do not match package.json")
    receipt = event_file.read_receipt(directory)
    stored = next(row for row in manifest["files"] if row["path"] == event_file.STREAM_NAME)
    if receipt["stored"] != {"sha256": stored["sha256"], "byte_length": stored["byte_length"]}:
        raise ValueError("event package stream receipt")
    snapshot = plain(load_snapshot(directory / "context", expected_sha256=manifest["snapshot_sha256"]))
    initial = receipt["initial"]
    if (snapshot["config"]["bundle_id"] != manifest["bundle_id"] or initial["plans"] != snapshot["plans"]
            or any(initial[k] != snapshot["config"][k] for k in ("pins", "start_ns", "end_ns", "lower_bound"))):
        raise ValueError("event package context and stream disagree")
    if load_catalog(directory / "fees" / manifest["catalog_identity"]).identity != manifest["catalog_identity"]:
        raise ValueError("event package fee catalog")
    return manifest


def resolve(manifest, config):
    """Fill a corpus group template with paths relative to the package root."""
    tokens = {"{context}": "context", "{snapshot_sha256}": manifest["snapshot_sha256"],
              "{fees}": "fees", "{catalog_identity}": manifest["catalog_identity"]}
    if manifest["game_state"] is not None:
        tokens.update({"{game_state}": GAME_PATH, "{game_state_sha256}": manifest["game_state"]["sha256"]})
    text = json.dumps(substitute(config, {"@corpus:" + k: v for k, v in manifest["blocks"].items()}))
    for token, value in tokens.items():
        text = text.replace(token, value)
    if "{game_state" in text:
        raise PoolError(400, "this strategy needs game state, which the event package does not hold")
    return json.loads(text)


if __name__ == "__main__":   # python -m replay.pool.package DIRECTORY SHA256: the coordinator's check
    from replay.pool.code import exit_with_parent
    exit_with_parent()
    verify(sys.argv[1], sys.argv[2])
