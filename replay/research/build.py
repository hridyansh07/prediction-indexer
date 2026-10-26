"""Build one content-addressed research version from committed corpus results (spec §2, §3)."""

from __future__ import annotations

import hashlib
import os
import shutil
import tempfile
from pathlib import Path

from replay.economic_sdk.availability_reader import book_id
from encoder import encode_stream
from replay.research import game, metadata, overlays, realism, series, tables
from replay.research.inputs import discover
from replay.research.files import Files
from replay.research.jsonio import (ResearchError, dumps, file_identity, fsync_directory, identity, read_json,
                                    require, write_bytes)

PACK_VERSION = 2
CORPUS_MANIFEST_VERSION = 1
CHUNK_ITEMS = 64        # overlay items per probe chunk (spec §3.2)
TRANSITIONS = "transitions.ndjson.zst"


class _Reader:
    """A file-like ``read(size)`` over an iterable of ``bytes``, so the shared encoder streams it."""

    def __init__(self, pieces):
        self.pieces, self.buffer = iter(pieces), b""

    def read(self, size):
        parts, held = [self.buffer], len(self.buffer)
        for piece in self.pieces:
            parts.append(piece)
            held += len(piece)
            if held >= size:
                break
        data = b"".join(parts)
        self.buffer = data[size:]
        return data[:size]


def canonical_pieces(value, depth=2):
    """``dumps(value)`` as UTF-8 pieces. The top two container levels stream; deeper values encode whole."""
    if depth and type(value) is dict:
        yield b"{"
        for index, key in enumerate(sorted(value)):
            yield (b"," if index else b"") + dumps(key)[:-1] + b":"
            yield from canonical_pieces(value[key], depth - 1)
        yield b"}"
    elif depth and type(value) is list:
        yield b"["
        for index, element in enumerate(value):
            if index:
                yield b","
            yield from canonical_pieces(element, depth - 1)
        yield b"]"
    else:
        yield dumps(value)[:-1]


def document_pieces(document):
    yield from canonical_pieces(document)
    yield b"\n"


class Pack:
    """Writes one event's compressed files and records their identities for its manifest."""

    def __init__(self, root):
        self.root, self.files = Path(root), {}

    def put(self, relative, pieces):
        """Stream ``pieces`` through the shared encoder into ``relative + '.zst'``; one frame, fsynced."""
        name = relative + ".zst"
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("xb") as handle:
            result = encode_stream(_Reader(pieces), handle)
            handle.flush()
            os.fsync(handle.fileno())
        self.files[name] = {"logical": {"sha256": result.logical.sha256, "byte_length": result.logical.byte_length,
                                        "records": result.logical.line_count},
                            "stored": result.stored.as_record()}
        return name

    def put_document(self, relative, document):
        return self.put(relative, document_pieces(document))

    def put_lines(self, relative, rows):
        return self.put(relative, (dumps(row) for row in rows))


def require_inside(results_root, key_dirs):
    """Every key directory must resolve strictly inside the results root."""
    root = Path(results_root).resolve()
    for key_dir in key_dirs:
        resolved = Path(key_dir).resolve()
        require(resolved != root and root in resolved.parents,
                f"key directory {key_dir} is outside the results root {results_root}")
    return root


def split_probes(pack, lens, overlay):
    """Move each item's probe rows into 64-item chunk files and leave a ``probes`` summary on the item."""
    items = overlay["items"]
    for first in range(0, len(items), CHUNK_ITEMS):
        carriers, lines = [], []
        for item in items[first:first + CHUNK_ITEMS]:
            probes = item["detail"]["probes"]
            rows = probes.pop("items")
            item["probes"] = {"state": probes["state"], "reason": probes["reason"], "count": len(rows),
                              "chunk": None}
            if rows:
                carriers.append(item)
                lines.append({"id": item["id"], "probes": rows})
        if lines:
            chunk = pack.put_lines(f"probes/{lens}/{first // CHUNK_ITEMS}.ndjson", lines)
            for item in carriers:
                item["probes"]["chunk"] = chunk


def transitions_reference(event, profile, results_root):
    """The committed transitions file, relative to the results root, with the profile manifest's identities.

    The stored identity must equal the file's row in the bundle's corpus receipt.
    """
    files = Files(profile)
    entry = files.entry("transitions.ndjson")
    require(entry is not None and TRANSITIONS in files.manifest["files"],
            f"profile has no committed {TRANSITIONS}")
    path = Path(profile).resolve() / TRANSITIONS
    inside = path.relative_to(event.root.resolve()).as_posix()
    rows = [row for row in event.receipt["files"] if row["path"] == inside]
    require(len(rows) == 1, f"corpus receipt has no single row for {inside}")
    stored = entry["stored"]
    require(stored == {"sha256": rows[0]["sha256"], "byte_length": rows[0]["byte_length"]},
            f"{inside}: profile manifest stored identity differs from the corpus receipt")
    return {"path": path.relative_to(Path(results_root).resolve()).as_posix(),
            "logical": entry["logical"], "stored": stored}


def availability_document(output, books):
    files = Files(output)
    if files.entry("availability.ndjson") is None:
        return {"availability_version": 1, "state": "missing", "books": []}
    index = {book_id({"instrument": b["instrument"], "orientation": b["orientation"]}): b["book"] for b in books}
    intervals = {b["book"]: [] for b in books}
    for row in files.lines("availability.ndjson"):
        book = index.get(row["entity"])
        if book is None:
            continue
        reason = row.get("reason")
        intervals[book].append({"start_ns": row["start_ns"], "end_ns": row["end_ns"], "scope": row["scope"],
                                "state": row["state"],
                                "reason": reason.get("kind") if type(reason) is dict else reason})
    return {"availability_version": 1, "state": "ok",
            "books": [{"book": book, "intervals": intervals[book]} for book in sorted(intervals)]}


def build_pack(event, root, config, game_state_root, results_root):
    """Write the pack; return ``(manifest bytes, lens episode rows, header facts)``."""
    pack = Pack(root)
    profile = event.output("profile")
    transition_books, transition_scopes = series.profile_tables(profile)
    books = metadata.book_rows(transition_books, event.context)
    header = metadata.event_header(event.bundle_id, event.context)
    scopes = metadata.scope_rows(transition_scopes)
    capture_start, capture_end = int(scopes[0]["start_ns"]), int(scopes[-1]["end_ns"])
    transitions = transitions_reference(event, profile, results_root)

    pack.put_document("availability.json", availability_document(profile, books))
    document, how = game.prepared_document(event, game_state_root)
    game_json = game.game_json(document, how, config["game_time_windows"], config["game_time_windows_status"])
    pack.put_document("game.json", game_json)

    lenses, rows = {}, []
    event_budget = realism.ProbeBudget()    # the retained-probe bound also covers the sum of this event's lenses
    for name, lens in config["lenses"].items():
        state = {k: v for k, v in event.lenses[name].items() if k != "output"}
        if state["state"] == "ok" and lens["adapter"] == "sdk_episodes":
            overlay = overlays.episode_intervals(event.output(name), name, lens, transition_books,
                                                 event_budget=event_budget)
            rows += tables.episode_rows(event.bundle_id, name, overlay["items"], books=books,
                                        capture_end_ns=capture_end, game=header["game"])
            state["episodes"] = len(overlay["items"])
            split_probes(pack, name, overlay)
            state["overlay"] = pack.put_document(f"overlays/{name}.json", overlay)
            del overlay
        lenses[name] = state

    manifest = {
        "pack_version": PACK_VERSION, **header, "bundle_id": event.bundle_id, "context": event.context_state,
        "capture_start_ns": str(capture_start), "capture_end_ns": str(capture_end), "scopes": scopes,
        "books": books, "lenses": lenses, "unmapped_groups": event.unmapped_groups,
        "game_state": {"state": game_json["state"], "reason": game_json["reason"], "file": "game.json.zst",
                       "windows": config["game_time_windows_status"]},
        "provenance": {"corpus_key": event.corpus_key, "corpus_receipt_sha256": event.receipt_sha256,
                       "attempt": event.attempt, "snapshot_sha256": event.result["context"]["snapshot_sha256"],
                       "source_commit": event.result["image"].get("source_commit"),
                       "source_dirty": event.result["image"].get("source_dirty"),
                       "bench_status": event.result["status"]},
        "transitions": transitions,
        "series_config": {"max_buckets": config["overview_max_buckets"], "tile_minutes": config["tile_minutes"]},
        "files": dict(sorted(pack.files.items())),
    }
    data = dumps(manifest)
    write_bytes(Path(root) / "manifest.json", data)
    facts = {"capture_start_ns": capture_start, "duration_s": (capture_end - capture_start) / 1e9,
             "venues": sorted({b["venue"] for b in books}), "book_count": len(books),
             "scope_count": len(scopes), "game_state": game_json["state"], **header}
    return data, rows, facts


def event_row(event, config, pack_state, pack_error, facts, rows):
    header = facts or metadata.event_header(event.bundle_id, event.context)
    row = {"bundle_id": event.bundle_id, "event_id": header.get("event_id"), "corpus_key": event.corpus_key,
           "key_prefix": event.key_prefix,
           "state": event.state, "message": event.message, "pack": pack_state, "pack_error": pack_error,
           "context": event.context_state, "game": header.get("game"), "title": header.get("title"),
           "capture_start_ns": None if facts is None else facts["capture_start_ns"],
           "duration_s": None if facts is None else facts["duration_s"],
           "venues": None if facts is None else facts["venues"],
           "book_count": None if facts is None else facts["book_count"],
           "scope_count": None if facts is None else facts["scope_count"],
           "game_state": None if facts is None else facts["game_state"],
           "bench_status": None if event.result is None else event.result["status"]}
    for name, lens in config["lenses"].items():
        state = event.lenses.get(name, {"state": "not_run"})
        mine = [r for r in rows if r["lens"] == name]
        headline = [r for r in mine if lens["adapter"] == "sdk_episodes" and r["kind"] == lens["headline_kind"]]
        nets = [r["net"] for r in headline if r["net"] is not None]
        row[f"{name}_state"] = state["state"]
        row[f"{name}_error"] = state.get("error") or state.get("reason")
        row[f"{name}_episodes"] = len(mine) if state["state"] == "ok" and lens["adapter"] == "sdk_episodes" else None
        row[f"{name}_headline"] = len(headline) if row[f"{name}_episodes"] is not None else None
        row[f"{name}_max_net"] = max(nets, default=None)
    return row


def build(key_dirs, out, config, *, config_bytes, results_root, game_state_root=None, log=print,
          prefer_later=False):
    """Build into ``out``; return ``(version, failures)``. ``current.json`` is replaced last.

    Each event is built, written and released before the next; only its index row and its
    checks are kept. ``results_root`` must contain every key directory.
    """
    results_root = require_inside(results_root, key_dirs)
    key_dirs = [Path(key_dir).resolve() for key_dir in key_dirs]
    out = Path(out)
    out.mkdir(parents=True, exist_ok=True)
    events, superseded, inputs = discover(key_dirs, config, prefer_later=prefer_later)
    staging = Path(tempfile.mkdtemp(prefix=".build-", dir=out))
    try:
        packs, event_rows, failures = {}, [], []
        for event in events:
            pack_state, pack_error, facts, rows = None, None, None, []
            event.load()
            if event.state == "ok":
                if event.lenses["profile"]["state"] != "ok":
                    pack_state = "no_profile"
                else:
                    try:
                        data, rows, facts = build_pack(event, staging / "events" / event.bundle_id, config,
                                                       game_state_root, results_root)
                        packs[event.bundle_id] = {"pack": f"events/{event.bundle_id}/manifest.json",
                                                  **identity(data)}
                        pack_state = "ok"
                    except Exception as error:   # recorded per event and reported; never silent
                        shutil.rmtree(staging / "events" / event.bundle_id, ignore_errors=True)
                        pack_state, pack_error, rows = "build_failed", f"{type(error).__name__}: {error}", []
                        failures.append((event.bundle_id, pack_error))
            log(f"{event.bundle_id} state={event.state} pack={pack_state}"
                + (f" error={pack_error}" if pack_error else ""))
            event_rows.append(event_row(event, config, pack_state, pack_error, facts, rows))
            event.release()
            del rows
        checks = [check for event in events for check in event.checks]
        files = {name: write_bytes(staging / name, data) for name, data in {
            "verify.json": dumps({"verify_version": 1, "checks": checks}),
            "events.json": dumps(tables.events_index(config, event_rows))}.items()}
        manifest = {"corpus_manifest_version": CORPUS_MANIFEST_VERSION,
                    "config_sha256": hashlib.sha256(config_bytes).hexdigest(),
                    "inputs": inputs, "superseded": superseded, "events": packs, "files": files}
        version = hashlib.sha256(dumps(manifest)).hexdigest()[:16]
        manifest["version"] = version
        manifest_data = dumps(manifest)
        write_bytes(staging / "manifest.json", manifest_data)
        _sync_tree(staging)
        target = out / version
        if target.exists():
            _verify_existing(target, staging)
            shutil.rmtree(staging)
        else:
            os.rename(staging, target)
            fsync_directory(out)
        pointer = {"version": version, "manifest_key": f"{version}/manifest.json", **{
            "manifest_" + k: v for k, v in identity(manifest_data).items()}}
        temporary = out / ".current.json.tmp"
        temporary.unlink(missing_ok=True)
        write_bytes(temporary, dumps(pointer))
        os.replace(temporary, out / "current.json")
        fsync_directory(out)
        return version, failures
    finally:
        if staging.exists():
            shutil.rmtree(staging, ignore_errors=True)


def _sync_tree(root):
    for directory, _, _ in os.walk(root, topdown=False):
        fsync_directory(directory)


def _verify_existing(target, staging):
    """An existing version is reused only when it holds exactly the same bytes."""
    mine = {p.relative_to(staging).as_posix() for p in staging.rglob("*") if p.is_file()
            and not any(part.startswith("._") or part == ".DS_Store" for part in p.relative_to(staging).parts)}
    theirs = {p.relative_to(target).as_posix() for p in target.rglob("*") if p.is_file()
              and not any(part.startswith("._") or part == ".DS_Store" for part in p.relative_to(target).parts)}
    require(mine == theirs, f"existing version {target.name} differs in its file set; refusing to rewrite")
    for relative in sorted(mine):
        if file_identity(staging / relative) != file_identity(target / relative):
            raise ResearchError(f"existing version {target.name} differs at {relative}; refusing to rewrite")


def verify_only(key_dirs, config, *, prefer_later=False):
    events, superseded, inputs = discover(key_dirs, config, prefer_later=prefer_later)
    return {"verify_version": 1, "inputs": inputs, "superseded": superseded,
            "checks": [check for event in events for check in event.checks]}


def read_current(out):
    pointer = read_json(Path(out) / "current.json")
    return pointer["version"]
