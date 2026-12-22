"""Rebuild a targeter bundle index from the prepared contexts of earlier replay results.

    python -m replay.pool.saved_contexts OUT RESULT [RESULT ...]

Each RESULT is one committed corpus result directory (`corpus_receipt.json` beside
`context/`). A prepared context keeps every selection record and the outcomes it was
derived from, so events whose Universe server or run archive is gone can still be
prepared again by current code. Retained results are only read.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

from replay.pool.wire import canonical, digest
from replay.supervisor import fsync_directory, write_bytes_durable
from replay.targeter_index import EVENT_FILE_VERSION, INDEX_VERSION, canonical_bytes


def event_document(result):
    """(event id, bundle id, bundle body, contexts) from one result, checked against its receipt."""
    result = Path(result)
    receipt = json.loads((result / "corpus_receipt.json").read_bytes())
    raw = (result / "context/context.json").read_bytes()
    listed = next(row for row in receipt["files"] if row["path"] == "context/context.json")
    if digest(raw) != listed["sha256"]:
        raise ValueError(f"{result}: saved context does not match its receipt")
    saved = json.loads(raw)
    bundle_id, outcomes = saved["config"]["bundle_id"], saved["outcomes"]
    providers = {row["provider"] for row in saved["evidence"]} | {outcomes.get("provider")}
    if receipt["bundle_id"] != bundle_id or providers != {"universe"} or "document" not in outcomes:
        raise ValueError(f"{result}: the saved evidence is not a complete Universe record")
    contexts, history, selections = {}, [], {}
    for row in saved["evidence"]:
        record = {k: v for k, v in row["detail"].items() if k != "context"}
        name = digest(canonical(row["detail"]["context"]))
        contexts[name] = row["detail"]["context"]
        history.append(record)
        selections[record["run_id"]] = {**record, "context_sha256": name}
    history.sort(key=lambda r: (r["generated_at"], r["run_id"]))
    if not history or any(r["retirement"] is None for r in history):
        raise ValueError(f"{result}: the bundle was not retired")
    return outcomes["document"]["event_id"], bundle_id, {
        "history": history, "selections": selections, "outcomes": outcomes["document"]}, contexts


def build(out, results, log=print):
    out = Path(out)
    (out / "events").mkdir(parents=True)   # never over an existing index
    events, failures = {}, []
    for result in sorted(map(Path, results)):
        try:
            event_id, bundle_id, body, contexts = event_document(result)
        except (OSError, ValueError, KeyError, StopIteration) as error:
            failures.append({"run_id": "", "reason": f"{result.name}: {type(error).__name__}: {error}"})
            continue
        event = events.setdefault(event_id, {"contexts": {}, "bundles": {}})
        if bundle_id in event["bundles"]:
            raise SystemExit(f"{bundle_id} appears in two results; name one of them")
        event["bundles"][bundle_id] = body
        event["contexts"].update(contexts)
    index = {"version": INDEX_VERSION, "code_revision": "saved-contexts", "archive": {"store_id": None}, "runs": [],
             "events": {}, "bundles": {}, "failures": failures}
    for event_id, event in sorted(events.items()):
        inputs = digest(canonical_bytes({"saved_contexts": 1, "event_id": event_id, "bundles": event["bundles"]}))
        data = canonical_bytes({"version": EVENT_FILE_VERSION, "event_id": event_id, "input_sha256": inputs, **event})
        name = f"events/{event_id.replace(':', '_')}.{inputs[:16]}.json"
        write_bytes_durable(out / name, data)
        index["events"][event_id] = {"file": name, "file_sha256": digest(data), "input_sha256": inputs}
        index["bundles"].update({b: {"event_id": event_id, "retired": True} for b in event["bundles"]})
    fsync_directory(out / "events")
    write_bytes_durable(out / "index.json", canonical_bytes(index))
    fsync_directory(out)
    log(f"{len(index['bundles'])} bundles from {len(index['events'])} events; {len(failures)} not usable")
    return index


if __name__ == "__main__":
    if len(sys.argv) < 3:
        sys.exit(__doc__)
    build(sys.argv[1], sys.argv[2:])
