"""Run one strategy straight from an event file: no Redis, publisher or derivatives.

Contract: docs/specs/EVENT_FILES_V1.md. `replay-event-file` writes the file through
the same publisher as Redis, so a strategy sees the same cuts and writes the same
bytes. A finished run is a version 2 `run.json` with its own `SUCCESS.json`;
`supervisor.read_success` recognizes it, so package readers work unchanged.
"""

from __future__ import annotations

import json
import os
import re
from pathlib import Path

from encoder import LogicalIdentity, StoredIdentity, decode_lines, stored_identity_of
from replay import supervisor
from replay.preparation import sha
from replay.strategies import load_entrypoint
from replay.strategy_sdk import stream_sections
from replay.streams.protocol import Decoder, decode, freeze, obj, require, uint

EVENT_FILE_VERSION, WIRE_VERSION = 1, "4"
NEUTRAL_ID = "event-file"
STREAM_NAME, RECEIPT_NAME = "stream.ndjson.zst", "stream_receipt.json"
MAX_RECEIPT_BYTES = 16 * 1024 * 1024
TRANSPORT_FIELDS = ("start_ns", "end_ns", "lower_bound", "plans", "groups",
                    "retain_boundaries_ns", "retain_shift_offsets_ns")


def _count(value):
    require(type(value) is int and value > 0, "event file count")
    return value


def read_receipt(directory):
    """The closed stream receipt. An old or newer format fails here, by name."""
    with (Path(directory) / RECEIPT_NAME).open("rb") as stream:
        receipt = decode(stream.read(MAX_RECEIPT_BYTES + 1), MAX_RECEIPT_BYTES)
    require(type(receipt) is dict, "event file receipt")
    require(receipt.get("event_file_version") == EVENT_FILE_VERSION and receipt.get("wire_version") == WIRE_VERSION,
            f"event file format {receipt.get('event_file_version')}/wire {receipt.get('wire_version')} is not "
            f"{EVENT_FILE_VERSION}/wire {WIRE_VERSION}: rebuild the event file")
    obj(receipt, "event_file_version wire_version identity initial entries logical stored compression")
    require(receipt["identity"] == NEUTRAL_ID, "event file identity")
    logical = obj(receipt["logical"], "sha256 byte_length line_count")
    stored = obj(receipt["stored"], "sha256 byte_length")
    sha(logical["sha256"]), sha(stored["sha256"]), _count(logical["byte_length"]), _count(stored["byte_length"])
    require(_count(receipt["entries"]) * 3 == logical["line_count"], "event file line count")
    return receipt


def _identities(receipt):
    return LogicalIdentity(**receipt["logical"]), StoredIdentity(**receipt["stored"])


def verify_stored(directory, receipt=None):
    """Hash the file on disk against its receipt, without decoding."""
    receipt = receipt or read_receipt(directory)
    with (Path(directory) / STREAM_NAME).open("rb") as stream:
        require(stored_identity_of(stream) == _identities(receipt)[1], "event file SHA-256 mismatch")
    return receipt


def entries(directory, receipt):
    """Yield each entry's fields. Provisional until exhausted: identities are checked at the end."""
    logical, stored = _identities(receipt)
    limit = uint(receipt["initial"]["max_entry_bytes"])
    with (Path(directory) / STREAM_NAME).open("rb") as stream:
        lines = decode_lines(stream, expected_logical=logical, expected_stored=stored, max_line_bytes=limit)
        for record in lines:
            fields = {b"record": record}
            for name in (b"events", b"deps"):
                value = next(lines, None)
                require(value is not None, "event file entry")
                if value != b"null":
                    fields[name] = value
            yield fields


def cuts(directory, receipt, limit, sections):
    """Yield every decoded cut. Provisional until exhausted."""
    decoder = Decoder(NEUTRAL_ID, NEUTRAL_ID, receipt["initial"], limit, sections=sections)
    for fields in entries(directory, receipt):
        yield decoder.apply(fields)
    decoder.finish()


def run_config(receipt, group, factory, revision, config):
    """The version 2 run document: machine-independent, so its identity is too."""
    initial = receipt["initial"]
    return {
        "version": 2,
        "event_file": {"logical_sha256": receipt["logical"]["sha256"], "entries": receipt["entries"]},
        "transport": {"run_id": NEUTRAL_ID, "inputs": initial["pins"],
                      **{name: initial[name] for name in TRANSPORT_FIELDS},
                      "max_entry_bytes": uint(initial["max_entry_bytes"]),
                      "max_queue_bytes": uint(initial["max_queue_bytes"])},
        "strategies": {group: {"factory": factory, "revision": revision, "config": config}},
    }


def validate(config):
    obj(config, "version event_file transport strategies")
    require(type(config["version"]) is int and config["version"] == 2, "run version")
    obj(config["event_file"], "logical_sha256 entries")
    sha(config["event_file"]["logical_sha256"])
    _count(config["event_file"]["entries"])
    transport = obj(config["transport"], "run_id inputs max_entry_bytes max_queue_bytes " + " ".join(TRANSPORT_FIELDS))
    require(transport["run_id"] == NEUTRAL_ID and transport["groups"] == [NEUTRAL_ID], "event file identity")
    require(type(config["strategies"]) is dict and len(config["strategies"]) == 1, "one strategy per run")
    (group, spec), = config["strategies"].items()
    require(re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}", group) is not None, "group name")
    obj(spec, "factory revision config")
    # Same closed initial-record validation as a supervisor run.
    expected = supervisor.initial(config)
    Decoder(NEUTRAL_ID, NEUTRAL_ID, expected, transport["max_entry_bytes"]).apply(json.dumps({
        "version": WIRE_VERSION, "run_id": NEUTRAL_ID, "attempt_id": NEUTRAL_ID, "sequence": "0",
        "kind": "initial", "body": expected}).encode())
    return config


def _evidence(config, terminal):
    digest = supervisor.identity(config)
    (group,), attempt = config["strategies"], digest[:32]
    return group, attempt, {
        "complete": {"version": 1, "identity": digest, "attempt": attempt, "group": group, "terminal": terminal},
        "success": {"version": 2, "identity": digest, "attempt": attempt, "terminal": terminal,
                    "outputs": {group: f"{attempt}/{group}/output"}},
    }


def run(directory, run_root, *, group, factory, revision, config):
    """Replay one event file through one strategy into a new run directory; return SUCCESS.

    `SUCCESS.json` is written last, after the strategy's own reader, the terminal
    book digest and the whole file's identities have all passed.
    """
    receipt, run_root = read_receipt(directory), Path(run_root)
    document = validate(run_config(receipt, group, factory, revision, config))
    require(supervisor.initial(document) == receipt["initial"], "event file initial binding")
    group, attempt, evidence = _evidence(document, receipt["entries"])
    participant = run_root / attempt / group
    (participant / "output").mkdir(parents=True)
    supervisor.write_json_durable(run_root / "run.json", document)
    strategy = load_entrypoint(factory)(freeze({
        "run_id": NEUTRAL_ID, "attempt_id": attempt, "group": group, "identity": supervisor.identity(document),
        "config": config, "output_directory": str(participant / "output")}))
    from replay import cut_file   # it reads this module
    terminal = None
    for cut in cut_file.cuts(directory, receipt, document["transport"]["max_entry_bytes"],
                             stream_sections(document["strategies"][group])):
        strategy(cut)
        if cut.kind == "terminal":
            strategy.finish()
            terminal = cut.sequence + 1
    require(terminal == receipt["entries"], "event file terminal")
    supervisor.write_json_durable(participant / "complete.json", evidence["complete"])
    supervisor.write_json_durable(run_root / "SUCCESS.json", evidence["success"])
    return evidence["success"]


def read_success(root):
    """Independent closed reader for a version 2 run; same result shape as the supervisor's."""
    root = Path(root)
    config = validate(supervisor.read(root / "run.json"))
    group, attempt, evidence = _evidence(config, config["event_file"]["entries"])
    success = supervisor.read(root / "SUCCESS.json")
    require(success == evidence["success"], "event file run completion")
    output = root / attempt / group / "output"
    require(output.is_dir() and not output.is_symlink(), "event file run output")
    require(supervisor.read(root / attempt / group / "complete.json") == evidence["complete"], "participant identity")
    # macOS writes ._ files beside every file on exFAT.
    require(sorted(n for n in os.listdir(root) if not n.startswith("._")) == sorted([attempt, "SUCCESS.json", "run.json"]), "event file run layout")
    return success
