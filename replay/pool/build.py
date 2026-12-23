"""Build one event package from canonical windows, on a machine that holds them.

Runs the corpus runner's own preparation (materialize, context, fees, game state),
then `replay-event-file`. Workers never need any of these inputs.
"""

from __future__ import annotations

import dataclasses
import fcntl
import json
import os
import shutil
import subprocess
import sys
from contextlib import ExitStack
from functools import partial
from pathlib import Path

from archive.storage.base import ObjectMetadata
from archive.storage.local import LocalObjectStore
from replay import event_file
from replay.corpus import spec as specs
from replay.pool import package as packages
from replay.pool.wire import canonical, digest, hash_file

EVENT_FILE_SECONDS = 4 * 3600


def needs(groups):
    """(extra time points these strategies need kept, the groups that need them).

    Only time-shift controls and game timers keep cuts beyond the ordinary ones, so
    every other strategy shares one event file however its settings change.
    """
    found, special = set(), []
    for group in groups:
        policy = group["config"].get("policy") or {}
        own = {"shift:" + ns for control in policy.get("controls", ()) if control["kind"] == "time_shift"
               for ns in control["shift_ns"]}
        if "game" in policy:
            own.add("game:" + digest(canonical([group["factory"], policy["game"]])))
        if own:
            special.append({"factory": group["factory"], "config": group["config"]})
        found |= own
    return sorted(found), sorted(special, key=canonical)


def build_key(spec, event_file_binary):
    """Everything besides the event itself that decides a package's bytes."""
    def describe(binary):
        return subprocess.run([binary, "--describe"], capture_output=True, check=True, timeout=60).stdout
    produced = json.loads(describe(event_file_binary))
    if produced != {"event_file_version": event_file.EVENT_FILE_VERSION, "wire_version": event_file.WIRE_VERSION}:
        raise SystemExit(f"rebuild {event_file_binary}: it writes format {produced}")
    fees = dict(spec["fees"], template_catalog=Path(spec["fees"]["template_catalog"]).name,
                sources=sorted(hash_file(p)[0] for p in Path(spec["fees"]["sources"]).iterdir() if p.is_file()))
    runner = json.loads(Path(spec["runner_config"]).read_bytes())
    small = runner["limits"]["small"]
    return digest(canonical({
        "event_package_version": packages.VERSION, "event_file": produced, "fees": fees,
        "materializer": digest(describe(spec["materializer"])), "game_state": spec["game_state"],
        "context": "targeter_index" if "targeter_index" in spec else "universe",
        "runner": {"canonical_window_seconds": runner["canonical_window_seconds"], "authorities": runner["authorities"],
                   "max_entry_bytes": small["max_entry_bytes"], "max_queue_bytes": small["max_queue_bytes"]}}))


def held_events(spec):
    """The event inputs this spec can prepare. A Universe spec cannot list them; its jobs name none."""
    if "targeter_index" not in spec:
        return [""]
    from replay.targeter_index import TargeterIndex
    return sorted({e["input_sha256"] for e in TargeterIndex(spec["targeter_index"]).index["events"].values()})


class Builder:
    """What a worker started with `--build-from SPEC` offers the coordinator."""

    def __init__(self, spec_path, event_file_binary, settings_path, slots=1):
        spec = specs.load(spec_path)
        self.build_key, self.slots = build_key(spec, event_file_binary), slots
        self.events = held_events(spec)
        self.settings_path = Path(settings_path).resolve()
        self.settings_path.write_bytes(canonical({"spec": str(Path(spec_path).resolve()),
                                                  "event_file": str(Path(event_file_binary).resolve())}))


class RawWindows(LocalObjectStore):
    """Canonical windows whose large files are hashed once, not again for every event that overlaps them.

    Preparation asks for the identity of every raw file it needs, even when the prepared window
    is cached. This remembers the answer while the file's size and modification time stay the
    same. Reading a raw file still verifies its bytes, and receipts are always hashed again.
    """

    SMALL = 1 << 20

    def __init__(self, root, notes, **options):
        super().__init__(root, **options)
        self.notes = Path(notes)
        self.notes.mkdir(parents=True, exist_ok=True)

    def head(self, key):
        path = self._path_for(key)
        try:
            state = os.stat(path, follow_symlinks=False)
        except FileNotFoundError:
            return None
        if state.st_size <= self.SMALL:
            return super().head(key)
        stamp = [state.st_size, state.st_mtime_ns]
        with open(self.notes / digest(str(path).encode()), "a+b") as note:
            fcntl.flock(note, fcntl.LOCK_EX)   # builders that need one file wait for one hash
            note.seek(0)
            try:
                saved = json.loads(note.read())
                if saved["stamp"] == stamp:
                    kind, encoding = self._read_attributes(key)
                    return dataclasses.replace(ObjectMetadata(**saved["metadata"]), content_type=kind,
                                               content_encoding=encoding)
            except (ValueError, KeyError, TypeError):
                pass   # new or torn: hash the file
            found = super().head(key)
            if found is not None and found.byte_length == state.st_size:
                note.truncate(0)
                note.write(canonical({"stamp": stamp, "metadata": dataclasses.asdict(found)}))
            return found


def raw_windows(spec):
    options = {"store_id": "corpus-canonical"}
    if "derivative_cache" not in spec:
        return LocalObjectStore(spec["canonical_store"], **options)
    return RawWindows(spec["canonical_store"], Path(spec["derivative_cache"]["root"]) / "raw-hashes", **options)


def make_pipeline(spec, work):
    from archive.storage.factory import build_store
    from replay.corpus.pipeline import Pipeline
    from replay.jobs.bundle import ensure_bundle
    from replay.jobs.contracts import parse_runner_config
    from replay.jobs.stages import HistoryClient, prepare_stage, supervisor_config
    from replay.prepare_game_state import prepare_game_state
    raw = json.loads(Path(spec["runner_config"]).read_bytes())
    if "targeter_index" in spec:
        from replay.targeter_index import IndexedHistory, IndexedUniverse, TargeterIndex
        index = TargeterIndex(spec["targeter_index"])
        history, prepare = IndexedHistory(index), partial(prepare_stage, universe=IndexedUniverse(index))
        event_input = lambda bundle_id: index.event_entry(bundle_id)["input_sha256"]
    else:
        raw["universe_base_url"] = spec["universe_base_url"]
        history, prepare = HistoryClient(spec["universe_base_url"], timeout=120), prepare_stage
        event_input = lambda bundle_id: ""
    return Pipeline(spec, corpus_key="", config=parse_runner_config(json.dumps(raw, sort_keys=True).encode()),
                    canonical=raw_windows(spec), history=history,
                    game_store=build_store([work]) if spec["game_state"]["prepare"] else None, image_id=None,
                    ensure_bundle=ensure_bundle, prepare_stage=prepare, supervisor_config=supervisor_config,
                    prepare_game_state=prepare_game_state, run_bench=None), event_input


def build(pipeline, event_file_binary, document, work, output, *, event_input, key, runner=subprocess.run):
    """Write one verified package into the empty directory `output`; return its identity."""
    from replay.corpus.spec import substitute
    from replay.economic_sdk.retention import for_groups
    bundle_id, work, output = document["bundle_id"], Path(work), Path(output)
    if document["build_key"] != key or event_input(bundle_id) != document["event_input_sha256"]:
        raise ValueError("this builder's inputs are not the ones the job asks for")
    leases = ExitStack()
    try:
        event = pipeline.prepare_event(bundle_id, work, leases)
        run = pipeline.host_run_config(event.job_id, event.request, event.ready, event.snapshot, event.context, "event")
        # The empty group contributes the boundaries every strategy needs.
        special = [dict(g, config=event.resolve(substitute(g["config"], event.blocks))) for g in document["groups"]]
        transport = {**run["transport"], **for_groups(event.snapshot, [{"factory": "", "config": {}}, *special]),
                     "run_id": event_file.NEUTRAL_ID, "attempt_id": event_file.NEUTRAL_ID,
                     "groups": [event_file.NEUTRAL_ID]}
        config = work / "event-file.json"
        config.write_text(json.dumps(transport))
        runner([str(event_file_binary), str(config), str(output)], check=True, timeout=EVENT_FILE_SECONDS)
    finally:
        leases.close()
    (output / "context").mkdir()
    for name in ("context.json", "receipt.json"):
        shutil.copyfile(event.context / name, output / "context" / name)
    shutil.copytree(event.catalog, output / "fees" / event.catalog.name)
    game = None
    if event.game_path is not None:
        (output / "game_state").mkdir()
        shutil.copyfile(event.game_path, output / packages.GAME_PATH)
        game = {**event.game_state, "sha256": hash_file(event.game_path)[0]}
    return packages.commit(
        output, bundle_id=bundle_id, build_key=key, event_input_sha256=document["event_input_sha256"],
        needs=document["needs"], game_state=game, catalog_identity=event.catalog.name,
        snapshot_sha256=json.loads((event.context / "receipt.json").read_bytes())["snapshot_sha256"],
        blocks={name.removeprefix("@corpus:"): value for name, value in event.blocks.items()})


def main(settings, job, work, output):
    settings, document = json.loads(Path(settings).read_bytes()), json.loads(Path(job).read_bytes())
    spec = specs.load(settings["spec"])
    pipeline, event_input = make_pipeline(spec, Path(work))
    identity = build(pipeline, settings["event_file"], document, work, output, event_input=event_input,
                     key=build_key(spec, settings["event_file"]))
    packages.verify(output, identity)


if __name__ == "__main__":
    from replay.pool.code import exit_with_parent
    exit_with_parent()
    main(*sys.argv[1:])
