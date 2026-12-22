"""python -m replay.corpus {run,status,verify} SPEC

run     replay every retired bundle (oldest first) through every spec group, resumably
status  ledger totals for this spec's corpus key
verify  re-hash every committed result against its corpus receipt

A spec naming `targeter_index` gives every bundle its own corpus key, which also
binds its event's input hash; status and verify then cover the index's bundles.
"""

from __future__ import annotations

import argparse
import hashlib
import importlib
import json
import random
import subprocess
import sys
from functools import partial
from pathlib import Path

from replay import semantics
from replay.corpus import results, spec as specs
from replay.corpus.ledger import Ledger
from replay.strategies import canonical_reference


def _sha(data):
    return hashlib.sha256(data).hexdigest()


def corpus_key(spec, *, materializer_describe):
    """Declared output semantics; a different key is a separate corpus run."""
    strategies = {}
    for group in spec["groups"]:
        original = group["factory"]
        reference = canonical_reference(original)
        module = importlib.import_module(reference.split(":", 1)[0])
        version = getattr(module, "STRATEGY_VERSION", None)
        if type(version) is not int:
            raise ValueError(f"factory {original!r} (canonical {reference!r}) requires an integer STRATEGY_VERSION")
        strategies[group["name"]] = [reference, version]
    identity = {"corpus_key_version": 2, "strategies": strategies,
                "replay_semantics": semantics.REPLAY_SEMANTICS_VERSION,
                "materializer": _sha(materializer_describe), "groups": spec["groups"],
                "game_state": spec["game_state"]}
    if "targeter_index" in spec:
        # The path is not identity. What an event was derived from is, per bundle: event_key.
        identity["bundle_context"] = "targeter_index"
    return _sha(json.dumps(identity, sort_keys=True, separators=(",", ":")).encode())


def event_key(key, input_sha256):
    """The corpus key of one indexed event's bundles.

    A rebuilt index changes only the keys of events whose inputs changed, so
    every other event keeps its committed results.
    """
    return _sha(json.dumps({"corpus_key": key, "event_input_sha256": input_sha256},
                           sort_keys=True, separators=(",", ":")).encode())


def _context(spec, allow_dirty):
    from replay.bench.docker import git_source
    commit, dirty = git_source(spec["image"]["build_context"])
    if dirty and not allow_dirty:
        raise SystemExit("image build context has uncommitted changes; commit them or pass --allow-dirty")
    describe = subprocess.run([spec["materializer"], "--describe"], capture_output=True, check=True).stdout
    raw = json.loads(Path(spec["runner_config"]).read_bytes())
    if "universe_base_url" in spec:
        raw["universe_base_url"] = spec["universe_base_url"]
    runner_config = json.dumps(raw, sort_keys=True).encode()
    key = corpus_key(spec, materializer_describe=describe)
    return key, runner_config, {"commit": commit, "dirty": dirty}


def main(argv=None):
    try:
        return _main(argv)
    except KeyboardInterrupt as interrupt:
        # Ctrl-C or `docker kill --signal=INT`: the bench has already cleaned up. The bundle's
        # ledger row stays `running` and nothing was committed, so the next run redoes it.
        bundle = getattr(interrupt, "bundle_id", None)
        print("interrupted" + (f" while running bundle {bundle}; it is left 'running' and will be redone"
                               " on the next run" if bundle else "; no bundle was running"),
              file=sys.stderr, flush=True)
        return 130


def _main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=("run", "status", "verify"))
    parser.add_argument("spec", type=Path)
    parser.add_argument("--limit", type=int, help="process at most N pending bundles")
    parser.add_argument("--bundle", action="append", default=[], help="only these bundle ids (repeatable)")
    parser.add_argument("--deep", action="store_true", help="verify with the original readers in the recorded image")
    parser.add_argument("--sample", type=int, help="deep-audit N randomly selected committed results")
    parser.add_argument("--seed", type=int, default=0, help="deterministic deep-audit sample seed (default: 0)")
    parser.add_argument("--retry-failed", action="store_true")
    parser.add_argument("--allow-dirty", action="store_true")
    parser.add_argument("--refresh-bundles", action="store_true",
                        help="re-list retired bundles from Universe instead of the cached list")
    args = parser.parse_args(argv)
    if args.deep and args.command != "verify" or args.sample is not None and not args.deep:
        parser.error("--deep and --sample require verify --deep")
    if args.sample is not None and (args.sample < 1 or args.bundle):
        parser.error("--sample must be positive and cannot be combined with --bundle")
    spec = specs.load(args.spec, read_only=args.deep)
    key, runner_config, source = _context(spec, args.allow_dirty)
    root, index, bundle_key, indexed = Path(spec["results_root"]) / key[:16], None, None, None
    if "targeter_index" in spec:
        from replay.targeter_index import TargeterIndex
        index = TargeterIndex(spec["targeter_index"])

        def bundle_key(bundle_id):
            return event_key(key, index.event_entry(bundle_id)["input_sha256"])
        absent = [b for b in args.bundle if b not in index.index["bundles"]]
        if absent:
            raise SystemExit(f"bundles absent from the targeter index: {', '.join(absent)}")
        indexed = {b: Path(spec["results_root"]) / bundle_key(b)[:16] / b for b in sorted(index.index["bundles"])}
        print(f"targeter index: {len(indexed)} bundles, {len(index.index['failures'])} recorded build failures")
    if args.deep:
        return verify_deep(root, spec, bundles=args.bundle, sample=args.sample, seed=args.seed, directories=indexed)
    ledger = Ledger(spec["ledger"])
    print("corpus key", key)
    if args.command == "status":
        print(json.dumps(_summary(ledger, key, indexed, bundle_key), indent=1))
        return 0
    if args.command == "verify":
        bad, good = [], 0
        for directory in _directories(root, indexed):
            try:
                results.verify(directory)
                good += 1
            except Exception as error:
                bad.append((directory.name, str(error)))
        print(f"verified {good}, failed {len(bad)}")
        for name, error in bad:
            print("  ", name, error)
        return 1 if bad else 0

    ledger.record_source(key, source)

    from archive.storage.factory import build_store
    from archive.storage.local import LocalObjectStore
    from replay.bench.docker import run_bench
    from replay.corpus.pipeline import Pipeline, indexed_retired_bundles, retired_bundles, run_corpus
    from replay.jobs.bundle import ensure_bundle
    from replay.jobs.contracts import parse_runner_config
    from replay.jobs.stages import HistoryClient, prepare_stage, supervisor_config
    from replay.prepare_game_state import prepare_game_state

    config = parse_runner_config(runner_config)
    game_store = None
    if spec["game_state"]["prepare"]:
        Path(spec["work_root"]).mkdir(parents=True, exist_ok=True)
        game_store = build_store([Path(spec["work_root"])])
    cache = Path(spec["ledger"]).with_name("retired-bundles.json")
    if args.bundle:
        bundles = args.bundle
    elif index is not None:
        bundles = indexed_retired_bundles(index)   # a local read; a cached list could outlive its index
    elif cache.exists() and not args.refresh_bundles:
        bundles = json.loads(cache.read_bytes())
    else:
        # Listing pages through the whole selection history (minutes on the small
        # Universe server); the retired set is fixed while capture is off.
        bundles = retired_bundles(spec["universe_base_url"])
        cache.write_text(json.dumps(bundles, indent=1))
    if spec["bundles"]["only"] is not None:
        bundles = [b for b in bundles if b in set(spec["bundles"]["only"])]
    bundles = [b for b in bundles if b not in set(spec["bundles"]["exclude"] or ())]
    if args.limit is not None:
        pending = [b for b in bundles if (row := ledger.state(bundle_key(b) if bundle_key else key, b)) is None
                   or row["state"] == "running" or (row["state"] == "failed" and args.retry_failed)]
        bundles = pending[:args.limit]
    if index is None:
        history = HistoryClient(spec["universe_base_url"], timeout=120)
    else:
        from replay.targeter_index import IndexedHistory, IndexedUniverse
        # One reader for keys, history and preparation: a rebuild mid-run cannot mix indexes.
        history, prepare_stage = IndexedHistory(index), partial(prepare_stage, universe=IndexedUniverse(index))
    pipeline = Pipeline(spec, corpus_key=key, config=config,
                        canonical=LocalObjectStore(spec["canonical_store"], store_id="corpus-canonical"),
                        history=history, game_store=game_store,
                        image_id=ledger.get_meta("image_id:" + key), ensure_bundle=ensure_bundle,
                        prepare_stage=prepare_stage, supervisor_config=supervisor_config,
                        prepare_game_state=prepare_game_state, run_bench=run_bench, bundle_key=bundle_key)
    print(f"{len(bundles)} bundles selected")
    processed, skipped = run_corpus(pipeline, ledger, bundles, retry_failed=args.retry_failed,
                                    log=lambda m: print(m, flush=True))
    print(f"processed {processed}, skipped {skipped}")
    print(json.dumps(_summary(ledger, key, indexed, bundle_key), indent=1))
    return 0


def _summary(ledger, key, indexed, bundle_key):
    """Ledger totals under this spec's key, or under each indexed bundle's own key."""
    if indexed is None:
        return ledger.summary(key)
    totals = {}
    for bundle_id in indexed:
        for state, row in ledger.summary(bundle_key(bundle_id), bundle_id).items():
            total = totals.setdefault(state, {"bundles": 0, "seconds": 0.0})
            for name in total:
                total[name] += row[name]
    return totals


def _directories(root, indexed):
    if indexed is not None:
        return [p for p in indexed.values() if p.is_dir()]
    return sorted(p for p in root.iterdir() if p.is_dir()) if root.exists() else []


def verify_deep(root, spec, *, bundles=(), sample=None, seed=0, auditor=None, directories=None):
    """Rehash first; isolate and report every selected bundle, including missing inputs."""
    from replay.corpus.deep import MissingPrerequisite, audit
    auditor = auditor or audit
    committed = {p.name: p for p in _directories(root, directories) if (p / results.RECEIPT).is_file()}
    selected = sorted(set(bundles)) if bundles else sorted(committed)
    if sample is not None:
        selected = sorted(random.Random(seed).sample(selected, min(sample, len(selected))))
    good = bad = missing = 0
    for name in selected:
        try:
            directory = committed.get(name)
            if directory is None:
                raise FileNotFoundError("committed result not found")
            results.verify(directory)
            reports = auditor(directory, spec)
            for report in reports:
                print(name, "deep:", report["group"], report["status"], report.get("error", ""))
            if any(r["status"] == "FAIL" for r in reports):
                bad += 1
            else:
                good += 1
        except MissingPrerequisite as error:
            missing += 1
            print(name, error)
        except Exception as error:
            bad += 1
            print(name, "deep: FAIL", type(error).__name__, str(error))
    print(f"deep verified {good}, failed {bad}, missing prerequisites {missing}")
    # Missing inputs mean an incomplete audit, not a failure of the result.
    return 1 if bad else 2 if missing else 0


if __name__ == "__main__":
    sys.exit(main())
