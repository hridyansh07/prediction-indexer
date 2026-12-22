"""Freeze one evaluation and hand its pool results to the evaluator (HEDGED_MAKER_V1 §6).

    python -m replay.strategies.hedged_maker.protocol roster  --split F --spec F --out F
    python -m replay.strategies.hedged_maker.protocol freeze  --split F --spec F --packages COPY --out DIR
    python -m replay.strategies.hedged_maker.protocol results --split F --protocol F --block B --copy COPY --out DIR

Snapshot hashes exist only once the event packages are built, and every run carries the
protocol's hash. So the packages are built first, by a light strategy over the ``roster``
spec. ``freeze`` reads a ``replay.pool fetch`` copy of that submission and writes the
protocol and one ready spec per block. ``results`` checks a fetched hedged maker
submission against the protocol and writes the evaluator's --results and --snapshots.
"""

import argparse
import hashlib
import json
import shutil
from pathlib import Path

from replay.economic_sdk.bounds import MAX_METADATA
from replay.pool import code as codes, package as packages
from replay.pool.job import RESULT, job_id, read_result, result_files
from replay.preparation import encoded, load_snapshot
from replay.streams.protocol import decode, obj, require
from replay.supervisor import write_bytes_durable

from .contract import RUNS, STRATEGY, run_name, strategy_config
from .evaluate import BLOCKS, THRESHOLDS, load_split
from .output import MANIFEST, ROWS

FACTORY = "replay.strategies.hedged_maker:build"
PIN = "protocol_sha256"
GROUP = ("name", "factory", "reader", "config")
FIELDS = ("version strategy strategy_version semantics_version code_commit code_sha256 split_sha256 "
          "thresholds_sha256 build_key group snapshots packages intervals")


def load_roster(path, **pin):
    """({event_id: Game}, {bundle_id: event_id}) of the two evaluated blocks."""
    games = {e: g for e, g in load_split(path, **pin).items() if g.block in BLOCKS}
    split = json.loads(Path(path).read_bytes())
    return games, {row["bundle"]: row["event"] for block in BLOCKS for row in split[block]}


def maker_group(spec):
    """The spec's one hedged maker group as the pool submits it, without the protocol hash."""
    found = [g for g in spec["groups"] if g["factory"] == FACTORY]
    require(len(found) == 1, "the spec needs exactly one hedged maker group")
    group = {name: found[0][name] for name in GROUP}
    group["config"] = {k: v for k, v in group["config"].items() if k != PIN}
    # Every other token must already hold its real value.
    strategy_config({**group["config"], PIN: "0" * 64, "snapshot_sha256": "0" * 64})
    require(group["config"]["snapshot_directory"] == "{context}"
            and group["config"]["snapshot_sha256"] == "{snapshot_sha256}", "the snapshot must stay a pool token")
    return group


def with_bundles(spec, bundles):
    return {**spec, "bundles": {"only": sorted(bundles), "exclude": None}}


def _copy(copy):
    """The jobs of one ``replay.pool fetch`` directory."""
    return json.loads((Path(copy) / "submission.json").read_bytes())


def read_packages(copy):
    """{bundle_id: (package identity, manifest, verified snapshot)} from a fetched submission."""
    copy, found = Path(copy), {}
    for row in _copy(copy):
        bundle, identity = row["bundle_id"], row["package"]
        require(bundle not in found or found[bundle][0] == identity, f"{bundle}: more than one event package")
        if bundle in found or not (copy / "events" / identity / packages.MANIFEST).is_file():
            continue   # no finished job: ``fetch`` copied nothing, and the roster check names it
        root = copy / "events" / identity
        manifest = packages.parse((root / packages.MANIFEST).read_bytes(), identity)
        require(manifest["bundle_id"] == bundle, f"{bundle}: another bundle's event package")
        found[bundle] = identity, manifest, load_snapshot(root / "context",
                                                          expected_sha256=manifest["snapshot_sha256"])
    return found


def document(built, bundles, group, *, split_sha256, versions, code):
    """The protocol of a complete roster. ``built`` is ``read_packages`` output."""
    missing = sorted(bundles.keys() - built.keys())
    require(not missing, f"{len(missing)} games have no event package: {', '.join(missing[:5])}")
    require(built.keys() == bundles.keys(), "packages outside the roster")
    keys = {manifest["build_key"] for _, manifest, _ in built.values()}
    require(len(keys) == 1, "the event packages come from different builds")
    snapshots, identities, intervals = {}, {}, {}
    for bundle, (identity, manifest, snapshot) in built.items():
        event = bundles[bundle]
        outcomes = (snapshot.get("outcomes") or {}).get("document") or {}
        require(outcomes.get("event_id") == event, f"{bundle}: its snapshot is not the split's event")
        snapshots[event], identities[event] = manifest["snapshot_sha256"], identity
        intervals[event] = [snapshot["config"]["start_ns"], snapshot["config"]["end_ns"]]
    return dict(version=1, strategy=STRATEGY, strategy_version=versions[0], semantics_version=versions[1],
                code_commit=code[0], code_sha256=code[1], split_sha256=split_sha256,
                thresholds_sha256=THRESHOLDS.sha256, build_key=keys.pop(), group=group, snapshots=snapshots,
                packages=identities, intervals=intervals)


def freeze(spec, copy, games, bundles, out, *, split_sha256, versions, code):
    """Write protocol.json and spec-<block>.json into a new directory; return the protocol hash."""
    value = document(read_packages(copy), bundles, maker_group(spec), split_sha256=split_sha256,
                     versions=versions, code=code)
    payload = encoded(value) + b"\n"
    require(len(payload) <= MAX_METADATA, "protocol budget")
    pin, out = hashlib.sha256(payload).hexdigest(), Path(out)
    out.mkdir(parents=True)
    write_bytes_durable(out / "protocol.json", payload)
    groups = [{**g, "config": {**g["config"], PIN: pin}} if g["factory"] == FACTORY else g for g in spec["groups"]]
    for block in BLOCKS:
        chosen = with_bundles({**spec, "groups": groups}, [b for b, e in bundles.items() if games[e].block == block])
        write_bytes_durable(out / f"spec-{block}.json", json.dumps(chosen, indent=2).encode() + b"\n")
    return pin


def read_protocol(path):
    payload = Path(path).read_bytes()
    value = obj(decode(payload, MAX_METADATA), FIELDS)
    require(payload == encoded(value) + b"\n", "canonical protocol bytes")
    return value, hashlib.sha256(payload).hexdigest()


def collect(protocol, pin, copy, games, bundles, block, out):
    """Write out/results and out/snapshots.json for one whole block; return the number of games.

    Every job must have run the frozen group, package and code. The evaluator checks the
    rest: roster, protocol bytes, money.
    """
    copy, out = Path(copy).resolve(), Path(out)
    group = {**protocol["group"], "config": {**protocol["group"]["config"], PIN: pin}}
    wanted = {b for b, e in bundles.items() if games[e].block == block}
    rows = [r for r in _copy(copy) if r["bundle_id"] in wanted and r["document"]["group"]["factory"] == FACTORY]
    require(len({r["bundle_id"] for r in rows}) == len(rows), "more than one hedged maker job per game")
    unfinished = sorted(wanted - {r["bundle_id"] for r in rows if r["state"] == "done"})
    require(not unfinished, f"{len(unfinished)} games have no finished result: {', '.join(unfinished[:5])}")
    checked, places = [], {}
    for row in rows:
        bundle, job = row["bundle_id"], row["document"]
        event, root = bundles[bundle], copy / "results" / bundle / row["name"]
        require(job_id(job) == row["job"] and job["bundle_id"] == bundle and job["group"] == group,
                f"{bundle}: the job is not the frozen configuration")
        require((job["strategy_version"], job["semantics_version"])
                == (protocol["strategy_version"], protocol["semantics_version"]), f"{bundle}: other versions")
        require(row["code"] == protocol["code_sha256"], f"{bundle}: the job ran other code")
        require(job["package"] == protocol["packages"][event], f"{bundle}: the job read another event package")
        require(hashlib.sha256((root / RESULT).read_bytes()).hexdigest() == row["result"], f"{bundle}: result identity")
        result = read_result(root, job)
        require(result_files(root) == result["files"], f"{bundle}: the copy is damaged, fetch it again")
        success = json.loads((root / "run/SUCCESS.json").read_bytes())
        checked.append((bundle, root / "run" / success["outputs"][row["name"]]))
        places[event] = str(copy / "events" / job["package"] / "context")
    out.mkdir(parents=True)
    for bundle, output in checked:
        for run in RUNS:
            target = out / "results" / bundle / run_name(*run)
            target.mkdir(parents=True)
            for name in (MANIFEST, ROWS + ".zst"):
                shutil.copyfile(output / run_name(*run) / name, target / name)
    write_bytes_durable(out / "snapshots.json", encoded(places) + b"\n")
    return len(checked)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    for name, options in (("roster", "split spec out"), ("freeze", "split spec packages out"),
                          ("results", "split protocol copy out")):
        command = commands.add_parser(name)
        for option in options.split():
            command.add_argument("--" + option, required=True, type=Path)
        if name == "results":
            command.add_argument("--block", required=True, choices=BLOCKS)
    args = parser.parse_args(argv)
    games, bundles = load_roster(args.split)
    if args.command == "results":
        protocol, pin = read_protocol(args.protocol)
        print(f"{collect(protocol, pin, args.copy, games, bundles, args.block, args.out)} games in {args.out}")
        return
    spec = json.loads(args.spec.read_bytes())
    if args.command == "roster":
        with args.out.open("x") as stream:
            stream.write(json.dumps(with_bundles(spec, bundles), indent=2) + "\n")
        print(f"{len(bundles)} games in {args.out}")
        return
    from replay.semantics import REPLAY_SEMANTICS_VERSION
    from replay.strategies.hedged_maker import STRATEGY_VERSION
    data, commit = codes.archive(Path(__file__).resolve().parents[3])
    print(PIN, freeze(spec, args.packages, games, bundles, args.out, split_sha256=THRESHOLDS.split_sha256,
                      versions=(STRATEGY_VERSION, REPLAY_SEMANTICS_VERSION),
                      code=(commit, hashlib.sha256(data).hexdigest())))


if __name__ == "__main__":
    main()
