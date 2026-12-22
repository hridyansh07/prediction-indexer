"""Build, check or fake the browser report of the hedged maker strategy.

    python -m replay.maker_report build --split SPLIT --results TREE --protocol FILE \
        --snapshots FILE [--evaluation FILE ...] [--locked-protocol SHA] --out DIR
    python -m replay.maker_report synthetic --out DIR
    python -m replay.maker_report verify DIR

``build`` takes the evaluator's own inputs. ``--evaluation`` is the evaluator's output, one
file per block. Without it the block shows as not evaluated. Held-out games need both
their evaluation and the locked protocol hash.
"""

import argparse
import sys
from itertools import groupby
from pathlib import Path

from replay.economic_sdk.bounds import MAX_METADATA
from replay.preparation import load_snapshot, sha
from replay.strategies.hedged_maker.evaluate import check_protocol, load_split
from replay.strategies.hedged_maker.output import MANIFEST, read_manifest
from replay.streams.protocol import decode, require

from .collect import Event, read_run
from .export import Report, verify

MAX_EVALUATION = 64 * 1024 * 1024


def names(split):
    """{event_id: "Away v Home"} from the roster, when it names both sides."""
    value = decode(Path(split).read_bytes(), MAX_METADATA)
    rows = [row for block in ("development", "held_out") for row in value[block]]
    return {row["event"]: " v ".join(row["parts"]) for row in rows
            if len(row["parts"]) == 2 and all(type(p) is str for p in row["parts"])}


def build(args):
    games, protocol = load_split(args.split), args.protocol.read_bytes()
    found = [(read_manifest(path.parent), path.parent) for path in args.results.resolve().rglob(MANIFEST)]
    require(found, "no results")
    pins = {m["protocol_sha256"] for m, _ in found}
    require(len(pins) == 1, "results bind more than one protocol")
    unknown = {m["event_id"] for m, _ in found} - games.keys()
    require(not unknown, "games not in the split")
    evaluations = [decode(path.read_bytes(), MAX_EVALUATION) for path in args.evaluation]
    # The evaluator's own access rule, before any row is opened.
    for block in sorted({games[m["event_id"]].block for m, _ in found}):
        pinned = check_protocol(protocol, *pins, args.locked_protocol, block)
        require(block == "development" or any(e.get("block") == block for e in evaluations),
                "held-out games need their evaluation")
    places = decode(args.snapshots.read_bytes(), MAX_METADATA)
    report = Report(args.out, games, dict(kind=args.source, label=args.label, note=args.note),
                    labels=names(args.split))
    found.sort(key=lambda item: (item[0]["event_id"], str(item[1])))
    for event_id, rows in groupby(found, key=lambda item: item[0]["event_id"]):
        event = Event(event_id, load_snapshot(places[event_id], expected_sha256=sha(pinned["snapshots"][event_id])))
        runs = {}
        for manifest, root in rows:
            key = manifest["direction"], manifest["scenario"], (int(manifest["maker_ns"]), int(manifest["hedge_ns"]))
            require(key not in runs, "duplicate run")
            runs[key] = read_run(root, event, *pins)
        report.add(event, runs)
        print(event_id, file=sys.stderr)
    return report.finish(evaluations)


def main(argv=None):
    parser = argparse.ArgumentParser(prog="python -m replay.maker_report", description=__doc__.splitlines()[0])
    commands = parser.add_subparsers(dest="command", required=True)
    make = commands.add_parser("build", help="export verified results")
    for name in ("split", "results", "protocol", "snapshots", "out"):
        make.add_argument("--" + name, required=True, type=Path)
    make.add_argument("--evaluation", type=Path, action="append", default=[], help="evaluator output, one per block")
    make.add_argument("--locked-protocol", help="required to open held-out games")
    make.add_argument("--source", choices=("replay", "bench"), default="replay")
    make.add_argument("--label", default="Replay results")
    make.add_argument("--note", default="")
    fake = commands.add_parser("synthetic", help="write a report of invented games")
    fake.add_argument("--out", required=True, type=Path)
    fake.add_argument("--games", type=int, nargs=2, default=(31, 42), metavar=("DEVELOPMENT", "HELD_OUT"))
    fake.add_argument("--keep-results", type=Path, help="also keep the invented strategy output here")
    check = commands.add_parser("verify", help="check a finished report against its manifest")
    check.add_argument("directory", type=Path)
    args = parser.parse_args(argv)
    if args.command == "verify":
        print(f"{verify(args.directory)} files verified")
    elif args.command == "build":
        print(build(args))
    else:
        from .synthetic import write
        print(write(args.out, *args.games, results=args.keep_results))


if __name__ == "__main__":
    main()
