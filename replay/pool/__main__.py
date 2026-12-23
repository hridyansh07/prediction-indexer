"""Share replay work between machines.

On the coordinator:   python -m replay.pool init DIR
                      python -m replay.pool serve DIR --host ADDRESS
On every worker:      python -m replay.pool work http://ADDRESS:8787 --token FILE --cache DIR
Where the spec is:    python -m replay.pool submit http://ADDRESS:8787 --token FILE SPEC --event-file BINARY
Anywhere:             python -m replay.pool {status,recheck,fetch} http://ADDRESS:8787 --token FILE ...
For analysis:         python -m replay.pool export COPY RESULTS_ROOT

Contract and setup: docs/REPLAY_POOL_V1.md.
"""

from __future__ import annotations

import argparse
import importlib
import json
import platform
import re
import sys
import time
from pathlib import Path

from replay.pool import code as codes, package as packages
from replay.pool.client import Client, Unreachable, cpu_slots
from replay.pool.job import RESULT
from replay.pool.wire import PoolError, create_token, load_token

PORT = 8787


def _groups(spec, names):
    from replay import semantics
    from replay.strategies import canonical_reference
    unknown = set(names) - {g["name"] for g in spec["groups"]}
    if unknown:
        raise SystemExit(f"the spec has no group {', '.join(sorted(unknown))}")
    chosen = []
    for group in spec["groups"]:
        if names and group["name"] not in names:
            continue
        if group["checks"]:
            raise SystemExit(f"group {group['name']} has bench checks, which the pool does not run")
        module = importlib.import_module(canonical_reference(group["factory"]).split(":", 1)[0])
        version = getattr(module, "STRATEGY_VERSION", None)
        if type(version) is not int:
            raise SystemExit(f"{group['factory']} needs an integer STRATEGY_VERSION")
        chosen.append({**{k: group[k] for k in ("name", "factory", "reader", "config")},
                       "strategy_version": version, "semantics_version": semantics.REPLAY_SEMANTICS_VERSION})
    return chosen


def _bundles(spec, only, limit):
    if "targeter_index" not in spec:
        if not only:
            raise SystemExit("this spec reads a Universe server; name the bundles with --bundle")
        return [{"bundle_id": b, "event_input_sha256": ""} for b in only][:limit]
    from replay.corpus.pipeline import indexed_retired_bundles
    from replay.targeter_index import TargeterIndex
    index = TargeterIndex(spec["targeter_index"])
    absent = [b for b in only if b not in index.index["bundles"]]
    if absent:
        raise SystemExit(f"bundles absent from the targeter index: {', '.join(absent)}")
    chosen = list(only) or [b for b in indexed_retired_bundles(index)
                            if (spec["bundles"]["only"] is None or b in spec["bundles"]["only"])
                            and b not in (spec["bundles"]["exclude"] or ())]
    return [{"bundle_id": b, "event_input_sha256": index.event_entry(b)["input_sha256"]} for b in chosen[:limit]]


def submit(client, args):
    from replay.corpus import spec as specs
    from replay.pool import build
    spec = specs.load(args.spec)
    groups = _groups(spec, args.group)
    data, commit = codes.archive(Path(__file__).resolve().parents[2], args.allow_dirty)
    code = json.loads(client.request("PUT", "/v1/code", data, patient=False))["code"]
    needs, build_groups = build.needs(groups)
    reply = client.call("submit", patient=False, code=code, groups=groups, needs=needs, build_groups=build_groups,
                        bundles=_bundles(spec, args.bundle, args.limit), environment=codes.environment(),
                        build_key=build.build_key(spec, args.event_file), priority=args.priority, fresh=args.fresh,
                        rebuild=args.rebuild, generation=int(time.time()) if args.rebuild else 0)
    print(f"submission {reply['submission']} (commit {commit[:12]})")
    print(f"{reply['bundles']} events x {len(groups)} strategies; {reply['builds']} event files to build; "
          f"{reply['reused_results']} results already done")
    return 0


def fetch(client, args):
    """Copy finished results, and what their readers need, out of the coordinator."""
    rows = client.get("/v1/results/" + args.submission)
    root, done = Path(args.directory), 0
    for row in rows:
        if row["result"] is None:
            continue
        event = root / "events" / row["package"]
        staged = client.download(f"/v1/packages/{row['package']}/{packages.MANIFEST}", event / packages.MANIFEST,
                                 sha256=row["package"]) if not (event / packages.MANIFEST).is_file() else event / packages.MANIFEST
        for item in packages.parse(staged.read_bytes(), row["package"])["files"]:
            if item["path"] != packages.event_file.STREAM_NAME and not (event / item["path"]).is_file():
                client.download(f"/v1/packages/{row['package']}/{item['path']}", event / item["path"],
                                sha256=item["sha256"], size=item["byte_length"])
        target = root / "results" / row["bundle_id"] / row["name"]
        if not (target / RESULT).is_file():
            base = f"/v1/result-files/{row['job']}/"
            marker = client.download(base + RESULT, target / (RESULT + ".new"), sha256=row["result"])
            for item in json.loads(marker.read_bytes())["files"]:
                client.download(base + item["path"], target / item["path"], sha256=item["sha256"], size=item["byte_length"])
            marker.rename(target / RESULT)
        done += 1
    root.mkdir(parents=True, exist_ok=True)
    (root / "submission.json").write_text(json.dumps(rows, indent=1) + "\n")
    print(f"{done} of {len(rows)} results are in {root}")
    return 0


def export(args):
    from replay.pool.export import export as run
    try:
        directory, new, kept, unfinished = run(args.copy, args.results_root)
    except ValueError as error:
        raise SystemExit(f"refused: {error}") from error
    if directory is not None:
        print(f"{new} events exported, {kept} already there: {directory}")
    if unfinished:
        print(f"{len(unfinished)} events are left out because some of their strategies have no result: "
              + ", ".join(unfinished[:5]) + (" ..." if len(unfinished) > 5 else ""))
    return 1 if unfinished else 0


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    add = commands.add_parser("init", help="create a coordinator directory and its token file")
    add.add_argument("directory", type=Path)
    add = commands.add_parser("serve", help="run the coordinator")
    add.add_argument("directory", type=Path)
    add.add_argument("--host", default="127.0.0.1", help="address to listen on (default: this machine only)")
    add.add_argument("--port", type=int, default=PORT)

    def remote(name, help):
        command = commands.add_parser(name, help=help)
        command.add_argument("url")
        command.add_argument("--token", type=Path, required=True, help="the coordinator's token file")
        command.add_argument("--name", default=re.sub(r"[^A-Za-z0-9_.-]", "-", platform.node())[:64] or "worker")
        return command
    add = remote("work", "take jobs until stopped")
    add.add_argument("--cache", type=Path, required=True, help="where event files are kept; use a fast local disk")
    add.add_argument("--slots", type=int, default=cpu_slots(), help="jobs at a time (default: cores minus two)")
    add.add_argument("--ahead", type=int, help="jobs to fetch while the slots are busy "
                                               "(default: 2, or 0 with --packages-from)")
    add.add_argument("--cache-gb", type=float, default=100, help="most disk to use for event files (default: 100)")
    add.add_argument("--packages-from", type=Path, help="on the coordinator itself: its packages directory, used in place")
    add.add_argument("--build-from", type=Path, metavar="SPEC", help="also build event files, from this corpus spec")
    add.add_argument("--event-file", type=Path, help="the replay-event-file binary; required with --build-from")
    add.add_argument("--build-slots", type=int, default=1)
    add.add_argument("--until-idle", action="store_true", help="stop when there is nothing to do")
    add = remote("submit", "queue a corpus spec's strategies over its events")
    add.add_argument("spec", type=Path)
    add.add_argument("--event-file", type=Path, required=True)
    add.add_argument("--group", action="append", default=[], help="only this strategy group (repeatable)")
    add.add_argument("--bundle", action="append", default=[], help="only this bundle (repeatable)")
    add.add_argument("--limit", type=int)
    add.add_argument("--priority", type=int, default=0, help="higher runs first")
    add.add_argument("--fresh", action="store_true", help="run again even where a result exists")
    add.add_argument("--rebuild", action="store_true", help="build new event files too")
    add.add_argument("--allow-dirty", action="store_true", help="submit HEAD although the checkout has other changes")
    add = remote("status", "what is queued, running, done and wrong")
    add.add_argument("--submission")
    add.add_argument("--json", action="store_true")
    add = remote("recheck", "run some finished jobs again and compare the bytes")
    add.add_argument("submission")
    add.add_argument("count", type=int)
    add = commands.add_parser("export", help="lay a fetched copy out for the corpus extraction and aggregation tools")
    add.add_argument("copy", type=Path, help="a directory written by fetch")
    add.add_argument("results_root", type=Path)
    add = remote("fetch", "copy a submission's results here")
    add.add_argument("submission")
    add.add_argument("directory", type=Path)
    args = parser.parse_args(argv)
    try:
        if args.command == "export":
            return export(args)
        if args.command == "init":
            args.directory.mkdir(parents=True, exist_ok=True)
            print("created", create_token(args.directory / "token"))
            return 0
        if args.command == "serve":
            from replay.pool.coordinator import serve
            serve(args.directory, load_token(args.directory / "token"), args.host, args.port)
            return 0
        client = Client(args.url, load_token(args.token), args.name)
        if args.command == "work":
            from replay.pool.worker import Worker, log
            builder = None
            if args.build_from:
                if not args.event_file:
                    parser.error("--build-from needs --event-file")
                from replay.pool.build import Builder
                args.cache.mkdir(parents=True, exist_ok=True)
                builder = Builder(args.build_from, args.event_file, args.cache / "builder.json", args.build_slots)
            worker = Worker(client, args.cache, slots=args.slots, cache_bytes=int(args.cache_gb * 1e9),
                            ahead=args.ahead if args.ahead is not None else 0 if args.packages_from else 2,
                            local_packages=args.packages_from, builder=builder, log=log)
            from replay.cut_file import native
            log("decoding event files natively" if native else
                "decoding event files in Python; replay/native/build.py installs the faster decoder")
            print(f"finished {worker.work(args.until_idle)} jobs")
            return 0
        if args.command == "submit":
            return submit(client, args)
        if args.command == "fetch":
            return fetch(client, args)
        if args.command == "recheck":
            print(client.call("recheck", patient=False, submission=args.submission, count=args.count)["rechecking"], "jobs will run again")
            return 0
        value = client.get("/v1/status" + (f"?submission={args.submission}" if args.submission else ""))
        from replay.pool.worker import dump, status_text
        print(dump(value) if args.json else status_text(value))
        return 0
    except KeyboardInterrupt:
        return 130
    except Unreachable as error:
        print(f"the coordinator is not reachable: {error}", file=sys.stderr)
        return 1
    except PoolError as error:
        print(f"refused: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
