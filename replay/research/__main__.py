"""python -m replay.research {verify,build} KEY_DIR [KEY_DIR ...] (docs/specs/RESEARCH_SITE_V1.md, RESEARCH_EVENT_SHOWCASE_V1.md)."""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path

from replay.research import build as builder
from replay.research import config as research_config
from replay.research.jsonio import ResearchError

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_CONFIG = ROOT / "configs" / "research.json"
DEFAULT_AGGREGATES = ROOT / "configs" / "research_aggregates.json"
CHECKER = ROOT / "scripts" / "research_aggregate_check.py"


def main(argv=None):
    parser = argparse.ArgumentParser(prog="python -m replay.research", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("verify", "build"):
        command = commands.add_parser(name)
        command.add_argument("key_dirs", nargs="+", type=Path,
                             help="results_root/<corpus key[:16]> directories; verified commits win")
        command.add_argument("--prefer-later", action="store_true",
                             help="allow multiple commits per bundle, choosing the last committed input")
        command.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    commands.choices["build"].add_argument("--out", type=Path, required=True)
    commands.choices["build"].add_argument(
        "--results-root", type=Path, required=True,
        help="the corpus results root; every KEY_DIR must resolve inside it (the site serves it read-only)")
    commands.choices["build"].add_argument("--game-state", type=Path, default=None,
                                           help="a local Part A game-state archive root (fallback source)")
    aggregate = commands.add_parser("aggregate", help="corpus fact tables and views (RESEARCH_AGGREGATES_V1)")
    aggregate.add_argument("key_dirs", nargs="+", type=Path)
    aggregate.add_argument("--results-root", type=Path, required=True)
    aggregate.add_argument("--out", type=Path, required=True)
    aggregate.add_argument("--config", type=Path, default=DEFAULT_AGGREGATES)
    aggregate.add_argument("--research-config", type=Path, default=DEFAULT_CONFIG)
    aggregate.add_argument("--prefer-later", action="store_true")
    aggregate.add_argument("--jobs", type=int, default=1, help="extraction processes; output is identical for any N")
    aggregate.add_argument("--settlements", type=Path, help="verified offline exchange settlement pull directory")
    check = commands.add_parser("aggregate-check", help="independently recompute an aggregate version's views")
    check.add_argument("version_dir", type=Path)
    check.add_argument("--settlements", type=Path, help="raw pull required to independently check settlement facts")
    args = parser.parse_args(argv)
    if args.command == "aggregate-check":
        env = {**os.environ, "PYTHONPATH": os.pathsep.join(filter(None, [str(ROOT), os.environ.get("PYTHONPATH")]))}
        command = [sys.executable, str(CHECKER), str(args.version_dir)]
        if args.settlements is not None:
            command += ["--settlements", str(args.settlements)]
        return subprocess.run(command, env=env, cwd=ROOT).returncode
    if args.command == "aggregate":
        return _aggregate(parser, args)
    args.key_dirs = [path.resolve() for path in args.key_dirs]
    config_bytes = args.config.read_bytes()
    config = research_config.load(args.config)
    if args.command == "verify":
        report = builder.verify_only(args.key_dirs, config, prefer_later=args.prefer_later)
        print(json.dumps(report, indent=1, sort_keys=True))
        return 0 if all(check["pass"] for check in report["checks"]) else 1
    try:
        args.results_root = builder.require_inside(args.results_root, args.key_dirs)
    except ResearchError as error:
        parser.error(str(error))
    version, failures = builder.build(args.key_dirs, args.out, config, config_bytes=config_bytes,
                                      results_root=args.results_root, game_state_root=args.game_state,
                                      prefer_later=args.prefer_later,
                                      log=lambda line: print(line, file=sys.stderr))
    print(json.dumps({"version": version, "out": str(args.out / version), "pack_failures": failures}, indent=1))
    return 1 if failures else 0


def _aggregate(parser, args):
    from replay.research.aggregate import config as aggregate_config
    from replay.research.aggregate import pipeline
    args.key_dirs = [path.resolve() for path in args.key_dirs]
    if args.jobs < 1:
        parser.error("--jobs must be at least 1")
    research = research_config.load(args.research_config)
    try:
        agg = aggregate_config.load(args.config, research)
        args.results_root = builder.require_inside(args.results_root, args.key_dirs)
    except ResearchError as error:
        parser.error(str(error))
    version, failures, states = pipeline.aggregate(
        args.key_dirs, args.out, research, agg, results_root=args.results_root, prefer_later=args.prefer_later,
        jobs=args.jobs, log=lambda line: print(line, file=sys.stderr), settlements=args.settlements)
    print(json.dumps({"version": version, "out": str(args.out / version), "events_by_state": states,
                      "extract_failures": failures}, indent=1))
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
