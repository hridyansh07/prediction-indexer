#!/usr/bin/env python3
"""Independent decided-time audit of committed profiles against aggregate facts.

Usage: research_decided_spotcheck.py VERSION_DIR KEY_DIR... --sample 40 --seed 7
       [--bundle ID]

Only discovery and the identity-verifying evidence reader are shared. No aggregate
module is imported; the run-state, market minimum and series minimum are rederived.
"""

from __future__ import annotations

import argparse
import json
import random
from fractions import Fraction
from pathlib import Path

import pyarrow.parquet as pq

from replay.research.config import load
from replay.research.files import Files
from replay.research.inputs import classify


def recompute(output, market_rows, config):
    if output is None:
        return {m["market_id"]: (None, "profile_unavailable") for m in market_rows}, (None, "profile_unavailable")
    files = Files(output)
    books = files.document("summary.json", 8 << 20)["transition_books"]
    # Absent book = no considered quote; present None = considered but no final run.
    runs = {}
    low, high = Fraction(config["low"]), Fraction(config["high"])
    for quote in files.lines("transitions.ndjson"):
        if quote.get("type") != "top" or quote.get("validity") != "usable":
            continue
        prices = [Fraction(int(quote[side][0]), 10 ** int(books[quote["book"]]["price_scale"]))
                  for side in ("bid", "ask") if quote[side] is not None]
        if not prices:
            continue
        midpoint = sum(prices) / len(prices)
        b = quote["book"]
        if low < midpoint < high:
            runs[b] = None
        elif runs.get(b) is None:
            runs[b] = int(quote["t_ns"])
    markets = {}
    for market in market_rows:
        indices = [i for i, b in enumerate(books) if b["market_id"] == market["market_id"]]
        decided = [runs[i] for i in indices if runs.get(i) is not None]
        markets[market["market_id"]] = ((min(decided), "decided") if decided else
                                        (None, "undecided" if any(i in runs for i in indices) else "no_quotes"))
    series_ids = [m["market_id"] for m in market_rows if m["market_type"] == "series_moneyline"]
    times = [markets[m][0] for m in series_ids if markets[m][0] is not None]
    series = (min(times), "decided") if times else (None, "undecided" if series_ids else "no_series_market")
    return markets, series


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("version_dir", type=Path)
    parser.add_argument("key_dirs", nargs="+", type=Path)
    parser.add_argument("--sample", type=int, default=40)
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--bundle", action="append", default=[])
    args = parser.parse_args(argv)
    if args.sample < 0:
        parser.error("--sample must be nonnegative")
    root = args.version_dir
    manifest = json.loads((root / "manifest.json").read_bytes())
    events = pq.read_table(root / "facts/events.parquet").to_pylist()
    markets = pq.read_table(root / "facts/markets.parquet").to_pylist()
    candidates = sorted(e["bundle_id"] for e in events if e["state"] == "ok")
    selected = set(random.Random(args.seed).sample(candidates, min(args.sample, len(candidates)))) | set(args.bundle)
    known = {e["bundle_id"]: e for e in events}
    missing = selected - known.keys()
    if missing:
        parser.error(f"bundles absent from facts: {sorted(missing)}")
    research = load(Path(__file__).resolve().parents[1] / "configs/research.json")
    keys = {p.resolve().name: p.resolve() for p in args.key_dirs}
    mismatches = []
    checks = []
    for bundle in sorted(selected):
        actual = known[bundle]
        market_rows = [m for m in markets if m["bundle_id"] == bundle]
        try:
            # Audit the source chosen by this version, verifying its commit in place.
            # Do not scan every unselected event just to spot-check a small sample.
            key = keys[actual["key_prefix"]]
            event = classify(key / bundle, key.name, research)
            if event.state != "ok" or event.corpus_key != actual["corpus_key"]:
                raise ValueError(f"chosen input is not the committed source: {event.state}")
            output = event.output("profile") if event.lenses["profile"]["state"] == "ok" else None
            expected_markets, expected_series = recompute(output, market_rows, manifest["config"]["decided"])
            for m in market_rows:
                expected = expected_markets[m["market_id"]]
                recorded = (m["decided_ns"], m["decided_state"])
                if expected != recorded:
                    mismatches.append({"bundle_id": bundle, "market_id": m["market_id"],
                                       "expected": expected, "actual": recorded})
            recorded = (actual["series_decided_ns"], actual["series_decided_state"])
            if expected_series != recorded:
                mismatches.append({"bundle_id": bundle, "expected": expected_series, "actual": recorded})
            checks.append({"bundle_id": bundle, "markets": len(market_rows),
                           "series_decided_ns": expected_series[0], "series_decided_state": expected_series[1]})
        except Exception as error:
            mismatches.append({"bundle_id": bundle, "error": f"{type(error).__name__}: {error}"})
    report = {"pass": not mismatches, "seed": args.seed, "sample": args.sample, "events": checks,
              "mismatch_count": len(mismatches), "mismatches": mismatches}
    print(json.dumps(report, sort_keys=True, indent=2))
    return 0 if report["pass"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
