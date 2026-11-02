"""Verified exchange payouts, joined after extraction; committed fragments are unchanged."""

from datetime import datetime, timezone
from fractions import Fraction
from pathlib import Path, PurePosixPath
import json
import re

import pyarrow as pa
import pyarrow.parquet as pq

from replay.research.jsonio import file_identity, read_json, require
from replay.research.realism import exact_ratio

SCHEMAS = {
    "settlements": pa.schema([
        ("bundle_id", pa.string()), ("market_id", pa.string()), ("venue", pa.string()),
        ("market_type", pa.string()), ("state", pa.string()), ("close_ns", pa.int64()),
        ("settled_ns", pa.int64()), ("resolved_ns", pa.int64()), ("yes_value_exact", pa.string()),
        ("prices", pa.list_(pa.string())), ("source_path", pa.string())]),
    "event_settlements": pa.schema([
        ("bundle_id", pa.string()), ("official_end_ns", pa.int64()), ("series_settlement", pa.string()),
        ("excluded", pa.bool_()), ("exclusion_reason", pa.string())]),
    "episode_settlements": pa.schema([
        ("bundle_id", pa.string()), ("lens", pa.string()), ("episode_id", pa.string()),
        ("settlement_state", pa.string()), ("payout_exact", pa.string()), ("actual_net_exact", pa.string()),
        ("after_official_end", pa.bool_())]),
}


def iso_ns(value):
    if not value:
        return None
    moment = datetime.fromisoformat(value.replace("Z", "+00:00"))
    require(moment.utcoffset() is not None, "settlement timestamp requires UTC offset")
    delta = moment.astimezone(timezone.utc) - datetime(1970, 1, 1, tzinfo=timezone.utc)
    return (delta.days * 86400 + delta.seconds) * 10**9 + delta.microseconds * 1000


def load(directory):
    """Verify the entire pull before parsing any status-200 response."""
    directory = Path(directory)
    sidecar = directory / "limitless-slugs.json"
    require(sidecar.is_file() and not sidecar.is_symlink(), "required limitless-slugs.json missing")
    slugs = read_json(sidecar)
    require(isinstance(slugs, dict) and all(
        re.fullmatch(r"[0-9]+", k) and isinstance(v, list) and all(isinstance(s, str) for s in v)
        and v == sorted(v) for k, v in slugs.items()), "malformed limitless-slugs.json")
    manifest = directory / "manifest.ndjson"
    entries, paths = [], set()
    for line in manifest.read_text().splitlines():
        entry = json.loads(line)
        path = entry["path"]
        rel = PurePosixPath(path)
        require(not rel.is_absolute() and rel.as_posix() == path and ".." not in rel.parts
                and path not in ("manifest.ndjson", "limitless-slugs.json"), "invalid settlement path")
        require(path not in paths, f"duplicate settlement path: {path}")
        paths.add(path)
        file = directory / path
        require(file.is_file() and not any((directory.joinpath(*rel.parts[:i])).is_symlink()
                                         for i in range(1, len(rel.parts) + 1)), f"missing or symlinked settlement: {path}")
        require(file_identity(file) == {"sha256": entry["sha256"], "byte_length": entry["bytes"]},
                f"settlement identity mismatch: {path}")
        entries.append(entry)
    present = {p.relative_to(directory).as_posix() for p in directory.rglob("*") if p.is_file()
               and not any(part.startswith("._") or part == ".DS_Store" for part in p.relative_to(directory).parts)}
    require(present == paths | {"manifest.ndjson", "limitless-slugs.json"}, "unexpected settlement files")
    markets, payouts = {}, {}
    for entry in entries:
        if entry["status"] != 200:
            continue
        body = read_json(directory / entry["path"])
        url = entry["url"]
        if "api.elections.kalshi.com/" in url:
            for m in body["markets"]:
                raw = m.get("settlement_value_dollars")
                value = None if raw in (None, "") else Fraction(raw)
                final = m["status"] in ("finalized", "settled")
                state = ("void" if m.get("result") == "scalar" or
                         (final and value is not None and value not in (0, 1)) else
                         "normal" if final and m.get("result") in ("yes", "no") and value in (0, 1)
                         else "unsettled")
                key = "kalshi:" + m["ticker"]
                markets[key] = {"state": state, "close_ns": iso_ns(m.get("close_time")),
                                "settled_ns": iso_ns(m.get("settlement_ts")),
                                "yes_value_exact": None if value is None else exact_ratio(value),
                                "source_path": entry["path"]}
                payouts[key] = value if state != "unsettled" else None
        elif "gamma-api.polymarket.com/" in url:
            for m in body:
                tokens = json.loads(m.get("clobTokenIds") or "[]")
                prices = [Fraction(p) for p in json.loads(m.get("outcomePrices") or "[]")]
                resolved = m.get("closed") is True and m.get("umaResolutionStatus") == "resolved"
                require(not resolved or len(tokens) == len(prices), "resolved token/price count mismatch")
                state = "unsettled" if not resolved else "normal" if all(p in (0, 1) for p in prices) else "void"
                markets["polymarket:" + str(m["id"])] = {
                    "state": state, "resolved_ns": iso_ns(m.get("closedTime")),
                    "prices": [exact_ratio(p) for p in prices], "source_path": entry["path"]}
                for token, price in zip(tokens, prices):
                    payouts["polymarket:" + token] = price if resolved else None
        elif "api.limitless.exchange/" in url:
            markets["limitless:" + str(body["id"])] = {
                "state": "normal" if body["status"] == "RESOLVED" and body.get("winningOutcomeIndex") in (0, 1)
                else "unsettled", "source_path": entry["path"]}
        else:
            raise ValueError(f"unknown settlement source: {url}")
    return markets, payouts, {"manifest_sha256": file_identity(manifest)["sha256"],
                              "sidecar_sha256": file_identity(sidecar)["sha256"], "file_count": len(entries)}


def leg_payout(leg, payouts):
    value = payouts.get(leg["instrument"])
    if value is not None and leg["venue"] == "kalshi" and leg["negated"]:
        return 1 - value
    return value


def event_row(bundle, markets, void_leg):
    series = [m for m in markets if m["market_type"] == "series_moneyline"]
    states = {m["state"] for m in series}
    settled = states & {"void", "normal"}
    state = ("no_series_market" if not series else "venues_disagree" if settled == {"void", "normal"}
             else "void" if settled == {"void"} else "normal" if states == {"normal"} else "unsettled")
    closes = [m["close_ns"] for m in series if m["venue"] == "kalshi" and m["state"] in ("normal", "void")
              and m["close_ns"] is not None]
    excluded = "void" in states or void_leg
    reason = ("series_voided" if state == "void" else "venues_disagree" if state == "venues_disagree"
              else "edge_on_voided_market") if excluded else None
    return {"bundle_id": bundle, "official_end_ns": min(closes) if closes else None,
            "series_settlement": state, "excluded": excluded, "exclusion_reason": reason}


def episode_row(episode, legs, markets, payouts, official_end):
    paid = [leg_payout(leg, payouts) for leg in legs]
    state = ("void" if any(markets.get(leg["market_id"], {}).get("state") == "void" for leg in legs)
             else "unsettled" if not legs or any(p is None for p in paid) else "normal")
    payout = sum(paid, Fraction(0)) if legs and all(p is not None for p in paid) else None
    net, quantity = episode["net_exact"], episode["quantity_exact"]
    actual = None if payout is None or net is None or quantity is None else Fraction(net) + (payout - 1) * Fraction(quantity)
    return {**{k: episode[k] for k in ("bundle_id", "lens", "episode_id")}, "settlement_state": state,
            "payout_exact": None if payout is None else exact_ratio(payout),
            "actual_net_exact": None if actual is None else exact_ratio(actual),
            "after_official_end": None if official_end is None else episode["start_ns"] >= official_end}


def write_facts(staging, normalized):
    """Streaming ordered merge of written facts, retaining at most one event's legs."""
    from itertools import groupby
    from replay.research.aggregate.pipeline import _Table

    markets, payouts, _ = normalized
    root = Path(staging) / "facts"
    writers = {name: _Table(root / f"{name}.parquet", schema) for name, schema in SCHEMAS.items()}

    def rows(name):
        for batch in pq.ParquetFile(root / f"{name}.parquet").iter_batches():
            yield from batch.to_pylist()

    def grouped(name):
        return iter((key, list(group)) for key, group in groupby(rows(name), key=lambda r: r["bundle_id"]))

    streams = {name: grouped(name) for name in ("markets", "episodes", "episode_legs")}
    heads = {name: next(stream, (None, [])) for name, stream in streams.items()}
    try:
        for event in rows("events"):
            bundle = event["bundle_id"]
            parts = {}
            for name, stream in streams.items():
                parts[name] = heads[name][1] if heads[name][0] == bundle else []
                if heads[name][0] == bundle:
                    heads[name] = next(stream, (None, []))
            settlements = []
            for m in parts["markets"]:
                row = {k: None for k in SCHEMAS["settlements"].names}
                row.update({k: m[k] for k in ("bundle_id", "market_id", "venue", "market_type")})
                row.update(markets.get(m["market_id"], {"state": "missing"}))
                settlements.append(row)
            legs = {}
            for leg in parts["episode_legs"]:
                legs.setdefault((leg["lens"], leg["episode_id"]), []).append(leg)
            ev = event_row(bundle, settlements, any(markets.get(l["market_id"], {}).get("state") == "void"
                                                   for l in parts["episode_legs"]))
            outputs = {"settlements": settlements, "event_settlements": [ev], "episode_settlements": [
                episode_row(e, legs.get((e["lens"], e["episode_id"]), []), markets, payouts, ev["official_end_ns"])
                for e in parts["episodes"]]}
            for name, output in outputs.items():
                writers[name].add(pa.Table.from_pylist(output, schema=SCHEMAS[name]))
    finally:
        for writer in writers.values():
            writer.close()
    return {name: {"path": f"facts/{name}.parquet", **file_identity(root / f"{name}.parquet"), "rows": w.rows}
            for name, w in writers.items()}
