"""Generate the golden fixtures once, from the Python reference, `series.build_series`.

NOTE: `series.build_series` (and `Grid`) was retired once the parity gate passed, so
this script no longer runs on this branch. To regenerate on purpose, run it from
revision 958ebc6, which still has the Python reference.

Run from the repository root:

    PYTHONPATH=. .venv/bin/python targeter-ui/wasm/research-series/tests/golden/generate.py

It writes, next to this file, one hand-authored transitions stream and, for each
variant, the config the Rust crate reads plus the expected overview and tile bytes
(`jsonio.dumps` of what `series.build_series` returns). The outputs are committed;
the Rust tests never call Python. Regenerate only to change the fixture on purpose.
"""

import hashlib
import json
from pathlib import Path

from replay.research import series
from replay.research.jsonio import dumps

HERE = Path(__file__).resolve().parent
S = 1_000_000_000
# Capture start is deliberately not second-aligned.
T0 = 1_800_000_000 * S + 123_456_789

# Scopes, seconds after T0. Scope 0 and 1 have a gap of more than one tile
# between them (tiles 1 and 2 of a one-minute grid hold no scope); scope 2 follows
# scope 1 directly. The span, 310.5 s, is longer than one tile and the last tile
# is cut at the end.
SCOPES = [(0, 50), (200, 290), (290, 310.5)]


def ns(seconds):
    return T0 + round(seconds * S)


def q(*price):
    return json.dumps(list(price)) if price else "null"


def top(seconds, book, scope, validity, bid, ask, extra=""):
    """A top row, written with its keys out of order and loose spacing on purpose."""
    return (f'{{ "type":"top", "t_ns":"{ns(seconds)}", "scope":{scope}, "book":{book},'
            f' "validity":"{validity}", "cut":2, "bid": {bid}, "ask":{ask}, "cause":"quote"{extra} }}')


def trade(seconds, book, scope, qty, price="4100"):
    return (f'{{"qty":"{qty}","price":"{price}","aggressor":"buy","type":"trade","book":{book},'
            f'"scope":{scope},"t_ns":"{ns(seconds)}","cut":3,"disposition":"fill"}}')


def exact(offset_ns, book, scope, validity, bid, ask):
    return (f'{{"cut":2,"t_ns":"{T0 + offset_ns}","type":"top","book":{book},"scope":{scope},'
            f'"validity":"{validity}","bid":{bid},"ask":{ask},"cause":"quote"}}')


U = "usable"
ROWS = [
    # Scope 0: [0, 50). Book 2 opens unusable and is later usable; book 4 never is.
    top(0, 0, 0, U, q("4000", "10"), q("4200", "10")),
    top(0, 1, 0, U, "null", q("5000", "1")),                       # a null bid
    top(0, 2, 0, "not_initialized", "null", "null"),
    top(0, 3, 0, U, q("100"), q("200")),
    top(0, 4, 0, "unusable:connection_opened", "null", "null"),
    trade(10.5, 0, 0, 250),
    top(20, 0, 0, U, q("4100", "5"), q("4300", "5"),
        ', "note":"caf\\u00e9 \\"quoted\\" \\/ \\t tab", "weight":1.5e-5, "ratio": 2.0, "big": 12345678901234567890'),
    top(30.25, 3, 0, "unusable:connection_closed", "null", "null"),
    top(49.999999999, 1, 0, U, q("5100"), q("5200")),               # holds for 1 ns
    top(50, 2, 0, U, q("3000"), q("3100")),                          # t at scope 0's end: installs nothing
    trade(59.999999999, 1, 0, 3, "5100"),
    # Tiles 1 and 2 ([60, 180)) hold no scope. The gap is silent except for one trade.
    trade(120, 0, 0, 11),
    # Exactly the start of tile 3, which is live because scope 1 begins at 200.
    exact(180 * S, 4, 1, "unusable:subscription_changed", "null", "null"),
    # Scope 1: [200, 290).
    top(200, 0, 1, U, q("4400", "7"), q("4500", "7")),              # crosses the tile boundary at 240
    top(205, 3, 1, U, q("90"), "null"),                              # a null ask
    top(210, 1, 1, U, q("5300"), q("5400")),                         # never replaced: ends with scope 1
    exact(240 * S, 0, 1, U, q("4450"), q("4550")),                   # exactly at the start of tile 4
    trade(250.5, 0, 1, 10),
    trade(250.5, 0, 1, 5),
    trade(250.5, 3, 1, 1, "95"),
    top(260, 2, 1, U, q("3000"), q("3100")),
    top(260, 2, 1, U, q("3050"), q("3150")),                         # same t_ns: the first holds for zero time
    top(270, 2, 1, "unusable:connection_closed", "null", "null"),
    top(285, 0, 1, U, q("4460"), q("4560"), ',"venue_kind":"ws","venue_ns":"1","venue_res":"ns"'),
    # Scope 2: [290, 310.5).
    top(291, 3, 2, U, q("120"), q("220")),
    exact(300 * S, 3, 2, U, q("130"), q("230")),                     # exactly at the start of tile 5
    exact(299 * S + 999_999_999, 2, 2, U, q("3200"), q("3300")),
    trade(305, 3, 2, 4, "130"),
    top(310.499999999, 0, 2, U, q("4470"), q("4570")),               # holds for 1 ns
]
# The row at 299.999999999 s sorts before the one at 300 s.
ROWS.sort(key=lambda text: int(json.loads(text)["t_ns"]))

BOOKS = [{"instrument": f"fixture:{i}", "orientation": "outcome"} for i in range(5)]
VARIANTS = {
    # One-minute tiles and 7 overview buckets (29 s each).
    "minute": {"max_buckets": 7, "tile_minutes": 1},
    # Two-minute tiles and one-second overview buckets.
    "wide": {"max_buckets": 2048, "tile_minutes": 2},
}


def main():
    stream = ("\n".join(ROWS) + "\n").encode()
    (HERE / "transitions.ndjson").write_bytes(stream)
    identity = {"sha256": hashlib.sha256(stream).hexdigest(), "byte_length": len(stream),
                "records": stream.count(b"\n")}
    scopes = [{"start_ns": str(ns(a)), "end_ns": str(ns(b))} for a, b in SCOPES]
    rows = [json.loads(line) for line in stream.splitlines()]
    for name, config in VARIANTS.items():
        out = HERE / name
        out.mkdir(exist_ok=True)
        for old in out.glob("*"):
            old.unlink()
        written = {}

        def write_tile(kind, minute, document):
            written[f"tile_{kind}_{minute}.json"] = dumps(document)

        overview, tiles = series.build_series(
            rows, books=BOOKS, scopes=scopes, max_buckets=config["max_buckets"],
            tile_minutes=config["tile_minutes"], write_tile=write_tile)
        (out / "config.json").write_text(json.dumps(
            {"books": BOOKS, "scopes": scopes, "series_config": config, "identity": identity},
            indent=1, sort_keys=True) + "\n")
        (out / "overview.json").write_bytes(dumps(overview))
        (out / "tiles.json").write_bytes(dumps(tiles))
        for file, data in written.items():
            (out / file).write_bytes(data)
        print(name, "tiles", tiles["1s"], "files", len(written) + 2)


if __name__ == "__main__":
    main()
