"""Closed configuration and pinned inputs of the hedged maker (HEDGED_MAKER_V1).

Limits, latency cells, fee scenarios and stage prices are frozen in code. The config
pins only evidence: the snapshot, the protocol, the fee sources and order-entry rules.
"""

import json
from itertools import product
from pathlib import Path

from replay.economic_sdk.reader import read_json
from replay.execution_terms import instant_ns
from replay.fees.domain import Asset, AssetAmount, AssetKind, Fixed, InstrumentEconomics
from replay.fees.schedules import Source
from replay.preparation import digest, encoded, sha
from replay.strategies import canonical_reference
from replay.strategy_sdk import PreparedInput, plain
from replay.streams.protocol import freeze, obj, require, text, uint
from replay.supervisor import initial, read as read_run, read_success

from .output import CELLS, DIRECTIONS, MARKET_TYPES, MS, PATHS, SCENARIOS, outcome_legs, read_result, reconciler
from .pricing import Fees, pinned_engine, pinned_rules
from .risk import Outcomes
from .routes import VENUES, build_routes

STRATEGY = "hedged_maker_v1"
FIELDS = "version snapshot_directory snapshot_sha256 protocol_sha256 fees orders"
PINNED = "version snapshot_directory snapshot_sha256"
# Taker holds the snapshot does not know: assumed zero on Kalshi, blocking on Polymarket.
UNKNOWN_DELAY = {"kalshi": 0, "polymarket": None}


def _bands(rows):
    require(type(rows) is list and rows, "order bands")
    return tuple(tuple(uint(v) for v in row) for row in rows)


def strategy_config(value):
    value = obj(plain(value), FIELDS)
    require(len(encoded(value)) <= 8 * 1024 * 1024, "configuration budget")
    sha(value["protocol_sha256"])
    fees = obj(value["fees"], "reference_ns sources")
    uint(fees["reference_ns"])
    for rows in obj(fees["sources"], " ".join(VENUES)).values():
        require(type(rows) is list and rows, "fee sources")
        for row in rows:
            obj(row, "url sha256 byte_length retrieved_at")
    orders = obj(value["orders"], "source bands market_bands fractional_series")
    require(orders["source"] in ("assumed", "observed"), "order rule source")
    for rows in (*obj(orders["bands"], " ".join(VENUES)).values(), *orders["market_bands"].values()):
        _bands(rows)
    series = orders["fractional_series"]
    require(type(series) is list and series == sorted(set(map(text, series))), "fractional series")
    return value


class Inputs:
    """Everything the paths share, resolved once from the config and its snapshot."""

    def __init__(self, config):
        self.config = config = strategy_config(config)
        self.prepared = PreparedInput({name: config[name] for name in PINNED.split()})
        self.resolve(plain(self.prepared.snapshot))

    def resolve(self, snapshot):
        self.snapshot = snapshot
        document = (snapshot.get("outcomes") or {}).get("document") or {}
        self.event = document.get("event_id") or text(snapshot["config"]["bundle_id"])
        spaces = [s for s in document.get("spaces", ())
                  if s["scope"] == "full_game" and s["coverage"] == "EXHAUSTIVE"]
        space = spaces[0] if len(spaces) == 1 else None
        self.shape = space and space["space_shape_id"]
        self.types = {m["market_id"]: m["market_type"] for m in document.get("markets", ())}
        self.scopes, matches = [], ()
        for index in range(len(snapshot["scopes"])):
            routes = build_routes(snapshot, index, matches)
            matches = tuple(m for m in routes.matches if m.shape == self.shape)
            self.scopes.append((matches, tuple(r for r in routes.routes if r.shape == self.shape),
                                routes.excluded))
        self.books = {book: side.market for matches, *_ in self.scopes for m in matches
                      for side in (m.kalshi, m.polymarket) for book in side.books}
        self.markets = sorted(set(self.books.values()))
        # Only matched markets can hold anything, so only their legs split outcomes into classes.
        legs = outcome_legs(snapshot, self.shape)[1] if self.markets else []
        self.outcomes = Outcomes(space["outcome_keys"] if space else ("unknown",),
                                 [leg for leg in legs if leg[1] in set(self.markets)])
        self._orders(self.config["orders"])
        self._fees(self.config["fees"])
        self.delays = {name: self._delays(document, name) for name in self.markets}

    def _orders(self, orders):
        series = set(orders["fractional_series"])
        self.rules, self.passive_rules = {}, []
        for name in self.markets:
            venue, _, native = name.partition(":")
            bands = orders["market_bands"].get(name, orders["bands"][venue])
            rules = self.rules[name] = pinned_rules(venue, _bands(bands),
                                                    fractional=native.partition("-")[0] in series)
            step, least = (v // unit(venue) for v in rules.maker)
            self.passive_rules.append(dict(market=name, from_ns="0", bands=bands, step=str(step),
                                           min_qty=str(least), min_notional="0", source=orders["source"]))

    def _fees(self, fees):
        """One dollar asset per venue: balances stay separate and are only valued at par."""
        economics = {}
        for book in self.books:
            venue = book[0].partition(":")[0]
            quote = Asset(AssetKind.USD if venue == "kalshi" else AssetKind.USDC, venue, "usd")
            economics[book] = InstrumentEconomics(
                quote, Asset(AssetKind.OUTCOME, venue, ":".join(book)), AssetAmount(quote, Fixed(1, 0)), 18,
                int(VENUES[venue]), 4)
        sources = {venue: tuple(Source(row["url"], row["sha256"], uint(row["byte_length"]),
                                       uint(row["retrieved_at"])) for row in rows)
                   for venue, rows in fees["sources"].items()}
        self.fees = {name: Fees(pinned_engine(economics, name, sources, uint(fees["reference_ns"])),
                                economics, self.books, STRATEGY) for name in SCENARIOS} if economics else {}

    def _delays(self, document, name):
        """[(from ns, taker delay ns or None)], unknown before the first observation."""
        unknown = UNKNOWN_DELAY[name.partition(":")[0]]
        market = next(m for m in document["markets"] if m["market_id"] == name)
        rows = [(0, unknown)]
        if document.get("version", 1) != 1:
            for change in market["execution_terms"]["changes"]:
                delay = change["taker_delay_ms"]
                rows.append((instant_ns(change["from"]), unknown if delay is None else delay * 10**6))
        return rows

    def coverage(self, engine):
        """One row per market ever listed, admitted when some scope matched it."""
        why = dict(pair for *_, excluded in self.scopes for pair in excluded)
        why.update((m["market_id"], "venue") for s in self.snapshot["scopes"] for m in s["members"]
                   if m["market_id"] not in why and m["market_id"] not in self.markets)
        rows = []
        for name in sorted({*why, *self.markets}):
            stats = engine.markets[name].stats if name in self.markets else None
            rows.append(dict(market=name, family=MARKET_TYPES.get(self.types.get(name)),
                             prints=stats and stats["prints"], linked=stats and stats["linked"],
                             reason=None if stats else why[name]))
        return rows


def unit(venue):
    """10^-6 contracts in one native quantity atom."""
    return 10**(6 - int(VENUES[venue]))


# -- publication ------------------------------------------------------------------------

RUNS = tuple(product(DIRECTIONS, SCENARIOS, CELLS))


def run_name(direction, scenario, cell):
    return f"{direction}/{scenario}/{cell[0] // MS}-{cell[1] // MS}"


def manifest_of(inputs, results, summary):
    return dict(version=1, strategy=STRATEGY, snapshot_sha256=inputs.config["snapshot_sha256"],
                policy_sha256=digest({k: v for k, v in inputs.config.items() if k != "snapshot_directory"}),
                results={name: result.manifest_sha256 for name, result in results.items()},
                summary_sha256=digest(summary))


def summary_of(results):
    """The neutral event row of every run, for run comparisons. The evaluator reads the runs."""
    names = "orders filled_orders filled paired on_time exited held pending conditional net incomplete".split()
    rows = []
    for name, result in results.items():
        for path in PATHS:
            event = result.summaries[path, "policy", "event"]
            rows.append(dict(id=f"{name}/{path}", **{k: str(v) if type(v) is int else v
                                                    for k, v in event.items() if k in names}))
    return dict(version=1, rows=rows)


def _read(root, inputs):
    """Verify every run and both root documents against the configured inputs."""
    expected = {f"{run_name(*run)}/{name}" for run in RUNS for name in ("maker.json", "maker.ndjson.zst")}
    present = {p.relative_to(root).as_posix() for p in root.rglob("*") if p.is_file() or p.is_symlink()}
    require(present == expected | {"manifest.json", "summary.json", "content_receipt.json"}, "output file set")
    check, results = reconciler(inputs.snapshot), {}
    for run in RUNS:
        result = results[run_name(*run)] = read_result(
            root / run_name(*run), expected_protocol=inputs.config["protocol_sha256"], reconcile=check)
        m = result.manifest
        require((m["event_id"], m["direction"], m["scenario"], result.cell) == (inputs.event, *run),
                "run binding")
    summary = summary_of(results)
    manifest = manifest_of(inputs, results, summary)
    receipt = obj(read_json(root / "content_receipt.json"),
                  "version semantic_sha256 run_id attempt_id group identity terminal")
    require(read_json(root / "summary.json") == summary, "summary identity/schema")
    require(read_json(root / "manifest.json") == manifest, "configured manifest")
    require(type(receipt["version"]) is int and receipt["version"] == 1
            and receipt["semantic_sha256"] == digest(manifest), "semantic identity")
    for name, value in (("summary", summary), ("manifest", manifest), ("content_receipt", receipt)):
        require((root / f"{name}.json").read_bytes() == json.dumps(value, sort_keys=True).encode() + b"\n",
                f"output metadata encoding mismatch: {name}.json")
    return dict(receipt=receipt, manifest=manifest, summary=summary)


def read_provisional(directory, config):
    """Content only: this says nothing about whether the attempt succeeded."""
    return _read(Path(directory), Inputs(config))


def read_completed(run_directory, group):
    root = Path(run_directory)
    success, config = read_success(root), read_run(root / "run.json")
    require(group in success["outputs"], "unknown strategy group")
    spec = config["strategies"][group]
    require(canonical_reference(spec["factory"]) == "replay.strategies.hedged_maker:build",
            "strategy factory binding")
    inputs = Inputs(spec["config"])
    inputs.prepared.bind(freeze(initial(config)))
    result = _read(root / success["outputs"][group], inputs)
    bound = {k: result["receipt"][k] for k in ("identity", "attempt_id", "group", "run_id", "terminal")}
    require(bound == dict(identity=success["identity"], attempt_id=success["attempt"], group=group,
                          run_id=config["transport"]["run_id"], terminal=success["terminal"]),
            "supervisor/content binding")
    return result
