# Hedged maker

Posts ten contracts at the displayed best bid of one venue and hedges each
modelled fill on the other. It measures; it does not trade, and its passive
fills are model results. The full contract is
[HEDGED_MAKER_V1.md](../../../docs/specs/HEDGED_MAKER_V1.md); the fill model is
[PASSIVE_FILL_MODEL_V1.md](../../../docs/specs/PASSIVE_FILL_MODEL_V1.md).

One run covers one event. A single public tape drives sixty independent paths:
two directions, two maker-fee scenarios, five latency cells and the
pessimistic, neutral and optimistic fill bounds. The 100/100 ms cell also keeps
an unhedged control ledger fed by the same fills.

| File | Owns |
|---|---|
| `contract.py` | Closed config, pinned inputs, manifest, event readers |
| `routes.py` | Matched books and hedge routes per scope |
| `pricing.py` | Admission, stage limits, depth walks, taken depth, fees |
| `risk.py` | Limits, stops, clocks and capital of one path |
| `strategy.py` | The event loop: `Board` (shared, read only) and `Policy` (one path) |
| `accounting.py` | Lots, hedges, exits, money and order endings of one path |
| `output.py` | Row writer, strict reader and the independent money check |
| `evaluate.py` | The frozen evaluation across games |
| `protocol.py` | Freezes the protocol over built event packages; hands pool results to the evaluator |

Factory: `replay.strategies.hedged_maker:build`.
Completed reader: `replay.strategies.hedged_maker:read_completed`.
Configuration: [config.example.json](config.example.json).

The config pins evidence only: snapshot, protocol hash, fee sources and
order-entry rules. Sizes, latencies, limits and stage prices are frozen in code.

- `bands` are order-entry price steps, `[from, to, step]` in 10^-4 dollars;
  `market_bands` overrides them for single markets.
- `fractional_series` lists Kalshi series with fractional prints before the
  studied event. Only those hedge and exit in hundredths. Elsewhere a fill
  under one contract cannot be traded: it is held and stops the path at the
  five-second hard age.

Output is `{direction}/{scenario}/{maker ms}-{hedge ms}/maker.json` with
`maker.ndjson.zst`, twenty in all, then `summary.json`, `manifest.json` and
`content_receipt.json`. `finish` reads every file back through the strict
reader and the independent money check before it writes the receipt.

Each file also keeps observations no decision or verdict reads (spec §7): what every
fill was quoted against and how long it waited, displayed prices 1, 5 and 30 seconds
later (`mark` rows), and per market family how long orders rested, how they ended and
whether quotes or hedges were refused (`quoting` rows).

## Evaluating a roster on the replay pool

Every run carries the hash of the protocol document, and that document pins each
game's snapshot. So the event packages come first
([REPLAY_POOL_V1.md](../../../docs/REPLAY_POOL_V1.md)):

1. Fill in [hedged-maker.example.json](../../../configs/corpus/hedged-maker.example.json),
   leaving `<PROTOCOL_SHA256>`. `protocol roster` limits it to the split's games.
2. `pool submit ... --group coverage` queues the builds. The coverage runs themselves
   are not needed: a worker with `--slots 0 --build-from` only builds.
3. `protocol freeze --packages` reads the coordinator's `packages` directory, or a
   `pool fetch` copy of finished coverage runs. It writes `protocol.json` and one ready
   spec per block. It refuses an incomplete roster, two packages for one game and
   uncommitted code.
4. `pool submit spec-development.json --group maker` from the same commit reuses the
   packages; `--priority 1` puts it before leftover coverage jobs. `pool fetch` it, then
   `protocol results --block development` writes the evaluator's `results/` and
   `snapshots.json`.
5. `evaluate`. The held-out block repeats step 4 and needs `--locked-protocol`.

The protocol also pins the code archive, the build key and the maker group. A job
that ran anything else is refused in step 4.

Tests: `replay/tests/test_hedged_maker_*.py`.
