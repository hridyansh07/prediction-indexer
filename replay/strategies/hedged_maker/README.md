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
| `accounting.py` | Lots, hedges, exits and money of one path |
| `output.py` | Row writer, strict reader and the independent money check |
| `evaluate.py` | The frozen evaluation across games |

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

Tests: `replay/tests/test_hedged_maker_*.py`.
