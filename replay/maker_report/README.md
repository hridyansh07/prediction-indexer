# Hedged maker report

Turns finished [`hedged_maker`](../strategies/hedged_maker/README.md) results into
static JSON for the browser pages in
[`targeter-ui/src/client/maker`](../../targeter-ui/src/client/maker). It reads
results. It never replays, and never decides anything.

All money is computed in Python. The browser gets exact decimal strings and only
places and formats them.

## Commands

Try the site with invented games:

```bash
python -m replay.maker_report synthetic --out /tmp/maker-report
MAKER_REPORT_DIR=/tmp/maker-report yarn workspace prediction-indexer-targeter-ui dev
# open http://localhost:5173/maker
```

Export real results. The first four inputs are the evaluator's own:

```bash
python -m replay.strategies.hedged_maker.evaluate --split SPLIT --block development \
  --results TREE --protocol PROTOCOL --snapshots SNAPSHOTS --evidence EVIDENCE \
  > development.json
python -m replay.maker_report build --split SPLIT --results TREE --protocol PROTOCOL \
  --snapshots SNAPSHOTS --evaluation development.json --out REPORT
python -m replay.maker_report verify REPORT
```

`--evaluation` can be given once per block. Leave it out and the block shows as "Not
evaluated". Held-out games also need `--locked-protocol`, and are refused without
their evaluation, so the site cannot show them before they were judged.

`TREE` holds the games to show. The evaluation must cover exactly the same runs. For a
report with both blocks, evaluate each block from its own tree and pass the parent of
both trees to `build`.

Use `--source bench --label ... --note ...` for anything that is not the full replay.
The label then stays at the top of every page.

A report holds measured results. Keep it out of the repository. The site build never
reads it.

## What the numbers mean

- **Net result** is the strategy's floor: contracts left open are valued at the worst
  normal end of the game (spec §5). It is not realized profit.
- **Edge when filled** compares our price with the hedge price at the moment the fill
  was confirmed. Prices that moved while the order waited are already inside it.
- **Edge when posted** uses the hedge price the order was posted against. The change
  while it waited is the difference, so posted plus change equals edge when filled,
  exactly. All three cover every fill with a readable hedge price and come before fees.
  The money line of the same name covers only contracts that were later hedged.
- **Prices after a fill** are read 1, 5 and 30 seconds later. Below zero always means
  against us: on the venue where we bought, the best bid for our side fell; on the hedge
  venue, the best ask for the other side rose. Averages are weighted by contracts. A
  reading is missing when either price was: `origin` had none at the fill, `empty` had
  nobody on that side, and `book`, `stale`, `route` and `end` are the strategy's own
  reasons (spec §7). `thin` means fewer filled orders or games than the study requires.
- **Filled orders per hour** divides orders with a fill by the time orders waited in the
  book. Two orders waiting at once count twice.
- An order that filled in part and then left counts under the reason it left.
- **Not hedged** is the same floor without hedges. It charges each fill its worst
  outcome, so it is always a large loss. It does not say what an unhedged maker earns.
- If one game has unknown exposure, the total is unknown (`null`). `conditional` holds
  the known part and is labelled that way.
- Refusal counts are checks, not orders. `quote_blocks` holds refused maker orders,
  `hedge_blocks` refused hedges and exits.

## Format, version 2

Version 2 added quote terms, later prices, order endings and the two refusal counts.
Every file has `version: 2` and a `kind`. Readers refuse anything else. A change to the
fields needs a new version. The same input gives the same bytes. Money and contracts are
exact decimal strings, times are seconds since the recorded window opened, and shares
are rounded to six places.

| File | `kind` | Holds |
|---|---|---|
| `index.json` | `maker_report_index` | source label, limits, study minimums, verdicts, one overview row per direction, fee, delay and fill assumption, and the list of games |
| `decision/<block>.json` | `maker_report_decision` | the evaluator's verdicts, every gate with its measured value and limit, the ones that decided, ranges, leave-one-out totals |
| `slices/<block>/<direction>.<fee>.<delays>.<path>.json` | `maker_report_slice` | sums over eligible games: money, markets, sports, hedge stages, hedge times, edges, later prices, order endings, refusals, risk, data quality, stops, and one row per game |
| `games/<key>/game.json` | `maker_report_game` | the game, its markets, and the result of all sixty views |
| `games/<key>/<direction>.<fee>.<delays>.json` | `maker_report_run` | one run: each filled order with its fills, later prices, hedge tries and money, plus order endings, refusals and capital through the game |
| `manifest.json` | `maker_report_manifest` | SHA-256 and length of every other file |

`<fee>` is `on` or `off`, `<delays>` is like `100-250` (posted order, then hedge, in ms),
`<path>` is `P`, `N` or `O`, and `<key>` is the first 16 hex digits of the SHA-256 of the
event ID. Lists with `columns` hold one array per row in that order.

## Checks before anything is written

- Runs are opened only through the strategy's strict reader and its independent money
  check, with the pinned snapshot.
- The money of each order is rebuilt from the ledger rows. The orders must add up to the
  verified summary.
- An evaluation must name exactly these runs, this protocol and these thresholds. Its
  totals must equal the export's own sums.
- An unknown gate, version or field stops the export. So do results written before the
  strategy recorded its observations. Those games have to be replayed.
- Files are written to `REPORT.partial` and renamed at the end. An existing directory is
  never overwritten.

Tests: `python -m unittest replay.tests.test_maker_report`. They build all 73 invented
games once, which takes about half a minute.
