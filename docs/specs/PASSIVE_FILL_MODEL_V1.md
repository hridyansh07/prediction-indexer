# Passive fills on the replay bench

Status: **proposed**. Stage 1 research rules accepted before strategy results:
post-drop cap, short-break imputation, displayed joins and smaller output.
Companion: [Hedged maker](HEDGED_MAKER_V1.md).

Given the **same** hypothetical post-only orders, report the time and quantity
credited to each order under three queue assumptions. Always return
`[pessimistic, neutral, optimistic]` (P/N/O), including zeroes and exclusions.
For each order at every prefix, cumulative filled quantity must satisfy
`0 ≤ P ≤ N ≤ O ≤ submitted`. This also orders totals in common units. It does
**not** order profit, inventory, individual increments or fill counts. These
are conditional scenarios, not confidence intervals or bounds on reality.

The main uncertainty is **who left the queue**. In one basketball window,
prints accounted for less than 0.2% of displayed size removed on either venue.
Do not fill on a disappearing quote. Require a print, link its volume to a
decrease once, then decide how much could have reached us. Record the first
and second observation times. Only the latter can produce an evidenced fill.
Keep the short-break stress assumption (§3) separate from trade evidence.

## 1. Boundary and inputs

Propose an opt-in passive simulator under `replay/economic_sdk/` alongside
the economic runtime. A future strategy drives it with intents and consumes
its ledger. **No change** to existing factories, defaults, manifests, hashes,
`FillPolicy`, depth walks, delayed probes or fee bridge. No new Risk, stream,
preparation, bench, corpus or capture fields. The names in §§2, 6–8 for new
policy, state and output are proposals, not fields to look up on today's wire.

* Bind [PreparedInput](../../replay/strategy_sdk.py) to the initial record.
  Require both `record` and `events` sections of [Replay Streams](../REPLAY_STREAMS_V1.md),
  validated terminal and the usual scope-boundary retention. Consume every
  retained cut, not episode openings or sampled profile files. Use
  [CutClock](../../replay/economic_intervals.py), `cut.risk_sequence`,
  `cut.body["market_events"]`, `cut.body["book_transitions"]` and `cut.books`.
  Only detached scalars and bounded mirrors survive callbacks.
* Resolve each selected `scopes[].members[].market_id` to its `books` by
  `(instrument, orientation)` against `plans`. Require one binary pair per
  market, both planned in the right lane, equal native scales within the pair,
  and [outcome_scope](../../replay/economic_sdk/outcomes.py) legs that partition
  one `EXHAUSTIVE` `full_game` space. Exclude missing, ambiguous, unpartitioned
  or void members with reasons. Only Kalshi and Polymarket (PM). No Limitless,
  periods, pooled markets or matching on names.
* Use exact integers. With plan scales `price_scale` and `quantity_scale`,
  write `U = 10^price_scale`, `Q = 10^quantity_scale`. V1 admits price scale 4,
  Kalshi quantity scale 2 and PM 6. Prices and quantities are native atoms;
  multiply before dividing and require exact division except where a floor is
  specified. No floats or rounding to a quote tick in book or trade processing.
* Pin scope selection, constraints, per-venue latency, fee inputs, schedule
  source and all policy values (§8). The quoting side sees only the causal
  public prefix, its issued commands and the clock. It must not branch on
  variant fills, future latency outcomes, later masks, later ticks or later
  catalogue observations. Static scope/settlement eligibility is a research
  cohort restriction, never a forecasting feature. Replay a frozen command
  tape for comparisons. A feedback policy changes the tape and loses the
  cross-path guarantee.

**One event, one prepared snapshot, one ledger per variant.** Use all half-open
scopes. [Preparation](../../replay/preparation.py) binds one `outcomes.document`
to the bundle, not a sequence of unrelated spaces. Pin its event, participants,
one full-game shape and ordered keys. [Scope bindings](../../replay/outcome_model.py)
select from it. Resolve each `MASKED` book to the effective
[claim_id](../../analysis/claims.py) of `leg.keys, leg.shape_id` after negation;
the stored `leg.claim_id` alone does not distinguish Kalshi NO. Compare the
two effective IDs **in native book order**, books, scales, venue and market ID.
Keep the original masks and assets of every inventory lot until settlement.

An added line can change all source ranks. Use only the jointly compiled
[bundle claims](TARGETER_BUNDLE_INDEX_V1.md), never join per-run IDs across
shapes or equate rank strings across documents. The fixed partition is a
settlement coordinate system, not a source of future quote candidates. If a
member cannot be bound, censor it, keep prior inventory on its original mask
and flag incomplete coverage. If no single common space exists, refuse joint
risk and admission, report `incompatible_space` and no event estimate. Never
stitch snapshots, remap by label, reset loss or drop old exposure.

## 2. Clock and lifecycle

Time is effective visible time in ns, **not** reconstructed exchange time.
Use window `origin.start_ns` or group `origin.visible_ns`. Raw times before
the run initialize mirrors only. Catch up timers strictly before the next
cut against the last detached views, before reading any later book into them.
Finish timers strictly inside the run even on a quiet tail. At equal time:

1. Advance membership first, including boundaries crossed in silence. Carry
   healthy unchanged members **without any action**: live and in-flight orders,
   ahead, links, age, timers, marks, fees and flow persist. On exit, identity
   change or break, close only that market's epoch (§3), censor pending evidence
   and flag possible fills. Freeze broken orders per §3. Re-entry starts fresh. A break
   in the first new cut still prevents service. Never reset inventory, cash,
   uncertainty or peaks. Expire orders, then apply due cancels in ID order.
2. Process all cuts in Risk order, each atomically checked for validity (§3).
   Within a good cut use `market_events` order, then FIFO linkage order (§4).
   Credit a linked slice immediately in that order, atomically across P/N/O.
3. Mature unmatched pieces whose deadline is now, oldest observation first.
   Sample due marks on the last committed view at or before now. Apply prior
   due placements by command ID, then take decisions by command ID. A zero-lag
   command takes effect immediately after its decision, never before a print
   already seen. A zero-lag cancel decided now cannot undo a fill.

Empty cuts cannot create decisions. Decision times are predeclared timers or
the end of a market-changing timestamp, not delivery polling times. This is
the same as-of discipline as [execution probes](EXECUTION_DELAY_V1.md#26-timing),
with explicit maker priority for ties. Never reorder a cut by venue timestamp,
wait for the next price to mark a quiet horizon, or revise a past decision.

**Commands.** Strictly increasing positive IDs. `place` freezes native book,
BUY/SELL, limit, quantity and optional absolute expiry at decision `d`. Allow
**one live or in-flight placement per economic side per market**, across all
prices and routes (§3). Reject `occupied` if any variant still holds that
slot. `cancel` names a placing ID, at most once, at or after scheduled arrival
and before expiry; terminal target is a no-op. Reject malformed tapes. No
replace: wait for cancellation, then place with new ID and priority. Validate
membership, health, grid, size and future expiry at decision.

* New arrival is `send + place_ns`; cancel arrival is `request + cancel_ns`,
  with fixed nonnegative venue latencies. No extra ack lag. At arrival validate
  membership, health, grid, size and expiry again. Reject a buy at or above
  the best ask, a sell at or below the best bid, and crosses against our own
  opposite orders. Use the **union** of possible resting orders across P/N/O
  for self-cross checks, so admission never differs. Missing opposite depth
  on an otherwise usable book is empty, not a synthetic price. No taker
  fallback. Decisions on an unhealthy market are blocked except cancels.
* An accepted placement joins after all public events at arrival. Keep
  remaining size and priority through partial fills and `cancel_pending`.
  An earlier scheduled cancel removes only what's left; expiry wins ties.
  End states are full, canceled, expired, rejected or censored. At exclusive
  event replay end censor every pending arrival, link, mark and open remainder,
  including actions exactly then. Report outstanding exposure and retain the
  settlement vector. No implied liquidation or success beyond the tape.
* A later quote crossing our limit is **not** a fill or a taker conversion.
  Leave the simulated order in place and flag the inconsistency. Assume
  sufficient collateral and pre-funded sell inventory; report changes from
  that baseline, not feasibility of borrowing or financing.

**Taker delay.** [PM market details](https://docs.polymarket.com/market-data/market-details)
and [order lifecycle](https://docs.polymarket.com/concepts/order-lifecycle)
describe a hold before a newly marketable order can match. A held taker
cannot freely cancel. This does not establish a hold on a passive maker's
entry or cancel. Read [execution_delays](../../replay/economic_sdk/execution_terms.py)
at decision, via membership and the last `execution_terms.changes` entry
with `from ≤ d`. Preserve observed zero and unknown (`null`) separately.
The [structural taker defaults](STRATEGY_EXECUTION_REALISM_CONTRACT.md) are
not maker latency estimates. **Assume** no additional maker hold: a reported
trade has already passed whatever taker delay applied. Do not shift it again,
backdate its eligibility, reserve size on taker submission or grant the maker
an advance warning. A maker may join or cancel during a possible hold. Whether
the venue locks liquidity earlier needs live evidence. Configured latency
is an effective visible-clock lag, including any assumed feed disadvantage;
it is not a measured network one-way time.

## 3. One economic book per market

Use the per-operation mirror pattern in [levels.py](../../replay/economic_sdk/levels.py)
and event scan in [transitions.py](../../replay/economic_sdk/transitions.py).
The decoder has already applied the cut. Retain the previous ladder; for each
`operations` decision pair its operations in order with `applied` delta events
of that key, checking side, price and change. Read `venue_time` from the event,
not the transition. `increase` and `decrease` are relative, `set` is absolute,
`delete` sets zero. Measure each `old > new` **before** netting within a cut.
Check validity and top against the decoder on touches, full ladders on anchors;
internal divergence, underflow or broken wire contract fails the attempt.
`snapshot` replaces state, never supplies a decrease. Ignore `duplicate`
observations, never use `not_authority` as depth. Only `observed` trades of
the planned lane and scales with a known `aggressor` qualify. This follows
[Risk dispositions](../../engine/crates/risk/src/lib.rs), not raw socket order.

| Venue | Native evidence | Common coordinates and passive side |
|---|---|---|
| [Kalshi normalizer](../../engine/crates/replay-normalizers/src/kalshi/event.rs) | Two bid ladders on one ticker: `outcome` YES, `complement` NO. Trade is at YES price; `taker_book_side=bid` requires YES, `ask` requires NO. | YES is reference. YES bid at p is bid p; NO bid at q is ask U−q. Bid aggressor consumes ask (NO bid); ask aggressor consumes YES bid. Never walk a nonexistent native ask. |
| [PM normalizer](../../engine/crates/replay-normalizers/src/polymarket/event.rs) | Two distinct assets. `last_trade_price` BUY → bid aggressor; SELL → ask. A `price_change` side is instead the displayed side. | Use lexicographically first native book key as reference. Flip bid ↔ ask **and** p ↔ U−p on the other token, including its aggressor. Consume the opposite of the transformed aggressor. |

Apply the same transformation to our native BUY (bid) or SELL (ask). Invert
it for fees and inventory: BUY NO is not a real short YES. Same-token buy/sell,
opposite-token buy/buy (mint) and sell/sell (merge) can compete for the same
economic liquidity; see [PM's exchange examples](https://github.com/Polymarket/ctf-exchange/blob/main/docs/Overview.md).
For example, BUY B at .60 can hit our BUY A at .40. Never pool different
conditions. The settlement mechanism and §9 support the projection, **not** a
guarantee of FIFO across routes. Kalshi documents [price-time priority](https://docs.kalshi.com/api-reference/orders/get-order-queue-position);
PM shared FIFO is a model assumption.

For PM require transformed ladders identical at initialization and after every
affected cut, and equal ordered transformed operation sequences for the pair
within a delivery (`reference.address.canonical_seq` within its pin). Check in
both directions, on changed keys incrementally after a full comparison. Do not
test halfway through a paired update. Feed **only reference-token** changes
to the linker. Trades can come on either token. Never sum the two displays or
invent the opposite trade. Distinct print references are distinct evidence,
even on identical signatures; the single decrease budget limits both. No
economic trade ID can be recovered reliably from these normalized fields.
Count equal complementary signatures as ambiguous (§9), not automatic duplicates:
pair opposite-token reports FIFO one-to-one within W on the same linkage key
and original quantity, independently of the decrease budget.

**Ticks are not scales.** [Kalshi ranges](https://docs.kalshi.com/getting_started/subpenny_pricing)
may be banded, including sub-cent steps; whole cents are on all documented
grids. [PM order entry](https://docs.polymarket.com/trading/place-orders) requires
the current increment and minimum. PM `tick_size_change` is validated but
[ignored](../../engine/crates/replay-normalizers/src/polymarket/message.rs) by
this normalizer. The wire does not supply a historical order-entry grid. Pin
an explicit causal per-market rule table (§8), not a GCD learned over the run.
For research, an exact join to displayed native size on that side is on-grid,
including sub-cent bids. Otherwise enforce the pinned grid. Use whole Kalshi
maker orders and PM .01 steps, minimum 5, in the main case (§9). Label
assumptions. Check again at arrival. Never snap or waive size or notional
minima. Without rules block entry. On a
rule change that invalidates a resting price, censor it rather than assume
grandfathering. Minimums govern entry, not each fill. [PM NEX](https://docs.polymarket.com/nex/trading-reference)
describes cancellation of remainders below .01. Independently killing such a
remainder in O can let N overtake O. V1 keeps divisible native remainders in
all three, flags PM dust and subsequent service on it as unreliable, and
makes no claim that this matches venue dust handling.

**Health.** Require both Risk books `usable`, correct scales, uncrossed
economic top (strict bid < ask when both exist), and PM agreement. A gap,
`invalidation`, recovery, conflicting snapshot, ambiguous operation mapping
or mirror break ends the matching epoch before service in that cut. A snapshot
identical to the prior ladder with no intervening invalidity is harmless;
if a snapshot decision subsumes deltas, treat that cut as a re-anchor, not
an operations cut. Reset evidence; no trade service until after re-anchor.
Require usable, agreeing books and fresh bases for both after mirror loss
or invalidation. A correcting snapshot can supply its own base. Quiet is
not a gap. Unsequenced feeds can hide loss.

**Pre-result reconnect rule.** Freeze all rests and placements in flight
at onset, including pending cancels. No new service or entry. Cancel, expiry
or arrival during the break cannot remove the uncertainty. At the first
valid re-anchor within **10 s inclusive**, end every frozen order. For an
economic bid p impute the entire remaining size when best bid < p or ask ≤ p;
for an ask p when best ask > p or bid ≥ p. Missing sides do not satisfy a
comparison. Otherwise cancel with zero incremental fill. Confirm at recovery,
at the native limit, across all paths (full or unchanged preserves prefix
order). No print budget, no initial mid. Hedge only from confirmation.
Without timely recovery, including departure or end, censor and mark exposed
paths incomplete permanently. No resumed priority. This stress assumption
avoids discarding games on routine slate reconnects; it is not observed flow.

## 4. Link once, in either arrival order

Maintain two residual FIFOs per `(event, epoch, market, passive side, price,
floor(event_ns / 1,000,000))`: prints and positive decreases. Kalshi requires
`exchange_event` on both. PM requires `trade_report` and `book_update`;
equal millisecond here is **inferred linkage**, never exchange simultaneity
or an ordering rule ([venue event time §7](VENUE_EVENT_TIME.md#7-how-to-use-these-times)).
No `sent_ns`, snapshot clock, nearest-price or nearest-time fallback.

1. Save each item's visible time, Risk sequence, market-event index, original
   and remaining quantity, pre-cut top and, for a decrease, pre-operation
   displayed size D. Before admitting it discard already expired residuals
   per §2. Against the opposite FIFO repeatedly take the minimum residual,
   subtract from both, pop exhausted heads and queue only a leftover. Each
   intersection is one slice. The inclusive visibility window W is **100 ms**
   from the earlier item, not extended on partial use. Both arrival orders
   follow exactly this rule. The historical book changes immediately; queue
   service waits for the second item. A decrease does not also advance the
   queue as a trade on first sight.
2. At the second item serve §5 once with that slice. Require the order was
   already resting before the first item and continuously eligible through
   the second. A join between them gets no service or ahead reduction. If a
   cancel/expiry splits the evidence, record an uncertain race, no retrospective
   fill. Keep recent exits for W for this check. Record both references and
   visible times, never use the earlier timestamp as the fill time. Delayed
   confirmation can miss real fills, especially on fast cancels.
3. Only the unmatched **decrease residual** at deadline becomes a cancel
   proxy, for orders already there at its observation and still resting.
   Use its original D, residual R and current ahead. No retroactive replay of
   intervening trades. Unmatched print volume supplies **no** queue movement
   or fills; report it and flag possible missed exposure on eligible orders.
   A missing required clock or unclassifiable print is unlinked immediately;
   an unclocked decrease earns no cancel credit. At epoch or replay end
   classify pending pieces as censored, not cancels. No match across epochs.

At close check both volume identities per market, in native quantity atoms:

```
prints = linked + unmatched + censored_print
drops  = linked + cancel_proxy + unclocked + censored_drop
```

Count only in-epoch, authoritative, scale-compatible inputs in these sums.
Count skipped observations separately, including invalid, duplicate and
wrong-scale records. Treat a missing aggressor as unmatched, with both sides
potentially affected. Late or netted updates, unrelated same-ms cancels and
identical prints can still misattribute flow. In particular [Kalshi trades](https://docs.kalshi.com/api-reference/market/get-trades)
may include off-book blocks. The normalizer validates `is_block_trade` but
[TradeEvent](../../engine/crates/domain/src/event/trade.rs) does not carry it
or `trade_id`. Requiring a same-side decrement
limits, but cannot eliminate, contamination. Report this assumption; do not
invent a block filter or infer settlement from a print.

## 5. Queue and conservation

Join at the back: ahead A = displayed size at our price, possibly zero, in
all variants. Never write our size to the book. Additions go behind us.
Only at maturity of a positive unlinked residual, for an eligible order at
that level, set `A = min(A − credit, D − full_drop)` using current A and original
pre-operation depth D. The cap is displayed depth immediately after that
operation, even on a mixed drop. Do not cap on sight or subtract the
linked portion again. A fully linked drop has no maturity step.

| Variant | Credit for residual R out of pre-drop D > 0 |
|---|---|
| Pessimistic | 0. Cancels behind us except as forced by the cap. |
| Neutral | `floor(R × min(A,D) / D)` native quantity atoms. Proportional cancellation, rounded down independently per drop. |
| Optimistic | `min(A,R)`. Cancel ahead first. |

When R = D all three reach zero even if the level has re-formed. New size
is behind survivors but ahead of a fresh join, which ignores the old drop.
No drop alone fills. Aggregate levels reveal neither order IDs, age, hidden
size, cancel location, amendments nor private fill partitions.

**Spend each linked slice V once per variant.** Only the eligible order on
the consumed side can receive it. At price pay `e = min(A,V)` outside first,
subtract e from A, then fill `min(remaining,V−e)`. Through (our bid above a
sell print or ask below a buy print), assume the better queue was passed:
clear A and fill `min(remaining,V)` even if stale depth remains. Worse prices
get nothing. Fill at our native limit. Discard unused volume. Slices partition
at most the print, even across cancellations and many decreases.

**Prefix proof.** Among survivors `A_P ≥ A_N ≥ A_O` initially. Each maturity
map is nondecreasing in A (the neutral floor grows by at most one per atom),
ordered pointwise and capped identically. Trade subtraction with floor zero
and through resets preserve order. Thus service available before clipping
is ordered the other way. Adding it to ordered cumulative fills and capping
at the same submitted quantity preserves `P ≤ N ≤ O`. Finished faster paths
stay full. Shared admission, eligibility and exits preserve the induction.
There is no earlier own competitor to divert service in just one variant:
barrier coupling would do nothing. Do not apply this proof to feedback runs.

**Small-order domain.** Assume no impact or response. Flag orders larger
than 5% of depth at their price or 1% of same-side linked volume across
prices confirmed in `(arrival−60 s, arrival]`. Flag zero denominators,
incomplete healthy history or own fills above 5% of a print cumulatively in
any variant. Use integer cross-products. Report flagged orders and size;
never clip to pass. These are stress screens, not measured impact thresholds.

## 6. Maker fees and the balance ledger

Use the [Fee SDK](../../replay/fees/README.md) directly. The existing
[fee bridge](../../replay/strategies/_shared/fee_bridge.py) passes `Role.TAKER`.
Reuse its binding, asset, exact notional and pinned resolver conventions,
not its taker assessment or basket netting. Require a unit payout in the
bound native quote asset. For every positive order × slice × variant:

* Build a [HypotheticalFill](../../replay/fees/domain.py) with `Role.MAKER`,
  original instrument, orientation, side, native limit as price and probability,
  actual partial quantity, exact gross notional and confirmation `event_time`.
  Use the colon-joined experiment hash, placing ID and variant name
  as order key and `counterfactual_revision`; append a colon and the zero-based
  `fill_index` for `fill_id`. Set `new_order` only on the first fill.
  Keep state through scope changes. This partition is an estimate, not a reconstruction
  of the venue's individual fees.
* Call [FeeEngine.assess](../../replay/fees/engine.py) with `order_state=` from
  this key only, initially `None`. Pin member class, catalogue identity and
  reference time, engine identity, account and instrument economics. No builder,
  rounding refunds, account rebates, maker incentives or liquidity rewards.
  An applicable PM taker-only schedule establishes zero maker platform fee;
  absent evidence does not. Kalshi maker-enablement and balance rounding both
  matter even where platform fee is zero. Preserve evidence, assumptions and
  assessment identity. A frozen current schedule is not historical evidence.
* Start each variant at zero incremental balances. For native side sign
  s = +1 BUY, −1 SELL, limit p and filled atoms q, gross position changes by
  `s q / Q`, gross quote by `−s p q / (U Q)`. Net uses signed `net_deltas`
  **instead**, including any quantity charge. Preserve native asset identities,
  never equate USD, USDC and pUSD. Scale balances exactly to 18 decimals.
  Missing economics, unrepresentable notional, unexpected asset, unknown fee
  or absent net deltas leaves the gross fill visible and affected cumulative
  net results null thereafter. Never substitute zero. Malformed bindings or
  inconsistent arithmetic fail validation, not a fee waiver.

## 7. Adverse selection and risk

**Mark every fill** at 100 ms, 1 s, 5 s and 30 s from confirmation. Use the
native outcome's doubled midpoint M = bid + ask; for the other outcome use
`2U − M`. M0 uses the view immediately **before the earlier evidence cut**,
never an older mid if that view is one-sided. This avoids bias from the
execution. Mh uses the committed view as of the horizon (§2). Store these
signed numerators in twice price × quantity atoms, denominator `2 U Q`:

```
spread captured = s q (M0 − 2p)
adverse move    = s q (M0 − Mh)       # positive costs the maker
gross mark-out  = s q (Mh − 2p)       # spread captured − adverse move
```

These are mark-to-mid changes, not liquidation prices. For net store
`2 U × net quote change + net position change × Mh` using scale-18 changes
from this fill, denominator `2 U × 10^18`. No intermediate division.
A missing initial mid nulls spread and adverse move;
a missing horizon mid nulls adverse move and mark-out. Crossing a health
break, market exit or replay end nulls the horizon. Report valid,
missing and censored quantity per horizon. Aggregate signed sums and matched
quantity separately, never average missing marks as zero. Do not compare
spread and drift on different samples.

**Inventory is a step function.** Update balances and risk internally on
every fill and live-size change. Between changes retain the last
balances, include the quiet tail and report closing balances, peak absolute
position per native outcome and time integral of signed position (scale-18
atoms × ns). No cross-token netting of positions or collateral transfers.
At each change, for each quote asset independently and every normal outcome k
in the common space, evaluate

```
value[k] = cash + sum(position[j] for j whose native leg.keys contains k)
worst    = min(value[k])
loss     = max(0, −worst)
```

Apply to gross and, if known, net. Keep the first minimizing key in space
order and the maximum loss seen. This is worst **settlement of filled
inventory** relative to initial endowment, not margin or worst execution.
Also show open-order stress: subtract from each gross `value[k]` the sum
of negative-only impacts of filling all harmful live remainders at their
limits, including pending cancels. For a BUY that loses, cost is p per unit;
for a SELL that wins it is U−p; otherwise zero. Take the same minimum and
loss. Do not assume favorable offsets, queue advancement or future fees.

**Unknown exposure persists.** Log bad intervals per market, including quiet
time and the time to recovery or end. On a break record per-order remaining
size as a possible unobserved fill in `[0, remaining]`, including orders in
flight through the break. Report §3 imputations separately, including their
quantity and normal floors with and without imputed cash, fees and payouts
on the same tape. Short resolved breaks alone do not invalidate the modeled
path. These ranges overlap, are not additional fills and must never be summed
as independent trades. A break over 10 s, missing recovery, departure, identity
or grid change, or end-of-event censor with possible exposure labels the
portfolio path incomplete through settlement: keep conditional ledgers and
stress on modeled fills, but the unconditional risk and realized P&L are
unknown. Recovery restores the ability to model fresh orders, not knowledge
of inventory. Report bad duration even with no orders. Censoring at replay
end is unresolved beyond the experiment, not an assumed successful cancel.

**Bounded gaps do not make a path unknown (A16).** A split cancel race or an
unlinked eligible print has a known maximum size. Per variant, possible is
`min(remaining, max(0, size − ahead))` at price and `min(remaining, size)`
through, using the order's current ahead and remaining (as of its end if
finished). Add it to coverage `missed`, never to fills, queues or balances.
Record the incident with these numbers, or no row when all are zero. Each event
is assessed alone, so several gaps on one order can over- or understate their
joint effect. `missed` is a screen for that order, not a proven cumulative bound.

**Voids.** Follow [outcome masks §3.5](../OUTCOME_MASKS_V1.md#35-void-and-cancellation).
Report `UNSUPPORTED_SHAPE` with `VOID_UNSUPPORTED` for known void/canceled
markets, never price them. Masks are static and can miss later voids. Every
result is `normal_resolution_only`. If later independently adjudicated void,
retain the simulation for diagnostics and exclude that game from realized
comparisons, reporting excluded count and exposure. Do not assume a refund,
50¢ settlement, matching rules across venues, or zero fees. Never feed a
later void back into the order schedule.

## 8. Proposed closed V1 contract and resource budget

Step 1 exposes a streaming SDK ledger, not a strategy or publisher. For later
standalone validation use `passive.ndjson.zst` and `passive.json` (manifest
last). Use [encoded](../../replay/preparation.py)
plus LF, [LineWriter](../../replay/strategy_sdk.py) and
[finish_frame](../../replay/economic_sdk/framing.py), one checksummed level-3
Zstandard frame, fsync/rename and directory fsync, then durable manifest.
No success before terminal, independent read and the normal attempt commit.
Reject other versions, unknown, duplicate or missing keys, noncanonical bytes,
bad references, wrong units, impossible transitions, invalid nulls and
unreconciled totals. Never extend an existing strategy schema in place.

Each list below gives **all** keys. Unless stated, numbers are unsigned
canonical decimal strings, signed quantities use a leading minus only for
negative values, no leading zeroes or negative zero. Times are u64 ns.
`version` is JSON integer 1. Flags are sorted unique arrays of the strings
specified below. `T(X)` is a fixed length array in P/N/O order; `?` permits
JSON null only for absent/inapplicable evidence. IDs and codes are strings,
hashes lowercase SHA-256 hex. Booleans never stand for numbers.

* Manifest: `{version, snapshot_sha256, event_id, shape_id, outcomes_provider,
  settlement_model, policy, source_sha256, fees_sha256, experiment_sha256,
  commands_sha256, stream}`. Event and shape per §1 (null if unavailable). Provider
  copied from `outcomes.provider` (null if absent); settlement label per §7. `source_sha256`
  pins the external command tape or causal producer and settings;
  `fees_sha256` pins semantic fee inputs (§6, no paths). Hash canonical LF
  JSON of the preceding fields through `fees_sha256` for the experiment ID,
  and `[t_ns,body]` for each command in order, one LF each, for `commands_sha256`.
  `stream` uses the existing frame identity shape
  `{logical:{sha256,byte_length,records},stored:{sha256,byte_length}}`
  with JSON integer byte and row counts. Times, policy, assumptions and
  model version, never execution host or wall duration, determine identity.
* Policy: `{version, markets, latency, rules}`. `markets` is a sorted unique
  union of selected market IDs. `latency` has exactly `kalshi` and `polymarket`,
  each `{place_ns,cancel_ns}`. Rule rows `{market,from_ns,bands,step,min_qty,
  min_notional,source}` unique sorted by market and effective visible time;
  source `observed|assumed`. Bands are sorted disjoint `[lo,hi,tick]` triples
  of native price atoms, lo inclusive, hi exclusive, grid anchored at lo.
  Validate submitted native price strictly inside (0,U), positive quantity
  divisible by positive step, quantity at least min_qty and price × quantity
  at least min_notional in product atoms. Explicit zero disables that minimum.
  Rule updates take effect before the time's cuts; no future-derived default.
  W, screening thresholds, horizons, variants and tie policy are V1 constants.
* Each stream row: `{n,t_ns,scope,kind,body}`. Scope is the zero-based prepared
  index at emission (last for terminal rows); `n` starts at 0 without gaps. Write
  in §2 order, breaking remaining ties by market ID, native book key, order
  ID, then horizon. Link service order overrides ID order. A `ref` is
  `[risk_sequence, index_in_market_events, visible_ns]` with zero-based index.
  A `book` is `[instrument,orientation]`. An `asset` is the Fee SDK identity
  `[kind,chain,token]`. Scope, plans and rules supply units. Where economics
  are absent keep gross in a separate unbound market ledger, asset null;
  do not combine it with other markets. Keep command, order, incident and mark
  callbacks for SDK validation only. Persist fills and terminal summaries,
  not per-transition risk. Report marks by due time then fill row number. At end
  close intervals and orders, flush marks, then inventory, portfolio and
  coverage in that order, each sorted by its identifying fields.

| `kind` | Exact `body` | Emission rule |
|---|---|---|
| `command` | `{id,action,target,book,side,price,qty,expiry_ns,delay_ns}` | §2 decision; `place` or `cancel`; target ID null for place; book through expiry null for cancel, otherwise native `BUY`/`SELL` with nullable expiry; delay is nullable observed taker delay at decision. |
| `order` | `{id,event,remaining,ahead,flags}` | Placement ID, T(event), T(size), T(barrier?). Events `rest`, `cancel_pending`, `cancel`, `expire`, `reject`, `censor` or `noop` per variant. Null barrier when not live. Terminal rows show unexecuted quantity. Full is implicit at zero on a fill. |
| `fill` | `{id,trade,drop,print_qty,drop_qty,slice_qty,mode,before,qty,cumulative,fee,flags}` | One per order receiving any quantity. Two refs, original quantities, intersection, `at` or `through`, T(ahead?), T(increment), T(total), T(fee?). For `imputed` both refs, all three evidence sizes and ahead entries are null. Row n is fill ID for marks. |
| `mark` | `{fill,horizon_ns,mid0,mid,spread,adverse,gross,net,reason}` | One per fill row per horizon. Nullable doubled mids; four T(signed?) numerators per §7. Null for no fill. Reason in precedence order `break`, `end`, `no_mid`, `ok`. At epoch end flush affected marks in fill/horizon order. |
| `incident` | `{market,id,reason,from_ns,until_ns,possible}` | Health interval emitted at close, or point diagnostic on discovery. ID nullable for market-wide incidents; `possible` T(upper size) per affected order, null if inapplicable. Include an order incident at onset, not just at recovery. |
| `inventory` | `{market,book,claim,close,peak_abs,integral,net_close}` | Per admitted book and original effective claim at end, including departures. T(signed), net nullable. |
| `portfolio` | `{asset,market,cash,net_cash,worst,key,net_worst,without_imputed,net_without_imputed,max_loss,net_max_loss,max_stress,incomplete}` | At end per ledger; market null unless unbound. Triples, including first minimizing gross key and both floors excluding imputation; net nullable. |
| `coverage` | `{market,prints,drops,linked,unmatched,cancel_proxy,unclocked,censored_print,censored_drop,skipped,ambiguous,bad_ns,filled,imputed,missed,flagged_orders,flagged_qty,marks}` | Per selected market at end. Native atoms (§4); skipped and ambiguous are counts. Fills, imputed subset, missed (§7), flagged orders and flagged filled sizes are triples. Marks sorted by horizon. |

`fee` for positive quantity is `{assessment,evidence,assumptions,charges,
quote_delta,position_delta,reason}`. Assessment is nullable identity hash,
evidence the SDK value or `unknown`, assumptions sorted strings, charges
sorted `[component,asset,amount18]` triples. Both signed deltas null iff
reason is `binding`, `precision`, `asset` or `unknown`; otherwise null reason.
Zero quantity has null fee. Each coverage marks element is
`{horizon_ns,valid,missing,censored,spread,adverse,gross,net,net_qty}` with
T(quantities) for valid, missing, censored and net_qty, T(signed sums) on
common two-mid support, net on known subset. Use null sums for empty support.
Missing covers absent mids, censored covers break/end. Flags and incident
reasons are `grid_assumed`, `no_rule`, `off_grid`, `size`, `cross`, `self_cross`,
`book_cross`, `dust`, `depth_limit`, `flow_limit`, `print_limit`, `short_history`,
`invalid`, `recovery`, `mirror`, `anchor`, `unlinked`, `race`, `event_end`,
`occupied`, `departure`, `identity_change`, `incompatible_space`,
`UNSUPPORTED_SHAPE` or a prepared mask status. Record exclusions explicitly.
Emit an incident on first acquiring an unreliability flag outside an order or
fill row. Propagate these flags (§§2–5) to subsequent fills; count any resting
order ever flagged and its entire filled size once, including earlier partials.
Use the same flag set across variants, taking the union on the affected order.

**Audit.** At publication require structural checks, independent reconciliation
of net cash plus payouts to attribution and byte-identical rerun. A structural
reader cannot detect omitted prints or validate unrecorded queue advances.

**Bounds and expected work.** Use [StateBudget](../../replay/economic_sdk/bounds.py)
before retention, including mirrors, timing queues, metadata, fee state and
outcome vectors. Keep the 1 GiB detached limit, 8 MiB manifest, 64 KiB lines,
2 million rows and 512 MiB logical stream. Proposed additional caps: 256
markets, 4,096 outcome keys, 100,000 commands, 512 active/in-flight orders
(two per market), 250,000 combined residuals, recent exits, signatures and
60 s flow entries, 100,000 pending marks. Exceeding **any** cap fails before
growth, no eviction of live state or output truncation. Free matched/expired
pieces promptly; expire matching signatures after W. Keep only compact final
order counters until event end, never the tape or all fills.

One scan with one mirror/linker shared among variants. With E events, L levels
in snapshots, J intersections, C cancel maturities, F fills, H horizons and
K outcomes: target expected linear
`E + L` mirror/FIFO work with fixed-scale price indexing, plus at most
`3 (J+C)` service visits by side, `3 K` work per
fill or live-size change with incremental payoff vectors, and heap work
logarithmic in pending timers per insert/pop. Also budget fee calls and
`F × H` marks. Memory scales with current depth, recent flow, timers, orders
and asset × outcome cells, not tape length. For §9 expect ~5.81 million
selected delta visits, ~1.30 million drops and ~14.5 thousand initialized
prints before Risk filters. No measured runtime yet; benchmark
elapsed time, peak charged bytes, peak RSS and output bytes against a profile-only
pass on identical pins, and separately stress bursty flow and long quiet tails.

**Shared paths (A17).** `PassiveEngine` owns one mirror and linker per market
and serves any number of `Path`s. Each has one variant and its own latency,
slots, orders, queues, print credit, `coverage` and `incomplete`. It has no
rows, marks or fee ledger; the strategy accounts from events. The frozen
P/N/O tape is one three-variant path on the same engine.

* `path(label, variant, latency, listen)` registers before the first cut.
  `place` and `cancel` return an ID and take effect in this time's decision
  phase, so a callback cannot disturb the evidence being served. Cancel once,
  after `rest`; canceling a finished order is a no-op. `listen` gets `rest`,
  `reject`, `cancel`, `expire`, `censor` and `fill` (`at|through|imputed`).
* After §2 step 3, `timer(at, rank, callback)` runs by rank, then
  `commit(now, names)` once per time with a book, binding, health or rule
  change. Commands queued by a callback are decided before the next callback.
* Markets expose `usable`, `top` and `ladder` in native terms; `updated` holds
  each venue's last accepted book update. Commands are uncapped; each order is
  charged to StateBudget until W after it stops resting.

## 9. What the capture establishes

One US basketball bundle, `bundle_c8c467188aaf355817db8d88`, 2026-12-20
02:00–02:30 UTC. Four intersecting target selections agreed: 64 Kalshi
tickers and 65 PM pairs (3 moneylines, 66 spreads, 60 totals in all). The
prepared full-game space had 1,783 normal outcomes. Streamed the local
canonical and schema-4 derivative with logical and stored identity checks
(13,180,448 and 22,010,052 lines across the window). This is a **diagnostic
on normalized observations**, not a run through Risk, a maker backtest or a
calibration set. No live API requests.

Start each denominator only after seeing a Full for both native books in
this window. Apply deltas in captured order, replace on Full, exclude snapshot
differences and REST audit anchors. Use YES coordinates and one PM token
(first subscription ID; switching reference just reflects both sides).
Count negative operations, not net changes per second. FIFO-link in either
order by §4's price, side, venue millisecond and inclusive 100 ms window,
without scope cuts, health resets or simulated orders. For each print use
the **first** linked decrease for lag and pre-decrease depth, nearest-rank
percentiles; quantities below are contracts/shares, not dollar volume.

| Observation | Kalshi | Polymarket |
|---|---:|---:|
| Selected prints / initialized prints | 19,501 / 12,450 | 2,140 / 2,087 |
| Initialized prints linked in full | 12,450 | 2,087 |
| Distinct decreases touched / total | 12,397 / 512,144 | 1,422 / 787,014 |
| Linked / removed quantity | 1,816,225.74 / 1,120,041,933.60 | 433,973.449943 / 682,053,657.313645 |
| Share of removed quantity linked | 0.16216% | 0.06363% |
| Decrease first / print first | 10,408 / 2,042 | 9 / 2,078 |
| Absolute visible gap p50 / p99 / max, ms | 0.410075 / 6.456657 / 76.535285 | 0.095231 / 2.747734 / 6.101799 |
| Median print size | 10 | 25.169129 |
| Print size / displayed quantity p50 / p90 | 2.067% / 100% | 9.615% / 99.998% |
| Prints touching any decrease with aggressor reversed | 5 | 0 |
| Linked fraction of print **volume** with W = 5 ms | 96.006% | 99.900% |

* **Direction and attribution.** The wrong-side control strongly supports
  the mapping. An independent grouping by market, price, passive side and
  venue millisecond gave 7,318 / 1,405 print-bearing keys; 7,126 / 1,302 had
  exactly equal aggregate decrement and print quantity. The rest had excess
  decreases. Dropping the millisecond condition still linked all volume but
  paired 19 / 4 prints with first pre-drop depth smaller than the print,
  versus 0 / 0 with it. Perfect linkage here does not identify individual
  executions, nor make every residual a cancellation. Earlier [PM evidence](VENUE_EVENT_TIME.md#1-evidence-2026-10-07-measurement)
  puts report time a median 23 ms after nearby changes. The strict gate may
  miss much of another feed era. Publish linkage coverage on every run.
* **Mirror.** All 4,015,736 PM delta children in 1,376,805 deliveries paired
  exactly under reflected side and price, same quantity and per-token order.
  Whole ladders agreed on 1,065,627 initialized market-delivery delta checks
  and 2,727 Full checks. This argues against counting two queues. Only one
  complementary print pair shared transformed side, price, time and size;
  that does not prove duplication. No nonempty transaction hash on 2,140 PM
  prints. All 19,501 raw Kalshi prints had block flag false.
* **Resets and price grids.** 100 of 128 repeated Kalshi native Fulls and
  172 of 2,756 repeated PM Fulls differed from the reconstructed ladder. Do
  not infer fills or cancels from corrections. All 1,792,676 Kalshi delta
  prices were cent multiples. 714,708 of 4,015,736 PM children were sub-cent,
  all prices multiples of .001. Raw PM had 24 tick-change notifications, all
  .01 → .001. A constant cent **book** tick would lose evidence.
* **Delay.** Indexed execution terms showed zero for all 65 selected PM
  markets; Kalshi terms were null. This contradicts a universal sports delay,
  not the market-specific lookup. It tells us nothing about live cancel lag.
* **Kalshi sizes.** Fractional / all prints (below one): KXNBAGAME
  8,550/11,437 (2,371), KXNBASPREAD 1,573/3,837 (621), KXNBATOTAL
  2,320/4,227 (1,516). Pin .01 minimum and step for IOCs/exits on these
  series, **assumed, supported by prints**. Use whole contracts absent prior
  fractional evidence for a series. Never learn eligibility from future prints.

### Calibration and smallest discriminating live check

First repeat the above by sport, market family, depth, in-play phase, date
and normalizer version. Compare W = 5/25/100 ms, sign reversal, unmatched
volume, queue caps, size flags, timing races, missing marks and held-out
coverage. Treat PM clock regimes separately. No tuning on the evaluation
window. Fail a run's **interpretation** as a fill-rate estimate if linkage
is poor: proposed review floor 95% of classified print quantity per market;
no prints means no support. Keep the rows either way. Public data can test
these identities and sensitivity, not priority, hidden size, true cancel
placement, response to our order, private latency or fee partition.

No live test is authorized here. With separate approval, use one liquid
binary market per venue, one genuine minimum-permitted, risk-capped,
post-only order at a time. Synchronize clocks; save send, acceptance,
private fills and fees, cancel request, effective cancel/ack and public tape
for both sides. First seek a join with visible depth, an addition behind,
then a depletion without a print and a subsequent same-price trade that
separates P/N/O. On Kalshi compare private queue position before and after
the depletion. On PM compare private fill size/timing with projections from
both tokens. Separately seek a cancel racing natural opposing flow on a PM
market with a **known positive** delay. Never self-trade or manufacture flow.
Strip identified own contributions when comparing public depth, otherwise
mark the trial ambiguous. A single separating trace can falsify a rule; no
such trace is inconclusive. Repeat on independent orders to estimate rates
and latency tails. Public prints plus maker acks alone cannot establish when
an anonymous taker submitted; proving a hold-time lock requires venue timing
evidence or a sanctioned test environment with both sides observable.

## 10. Acceptance cases, worked by hand

Fixtures only: at a prescribed time a trivial quoter posts a fixed quantity
at best bid minus a fixed number of valid ticks (ask plus ticks for a sell),
or skips absent depth. No repricing loop. Use scripted commands for lifecycle
edges. Unless noted use valid, funded, single-scope orders, quantities in
whole contracts, sufficient opposite depth and a valid tick. `T(v)` below
means a linked v-print and v-decrease, not a book-only event. Additions are
behind resting orders. An unpaired decrease marked mature waits W. Show
**cumulative fills** in P/N/O order; `all x` means `[x,x,x]`. Prior to the
first stated fill and on each no-service step the previous triple persists.
Stress flags do not suppress these deliberately large toy orders.

| Case | Tape and arithmetic | Expected cumulative fills |
|---|---|---|
| A. Cancel split and partial | Bid size 6 behind 10. Add 10, drop 10, mature. Neutral credits `10×10/20=5`, ahead `[10,5,0]`. `T(7)` pays external `[7,5,0]`; add 7 then `T(5)` pays `[3,0,0]` and hits remaining `[6,4,0]`. | Drop `[0,0,0]`; first `[0,2,6]`; next increments `[2,4,0]` give `[2,6,6]`. |
| B. Empty and reform | Size 3 behind 4. Delete 4, add 6, mature old 4. `T(3)`. Repeat canceling and rejoining before maturity after the add. | All 0 on deletion. Survivor ahead all 0 at maturity then fills all 3. Rejoin ahead all 6 then all 3, fills all 0. |
| C. Through and slot | Bid 4 at .41 behind 3. Try another at .40 in flight and again while resting. Sell `T(2)` at .40, then `T(1)` at .41. | Both duplicate attempts rejected all 0. Original fills all 2 then all 3 cumulative at .41. |
| D. Partial cap | Native atoms: size 4 behind 8, add 2, drop 7. Before maturity ahead all 8. Credit `[0,5,7]` then cap at 3. Add 4 and `T(4)`. | Ahead `[3,3,1]` at maturity, fills all 0 then `[1,1,3]`. |
| D2. Mixed drop | Native atoms: size 4 behind 8, add 2, drop 8. Link 3: ahead all 5. R = 5; credit `[0,2,5]`, cap at 2. Add 4 and `T(4)`. | All 0 through maturity, ahead `[2,2,0]`, then `[2,2,4]` filled. |
| E. Either order, one residual | Size 5 behind 2; add 8. Drop 8 and two prints 2 and 3 at that key within W. Run drop first and drop last. Slices 2,3 pay 2 outside then 3 inside. Residual 3 matures with ahead zero. | First slice all 0, second all 3 only on confirmation, then unchanged. Reversing receipts changes times, not totals here. Duplicate disposition adds zero. |
| F. Latency and cancel | Times in ms. Decide 0, arrive 10 at an empty bid, add 8 at 11. Cancel requested 12, due 20. Print/drop 13/14 size 2. Next pair 19/20 size 3. Order size 5. | All 0 at 13, all 2 at 14 while cancel pending. Cancel wins tie at 20, all 2 final; race `missed` all 3, path still complete. Expiry 20 instead gives the same result. |
| G. Cancel then place | Both lags 2 ms. Size 3 arrives at 2 on empty level; add 5. Cancel requested 3, due 5. Place again at 5, arrive 7. `T(2)` at 4, `T(1)` at 6, `T(2)` at 8. Expire at 9. | Old all 2, canceled; no service at 6. New ahead all 2 at 7, expires all 0. Marketable arrival rejects all 0. |
| H. Native sides | Kalshi BUY NO .60 size 3 at empty level, add 4 NO. YES bid-aggressor `T(2)` at .40. Separately PM BUY A .40 size 3, add 4 mirrored shares. BUY B `T(2)` at .60 with both reflected updates. | Kalshi all 2 NO at .60, PM all 2 A at .40, not 4. Repeating with wrong aggressor and same drops gives all 0; a lone PM mirror child breaks health, all 0. |
| I. Missing evidence | Size 4 at empty bid, add 6. Drop 2 alone, then a print 2 more than W later, no new decrement. In a fresh run split a pair by exactly W, then W+1 ns, then by a join. | Lone drop and late print all 0; exact W all 2; W+1 all 0; join between receipts all 0. No later correction. |
| J. Recovery | Size 4 rests from 1, add 5, `T(1)` at 2. Gap at 3, print 2 at 4, valid re-anchor at 8, `T(2)` at 9 (seconds). | All 1 until recovery. Adverse: all 4 including 3 imputed; otherwise all 1. Neither resumes. Crossing marks null. Repeat at 10 s inclusive, later or missing: only late/missing leave unknown all 3. In flight at break: adverse imputes all 4. |
| K. Rounding | Native atoms: ahead 3, add 2, mature drop 2. Neutral credits `floor(6/5)=1`; ahead `[3,2,1]`. `T(3)` against order of at least 3 atoms. | `[0,1,2]` atoms; no fractional credit carried. PM dust diagnostic if applicable. |
| L. One print across scopes | Size 6 behind 1, add 6. Sell print 5, drop 2, healthy boundary, drop 4 within W. | All 0 then all 1 then all 4. Residual 1 matures without service. On departure or claim change instead, all 1 retained, possible all 5, no second service. At .40 cash −.40, worst loss .40 still counts. |
| M. PM hold and grid | A size-5 bid joins an empty .40 level at 10 ms, then 5 shares add behind. Confirm an opposing `T(2)` at 20 ms. Repeat with decision terms 0, 1,000 ms and null. Separately, a .401 order valid at decision faces a .01 grid at arrival. | All 2 at 20 ms in each delay run, never at 1,020 ms. Off-grid arrival all 0. |

**Economics control (all three).** A size-2 BUY at .40 ahead of a later
addition of 2 gets all 2 on `T(2)`. With .40/.44 before and .36/.38 at 1 s,
spread = +.04, adverse = +.10, mark-out = −.06 total. Reverse to SELL at .44
with the same mids: +.04, −.10, +.14. BUY cash −.80 and position +2 give
normal values −.80 and +1.20, worst loss .80. Buying two complementary units
at .55 in the same quote asset gives +.10 either way, loss zero; in separate assets
losses remain .80 and 1.10. With evidenced zero fee net equals gross. With
missing fee evidence all 2 still fill, net null. An unfilled live BUY 2 at
.40 alone gives filled loss zero but stress .80. A known void has no priced
orders, never a zero-loss sample.

**Partition control (all three).** For that BUY, pin Kalshi maker-enabled,
multiplier 1, non-direct, no refunds. One `T(2)` costs .0084 platform plus
.0016 rounding, net cash −.81. Two `T(1)` slices give cumulative all 1 then
all 2; each costs .0042 plus .0058 rounding, net cash −.82 total. The final
gross inventory is identical; the net result is not.

Implementation gates: assert prefix order **after every step** plus volume
and lifecycle conservation, including tiny tapes with re-entry, carry, changed
shapes, one print split over drops, equal-time ordering, complement
reflection, changing grid, positive/zero/null delay, quiet timers, one-sided
marks, fee rounding on multiple partials, mask conflicts and order-state reset.
Compare every common prefix with different futures. Require dense/sparse and
repeat-run byte equality, hard budget failures and existing taker goldens.
Tamper rejection belongs to the later strategy reader gate.
