# Hedged maker on the replay bench

Status: **proposed**. Research decisions and amendments below were settled
**before any strategy results**. Value USD and redeemed USDC at par for this
scenario only, with separate balances, no borrowing, conversions or proxy
assets. Use §4 limits. Record the first-weekend verdict; require independent
replication before advancing beyond replay. No live trading authorization.

## 1. Two experiments, three paths each

Run `make_pm` (buy passively on Polymarket, hedge on Kalshi) and `make_k`
(reverse). Cover moneyline, spread and total together under one event risk
budget. No fair value, game predictor, rewards, cross-event or adjacent-line
hedges. A proposed `replay/strategies/hedged_maker/` package uses the usual
[factory](../../replay/strategies/README.md) and [passive SDK](PASSIVE_FILL_MODEL_V1.md).
Existing strategies, bench, preparation and wire stay unchanged.

Share one event's public tape, ladders and linked slices across §6 cells.
Branch mutable state: every path owns orders, timers, fees, inventory,
consumed depth, hedges and stops. P/N/O feedback can change the command tape,
so neither profits nor fills need be ordered. Never sort them. Require prefix
ordering separately on frozen commands with shared admission in passive tests.
One mirror and one linker per market serve every path; per-path state is only
orders, queues, balances and policy. Never rebuild public state per path.

Use [outcome_scope](../../replay/economic_sdk/outcomes.py), `market_type`
in `outcomes.document.markets` (`moneyline_2way`, `point_spread`, `total_points`)
and the passive event binding. Group binary partitions by event, family,
full-game shape and sorted pair of effective [claim IDs](../../analysis/claims.py)
after negation. Check exact key equality. Never use line labels. Keep existing
valid routes; on entry choose the least market ID per venue independent of
health or prices. Count aliases without pooling. For maker BUY X find X on
the other venue, then BUY its complement Y. Its ask is one minus the X bid.
This pays one under common normal resolution only. Both sides may quote.

Carry obligations, bindings, clocks, debits and stops across healthy scopes.
Never change the meaning of a lot. On departure censor exposed maker orders;
on lost hedge route request immediate maker cancellation. Quarantine unknown
IOC execution through end, preserving reservations. On capture breaks:

* Maker: apply passive §3, including in-flight orders, hedge imputed lots only
  from recovery. This assumption addresses slate-driven reconnects (11 Kalshi,
  24 PM in one 3 h 50 min game), not observed trades.
* Hedge: cancel quotes immediately. Defer pending attempts to the first
  valid re-anchor within 10 s, retaining original limits and using recovered
  prices, never earlier than original arrival. Timeliness keeps running;
  restart the hard clock at recovery. Count restarts and excluded elapsed
  time separately as capture-induced, including raw and adjusted tail counts.
  A break over 10 s or missing re-anchor leaves exposure unknown and incomplete.

## 2. Post only with full hedge coverage

After a relevant committed timestamp or timer consider post-only BUY 10 at
the displayed native best bid p, including sub-cent levels. No improvement.
Follow passive grid and notional rules. PM minimum 5, step .01 **for every
order type**. Kalshi maker minimum and step 1; IOC and exit .01 for series
with prior fractional prints, otherwise 1 (assumed, supported by passive §9).
Never round actual fills. Require §4 admission, fresh books, known terms,
a legal hedge by 2 s and for size q:

```
q − q p − full_Y_walk_cost − maker_fee − taker_fees ≥ q (.005 + .005)
```

Use effective depth and prospective fees including rounding, one maker fill
and one taker fill per taken level, without mutating fee state. The second
.005 is a hurdle only. Freeze route, price, size, hedge best and last required
hedge price L. Recheck at arrival, either ladder/health/terms change, own debit,
risk change or timeout, at the resting price and original primary cap. Cancel
immediately on failed coverage, stale or unknown inputs, stop or first fill
(both sides), except §3 accumulation. Latch safety cancels in flight and send
on acceptance. Count late fills. Voluntary rejoin only when a displayed level
outbids ours and rest age ≥500 ms. Wait for cancellation before replacement.
Pause entry on first fill until both sides terminate and obligations clear.

Follow passive §2 ties. After public cuts and passive arrivals, apply due IOCs
in send-ID order, then deadlines, cancels, hedge decisions oldest fill first,
then placements sorted by family, market ID and book. Recheck reservations
after each. One visit per candidate; execute zero lag immediately. Wind down
6 s before known end: stop posting and cancel; continue hedging to exclusive
end. Truncated flights and unresolved cancels are uncertainty.

## 3. Protect each unit once

Create FIFO lots on confirmation. Freeze best executable hedge ask H0 and
local bid after that timestamp's cuts, before same-time IOC debits. Reserve
attempted units until result. No double assignment or cross-netting. Round
requests down to legal size, buys down and sells up to legal limits inside
(0,1). Keep dust exposed. Allocate partials FIFO, preserving each lot's fees.

1. In `make_k` accumulate uncommitted partials from the same order below 5.
   Keep its remainder resting while the combined exposure plus remainder
   stays covered. At 5 or more cancel and hedge immediately. At 2 s from
   the **first** unhedged fill go directly to final if still below minimum.
2. Primary: buy Y up to L + .02. Retry remaining units once 100 ms after
   result (including block) up to L + .04. Require arrival by 2 s from first
   fill except capture deferral. A blocked stage fails immediately. No reset
   for partials or scope changes.
3. Final: after retry failure or accumulation timeout sell acquired unpaired
   inventory locally if legal (including own-order clearance), otherwise buy
   Y on the hedge venue. Limit price loss to .05 against p: sell ≥ p − .05
   or buy ≤ 1 − p + .05. Fees separate. Arrive by hard age 5 s.
4. At hard age 5 s after due arrivals, latch event stop on any remainder.
   **Flatten** now and once per second until gone: sweep the cheaper legal
   route with no price floor, comparing fee-inclusive equivalent complement
   costs for common size, local first on ties. Respect inventory, size,
   cash, latency and outstanding flights. Hold only unroutable units at
   worst settlement. Report time and censored quantity including dust.

IOC arrival = decision + hedge lag + [venue delay](EXECUTION_DELAY_V1.md)
frozen at decision, including exits. PM zero valid, unknown blocks. Kalshi
assume zero unless observed otherwise. No extra maker delay. At arrival
recheck identity, health, freshness and rules. Known rejection or miss costs
zero; unknown execution follows §1. Filter effective levels best-first by
limit. Book [walk](../../replay/economic_fills.py) `filled_atoms`, `cost` and
`taken`, never whole `consumed` levels. Debit each price once across routes
and mirrors. Initialize availability B to historical D. After change D → D′
use `min(D′, max(0, B + D′ − D))`. No replenishment on time or unchanged
snapshot. After a break reset previously debited keys to zero until new adds.

Use [FeeEngine](../../replay/fees/engine.py), maker per partial, taker per
taken level, one state per order. Require quote-only fees and exact outcome
units. No refunds, builder fees, rebates or incentives. Keep provenance.
In passive §9's four selections, 260/260 PM records had `sports_fees_v3`,
.05 rate, exponent 1, taker only and minimum 5. Use .05 q p(1−p) and SDK
five-place estimate ([fees](https://docs.polymarket.com/trading/fees)).
None of 256 Kalshi records established [series terms](https://docs.kalshi.com/api-reference/market/get-series).
The [July schedule](https://kalshi.com/docs/kalshi-fee-schedule.pdf) cannot
settle December overrides. Pin .07 taker, multiplier one, non-direct cent
rounding, .0175 maker main and maker-free sensitivity. Re-run decisions.
Dated evidence of the applicable maker scenario gates **only `make_k`**.

## 4. Reserve before sending

Check after each transition and before every order. Include each flight,
rest, pending cancel, remainder and candidate once. Release on known
termination only. Cancels always allowed. Record blocks separately from
breaches. Never suppress a fill to preserve a limit.

* Hard quantity: 10 per maker order, 20 per market, 40 per event gross
  unmatched plus all outstanding maker units. IOC gives no relief until fill.
* Hard loss: 30 per event, filled and stressed. From net cash plus payouts
  per key subtract pending BUY `q max(limit − payout,0)`, SELL
  `q max(payout − limit,0)` and all pending fees. At 15 loss on locked
  results plus lots older than 5 s latch event stop and cancel. Fresh exposure
  pauses new entry event-wide without latching. Continue risk reduction.
* Hard capital: 1,000 **per venue per event**. Debit purchases, credit completed
  sales only. Reserve sell inventory, full buy limits and fees. Also hold
  hedge cash at retry cap plus IOC fees; transfer pro rata on fill (round hold
  up), replace by actual reservation before send. No settlement recycling.
  Report peaks per event and concurrent block peak by venue against 5,000
  reference only, summing time-aligned uses including reservations, not peaks.
* Reserve platform bound `q × coefficient / 4` plus .01 per whole Kalshi
  contract (round count up), PM .00001 per possible taker level and zero
  maker. Kalshi 10 maker-enabled reserves .04375 + .10. Charge actual fees,
  report overruns and recheck limits. Reserve itself never enters P&L.
* Require healthy uncrossed two-sided effective books plus an accepted
  update on **any** event market at each venue within 5 s. Schedule expiry
  even in silence. A quiet individual line does not trigger cancellation.

## 5. Reconcile to the last atom

Use passive integer scales and signed scale-18 balances. For paired size q,
H1 the effective best just before successful arrival and C gross walked cost:

```
spread   += q (1 − p − H0)
adverse  += q (H0 − H1)
slippage += q H1 − C
net = spread + adverse + slippage + unattributed + residual_floor
      − maker_fees − hedge_fees − exit_fees
    = min_k(net cash + surviving native payouts[k])
```

For local sale use 1 minus bid at each mark and C = q minus gross proceeds.
Missing origin assigns whole matched gross to unattributed. Residual floor
minimizes remaining payouts less acquisition cost once across the event.
Use its first minimizing key for family contributions; deduct each fee once.
Require family sums and independent net-delta reconciliation. Report with
and without imputed lots (remove associated legs and fees on this tape,
allocate shared execution fees by size with residual atoms FIFO, recompute
minimum). No feedback rerun implied. Unknown exposure nulls unconditional
net. This is a normal-resolution floor, not realized profit.

Void stress only: nine ordered Kalshi × PM combinations of normal, refund
at own gross acquisition price, half. Sales stand, no fee reversal. Report
min, max, worst key and change from normal over common outcomes including
departed and residual lots. Follow passive void exclusions. No rulebook claim.

## 6. Freeze before opening held-out results

Pin existing roster SHA-256 `382eec216efbad53e3afe9d67910db69790141be2910dec4e57e7a503d325100`:
31 development starts before 2026-12-20 12:00 UTC, 42 held out from then,
17 unfinished Monday games excluded. No changes, duplicate games, tuning or
pooling weekends. Start at first subscription, never mid-game (Kalshi Full
on connect). Freeze starts, exclusions, intervals, code, policies, schedules,
data pins, controls and thresholds in one protocol document. Its byte hash is
`protocol_sha256`; it must hold `thresholds_sha256`, `split_sha256` and
`snapshots` (event to SHA-256), or evaluation refuses. Held-out results also
need the locked hash given explicitly. Replicate on a distinct later weekend.

One public pass per event: both directions × both fee scenarios × P/N/O ×
maker (place and cancel)/hedge ms **100/100, 250/100, 100/250, 250/250,
500/500** plus venue holds. Base only: inherit each path's maker lots as an
unhedged control without feedback. Gate base P/N/O and neutral at the three
intermediate cells. Other paths and 500/500 are report-only.

One signed floor per event. A game is eligible if some route had both markets
healthy at once after first subscription. Inactive eligible games count as
zero. Report ineligible games outside N; never discard losses, flagged fills
or unknowns. Report totals, means, support, family and capital. Resample sorted
eligible event IDs jointly with replacement for 10,000 draws of N games. Index
= big-endian SHA-256 of ASCII `hm1:block:draw:position`, block `development` or
`held_out`, zero-based decimal indices, modulo N. Central 90% mean interval:
sorted ranks 500 and 9500 one-based. Report leave-one-sport-out and
leave-one-UTC-start-hour-out totals without gating (one slate can move together).

`make_pm` gates on fee scenario `on`. `make_k` gates on each game's dated
scenario, `on` until dated. Fee dates and settlement checks are unknown at
replay time: supply them as hashed evidence JSON. Decide per direction and
block, **first match wins**; report every failure:

1. **Breach → `no_go`.** Any gated hard quantity, capital or loss breach.
2. **Missing evidence or support → `insufficient`.** Unknown exposure, incomplete
   execution, missing attribution, unverified settlement, undated `make_k` fees,
   or in a gated neutral cell >10% imputed or >1% missed (passive §7's bounded
   gap, never itself unknown) against filled. Require ≥30 eligible games; per
   gated neutral cell ≥20 active games, ≥100 distinct filled orders and ≥500
   units; ≥10 active base pessimistic games. At base and 250/250 require ≥90%
   clean neutral size by passive size/dust flags, ≥95% of print volume linked,
   pooled over admitted maker-venue markets with prints, and ≥95% of neutral
   filled size from markets each linking ≥95%. Report failing and excluded markets.
3. **Timing or performance → `no_go`.** Per gated path/cell pooled over games
   ≥95% of maker size (dust and exits included) paired by primary/retry within
   2 s real elapsed, ≤1% unresolved at adjusted 5 s, none at adjusted 30 s.
   Positive base neutral total and interval lower endpoint, nonnegative base
   pessimistic and intermediate neutral totals, and base neutral
   `5 × max(event_net) ≤ 2 × sum(event_net)`.
4. Otherwise `go`, for research only.

## 7. Closed V1 output and cost

Per event/direction/scenario/cell `maker.json` manifest last and
`maker.ndjson.zst` follow passive §8 encoding, limits and frame identity.
Manifest `{version,protocol_sha256,event_id,shape_id,direction,scenario,
maker_ns,hedge_ns,stream}` binds frozen protocol and inputs; version integer
1, scenario `on|off`. Rows `{n,t_ns,scope,path,mode,kind,body}` contiguous
from zero, time then P/N/O then `policy|unhedged`, then §2 order, capital, marks,
quoting and summaries. Exact bodies:

| Kind | Fields |
|---|---|
| fill | `{id,market,book,claim,price,qty,mode,trade,drop,fee,flags,rested_ns,hedge_best,hedge_last,h0,bid0}` native maker fill, passive references nullable on imputation, then its context |
| attempt | `{id,lots,stage,book,qty,limit,delay_ns,due_ns,reason}` FIFO fill row IDs, primary/retry/final/flatten, null unavailable terms |
| result | `{id,filled,remaining,h0,h1,taken,reason}` one per attempt, nullable unknown fill, per-lot origin marks, ordered `[price,qty,fee]` levels |
| stop or breach | `{market,lot,reason,observed,limit}` once per transition, IDs null if event-wide |
| mark | `{fill,horizon_ns,bid,ask,reason,hedge_bid,hedge_ask,hedge_reason}` displayed prices after a fill row, by fill then horizon |
| quoting | `{family,rested,rested_ns,filled,cancelled,rejected,censored,quote_blocks,hedge_blocks}` once per path and family at the end, before its summaries |
| summary | `{family,orders,filled_orders,filled,imputed,missed,flagged,paired,on_time,exited,held,pending,late5,late30,raw5,raw30,restarts,excluded_ns,overruns,blocks,spread,adverse,slippage,unattributed,residual_floor,maker_fees,hedge_fees,exit_fees,net,without_imputed,conditional,peak_loss,peak_stress,peak_capital,voids,eligible,incomplete}` |
| capital | `{venue,high,end}` capital in use, once per venue and changed timestamp, high within it; signed, since a credited sale can exceed what is still in use, while peaks start at zero |
| coverage | `{market,family,prints,linked,reason}` last, once per file in market order, null path and mode; native volumes and null reason if admitted, null volumes if excluded |

End summaries in moneyline/spread/total/event order; unhedged has only these.
Peaks (capital `[kalshi,polymarket]`), eligible and nine void tuples
`[kalshi,polymarket,min,max,key,change]` event-only. Row quantities are native
atoms; summary quantities and all amounts and fees scale 18. Flagged is the
whole filled size of any order ever flagged. Inside the policy quantities
use integer 10^-6 units, prices 10^-4 and money 10^-18. Reasons
and nonzero block counters: route, grid, minimum, book, stale, delay, fee, depth,
margin, occupied, quantity, capital, loss, deadline, partial, miss, unknown,
stop, end, ok. Structural reader checks closed keys, pins, complete cells,
IDs, conservation (`filled = paired + exited + held + pending`) and independently
reconciles §5 from fills, results and pinned snapshot masks. Require byte-identical rerun, no second
policy engine. Compute concurrency by merging capital rows
in timestamp order. Share passive state bounds across paths, plus 10,000 lots,
10,000 flights, 100,000 debit keys and 20 levels per walk. Fail before excess, except that a
walk past 20 levels blocks admission and fills an IOC only partly.

**Observations.** Fill context, marks and quoting rows are diagnostics for the reader.
No decision, fill, amount, block, gate or verdict reads them, and recording them wakes no
path. The evaluator ignores them.

* *Fill context.* `rested_ns` runs from rest to fill, capture breaks included, null if
  the order had not arrived (possible only on imputation). `hedge_best` and `hedge_last`
  are the quote's frozen best and last walk price (§2), `h0` and `bid0` the §3 origin
  marks, null when that book was unusable. Per unit the edge splits exactly:
  `(1 − p − hedge_best) + (hedge_best − h0) = 1 − p − h0`, quoted plus change while
  waiting equals edge at the fill. §5 terms keep their definitions. Results repeat the
  origin mark of their side.
* *Marks.* For every policy fill at t read both native books bought from, maker then
  hedge, at t + 1, 5 and 30 s, **after every cut at or before that time** and never
  later. Prices are the public displayed best bid and ask. Own taking is not removed.
  A Kalshi ask is one minus the best bid of the other side. Reason `ok` can still leave
  an empty side null. Otherwise both prices are null: `route` when the book left the
  scope or changed claim, `book` when unusable, `stale` when its venue has no accepted
  update within 5 s (§4), `end` when the horizon is not before the exclusive end; such
  rows carry the end time. A break between fill and horizon that has recovered does not
  null the mark. Paths share readings, and fills waiting for one are charged to the
  shared state budget.
* *Quoting.* Every order ends once: completely `filled`, `cancelled`, `rejected` or
  `censored`, the last three `{reason: count}` without zeroes, summing to `orders`.
  Cancel reasons are the latched §2 reason: `ok` means outbid, `partial` a fill
  elsewhere in the market or of part of the order, `end` the wind-down, `stop`,
  `loss`, `quantity`, `capital` a limit. `recovery`, only here, is an order a capture
  break ended. `rested` orders reached the book and `rested_ns` sums their time from
  rest to end, pending cancels and capture breaks included. `quote_blocks` and
  `hedge_blocks` split the summary's `blocks` by whether a maker order (refused, or
  rejected on arrival) or a hedge or exit was refused, and add up to it by reason.

The reader requires three marks per fill at exact times, equal displayed prices for
paths reading one book at one time, constant quote terms per order, order endings and
complete fills matching `orders` and the fills, and the split matching `blocks`.

## 8. Hand checks and build order

1. Passive linker and event ledger: passive §10 and taker goldens.
2. Claim routes and quote screen: PM 10 at .40 vs Kalshi 10 at .55, .18
   fees, clears .10 hurdle. One at .55 and nine at .60 fails before fees.
3. IOC and debits: 6 at .56, 4 at .57 give .50 spread, −.10 adverse,
   −.04 slip, .18 fees, .18 net. Retry last four at .59 instead gives .10
   net. Spent 6 stays zero on unchanged 6, becomes 2 on 8 then 1 on 7.
   Kalshi 2 then 3 at +1 s triggers PM hedge for 5; only 2 goes final at
   +2 s. Test blocked sale, complement fallback and repeated flatten.
4. Risk and independent feedback: two pending tens exhaust market capacity;
   request to cancel frees nothing. A fresh 16 loss pauses, locked 16 stops.
   Test short deferred IOC, 1% exactly at 5 s and any remainder at 30 s.
5. Accounting, controls and structural reader: mutate and rehash cash, masks
   and fees, reconcile families, nine stresses, dense/sparse repeat equality.
6. Locked evaluator then held-out replay: synthetic `+6,+5,−1` fails 40%
   concentration. Check split, clustering, fee applicability and cost first.
