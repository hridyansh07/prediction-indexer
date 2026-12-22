# Hedged maker on the replay bench

Status: **proposed**. Research only. The decision is whether to pursue a
model after out-of-sample replay, never whether to trade live. A positive
displayed spread is neither a fill nor locked profit.

## 1. Two experiments, three paths each

Run `make_pm` (buy passively on Polymarket, hedge on Kalshi) and `make_k`
(reverse) separately. Each covers moneyline, spread and total together,
with a shared **event** risk budget and separate family attribution. Never
choose the better venue, direction, family or parameter on the test set.
No fair value, game-state predictor, incentives, rewards or cross-event hedges.

Propose a new `replay/strategies/hedged_maker/` package with the standard
[factory and readers](../../replay/strategies/README.md). Use the proposed
[passive SDK](PASSIVE_FILL_MODEL_V1.md) for the clock, detached ladders,
linker, passive orders, marks, maker fees, inventory and diagnostics.
No changes to existing taker strategies, outputs, stream, preparation or bench.
Names in the new contracts below are proposals. Bind one prepared event,
all scopes, fixed replay interval, rule tables, fee pins and policy per run.

* **Headline:** branch only mutable state. Read the same public tape once;
  P, N and O each own their order slots, cancel timers, fills, balances,
  hedge demand, consumed depth, fees, risk and stops. Use the corresponding
  passive transition alone in each path; no veto from another path. Always
  emit all three. A faster fill may prevent a later quote or pay a worse
  hedge price. Neither quantities nor profits need be ordered here.
* **Validation only:** separately drive the passive model with one frozen
  placement/cancel tape and common admission, no hedge feedback. Require
  per-order prefix ordering and volume conservation there. Do not sort
  results or use a neutral command stream to value the other policies.

### Identify what to buy

Use [outcome_scope](../../replay/economic_sdk/outcomes.py) and the passive
event binding. Accept `market_type` in `outcomes.document.markets` of
`moneyline_2way`, `point_spread`, `total_points` respectively. Group the two
native books by the sorted pair of **effective** claim IDs, within the same
event, family and common full-game shape. Recompute each with
[claim_id](../../analysis/claims.py) on the leg's effective keys and shape.
Verify partitions, key equality and opposite complements, never team, line
text, price correlation or a raw ID on a negated leg.

For each pair on both venues, choose the lexicographically least member
market ID on each side at scope entry, independent of prices and health;
keep existing valid bindings until a member leaves or changes. Count aliases,
do not pool them or route around a bad book. Both outcomes may be quoted.
For a maker BUY of X, locate **X** on the other venue, then BUY its **other**
outcome Y. Buying X twice doubles exposure. The Y ask is one minus the X
bid, using one economic ladder, even if both PM tokens show it. One unit
of each pays one unit under common normal resolution only.

Carry through healthy scope changes, including obligations, consumed depth,
stops and clocks. Losing only the hedge route requests immediate maker
cancellation, not a retroactive withdrawal. Keep the original order's hedge
binding through the race; never assign a new meaning to an old lot. On a
maker departure or break use passive censoring. Preserve departed lots,
fees and possible exposure. No credit for a taker whose identity or health
breaks in flight: record unknown execution up to the request and stop.

## 2. Post only with full hedge coverage

Defaults below are proposed **before** evaluation. Use integer native ticks
and quantities, scale-18 signed ledger amounts and exact products as in
the passive spec. For a clearly labelled **par scenario** value one redeemed
USDC and one USD at one reporting unit. Never pool balances, borrow, convert
collateral or treat a different token as USDC. Otherwise omit joint value
and block the experiment. This scenario excludes FX and redemption risk.

After a relevant committed timestamp or timer, consider a post-only BUY of
10 units at the best displayed native bid p. No improvement, chasing inside
the spread or rounding an invalid entry. Start with whole-cent submissions,
whole Kalshi units and PM steps of .01, PM minimum 5 and Kalshi minimum 1;
these are conservative test settings subject to the pinned native minima,
ticks and notional checks, not a claim about exchange acceptance. Never
round a partial **fill**. For quantity q, require both fresh two-sided books,
executable size on the other venue, known terms, risk admission and

```
q − q p − full_Y_walk_cost − maker_fee − taker_fees ≥ q (margin + allowance)
```

Use effective depth (§3), full walk, not best price times size. Charge one
prospective maker fill and one taker fill per taken level at decision time,
including rounding. Do not mutate fee state in a probe. Start at .005 margin
plus .005 adverse allowance per unit. Allowance is a hurdle, never an extra
P&L debit. Freeze route, price, size, hedge best and last required hedge
price L at decision. Require a legal full-size hedge by the 2 s deadline
and inside the primary limit, including on recheck against the original L.
Coverage is conditional on that view, not reserved public liquidity.
Reassess actual fees on partial execution.

Recheck on entry confirmation, either ladder/health/terms change, local
depth debit, risk change and clock expiry. Cancel immediately on failed
coverage at the **resting price** for the remainder, lost eligibility,
unknown cost, staleness, stop, or any fill on this market (both sides).
Latch a safety cancel during placement and send at arrival if accepted.
An already sent order cannot be withdrawn in transit. Only voluntary
rejoins wait: if outbid by at least one valid quote step, cancel once rest
age reaches 500 ms; if the best retreats, keep a still covered quote.
Cancel then place; no simultaneous replacement. Count every late fill.
Pause new placements on the pair until both orders terminate and all its
lots are resolved. This pause starts on first fill, not first quote.

At equal time follow passive §2. Apply due takers on the final committed
public view after due passive arrivals, in send-ID order. Then enforce
deadlines, cancels, hedge decisions oldest fill first, then new placements
sorted by family, market ID and book, rechecking reservations after each.
Use passive fill row order for ties. A zero-lag action executes immediately
after its decision; no new order participates in a past cut. End decision
cycles after one visit per candidate, not a zero-time retry loop. Schedule
a known wind-down at replay end minus 6 s: stop entry and cancel, continue
service and hedging to exclusive end. Never use a future departure or game
result to wind down. A truncated flight or unresolved cancel is uncertainty.

## 3. Buy protection once, with a price and a deadline

On **confirmation** of each maker partial, create a FIFO lot with its price,
quantity, route and confirmation time. Freeze executable hedge ask H0 and
local bid after all public cuts at that time, before any same-time taker
debits. Keep quantity exact. Never backfill a missing mark. At decision send a
limit immediate-or-cancel (IOC) for the uncommitted quantity. Reserve those
units until that attempt resolves; neither another hedge nor an exit can
claim them. Multiple fills at one timestamp remain separate lots. No
batching, cross-netting, synthetic liquidation or short sales in V1.

1. **Primary.** Buy Y up to L + .02. This gives two cents of execution
   tolerance beyond the quoted walk, not unlimited loss protection. For all
   buys use the greatest legal limit no higher than the cap and strictly
   below one. Round requested quantity down to the largest legal step no
   larger than residual. Untradeable dust stays exposed. Require valid terms,
   health and §4; no requirement that depth still covers the entire IOC.
2. **One retry.** For a remainder, decide once 100 ms after the first result
   (including a blocked attempt), same instrument, cap L + .04. Neither
   arrival may exceed confirmation + 2 s. Count an unsendable stage as a
   failed result now. Never restart a deadline on a partial or scope change.
3. **Neighbour, deferred and disabled.** A nearby line is basis risk. A later
   version may try the nearest ordered adjacent line in the same family only
   with proven adjacency and **every** allowed partial including fees leaving
   the event's minimum payoff no lower than doing nothing, including pending
   order stress. Require this again at execution and across concurrent
   scenarios, not merely a similar strike or an implication in one direction.
   V1 cannot establish that guarantee from a point quote. No hedge credit.
4. **Exit.** After retry failure sell only acquired, unpaired maker inventory
   on the making venue, once, sweeping bids down to floor p − .05
   (least legal positive limit at or above the floor). Wait for all own
   placements and cancels in that market to terminate to avoid self-trade.
   Apply step and minimum rules again. Submit immediately when clear,
   arrival by confirmation + 5 s. Never sell a different
   token or count exit as cross-venue hedge success.
5. **Hold and stop.** If exit fails even partially, the deadline passes or
   no legal exit fits, latch event stop, cancel all quotes and retain the
   unhedged lot at worst settlement. Continue handling pending orders and
   other confirmed obligations. No assumed recovery or retry after hold.

Primary, retry, exit and hold are required. A failed attempt emits its
reason and remaining size. A partial immediately transfers only the filled
atoms to paired or exited; the next stage gets the rest. Count all maker
lots in time-to-cover, including dust, cancel races, exits and holds. Show
quantity-weighted times and censored mass separately.

**Arrival.** Start with 100 ms each placement, cancel and hedge latency.
For a taker decision at d, arrival = d + hedge latency + venue delay, also
on retry and exit. Freeze [execution_delays](../../replay/economic_sdk/execution_terms.py)
at d per [delay contract](EXECUTION_DELAY_V1.md). PM observed zero is valid;
unknown blocks. Kalshi uses explicit policy zero extra hold (assumption,
not an observed zero); honor a positive observed delay. No second maker
delay. Use the [delayed probe](../../replay/economic_sdk/probes.py) before/
committed timing and limit semantics, not independent hypothetical probes
as executions. Check identity, rules, validity and freshness at arrival.
If the book became stale or unobservable after send, or eligibility at
arrival is unknowable, quarantine this quantity through end, skip all later
stages for it and report possible execution, never a safe miss. An observed
rule rejection is a zero-fill result. On a good book filter
best-first effective levels by limit then use [walk](../../replay/economic_fills.py)
with one size. Book exactly `filled_atoms`, `cost` and `taken`, not full
displayed `consumed` levels. A miss costs no fee. Never sweep beyond limit.

**Own consumption.** Per path, economic market, resting side and price,
track available B alongside historical D. Initialize B = D. Debit taken
quantity from B only, immediately, across every route including exits and
mirrors. After each authoritative public change D → D′ set
`B′ = min(D′, max(0, B + D′ − D))`. Thus decreases remove still-available
size first; unchanged snapshots, time, prints and scope rolls restore
nothing. A zero then a new add is fresh. A correction after a break cannot
prove replenishment: on previously debited keys restart B at zero and wait
for positive authoritative deltas. Preserve those keys across absence.
Never apply both mirrored changes. Check coverage on B; do not rewrite the
public tape, retroactively change queue service or simulate other agents'
responses. This is a conservative liquidity budget, not impact simulation.

### Fees: evidence and assumptions

Use [FeeEngine](../../replay/fees/engine.py) with passive §6 pins, `Role.MAKER`
per linked partial and `Role.TAKER` per taken level, one order state per IOC.
Use maker limits at confirmation and IOC prices at arrival. Include balance
rounding. Exclude refunds, builder fees, rebates and rewards.
Require quote-only charges and exact outcome
units; otherwise stop and mark net unknown. Keep fee provenance per fill.

* In four intersecting selections of the passive §9 event, 260/260 captured
  PM market records had `feesEnabled`, `feeType=sports_fees_v3` and
  `feeSchedule` rate .05, exponent 1, `takerOnly=true`; all had `orderMinSize`
  5. Use .05 × quantity × p(1−p), not .03 or a flat percent of notional.
  See [fees](https://docs.polymarket.com/trading/fees) and the
  [July 10 change](https://docs.polymarket.com/changelog#jul-10-2026).
  Use the SDK's conservative five-place estimate.
* **Kalshi maker status is not established by capture.** None of 256 Kalshi
  market records had `fee_type` or `fee_multiplier`. These are
  [series terms](https://docs.kalshi.com/api-reference/market/get-series).
  The [July schedule](https://kalshi.com/docs/kalshi-fee-schedule.pdf) defaults
  maker multiplier to zero and does not list KXNBAGAME, KXNBASPREAD or
  KXNBATOTAL as exceptions. It cannot settle December overrides. A later
  [independent survey](https://marketmath.io/blog/maker-vs-taker-prediction-markets)
  reports NBA games, spreads and totals charge makers. Do not certify a
  hand-entered `quadratic` from silence. Pin maker-enabled .0175 as the
  conservative main scenario and maker-free as sensitivity, .07 taker,
  multiplier one, non-direct cent grid. Re-run decisions, not just totals.
  Require dated [schedule](https://kalshi.com/fee-schedule) evidence including
  applicable overrides before clearing the fee uncertainty for a go.

## 4. Reserve before sending

Recompute after every transition and **before every order**. Include all
pending placements, rests, pending cancels, partial remainders, IOC flights
and the candidate once each. Cancels always allowed. Release only on known
termination. Unknown execution retains the possible remainder, freezes entry
and invalidates a go. Test against the maximum harmful subset, not a basket
assuming both legs complete.

| Limit | Starting value and rationale |
|---|---|
| Maker size and unhedged quantity | 10 per order, 20 per making market, 40 per event. Two sides can race; bound correlated lines to four full orders. Count unmatched maker units plus all live/in-flight maker units gross. A reserved risk-reducing IOC cannot overfill its lot and gives no relief until filled. |
| Normal settlement loss | 30 par units per event including fees and pending stress. Less than four full unit losses. Reject an order if any outcome breaches. |
| Capital | 5,000 USD on Kalshi and 5,000 USDC on PM **total per experiment**, hard-separated. Funds 100 games at 50 each without relying on reuse. Debit net purchases, credit completed sales only. No collateral recycling from predicted settlement. |
| Hedge target and hard timeout | 2 s for cross-venue coverage, 5 s maximum unresolved. Allows one retry and a local exit. At 5 s process arrivals first, then any open lot is a breach even if already held. Continue aging through the quiet tail. |
| Event stop | At filled normal worst loss ≥ 15, half the hard budget, permanently stop posting and cancel all. Continue risk reduction within hard limits. A stop firing is reported separately from a breach. |
| Freshness | Require valid, uncrossed, two-sided effective books and less than 2 s since the last authoritative ladder update or full on each market. Schedule the timeout even in silence. A quiet market may be fine, but stale exit depth is not evidence of protection. Block the affected pair and cancel on failure; passive breaks retain their stronger censor rule. |

For normal outcome k compute net cash plus original surviving payouts across
both ledgers. For each pending BUY subtract `q × max(limit − payout[k],0)`;
SELL uses `q × max(payout[k] − limit,0)`. Subtract **all** pending fee reserves.
Test this vector and filled balances separately. Capital reserves use full
limit buy cost plus fees, no projected sales proceeds; reserve sell inventory
too. Bound pending platform cost by `q × coefficient / 4` plus per-partition
rounding headroom: Kalshi .010001 per possible part, PM .00001 for takers,
zero for fee-free PM makers. Use at most one part per Kalshi maker quantity
atom, and 20 levels per IOC. For example the reserve on a 10-unit Kalshi
maker at multiplier one with fees enabled is .04375 + 10.001 = 10.04475
before principal. This deliberately prices the extreme of 1,000 independent
roundings, so publish how often this alone blocks entry. These ceilings are not
charged to P&L. Reject unsupported schedules. Report blocked demand; a
blocked order is not a breach. Never suppress a fill to preserve a limit.

For concurrent events preassign equal, disjoint native cash sleeves from
each total, rounded down to scale 18, one per event in the frozen evaluation
block, no transfers. Do not simulate each with a fresh 5,000 and sum the
profits. Freeze block membership before replay and retain it on resampling.
For a single event the full balances apply. Report idle and peak reserved
capital. This intentionally sacrifices reuse for independent event paths.
Before quoting also reserve hedge cash on the other venue at the retry
cap plus one full IOC fee reserve. Transfer that hold pro rata by quantity
on fills (round retained amount up to scale 18), release unused portions on
termination and replace each lot's hold with the actual IOC reservation
before send. Recheck extra rounding costs on fragmented orders. A cash
hold is not a fill or an offset to pending settlement risk.

## 5. Reconcile to the last atom

Headline **net** is a normal-resolution floor, not realized cash profit.
Keep paired, exited and residual slices of each maker lot disjoint. For
paired quantity q at maker price p, H0 as above, H1 the effective best
complement ask immediately before the successful arrival, and actual
gross hedge cost C (including walked depth), accumulate signed amounts:

```
spread      += q (1 − p − H0)
adverse     += q (H0 − H1)
slippage    += q H1 − C
```

For a local sale use synthetic complement prices `1 − native bid` at fill
and arrival and `C = q − gross sale proceeds`. Label exits separately.
Use each successful arrival's own H1 even on retry. If a required origin
mark is missing, assign the entire gross matched value to `unattributed`,
leave its decomposition unsupported and block a go. Never substitute a
future mark. On **unpaired** positions evaluate remaining original payouts
minus their acquisition cost, then take the minimum **once over the event**.
Use the first minimizing key in space order also for family contributions;
summing independent family minima would overstate risk. Deduct each actual
fee once, including residual maker fees. No pro-rating or VWAP rounding.

```
net = spread + adverse + slippage + unattributed + residual_floor
      − maker_fees − hedge_fees − exit_fees
    = min_k(net cash + remaining native payouts[k])
```

Use net deltas for the independent second calculation only. Reconcile per
event and require family contributions to sum. Retain native gross and net
ledgers, peak stressed loss, worst key and exposure duration. If normal
resolution is later verified, report its realized value separately, never
replace the test metric. Unknown exposure makes unconditional net null;
retain a clearly conditional ledger. No settlement inference from last price.

**Void stress only.** Enumerate the nine ordered Kalshi × PM combinations
of normal, refund and half. For each k a surviving unit pays its binary
indicator, its own gross acquisition price, or .50 respectively. Completed
sales stand; assume no fee reversal. Report each cell's minimum and maximum
over the same k, signed change of minimum from normal/normal and worst key.
Include residuals and departed lots. This is a scenario, not an assertion
about either rulebook. Show maximum mismatch loss separately. Never add
stress to P&L or train on a later void. Follow passive §7 exclusions, keep
known void count and exposure, and never treat missing resolution as profit.

## 6. Freeze the test before opening held-out results

The basketball window is development data. This is a proposed protocol,
not a retrospective claim of preregistration. Before any held-out replay,
write and hash the event roster, exclusion rules, scheduled UTC starts,
intervals, chronological split, policies, fee and data pins, program version,
controls, thresholds and bootstrap below. Use the first captured US-sports
weekend (Friday 00:00 UTC through Monday exclusive), ordered by scheduled
start then event ID. Develop on the first half (round up), extending through
the latest already inspected event and all ties. Hold out **every** later
event that weekend. Reserve the entire following weekend as replication
if captured. No overlapping event IDs, bundles of the same game, partial
games split between sets or replacement draws for bad tapes. Pin one complete
replay per event, exclude duplicate aliases before splitting. Include every
eligible full-game pair under §1. Missing coverage, unknown game identity or
unresolved exclusions are reported, never silent zeros. No later tuning,
selective family drops, peeking to extend the split or pooling weekends to
pass. Insufficient support calls for a newly locked future test.

**Comparisons.** Run each direction and fee scenario on the full Cartesian
grid of 25, 100, 250 and 500 ms maker (placement and cancel together) × the
same hedge lags. Base 100/100. The venue hold is additional. For each path
at base, copy its exact maker commands and resulting maker lots into two
paired diagnostics without feedback: leave all unhedged; or decide and
arrive at the confirmation timestamp with zero transport and zero hold.
For the latter keep limits, fees, sizing, depth debits, retry spacing and
exit rules. Report would-be risk failures without changing maker orders;
never use controls as admissible policies. Instant access is an optimistic
reference, **not** a mathematical upper bound: a later ask can be cheaper.

**Unit of inference.** One signed §5 floor per event. Include valid no-trade
events at zero, retain losses, stops, holds and all flagged fills. Do not
replace an unknown with zero or remove the affected game to make a gate pass.
Report totals, event means, native capital used, support and family contributions
for every cell and control. Resample complete sorted event IDs with replacement,
keeping families, both directions and all paths together. For each of 10,000
draws of N games compute the sum and mean (ratio to N). Use zero-based draw
and position; index = big-endian SHA-256 of ASCII `hm1:block:draw:position`
with those three placeholders replaced by block code and decimal indices,
modulo N. Report sorted mean ranks 500 and 9500 (one-based) for the central
90% interval. No per-print inference. Check dependence by also reporting
leave-one-start-day-out totals; a slate-wide shock is not N independent bets.

**All gates required per direction, independently on each available test
block.** No claim about the best of two. Report both fee scenarios. Only
the independently evidenced schedule can qualify, chosen before results;
if neither pin fits the full roster or status is unresolved, neither can pass.

1. At least 30 eligible events, 20 with neutral fills, 100 distinct filled
   neutral **maker orders** and 500 neutral units at base and 250/250. Multiple
   partials count once. Require at least 10 active pessimistic events at base.
   These are anti-sparsity floors, not a power calculation. Require ≥95% print
   volume linkage per quoted market with prints and ≥90% of neutral filled
   quantity free of passive size/dust flags at both settings; report markets
   with no prints separately. Never filter the profit numerator to clean fills.
2. Base neutral total positive and 90% interval lower endpoint strictly
   positive. Base pessimistic total nonnegative. Neutral totals nonnegative at
   250/100, 100/250 and 250/250 with activity (same neutral support floors).
   Report all 500 ms results even on failure, with no tuning to them.
3. At base no single game contributes over 40% of **net** positive total
   (`5 × max(event_net) ≤ 2 × sum(event_net)` for neutral); also require
   nonnegative neutral totals after dropping each start day when two or more
   days are represented. Using gross winners alone can hide a dominant winner.
4. Across all headline paths and grid cells: no hard risk breach, incomplete
   exposed interval, unknown costs, missing attribution or outstanding flight.
   In each path and cell pooled over events with fills, ≥95% of all maker
   quantity must reach a primary or retry **fill** within 2 s of confirmation.
   Exits and dust remain
   in the denominator. At 5 s unresolved is a breach even if tiny. Neither
   the coverage ratio nor a quiet tape can hide a tail loss.

Known hard breaches are `no_go`. Otherwise unavailable evidence, unsupported
fees, unverified settlement eligibility, incomplete data or too little support
mean `insufficient`, not a pass. With adequate evidence, any failed gate is
`no_go`; otherwise `go` for further research only. A first-weekend pass without
replication is labelled unreplicated. No pooled pass if a captured second
weekend fails or lacks support. Do not promote a family from its breakdown.

## 7. Closed V1 output and cost

New strategy-owned `maker.json` and `maker.ndjson.zst` per event, direction,
fee scenario and latency cell. Adopt passive §8 encoding, hashes, frame
identity, integer strings, strict limits, canonical record order and durable
manifest-last publication. No absolute paths. The following lists are exact;
reject unknown/missing/duplicate keys, unsupported codes, malformed or
reordered rows. `?` allows null only for unavailable or inapplicable evidence.
Amounts and cross-market quantities use scale 18, prices native atoms, times
unsigned ns. Indexes and counts start at zero except order IDs start at one.

* Frozen protocol: `{version,roster,policy,code_sha256}`. Version JSON 1.
  Roster in §6 order: `{event_id,start_ns,block,snapshot_sha256,fees_on_sha256,
  fees_off_sha256,applicable,fee_evidence_sha256,exclusion,passive}`. `applicable`
  is `on|off` or null with unknown evidence. Exclusion is null or
  `duplicate|void|missing|unsupported`. Block `dev|test|repeat`; `passive` is the passive
  policy with latencies overridden by the cell. Pin excluded IDs too with
  null unavailable inputs and count them in the evaluation. `policy` has
  `{size,margin,allowance,place_lags,hedge_lags,usd,usdc,market_cap,event_cap,
  loss_cap,stop,fresh_ns,rejoin_ns,target_ns,timeout_ns}` in §2–6 units;
  lag arrays in ascending ns, margin and allowance at scale 18.
  Other rules are V1 constants. Pin the canonical LF JSON hash before testing.
* Manifest `{version,protocol_sha256,event_id,shape_id,direction,scenario,
  maker_ns,hedge_ns,stream}`. Version JSON 1; `scenario` is `on|off` for
  Kalshi maker fees. Experiment hash covers all except stream, with protocol
  pin binding all inputs. Rows `{n,t_ns,scope,path,mode,kind,body}` in causal
  order, independent contiguous n per path and mode, ties P/N/O then
  `policy|unhedged|instant` (controls only at base). Use explicit run-global
  ordering by time then path and mode, within each by §2. IDs local to path
  and mode. Emit the controls' inherited maker actions with identical source
  IDs. All embedded passive fields retain passive units. For references to
  passive rows use the enclosing n, remapped separately per mode. The
  shared-tape validation is a separate passive artifact.

| Kind | Body | When |
|---|---|---|
| `passive` | `{kind,body}` | Passive §8 rows in order, with each T field replaced by the path scalar. Maker-only ledger, not joint risk. |
| `quote` | `{id,market,book,claim,hedge_book,price,qty,best,last,cost,maker_fee,taker_fee,reason}` | Each placement decision or block transition. ID and unavailable prices/costs nullable. Claim identifies X; hedge book buys Y. |
| `attempt` | `{id,lot,stage,book,qty,limit,delay_ns,due_ns,reason}` | Per IOC decision, including blocks. Lot is maker fill row n. Stage `primary`, `retry` or `exit`; unavailable limit/times nullable. |
| `result` | `{id,filled,remaining,h0,h1,taken,reason}` | Once per attempt including zero; remaining lot, nullable marks, ordered `[price,qty,fee]` per level using passive fee object. Unknown is censored, not a zero-fill result. |
| `risk` | `{market,lot,open_market,open_event,oldest_ns,cash,reserved,loss,stressed,key,stop,breach,reason}` | After every order, execution, stop or risk timer; lot and market nullable for event actions. Cash and reserved in `[USD,USDC]` order. Stop and breach booleans latch. |
| `stress` | `{kalshi,pm,minimum,maximum,change,key}` | Nine cells in nested `normal,refund,half` order, on modeled inventory. |
| `summary` | `{family,orders,filled_orders,filled,flagged,paired,on_time,exited,held,pending,spread,adverse,slippage,unattributed,residual_floor,maker_fees,hedge_fees,exit_fees,net,conditional,peak_loss,peak_stress,incomplete}` | End, `moneyline,spread,total,event` in that order. Peaks event-only. Net nullable per §5; conditional is modeled floor, null for unknown fees. Later settlement stays outside the replay artifact. |

Reasons: `ok`, `route`, `grid`, `minimum`, `book`, `stale`, `delay`, `fee`,
`depth`, `margin`, `occupied`, `quantity`, `capital`, `loss`, `deadline`,
`partial`, `miss`, `unknown`, `hold`, `stop`, `end`. Use first applicable
in that order after testing success; emit repeated quote blocks only on
reason change per book. `filled = paired + exited + held + pending`; unknown
IOC amount stays reserved and pending with null filled result. Bind order
and fee identities to experiment, path, mode, role and order ID.

The independent evaluator takes the frozen protocol and completed manifests,
replays policy and controls for deep audit, validates common pins and full
cell coverage, then recomputes gates. Its closed `evaluation.json` contains
`{version,protocol_sha256,inputs,results}`. Inputs are sorted manifest hashes;
results in block, direction, scenario order have `{block,direction,scenario,
events,active,orders,quantity,total,interval,largest,leave_day_out,failures,
decision}` for base neutral, with interval `[low,high]` as signed sum numerators
over events, sorted `[UTC_date,total]` exclusions, sorted unique failures
`support|quality|fees|settlement|net|interval|pessimistic|latency|concentration|risk|coverage`,
decision per §6. Null uncomputable metrics. Cell, family and control detail
comes from the immutable summaries. Reject partial success and rehashed lies:
recheck claim identity, consumed depth, timing, fees, risk reservations,
conservation, independent cash reconciliation, void cells and cohort assignment.

Charge all paths together against passive §8 limits per cell, including
controls, plus at most 10,000 unresolved lots, 10,000 flights, 100,000
debited keys and 20 taken levels per walk. Fail before excess, never truncate
a required level or discard risk. Keep incremental payoff vectors, release
resolved timers and aggregate settled pairs by book and cost basis for
stress. No retained tape. One public pass per cell; 32 cells per direction
including both fee cases. Beyond passive work expect up to three path visits
per affected quote, bounded walks and fee evaluations per touched level,
outcome-count work per risk transition and nine terminal stresses. Base
controls add two ledgers per path. Benchmark busy and quiet events before
scaling; runtime and viable caps are unmeasured.

## 8. Hand checks and build order

All examples start healthy, funded and on-grid. Use §3 fees, no refunds.
Unless stated a size-10 maker bid joins ahead of a subsequent add of 10 and
a linked 10-print reaches it: all paths go from 0 to 10 on confirmation.
After joining, remove the initially displayed queue by a matured cancel
before that add. Keep a deeper bid so the book stays two-sided. Toy sizes
intentionally bypass no-impact inference.

1. **Coverage and walk.** Make PM at .40. Kalshi offers 10 at .55, fee
   .18, leaves .32 ≥ .10. With 1 at .55 and 9 at .60 gross edge is only
   .05 before fees: no quote, all 0. In the first case H0=.55. At +100 ms
   buy 6 at .56 and 4 at .57 (limit .57); fees .11 + .07. Spread .50,
   adverse −.10, slippage −.04, fees −.18: **.18** = 10 − 4 − 5.64 − .18.
   All 10 paired. Normal/refund/half stress minima, rows Kalshi, columns PM:
   `[[.18,−5.82,−4.82],[−4.18,−.18,.82],[−4.82,−.82,.18]]`.
   Mixed normal/fixed cells have maxima 10 higher; others are constant.
2. **Partial and retry.** Same maker, only 6 at .56 inside .57. Remaining
   4 retry at +200 ms, arrive +300 ms, buy at .59. Fees .11 and .07.
   Spread .50, adverse −.06 − .16, slippage 0, fees −.18: **.10** =
   10 − 4 − 3.36 − 2.36 − .18. Available 6 taken to zero stays zero on
   unchanged 6, rises to 2 on 8, falls to 1 on 7. A second immediate IOC
   before that add gets zero. Mirrored updates never provide a second 6.
3. **Exit or hold.** Make Kalshi at .40, fee .05. PM offers .55, observed
   delay 250 ms: +100 ms cannot fill; at +350 ms get 6 at .55, fee .07425.
   Remaining 4 below PM minimum. Local bid at confirmation .39, sell 4 at
   .37 after retry block and cancel completion, fee .07. Spread .30 − .04,
   adverse −.08, slippage 0, fees −.19425: **−.01425** = 6 + 1.48 − 4 −
   3.30 − .19425. Only 6/10 timely. If exit misses: .30 − 1.60 − .12425
   = **−1.42425** = 6 − 4 − 3.30 − .12425; hold 4, stop, breach at 5 s.
   Repeat with unknown PM delay before entry: no quote in any path.
4. **Admission and feedback.** Two 10-unit opposite pending maker orders
   on a market exhaust 20. A cancel request frees zero. With another 20
   committed elsewhere even one more unit breaches 40. Test these checks
   independently of cash. A PM bid 10 at .40 needs 4 USDC even with spare
   USD; 3.99 fails. Use PM size 6 for passive case A with a fresh, deeper
   bid one tick below ours. First slice `[0,2,6]`: N and O hedge, N cancels
   the remainder and O is full. With N canceled before the next slice P
   can still fill 2, giving `[2,2,6]`. On the unchanged open-loop tape instead
   require `[2,6,6]`. A duplicated Kalshi alias must never double an order.
5. **Negative controls.** A neighbour that covers only one of two losing
   keys at cost .20 lowers a flat zero minimum to −.20 on the other key:
   reject. An IOC due exactly at a healthy boundary survives; a claim break
   instead records unknown, no credited hedge. A 2 s quiet book stops entry
   even without a new cut. For event nets `+6,+5,−1`, total 10, largest 60%:
   fails concentration even though aggregate is positive. Splitting orders
   into partials does not raise support.

| Build increment | Independent gate | Risk |
|---|---|---|
| 1. Passive linker and event ledger | Passive hand tapes, exhaustive prefix order, continuity, fee and old taker goldens | High: ordering and censorship |
| 2. Claim routes and shadow quote screen | Negated IDs, alias, missing terms, depth and fee hurdle | Medium: wrong side or fee |
| 3. Timed IOC and consumption ledger | Cases 1–3, equal-time replay, no double spend, retry and dust | High: timing and mirrored liquidity |
| 4. Reservations and independent feedback | Cases 4–5, cancel races, quiet deadlines, capital, stops and void matrix | High: correlated exposure |
| 5. Accounting, strict readers and controls | Reconcile every prefix, mutate and rehash rows, dense/sparse byte equality, fail each cap | High: false profit or omitted loss |
| 6. Locked evaluator then held-out replay | Synthetic clustered controls, duplicate-event rejection, deterministic splits and gates, resource benchmark | Medium: selection bias and sparse support |

## Decisions for the user

* **Economic basis:** approve par as a labelled research scenario with
  segregated funding, or require a separately evidenced conversion haircut
  before any joint score. Recommend par for screening only; small currency
  moves can consume the margin.
* **Risk budget:** approve the §4 amounts and hard failure on even a small
  uncovered timeout, or set a different loss/dust mandate **before** locking.
  Recommend the strict version. Fractional fills can make it decisive.
* **Decision standard:** approve the two separate research verdicts, minimum
  support and replication rule or require a second weekend before even a
  provisional pass. Recommend recording the first verdict and requiring
  replication before advancing beyond replay. No live order is authorized.
