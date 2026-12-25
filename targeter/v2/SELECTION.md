# Targeter v2 selection

## Optional sports capture

`configs/targeter_v2_side_venues.json` enables Hyperliquid and predict.fun by
target budget. Only the anchor catalogues establish fixtures, score coverage,
set activation, pass the volume gate and decide retirement. After allocation,
each optional venue can attach one unambiguous fixture within the time tolerance.
Football uses league and team variants. Soccer requires equal canonical pairs
after aliases in `side_catalogue.json`. Side volume is unknown. Side targets
consume only their own subscription budgets, including retained subscriptions.

Hyperliquid uses the configured deployer and named outcomes only, both coins
per outcome. predict.fun requires structured teams and a complete moneyline;
it retains market evidence including condition IDs and subscribes by market ID
for index set 1. Missing teams and unresolved matches appear in diagnostics.

How one discovery pass turns public venue catalogues into a proposed
subscription set. Everything here runs inside `targeter/v2/run.py` and ends at
the selection report; archive, publication and retention are in
[`DELIVERY.md`](DELIVERY.md).

Pipeline: adapters (`adapters/`) -> canonical records (`models.py`) ->
cross-venue matching (`matching.py`) -> outcome spaces and relationships
(`relationships.py`) -> rule templates (`rules.py`) -> admission, ranking and
budgets (`selection.py`).

## Strategy configuration

Configuration is two files, loaded together by `registry.load_strategy`:

- **The catalogue**, [`targeter/v2/catalogue.json`](catalogue.json) (schema
  [`catalogue.schema.json`](catalogue.schema.json)): static venue mapping
  shipped inside the Targeter image. It holds `sports`, `polymarket_tags`,
  `limitless_category_ids`, `participant_aliases`, `known_rule_templates`,
  `market_classes` and `game_families`: how venues name things, never what to
  select. It changes only when a venue's data format or product set changes,
  or a game is added, and that change ships as a new image.
- **The strategy file**, `configs/targeter_v2.json` for capture (schema
  [`configs/targeter_v2.schema.json`](../../configs/targeter_v2.schema.json)):
  what to select. It holds `version`, `note`, `sports`, `selection`,
  `target_budgets` and the optional `scope` and `ranking`, and names catalogue
  ids only. Each consumer, such as the executor, keeps its own.

The strategy's `sports` must be catalogue sports; catalogue classes and game
families of other sports are not resolved. A catalogue field in a strategy
file is an unknown field. Unknown fields in either file, invalid regular
expressions, duplicate class or game-family identifiers, bad venue thresholds
and non-positive timing or budget values are fatal (`StrategyError`).

Every selection report records `catalogue_version` and `catalogue_sha256`
(the SHA-256 of the catalogue file's bytes). Publication refuses a report
whose catalogue hash differs from the one it is given, just as it refuses a
different `strategy_version`.

| Field | Shipped value |
|---|---|
| `sports` | `soccer`, `esports` |
| `selection.minimum_venues` / `preferred_venues` | 2 / 2 |
| `discovery_horizon_seconds` | 172800 (48 h) |
| `pre_event_seconds` | 3600: capture starts one hour before activation |
| `run_interval_seconds` + `subscription_guard_seconds` | 600 + 60: a bundle is admitted once its capture start is within 660 s |
| `event_time_tolerance_seconds` | 900 |
| `minimum_market_age_seconds` | 1800 |
| `minimum_combined_moneyline_volume_usd` | 25000 |
| `post_start_retention_seconds` | 21600: latest a fresh candidate may be admitted |
| `terminal_clamp_seconds` | 28800: how long a committed bundle may be retained |
| `continuity_degraded_after_seconds` | 14400 |
| `continuity_hold_enabled` | true |
| `maximum_bundles` | 50 |
| `target_budgets` | kalshi 1000, polymarket 1000 subscription IDs. A venue without a budget is never contacted: its catalogue is empty, complete and marked `venue_not_captured`. Only `limitless` may be left out, and the shipped file leaves it out |
| catalogue `polymarket_tags` | `soccer`, `esports` |
| catalogue `limitless_category_ids` | `[53]` |
| catalogue `participant_aliases` | empty |
| catalogue `known_rule_templates` | empty |

Optional selection-config fields (all absent from the shipped file; a file
without them behaves exactly as before).
Unknown keys are fatal. Specified in
[`docs/specs/TARGETER_SELECTION_CONFIG_V1.md`](../../docs/specs/TARGETER_SELECTION_CONFIG_V1.md);
guide schema in [`configs/targeter_v2.schema.json`](../../configs/targeter_v2.schema.json);
worked example in
[`configs/examples/targeter_v2_cs2_single_event.json`](../../configs/examples/targeter_v2_cs2_single_event.json).

| Field | Meaning |
|---|---|
| `scope.sports` | listed sports only; others are rejected `sport_outside_scope` |
| `scope.games` | esports bundles of other games are rejected `game_outside_scope`; other sports are unaffected |
| `scope.market_classes` | other markets are excluded `market_class_outside_scope`, after the volume gate and before relationship analysis |
| `selection.maximum_markets_per_bundle` | keep at most N markets per bundle, taken in order (anchors, class priority, activity, `target_id`) and only alongside a kept cross-venue partner or together with one; the rest are excluded `market_cap_per_bundle` |
| `selection.maximum_markets` | bundle-atomic budget on markets across the selection, additive allocation only; a bundle over it is skipped `maximum_markets_reached` |
| `ranking.keys` / `ranking.priorities` | lexical comparison keys with `asc`/`desc`, and config-supplied integer priorities |

`version` is copied into the report as `strategy_version`; publication refuses
a report whose version differs from the strategy it is given.

The catalogue's `market_classes` maps vendor product shapes to a canonical class, market type
and settlement scope. The shipped classes are `soccer.moneyline_3way`,
`soccer.spread`, `soccer.total_goals`, `soccer.both_teams_to_score`,
`soccer.correct_score`, `esports.series_moneyline`, `esports.map_winner`,
`esports.total_maps` and `esports.map_handicap`. Kalshi soccer patterns name
the exact full-time `competition_scope` values, so half, corner, team-total and
to-advance products match no class. Adding or changing a reusable venue product is a
catalogue edit plus a small adapter-shape test; it never needs an event-specific
parser or fixture.

`participant_aliases` maps a preferred team identity to reviewed aliases and
applies to both event matching and market-side resolution. An alias conflict is
fatal. An unknown nickname stays unmatched; nothing is guessed.

## Canonical model

`models.py` defines the vendor-independent records. Timestamps are aware UTC;
identifiers are deterministic.

- `CanonicalEvent`: venue event ID, sport, league, two participants,
  activation, format, source reference. Esports events also carry `game`,
  `topology`, `game_evidence` and `activation_evidence`.
- `CanonicalMarket`: canonical class, type and scope, subscription IDs, outcome
  labels, normalized parameters, status, rules, creation time, vendor-native
  volume and liquidity, optional `volume_total_usd`, and (for configured
  esports games) `classification_evidence`. `raw` holds the venue record and is
  not part of `as_record()`; see `target_records.py` in `DELIVERY.md`.
- `CatalogSnapshot`: one adapter result. `complete` is false when a pagination
  cap or failure truncated it, or when any classification diagnostic carries
  `completeness_effect`. Duplicate IDs and markets pointing at a missing event
  raise.
- `EventBundle`: a cross-venue event match. `Relationship`: a pair of modeled
  claims with scope and coverage.

Participant normalization is Unicode-safe and case-insensitive, strips club
noise such as `FC`, `FK`, `CF`, `SC` and `AFC`, folds Latin diacritics, and
keeps non-Latin letters and combining marks so unrelated names cannot collapse.

## Venue adapters

`adapters/` is the only place vendor fields are read. Downstream modules see
canonical records only. All three adapters use the durable JSON client in
`adapters/clients.py`. Each venue has its own persistent HTTP session, with
gzip/deflate response decoding; independent venues discover concurrently.
Pagination within a venue remains sequential, and the shared filesystem
request slots retain the cross-process per-host minimum interval. Catalogue
results and failures are collected in adapter order regardless of completion
order. Malformed response shapes and repeated pagination cursors are fatal for
that venue. Injecting a client into `run_shadow` retains serial discovery for
offline/debug callers.

**Kalshi.** Reads the Sports series catalogue, keeps the configured esports
and league series and every soccer series, then pages open events once with
nested markets (`status=open`, `min_close_ts` = now minus post-start retention).
Esports activation precedence is `strike_date`, then nested
`occurrence_datetime`, `expected_expiration_time`, `close_time`; league and
soccer events take their start from `/milestones` (below). Subscribes by
ticker. Kalshi publishes `volume_fp` as a contract count; the adapter sets
`volume_total_usd` to `volume_fp * last_price_dollars` when both are present
(otherwise unknown). That is an estimate of dollars traded, not an explicit
dollar field; `last_price_dollars` stands in for the unpublished average trade
price.

**Polymarket.** Event keyset pagination per configured tag, bounded by the
discovery horizon and post-start retention, nested markets retained. Base,
more-markets and exact-score fragments are inputs; halftime, first/second half,
first-team-to-score and corners fragments are rejected. A moneyline child must
name a participant or draw (or expose a matching multi-outcome set); the parent
`vs` title alone is not enough. The draw is labelled `Draw (Home vs. Away)` and
counts only when both names are the event's own participants. Activation precedence for esports is
`eventStartTime`, `startTime`, `endDate`. `volume_total_usd` is `volumeNum`.
Subscribes by CLOB token ID.

**Limitless.** Pages `/markets/active` with `automationType=sports` plus one
`/markets/active/<category>` source per configured category ID (esports are
listed outside the sports automation type). A change in the reported total
during paging triggers one bounded second pass reconciled by stable vendor ID;
a stable early exhaustion is fatal. Standalone total-goals and
both-teams-to-score props attach by participant pair and shared expiration.
Esports structured fields: `metadata.esportTitle` / `videogameSlug` (game),
`homeTeam` / `awayTeam`, `eventId`, `startMatchTimestampInUTC`,
`numberOfGames`. Only CLOB markets that are not expired or hidden are
accepting; subscribes by market slug. `volume_total_usd` is `volumeFormatted`
(USDC).

Probe caps (`--max-kalshi-series`, `--max-kalshi-pages`,
`--max-polymarket-pages`, `--max-limitless-pages`) set `complete: false`; they
exist for bounded validation, not production runs.

## Esports game families

The catalogue's `game_families` is the classification authority for esports.
Generic esports `market_classes` patterns do not apply once a record belongs to
a configured family. Each family has `id` (lower snake case), `sport: esports`,
`topology: best_of_series`, `polymarket_game_tags`, `venue_game_aliases` and
`venue_products` for all three venues.

Configured families: `league_of_legends`, `counter_strike_2`, `dota_2`,
`valorant`. Honor of Kings is not configured: no second venue publishes
reviewable match products, so its events could never clear the two-venue
minimum. Adding a game is a configuration entry (aliases, Polymarket game tag,
product mappings) plus a contract test; adapters contain no per-game branch.

Reviewed products per family: series winner (`esports.series_moneyline`, the
anchor), numbered map/game winner, total maps/games, and series map/game
handicap. Kalshi maps exact `series_ticker` values (`KX<GAME>GAME`, `...MAP`,
`...TOTALMAPS`; Valorant has no total-maps series). Polymarket maps anchored
`group_title` patterns (`^match winner$`, `^(?:game|map) N winner$`,
`^o/u X games|maps$`, `^(?:game|map) handicap...$`). Limitless maps exact
`metadata.marketType` enums (`match_winner`, `map_winner`, `total_maps`,
`map_handicap`). Tournament-future tickers, within-map rounds, kills, first
blood and similar props match nothing.

Loader rules: aliases must not collide across families; a Polymarket game tag
belongs to one family; Polymarket product patterns must be anchored with `^`
and `$`; a mapping has exactly one of `values` or `patterns`; each mapping
field must be on the venue allowlist (`series_ticker`, `group_title`,
`metadata_market_type`); every referenced canonical class must exist.

Game evidence, per venue:

- Kalshi: an exact configured series ticker establishes the game; the series
  title is supporting evidence. Conflicting configured games are
  `game_classification_conflict` and make the catalogue incomplete.
- Polymarket: the generic `esports` tag, the family's game tag and a
  colon-terminated title prefix (`LoL:`, `Counter-Strike:`, `Dota 2:`,
  `Valorant:`) must agree. A missing or conflicting pair fails closed
  (`unsupported_game` for an unconfigured game, `game_classification_conflict`
  for disagreement). An anchor-shaped product that cannot be classified is
  `unclassified_anchor_candidate` and makes the catalogue incomplete; an
  unclassified sibling is `unclassified_sibling_product` and does not.
- Limitless: exact `esportTitle` or `videogameSlug`, with a colon-prefix title
  fallback only on structurally sports records. Absence of any configured game
  is a normal zero-result observation.

Participant grammar: HTML-unescape, NFKC, collapse whitespace; remove a
configured game alias only as a colon-terminated prefix; require exactly one
separator (`vs`, `vs.`, `versus`, `v.`, `@`) else `participant_parse_failed`;
strip a terminal `(BO<N>)` / `(Best of <N>)` annotation from the right
participant and an exact product suffix (`: Map N`, `: Total Maps`, ...) only
after the split. Hyphens inside team names are data.

Best-of is parsed from `BO<N>` / `best of N` (one or two digits). Conflicting
values in one event are `intra_event_format_conflict`. The count of listed map
markets is never used to infer a format. Kalshi rule text may supply secondary
activation evidence through one anchored `originally scheduled for <Month> <d>,
<yyyy> at <h>:<mm> <AM|PM> <EDT|EST|ET>` grammar (`America/New_York`; an
explicit `EDT`/`EST` must match the date's offset); all clauses in an event
must agree, otherwise `conflicting_rule_times` and no rule evidence. Rule
evidence never overwrites structured time.

## Kalshi soccer fixtures

Kalshi's events catalogue has no kickoff and shortens team names, so a soccer
event is read from Kalshi's structured records instead of its text:

- **Kickoff** is the `start_date` of the one `/milestones` record that lists
  the event. `occurrence_datetime` repeats the expected expiration, three to
  four hours after kickoff, and is never read.
- **Teams** are the milestone's `home_team_id` and `away_team_id`, named by the
  official `name` of their `/structured_targets` records. Kalshi lists women's
  teams under the club's name and marks them only in `gender`, so a female
  team's name gets a `Women` suffix unless it already says so; it can then
  never match the men's side.
- **Product** is `product_metadata.competition_scope`.
- **Claims** come from `custom_strike` and `floor_strike`, not label text:
  "Leeds wins 1-0" puts the winner's goals first even when Leeds is away, and
  club names carry digits. A spread is stored as a negative handicap, and a
  moneyline must hold exactly home, away and draw.

An event these records leave open is skipped with a warning
(`soccer_milestone_missing`, `_ambiguous` or `_without_start`,
`soccer_team_unresolved`, `soccer_moneyline_not_three_way`,
`soccer_competition_scope_missing`) and does not make the catalogue incomplete.
Matching still needs equal canonical names: a club whose official Kalshi name
differs from the other venue's (`Celtic Glasgow` / `Celtic FC`) stays unmatched
until `participant_aliases` maps it.

## Points-game leagues

The catalogue's `league_families` is the classification authority for
two-team points games: NBA, NCAA men's basketball, NFL, NCAA football and NHL.
A family names its sport, whether a regulation-plus-overtime tie can settle
(`ties_possible`, true for American football, where both venues pay a tie
50/50), and one structured key per venue:

- Kalshi: `details.league` of the `/milestones` record that lists the event,
  plus `series_ticker` products (`KXNBAGAME`, `KXNBASPREAD`, ...).
- Polymarket: a tag slug for discovery, the league on both `teams[]` entries,
  and `sportsMarketType` products (`moneyline`, `spreads`, `totals`).

Points classes (`moneyline_2way`, `point_spread`, `total_points`) have scope
`full_game` and no `venue_patterns`: they are mapped only through a league
family, and a points class no family maps is a catalogue error. Each venue has
exactly one moneyline product per family. NHL maps the moneyline only, because
a shootout goal makes spread and total settlement venue-specific.

Activation is the Kalshi milestone `start_date` and the Polymarket
`startTime`. Kalshi `occurrence_datetime` and `expected_expiration_time` are
not start times and are never read. An event whose milestone is missing,
ambiguous, from another league or without a start is reported
(`league_milestone_*`) instead of guessed. Polymarket events whose teams are not
in the family's league (`league_team_mismatch`), or whose title participants do
not map to exactly one team (`participant_team_unresolved`), are reported too.

Markets carry claims in `parameters.claims`, one per token: `win` (side),
`cover` (side, handicap) or `over`/`under` (line). Lines must be half points;
an integer line can push and is not read. A Kalshi product's team code must
agree with its subtitle's team, and a Polymarket spread must name the team in
its first outcome; anything else is unclassified.

Team names differ across venues (`Portland` / `Trail Blazers`, `Ohio St.` /
`Ohio State Buckeyes`), and abbreviations disagree too (`CGY` / `cal`), so
identity uses no team table. A Polymarket event joins a Kalshi fixture when the
fixtures share the league family, start within `event_time_tolerance_seconds`,
and pair both teams one-to-one by published names (`parsing/leagues.py`): over
their shared length every token of one name is a prefix of the other's. A
token-for-token agreement outranks a prefix-only one, so `South Dakota` /
`South Dakota St.` resolves. If no pairing beats every other, the event is
isolated with `league_fixture_ambiguous`. Home/away orientation is not
required, because neutral-site games list it differently on the two venues.
A school one venue names by a nickname only (`Boston University` / `Boston
Terriers`) stays unmatched: a visible false negative.

The outcome space is `build_points_space` over integer (margin, total) pairs,
grouped by which margin and total thresholds they exceed. Its breakpoints are
the bundle's own lines plus margin 0, and its coverage is `EXHAUSTIVE`.

## Matching

`matching.match_events` operates on anchors first, then siblings.

1. **Anchors.** An esports event is an anchor when it owns a series moneyline
   (or `soccer.moneyline_3way`); other esports fragments are siblings. Events
   with no game (soccer) are all treated as anchors. Only anchors create
   bundles.
2. **Identity.** Anchors partition by exact `(sport, game, topology, unordered
   canonical participant pair)`, so identical teams in different games never
   share a bundle. League labels differing is a warning
   (`league_labels_differ`), not identity. A participant-alias collision
   rejects the event.
3. **Time clusters.** Evidence pairs from distinct venues within
   `event_time_tolerance_seconds` (900) produce proposals at their median;
   clusters are non-transitive: the span of a whole cluster must stay within
   tolerance, so events at `t`, `t+10`, `t+20` minutes do not merge. An anchor
   supporting two distinct clusters is `activation_time_ambiguous`; two anchors
   from one venue in a cluster is `same_venue_anchor_ambiguous` (that venue is
   dropped from the cluster).
4. **Bundle.** A cluster with anchors on at least `minimum_venues` distinct
   venues becomes a bundle. Activation is the median of the supporting
   evidence. Evidence precedence: structured primary, structured secondary,
   reviewed rule-template evidence, then lexical field. A venue whose primary
   time disagrees but whose secondary evidence agrees is attached and the
   disagreement is kept as `activation_primary_conflict`; a venue that cannot
   support the cluster is `activation_time_conflict` and never vetoes two
   agreeing venues.
5. **Format.** Known unequal formats are `competition_format_mismatch`. One
   unique known format plus unknown ones resolves to the known value. An
   all-unknown bundle can match but cannot build an outcome space.
6. **Siblings.** After anchors are fixed, a sibling fragment attaches when
   sport, game, topology and participants equal the bundle, one of its
   evidence instants is within tolerance, its known format equals the bundle's,
   and it supports exactly one bundle. Otherwise `sibling_no_anchor` or
   `sibling_ambiguous`. Several fragments per venue may attach; siblings never
   change activation, count toward the venue minimum, or contribute anchor
   volume.
7. Fewer than two venues is `fewer_than_minimum_venues`. Rejections are listed
   in the report, never guessed through.

## Relationships

`relationships.py` adapts canonical markets into `analysis/` outcome spaces and
masks.

- Soccer uses a bounded regulation score grid whose cap derives from the listed
  lines; its coverage is always `INCOMPLETE_COVERAGE`.
- Esports uses an exhaustive reachable map-sequence space only when the bundle
  has one known first-to-clinch format in `SUPPORTED_BEST_OF` = {1, 3, 5, 7, 9}
  (a sequence ends when a side reaches `N//2 + 1` wins; counts 2, 6, 20, 70,
  252). Any other observed format (BO2, even, greater than 9) is preserved in
  the report and the candidate is rejected `unsupported_series_format`; the odd
  enumerator is never called. An esports bundle without an unambiguous format
  yields `series_scope_missing_unambiguous_best_of_format`.
- Positive handicaps keep handicap semantics (`Chelsea +1.5` includes a draw
  and a one-goal loss). A two-token handicap emits both complementary sides or
  fails closed.
- Correct-score parameters are translated from each venue's participant order
  to the bundle's before masks are compared.

The engine derives `IDENTITY`, `IMPLICATION`, `REVERSE_IMPLICATION`,
`MUTUAL_EXCLUSION` and `OVERLAP`. Only non-`OVERLAP` cross-venue relationships
make a market eligible and consume budget; `OVERLAP` stays as report evidence.
Findings are happy-path/conditional discovery evidence, not unconditional
arbitrage.

## Rule templates

`rules.py` reduces rule text to content-addressed templates: participants,
event title, dates, times and numeric parameters are replaced by placeholders,
and the template ID hashes the normalizer version, venue, sport, canonical
class and normalized text. A new ID is `UNREVIEWED`; listing it in
`known_rule_templates` makes it `KNOWN` (review status only, not semantics).
Several templates for one venue and class inside a bundle emit non-blocking
drift evidence (`rule_drift`). Changed postponement, cancellation or forfeit
clauses do not block capture.

The only automated blockers are explicit contradictions of the configured
scope: a regulation/full-time class whose rules include extra time or
penalties (`rules_include_extra_time_but_class_is_regulation`), a full-time
class that says first half only (`rules_are_first_half_but_class_is_fulltime`),
and a series class that says single map (`rules_are_single_map_but_class_is_series`).
A negated mention ("not including extra time") is not a contradiction.

Review workflow for a new vendor product: inspect normalized market and
template evidence from a shadow run; if the normal settlement archetype already
exists, update that class's venue pattern; if it is a genuinely different
scope, add a new class and resolver rather than widening a regex; add a small
adapter-shape test and a relationship test; optionally list reviewed template
IDs; run another shadow pass.

## Admission, exclusion and ranking

Event admission (`selection._candidate`) rejects with these reasons:

| Reason | Condition |
|---|---|
| `fewer_than_minimum_eligible_venues` | eligible markets cover fewer than `minimum_venues` |
| `no_cross_venue_structural_relationship` | no non-`OVERLAP` cross-venue relationship |
| `unsupported_series_format` | see Relationships |
| `series_scope_missing_unambiguous_best_of_format` | see Relationships |
| `combined_moneyline_volume_usd_below_minimum` | known USD/USDC moneyline volume below 25000 |
| `before_capture_lookahead` | capture start later than now + 660 s |
| `past_post_start_retention` | activation older than now - 21600 s |

The volume gate sums `volume_total_usd` over trusted moneyline anchors
(`moneyline_3way`, `series_moneyline`) only; map, total and handicap volume
never counts. A market with unknown dollar volume contributes nothing and is
counted under `moneyline_volume_usd_coverage` (`known_markets` /
`unknown_markets` per venue). Native fields (`volume_24h`, `volume_total`,
`liquidity`) are log-scaled activity ranking inputs with different units and
never enter the gate. Kalshi's `volume_fp` is a contract count and is not
itself dollars; the dollar figure used for Kalshi is the adapter estimate
described above.

Market-level checks are independent of event admission. A market is excluded
(recorded under `market_exclusions`, never vetoing the event or other
siblings) when it is not open for orders, younger than
`minimum_market_age_seconds` when creation time is known, contradicts its
normal scope, has invalid parameters (`invalid_product_parameters`), lies
outside the series (`product_outside_series_format`: map index above best-of,
totals/handicaps not separating reachable lengths), fails esports product
validation, or participates in no cross-venue relationship
(`no_modeled_cross_venue_relationship`). The event fails only when the
surviving set can no longer meet an event-level gate. A missing creation time
is not treated as proof of a new market.

With `scope` or `selection.maximum_markets_per_bundle` set, the same exclusion
mechanism applies: the class filter runs after the moneyline-volume gate is
computed (the gate still measures moneyline liquidity when moneylines are out
of scope) and before relationship analysis. The per-bundle cap runs after the
exclusions and scope filter and before the event gates, so a cap that breaks
the event rejects it visibly through the usual reasons; `eligible_market_ids`
lists only the kept markets, which keeps publication's equality check intact.
Relationships and score are recomputed only when a class scope or cap actually
removed a market.

Ranking is a lexical tuple, not a weighted scalar: venue coverage (3 venues
outrank any number of 2-venue bundles), cross-venue relationship quality
(`IDENTITY` 40, implications 20, `MUTUAL_EXCLUSION` 10), market-class breadth,
activity, then activation time and bundle ID. `score` and `score_components`
are reported diagnostics. Allocation is bundle-atomic against per-venue
subscription-ID budgets and `maximum_bundles`; a bundle that does not fit is
not partially selected and is reported under `selection.allocation_rejections`
as `target_budget_exceeded` or `maximum_bundles_reached`. Continuity-protected
bundles are allocated first; see `DELIVERY.md`.

With `ranking` configured, the tuple is the configured `keys` (each `asc` or
`desc`) followed by `bundle_id` ascending. Available keys: `venue_coverage`,
`cross_venue_relationships`, `market_class_breadth`, `activity`
(the `score_components`), `moneyline_volume_usd` (the gate figure),
`activation_time`, and the config-priority keys `game_priority`,
`market_class_priority_max`, `market_class_priority_sum` and
`venue_set_priority` (values from `ranking.priorities`, `default` when
unlisted). `score` and `score_components` are unchanged and continuity-protected
bundles still order by `score`. `selection.maximum_markets` counts markets
already allocated, including protected ones, and never alters protected
allocation or publication's protected-floor check.

## Selection report

Written as `selection_report.json[.zst]` with `report_version: 3`,
`mode: "shadow"`, `strategy_version`, `generated_at`, `run_id`,
`input_complete`, `discovery_failures`, `catalogs` (per-venue summaries with
`complete` and `classification_diagnostics`), `match_rejections`, `candidates`,
`continuity`, `selection` (`bundle_ids`, `targets` per venue, `budget_used`,
`allocation_rejections`, `publication_performed: false`) and
`finding_semantics`. Each candidate carries `event_status`
(`ELIGIBLE`/`REJECTED`), `rejection_reasons`, `admission` (threshold, combined
and per-venue known volume, coverage), `market_exclusions`,
`eligible_market_ids`, `relationship_analysis`, `rule_assessment`, and for
esports `game`, `topology`, `format_observed`, `best_of`, `format_status`
(`supported`/`unknown`/`conflicting`/`unsupported`) and `outcome_space_status`
(`exhaustive_normal_path`, `not_built_unknown_format`,
`not_built_format_conflict`, `not_built_unsupported_format`). Arrays are
deterministically sorted. Only when the strategy uses at least one
selection-config field, `selection.configuration` echoes the resolved scope,
both market caps (`null` when unset), the effective ranking keys including the
implicit `bundle_id`, and the priorities, and each eligible candidate carries
`rank_values` (`{key: value}` for every effective ranking key, timestamps in
`isoformat`; the default order is reported when only scope or caps are set).
`report_version` stays 3. `input_complete` is true only when every supported
venue produced a complete catalogue with no adapter failure.

## Tests

Offline and contract-shaped; no live APIs and no frozen vendor responses.

```bash
.venv/bin/python -m unittest tests.test_targeter_v2 tests.test_targeter_v2_lol \
  tests.test_targeter_v2_esports_games tests.test_targeter_v2_selection_config \
  tests.test_targeter_v2_us_sports tests.test_masks
```

A live acceptance pass is `targeter/run_v2.py --mode shadow --no-response-cache`
(see `targeter/README.md`); its run directory is evidence for review, not a
fixture.
