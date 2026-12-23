"""The economic strategy runtime: time, staging, intervals, episodes, slices.

A strategy supplies requirements, baskets and a pure ``evaluate``; this module
owns everything else (complement spec §§3, 5, 7 and SDK spec §4):

- the cut clock, quiet scope entry and pre-start prologue initialization;
- one read and one walk per touched book side per cut, shared by every real
  and control entity through detached ``BookView`` objects;
- same-time staging: only the final state at a time is committed, superseded
  positive intermediates are counted in ``instantaneous_positive``;
- per-key status/value-class time, episodes and slices with zero-length
  suppression, ``SCOPE_END`` closure and censoring at run end;
- controls, including the bounded view ring of ``time_shift``;
- count-based retained-state bounds and bounded output in close order;
- opt-in fill checks (SDK spec §13): one priced fill per episode of the
  trigger kind, opened when every governing sizing is tradeable, priced once
  at open and ended by a per-leg kill price or by the trigger turning false.

Layout 1 (complement policy 1) writes the frozen V1 interval partition, with
skew as a measurement dimension. Layout 2 never splits time on skew: skew is
recorded at episode and slice open, and latency-qualified entry time is
attributed to the skew at each entry instant, inside positive slices only.
"""

from __future__ import annotations

import heapq
import json
from bisect import bisect_right
from operator import is_
from pathlib import Path

from replay.economic_fills import Fill  # noqa: F401  (re-exported for strategies)
from replay.economic_intervals import CutClock, EpisodeMath
from replay.economic_sdk import bounds
from replay.economic_sdk.entities import resolve
from replay.economic_sdk.entity_tables import admitted, table_chunks, write_table
from replay.economic_sdk.framing import commit_frame
from replay.economic_sdk.fills import (FILL_LIVE, KILL_PRICE, check_experiment, check_spec,
                                       END_BOOK_LINE, end_books,
                                       crossed, price)
from replay.economic_sdk.output import Layout, aggregate_files, group_of, row_common
from replay.economic_sdk.storage import configured_storage
from replay.economic_sdk.types import CONTROL, EVALUATED, REAL, BookRequirement, Context, GameRequirement, Observation
from replay.economic_sdk.game import ANCHORS, Timeline, binding as game_binding, episode_game, game_policy
from replay.economic_sdk.views import _NO_LADDERS, LadderMirror, ViewBuilder, quote_ages, touched_sides, unavailable_view
from replay.fees.lazy import assessment_json
from replay.preparation import digest, encoded
from replay.strategy_sdk import LineWriter, plain
from replay.streams.protocol import require
from replay.supervisor import write_json_durable

# Book sides each declared input source reads.
_SOURCE_SIDES = {"best": frozenset(("bid", "ask")), "crossed": frozenset(("bid", "ask")),
                 "kalshi_complement_ask": frozenset(("bid",)),
                 "kalshi_complement_bid": frozenset(("ask",))}
_FILL, _TRANSFORM, _BEST, _CROSSED = 0, 1, 2, 3
# The native side each projected input is derived from.
_SOURCE = {"kalshi_complement_ask": "bid", "kalshi_complement_bid": "ask"}


def episode_id(scope, entity, kind, start):
    return digest([scope, entity, kind, str(start)])


def quotes_json(quotes):
    return [[[str(price), str(quantity)] for price, quantity in leg] for leg in quotes]


class _Ring:
    """Committed views of one book in time order, with shared-fill refcounts."""

    __slots__ = ("times", "views", "costs", "fills")

    def __init__(self):
        self.times, self.views, self.costs, self.fills = [], [], [], {}


def _view_fills(view):
    for group in (view.fills, view.transformed):
        for fills in group.values():
            yield from fills.values()


class _Episode:
    __slots__ = ("entity", "kind", "start", "open_values", "open_quotes", "maxima",
                 "opening_skew", "slice_start", "slice_skew", "slice_values",
                 "quotes", "qualified", "viable", "opening_survival", "cost", "fill",
                 # layout 2 only
                 "open_class", "open_reasons", "class_now", "class_since", "slice_classes",
                 "class_ns", "qualifying", "skew_points", "by_skew", "at_max", "open_game", "max_game")


def _fingerprint(views, plan):
    """Every object a declared input reads, flattened; compared by identity.

    Equal fills are interned by the view builder, so an unchanged input is the
    same object. A false mismatch only costs a re-evaluation.
    """
    parts = []
    for view, sources in zip(views, plan):
        if view.validity != "usable":
            parts.append(view.validity)
            parts.append(view.reason)
            continue
        for kind, name, size in sources:
            if kind == _FILL:
                parts.append(view.fills[name][size])
            elif kind == _TRANSFORM:
                parts.append(view.transformed[name][size])
            elif kind == _CROSSED:
                parts.append(view.crossed)
            else:
                parts.append(view.best_bid)
                parts.append(view.best_ask)
    return parts


def _same(left, right):
    return len(left) == len(right) and all(map(is_, left, right))


class Runtime:
    """Supervisor-facing callable wrapping one configured ``Strategy``."""

    def __init__(self, strategy, context):
        self.strategy = strategy
        experiment = self.experiment = strategy.experiment
        self.legacy = experiment.layout == 1
        check_experiment(experiment)
        self.storage = configured_storage(context["config"], experiment.layout)
        # Fill mode (spec §13): the trigger kind's episodes are priced fills.
        self.fill = experiment.fills
        self.snapshot = strategy.snapshot
        self.root = Path(context["output_directory"])
        require(self.root.is_dir() and not any(self.root.iterdir()), "output directory must be empty")
        self.binding = {k: context[k] for k in ("run_id", "attempt_id", "group", "identity")}
        requirements = strategy.requirements(self.snapshot, experiment.policy)
        self.game = None
        self.game_timers = []
        self.game_requirement = requirements.game
        self.game_entities = set()
        game_cost = 0
        if "game" in experiment.policy:
            from replay.game_state import load
            require(not self.legacy, "game state requires SDK layout 2")
            policy = game_policy(experiment.policy["game"])
            document = load(policy["input"]["path"], policy["input"]["sha256"], self.snapshot)
            self.game = Timeline(document, policy, int(self.snapshot["config"]["start_ns"]))
            # JSON-shaped header/details plus all possible declared pending
            # timers. This reservation covers the overlay without keeping it.
            game_cost = 2 * bounds.json_cost(plain(document)) + len(self.game.facts) * (
                512 + 128 * (bounds.INT + bounds.SLOT))
        if self.game_requirement is not None:
            require(type(self.game_requirement) is GameRequirement and self.game is not None,
                    "game requirement needs game policy")
            timers = self.game_requirement.timers
            require(type(timers) is tuple and len(timers) <= 128 and len(set(timers)) == len(timers),
                    "game timers declaration")
            for anchor, offset in timers:
                require(anchor in ANCHORS and type(offset) is int and 0 <= offset <= 2**64 - 1,
                        "game timer anchor/offset")
        from replay.economic_sdk.retention import required
        self.retention = required(self.snapshot, experiment.policy, timeline=self.game,
                                  timers=self.game_requirement.timers if self.game_requirement else ())
        if self.legacy:
            self.layout_files = Layout(experiment)
            names = self.layout_files.files
        else:
            self.groups = aggregate_files(experiment)
            names = tuple(group + name for group, files in self.groups.items()
                          for name in files if name.endswith(".ndjson"))
        self.plans = {(p["instrument"], p["orientation"]): plain(p) for p in self.snapshot["plans"]}
        self.entity_table_bytes = admitted(strategy, self.snapshot, self.plans)
        self.writers = {}
        for name in names:
            path = self.root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            self.writers[name] = LineWriter(path, max_bytes=bounds.MAX_BYTES,
                                            max_records=bounds.MAX_ROWS,
                                            max_line_bytes=bounds.MAX_LINE)
        self.clock = CutClock(self.snapshot)
        self.budget = bounds.StateBudget()
        self.budget.charge(experiment.static_reservation + bounds.json_cost(self.snapshot)
                           + bounds.json_cost(experiment.policy))

        if self.game is not None:
            self.budget.charge(game_cost)
        self.builders = {}
        self.mirrors = {}  # book -> its LadderMirror; probes keep eager per-view ladders
        probes = self.fill is not None and self.fill.probes is not None
        for key, requirement in sorted(requirements.books.items()):
            require(key in self.plans and type(requirement) is BookRequirement, "book requirement")
            detached = self.fill is not None and not probes and bool(requirement.ladders)
            self.builders[key] = ViewBuilder(requirement, self.plans[key], ages=probes, detached=detached)
            if detached:
                self.mirrors[key] = LadderMirror(self.builders[key])
        self.profile = None
        if requirements.profile is not None:
            from replay.economic_sdk.profile import Collector
            self.profile = Collector(requirements.profile, self.snapshot, strategy.snapshot_sha256,
                                     self.root, experiment.experiment_sha256, self.budget,
                                     views=self.views_for_profile)

        self.kind_classes = {value: frozenset(k for k in experiment.kinds
                                              if value in experiment.episode_classes[k])
                             for value in experiment.value_classes}
        self.kind_classes[None] = frozenset()
        self.statuses = frozenset(("UNUSABLE", "ONE_SIDED", "DEPTH_LIMITED", EVALUATED)
                                  + experiment.diagnostic_statuses)
        self.tiers = experiment.tiers_ns
        self.tier_ints = tuple(int(t) for t in self.tiers)
        self.edges = experiment.skew_edges_ns

        # Time-shift history: one ring per (book, shift) over every scope, so a
        # control entering a later scope still sees exact shifted history.
        self.shifts = {}
        shifted = any(control.kind == "time_shift" for control in experiment.controls)
        for index in range(len(self.snapshot["scopes"])) if shifted else ():
            for entity in resolve(strategy, self.snapshot, index, self.plans).values():
                if entity.shift is not None:
                    key = entity.legs[entity.shift[0]]
                    self.shifts.setdefault(key, set()).add(entity.shift[1])
        self.rings = {key: _Ring() for key in self.shifts}
        self.timers = []

        self.plain = False  # set at the initial cut; see _cut
        self.scope = 0
        self.sequence = -1
        self.risk_sequence = 0
        self.views = {}
        self.view_costs = {}
        self.entities = {}
        self.entities_cost = 0
        self.index = {}
        self.reverse = {}
        self.shift_reverse = {}
        self.memo = {}      # entity -> (context-free observation, charge), valid until an input changes
        self.reads = {}
        self.plans_of = {}
        self.slots = {}     # book -> ((kind, name, size, entities reading it), ...)
        self.live = {}      # book -> entities a mere touch of the book concerns (see _select)
        self.current = {}
        self._plain_costs = {}
        self._context = None, None
        self.open_measurements = {}
        self.denominators, self.denominator_cost = {}, 0
        self.reasons, self.reason_list = {}, []
        self.episodes = {}
        self.instantaneous = {}
        self.staged_time = None
        self.staged = {}
        self.staged_books = set()
        self.episode_rows = 0
        # Fill mode: per-entity static spec, open fill state (trigger-positive
        # time: live or a no-fill reason) and its denominator partition.
        self.fill_specs, self.fill_specs_cost = {}, 0
        self.fill_state = {}
        self.fill_ns = {}
        self.epochs = {}
        self.probes = None
        self.age_commits = {}
        self.age_staged_books = set()
        if self.fill is not None and self.fill.probes is not None:
            from replay.economic_sdk.probes import Manager
            self.probes = Manager(self)
        self.terminal = self.finished = self.poisoned = False

    @property
    def layout(self):
        """Descriptors of the current scope's entities, for inspection only."""
        return {entity_id: entity.descriptor for entity_id, entity in self.entities.items()}

    def views_for_profile(self, key):
        return self.views.get(key)

    # -- callback ---------------------------------------------------------
    def __call__(self, cut):
        try:
            if self.poisoned or self.terminal:
                require(False, "closed economic strategy")
            sequence = cut.sequence
            if sequence != self.sequence + 1:
                require(False, "economic sequence")
            self.sequence = sequence
            self.risk_sequence = cut.risk_sequence
            if cut.kind == "cut" and self.plain:
                self._cut(cut)
                return
            if cut.kind == "initial":
                require(cut.sequence == 0)
                from replay.economic_sdk.retention import check
                check(cut.body, self.retention)
                self.strategy.bind(cut.body)
                start = self.clock.start
                for key, builder in self.builders.items():
                    self._set_view(key, builder.build(cut.books[key], start))
                    if key in self.mirrors:
                        self._mirror(key, cut.books[key], None)
                for key in self.rings:
                    self._ring_append(key, start, self.views[key])
                if self.profile is not None:
                    self.profile.initial(cut, start)
                self._scope(0)
                if self.game is not None:
                    self._release_game(start)
                    while self.game_timers and self.game_timers[0] <= start:
                        heapq.heappop(self.game_timers)
                self._stage(start, set(self.entities))
                require(self.strategy.bound, "missing initial")
                # Nothing but the runtime itself needs to see every cut.
                self.plain = (not self.legacy and self.profile is None and self.probes is None and self.game is None
                              and not self.rings)
                return
            require(self.strategy.bound, "missing initial")
            if cut.kind == "terminal":
                end = self.clock.terminal()
                self._flush_stage()
                self._advance(end)
                self._close_scope(end, "RUN_END", True)
                if self.probes is not None:
                    self.probes.terminal(end)
                if self.profile is not None:
                    self.profile.terminal(end, cut.risk_sequence)
                self.terminal = True
                return
            require(cut.kind == "cut")
            self._cut(cut)
        except Exception:
            self.poisoned = True
            raise

    def _cut(self, cut):
        raw, time = self.clock.observe(cut)
        staged_time = self.staged_time
        if staged_time is not None and time > staged_time:
            self._flush_stage()
            staged_time = None
        entered = self._advance(time) if staged_time is None else ()
        if self.plain and not entered and raw >= self.clock.start:
            transitions = cut.body["book_transitions"]
            if not transitions or self._quiet(transitions, cut.books, time):
                return
        changed = touched_sides(cut)
        affected = set(entered)
        if raw < self.clock.start:
            affected.update(self.entities)
        moves = []
        operations = {}
        if self.mirrors:
            for transition in cut.body["book_transitions"]:
                key = transition["key"]
                operations.setdefault((key["instrument"], key["orientation"]), []).append(
                    transition["decision"].get("operations"))
        for key, sides in changed.items():
            builder = self.builders.get(key)
            if builder is not None:
                old = self.views.get(key)
                new = builder.build(cut.books[key], time, old, sides)
                self._set_view(key, new, old)
                if key in self.mirrors:
                    self._mirror(key, cut.books[key], None if sides is None else operations[key])
                moves.append((key, sides, old, new))
                if key in self.rings:
                    self.staged_books.add(key)
        if self.profile is not None:
            self.profile.cut(cut, raw, time, changed)
        dirty, skew_only = set(), set()
        for key, sides, old, new in moves:
            self._changed_inputs(key, old, new, dirty)
        affected |= dirty
        for key, sides, old, new in moves:
            self._select(key, sides, affected, skew_only)
        # A changed time-shift book must reach its ring at this exact time,
        # even when no entity is staged now.
        if self.staged_books or self.probes is not None:
            self._begin_stage(time)
        if affected:
            self._stage(time, affected, dirty)
        # Resolve every economic dependency first: another changed leg in
        # this cut may require evaluation rather than a skew-only refresh.
        if skew_only:
            for entity_id in sorted(skew_only - affected):
                self._stage_skew(entity_id, time)

    def _quiet(self, transitions, books, time):
        """Apply a cut that cannot change any declared input; ``False`` applies nothing.

        Every operation lies beyond what each view's largest walk consumed
        (``ViewBuilder.quiet``), so rebuilding would return the same fills and best
        quotes. Only the last-change times move, the ladder mirrors follow, and
        ``live`` entities (skew, retries, kill prices) are staged as usual.
        """
        views, touched = self.views, []
        for transition in transitions:
            key = transition["key"]
            key = (key["instrument"], key["orientation"])
            view = views.get(key)
            if view is None:
                continue  # planned, but no basket or fill reads it
            decision = transition["decision"]
            if decision["kind"] != "operations":
                return False
            below, above = self.builders[key].quiet
            operations = decision["operations"]
            for operation in operations:
                price = int(operation["price"]["atoms"])
                if price >= below if operation["side"] == "bid" else price <= above:
                    return False
            touched.append((key, view, operations))
        live, concerned = self.live, False
        for key, view, operations in touched:
            view.last_change = time
            if key in self.mirrors:
                view.ladders = _NO_LADDERS
                self._mirror(key, books[key], (operations,))
            concerned = concerned or live.get(key)
        if concerned:
            affected, skew_only = set(), set()
            for key, _, _ in touched:
                self._select(key, None, affected, skew_only)
            if affected:
                self._stage(time, affected)
            for entity_id in sorted(skew_only - affected):
                self._stage_skew(entity_id, time)
        return True

    def _changed_inputs(self, key, old, new, dirty):
        """Add to ``dirty`` every entity with a declared input on ``key`` that changed.

        Views intern equal objects, so an unchanged input is the same object. An
        entity is evaluated in the very cut that changes one of its inputs, so a
        context-free observation outside ``dirty`` is still exact.
        """
        slots = self.slots.get(key)
        if slots is None:
            return
        if old is None or old.validity != "usable" or new.validity != "usable":
            for _, _, _, readers in slots:
                dirty.update(readers)
            return
        if new.fills is old.fills:
            return  # BookView.moved: only the last-change time differs
        for kind, name, size, readers in slots:
            if kind == _FILL:
                same = new.fills[name][size] is old.fills[name][size]
            elif kind == _TRANSFORM:
                # A projection is a pure function of its native fill.
                same = new.fills[name][size] is old.fills[name][size]
            elif kind == _CROSSED:
                same = new.crossed is old.crossed
            else:
                same = new.best_bid is old.best_bid and new.best_ask is old.best_ask
            if not same:
                dirty.update(readers)

    def _select(self, key, sides, affected, skew_only):
        """Add the entities that a touch of ``key`` concerns although no input changed.

        ``live`` holds those whose latest observation is not context-free or has
        predicates, those without declared inputs, and the trigger-positive ones.
        In layout 2 an unchanged observation is reused, while positive episodes
        still track live skew. In layout 1 skew is a measurement dimension, so
        the entity is staged when its skew bucket moves.
        """
        if self.legacy:
            self._select_legacy(key, sides, affected)
            return
        staged, current, fill_state = self.staged, self.current, self.fill_state
        for entity_id in self.live.get(key, ()):
            if entity_id in affected:
                continue
            if entity_id in fill_state:
                # A live fill checks its kill prices, and a trigger-positive
                # entity without one retries, on every committed leg update.
                affected.add(entity_id)
                continue
            value = staged.get(entity_id)
            value = value[0] if value is not None else current.get(entity_id)
            if value is None or not value[0].context_free or (entity_id, key) not in self.reads:
                affected.add(entity_id)
            elif value[0].predicates:
                skew_only.add(entity_id)

        if not self.experiment.controls_episodes:
            return
        # Shifted inputs change only at their timer, but their *live* books
        # also define skew. Reuse the observation until the timer fires.
        for shift in self.shifts.get(key, ()):
            for entity_id in self.shift_reverse.get((key, shift), ()):
                if entity_id in affected:
                    continue
                value = staged.get(entity_id)
                value = value[0] if value is not None else current.get(entity_id)
                if value is not None and value[0].predicates:
                    skew_only.add(entity_id)

    def _select_legacy(self, key, sides, affected):
        for entity_id in self.reverse.get(key, ()):
            if entity_id in affected:
                continue
            value = self.staged.get(entity_id)
            value = value[0] if value is not None else self.current.get(entity_id)
            read = self.reads.get((entity_id, key))
            if value is None or not value[0].context_free or read is None:
                affected.add(entity_id)
            elif sides is None or not read.isdisjoint(sides):
                affected.add(entity_id)
            elif value[0].status == EVALUATED:
                entity = self.entities[entity_id]
                if self._skew(entity, value[0].skew_legs)[1] != value[1]:
                    affected.add(entity_id)

    def _track(self, entity_id, observation):
        """Keep ``live`` membership in step with an entity's latest observation."""
        entity = self.entities[entity_id]
        if entity.admission is not None:
            return  # never reads a book
        needed = (not observation.context_free or bool(observation.predicates)
                  or entity_id in self.fill_state or entity_id not in self.plans_of)
        if needed != (entity_id in self.tracked):
            (self.tracked.add if needed else self.tracked.discard)(entity_id)
            for position, key in enumerate(entity.legs):
                if entity.shift is None or entity.shift[0] != position:
                    group = self.live.setdefault(key, set())
                    (group.add if needed else group.discard)(entity_id)

    def _stage_skew(self, entity_id, time):
        entity = self.entities[entity_id]
        if entity.cls == CONTROL and not self.experiment.controls_episodes:
            return  # aggregate-only controls have no skew output
        value = self.staged.get(entity_id)
        value = value[0] if value is not None else self.current[entity_id]
        observation, previous_skew = value
        skew = self._skew(entity, observation.skew_legs)
        if skew != previous_skew:
            self._begin_stage(time)
            self._retain_staged(entity_id, (observation, skew), count_instantaneous=False)

    # -- views and history ---------------------------------------------------
    def _mirror(self, key, book, operations):
        """Follow one book change; bump the ladder epoch exactly when a retry could notice.

        Epochs are compared only for a trigger-positive entity without a live
        fill, and only since its last pricing. While one watches this book, equal
        ladders keep the epoch; otherwise nobody compares and any value will do.
        """
        mirror, fill_state = self.mirrors[key], self.fill_state
        watched = fill_state and any(entity in fill_state and fill_state[entity][1] != FILL_LIVE
                                     for entity in self.live.get(key, ()))
        before = mirror.read() if watched else None
        mirror.update(book, operations)
        if not watched or mirror.read() != before:
            self.epochs[key] = self.epochs.get(key, 0) + 1
        ladders, pairs = mirror.shape()
        charge = (pairs * (bounds.PAIR + bounds.SLOT)
                  + ladders * (bounds.CONTAINER + bounds.SLOT))
        self.budget.replace(mirror.charged, charge)
        mirror.charged = charge

    def _laddered(self, entity, time):
        """The entity's current views with their ladders attached."""
        views = self._views(entity, time)
        for key, view in zip(entity.legs, views):
            if not view.ladders and key in self.mirrors:
                view.ladders = self.mirrors[key].read()
        return views

    def _set_view(self, key, view, old=None):
        if self.probes is not None:
            # Every same-time intermediate compares with the last *committed*
            # best quote, so a changed-then-restored best has no apparent age reset.
            previous = self.age_commits.get(key)
            sources = self.builders[key].ladders
            if previous is not None:
                old_best, old_changes = previous
                view.best_changes = {
                    source: (old_changes[source] if old_best[source] == (
                        view.ladders[source][0] if view.ladders[source] else None)
                        else view.last_change) for source in sources}
            else:
                self.budget.charge(bounds.SLOT + bounds.age_commit_cost(len(sources)))
                self.age_commits[key] = ({source: view.ladders[source][0] if view.ladders[source] else None
                                          for source in sources}, dict(view.best_changes))
            self.age_staged_books.add(key)
        if self.fill is not None and view.ladders:
            prior = self.views.get(key)
            if prior is None or any(ladder is not prior.ladders.get(source)
                                    for source, ladder in view.ladders.items()):
                # Ladders are interned, so an unchanged epoch means identical ladders.
                self.epochs[key] = self.epochs.get(key, 0) + 1
        if old is None or view.fills is not old.fills:  # else BookView.moved: same charge
            cost = bounds.view_cost(view, len(self.builders[key].sizes))
            self.budget.replace(self.view_costs.get(key, 0), cost)
            self.view_costs[key] = cost
        self.views[key] = view

    def _ring_append(self, key, time, view):
        ring = self.rings[key]
        if ring.times and ring.times[-1] == time:
            self._ring_drop(ring, len(ring.times) - 1)
        self._ring_prune(key, time)
        require(len(ring.times) < self.experiment.ring_entries, "time_shift ring bound")
        cost = bounds.RING_ENTRY + bounds.VIEW + 4 * bounds.CONTAINER
        for fill in _view_fills(view):
            entry = ring.fills.get(id(fill))
            if entry is None:
                # Consecutive views share interned fills; each object is
                # charged once while any ring entry references it.
                share = bounds.SLOT + bounds.FILL + (len(fill.taken) + len(fill.consumed)) * (
                    bounds.PAIR + bounds.SLOT)
                self.budget.charge(share)
                ring.fills[id(fill)] = [1, share]
            else:
                entry[0] += 1
        self.budget.charge(cost)
        ring.times.append(time)
        ring.views.append(view)
        ring.costs.append(cost)
        for shift in sorted(self.shifts[key]):
            due = time + shift
            if due < self.clock.end:
                heapq.heappush(self.timers, (due, key, shift))

    def _ring_drop(self, ring, index):
        view = ring.views.pop(index)
        ring.times.pop(index)
        self.budget.release(ring.costs.pop(index))
        for fill in _view_fills(view):
            entry = ring.fills[id(fill)]
            entry[0] -= 1
            if not entry[0]:
                self.budget.release(entry[1])
                del ring.fills[id(fill)]

    def _ring_prune(self, key, time):
        # Times only advance, so entries older than the one the largest shift
        # needs at ``time`` are never needed again.
        ring, keep = self.rings[key], time - max(self.shifts[key])
        drop = bisect_right(ring.times, keep) - 1
        for _ in range(max(0, drop)):
            self._ring_drop(ring, 0)

    def _shifted(self, key, shift, time):
        """Committed view of ``key`` at ``time - shift``."""
        ring = self.rings[key]
        index = bisect_right(ring.times, time - shift) - 1
        if index < 0:
            return unavailable_view(self.clock.start)
        return ring.views[index]

    # -- scopes ---------------------------------------------------------------
    def _scope(self, index):
        self.next_boundary = (int(self.clock.scopes[index]["end_ns"])
                              if index + 1 < len(self.clock.scopes) else 2**64)
        entities = resolve(self.strategy, self.snapshot, index, self.plans)
        cost = sum(bounds.ENTITY + bounds.json_cost(e.descriptor) for e in entities.values())
        self.budget.replace(self.entities_cost, cost)
        self.entities_cost = cost
        self.entities = entities
        self.budget.release(sum(memo[1] for memo in self.memo.values()))
        self.memo = {}
        self.slots, self.live, self.tracked = {}, {}, set()
        slots = {}
        self.current = {}
        self.reads = {}
        self.plans_of = {}
        self.game_entities = set()
        self.reverse, self.shift_reverse = {}, {}
        if not self.legacy:
            self.index = {}
            by_group = {}
            for entity in entities.values():
                by_group.setdefault(group_of(entity), []).append(entity)
            for members in by_group.values():
                for position, entity in enumerate(sorted(members, key=lambda e: e.order)):
                    self.index[entity.id] = position
        for entity in entities.values():
            if entity.admission is not None:
                continue
            inputs = entity.basket.inputs
            if inputs is not None:
                require(len(entity.legs) <= len(inputs) <= len(entity.legs) + 1, "basket input arity")
                game_reads = any(source == "game" for leg in inputs for source, _ in leg)
                if game_reads:
                    require(self.game is not None and self.game_requirement is not None,
                            "basket game input needs game requirement")
                    require(all(size is None for leg in inputs for source, size in leg if source == "game"),
                            "basket game input size")
                    self.game_entities.add(entity.id)
                if len(inputs) > len(entity.legs):
                    require(inputs[-1] == (("game", None),), "basket global game input")
                self.plans_of[entity.id] = tuple(
                    tuple((_BEST if source == "best" else _CROSSED if source == "crossed"
                           else _TRANSFORM if source in _SOURCE_SIDES else _FILL, source, size)
                          for source, size in leg if source != "game")
                    for leg in inputs[:len(entity.legs)])
            for position, key in enumerate(entity.legs):
                if inputs is not None:
                    read = self.reads.get((entity.id, key), frozenset())
                    for source, _ in inputs[position]:
                        if source != "game":
                            read = read | _SOURCE_SIDES.get(source, frozenset((source,)))
                    self.reads[entity.id, key] = read
                if entity.shift is not None and entity.shift[0] == position:
                    self.shift_reverse.setdefault((key, entity.shift[1]), set()).add(entity.id)
                else:
                    self.reverse.setdefault(key, set()).add(entity.id)
                    for slot in self.plans_of[entity.id][position] if inputs is not None else ():
                        slots.setdefault(key, {}).setdefault(slot, set()).add(entity.id)
        self.slots = {key: tuple((kind, _SOURCE[name] if kind == _TRANSFORM else name, size, tuple(readers))
                                 for (kind, name, size), readers in table.items())
                      for key, table in slots.items()}
        require(all(key in self.builders for key in self.reverse), "unrequired basket book")
        if self.fill is not None:
            specs, cost = {}, 0
            for entity in entities.values():
                if entity.admission is not None:
                    continue
                spec = self.strategy.fill_spec(entity)
                check_spec(spec, entity)
                for key, source in zip(entity.legs, spec.sources):
                    require(source in self.builders[key].ladders, "fill ladder not retained")
                    if self.probes is not None:
                        venue = self.plans[key]["venue"]
                        require(venue in self.fill.probes.unknown_taker_delay_ms,
                                "probe unknown taker delay missing venue")
                if self.probes is not None:
                    exits = self.strategy.fill_exits(entity)
                    require(type(exits) is tuple and len(exits) == len(entity.legs), "fill exits arity")
                    for key, ladder in exits:
                        require(key in self.plans and key in self.builders, "probe exit book not planned")
                        require(ladder in self.builders[key].ladders, "probe exit ladder not retained")
                maxima = tuple(10 ** int(self.plans[key]["price_scale"]) for key in entity.legs)
                specs[entity.id] = (spec, maxima)
                cost += bounds.SLOT + bounds.json_cost([list(spec.sources), list(spec.units),
                                                        list(maxima)])
            self.budget.replace(self.fill_specs_cost, cost)
            self.fill_specs, self.fill_specs_cost = specs, cost

    def _release_game(self, time):
        facts = self.game.advance(time)
        if self.game_requirement is not None:
            for fact in facts:
                for anchor, offset in self.game_requirement.timers:
                    if anchor == fact.kind:
                        due = max(self.clock.start, fact.release_ns, fact.source_ns + offset)
                        require(due <= 2**64 - 1, "game timer overflow")
                        if due < self.clock.end:
                            heapq.heappush(self.game_timers, due)
        return bool(facts)

    def _advance(self, time):
        """Scope boundaries, game releases, then timers, before same-time books."""
        if (time < self.next_boundary and self.game is None
                and not (self.timers and self.timers[0][0] <= time)):
            if self.probes is not None:
                self.probes.before(time)
            self.clock.time = time
            return ()
        entered = set()
        while True:
            boundary = (int(self.clock.scopes[self.clock.scope]["end_ns"])
                        if self.clock.scope + 1 < len(self.clock.scopes) else None)
            if boundary is not None and boundary > time:
                boundary = None
            due = self.timers[0][0] if self.timers and self.timers[0][0] <= time else None
            release = self.game.next_time if self.game is not None else None
            if release is not None and release > time:
                release = None
            game_due = self.game_timers[0] if self.game_timers and self.game_timers[0] <= time else None
            if boundary is None and due is None and release is None and game_due is None:
                break
            at = min(x for x in (boundary, release, game_due, due) if x is not None)
            if self.probes is not None:
                self.probes.before(at)
            affected = set()
            if boundary == at:
                self._close_scope(at, "SCOPE_END", False)
                if self.probes is not None:
                    # Every pending old-scope event at its upper bound is a
                    # censor or an unconfirmed decision, independent of books.
                    # Release it before the next scope can consume its capacity.
                    self.probes.committed(at)
                for _ in self.clock.advance(at):
                    pass
                self.scope = self.clock.scope
                self._scope(self.scope)
                affected = set(self.entities)
            if release == at and self._release_game(at):
                affected.update(self.game_entities)
            while self.game_timers and self.game_timers[0] == at:
                heapq.heappop(self.game_timers)
                affected.update(self.game_entities)
                # A threshold must evaluate even if a strategy cached its prior
                # state-only observation. Timers are explicitly declared inputs.
                for entity_id in self.game_entities:
                    self._forget(entity_id)
            while self.timers and self.timers[0][0] == at:
                _, key, shift = heapq.heappop(self.timers)
                affected.update(self.shift_reverse.get((key, shift), ()))
            if affected:
                # Shifted legs and the game view are inputs no book change reports.
                self._stage(at, affected, affected)
            if at < time:
                # A quiet interval starts with the last observed prices, before
                # the already-decoded future cut refreshes projections.
                self._flush_stage()
                if self.probes is not None:
                    self.probes.committed(at)
                entered = set()
            else:
                entered = affected
        if self.probes is not None:
            self.probes.before(time)
        self.clock.time = time
        return entered

    def _forget(self, entity_id):
        memo = self.memo.pop(entity_id, None)
        if memo is not None:
            self.budget.release(memo[1])

    # -- evaluation and staging ---------------------------------------------------
    def _input_fingerprint(self, entity_id, time, views=None):
        parts = _fingerprint(self._views(self.entities[entity_id], time) if views is None else views,
                             self.plans_of[entity_id])
        if entity_id in self.game_entities:
            parts.append(self.game.view.revision)
        return parts

    def _evaluate(self, entity_id, time, dirty=()):
        entity = self.entities[entity_id]
        if entity.admission is not None:
            return (Observation(entity.admission, entity.admission_reasons,
                                fields=self.experiment.unevaluated_fields), None)
        memo = self.memo.get(entity_id)
        if memo is not None and entity_id not in dirty:
            observation = memo[0]
        else:
            observation = self._fresh(entity, self._views(entity, time), time, memo)
            if memo is not None and memo[0] is observation:
                pass  # a shared constant result: nothing new is retained
            elif observation.context_free and entity_id in self.plans_of:
                cost = self._observation_cost(observation)
                self.budget.replace(memo[1] if memo is not None else 0, cost)
                self.memo[entity_id] = (observation, cost)
            elif memo is not None:
                self._forget(entity_id)
        if self.legacy:
            skew = self._skew(entity, observation.skew_legs)[1] if observation.status == EVALUATED else None
        else:
            # Skew never splits time in layout 2; it is needed only inside episodes.
            skew = self._skew(entity, observation.skew_legs) if observation.predicates else None
        return observation, skew

    def _views(self, entity, time):
        shift = entity.shift
        if shift is None:
            views = self.views
            return tuple([views[key] for key in entity.legs])
        return tuple(self._shifted(key, shift[1], time) if position == shift[0]
                     else self.views[key] for position, key in enumerate(entity.legs))

    def _skew(self, entity, legs):
        """``(leg_skew_ns, bucket)`` from the legs' *live* last-change times.

        A time-shifted leg keeps its historical last-change time, so control
        skew always uses the live views of every leg.
        """
        views, keys = self.views, entity.legs
        if legs:
            keys = [keys[i] for i in legs]
        if len(keys) == 2:
            spread = views[keys[0]].last_change - views[keys[1]].last_change
            if spread < 0:
                spread = -spread
        else:
            changes = [views[key].last_change for key in keys]
            spread = max(changes) - min(changes)
        index = 0
        for edge in self.edges:
            if spread < edge:
                return spread, index
            index += 1
        return spread, index

    def _fresh(self, entity, views, time, memo=None):
        inputs = (time, self.risk_sequence, self.scope, self.experiment.experiment_sha256,
                  self.game.view if self.game is not None else None)
        if inputs != self._context[0]:
            self._context = inputs, Context(*inputs)  # one immutable context per cut
        observation = self.strategy.evaluate(entity, views, self._context[1])
        if memo is not None and memo[0] is observation:
            return observation  # this very object passed the checks below before
        require(type(observation) is Observation and observation.status in self.statuses,
                "observation status")
        require(len(observation.fields) == len(self.experiment.measurement_fields),
                "observation fields")
        require((observation.value_class is not None) == (observation.status == EVALUATED)
                and observation.value_class in self.kind_classes, "observation value class")
        require(observation.predicates == self.kind_classes[observation.value_class],
                "observation predicates contradict the declared class map")
        if observation.predicates:
            require(observation.payload is not None and observation.quotes is not None,
                    "episode observation payload")
            for leg in observation.quotes:
                require(len(leg) <= bounds.MAX_CONSUMED_LEVELS, "consumed levels per slice")
        return observation

    def _observation_cost(self, observation):
        if observation.payload is not None:
            return bounds.observation_cost(observation)
        key = (observation.reasons, observation.fields)
        cost = self._plain_costs.get(key)
        if cost is None:
            if len(self._plain_costs) >= 4096:
                self._plain_costs.clear()  # a cache only; costs are recomputed exactly
            cost = self._plain_costs[key] = bounds.observation_cost(observation)
        return cost

    def _stage(self, time, entities, dirty=()):
        staged, current, fill_state = self.staged, self.current, self.fill_state
        for entity in sorted(entities) if len(entities) > 1 else entities:
            value = self._evaluate(entity, time, dirty)
            latest = staged.get(entity)
            latest = latest[0] if latest is not None else current.get(entity)
            if (latest is not None and latest[0] is value[0] and latest[1] == value[1]
                    and not value[0].predicates and entity not in fill_state):
                continue  # committing the same non-positive result again writes nothing
            self._begin_stage(time)
            self._retain_staged(entity, value)

    def _begin_stage(self, time):
        if self.staged_time is None:
            self.staged_time = time
        require(self.staged_time == time, "staging time")

    def _retain_staged(self, entity, value, *, count_instantaneous=True):
        self._track(entity, value[0])
        previous = self.staged.get(entity)
        cost = self._observation_cost(value[0])
        if previous is not None:
            if count_instantaneous and previous[0][0].predicates and previous[0] != value:
                self.instantaneous[entity] = self.instantaneous.get(entity, 0) + 1
                if self.instantaneous[entity] == 1:
                    self.budget.charge(bounds.SLOT + bounds.STR + 64 + bounds.INT)
            self.budget.replace(previous[1], cost)
        else:
            self.budget.charge(cost)
        self.staged[entity] = (value, cost)

    def _flush_stage(self):
        if self.staged_time is None:
            return
        time = self.staged_time
        entities = self.entities
        for entity in sorted(self.staged, key=lambda e: entities[e].order):
            self._commit(entities[entity], time, *self.staged[entity])
        self.budget.release(sum(cost for _, cost in self.staged.values()))
        self.staged.clear()
        for key in sorted(self.staged_books):
            self._ring_append(key, time, self.views[key])
        self.staged_books.clear()
        self.staged_time = None
        if self.probes is not None:
            for key in self.age_staged_books:
                view = self.views[key]
                self.age_commits[key] = ({source: view.ladders[source][0] if view.ladders[source] else None
                                          for source in self.builders[key].ladders}, dict(view.best_changes))
            self.age_staged_books.clear()
            self.probes.committed(time)

    # -- intervals, episodes and slices ---------------------------------------
    def _commit(self, entity, time, value, observation_cost):
        observation, skew = value
        self.current[entity.id] = value
        if self.legacy:
            fields = (observation.status, observation.reasons, skew, observation.value_class,
                      observation.fields)
        else:
            fields = (observation.status, observation.reasons, observation.value_class,
                      observation.fields)
        prior = self.open_measurements.get(entity.id)
        if prior is None or prior[1] != fields:
            if prior is not None:
                self._emit_measurements([(entity.id, prior, time)])
            cost = bounds.MEASUREMENT + observation_cost - bounds.OBSERVATION
            self.budget.replace(prior[2] if prior is not None else 0, cost)
            self.open_measurements[entity.id] = (time, fields, cost)
        if not self.legacy and entity.cls == CONTROL and not self.experiment.controls_episodes:
            return
        fill_kind = self.fill.kind if self.fill is not None else None
        for kind in self.experiment.kinds:
            key = (entity.id, kind)
            if kind == fill_kind:
                self._commit_fill(entity, key, time, observation, skew)
            elif kind in observation.predicates:
                if key not in self.episodes:
                    self._open_episode(key, time, observation, skew)
                else:
                    self._update_episode(self.episodes[key], time, observation, skew)
            elif key in self.episodes:
                reason = observation.status if observation.status != EVALUATED else "PREDICATE_FALSE"
                self._close_episodes([(key, time, reason, False)])

    def _commit_fill(self, entity, key, time, observation, skew):
        """Fill mode: kill check, trigger closure, and at most one pricing per instant.

        Commit runs before the next cut refreshes any view, so ``self.views``
        is the final state at ``time`` (spec §13, timing).
        """
        trigger = key[1] in observation.predicates
        episode = self.episodes.get(key)
        if episode is not None:
            if not trigger:
                reason = observation.status if observation.status != EVALUATED else "PREDICATE_FALSE"
                self._close_episodes([(key, time, reason, False)])
            else:
                hit = crossed(episode.fill.kill, self.fill_specs[entity.id][0].sources,
                              self._laddered(entity, time))
                if hit is None:
                    self._update_episode(episode, time, observation, skew)
                    return
                episode.fill.json["kill_leg"] = hit[0]
                episode.fill.json["kill_best"] = [str(hit[1][0]), str(hit[1][1])]
                self._close_episodes([(key, time, KILL_PRICE, False)])
        if not trigger:
            self._fill_state(entity.id, time, None, None)
            return
        epochs = tuple(self.epochs.get(leg, 0) for leg in entity.legs)
        state = self.fill_state.get(entity.id)
        if state is not None and state[1] != FILL_LIVE and state[2] == epochs:
            return  # identical ladders give the identical no-fill result
        spec, maxima = self.fill_specs[entity.id]
        views = self._laddered(entity, time)
        strategy = self.strategy
        priced = price(self.fill, spec,
                       tuple(view.ladders[source] for view, source in zip(views, spec.sources)),
                       maxima, lambda steps, legs: strategy.fill_value(entity, steps, legs, time))
        if priced.state == FILL_LIVE:
            if self.probes is not None:
                priced.json["ages"] = quote_ages(spec.sources, views, time)
            self._open_episode(key, time, observation, skew, priced)
        self._fill_state(entity.id, time, priced.state, epochs)

    def _fill_state(self, entity_id, time, state, epochs):
        """Move one entity's trigger-positive state; ``None`` is trigger-off."""
        current = self.fill_state.get(entity_id)
        if current is None:
            if state is not None:
                cost = bounds.fill_state_cost(len(epochs))
                self.budget.charge(cost)
                self.fill_state[entity_id] = [time, state, epochs, cost]
            return
        if current[1] == state:
            current[2] = epochs
            return
        self._charge_fill(entity_id, current[1], time - current[0])
        if state is None:
            del self.fill_state[entity_id]
            self.budget.release(current[3])
            self._track(entity_id, self.current[entity_id][0])
        else:
            current[0], current[1], current[2] = time, state, epochs

    def _charge_fill(self, entity_id, state, duration):
        if duration <= 0:
            return
        table = self.fill_ns.get(entity_id)
        if table is None:
            table = self.fill_ns[entity_id] = {}
            self._charge_denominator(bounds.CONTAINER + bounds.SLOT)
        if state not in table:
            self._charge_denominator(bounds.SLOT + bounds.STR + bounds.INT)
        table[state] = table.get(state, 0) + duration

    def _maxima(self, payload, current=None):
        result = {}
        for name in self.experiment.maxima:
            value = payload[name]
            prior = None if current is None else current[name]
            if value is not None and (prior is None or int(value) > int(prior)):
                prior = value
            result[name] = prior
        return result

    def _check_retained_slice(self, quotes, payload):
        # Checked for the initial and every replacement slice, before retention.
        require(len(encoded({"consumed": quotes_json(quotes),
                             "open_values": assessment_json(payload, placeholders=True)}))
                + 1024 <= bounds.MAX_LINE, "slice retained line budget")

    def _open_episode(self, key, time, observation, skew, priced=None):
        self._check_retained_slice(observation.quotes, observation.payload)
        if priced is not None:
            # The end adds ``kill_best`` and one ``end_books`` entry per leg.
            require(len(encoded(priced.json)) + 1024 + len(priced.kill) * END_BOOK_LINE
                    <= bounds.MAX_LINE, "fill retained line budget")
        episode = _Episode()
        episode.fill = priced
        episode.entity, episode.kind, episode.start = key[0], key[1], time
        episode.open_values = episode.slice_values = observation.payload
        episode.open_quotes = episode.quotes = observation.quotes
        episode.maxima = self._maxima(observation.payload)
        episode.opening_skew = episode.slice_skew = skew
        episode.slice_start = time
        episode.qualified = {t: 0 for t in self.tiers}
        episode.viable = set()
        episode.opening_survival = None
        episode.cost = bounds.episode_cost(observation, len(self.tiers))
        if self.game is not None:
            episode.open_game = episode.max_game = episode_game(self.game.view)
            episode.cost += 2 * bounds.json_cost(episode.open_game)
        if not self.legacy:
            episode.open_class = episode.class_now = observation.value_class
            episode.open_reasons = observation.reasons
            episode.class_since = time
            episode.slice_classes, episode.class_ns = {}, {}
            episode.qualifying = {t: {} for t in self.tiers}
            episode.by_skew = {t: {} for t in self.tiers}
            episode.skew_points = [(time, skew)]
            episode.at_max = (observation.payload, observation.quotes)
            episode.cost *= 2  # opening, maximum and current slice payloads
            if priced is not None:
                episode.cost += bounds.live_fill_cost(priced)
        require(len(self.episodes) < len(self.entities) * len(self.experiment.kinds),
                "open episode bound")
        self.budget.charge(episode.cost)
        self.episodes[key] = episode
        if priced is not None and self.probes is not None:
            spec, maxima = self.fill_specs[key[0]]
            self.probes.add(episode_id(self.scope, key[0], key[1], time), self.entities[key[0]],
                            spec, maxima, time, int(self.clock.scopes[self.scope]["end_ns"]),
                            priced, priced.json["ages"])

    def _update_episode(self, episode, time, observation, skew):
        payload = observation.payload
        if not self.legacy and observation.value_class != episode.class_now:
            self._charge_class(episode, time)
            episode.class_now = observation.value_class
        if episode.fill is None and observation.quotes != episode.quotes:
            self._check_retained_slice(observation.quotes, payload)
            cost = bounds.episode_cost(observation, len(self.tiers)) * (1 if self.legacy else 2)
            if self.game is not None:
                cost += bounds.json_cost(episode.open_game) + bounds.json_cost(episode.max_game)
            self.budget.replace(episode.cost, cost)
            episode.cost = cost
            self._emit_slice(episode, time, "CONSUMED_CHANGED", False)
            episode.slice_start, episode.slice_values = time, payload
            episode.quotes, episode.slice_skew = observation.quotes, skew
            if not self.legacy:
                self.budget.release((len(episode.skew_points) - 1) * (bounds.PAIR + bounds.SLOT))
                episode.skew_points = [(time, skew)]
        elif not self.legacy and skew != episode.skew_points[-1][1]:
            require(len(episode.skew_points) < bounds.MAX_SKEW_POINTS, "skew changes per slice")
            episode.skew_points.append((time, skew))
            self.budget.charge(bounds.PAIR + bounds.SLOT)
        maxima = self._maxima(payload, episode.maxima)
        if not self.legacy:
            first = self.experiment.maxima[0]
            if maxima[first] is not None and maxima[first] != episode.maxima[first]:
                episode.at_max = (payload, observation.quotes)
                if self.game is not None:
                    episode.max_game = episode_game(self.game.view)
        episode.maxima = maxima

    def _emit_slice(self, episode, end, reason, censored):
        start = episode.slice_start
        if start >= end:
            return
        survival, viable, qualified = EpisodeMath.close(start, end, self.tiers)
        if episode.opening_survival is None:
            episode.opening_survival = survival
        episode.viable.update(viable)
        for tier, amount in qualified.items():
            episode.qualified[tier] += int(amount)
        entity = self.entities[episode.entity]
        if self.legacy:
            identity = episode_id(self.scope, episode.entity, episode.kind, episode.start)
            row = self._common(episode.entity, start, end) | {
                "episode_id": identity, "kind": episode.kind, "end_reason": reason,
                "censored": censored, "consumed": quotes_json(episode.quotes),
                "survival_ns": str(survival), "viable_tiers": viable,
                "open_values": assessment_json(episode.slice_values), "opening_skew_bucket": episode.slice_skew,
            }
            require(len(encoded(row)) + 1 <= bounds.MAX_LINE, "slice retained line budget")
            self.writers[self.layout_files.name("slices", entity.cls)].append(row)
            return
        self._close_slice_facts(episode, start, end, survival)
        group = group_of(entity)
        skew_ns, skew_bucket = episode.slice_skew
        row = {"episode_id": episode_id(self.scope, episode.entity, episode.kind, episode.start),
               "start_ns": str(start), "end_ns": str(end), "end_reason": reason,
               "censored": censored, "leg_skew_ns": str(skew_ns), "skew_bucket": skew_bucket}
        if group + "slices.ndjson" in self.writers:
            self.writers[group + "slices.ndjson"].append(row)
        if entity.cls == REAL and self.experiment.audit_intervals:
            row = row | {"quotes": quotes_json(episode.quotes), "values": assessment_json(episode.slice_values)}
            require(len(encoded(row)) + 1 <= bounds.MAX_LINE, "slice retained line budget")
            self.writers["audit/slices.ndjson"].append(row)

    @staticmethod
    def _charge_class(episode, until):
        """Charge [class_since, until) to the current class; an empty interval writes nothing.

        A class change and a slice close can share one instant, so charging a
        zero-length interval would create a 0 ns entry the reader rejects.
        """
        elapsed = until - episode.class_since
        if elapsed:
            classes = episode.slice_classes
            classes[episode.class_now] = classes.get(episode.class_now, 0) + elapsed
        episode.class_since = until

    def _close_slice_facts(self, episode, start, end, survival):
        """Fold one closed slice into its episode's class and skew facts."""
        self._charge_class(episode, end)
        classes = episode.slice_classes
        for value_class, amount in classes.items():
            episode.class_ns[value_class] = episode.class_ns.get(value_class, 0) + amount
        points = episode.skew_points
        for tier, tier_int in zip(self.tiers, self.tier_ints):
            if survival >= tier_int:
                target = episode.qualifying[tier]
                for value_class, amount in classes.items():
                    target[value_class] = target.get(value_class, 0) + amount
            # Entry instants [start, end - tier) take the skew in force at each.
            window = end - tier_int
            buckets = episode.by_skew[tier]
            for i, (at, skew) in enumerate(points):
                until = points[i + 1][0] if i + 1 < len(points) else end
                overlap = min(until, window) - at
                if overlap > 0:
                    buckets[skew[1]] = buckets.get(skew[1], 0) + overlap
        episode.slice_classes = {}

    def _close_episodes(self, closures):
        entities = self.entities
        closures = sorted(closures, key=lambda item: (
            entities[item[0][0]].order, item[0][1], self.episodes[item[0]].start))
        for key, end, reason, censored in closures:
            episode = self.episodes.pop(key)
            if episode.fill is not None and self.probes is not None:
                self.probes.close(episode_id(self.scope, episode.entity, episode.kind, episode.start), end)
            self.budget.release(episode.cost + (len(episode.skew_points) - 1) * (bounds.PAIR + bounds.SLOT)
                                if not self.legacy else episode.cost)
            self._emit_slice(episode, end, reason, censored)
            if episode.start >= end:
                continue
            entity = entities[episode.entity]
            require(self.episode_rows < bounds.MAX_ROWS, "combined episode row budget")
            self.episode_rows += 1
            if self.legacy:
                row = self._common(episode.entity, episode.start, end) | {
                    "episode_id": episode_id(self.scope, episode.entity, episode.kind, episode.start),
                    "kind": episode.kind, "basket": entity.descriptor, "end_reason": reason,
                    "censored": censored, "gap_lifetime_ns": str(end - episode.start),
                    "opening_slice_survival_ns": str(episode.opening_survival or 0),
                    "viable_tiers": [t for t in self.tiers if t in episode.viable],
                    "qualified_ns": {t: str(v) for t, v in episode.qualified.items()},
                    "open_values": assessment_json(episode.open_values),
                    "opening_skew_bucket": episode.opening_skew,
                } | {"max_" + name: value for name, value in episode.maxima.items()}
                self.writers[self.layout_files.name("episodes", entity.cls)].append(row)
                continue
            skew_ns, skew_bucket = episode.opening_skew
            row = {
                "scope": self.scope, "entity": self.index[episode.entity],
                "episode_id": episode_id(self.scope, episode.entity, episode.kind, episode.start),
                "kind": episode.kind, "start_ns": str(episode.start), "end_ns": str(end),
                "end_reason": reason, "censored": censored,
                "opening_slice_survival_ns": str(episode.opening_survival),
                "viable_tiers": [t for t in self.tiers if t in episode.viable],
                "qualified_ns": {t: str(v) for t, v in episode.qualified.items()},
                "qualified_by_skew_ns": {t: {str(b): str(v) for b, v in sorted(m.items())}
                                         for t, m in episode.by_skew.items()},
                "class_ns": {c: str(v) for c, v in sorted(episode.class_ns.items())},
                "qualifying_class_ns": {t: {c: str(v) for c, v in sorted(m.items())}
                                        for t, m in episode.qualifying.items()},
                "open": {"value_class": episode.open_class,
                         "reasons": [self._reason(r) for r in episode.open_reasons],
                         "leg_skew_ns": str(skew_ns), "skew_bucket": skew_bucket,
                         "values": assessment_json(episode.open_values), "quotes": quotes_json(episode.open_quotes)},
                "maxima": episode.maxima,
                "at_max": {"values": assessment_json(episode.at_max[0]), "quotes": quotes_json(episode.at_max[1])},
            }
            if episode.fill is not None:
                episode.fill.json["end_books"] = end_books(
                    self.fill_specs[episode.entity][0].sources, self._laddered(entity, end))
                row["fill"] = episode.fill.json
                if self.strategy.probe_decision_evidence:
                    row["flags"] = self.strategy.fill_flags(entity, episode.fill.json["ages"])
            if self.game is not None:
                row["open"]["game"] = episode.open_game
                row["at_max"]["game"] = episode.max_game
            self.writers[group_of(entity) + "episodes.ndjson"].append(row)

    # -- measurements and denominators ---------------------------------------
    def _reason(self, text):
        """Index of a structured reason (canonical JSON object text) in the table."""
        index = self.reasons.get(text)
        if index is None:
            value = json.loads(text)
            require(type(value) is dict and encoded(value).decode() == text,
                    "reasons must be canonical JSON objects")
            self.budget.charge(bounds.SLOT + bounds.STR + 4 * len(text), "detached state budget")
            index = self.reasons[text] = len(self.reason_list)
            self.reason_list.append(value)
        return index

    def _emit_measurements(self, closures):
        entities = self.entities
        closures = sorted(closures, key=lambda item: (item[2], entities[item[0]].order, item[1][0]))
        if self.legacy:
            names = self.experiment.measurement_fields
            for entity, (start, fields, _), end in closures:
                if start < end:
                    status, reasons, skew, value_class, extra = fields
                    row = self._common(entity, start, end) | {
                        "status": status, "reasons": list(reasons), "skew_bucket": skew,
                        "value_class": value_class} | dict(zip(names, extra))
                    self.writers[self.layout_files.name("measurements", entities[entity].cls)].append(row)
            return
        audit = self.experiment.audit_intervals
        names = self.experiment.measurement_fields
        for entity_id, (start, fields, _), end in closures:
            if start >= end:
                continue
            status, reasons, value_class, extra = fields
            totals = self.denominators.get(entity_id)
            if totals is None:
                totals = self.denominators[entity_id] = ({}, {}, {})
                self._charge_denominator(bounds.MEASUREMENT)
            duration = end - start
            for table, key in ((totals[0], status), (totals[1], value_class)):
                if key is None:
                    continue
                if key not in table:
                    self._charge_denominator(bounds.SLOT + bounds.STR + bounds.INT)
                table[key] = table.get(key, 0) + duration
            indexes = [self._reason(r) for r in reasons]
            if indexes:
                key = (status, tuple(indexes))
                if key not in totals[2]:
                    self._charge_denominator(bounds.SLOT + bounds.CONTAINER + bounds.INT * (2 + len(indexes)))
                totals[2][key] = totals[2].get(key, 0) + duration
            if audit and entities[entity_id].cls == REAL:
                row = {"scope": self.scope, "entity": self.index[entity_id], "start_ns": str(start),
                       "end_ns": str(end), "status": status, "reasons": indexes}
                if value_class is not None:
                    row["value_class"] = value_class
                row |= dict(zip(names, extra))
                self.writers["audit/measurements.ndjson"].append(row)

    def _charge_denominator(self, amount):
        self.budget.charge(amount)
        self.denominator_cost += amount

    def _write_denominators(self):
        rows = []
        for entity_id, (status, classes, reasons) in self.denominators.items():
            entity = self.entities[entity_id]
            row = {"scope": self.scope, "entity": self.index[entity_id],
                   "status_ns": {k: str(v) for k, v in sorted(status.items())}}
            if classes:
                row["class_ns"] = {k: str(v) for k, v in sorted(classes.items())}
            if reasons:
                row["reason_ns"] = [[s, list(i), str(v)] for (s, i), v in sorted(reasons.items())]
            fill = self.fill_ns.get(entity_id)
            if fill:
                row["fill_ns"] = {k: str(v) for k, v in sorted(fill.items())}
            rows.append((group_of(entity), self.index[entity_id], row))
        for group, _, row in sorted(rows, key=lambda item: (item[0], item[1])):
            self.writers[group + "denominators.ndjson"].append(row)
        self.denominators = {}
        self.fill_ns = {}
        self.budget.release(self.denominator_cost)
        self.denominator_cost = 0

    def _common(self, entity, start, end):
        return row_common(self.layout_files.version, self.experiment.experiment_sha256,
                          self.scope, entity, start, end)

    def _close_scope(self, time, reason, censored):
        self._emit_measurements([(e, p, time) for e, p in self.open_measurements.items()])
        self.budget.release(sum(p[2] for p in self.open_measurements.values()))
        self.open_measurements.clear()
        self._close_episodes([(key, time, reason, censored) for key in sorted(self.episodes)])
        for entity_id in sorted(self.fill_state):
            self._fill_state(entity_id, time, None, None)
        if not self.legacy:
            self._write_denominators()

    # -- completion ------------------------------------------------------------
    def _write_table(self, name, value):
        writer = LineWriter(self.root / name, max_bytes=bounds.MAX_METADATA, max_records=1,
                            max_line_bytes=bounds.MAX_METADATA)
        writer.append(value)
        return writer.finish()

    def _tables(self):
        """Entity tables (once per scope, per group) and the reason table."""
        tables = {}
        for group in self.groups:
            name = group + "entities.json"
            tables[name] = write_table(self.root, name, table_chunks(
                self.strategy, self.snapshot, self.plans, group),
                expected_size=self.entity_table_bytes[name])
        tables["reasons.json"] = self._write_table("reasons.json", {"reasons": self.reason_list})
        return tables

    def finish(self):
        try:
            require(self.terminal and not self.poisoned and not self.finished,
                    "missing terminal / failed economic strategy")
            files = {name: writer.finish() for name, writer in self.writers.items()}
            if not self.legacy:
                files |= self._tables()
                if self.storage is not None:
                    files = {name + ".zst": commit_frame(self.root / name, logical)
                             for name, logical in files.items()}
            if self.profile is not None:
                files |= self.profile.finish_files()
            manifest = self.strategy.manifest(files, self.instantaneous)
            if self.game is not None:
                manifest["game_state"] = game_binding(self.experiment.policy["game"])
            snapshot, strategy = self.snapshot, self.strategy
            # Release runtime state before the reader so the two peaks never overlap.
            self.views.clear(); self.rings.clear(); self.staged.clear()
            self.open_measurements.clear(); self.episodes.clear(); self.reverse.clear()
            self.memo.clear(); self.reasons.clear()
            self.game = None; self.game_timers.clear(); self.game_entities.clear()
            self.probes = None; self.age_commits.clear(); self.age_staged_books.clear()
            self.budget = None
            summary = strategy.validate(self.root, snapshot, manifest)
            require(len(encoded(summary)) <= bounds.MAX_METADATA, "summary budget")
            if not self.legacy:
                for name, control in summary.get("controls", {}).items():
                    write_json_durable(self.root / "controls" / name / "summary.json", control)
            write_json_durable(self.root / "summary.json", summary)
            manifest["summary_sha256"] = digest(summary)
            require(len(encoded(manifest)) <= bounds.MAX_METADATA, "manifest budget")
            write_json_durable(self.root / "manifest.json", manifest)
            write_json_durable(self.root / "content_receipt.json", {
                "version": 1, "semantic_sha256": digest(manifest), **self.binding,
                "terminal": self.sequence + 1})
            self.finished = True
        except Exception:
            self.poisoned = True
            raise
