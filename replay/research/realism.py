"""Execution evidence adapters and exact research aggregates; no strategy runtime.

Money is decoded with the lens's declared scale. Steps become complete sets only
through the pinned ``step_contracts``. Fractions remain fractions when no finite
decimal exists. Thresholds never use binary floating point or arrival values.
"""

from __future__ import annotations

import math
from fractions import Fraction

from replay.research.files import Files
from replay.research.jsonio import dumps, require

MAX_PROBE_ROWS = 1_000_000
MAX_PROBE_BYTES = 128 * 1024 * 1024
MAX_LINE = 1024 * 1024
MAX_PROBE_STATE = 6 * 1024 ** 3
PROBE_STATUSES = ("filled", "partial", "empty", "unusable", "censored", "not_confirmed", "decision_untradeable")


class ProbeBudget:
    """Conservative admission for the decoded probe rows an event retains.

    Reserve before retaining. A failed event is reported as a pack failure; it
    cannot silently turn a retained-state overflow into zero opportunities.
    ``attach_probes`` charges each lens against its own budget and the same cost
    against the event's, so the limit applies to a lens and to the sum of an
    event's lenses. Nothing is carried from one event to the next.
    """

    def __init__(self):
        self.used = 0

    @staticmethod
    def cost(row):
        return 8192 + 16 * len(dumps(row))

    def reserve(self, rows):
        return self.charge(sum(self.cost(row) for row in rows))

    def charge(self, cost):
        require(self.used + cost <= MAX_PROBE_STATE, "research retained probe state budget")
        self.used += cost
        return cost


def exact_ratio(value):
    """Canonical finite decimal, otherwise a reduced ``numerator/denominator``."""
    value = Fraction(value)
    denominator, twos, fives = value.denominator, 0, 0
    while denominator % 2 == 0:
        denominator, twos = denominator // 2, twos + 1
    while denominator % 5 == 0:
        denominator, fives = denominator // 5, fives + 1
    if denominator != 1:
        return str(value)
    scale = max(twos, fives)
    digits = str(abs(value.numerator) * 10 ** scale // value.denominator).rjust(scale + 1, "0")
    whole, fraction = digits[:len(digits) - scale], digits[len(digits) - scale:].rstrip("0")
    return ("-" if value < 0 else "") + whole + ("." + fraction if fraction else "")


def _integer(value, *, signed=False):
    require(type(value) is str, "research canonical integer")
    digits = value[1:] if signed and value.startswith("-") else value
    require(0 < len(digits) <= 80 and all("0" <= c <= "9" for c in digits), "research canonical integer")
    number = int(value)
    require(str(number) == value and (signed or number >= 0), "research canonical integer")
    return number


def probe_detail(row, step, scale, unit):
    """Preserve the SDK row and add exact presentation fields. Missing stays null."""
    require(set(row) == {"episode_id", "sizing", "confirm_ms", "arrival_ms", "sequencing", "status", "decision",
                         "legs", "matched_steps", "value", "leg_loss_gross"}, "research probe fields")
    require(all(type(row[k]) is int and row[k] >= 0 for k in ("confirm_ms", "arrival_ms")),
            "research probe milliseconds")
    require(row["sequencing"] in ("simultaneous", "slow_first"), "research probe sequencing")
    decision = row["decision"]
    if decision is not None:
        require(set(decision) in ({"time_ns", "steps", "limits", "ages"},
                                 {"time_ns", "steps", "limits", "ages", "value", "legs"}),
                "research probe decision fields")
        for leg in decision.get("legs", []):
            require(set(leg) == {"atoms", "cost", "taken", "consumed"}, "research probe decision leg fields")
        for age in decision["ages"]:
            require(set(age) == {"book_ns", "best_ns"}, "research probe age fields")
    for leg in row["legs"]:
        require(set(leg) == {"sent_ns", "arrival_ns", "venue_delay_ms", "delay_source", "usable", "filled_atoms",
                             "cost", "consumed", "excess_atoms", "exit_consumed", "exit_proceeds"},
                "research probe arrival leg fields")
    steps = None if decision is None else _integer(decision["steps"])
    require(step > 0, "probe step_contracts must be positive")
    require(row["status"] in PROBE_STATUSES, "unknown probe status")
    matched = None if row["matched_steps"] is None else _integer(row["matched_steps"])
    require(matched is None or matched >= 0, "negative matched probe steps")
    require(steps is None or steps >= 0, "negative decision probe steps")
    require(matched is None or steps is not None and matched <= steps, "matched probe exceeds decision")
    value = None if row["value"] is None else Fraction(_integer(row["value"], signed=True), 10 ** scale)
    loss = None if row["leg_loss_gross"] is None else Fraction(_integer(row["leg_loss_gross"], signed=True), 10 ** scale)
    # Older SDK probes lack decision.value. Do not substitute opening or arrival value.
    decision_value = None if decision is None else decision.get("value")
    edge = (None if decision_value is None or not steps
            else Fraction(_integer(decision_value, signed=True), 10 ** scale) / (steps * step))
    return {**row, "matched_sets": None if matched is None else exact_ratio(matched * step),
            "decision_sets": None if steps is None else exact_ratio(steps * step),
            "value_exact": None if value is None else exact_ratio(value), "value_unit": unit,
            "leg_loss_gross_exact": None if loss is None else exact_ratio(loss),
            "decision_edge_per_set": None if edge is None else exact_ratio(edge),
            "decision_edge_state": "ok" if edge is not None else "unavailable"}


def attach_probes(output, items, step, scale, unit, event_budget=None):
    """Bounded, identity-checked sidecar join; rows never silently lose their episode."""
    files = Files(output)
    manifest = files.manifest
    policy = (manifest.get("policy") or {}).get("fills") or {}
    entry = files.entry("probes.ndjson")
    enabled = policy.get("probes") is not None
    if not enabled:
        require(entry is None, "undeclared probe evidence")
    by_id = {item["id"]: item for item in items}
    require(len(by_id) == len(items), "duplicate overlay episode id")
    for item in items:
        item["detail"]["probes"] = {"state": "ok" if enabled else "unavailable",
                                      "reason": None if enabled else "legacy input: probes not recorded", "items": []}
    if not enabled:
        return {"state": "unavailable", "reason": "legacy input: probes not recorded"}
    probe_policy = policy["probes"]
    require(all(type(probe_policy.get(k)) is list and 0 < len(probe_policy[k]) <= 8
                for k in ("sizings", "confirm_ms", "arrival_ms", "sequencing")), "research probe policy shape")
    require(math.prod(len(probe_policy[k]) for k in ("sizings", "confirm_ms", "arrival_ms", "sequencing")) <= 64,
            "research probe policy product bound")
    require(entry is not None, "probe policy has no probes.ndjson identity")
    require(step is not None, "probes without fill step_contracts")
    count, seen, budget = 0, set(), ProbeBudget()
    for row in files.lines("probes.ndjson", max_line=MAX_LINE, max_bytes=MAX_PROBE_BYTES):
        count += 1
        require(count <= MAX_PROBE_ROWS, "research probes exceed row budget")
        require(row["episode_id"] in by_id, "probe has no episode")
        key = tuple(row[k] for k in ("episode_id", "sizing", "confirm_ms", "arrival_ms", "sequencing"))
        require(key not in seen, "duplicate research probe")
        seen.add(key)
        derived = probe_detail(row, step, scale, unit)
        cost = budget.reserve((derived,))
        if event_budget is not None:
            event_budget.charge(cost)
        by_id[row["episode_id"]]["detail"]["probes"]["items"].append(derived)
    expected = {(s, c, a, mode) for s in probe_policy["sizings"] for c in probe_policy["confirm_ms"]
                for a in probe_policy["arrival_ms"] for mode in probe_policy["sequencing"]}
    for item in items:
        rows = item["detail"]["probes"]["items"]
        if item["detail"].get("has_fill"):
            require({(r["sizing"], r["confirm_ms"], r["arrival_ms"], r["sequencing"]) for r in rows} == expected,
                    "incomplete research probe grid")
        else:
            require(not rows, "probe on episode without fill")
    return {"state": "ok", "reason": None}
