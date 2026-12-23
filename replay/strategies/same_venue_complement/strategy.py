"""Same-venue complement on the economic strategy SDK.

The strategy supplies only its book requirements, its structural baskets and a
pure ``evaluate``; the SDK owns time, staging, episodes, slices, controls,
bounded output and the reader. Policy version 1 reproduces the committed V1
experiment byte for byte; version 2 is the SDK-default experiment.
"""

from __future__ import annotations

from .contract import SELF_CROSSED, Inputs, reason
from .output import ComplementReader, validate_content
from replay.strategies._shared.metadata import complement_metadata
from replay.economic_sdk import (
    DEPTH_LIMITED, EVALUATED, ONE_SIDED, UNUSABLE, BookRequirement, Observation, Requirements,
    factory,
)
from replay.preparation import encoded
from replay.economic_sdk.storage import stored_manifest
from replay.streams.protocol import require

_GROSS, _GROSS_NET = frozenset({"gross"}), frozenset({"gross", "net"})


class SameVenueComplement(ComplementReader):
    name = "same_venue_complement"

    def __init__(self, config):
        self.inputs = Inputs(config)
        ComplementReader.__init__(self, self.inputs.policy, self.inputs.experiment_sha256)
        self.snapshot = self.inputs.snapshot
        self.plans = {(p["instrument"], p["orientation"]): p for p in self.snapshot["plans"]}
        self.bridge = self.inputs.bridge
        self.sizes = tuple(int(size) for size in self.policy["sizes_contracts"])
        self.threshold = int(self.policy["minimum_net_gap_per_contract_e18"])
        self.v2 = self.policy["version"] == 2
        self.snapshot_sha256 = self.inputs.prepared.sha256
        self.unevaluated = self.experiment.unevaluated_fields
        # Policy 2 results without a payload are constants; sharing them lets the
        # runtime skip committing the same result again.
        self.constant = {(status, value): Observation(status, (), value, () if value else self.unevaluated,
                                                      context_free=True)
                         for status, value in ((ONE_SIDED, None), (DEPTH_LIMITED, None), ("LOCKED", None),
                                               ("CROSSED", None), ("NOT_CROSSED", None),
                                               (EVALUATED, "GROSS_NONPOSITIVE"))} if self.v2 else None

    # -- binding -----------------------------------------------------------------
    def bind(self, initial):
        self.inputs.prepared.bind(initial)
        # Binding is the final consumer of PreparedInput's decoded snapshot.
        self.inputs.prepared.snapshot = None

    @property
    def bound(self):
        return self.inputs.prepared.bound

    # -- declarations ------------------------------------------------------------
    def requirements(self, snapshot, policy):
        books = {}
        for key, plan in self.plans.items():
            if plan["venue"] == "kalshi":
                books[key] = BookRequirement(("bid",), self.sizes, True, ("kalshi_complement_ask",))
            else:
                books[key] = BookRequirement(("bid", "ask"), self.sizes)
        return Requirements(books, self.experiment.profile)

    # -- evaluation --------------------------------------------------------------
    def _unusable(self, views):
        if not self.v2:
            # V1 formatted the encoded bytes object itself; frozen for byte identity.
            return tuple(f"leg:{i}:{view.validity}:"
                         f"{encoded(view.reason) if view.reason is not None else 'null'}"
                         for i, view in enumerate(views))
        reasons = []
        for i, view in enumerate(views):
            if view.validity == "usable":
                continue
            value = {"leg": i, "validity": view.validity}
            if view.reason is not None:
                value["kind"] = view.reason["kind"]
            reasons.append(reason(value))
        return tuple(reasons)

    def _constant(self, status, fills=None):
        """A payload-free result; V1 recorded the fillable quantity of a limited one."""
        if self.v2:
            return self.constant[status, None]
        reasons = () if fills is None else (str(min(f.filled_atoms for f in fills)),)
        return Observation(status, reasons, fields=self.unevaluated, context_free=True)

    def evaluate(self, entity, views, context):
        metadata = complement_metadata(self, entity)
        size, venue, direction = metadata.size, metadata.venue, metadata.direction
        plain_fields = self.unevaluated
        if any([view.validity != "usable" for view in views]):
            return Observation(UNUSABLE, self._unusable(views), fields=plain_fields, context_free=True)
        if venue == "limitless":
            view = views[0]
            bid, ask = view.fills["bid"][size], view.fills["ask"][size]
            if not view.bid_present or not view.ask_present:
                return self._constant(ONE_SIDED)
            if bid.depth_limited or ask.depth_limited:
                return self._constant(DEPTH_LIMITED, (bid, ask))
            return self._constant("LOCKED" if bid.cost == ask.cost else
                                  "CROSSED" if bid.cost > ask.cost else "NOT_CROSSED")
        if self.v2 and any([view.crossed for view in views]):
            return Observation(SELF_CROSSED, tuple(reason({"leg": i, "kind": "self_crossed"})
                                                   for i, view in enumerate(views) if view.crossed),
                               fields=plain_fields, context_free=True)
        projected = venue == "kalshi"
        if projected:
            side = "bid"
            fills = [view.transformed["kalshi_complement_ask"][size] for view in views]
        else:
            side = "ask" if direction == "long" else "bid"
            fills = [view.fills[side][size] for view in views]
        cost, limited = 0, False
        for view, fill in zip(views, fills):
            if not view.present(side):
                return self._constant(ONE_SIDED)
            limited = limited or fill.depth_limited
            cost += fill.cost
        if limited:
            return self._constant(DEPTH_LIMITED, fills)
        gross_scale, unit = metadata.gross_scale, metadata.unit
        # Projected BUY costs are P-p, so U-cost is exactly bid_1+bid_2-U.
        gross = unit - cost if direction in ("long", "both_bids") else cost - unit
        if gross <= 0:
            return (self.constant[EVALUATED, "GROSS_NONPOSITIVE"] if self.v2 else
                    Observation(EVALUATED, (), "GROSS_NONPOSITIVE", ("SKIPPED", None), context_free=True))
        fee_direction = "SELL" if direction == "short" else "BUY"
        legs = tuple(dict(leg._asdict(), fill=fill) for leg, fill in zip(metadata.fee_legs, fills))
        assessment = self.bridge.assess(experiment=self.experiment.experiment_sha256,
                                        scope=context.scope, basket=metadata.basket, direction=fee_direction,
                                        size=size, time=context.time, sequence=context.sequence,
                                        legs=legs)
        net = assessment["gap_net"]
        net_positive = net is not None and net > 0 and net >= size * self.threshold
        if assessment["fee_status"] == "UNKNOWN":
            value = "FEE_UNKNOWN"
        else:
            value = "NET_POSITIVE" if net_positive else "NET_NONPOSITIVE"
        payload = {"gap_gross": str(gross), "gap_net": None if net is None else str(net),
                   "gross_scale": gross_scale, "net_scale": 18,
                   "fee_status": assessment["fee_status"], "assessments": assessment["assessments"],
                   "assumptions": assessment["assumptions"], "evidence": assessment["evidence"]}
        if self.v2:
            reasons = tuple(reason({"kind": "fee", "detail": r}) for r in assessment["reasons"])
            fields = ()
        else:
            reasons, fields = tuple(assessment["reasons"]), (assessment["fee_status"], None)
        return Observation(EVALUATED, reasons, value, fields,
                           _GROSS_NET if net_positive else _GROSS, payload,
                           tuple(fill.consumed for fill in fills))

    # -- completion --------------------------------------------------------------
    def manifest(self, files, instantaneous):
        return stored_manifest({"version": self.policy["version"], "strategy": self.experiment.strategy,
                "snapshot_sha256": self.inputs.prepared.sha256, "policy": self.policy,
                "policy_sha256": self.inputs.policy_sha256,
                "experiment_sha256": self.experiment.experiment_sha256,
                "fee_config": self.bridge.semantic_config,
                "fee_engine_identity": self.bridge.engine_identity, "files": files,
                "instantaneous_positive": instantaneous,
                "payout_assumption": "unit_complement_assumption_not_resolution_proof"}, self.inputs.storage, 3)

    def validate(self, directory, snapshot, manifest):
        require(self.bound, "missing initial")
        return validate_content(directory, snapshot, manifest)


build = factory(SameVenueComplement)
