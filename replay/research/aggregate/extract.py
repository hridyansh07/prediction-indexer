"""Per-event fact extraction (docs/specs/RESEARCH_AGGREGATES_V1.md §3, §7).

One event in, rows of every table in ``facts.SCHEMAS`` out. Every discovered event
gets an ``events`` row and one ``event_lenses`` row per configured lens, whatever
its state; an extraction fault is recorded as ``extract_failed``, never raised.
Exact values are ``Fraction`` rendered by ``realism.exact_ratio``.
"""

from __future__ import annotations

import hashlib
from datetime import datetime, timezone
from fractions import Fraction
from pathlib import Path

from replay.economic_sdk import bounds
from replay.research import metadata, overlays, realism, series
from replay.research.aggregate import select
from replay.research.aggregate.facts import FACTS_VERSION, TABLES
from replay.research.build import availability_document
from replay.research.files import Files
from replay.research.inputs import MAX_MESSAGE
from replay.research.jsonio import ResearchError, dumps, require

EXTRACT_VERSION = 3   # 3: an empty reference probe charges its one-sided leg loss
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
# ref_status -> what the reference probe says about execution (spec §3.5)
# `empty` only means no complete set matched; one leg may still have filled and unwound.
NOTHING_TRADED = ("not_confirmed", "decision_untradeable")
EXECUTED = ("filled", "partial", "empty")
FLIPPED = {"IMPLICATION": "REVERSE_IMPLICATION", "REVERSE_IMPLICATION": "IMPLICATION"}


# ------------------------------------------------------------------ exact helpers

def exact(value):
    return None if value is None else realism.exact_ratio(value)


def fill_ratio(matched_sets, decision_sets):
    """matched ÷ decision sets; ``None`` when either is null or the decision is zero."""
    if matched_sets is None or decision_sets is None:
        return None
    decision = Fraction(decision_sets)
    return None if decision == 0 else exact(Fraction(matched_sets) / decision)


def net_after_loss(value, leg_loss_gross):
    """value − gross leg loss; null value is null, a null loss is no loss."""
    if value is None:
        return None
    return exact(Fraction(value) - (0 if leg_loss_gross is None else Fraction(leg_loss_gross)))


def executed(status, net_after):
    """The reference probe's executed value as the spec's table gives it."""
    if status in EXECUTED:
        return net_after
    return "0" if status in NOTHING_TRADED else None


# ------------------------------------------------------------------ decided timing

def book_decided(profile, books, config):
    """Stream final extreme runs, retaining only (considered, run start) per book."""
    high, low = Fraction(config["high"]), Fraction(config["low"])
    scales = [10 ** int(b["price_scale"]) for b in books]
    state = {i: (False, None) for i in range(len(books))}
    for row in Files(profile).lines("transitions.ndjson"):
        if row["type"] != "top" or row["validity"] != "usable":
            continue
        sides = [int(row[k][0]) for k in ("bid", "ask") if row[k] is not None]
        if not sides:
            continue
        book = row["book"]
        mid = Fraction(sum(sides), len(sides) * scales[book])
        run = state[book][1]
        state[book] = (True, (int(row["t_ns"]) if run is None else run)
                       if mid >= high or mid <= low else None)
    return state


def market_decided(markets, books, state, *, available=True):
    for market in markets:
        members = [state.get(i, (False, None)) for i, book in enumerate(books)
                   if book["market_id"] == market["market_id"]]
        times = [run for _, run in members if run is not None]
        market["decided_ns"] = min(times) if times else None
        market["decided_state"] = ("profile_unavailable" if not available else "decided" if times else
                                   "undecided" if any(seen for seen, _ in members) else "no_quotes")


def series_decided(markets, *, available=True):
    if not available:
        return None, "profile_unavailable"
    series_markets = [m for m in markets if m["market_type"] == "series_moneyline"]
    times = [m["decided_ns"] for m in series_markets if m["decided_ns"] is not None]
    return (min(times), "decided") if times else (None, "undecided" if series_markets else "no_series_market")


def episode_phase(start, scheduled, series_ns, leg_ns, config, *, available=True):
    if not available:
        return "undetermined"
    if series_ns is not None and start >= series_ns:
        return "post_match"
    if leg_ns is not None and start >= leg_ns:
        return "after_leg_decided"
    if leg_ns is not None and leg_ns - start <= config["deciding_window_ms"] * 10**6:
        return "leg_deciding"
    return "pre_match" if scheduled is not None and start < scheduled else "in_play"


# ------------------------------------------------------------------ intervals

def union(intervals):
    """Merged, sorted, non-empty half-open ``(start, end)`` intervals."""
    merged = []
    for start, end in sorted(i for i in intervals if i[0] < i[1]):
        if merged and start <= merged[-1][1]:
            if end > merged[-1][1]:
                merged[-1] = (merged[-1][0], end)
        else:
            merged.append((start, end))
    return merged


def intersect(left, right):
    """Intersection of two merged interval lists."""
    result, i, j = [], 0, 0
    while i < len(left) and j < len(right):
        start, end = max(left[i][0], right[j][0]), min(left[i][1], right[j][1])
        if start < end:
            result.append((start, end))
        if left[i][1] < right[j][1]:
            i += 1
        else:
            j += 1
    return result


def measure(intervals):
    return sum(end - start for start, end in intervals)


# ------------------------------------------------------------------ identity

def _file_sha(path):
    path = Path(path)
    return hashlib.sha256(path.read_bytes()).hexdigest() if path.is_file() else None


def fragment_inputs(event, research, agg, agg_sha):
    """Content identities a fragment depends on (spec §2). The corpus key and receipt are left out."""
    lenses = {}
    for name in ("profile", *agg["lenses"]):
        state = event.lenses.get(name, {"state": "not_run"})
        entry = {"state": state["state"]}
        for field in ("error", "reason"):
            if state.get(field) is not None:
                entry[field] = state[field]
        if state["state"] == "ok":
            output = Path(state["output"])
            entry["manifest_sha256"] = _file_sha(output / "manifest.json")
            entry["content_receipt_sha256"] = _file_sha(output / "content_receipt.json")
            if name == "profile":
                entry["summary_sha256"] = _file_sha(output / "summary.json")
        lenses[name] = entry
    settings = {name: {k: research["lenses"][name].get(k) for k in ("group", "adapter", "value_scale", "value_unit")}
                for name in ("profile", *agg["lenses"])}
    context = None if event.result is None else event.result["context"]["snapshot_sha256"]
    return {"extractor_version": EXTRACT_VERSION, "facts_version": FACTS_VERSION, "aggregates_config_sha256": agg_sha,
            "bundle_id": event.bundle_id, "event": {"state": event.state, "message": event.message,
                                                     "context_state": event.context_state,
                                                     "context_sha256": context},
            "lens_settings": settings, "lenses": lenses}


def fragment_sha(inputs):
    return hashlib.sha256(dumps(inputs)).hexdigest()


# ------------------------------------------------------------------ context readers

def _evidence_value(context, key):
    for evidence in (context or {}).get("evidence") or []:
        detail = evidence.get("detail")
        if type(detail) is not dict:
            continue
        for source in (detail, detail.get("context")):
            if type(source) is dict and source.get(key) is not None:
                return source[key]
    return None


def _iso_ns(text):
    try:
        moment = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except (AttributeError, ValueError):
        return None
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    delta = moment - EPOCH
    return (delta.days * 86_400 + delta.seconds) * 10 ** 9 + delta.microseconds * 1000


def _period(scheduled_ns, capture_start_ns):
    basis, instant = (("scheduled_start", scheduled_ns) if scheduled_ns is not None else
                      ("capture_start", capture_start_ns) if capture_start_ns is not None else (None, None))
    if instant is None:
        return None, None, None
    moment = datetime.fromtimestamp(instant // 10 ** 9, tz=timezone.utc)
    year, week, _ = moment.isocalendar()
    return basis, moment.date().isoformat(), f"{year}-W{week:02d}"


def _markets(context):
    document = ((context or {}).get("outcomes") or {}).get("document") or {}
    return {m["market_id"]: m for m in document.get("markets") or [] if type(m) is dict and "market_id" in m}


def relation_rows(bundle_id, context):
    """Deduplicated claim-pair relations (§3.4) and the ``(left, right) -> relationship | None`` lookup."""
    seen = set()
    for evidence in (context or {}).get("evidence") or []:
        inner = (evidence.get("detail") or {}).get("context") if type(evidence.get("detail")) is dict else None
        for item in (inner or {}).get("relationships") or []:
            left, right, relationship = item["left"], item["right"], item["relationship"]
            if left > right:   # direction-bearing relationships flip with the pair
                left, right, relationship = right, left, FLIPPED.get(relationship, relationship)
            seen.add((left, right, relationship, item.get("coverage"), item.get("scope")))
    kinds = {}
    for left, right, relationship, *_ in seen:
        kinds.setdefault((left, right), set()).add(relationship)
    rows, lookup = [], {}
    for left, right, relationship, coverage, scope in sorted(seen, key=lambda r: tuple("" if v is None else v for v in r)):
        conflict = len(kinds[(left, right)]) > 1
        lookup[(left, right)] = None if conflict else relationship
        left_market, right_market = left.split("#")[0], right.split("#")[0]
        rows.append({"bundle_id": bundle_id, "left": left, "right": right, "left_market_id": left_market,
                     "right_market_id": right_market, "relationship": relationship, "coverage": coverage,
                     "scope": scope, "same_venue": left_market.split(":")[0] == right_market.split(":")[0],
                     "state": "conflict" if conflict else "ok"})
    return rows, lookup


# ------------------------------------------------------------------ event rows

def _header(event):
    try:
        header = metadata.event_header(event.bundle_id, event.context)
    except Exception:   # a malformed context must not hide the event
        header = {"event_id": None, "game": None, "title": event.bundle_id, "participants": []}
    return header if event.context is not None else {**header, "event_id": None, "game": None, "participants": None}


def _event_row(event, header, *, state, message, scheduled=None, capture=(None, None), books=None):
    basis, date, week = _period(scheduled, capture[0])
    return {"bundle_id": event.bundle_id, "event_id": header["event_id"], "corpus_key": None, "key_prefix": None,
            "state": state, "message": None if message is None else str(message)[:MAX_MESSAGE],
            "context_state": event.context_state, "game": header["game"],
            "sport": _evidence_value(event.context, "sport"), "topology": _evidence_value(event.context, "topology"),
            "title": header["title"], "participants": header["participants"], "scheduled_start_ns": scheduled,
            "capture_start_ns": capture[0], "capture_end_ns": capture[1], "period_basis": basis, "event_date": date,
            "event_week": week, "venues": None if books is None else sorted({b["venue"] for b in books}),
            "book_count": None if books is None else len(books),
            "series_decided_ns": None, "series_decided_state": "profile_unavailable"}


def _lens_rows(event, agg, *, note=None, failed=False, counts=None):
    """One ``event_lenses`` row per configured lens.

    ``note`` explains lenses whose episodes were not read; ``failed`` marks an event whose
    extraction raised, so its ok lenses did not yield rows.
    """
    rows = []
    for name in agg["lenses"]:
        state = event.lenses.get(name, {"state": "not_run"})
        value, reason = state["state"], state.get("error") or state.get("reason")
        if value == "ok" and note is not None:
            reason = note
            value = "failed" if failed else value
        found = (counts or {}).get(name)
        gross = net = probes_state = None
        if found is not None:
            gross, net, probes_state = found["gross"], found["net"], found["probes_state"]
            if found["missing"] is not None:
                value, reason = "reference_unavailable", found["missing"]
        rows.append({"bundle_id": event.bundle_id, "lens": name, "state": value, "reason": reason,
                     "gross_episodes": gross, "net_episodes": net, "probes_state": probes_state})
    return rows


def _empty(event):
    return {name: [] for name in TABLES}


def unextracted(event, agg, state, message, *, header=None, scheduled=None, reason, failed=False):
    rows = _empty(event)
    rows["events"] = [_event_row(event, header or _header(event), state=state, message=message,
                                 scheduled=scheduled)]
    rows["event_lenses"] = _lens_rows(event, agg, note=reason, failed=failed)
    return rows


# ------------------------------------------------------------------ the extractor

def extract_event(event, research, agg):
    """Rows by table for one discovered event. Never raises for an extraction fault."""
    try:
        event.load()
        if event.state != "ok":
            return unextracted(event, agg, event.state, event.message, reason=f"event {event.state}")
        if event.lenses["profile"]["state"] != "ok":
            profile = event.lenses["profile"]
            context = event.context
            scheduled = _iso_ns(_evidence_value(context, "activation_at"))
            return unextracted(event, agg, "no_profile",
                               profile.get("error") or profile.get("reason") or profile["state"],
                               scheduled=scheduled, reason="event has no profile; episodes not extracted")
        return _extract_ok(event, research, agg)
    except Exception as error:   # recorded per event and reported; never silent
        message = f"{type(error).__name__}: {error}"
        try:
            return unextracted(event, agg, "extract_failed", message, reason=f"extraction failed: {message}"[:MAX_MESSAGE],
                               failed=True)
        except Exception:
            event.context = None
            return unextracted(event, agg, "extract_failed", message, reason="extraction failed", failed=True)
    finally:
        event.release()


def _extract_ok(event, research, agg):
    bundle = event.bundle_id
    context = event.context
    profile = event.output("profile")
    transition_books, transition_scopes = series.profile_tables(profile)
    books = metadata.book_rows(transition_books, context)
    scopes = metadata.scope_rows(transition_scopes)
    capture = (int(scopes[0]["start_ns"]), int(scopes[-1]["end_ns"]))
    header = _header(event)
    scheduled = scopes[0]["scheduled_start_ns"]
    scheduled = int(scheduled) if scheduled is not None else _iso_ns(_evidence_value(context, "activation_at"))
    summary = Files(profile).document("summary.json", bounds.MAX_METADATA)
    availability = availability_document(profile, books)

    rows = _empty(event)
    rows["events"] = [_event_row(event, header, state="ok", message=event.message, scheduled=scheduled,
                                 capture=capture, books=books)]
    rows["books"] = _book_rows(bundle, books, summary.get("books") or [])
    markets, usable = _market_rows(bundle, books, rows["books"], availability)
    rows["markets"] = markets
    market_decided(markets, transition_books, book_decided(profile, transition_books, agg["decided"]))
    decided_ns, decided_state = series_decided(markets)
    rows["events"][0].update(series_decided_ns=decided_ns, series_decided_state=decided_state)
    rows["relations"], relation_lookup = relation_rows(bundle, context)

    market_types = {} if context is None else {m: v.get("market_type") for m, v in _markets(context).items()}
    for book in books:
        if context is not None and book["market_id"] is not None and market_types.get(book["market_id"]) is None:
            market_types[book["market_id"]] = book["market_type"]
    claim_keys = {m: {c["claim_id"]: c["claim_key"] for c in v.get("claims") or []}
                  for m, v in _markets(context).items()}
    ctx = {"known": context is not None, "types": market_types, "claims": claim_keys, "relations": relation_lookup,
           "scheduled": scheduled, "date": rows["events"][0]["event_date"], "week": rows["events"][0]["event_week"]}

    budget = realism.ProbeBudget()
    counts = {}
    for name in agg["lenses"]:
        state = event.lenses.get(name, {"state": "not_run"})
        if state["state"] != "ok":
            continue
        counts[name] = _extract_lens(event, name, research["lenses"][name], agg, transition_books, ctx, budget, rows)
    rows["event_lenses"] = _lens_rows(event, agg, counts=counts)
    market_times = {m["market_id"]: m["decided_ns"] for m in markets}
    leg_times = {}
    for leg in rows["episode_legs"]:
        time = market_times.get(leg["market_id"])
        if time is not None:
            key = (leg["lens"], leg["episode_id"])
            leg_times[key] = min(leg_times.get(key, time), time)
    for episode in rows["episodes"]:
        leg_ns = leg_times.get((episode["lens"], episode["episode_id"]))
        episode.update(leg_decided_ns=leg_ns,
                       phase=episode_phase(episode["start_ns"], scheduled, decided_ns, leg_ns, agg["decided"]),
                       seconds_to_series_decided_exact=None if decided_ns is None else
                       exact(Fraction(decided_ns - episode["start_ns"], 10**9)))
    select.select_episodes(rows["episodes"], agg["lenses"])
    rows["market_sets"] = _market_set_rows(bundle, rows["episodes"], ctx, usable, availability["state"])
    return rows


# ------------------------------------------------------------------ books and markets

def _book_rows(bundle, books, profile_books):
    index = {}
    for row in profile_books:
        index.setdefault((row["instrument"], row["orientation"]), []).append(row)
    rows = []
    for book in books:
        found = sorted(index.get((book["instrument"], book["orientation"]), []), key=lambda r: r["scope"])
        base = {"bundle_id": bundle, "book": book["book"], "instrument": book["instrument"],
                "market_id": book["market_id"], "venue": book["venue"], "orientation": book["orientation"],
                "market_type": book["market_type"], "claim_id": book["claim_id"]}
        for row in found or [None]:
            rows.append({**base, "scope": None if row is None else int(row["scope"]),
                         "profile_state": "missing" if row is None else "ok",
                         **{k: None if row is None else int(row[k]) for k in
                            ("usable_ns", "two_sided_ns", "unusable_ns", "not_initialized_ns")}})
    return rows


def _market_rows(bundle, books, book_rows, availability):
    """``markets`` rows and each market's usable union (``None`` when availability is missing)."""
    by_market = {}
    for book in books:
        if book["market_id"] is not None:
            by_market.setdefault(book["market_id"], []).append(book)
    intervals = {b["book"]: [(int(i["start_ns"]), int(i["end_ns"])) for i in b["intervals"] if i["state"] == "usable"]
                 for b in availability["books"]}
    rows, unions = [], {}
    for market in sorted(by_market):
        members = {b["book"] for b in by_market[market]}
        per_scope = {}
        for row in book_rows:
            if row["book"] in members and row["scope"] is not None:
                per_scope[row["scope"]] = max(per_scope.get(row["scope"], 0), row["two_sided_ns"])
        merged = None if availability["state"] != "ok" else union(i for b in members for i in intervals.get(b, []))
        unions[market] = merged
        first = by_market[market][0]
        rows.append({"bundle_id": bundle, "market_id": market, "venue": first["venue"],
                     "market_type": next((b["market_type"] for b in by_market[market] if b["market_type"]), None),
                     "two_sided_ns": sum(per_scope.values()) if per_scope else None,
                     "usable_ns": None if merged is None else measure(merged),
                     "availability_state": availability["state"]})
    return rows, unions


def _market_set_rows(bundle, episodes, ctx, usable, availability_state):
    grouped = {}
    for row in episodes:
        if row["market_set"]:
            grouped.setdefault(row["market_set"], []).append(row)
    rows = []
    for key in sorted(grouped):
        members, group = key.split(","), grouped[key]
        venues = sorted({v for r in group for v in r["venues"]})
        types = None if not ctx["known"] else "+".join(sorted({ctx["types"].get(m) or "unknown" for m in members}))
        joint, state = None, "missing"
        if availability_state == "ok" and all(usable.get(m) is not None for m in members):
            common = usable[members[0]]
            for member in members[1:]:
                common = intersect(common, usable[member])
            joint, state = measure(common), "ok"
        rows.append({"bundle_id": bundle, "market_set": key, "market_count": len(members), "market_types": types,
                     "venues": venues, "venue_pair": "+".join(venues),
                     "relations": sorted({r["relation"] for r in group if r["relation"] is not None}),
                     "joint_usable_ns": joint, "joint_state": state})
    return rows


# ------------------------------------------------------------------ lens episodes

def _probe_policy(output):
    policy = ((Files(output).manifest.get("policy") or {}).get("fills") or {}).get("probes")
    return policy if type(policy) is dict else None


def _reference_missing(policy, reference):
    """The reference cell is absent from a committed probe policy (spec §7)."""
    if policy is None:
        return None
    for key, field in (("sizings", "sizing"), ("confirm_ms", "confirm_ms"), ("arrival_ms", "arrival_ms"),
                       ("sequencing", "sequencing")):
        if reference[field] not in policy[key]:
            return f"reference probe {field}={reference[field]!r} is not in the committed probe policy"
    return None


def _claim_ref(ctx, leg, mask):
    if mask is None or leg["market_id"] is None:
        return None
    key = ctx["claims"].get(leg["market_id"], {}).get(mask.get("claim_id"))
    return None if key is None else f"{leg['market_id']}#{key}"


def _relation(ctx, legs, masks):
    """The relationship between a two-leg episode's two claims, else ``None``."""
    if not ctx["known"] or len(legs) != 2 or masks is None:
        return None
    refs = [_claim_ref(ctx, leg, mask) for leg, mask in zip(legs, masks)]
    if None in refs or refs[0] == refs[1]:
        return None
    return ctx["relations"].get(tuple(sorted(refs)))


def _extract_lens(event, name, lens, agg, transition_books, ctx, budget, rows):
    bundle, output = event.bundle_id, event.output(name)
    extras = {}
    overlay = overlays.episode_intervals(
        output, name, lens, transition_books, event_budget=budget,
        on_row=lambda row, descriptor, item: extras.__setitem__(item["id"], (row.get("maxima"),
                                                                              descriptor.get("mask_legs"))))
    reference, scale = agg["reference_probe"], 10 ** lens["value_scale"]
    policy = _probe_policy(output)
    missing = _reference_missing(policy, reference)
    mapped = overlays.book_mapper(transition_books)
    ref_key = (reference["sizing"], reference["confirm_ms"], reference["arrival_ms"], reference["sequencing"])
    gross = net = 0
    for item in overlay["items"]:
        detail = item["detail"]
        legs, kind = detail["legs"], detail["kind"]
        maxima, masks = extras[item["id"]]
        masks = masks if type(masks) is list and len(masks) == len(legs) else None
        start, end = int(item["start_ns"]), int(item["end_ns"])
        gross += kind == "gross"
        net += kind == "net"
        types = [None if not ctx["known"] else ctx["types"].get(leg["market_id"]) or "unknown" for leg in legs]
        venues = sorted({leg["instrument"].split(":", 1)[0] for leg in legs})
        market_ids = sorted({leg["market_id"] for leg in legs if leg["market_id"]})
        metrics = {m["name"]: m for m in item["metrics"]}
        flags = detail.get("flags")
        probes = detail["probes"]["items"]
        # execution at the reference probe
        ref = {"ref_status": None, "ref_matched_sets_exact": None, "ref_decision_sets_exact": None,
               "ref_fill_ratio_exact": None, "ref_net_after_loss_exact": None, "ref_executed_exact": None}
        for probe in probes:
            probe_row = _probe_row(bundle, name, item["id"], probe)
            rows["probes"].append(probe_row)
            if missing is None and (probe["sizing"], probe["confirm_ms"], probe["arrival_ms"],
                                    probe["sequencing"]) == ref_key:
                ref = {"ref_status": probe["status"], "ref_matched_sets_exact": probe_row["matched_sets_exact"],
                       "ref_decision_sets_exact": probe_row["decision_sets_exact"],
                       "ref_fill_ratio_exact": probe_row["fill_ratio_exact"],
                       "ref_net_after_loss_exact": probe_row["net_after_loss_exact"],
                       "ref_executed_exact": executed(probe["status"], probe_row["net_after_loss_exact"])}
        seconds = None if ctx["scheduled"] is None else exact(Fraction(start - ctx["scheduled"], 10 ** 9))
        rows["episodes"].append({
            "bundle_id": bundle, "lens": name, "episode_id": item["id"], "kind": kind,
            "basket_kind": detail.get("basket_kind"), "route_id": detail.get("route_id"), "scope": detail["scope"],
            "start_ns": start, "end_ns": end, "duration_ns": end - start, "censored": item["censored"],
            "end_reason": item["end_reason"],
            "legs_key": ",".join(sorted({f"{l['instrument']}|{l['orientation']}" for l in legs})),
            "market_set": ",".join(market_ids), "market_count": len(market_ids), "venues": venues,
            "venue_pair": "+".join(venues),
            "market_types": None if not ctx["known"] else "+".join(sorted(set(types))),
            "relation": _relation(ctx, legs, masks),
            "negated_legs": None if masks is None else sum(1 for m in masks if m.get("negated") is True),
            "pairing_class": None if flags is None else flags["pairing_class"],
            "settlement_review": None if flags is None else flags["settlement_review"],
            "stale_legs": None if flags is None else len(flags["stale_legs"]), "flags_state": detail["flags_state"],
            "gap_gross_max_exact": _maxima(maxima, "gap_gross", scale),
            "gap_net_max_exact": _maxima(maxima, "gap_net", scale),
            "net_exact": _metric(metrics, "net"), "net": None if "net" not in metrics else float(Fraction(
                metrics["net"]["value"])), "net_unit": None if "net" not in metrics else metrics["net"]["unit"],
            "quantity_exact": _metric(metrics, "quantity"), "edge_per_set_exact": detail.get("edge_per_set"),
            "t10_value_exact": detail.get("t10_value"), "event_date": ctx["date"], "event_week": ctx["week"],
            "seconds_from_scheduled_start_exact": seconds, **ref,
            "selected": None, "selection_rank": None, "displaced_by": None})
        for index, leg in enumerate(legs):
            mask = None if masks is None else masks[index]
            rows["episode_legs"].append({
                "bundle_id": bundle, "lens": name, "episode_id": item["id"], "leg": index,
                "instrument": leg["instrument"], "market_id": leg["market_id"],
                "venue": leg["instrument"].split(":", 1)[0], "orientation": leg["orientation"],
                "market_type": types[index], "book": mapped(leg),
                "claim_id": None if mask is None else mask.get("claim_id"),
                "negated": None if mask is None or type(mask.get("negated")) is not bool else mask["negated"]})
    return {"gross": gross, "net": net, "probes_state": overlay["probes"]["state"], "missing": missing}


def _metric(metrics, name):
    return metrics[name]["value"] if name in metrics else None


def _maxima(maxima, key, scale):
    if type(maxima) is not dict or maxima.get(key) is None:
        return None
    return exact(Fraction(int(maxima[key]), scale))


def _probe_row(bundle, lens, episode_id, probe):
    return {"bundle_id": bundle, "lens": lens, "episode_id": episode_id, "sizing": probe["sizing"],
            "confirm_ms": probe["confirm_ms"], "arrival_ms": probe["arrival_ms"], "sequencing": probe["sequencing"],
            "status": probe["status"], "matched_sets_exact": probe["matched_sets"],
            "decision_sets_exact": probe["decision_sets"],
            "fill_ratio_exact": fill_ratio(probe["matched_sets"], probe["decision_sets"]),
            "value_exact": probe["value_exact"], "leg_loss_gross_exact": probe["leg_loss_gross_exact"],
            "net_after_loss_exact": net_after_loss(probe["value_exact"], probe["leg_loss_gross_exact"]),
            "value_unit": probe["value_unit"], "decision_edge_per_set_exact": probe["decision_edge_per_set"],
            "decision_edge_state": probe["decision_edge_state"]}
