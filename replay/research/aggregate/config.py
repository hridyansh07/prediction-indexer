"""Closed aggregate configuration (configs/research_aggregates.json, spec §7)."""

from __future__ import annotations

import json
from decimal import Decimal, InvalidOperation
from pathlib import Path

from replay.research.jsonio import ResearchError, dumps, require

FIELDS = {"aggregates_version", "lenses", "reference_probe", "duration_thresholds_ms", "top_pairs_per_class",
          "percentiles", "decided"}
REFERENCE_FIELDS = {"sizing", "confirm_ms", "arrival_ms", "sequencing"}
SEQUENCING = ("simultaneous", "slow_first")


def _closed(value, fields, label):
    require(type(value) is dict and set(value) == set(fields), f"{label}: expected exactly {sorted(fields)}")
    return value


def _integer(value, label, low, high):
    require(type(value) is int and low <= value <= high, f"{label} must be an integer in [{low}, {high}]")
    return value


def load(path, research_config):
    try:
        value = json.loads(Path(path).read_bytes())
    except json.JSONDecodeError as error:
        raise ResearchError(f"aggregate config is not JSON: {error}") from error
    return validate(value, research_config)


def validate(value, research_config):
    config = _closed(value, FIELDS, "aggregate config")
    require(type(config["aggregates_version"]) is int and config["aggregates_version"] == 2,
            "aggregates_version must be 2")
    decided = _closed(config["decided"], {"high", "low", "deciding_window_ms"}, "decided")
    for key in ("high", "low"):
        require(type(decided[key]) is str, f"decided.{key} must be a decimal string")
        try:
            number = Decimal(decided[key])
        except InvalidOperation as error:
            raise ResearchError(f"decided.{key} must be a decimal string") from error
        require(number.is_finite() and 0 <= number <= 1, f"decided.{key} must be in [0, 1]")
    require(Decimal(decided["low"]) < Decimal(decided["high"]), "decided.low must be below high")
    _integer(decided["deciding_window_ms"], "decided.deciding_window_ms", 0, 86_400_000_000)
    lenses = config["lenses"]
    require(type(lenses) is list and lenses and all(type(n) is str for n in lenses) and len(set(lenses)) == len(lenses),
            "lenses must be a nonempty list of distinct names")
    for name in lenses:
        known = research_config["lenses"].get(name)
        require(known is not None, f"lens {name!r} is not in the research config")
        require(known["adapter"] == "sdk_episodes", f"lens {name!r} must have the sdk_episodes adapter")
    reference = _closed(config["reference_probe"], REFERENCE_FIELDS, "reference_probe")
    require(type(reference["sizing"]) is str and reference["sizing"], "reference_probe.sizing must be a name")
    _integer(reference["confirm_ms"], "reference_probe.confirm_ms", 0, 86_400_000)
    _integer(reference["arrival_ms"], "reference_probe.arrival_ms", 0, 86_400_000)
    require(reference["sequencing"] in SEQUENCING, f"reference_probe.sequencing must be one of {SEQUENCING}")
    thresholds = config["duration_thresholds_ms"]
    require(type(thresholds) is list and thresholds, "duration_thresholds_ms must be a nonempty list")
    for index, threshold in enumerate(thresholds):
        _integer(threshold, "duration_thresholds_ms item", 1, 86_400_000_000)
        require(index == 0 or threshold > thresholds[index - 1], "duration_thresholds_ms must ascend strictly")
    _integer(config["top_pairs_per_class"], "top_pairs_per_class", 1, 10_000)
    percentiles = config["percentiles"]
    require(type(percentiles) is list and percentiles, "percentiles must be a nonempty list")
    for text in percentiles:
        require(type(text) is str, "percentiles must be decimal strings")
        try:
            number = Decimal(text)
        except InvalidOperation as error:
            raise ResearchError(f"percentile {text!r} is not a decimal") from error
        require(number.is_finite() and 0 < number < 1, f"percentile {text!r} must be in (0, 1)")
    return config


def sha256(config):
    import hashlib
    return hashlib.sha256(dumps(config)).hexdigest()
