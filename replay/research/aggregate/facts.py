"""Fact table schemas and the one deterministic Parquet writer (docs/specs/RESEARCH_AGGREGATES_V1.md §3).

Every table has ``bundle_id``. Times are integer nanoseconds. A column ending in
``_exact`` is an exact rational as a string (canonical decimal, or reduced
``n/d``); a float column of the same stem is display only.
"""

from __future__ import annotations

import io

import pyarrow as pa
import pyarrow.parquet as pq

FACTS_VERSION = 2

_S, _I32, _I64, _B = pa.string(), pa.int32(), pa.int64(), pa.bool_()
_STRS = pa.list_(pa.string())

SCHEMAS = {
    # §3.1 one row per discovered event
    "events": pa.schema([
        ("bundle_id", _S), ("event_id", _S), ("corpus_key", _S), ("key_prefix", _S),
        ("state", _S), ("message", _S), ("context_state", _S), ("game", _S), ("sport", _S),
        ("topology", _S), ("title", _S), ("participants", _STRS),
        ("scheduled_start_ns", _I64), ("capture_start_ns", _I64), ("capture_end_ns", _I64),
        ("period_basis", _S), ("event_date", _S), ("event_week", _S),
        ("venues", _STRS), ("book_count", _I32),
        ("series_decided_ns", _I64), ("series_decided_state", _S),
    ]),
    # §3.2 one row per (event, configured lens)
    "event_lenses": pa.schema([
        ("bundle_id", _S), ("lens", _S), ("state", _S), ("reason", _S),
        ("gross_episodes", _I32), ("net_episodes", _I32), ("probes_state", _S),
    ]),
    # §3.3 one row per (event, written book, profile scope)
    "books": pa.schema([
        ("bundle_id", _S), ("book", _I32), ("instrument", _S), ("market_id", _S), ("venue", _S),
        ("orientation", _S), ("market_type", _S), ("scope", _I32), ("claim_id", _S),
        ("profile_state", _S),
        ("usable_ns", _I64), ("two_sided_ns", _I64), ("unusable_ns", _I64), ("not_initialized_ns", _I64),
    ]),
    # §3.3b one row per (event, market): the market's quoted exposure
    "markets": pa.schema([
        ("bundle_id", _S), ("market_id", _S), ("venue", _S), ("market_type", _S),
        ("two_sided_ns", _I64), ("usable_ns", _I64), ("availability_state", _S),
        ("decided_ns", _I64), ("decided_state", _S),
    ]),
    # §3.4 one row per related claim pair in an event
    "relations": pa.schema([
        ("bundle_id", _S), ("left", _S), ("right", _S), ("left_market_id", _S), ("right_market_id", _S),
        ("relationship", _S), ("coverage", _S), ("scope", _S), ("same_venue", _B), ("state", _S),
    ]),
    # §3.5 one row per committed lens episode
    "episodes": pa.schema([
        ("bundle_id", _S), ("lens", _S), ("episode_id", _S), ("kind", _S), ("basket_kind", _S),
        ("route_id", _S), ("scope", _I32), ("start_ns", _I64), ("end_ns", _I64), ("duration_ns", _I64),
        ("censored", _B), ("end_reason", _S),
        ("legs_key", _S), ("market_set", _S), ("market_count", _I32), ("venues", _STRS), ("venue_pair", _S),
        ("market_types", _S), ("relation", _S), ("negated_legs", _I32),
        ("pairing_class", _S), ("settlement_review", _B), ("stale_legs", _I32), ("flags_state", _S),
        ("gap_gross_max_exact", _S), ("gap_net_max_exact", _S),
        ("net_exact", _S), ("net", pa.float64()), ("net_unit", _S), ("quantity_exact", _S),
        ("edge_per_set_exact", _S), ("t10_value_exact", _S),
        ("event_date", _S), ("event_week", _S), ("seconds_from_scheduled_start_exact", _S),
        ("phase", _S), ("leg_decided_ns", _I64), ("seconds_to_series_decided_exact", _S),
        ("ref_status", _S), ("ref_matched_sets_exact", _S), ("ref_decision_sets_exact", _S),
        ("ref_fill_ratio_exact", _S), ("ref_net_after_loss_exact", _S), ("ref_executed_exact", _S),
        ("selected", _B), ("selection_rank", _I32), ("displaced_by", _S),
    ]),
    # §3.6 one row per (episode, leg)
    "episode_legs": pa.schema([
        ("bundle_id", _S), ("lens", _S), ("episode_id", _S), ("leg", _I32), ("instrument", _S),
        ("market_id", _S), ("venue", _S), ("orientation", _S), ("market_type", _S), ("book", _I32),
        ("claim_id", _S), ("negated", _B),
    ]),
    # §3.7 one row per probe, scalar fields only
    "probes": pa.schema([
        ("bundle_id", _S), ("lens", _S), ("episode_id", _S), ("sizing", _S), ("confirm_ms", _I64),
        ("arrival_ms", _I64), ("sequencing", _S), ("status", _S), ("matched_sets_exact", _S),
        ("decision_sets_exact", _S), ("fill_ratio_exact", _S), ("value_exact", _S),
        ("leg_loss_gross_exact", _S), ("net_after_loss_exact", _S), ("value_unit", _S),
        ("decision_edge_per_set_exact", _S), ("decision_edge_state", _S),
    ]),
    # §3.8 one row per (event, market set with at least one episode)
    "market_sets": pa.schema([
        ("bundle_id", _S), ("market_set", _S), ("market_count", _I32), ("market_types", _S),
        ("venues", _STRS), ("venue_pair", _S), ("relations", _STRS),
        ("joint_usable_ns", _I64), ("joint_state", _S),
    ]),
}

TABLES = tuple(SCHEMAS)


def table(rows, name):
    """Rows (dicts with exactly the schema's fields) as an Arrow table; extra or missing fields fail."""
    schema = SCHEMAS[name]
    names = set(schema.names)
    for row in rows:
        if set(row) != names:
            raise ValueError(f"{name}: row fields {sorted(set(row) ^ names)} differ from the schema")
    return pa.Table.from_pylist(list(rows), schema=schema)


def parquet_bytes(arrow_table):
    """Byte-deterministic Parquet for one table: fixed codec, row groups and statistics."""
    sink = io.BytesIO()
    pq.write_table(arrow_table, sink, compression="zstd", compression_level=3, use_dictionary=True,
                   write_statistics=True, row_group_size=65_536, data_page_size=1 << 20)
    return sink.getvalue()


def read(path_or_bytes, name):
    """Read one fact table and check it carries exactly its schema."""
    source = pa.BufferReader(path_or_bytes) if isinstance(path_or_bytes, (bytes, bytearray)) else path_or_bytes
    result = pq.read_table(source)
    if not result.schema.equals(SCHEMAS[name], check_metadata=False):
        raise ValueError(f"{name}: Parquet schema differs from facts.SCHEMAS")
    return result
