use crate::polymarket::{Config, NORMALIZER_BUNDLE_ID, PARSER_VERSION, Polymarket};
use canonical_normalizer::{Normalization, Normalize, Normalizer, segment_record};
use indexer_finalize::{ContinuityVerdict, EventAddress, JoinedCanonicalRecord};
use indexer_types::{ContentHash, Sha256};
use replay_domain::{
    BookEvent, BookStateHash, ContractOrientation, FaultImpact, LevelChange, SegmentEvent, Side,
};
use serde_json::{Value, json};

const BOOK: &str = include_str!("fixtures/polymarket/book.json");
const PRICE_CHANGE: &str = include_str!("fixtures/polymarket/price_change.json");
const TRADE: &str = include_str!("fixtures/polymarket/last_trade_price.json");
const REST_BOOK: &str = include_str!("fixtures/polymarket/rest_book.json");
const TICK_SIZE: &str = include_str!("fixtures/polymarket/tick_size_change.json");

#[test]
fn venue_times_label_book_updates_trade_reports_and_book_as_of() {
    use replay_domain::{EventKind, Resolution};
    for (payload, kind, count) in [
        (PRICE_CHANGE, EventKind::BookUpdate, 2),
        (TRADE, EventKind::TradeReport, 1),
        (BOOK, EventKind::BookAsOf, 1),
    ] {
        let value: Value = serde_json::from_str(payload).unwrap();
        let ms = value["timestamp"].as_str().unwrap().parse::<u64>().unwrap();
        let children = events(normalize(&ws(payload)));
        assert_eq!(children.len(), count);
        for child in children {
            let time = match child {
                SegmentEvent::Book(BookEvent::Full(v)) => v.venue_time().unwrap(),
                SegmentEvent::Book(BookEvent::Delta(v)) => v.venue_time().unwrap(),
                SegmentEvent::Trade(v) => v.venue_time().unwrap(),
                _ => panic!(),
            };
            assert_eq!(time.event_ns(), Some(ms * 1_000_000));
            assert_eq!(time.event_kind(), Some(kind));
            assert_eq!(time.event_resolution(), Some(Resolution::Millisecond));
            assert_eq!(time.sent_ns(), None);
        }
    }
    let children = events(normalize(&rest(REST_BOOK)));
    let SegmentEvent::AuditAnchor(anchor) = &children[0] else {
        panic!("REST retains audit semantics")
    };
    let ms = serde_json::from_str::<Value>(REST_BOOK).unwrap()["timestamp"]
        .as_str()
        .unwrap()
        .parse::<u64>()
        .unwrap();
    assert_eq!(anchor.source_observed_ns(), Some(ms * 1_000_000));
    assert!(
        serde_json::to_value(anchor)
            .unwrap()
            .get("venue_time")
            .is_none()
    );
}

#[test]
fn missing_timestamps_remain_rejected_without_inference() {
    for fixture in [BOOK, PRICE_CHANGE, TRADE, REST_BOOK] {
        let mut value: Value = serde_json::from_str(fixture).unwrap();
        value.as_object_mut().unwrap().remove("timestamp");
        let input = if fixture == REST_BOOK {
            source(
                &value.to_string(),
                "public_snapshot",
                json!({"type":"snapshot","source_time_ms":1}),
                "venue_frame",
            )
        } else {
            ws(&value.to_string())
        };
        assert_eq!(
            reject(normalize(&input)).error_code,
            "missing_required_field"
        );
    }
}

#[test]
fn delivery_cursor_errors_preserve_prefix_and_level_precedence() {
    for (fixture, stream, cursor_code) in [
        (BOOK, "public_book", "unexpected_sequence_cursor"),
        (REST_BOOK, "public_snapshot", "snapshot_cursor_mismatch"),
    ] {
        let mut value: Value = serde_json::from_str(fixture).unwrap();
        value["bids"] = Value::Null;
        let input = source(&value.to_string(), stream, Value::Null, "venue_frame");
        assert_eq!(reject(normalize(&input)).error_code, cursor_code);
        value["market"] = json!("bad");
        let input = source(&value.to_string(), stream, Value::Null, "venue_frame");
        assert_eq!(reject(normalize(&input)).error_code, "invalid_market_id");
    }
}

#[test]
fn nested_additive_projection_preserves_events_and_known_field_rejects() {
    for (fixture, field) in [(BOOK, "bids"), (PRICE_CHANGE, "price_changes")] {
        let mut value: Value = serde_json::from_str(fixture).unwrap();
        let expected = normalize(&ws(&value.to_string()));
        value[field][0]["future"] = json!({"opaque":true});
        assert_eq!(normalize(&ws(&value.to_string())), expected);
        assert_eq!(
            reject(normalize_with(
                Config {
                    accept_additive_fields: false,
                    ..Config::default()
                },
                &ws(&value.to_string())
            ))
            .error_code,
            "unknown_field"
        );
        value[field][0]["price"] = json!("0.00001");
        assert_eq!(
            reject(normalize(&ws(&value.to_string()))).error_code,
            "inexact_price"
        );
    }
}

#[test]
fn frozen_branch_behavior_corpus() {
    // Frozen against the original branch before refactoring. Include both
    // single and paired shape failures, optional omission, strict/additive
    // policy, nested children, and exact canonical records (not Debug events).
    let mut transcript = Vec::new();
    for fixture in [BOOK, PRICE_CHANGE, TRADE, REST_BOOK, TICK_SIZE] {
        let original: Value = serde_json::from_str(fixture).unwrap();
        let fields: Vec<_> = original.as_object().unwrap().keys().cloned().collect();
        let mut cases = vec![original.clone()];
        for field in &fields {
            for replacement in [
                None,
                Some(Value::Null),
                Some(json!(false)),
                Some(json!(-1)),
                Some(json!(0)),
                Some(json!(1.5)),
                Some(json!("")),
                Some(json!("bad")),
                Some(json!([])),
                Some(json!({})),
            ] {
                let mut value = original.clone();
                match &replacement {
                    Some(replacement) => value[field] = replacement.clone(),
                    None => {
                        value.as_object_mut().unwrap().remove(field);
                    }
                }
                cases.push(value.clone());
                for second in &fields {
                    if second != field {
                        let mut paired = value.clone();
                        paired[second] = Value::Null;
                        cases.push(paired);
                    }
                }
            }
        }
        for value in cases {
            for additive in [true, false] {
                let payload = value.to_string();
                let input = if fixture == REST_BOOK {
                    source(
                        &payload,
                        "public_snapshot",
                        json!({"type":"snapshot", "source_time_ms": original["timestamp"].as_str().unwrap().parse::<u64>().unwrap()}),
                        "venue_frame",
                    )
                } else {
                    ws(&payload)
                };
                let result = normalize_with(
                    Config {
                        accept_additive_fields: additive,
                        ..Config::default()
                    },
                    &input,
                );
                match result {
                    Normalization::Events(events) => {
                        for (index, event) in events.into_iter().enumerate() {
                            let record = segment_record(&input, index as u32, event).unwrap();
                            let json = record.to_canonical_json();
                            // The pinned replay read's single-pass decode
                            // yields the same record as the strict decode.
                            assert_eq!(
                                replay_domain::SegmentRecord::from_json(&json),
                                replay_domain::SegmentRecord::from_canonical_json(&json)
                            );
                            assert_eq!(
                                replay_domain::SegmentRecord::from_json(&json).unwrap(),
                                record
                            );
                            transcript.extend(crate::schema3_projection(&record));
                        }
                    }
                    other => transcript.extend(
                        format!("{other:?}")
                            .replace("parser_version: 6", "parser_version: 3")
                            .bytes(),
                    ),
                }
                transcript.push(b'\n');
            }
        }
    }
    // Parser v5 (Nex): the exact empty `transaction_hash` case now yields a
    // trade. Diffing the v4 and v5 transcripts changed exactly 8 of 5,951
    // lines, all that case in both policies and its later-field pairings.
    assert_eq!(
        Sha256::digest(&transcript).as_hex(),
        "8eeaeca8364e6e7b32a3b30fb408da9668dbe58d2dff4db74d07a306fd17766f"
    );
    // This companion golden pins the same transcript after mechanically
    // replacing Debug-form parser version 3 with 2. It is not independent
    // evidence about parser identity.
    let previous_parser = String::from_utf8(transcript)
        .unwrap()
        .replace("parser_version: 3", "parser_version: 2");
    assert_eq!(
        Sha256::digest(previous_parser.as_bytes()).as_hex(),
        "ffc56c54eaf38421a1d1d9f246c09321ad3bc32800bb371d6934ccfe399d9db4"
    );
}

fn source(payload: &str, stream: &str, cursor: Value, kind: &str) -> JoinedCanonicalRecord {
    let envelope = format!(
        "{}\n",
        json!({
            "envelope_version":2,
            "delivery_index":41,
            "record_id":"pm-epoch-41",
            "visible_ns":700,
            "monotonic_ns":600,
            "venue":"polymarket",
            "stream":stream,
            "connection_epoch":"epoch",
            "local_counter":9,
            "source_cursor":cursor,
            "kind":kind,
            "raw_payload":payload,
        })
    )
    .into_bytes();
    JoinedCanonicalRecord {
        envelope,
        canonical_seq: 17,
        order_ns: 700,
        visible_ns: 700,
        visible_tie_group: Some(4),
        event_address: EventAddress {
            canonical_seq: 17,
            lane_id: if stream == "public_snapshot" {
                "polymarket_snapshots".to_owned()
            } else {
                "polymarket".to_owned()
            },
            delivery_index: 41,
        },
        record_id: "pm-epoch-41".to_owned(),
        source_segment_sha256: Sha256::digest(b"source-segment"),
        source_line_number: 6,
        content_hash: Sha256::from_bytes(*ContentHash::hash(payload.as_bytes()).as_bytes()),
        continuity: ContinuityVerdict::UnsequencedVenue,
    }
}

fn ws(payload: &str) -> JoinedCanonicalRecord {
    source(
        payload,
        "public_book",
        json!({"type":"unsequenced","counter":9}),
        "venue_frame",
    )
}

fn rest(payload: &str) -> JoinedCanonicalRecord {
    let timestamp = serde_json::from_str::<Value>(payload).unwrap()["timestamp"]
        .as_str()
        .unwrap()
        .parse::<u64>()
        .unwrap();
    source(
        payload,
        "public_snapshot",
        json!({"type":"snapshot","source_time_ms":timestamp}),
        "venue_frame",
    )
}

fn normalize_with(config: Config, source: &JoinedCanonicalRecord) -> Normalization {
    Normalizer::new(Polymarket::new(config))
        .unwrap()
        .normalize(source)
        .unwrap()
}

fn normalize(source: &JoinedCanonicalRecord) -> Normalization {
    normalize_with(Config::default(), source)
}

fn events(value: Normalization) -> Vec<SegmentEvent> {
    match value {
        Normalization::Events(events) => events,
        other => panic!("expected events, got {other:?}"),
    }
}

fn reject(value: Normalization) -> canonical_normalizer::ParseReject {
    match value {
        Normalization::Reject(reject) => reject,
        other => panic!("expected reject, got {other:?}"),
    }
}

#[test]
fn descriptor_binds_every_behavior_variable_and_bundle_version() {
    let default = Normalizer::new(Polymarket::default()).unwrap();
    assert_eq!(PARSER_VERSION, 6);
    let canonical = serde_json::to_vec(&json!({
        "schema_version":1,
        "variables":{
            "accept_additive_fields":{"type":"boolean","value":true},
            "price_scale":{"type":"unsigned","value":4},
            "quantity_scale":{"type":"unsigned","value":6}
        }
    }))
    .unwrap();
    assert_eq!(
        default.descriptor().config_sha256,
        Sha256::digest(&canonical)
    );
    assert_eq!(
        default.descriptor().bundle_sha256,
        Sha256::digest(NORMALIZER_BUNDLE_ID.as_bytes())
    );
    for config in [
        Config {
            price_scale: replay_domain::DecimalScale::new(3).unwrap(),
            ..Config::default()
        },
        Config {
            quantity_scale: replay_domain::DecimalScale::new(5).unwrap(),
            ..Config::default()
        },
        Config {
            accept_additive_fields: false,
            ..Config::default()
        },
    ] {
        assert_ne!(
            Normalizer::new(Polymarket::new(config))
                .unwrap()
                .descriptor()
                .config_sha256,
            default.descriptor().config_sha256
        );
    }
}

#[test]
fn retained_live_ws_book_is_a_sorted_outcome_book_without_invented_hash() {
    let normalized = events(normalize(&ws(BOOK.trim())));
    let SegmentEvent::Book(BookEvent::Full(book)) = &normalized[0] else {
        panic!("expected full book")
    };
    assert_eq!(book.orientation(), ContractOrientation::Outcome);
    assert_eq!(
        book.instrument().as_str(),
        "polymarket:5615282760875985231868508008056959876238536896643315063916840237042205273721"
    );
    assert_eq!(book.bids()[0].price().atoms(), 4800);
    assert_eq!(book.asks()[0].price().atoms(), 4900);
    assert_eq!(book.bids()[1].quantity().atoms(), 1_136_439_700_000);
    assert_eq!(book.snapshot_hash(), None);
    assert_eq!(book.source_observed_ns(), Some(1_788_532_340_847_000_000));
}

#[test]
fn batched_price_changes_preserve_source_order_and_absolute_set_delete_semantics() {
    let normalized = events(normalize(&ws(PRICE_CHANGE.trim())));
    assert_eq!(normalized.len(), 2);
    let SegmentEvent::Book(BookEvent::Delta(first)) = &normalized[0] else {
        panic!("expected first delta")
    };
    let SegmentEvent::Book(BookEvent::Delta(second)) = &normalized[1] else {
        panic!("expected second delta")
    };
    assert_eq!(first.side(), Side::Bid);
    assert_eq!(first.price().atoms(), 3000);
    let LevelChange::Set(quantity) = first.change() else {
        panic!("expected absolute set")
    };
    assert_eq!(quantity.atoms(), 12_366_000_000);
    assert_eq!(second.side(), Side::Ask);
    assert_eq!(second.change(), LevelChange::Delete);
    assert_ne!(first.book_hash(), second.book_hash());
    assert!(matches!(first.book_hash(), Some(BookStateHash::Sha1(_))));
}

#[test]
fn outcome_token_ids_remain_distinct_book_keys() {
    let mut keyed = std::collections::HashMap::new();
    for asset_id in ["17", "29"] {
        let mut payload: Value = serde_json::from_str(BOOK).unwrap();
        payload["asset_id"] = json!(asset_id);
        let normalized = events(normalize(&ws(&payload.to_string())));
        let SegmentEvent::Book(BookEvent::Full(book)) = &normalized[0] else {
            panic!("expected full book");
        };
        assert_eq!(book.book_key().orientation, ContractOrientation::Outcome);
        assert_eq!(
            book.book_key().instrument.as_str(),
            format!("polymarket:{asset_id}")
        );
        assert!(keyed.insert(book.book_key(), book.clone()).is_none());
    }
    assert_eq!(keyed.len(), 2);
}

#[test]
fn repeated_hash_deliveries_remain_separately_addressed_events() {
    let source_one = ws(PRICE_CHANGE.trim());
    let source_two = JoinedCanonicalRecord {
        canonical_seq: 18,
        event_address: EventAddress {
            canonical_seq: 18,
            lane_id: "polymarket".to_owned(),
            delivery_index: 42,
        },
        ..ws(PRICE_CHANGE.trim())
    };
    let first = segment_record(&source_one, 0, events(normalize(&source_one)).remove(0)).unwrap();
    let second = segment_record(&source_two, 0, events(normalize(&source_two)).remove(0)).unwrap();
    assert_eq!(
        match first.event() {
            SegmentEvent::Book(BookEvent::Delta(delta)) => delta.book_hash(),
            _ => None,
        },
        match second.event() {
            SegmentEvent::Book(BookEvent::Delta(delta)) => delta.book_hash(),
            _ => None,
        }
    );
    assert_eq!(first.header().address().delivery_index(), 41);
    assert_eq!(second.header().address().delivery_index(), 42);
    assert_ne!(
        first.header().address().canonical_seq(),
        second.header().address().canonical_seq()
    );
}

#[test]
fn retained_trade_is_exact_without_fee_or_complement_derivation() {
    let normalized = events(normalize(&ws(TRADE.trim())));
    let SegmentEvent::Trade(trade) = &normalized[0] else {
        panic!("expected trade")
    };
    assert_eq!(trade.orientation(), ContractOrientation::Outcome);
    assert_eq!(trade.price().atoms(), 4700);
    assert_eq!(trade.quantity().atoms(), 5_000_000);
    assert_eq!(trade.aggressor(), Some(Side::Ask));
}

#[test]
fn rest_book_is_typed_audit_evidence_and_never_a_current_book_reset() {
    let normalized = events(normalize(&rest(REST_BOOK.trim())));
    assert_eq!(normalized.len(), 1);
    let SegmentEvent::AuditAnchor(anchor) = &normalized[0] else {
        panic!("REST book must be an audit anchor")
    };
    assert_eq!(anchor.bids()[0].price().atoms(), 30);
    assert_eq!(anchor.asks()[0].price().atoms(), 50);
    assert!(matches!(anchor.snapshot_hash(), BookStateHash::Sha1(_)));
}

#[test]
fn empty_last_trade_price_means_no_trade_yet_for_books_and_snapshots() {
    let mut book: Value = serde_json::from_str(BOOK).unwrap();
    book["last_trade_price"] = json!("");
    assert_eq!(events(normalize(&ws(&book.to_string()))).len(), 1);

    let mut snapshot: Value = serde_json::from_str(REST_BOOK).unwrap();
    snapshot["last_trade_price"] = json!("");
    assert_eq!(events(normalize(&rest(&snapshot.to_string()))).len(), 1);
}

#[test]
fn malformed_last_trade_price_remains_invalid_for_books_and_snapshots() {
    for invalid in [json!("abc"), Value::Null, json!(37), json!(false)] {
        let mut book: Value = serde_json::from_str(BOOK).unwrap();
        book["last_trade_price"] = invalid.clone();
        assert_eq!(
            reject(normalize(&ws(&book.to_string()))).error_code,
            "invalid_price"
        );

        let mut snapshot: Value = serde_json::from_str(REST_BOOK).unwrap();
        snapshot["last_trade_price"] = invalid;
        assert_eq!(
            reject(normalize(&rest(&snapshot.to_string()))).error_code,
            "invalid_price"
        );
    }
}

#[test]
fn state_hash_is_strict_sha1_not_sha256_or_ambiguous_text() {
    let mut delta: Value = serde_json::from_str(PRICE_CHANGE).unwrap();
    for value in ["abc", &"a".repeat(64), &"A".repeat(40)] {
        delta["price_changes"][0]["hash"] = json!(value);
        assert_eq!(
            reject(normalize(&ws(&delta.to_string()))).error_code,
            "invalid_state_sha1"
        );
    }
}

#[test]
fn nex_empty_websocket_state_hash_is_absent_evidence_not_a_reject() {
    // Since the Nex cutover (2026-12-14) the market channel sends `hash: ""`
    // on every book and every price_changes child, alongside additive
    // `epoch`/`seq` (and `version` on some books).
    let mut delta: Value = serde_json::from_str(PRICE_CHANGE).unwrap();
    for (index, child) in delta["price_changes"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .enumerate()
    {
        child["hash"] = json!("");
        child["epoch"] = json!("nex-epoch");
        child["seq"] = json!(index + 7);
    }
    let normalized = events(normalize(&ws(&delta.to_string())));
    assert_eq!(normalized.len(), 2);
    for event in &normalized {
        let SegmentEvent::Book(BookEvent::Delta(delta)) = event else {
            panic!("expected delta")
        };
        assert_eq!(delta.book_hash(), None);
    }

    let mut book: Value = serde_json::from_str(BOOK).unwrap();
    book["hash"] = json!("");
    book["epoch"] = json!("nex-epoch");
    book["seq"] = json!(3);
    book["version"] = json!(1);
    let normalized = events(normalize(&ws(&book.to_string())));
    let SegmentEvent::Book(BookEvent::Full(full)) = &normalized[0] else {
        panic!("expected full book")
    };
    assert_eq!(full.snapshot_hash(), None);
    assert!(!full.bids().is_empty() || !full.asks().is_empty());
}

#[test]
fn nex_trade_reported_before_settlement_has_no_transaction_hash() {
    let mut trade: Value = serde_json::from_str(TRADE).unwrap();
    trade["transaction_hash"] = json!("");
    let normalized = events(normalize(&ws(&trade.to_string())));
    assert!(matches!(&normalized[..], [SegmentEvent::Trade(_)]));
    for invalid in [json!(" "), json!("0x"), Value::Null, json!(0)] {
        trade["transaction_hash"] = invalid;
        assert_eq!(
            reject(normalize(&ws(&trade.to_string()))).error_code,
            "invalid_transaction_hash"
        );
    }
}

#[test]
fn only_the_exact_empty_hash_is_absent_and_rest_audit_hash_stays_required() {
    let mut delta: Value = serde_json::from_str(PRICE_CHANGE).unwrap();
    for value in [json!(" "), json!("0"), Value::Null, json!(0)] {
        delta["price_changes"][0]["hash"] = value;
        assert_eq!(
            reject(normalize(&ws(&delta.to_string()))).error_code,
            "invalid_state_sha1"
        );
    }
    delta["price_changes"][0]
        .as_object_mut()
        .unwrap()
        .remove("hash");
    assert_eq!(
        reject(normalize(&ws(&delta.to_string()))).error_code,
        "missing_required_field"
    );

    let mut snapshot: Value = serde_json::from_str(REST_BOOK).unwrap();
    snapshot["hash"] = json!("");
    assert_eq!(
        reject(normalize(&rest(&snapshot.to_string()))).error_code,
        "invalid_state_sha1"
    );
}

#[test]
fn exact_fixed_point_boundary_rejects_float_rounding_and_invalid_quantities() {
    let mut delta: Value = serde_json::from_str(PRICE_CHANGE).unwrap();
    for (value, code) in [
        (json!(0.3), "invalid_price"),
        (json!("0.30001"), "inexact_price"),
        (json!("1.0001"), "price_out_of_range"),
        (json!("1e-2"), "invalid_price"),
    ] {
        delta["price_changes"][0]["price"] = value;
        assert_eq!(reject(normalize(&ws(&delta.to_string()))).error_code, code);
    }
    delta = serde_json::from_str(PRICE_CHANGE).unwrap();
    delta["price_changes"][0]["size"] = json!("9223372036854.775808");
    assert_eq!(
        reject(normalize(&ws(&delta.to_string()))).error_code,
        "quantity_overflow"
    );
}

#[test]
fn malformed_discarded_decimal_tail_persists_as_invalid_syntax() {
    let mut delta: Value = serde_json::from_str(PRICE_CHANGE).unwrap();
    delta["price_changes"][0]["price"] = json!("0.3000abc");
    assert_eq!(
        reject(normalize(&ws(&delta.to_string()))).error_code,
        "invalid_price"
    );
}

#[test]
fn official_additive_policy_is_explicit_and_known_fields_remain_strict() {
    let mut book: Value = serde_json::from_str(BOOK).unwrap();
    book["future_metadata"] = json!({"opaque":true});
    assert_eq!(events(normalize(&ws(&book.to_string()))).len(), 1);
    assert_eq!(
        reject(normalize_with(
            Config {
                accept_additive_fields: false,
                ..Config::default()
            },
            &ws(&book.to_string()),
        ))
        .error_code,
        "unknown_field"
    );
    book["timestamp"] = json!(1788532340847_u64);
    assert_eq!(
        reject(normalize(&ws(&book.to_string()))).error_code,
        "invalid_source_time"
    );
}

#[test]
fn state_bearing_messages_validate_before_ignore_or_fault() {
    assert_eq!(
        normalize(&ws(TICK_SIZE.trim())),
        Normalization::Ignored {
            reason_code: "tick_size_change".to_owned()
        }
    );

    let mut malformed: Value = serde_json::from_str(TICK_SIZE).unwrap();
    malformed["new_tick_size"] = json!("0.00001");
    assert_eq!(
        reject(normalize(&ws(&malformed.to_string()))).error_code,
        "inexact_price"
    );
    for (field, invalid, code) in [
        ("old_tick_size", json!("abc"), "invalid_price"),
        ("market", json!("bad"), "invalid_market_id"),
        ("asset_id", json!("bad"), "invalid_asset_id"),
        ("timestamp", json!(0), "invalid_source_time"),
    ] {
        let mut malformed: Value = serde_json::from_str(TICK_SIZE).unwrap();
        malformed[field] = invalid;
        assert_eq!(
            reject(normalize(&ws(&malformed.to_string()))).error_code,
            code
        );
    }
    for field in [
        "asset_id",
        "market",
        "timestamp",
        "old_tick_size",
        "new_tick_size",
    ] {
        let mut missing: Value = serde_json::from_str(TICK_SIZE).unwrap();
        missing.as_object_mut().unwrap().remove(field);
        assert_eq!(
            reject(normalize(&ws(&missing.to_string()))).error_code,
            "missing_required_field"
        );
    }
    assert_eq!(
        reject(normalize(&ws(r#"{"event_type":"future_state"}"#))).error_code,
        "unsupported_message_type"
    );

    let best = json!({
        "event_type":"best_bid_ask", "market":format!("0x{}", "a".repeat(64)),
        "asset_id":"1", "best_bid":"0.40", "best_ask":"0.60",
        "spread":"0.20", "timestamp":"1788532355000"
    });
    assert_eq!(
        reject(normalize(&ws(&best.to_string()))).error_code,
        "unsupported_best_bid_ask"
    );

    let new_market = json!({
        "event_type":"new_market", "id":"event-1", "question":"Will it happen?",
        "market":format!("0x{}", "b".repeat(64)), "slug":"will-it-happen",
        "assets_ids":["1", "2"], "outcomes":["Yes", "No"],
        "timestamp":"1788532356000"
    });
    assert_eq!(
        reject(normalize(&ws(&new_market.to_string()))).error_code,
        "unsupported_new_market"
    );

    let resolved = json!({
        "event_type":"market_resolved", "id":"event-1",
        "market":format!("0x{}", "b".repeat(64)), "assets_ids":["1", "2"],
        "winning_asset_id":"1", "winning_outcome":"Yes",
        "timestamp":"1788532357000"
    });
    assert_eq!(
        reject(normalize(&ws(&resolved.to_string()))).error_code,
        "unsupported_market_resolved"
    );
}

#[test]
fn ignored_batch_members_do_not_hide_events_or_later_errors() {
    let book: Value = serde_json::from_str(BOOK).unwrap();
    let tick: Value = serde_json::from_str(TICK_SIZE).unwrap();
    let delta: Value = serde_json::from_str(PRICE_CHANGE).unwrap();

    let book_then_tick = events(normalize(&ws(&json!([book, tick]).to_string())));
    assert_eq!(book_then_tick.len(), 1);
    assert!(matches!(
        book_then_tick[0],
        SegmentEvent::Book(BookEvent::Full(_))
    ));

    let tick: Value = serde_json::from_str(TICK_SIZE).unwrap();
    let tick_then_delta = events(normalize(&ws(&json!([tick, delta]).to_string())));
    assert_eq!(tick_then_delta.len(), 2);
    assert!(
        tick_then_delta
            .iter()
            .all(|event| matches!(event, SegmentEvent::Book(BookEvent::Delta(_))))
    );

    let book: Value = serde_json::from_str(BOOK).unwrap();
    let tick: Value = serde_json::from_str(TICK_SIZE).unwrap();
    let delta: Value = serde_json::from_str(PRICE_CHANGE).unwrap();
    let around_ignore = events(normalize(&ws(&json!([book, tick, delta]).to_string())));
    assert_eq!(around_ignore.len(), 3);
    assert!(matches!(
        around_ignore[0],
        SegmentEvent::Book(BookEvent::Full(_))
    ));
    assert!(
        around_ignore[1..]
            .iter()
            .all(|event| matches!(event, SegmentEvent::Book(BookEvent::Delta(_))))
    );

    let tick: Value = serde_json::from_str(TICK_SIZE).unwrap();
    let unknown = json!({"event_type":"future_state"});
    assert_eq!(
        reject(normalize(&ws(&json!([tick, unknown]).to_string()))).error_code,
        "unsupported_message_type"
    );
    let tick: Value = serde_json::from_str(TICK_SIZE).unwrap();
    let unknown = json!({"event_type":"future_state"});
    assert_eq!(
        reject(normalize(&ws(&json!([unknown, tick]).to_string()))).error_code,
        "unsupported_message_type"
    );

    let first: Value = serde_json::from_str(TICK_SIZE).unwrap();
    let second: Value = serde_json::from_str(TICK_SIZE).unwrap();
    assert_eq!(
        normalize(&ws(&json!([first, second]).to_string())),
        Normalization::Ignored {
            reason_code: "tick_size_change".to_owned()
        }
    );

    let valid: Value = serde_json::from_str(TICK_SIZE).unwrap();
    let mut malformed: Value = serde_json::from_str(TICK_SIZE).unwrap();
    malformed["new_tick_size"] = json!("0.00001");
    assert_eq!(
        reject(normalize(&ws(&json!([valid, malformed]).to_string()))).error_code,
        "inexact_price"
    );
}

#[test]
fn malformed_child_rejects_the_whole_delivery_without_partial_acceptance() {
    let valid: Value = serde_json::from_str(BOOK).unwrap();
    let mut invalid: Value = serde_json::from_str(PRICE_CHANGE).unwrap();
    invalid["price_changes"][0]["size"] = json!("bad");
    let rejection = reject(normalize(&ws(&json!([valid, invalid]).to_string())));
    assert_eq!(rejection.error_code, "invalid_quantity");
    assert!(rejection.instrument_hint.is_none());
    assert!(matches!(rejection.impact, FaultImpact::UnattributedLane(_)));
}

#[test]
fn malformed_nested_price_change_batch_has_lane_wide_impact() {
    let mut invalid: Value = serde_json::from_str(PRICE_CHANGE).unwrap();
    invalid["price_changes"][1]["size"] = json!("bad");
    let rejection = reject(normalize(&ws(&invalid.to_string())));
    assert_eq!(rejection.error_code, "invalid_quantity");
    assert!(rejection.instrument_hint.is_none());
    assert!(matches!(rejection.impact, FaultImpact::UnattributedLane(_)));
}

#[test]
fn heartbeat_and_process_lifecycle_are_intentional_or_typed() {
    assert_eq!(
        normalize(&ws("PONG")),
        Normalization::Ignored {
            reason_code: "application_heartbeat".to_owned()
        }
    );
    let opened = json!({
        "event":"connection_opened","target_digest":"digest","target_count":1,
        "asset_ids":["5615282760875985231868508008056959876238536896643315063916840237042205273721"],
        "targets_path":"targets.json","target_metadata_digest":"metadata",
        "target_metadata_path":"run.json","delivers_deltas":true,
        "fsync_interval_seconds":1.0,"repaired_bytes_on_start":0,
        "clock_scope":{"lane":"polymarket","clock":"monotonic","scope":"boot","scope_id":"id","comparable_across_processes":true,"platform":"linux"},
        "url":"wss://example.invalid"
    }).to_string();
    let normalized = events(normalize(&source(
        &opened,
        "process",
        Value::Null,
        "control",
    )));
    let SegmentEvent::Control(replay_domain::ControlEvent::ConnectionOpened {
        instruments,
        delivers_deltas,
        ..
    }) = &normalized[0]
    else {
        panic!("expected connection opened")
    };
    assert_eq!(instruments.len(), 1);
    assert!(*delivers_deltas);
}

#[test]
fn lane_controls_end_only_the_books_they_name() {
    let control = |value: Value| {
        normalize(&source(
            &value.to_string(),
            "process",
            Value::Null,
            "control",
        ))
    };
    let SegmentEvent::Control(replay_domain::ControlEvent::BooksEnded { instruments, .. }) =
        &events(control(
            json!({"event":"books_ended","asset_ids":["12","7"]}),
        ))[0]
    else {
        panic!("expected ended books")
    };
    let names: Vec<_> = instruments.iter().map(|value| value.as_str()).collect();
    assert_eq!(names, ["polymarket:12", "polymarket:7"]);
    for value in [
        json!({"event":"subscription_sent","socket":1,"target_digest":"b","target_count":2}),
        json!({"event":"socket_opened","socket":1,"sockets":2,"target_digest":"b"}),
    ] {
        assert!(matches!(control(value), Normalization::Ignored { .. }));
    }
}

#[test]
fn child_records_retain_complete_phase_zero_provenance_and_addresses() {
    let source = ws(PRICE_CHANGE.trim());
    let normalized = events(normalize(&source));
    for (index, event) in normalized.into_iter().enumerate() {
        let record = segment_record(&source, u32::try_from(index).unwrap(), event).unwrap();
        let header = record.header();
        assert_eq!(header.address().canonical_seq(), 17);
        assert_eq!(header.address().lane().as_str(), "polymarket");
        assert_eq!(header.address().delivery_index(), 41);
        assert_eq!(header.address().event_index(), index as u32);
        assert_eq!(header.visible_tie_group(), Some(4));
        assert_eq!(header.record_id(), "pm-epoch-41");
        assert_eq!(header.provenance().source_line_number(), 6);
        assert_eq!(
            header.provenance().source_segment_sha256(),
            &source.source_segment_sha256
        );
        assert_eq!(header.provenance().content_hash(), &source.content_hash);
    }
}
