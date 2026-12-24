use crate::kalshi::{Config, Kalshi, NORMALIZER_BUNDLE_ID, PARSER_VERSION};
use canonical_normalizer::{Normalization, Normalize, Normalizer, segment_record};
use indexer_finalize::{ContinuityVerdict, EventAddress, JoinedCanonicalRecord};
use indexer_types::{ContentHash, Sha256};
use replay_domain::{BookEvent, ContractOrientation, LevelChange, SegmentEvent, Side};
use serde_json::{Value, json};

const SNAPSHOT: &str = include_str!("fixtures/kalshi/orderbook_snapshot.json");
const DELTA: &str = include_str!("fixtures/kalshi/orderbook_delta.json");
const TRADE: &str = include_str!("fixtures/kalshi/trade.json");
const TICKER: &str = include_str!("fixtures/kalshi/ticker.json");

fn source(payload: &str, stream: &str, cursor: Value) -> JoinedCanonicalRecord {
    let envelope = format!(
        "{}\n",
        json!({
            "envelope_version": 2,
            "delivery_index": 41,
            "record_id": "kx-epoch-41",
            "visible_ns": 700,
            "monotonic_ns": 600,
            "venue": "kalshi",
            "stream": stream,
            "connection_epoch": "epoch",
            "local_counter": 9,
            "source_cursor": cursor,
            "kind": if stream == "process" { "control" } else { "venue_frame" },
            "raw_payload": payload,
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
            lane_id: "kalshi".to_owned(),
            delivery_index: 41,
        },
        record_id: "kx-epoch-41".to_owned(),
        source_segment_sha256: Sha256::digest(b"source-segment"),
        source_line_number: 6,
        content_hash: Sha256::from_bytes(*ContentHash::hash(payload.as_bytes()).as_bytes()),
        continuity: ContinuityVerdict::Continuous,
    }
}

fn sequenced(payload: &str, stream: &str, seq: u64) -> JoinedCanonicalRecord {
    source(
        payload,
        stream,
        json!({"type":"update_range","first":seq,"last":seq,"previous_last":seq-1}),
    )
}

fn normalize(source: &JoinedCanonicalRecord) -> Normalization {
    Normalizer::new(Kalshi::default())
        .unwrap()
        .normalize(source)
        .unwrap()
}

fn events(value: Normalization) -> Vec<SegmentEvent> {
    match value {
        Normalization::Events(events) => events,
        other => panic!("expected events, got {other:?}"),
    }
}

fn reject_code(value: Normalization) -> String {
    match value {
        Normalization::Reject(reject) => reject.error_code,
        other => panic!("expected reject, got {other:?}"),
    }
}

#[test]
fn sending_timestamp_does_not_reject_an_otherwise_valid_book_delivery() {
    let mut payload: Value = serde_json::from_str(DELTA).unwrap();
    payload["sending_ts_ms"] = json!(1669149841007_u64);
    let normalized = normalize(&sequenced(&payload.to_string(), "public_book", 3));
    assert!(
        matches!(&normalized, Normalization::Events(children) if children.len() == 1),
        "sending_ts_ms must preserve the book delta; got {normalized:?}"
    );
}

#[test]
fn book_clock_is_accepted_on_deltas_and_every_snapshot_family() {
    // Observed on the live feed from 2026-12-18: `msg.clock`, a nonnegative
    // integer, on every orderbook_delta and orderbook_snapshot.
    let mut delta: Value = serde_json::from_str(DELTA).unwrap();
    delta["msg"]["clock"] = json!(143209377893_u64);
    assert_eq!(
        events(normalize(&sequenced(&delta.to_string(), "public_book", 3))).len(),
        1
    );
    let mut fixed: Value = serde_json::from_str(SNAPSHOT).unwrap();
    fixed["msg"]["clock"] = json!(143209376301_u64);
    let legacy = json!({"type":"orderbook_snapshot","sid":2,"seq":2,
        "msg":{"market_ticker":"KX-L","market_id":"id","yes":[[51,1]],"clock":0}});
    let empty = json!({"type":"orderbook_snapshot","sid":2,"seq":2,
        "msg":{"market_ticker":"KX-EMPTY","market_id":"id","clock":143209376333_u64}});
    for snapshot in [fixed, legacy, empty] {
        assert_eq!(
            events(normalize(&sequenced(
                &snapshot.to_string(),
                "public_book",
                2
            )))
            .len(),
            2,
            "{snapshot}"
        );
    }
}

#[test]
fn book_clock_is_strictly_typed() {
    for invalid in [json!(-1), json!("1"), json!(1.5), Value::Null] {
        let mut delta: Value = serde_json::from_str(DELTA).unwrap();
        delta["msg"]["clock"] = invalid.clone();
        assert_eq!(
            reject_code(normalize(&sequenced(&delta.to_string(), "public_book", 3))),
            "invalid_clock"
        );
        let mut snapshot: Value = serde_json::from_str(SNAPSHOT).unwrap();
        snapshot["msg"]["clock"] = invalid;
        assert_eq!(
            reject_code(normalize(&sequenced(
                &snapshot.to_string(),
                "public_book",
                2
            ))),
            "invalid_clock"
        );
    }
}

#[test]
fn sending_timestamp_is_accepted_on_every_supported_venue_message_type() {
    for (payload, stream, seq) in [
        (SNAPSHOT, "public_book", Some(2)),
        (DELTA, "public_book", Some(3)),
        (TRADE, "public_trade", Some(2)),
        (TICKER, "public_quote", None),
        (
            r#"{"id":1,"type":"subscribed","msg":{"channel":"trade","sid":2}}"#,
            "public_book",
            None,
        ),
        (
            r#"{"id":2,"sid":2,"seq":4,"type":"unsubscribed"}"#,
            "public_book",
            Some(4),
        ),
        (
            r#"{"id":2,"type":"ok","msg":{"market_tickers":["A"]}}"#,
            "public_book",
            None,
        ),
        (
            r#"{"id":2,"type":"error","msg":{"code":27,"msg":"slow down"}}"#,
            "public_book",
            None,
        ),
    ] {
        let input = |payload: &str| {
            if let Some(seq) = seq {
                sequenced(payload, stream, seq)
            } else {
                source(payload, stream, json!({"type":"unsequenced","counter":9}))
            }
        };
        let original = normalize(&input(payload));
        let mut value: Value = serde_json::from_str(payload).unwrap();
        value["sending_ts_ms"] = json!(1669149841007_u64);
        let updated = normalize(&input(&value.to_string()));
        match (&original, &updated) {
            (Normalization::Events(a), Normalization::Events(b)) => assert_eq!(a.len(), b.len()),
            (Normalization::Ignored { .. }, Normalization::Ignored { .. }) => {
                assert_eq!(original, updated)
            }
            _ => panic!("unexpected sending timestamp result: {updated:?}"),
        }
        value["sending_ts_ms"] = json!("1669149841007");
        assert_eq!(
            reject_code(normalize(&input(&value.to_string()))),
            "invalid_source_time"
        );
    }
}

#[test]
fn delta_times_are_exact_and_optional_times_do_not_change_operations() {
    use replay_domain::{EventKind, Resolution};
    for (ts, ms, ns, resolution) in [
        (
            "2022-11-22T20:44:01.123456Z",
            1669149841123_u64,
            1669149841123456000_u64,
            Resolution::Microsecond,
        ),
        (
            "2022-11-22T20:44:01.123Z",
            1669149841123,
            1669149841123000000,
            Resolution::Millisecond,
        ),
        (
            "2022-11-22T20:44:01.12Z",
            1669149841120,
            1669149841120000000,
            Resolution::Millisecond,
        ),
        (
            "2022-11-22T20:44:01Z",
            1669149841000,
            1669149841000000000,
            Resolution::Millisecond,
        ),
        (
            "2022-11-22T22:44:01.123456+02:00",
            1669149841123,
            1669149841123456000,
            Resolution::Microsecond,
        ),
    ] {
        let mut payload: Value = serde_json::from_str(DELTA).unwrap();
        payload["msg"]["ts"] = json!(ts);
        payload["msg"]["ts_ms"] = json!(ms);
        let children = events(normalize(&sequenced(
            &payload.to_string(),
            "public_book",
            3,
        )));
        let SegmentEvent::Book(BookEvent::Delta(delta)) = &children[0] else {
            panic!()
        };
        let time = delta.venue_time().unwrap();
        assert_eq!(time.event_ns(), Some(ns));
        assert_eq!(time.event_resolution(), Some(resolution));
        assert_eq!(time.event_kind(), Some(EventKind::ExchangeEvent));
        assert_eq!(time.sent_ns(), None);
    }
    let mut payload: Value = serde_json::from_str(DELTA).unwrap();
    payload["msg"].as_object_mut().unwrap().remove("ts");
    let children = events(normalize(&sequenced(
        &payload.to_string(),
        "public_book",
        3,
    )));
    let SegmentEvent::Book(BookEvent::Delta(delta)) = &children[0] else {
        panic!()
    };
    assert_eq!(
        delta.venue_time().unwrap().event_ns(),
        Some(1669149841000000000)
    );
    assert_eq!(
        delta.venue_time().unwrap().event_resolution(),
        Some(Resolution::Millisecond)
    );
    payload["msg"].as_object_mut().unwrap().remove("ts_ms");
    let children = events(normalize(&sequenced(
        &payload.to_string(),
        "public_book",
        3,
    )));
    let SegmentEvent::Book(BookEvent::Delta(delta)) = &children[0] else {
        panic!()
    };
    assert_eq!(delta.venue_time(), None);
}

#[test]
fn snapshot_children_share_send_time_and_trade_has_exchange_event_time() {
    use replay_domain::{EventKind, Resolution};
    let mut snapshot: Value = serde_json::from_str(SNAPSHOT).unwrap();
    snapshot["sending_ts_ms"] = json!(1669149841007_u64);
    let children = events(normalize(&sequenced(
        &snapshot.to_string(),
        "public_book",
        2,
    )));
    assert_eq!(children.len(), 2);
    for child in children {
        let SegmentEvent::Book(BookEvent::Full(book)) = child else {
            panic!()
        };
        let time = book.venue_time().unwrap();
        assert_eq!(time.event_ns(), None);
        assert_eq!(time.event_kind(), None);
        assert_eq!(time.event_resolution(), None);
        assert_eq!(time.sent_ns(), Some(1669149841007000000));
    }
    let children = events(normalize(&sequenced(TRADE, "public_trade", 2)));
    let SegmentEvent::Trade(trade) = &children[0] else {
        panic!()
    };
    let time = trade.venue_time().unwrap();
    assert_eq!(time.event_ns(), Some(1669149841000000000));
    assert_eq!(time.event_resolution(), Some(Resolution::Millisecond));
    assert_eq!(time.event_kind(), Some(EventKind::ExchangeEvent));
}

#[test]
fn inconsistent_times_retain_the_exact_book_or_trade_interpretation() {
    for (payload, stream, seq) in [(DELTA, "public_book", 3), (TRADE, "public_trade", 2)] {
        let mut value: Value = serde_json::from_str(payload).unwrap();
        let original = events(normalize(&sequenced(payload, stream, seq)));
        value["msg"]["ts_ms"] = json!(1669149842000_u64);
        value["sending_ts_ms"] = json!(1669149842010_u64);
        let changed = events(normalize(&sequenced(&value.to_string(), stream, seq)));
        assert_eq!(changed.len(), original.len());
        for (before, after) in original.into_iter().zip(changed) {
            let (before, after, time) = match (before, after) {
                (
                    SegmentEvent::Book(BookEvent::Delta(a)),
                    SegmentEvent::Book(BookEvent::Delta(b)),
                ) => {
                    let time = b.venue_time().unwrap();
                    (
                        serde_json::to_value(a.with_venue_time(None)).unwrap(),
                        serde_json::to_value(b.with_venue_time(None)).unwrap(),
                        time,
                    )
                }
                (SegmentEvent::Trade(a), SegmentEvent::Trade(b)) => {
                    let time = b.venue_time().unwrap();
                    (
                        serde_json::to_value(a.with_venue_time(None)).unwrap(),
                        serde_json::to_value(b.with_venue_time(None)).unwrap(),
                        time,
                    )
                }
                _ => panic!(),
            };
            assert_eq!(before, after);
            assert_eq!(time.event_ns(), None);
            assert_eq!(time.sent_ns(), Some(1669149842010000000));
        }
    }
}

fn canonical_event_hashes(payload: &str, stream: &str, seq: u64) -> Vec<String> {
    let source = sequenced(payload, stream, seq);
    events(normalize(&source))
        .into_iter()
        .enumerate()
        .map(|(index, event)| {
            let record = segment_record(&source, index as u32, event).unwrap();
            let json = record.to_canonical_json();
            // The pinned replay read's single-pass decode yields the same record.
            assert_eq!(
                replay_domain::SegmentRecord::from_json(&json),
                replay_domain::SegmentRecord::from_canonical_json(&json)
            );
            assert_eq!(
                replay_domain::SegmentRecord::from_json(&json).unwrap(),
                record
            );
            Sha256::digest(&crate::schema3_projection(&record)).as_hex()
        })
        .collect()
}

#[test]
fn canonical_segment_records_preserve_existing_wire_output() {
    // Native schema-3 bytes frozen on the original Polymarket branch. Its
    // inherited SHA-1 domain addition changed the schema, not Kalshi events.
    let modern = json!({"type":"orderbook_snapshot","sid":1,"seq":1,"msg":{"market_ticker":"KX-EQUIV","yes_dollars_fp":[["0.5100","300.00"]],"no_dollars_fp":[["0.4800","120.00"]]}}).to_string();
    let legacy = json!({"type":"orderbook_snapshot","sid":1,"seq":1,"msg":{"market_ticker":"KX-EQUIV","yes":[[51,300]],"no":[[48,120]]}}).to_string();
    assert_eq!(
        events(normalize(&sequenced(&modern, "public_book", 1))),
        events(normalize(&sequenced(&legacy, "public_book", 1)))
    );
    for (payload, stream, seq, expected) in [
        (
            modern.as_str(),
            "public_book",
            1,
            &[
                "396d489901837103620a3a82f0934eb8e7895b52d5e1892bebb79c781eb66398",
                "13628abdf1fa99163021f0f09275a3618256942d6962f0e88c9b8ff31fe0f648",
            ][..],
        ),
        (
            legacy.as_str(),
            "public_book",
            1,
            &[
                "0c7e34c8379096335587b004ace5fb41d0024b8fbd9c09accd18d2794802521b",
                "82d5eaf0797824dd5c279c73729436d36281fbad59bc9e6f4e13e1c7a5840506",
            ][..],
        ),
        (
            DELTA.trim(),
            "public_book",
            3,
            &["7e9e27578af8be628be21f8367b465c8cd2b3be46c63be6594591aaab22d77d1"],
        ),
        (
            TRADE.trim(),
            "public_trade",
            2,
            &["e5170692476557e7529fd838566348ea48739057105b9dad619658c2e722070b"],
        ),
    ] {
        assert_eq!(canonical_event_hashes(payload, stream, seq), expected);
    }
}

#[test]
fn multiply_invalid_messages_preserve_reject_precedence() {
    let mut mixed_bad_ticker: Value = serde_json::from_str(SNAPSHOT).unwrap();
    mixed_bad_ticker["msg"]["yes"] = json!([[51, 1]]);
    mixed_bad_ticker["msg"]["market_ticker"] = json!("");

    let mut snapshot_bad_ticker: Value = serde_json::from_str(SNAPSHOT).unwrap();
    snapshot_bad_ticker["msg"]["market_ticker"] = json!("");
    snapshot_bad_ticker["msg"]["future"] = json!(true);

    let mut delta_unknown: Value = serde_json::from_str(DELTA).unwrap();
    delta_unknown["msg"]["market_ticker"] = json!("");
    delta_unknown["msg"]["future"] = json!(true);

    let mut trade_unknown: Value = serde_json::from_str(TRADE).unwrap();
    trade_unknown["msg"]["market_ticker"] = json!("");
    trade_unknown["msg"]["future"] = json!(true);

    let mut no_before_block: Value = serde_json::from_str(TRADE).unwrap();
    no_before_block["msg"]["no_price_dollars"] = json!("bad");
    no_before_block["msg"]["is_block_trade"] = json!(0);

    let mut block_before_time: Value = serde_json::from_str(TRADE).unwrap();
    block_before_time["msg"]["is_block_trade"] = json!(0);
    block_before_time["msg"]["ts"] = json!(0);

    let mut direction_before_yes: Value = serde_json::from_str(TRADE).unwrap();
    direction_before_yes["msg"]["taker_side"] = json!("yes");
    direction_before_yes["msg"]["yes_price_dollars"] = json!("bad");

    let mut duplicate_before_bad_no: Value = serde_json::from_str(SNAPSHOT).unwrap();
    duplicate_before_bad_no["msg"]["yes_dollars_fp"] =
        json!([["0.0800", "1.00"], ["0.0800", "2.00"]]);
    duplicate_before_bad_no["msg"]["no_dollars_fp"] = json!([[]]);

    let cases = [
        (
            mixed_bad_ticker,
            "public_book",
            2,
            "mixed_snapshot_schema",
            None,
        ),
        (
            snapshot_bad_ticker,
            "public_book",
            2,
            "invalid_market_ticker",
            None,
        ),
        (delta_unknown, "public_book", 3, "unknown_field", None),
        (trade_unknown, "public_trade", 2, "unknown_field", None),
        (
            no_before_block,
            "public_trade",
            2,
            "invalid_price",
            Some("kalshi:HIGHNY-22DEC23-B53.5"),
        ),
        (
            block_before_time,
            "public_trade",
            2,
            "invalid_block_trade",
            None,
        ),
        (
            direction_before_yes,
            "public_trade",
            2,
            "inconsistent_trade_direction",
            Some("kalshi:HIGHNY-22DEC23-B53.5"),
        ),
        (
            duplicate_before_bad_no,
            "public_book",
            2,
            "invalid_snapshot_level",
            Some("kalshi:FED-23DEC-T3.00"),
        ),
    ];
    for (payload, stream, seq, expected_code, expected_instrument) in cases {
        let Normalization::Reject(reject) =
            normalize(&sequenced(&payload.to_string(), stream, seq))
        else {
            panic!("expected reject for {expected_code}")
        };
        assert_eq!(reject.error_code, expected_code);
        assert_eq!(
            reject.instrument_hint.as_ref().map(|value| value.as_str()),
            expected_instrument,
            "instrument hint for {expected_code}"
        );
    }
}

#[test]
fn descriptor_is_versioned_and_config_changes_identity() {
    let default = Normalizer::new(Kalshi::default()).unwrap();
    assert_eq!(PARSER_VERSION, 8);
    let default_config = serde_json::to_vec(&json!({
        "schema_version": 2,
        "variables": {
            "price_scale": {"type":"unsigned", "value":4},
            "quantity_scale": {"type":"unsigned", "value":2}
        }
    }))
    .unwrap();
    assert_eq!(
        default.descriptor().config_sha256,
        Sha256::digest(&default_config)
    );
    assert_eq!(
        default.descriptor().bundle_sha256,
        Sha256::digest(NORMALIZER_BUNDLE_ID.as_bytes())
    );
    assert_eq!(
        default.descriptor().config_sha256,
        Sha256::digest(&default_config)
    );
    for changed_config in [
        Config {
            price_scale: replay_domain::DecimalScale::new(3).unwrap(),
            ..Config::default()
        },
        Config {
            quantity_scale: replay_domain::DecimalScale::new(3).unwrap(),
            ..Config::default()
        },
    ] {
        assert_ne!(
            Normalizer::new(Kalshi::from(changed_config))
                .unwrap()
                .descriptor()
                .config_sha256,
            default.descriptor().config_sha256
        );
    }
}

#[test]
fn authoritative_snapshot_is_two_explicit_sorted_bid_books() {
    let normalized = events(normalize(&sequenced(SNAPSHOT.trim(), "public_book", 2)));
    assert_eq!(normalized.len(), 2);
    let books = normalized
        .iter()
        .map(|event| match event {
            SegmentEvent::Book(BookEvent::Full(book)) => book,
            _ => panic!("expected full book"),
        })
        .collect::<Vec<_>>();
    assert_eq!(books[0].orientation(), ContractOrientation::Outcome);
    assert_eq!(books[1].orientation(), ContractOrientation::Complement);
    assert_eq!(books[0].instrument(), books[1].instrument());
    assert_ne!(books[0].book_key(), books[1].book_key());
    let keyed: std::collections::HashMap<_, _> = books
        .iter()
        .map(|book| (book.book_key(), book.bids()[0].price().atoms()))
        .collect();
    assert_eq!(keyed.len(), 2);
    assert_eq!(keyed[&books[0].book_key()], 2200);
    assert_eq!(keyed[&books[1].book_key()], 5600);
    assert!(books.iter().all(|book| book.asks().is_empty()));
    assert_eq!(
        books[0]
            .bids()
            .iter()
            .map(|level| (level.price().atoms(), level.quantity().atoms()))
            .collect::<Vec<_>>(),
        [(2200, 33_300), (800, 30_000)]
    );
    assert_eq!(
        books[1]
            .bids()
            .iter()
            .map(|level| level.price().atoms())
            .collect::<Vec<_>>(),
        [5600, 5400]
    );
}

#[test]
fn retained_integer_snapshot_schema_rescales_exactly() {
    let payload = json!({
        "type":"orderbook_snapshot","sid":1,"seq":1,
        "msg":{"market_ticker":"KX-TEST","yes":[[51,300]],"no":[[48,120]]}
    })
    .to_string();
    let normalized = events(normalize(&sequenced(&payload, "public_book", 1)));
    let SegmentEvent::Book(BookEvent::Full(yes)) = &normalized[0] else {
        panic!("expected full book")
    };
    assert_eq!(yes.bids()[0].price().atoms(), 5100);
    assert_eq!(yes.bids()[0].quantity().atoms(), 30_000);
}

#[test]
fn relative_delta_is_typed_without_requiring_initialized_state() {
    let normalized = events(normalize(&sequenced(DELTA.trim(), "public_book", 3)));
    let SegmentEvent::Book(BookEvent::Delta(delta)) = &normalized[0] else {
        panic!("expected delta")
    };
    assert_eq!(delta.orientation(), ContractOrientation::Outcome);
    assert_eq!(delta.side(), Side::Bid);
    assert_eq!(delta.price().atoms(), 9600);
    let LevelChange::Decrease(quantity) = delta.change() else {
        panic!("expected decreasing level change")
    };
    assert_eq!(quantity.atoms(), 5400);
}

#[test]
fn delta_sign_is_consumed_once_and_magnitude_stays_positive() {
    let with_delta = |delta: &str| {
        let mut payload: Value = serde_json::from_str(DELTA).unwrap();
        payload["msg"]["delta_fp"] = json!(delta);
        payload.to_string()
    };

    let increased = events(normalize(&sequenced(
        &with_delta("92233720368547758.07"),
        "public_book",
        3,
    )));
    let SegmentEvent::Book(BookEvent::Delta(delta)) = &increased[0] else {
        panic!("expected delta")
    };
    let LevelChange::Increase(quantity) = delta.change() else {
        panic!("expected increasing level change")
    };
    assert_eq!(quantity.atoms(), i64::MAX as u64);

    for (lexeme, code) in [
        ("0.00", "zero_relative_delta"),
        ("-0.00", "zero_relative_delta"),
        ("+1.00", "invalid_quantity"),
        ("1e2", "invalid_quantity"),
        (" 1.00", "invalid_quantity"),
        ("1.001", "inexact_quantity"),
        ("92233720368547758.08", "quantity_overflow"),
        ("-92233720368547758.08", "quantity_overflow"),
    ] {
        assert_eq!(
            reject_code(normalize(
                &sequenced(&with_delta(lexeme), "public_book", 3,)
            )),
            code,
            "unexpected classification for {lexeme:?}"
        );
    }
}

#[test]
fn trade_uses_exact_yes_price_and_validated_direction() {
    let normalized = events(normalize(&sequenced(TRADE.trim(), "public_trade", 2)));
    let SegmentEvent::Trade(trade) = &normalized[0] else {
        panic!("expected trade")
    };
    assert_eq!(trade.orientation(), ContractOrientation::Outcome);
    assert_eq!(trade.price().atoms(), 3600);
    assert_eq!(trade.quantity().atoms(), 13_600);
    assert_eq!(trade.aggressor(), Some(Side::Ask));
}

#[test]
fn historical_trade_without_block_flag_is_unknown_not_false() {
    let mut trade: Value = serde_json::from_str(TRADE).unwrap();
    trade["msg"]
        .as_object_mut()
        .unwrap()
        .remove("is_block_trade");
    assert_eq!(
        events(normalize(&sequenced(&trade.to_string(), "public_trade", 2))).len(),
        1
    );

    trade["msg"]["is_block_trade"] = json!(0);
    assert_eq!(
        reject_code(normalize(&sequenced(&trade.to_string(), "public_trade", 2))),
        "invalid_block_trade"
    );
}

#[test]
fn timestamps_ids_and_counts_reject_negative_or_zero_where_required() {
    let mut trade: Value = serde_json::from_str(TRADE).unwrap();
    for (field, value) in [("ts", json!(-1)), ("ts_ms", json!(0))] {
        let original = trade["msg"][field].clone();
        trade["msg"][field] = value;
        assert_eq!(
            reject_code(normalize(&sequenced(&trade.to_string(), "public_trade", 2))),
            "invalid_source_time"
        );
        trade["msg"][field] = original;
    }

    let mut ticker: Value = serde_json::from_str(TICKER).unwrap();
    ticker["msg"]["dollar_volume"] = json!(-1);
    assert_eq!(
        reject_code(normalize(&source(
            &ticker.to_string(),
            "public_quote",
            json!({"type":"unsequenced","counter":9}),
        ))),
        "invalid_ticker_integer"
    );
}

#[test]
fn snapshot_schema_families_are_explicit_and_empty_current_snapshot_is_valid() {
    let empty = json!({
        "type":"orderbook_snapshot","sid":1,"seq":1,
        "msg":{"market_ticker":"KX-EMPTY","market_id":"id"}
    });
    let normalized = events(normalize(&sequenced(&empty.to_string(), "public_book", 1)));
    assert_eq!(normalized.len(), 2);

    let mut mixed: Value = serde_json::from_str(SNAPSHOT).unwrap();
    mixed["msg"]["yes"] = json!([[51, 1]]);
    assert_eq!(
        reject_code(normalize(&sequenced(&mixed.to_string(), "public_book", 2))),
        "mixed_snapshot_schema"
    );
}

fn full_books(normalized: &[SegmentEvent]) -> Vec<&replay_domain::FullBook> {
    normalized
        .iter()
        .map(|event| match event {
            SegmentEvent::Book(BookEvent::Full(book)) => book,
            other => panic!("expected full book, got {other:?}"),
        })
        .collect()
}

fn bid_levels(book: &replay_domain::FullBook) -> Vec<(i64, u64)> {
    book.bids()
        .iter()
        .map(|level| (level.price().atoms(), level.quantity().atoms()))
        .collect()
}

#[test]
fn empty_book_snapshot_with_empty_market_id_is_two_empty_full_books() {
    // Live shape: a snapshot of a book with no resting orders carries no level
    // arrays and an empty `market_id`. It is a valid empty book, not a fault.
    let payload = r#"{"type":"orderbook_snapshot","sid":1,"seq":7,"msg":{"market_ticker":"KX-EMPTY","market_id":""}}"#;
    let normalized = events(normalize(&sequenced(payload, "public_book", 7)));
    let books = full_books(&normalized);
    assert_eq!(books.len(), 2);
    assert_eq!(books[0].orientation(), ContractOrientation::Outcome);
    assert_eq!(books[1].orientation(), ContractOrientation::Complement);
    for book in books {
        assert_eq!(book.instrument().as_str(), "kalshi:KX-EMPTY");
        assert!(book.bids().is_empty());
        assert!(book.asks().is_empty());
    }
}

#[test]
fn get_snapshot_reply_echoing_command_id_is_an_ordinary_snapshot() {
    // Live shape: a snapshot answering a command echoes that command's `id` at
    // the top level, alongside an empty `market_id`, for every level family.
    let msgs = [
        json!({"market_ticker":"KX-ID","market_id":""}),
        json!({"market_ticker":"KX-ID","market_id":"",
               "yes_dollars_fp":[["0.0800","300.00"],["0.2200","333.00"]],
               "no_dollars_fp":[["0.5600","146.00"]]}),
        json!({"market_ticker":"KX-ID","market_id":"",
               "yes_dollars_fp":[["0.2200","333.00"]]}),
        json!({"market_ticker":"KX-ID","market_id":"",
               "no_dollars_fp":[["0.5600","146.00"]]}),
    ];
    type Ladder = &'static [(i64, u64)];
    let expected: [(Ladder, Ladder); 4] = [
        (&[], &[]),
        (&[(2200, 33_300), (800, 30_000)], &[(5600, 14_600)]),
        (&[(2200, 33_300)], &[]),
        (&[], &[(5600, 14_600)]),
    ];
    for (msg, (yes, no)) in msgs.into_iter().zip(expected) {
        let with_id = json!({
            "type":"orderbook_snapshot","id":5844,"sid":1,"seq":545008,"msg":msg
        });
        let without_id = json!({
            "type":"orderbook_snapshot","sid":1,"seq":545008,"msg":msg
        });
        let normalized = events(normalize(&sequenced(
            &with_id.to_string(),
            "public_book",
            545_008,
        )));
        let books = full_books(&normalized);
        assert_eq!(books.len(), 2, "{with_id}");
        assert_eq!(books[0].orientation(), ContractOrientation::Outcome);
        assert_eq!(books[1].orientation(), ContractOrientation::Complement);
        assert_eq!(bid_levels(books[0]), yes, "{with_id}");
        assert_eq!(bid_levels(books[1]), no, "{with_id}");
        assert!(books.iter().all(|book| book.asks().is_empty()));
        // The echoed command id carries no book meaning.
        assert_eq!(
            normalized,
            events(normalize(&sequenced(
                &without_id.to_string(),
                "public_book",
                545_008,
            )))
        );
    }
}

#[test]
fn snapshot_top_level_stays_closed_apart_from_a_valid_command_id() {
    let msg = json!({"market_ticker":"KX-ID","market_id":""});
    for (outer, code) in [
        (
            json!({"type":"orderbook_snapshot","sid":1,"seq":3,"extra":1,"msg":msg}),
            "unknown_field",
        ),
        (
            json!({"type":"orderbook_snapshot","id":1,"sid":1,"seq":3,"extra":1,"msg":msg}),
            "unknown_field",
        ),
        (
            json!({"type":"orderbook_snapshot","id":0,"sid":1,"seq":3,"msg":msg}),
            "invalid_command_id",
        ),
        (
            json!({"type":"orderbook_snapshot","id":"5844","sid":1,"seq":3,"msg":msg}),
            "invalid_command_id",
        ),
        (
            json!({"type":"orderbook_snapshot","id":null,"sid":1,"seq":3,"msg":msg}),
            "invalid_command_id",
        ),
    ] {
        assert_eq!(
            reject_code(normalize(&sequenced(&outer.to_string(), "public_book", 3))),
            code,
            "{outer}"
        );
    }
    // Only the empty string is newly accepted for `market_id`; other invalid
    // values keep their established classification.
    for market_id in [json!("bad\nid"), json!(7), Value::Null] {
        let outer = json!({
            "type":"orderbook_snapshot","sid":1,"seq":3,
            "msg":{"market_ticker":"KX-ID","market_id":market_id}
        });
        assert_eq!(
            reject_code(normalize(&sequenced(&outer.to_string(), "public_book", 3))),
            "invalid_market_id",
            "{outer}"
        );
    }
}

#[test]
fn snapshot_and_trade_quantities_are_positive_at_the_parse_boundary() {
    let mut snapshot: Value = serde_json::from_str(SNAPSHOT).unwrap();
    for (quantity, code) in [
        ("0.00", "non_positive_snapshot_quantity"),
        ("-1.00", "invalid_quantity"),
        ("92233720368547758.08", "quantity_overflow"),
    ] {
        snapshot["msg"]["yes_dollars_fp"][0][1] = json!(quantity);
        assert_eq!(
            reject_code(normalize(&sequenced(
                &snapshot.to_string(),
                "public_book",
                2,
            ))),
            code
        );
    }

    let mut trade: Value = serde_json::from_str(TRADE).unwrap();
    for (quantity, code) in [
        ("0.00", "non_positive_trade_quantity"),
        ("-1.00", "invalid_quantity"),
        ("92233720368547758.08", "quantity_overflow"),
    ] {
        trade["msg"]["count_fp"] = json!(quantity);
        assert_eq!(
            reject_code(normalize(
                &sequenced(&trade.to_string(), "public_trade", 2,)
            )),
            code
        );
    }
}

#[test]
fn ticker_is_strictly_validated_then_explicitly_ignored() {
    let ticker_source = source(
        TICKER.trim(),
        "public_quote",
        json!({"type":"unsequenced","counter":9}),
    );
    assert_eq!(
        normalize(&ticker_source),
        Normalization::Ignored {
            reason_code: "ticker_not_in_replay_domain".to_owned()
        }
    );
}

#[test]
fn venue_controls_validate_nested_values_and_sequence_edges() {
    let subscribed = r#"{"id":1,"type":"subscribed","msg":{"channel":"trade","sid":2}}"#;
    assert_eq!(
        normalize(&source(
            subscribed,
            "public_book",
            json!({"type":"unsequenced","counter":9}),
        )),
        Normalization::Ignored {
            reason_code: "venue_control_not_in_replay_domain".to_owned()
        }
    );
    let unsubscribed = r#"{"id":2,"sid":2,"seq":4,"type":"unsubscribed"}"#;
    assert_eq!(
        normalize(&sequenced(unsubscribed, "public_book", 4)),
        Normalization::Ignored {
            reason_code: "venue_control_not_in_replay_domain".to_owned()
        }
    );
    let malformed_error = r#"{"id":2,"type":"error","msg":{"code":"27","msg":"slow down"}}"#;
    assert_eq!(
        reject_code(normalize(&source(
            malformed_error,
            "public_book",
            json!({"type":"unsequenced","counter":9}),
        ))),
        "invalid_error_code"
    );
    let malformed_ok = r#"{"id":2,"type":"ok","msg":{"market_tickers":[1]}}"#;
    assert_eq!(
        reject_code(normalize(&source(
            malformed_ok,
            "public_book",
            json!({"type":"unsequenced","counter":9}),
        ))),
        "invalid_ok_msg"
    );
}

#[test]
fn arrays_flatten_in_source_order_and_empty_array_has_zero_children() {
    let snapshot: Value = serde_json::from_str(SNAPSHOT).unwrap();
    let mut delta: Value = serde_json::from_str(DELTA).unwrap();
    delta["seq"] = json!(3);
    let batch = json!([snapshot, delta]).to_string();
    let batch_source = source(
        &batch,
        "public_book",
        json!({"type":"unsequenced","counter":9}),
    );
    let normalized = events(normalize(&batch_source));
    assert_eq!(normalized.len(), 3);
    assert!(matches!(
        normalized[0],
        SegmentEvent::Book(BookEvent::Full(_))
    ));
    assert!(matches!(
        normalized[1],
        SegmentEvent::Book(BookEvent::Full(_))
    ));
    assert!(matches!(
        normalized[2],
        SegmentEvent::Book(BookEvent::Delta(_))
    ));
    assert!(
        events(normalize(&source(
            "[]",
            "public_book",
            json!({"type":"unsequenced","counter":9}),
        )))
        .is_empty()
    );
    assert_eq!(
        reject_code(normalize(&sequenced(&batch, "public_book", 2))),
        "batch_cursor_mismatch"
    );
}

#[test]
fn captured_arrays_route_children_by_type_and_reject_as_one_delivery() {
    let trade: Value = serde_json::from_str(TRADE).unwrap();
    let ticker: Value = serde_json::from_str(TICKER).unwrap();
    let batch_source = source(
        &json!([trade, ticker]).to_string(),
        "public_book",
        json!({"type":"unsequenced","counter":9}),
    );
    let normalized = events(normalize(&batch_source));
    assert_eq!(normalized.len(), 1);
    assert!(matches!(normalized[0], SegmentEvent::Trade(_)));

    let mut valid: Value = serde_json::from_str(DELTA).unwrap();
    valid["msg"]["market_ticker"] = json!("KX-A");
    let mut invalid = valid.clone();
    invalid["msg"]["market_ticker"] = json!("KX-B");
    invalid["msg"]["delta_fp"] = json!("bad");
    let rejected = normalize(&source(
        &json!([valid, invalid]).to_string(),
        "public_book",
        json!({"type":"unsequenced","counter":9}),
    ));
    let Normalization::Reject(reject) = rejected else {
        panic!("expected atomic batch reject")
    };
    assert!(matches!(
        reject.impact,
        replay_domain::FaultImpact::UnattributedLane(_)
    ));
    assert!(reject.instrument_hint.is_none());
}

#[test]
fn malformed_unicode_decimal_is_a_stable_reject_not_a_panic() {
    let mut delta: Value = serde_json::from_str(DELTA).unwrap();
    for value in ["0.000é", "1.0é"] {
        delta["msg"]["delta_fp"] = json!(value);
        assert_eq!(
            reject_code(normalize(&sequenced(&delta.to_string(), "public_book", 3))),
            "invalid_quantity"
        );
    }
}

#[test]
fn malformed_discarded_decimal_tail_persists_as_invalid_syntax() {
    let mut delta: Value = serde_json::from_str(DELTA).unwrap();
    delta["msg"]["price_dollars"] = json!("0.5000abc");
    assert_eq!(
        reject_code(normalize(&sequenced(&delta.to_string(), "public_book", 3))),
        "invalid_price"
    );
}

#[test]
fn malformed_unknown_and_ambiguous_shapes_have_stable_reject_codes() {
    let cases = [
        ("not-json", "invalid_json"),
        (r#"{"type":"future_shape"}"#, "unsupported_message_type"),
        (
            r#"{"type":"orderbook_delta","sid":1,"seq":1,"extra":0,"msg":{}}"#,
            "unknown_field",
        ),
        (
            r#"{"type":"orderbook_delta","sid":1,"seq":1,"msg":{"market_ticker":"KX-X","price_dollars":0.5,"delta_fp":"1.00","side":"yes"}}"#,
            "invalid_price",
        ),
        (
            r#"{"type":"orderbook_delta","sid":1,"seq":1,"msg":{"market_ticker":"KX-X","price_dollars":"0.50001","delta_fp":"1.00","side":"yes"}}"#,
            "inexact_price",
        ),
        (
            r#"{"type":"orderbook_delta","sid":1,"seq":1,"msg":{"market_ticker":"KX-X","price_dollars":"1.0001","delta_fp":"1.00","side":"yes"}}"#,
            "price_out_of_range",
        ),
        (
            r#"{"type":"orderbook_delta","sid":1,"seq":1,"msg":{"market_ticker":"KX-X","price_dollars":"0.5000","delta_fp":"0.00","side":"yes"}}"#,
            "zero_relative_delta",
        ),
    ];
    for (payload, expected) in cases {
        assert_eq!(
            reject_code(normalize(&sequenced(payload, "public_book", 1))),
            expected
        );
    }
    assert_eq!(
        reject_code(normalize(&sequenced(DELTA.trim(), "public_book", 4))),
        "sequence_cursor_mismatch"
    );
}

/// A lane filled by several sockets has no message sequence of its own.
#[test]
fn a_merged_lanes_frames_need_no_sequence_cursor() {
    for (payload, stream, seq) in [
        (SNAPSHOT.trim(), "public_book", 2),
        (DELTA.trim(), "public_book", 3),
        (TRADE.trim(), "public_trade", 2),
    ] {
        let merged = source(payload, stream, json!({"type":"unsequenced","counter":9}));
        assert_eq!(
            events(normalize(&merged)),
            events(normalize(&sequenced(payload, stream, seq)))
        );
    }
}

#[test]
fn lane_controls_end_only_the_books_they_name() {
    use replay_domain::{BooksEndedCause, ControlEvent};
    let control = |value: Value| normalize(&source(&value.to_string(), "process", Value::Null));
    for (value, cause) in [
        (
            json!({"event":"books_ended","asset_ids":["KX-B","KX-A"]}),
            BooksEndedCause::ConnectionLost,
        ),
        (
            json!({"event":"subscription_updated","from_digest":"a","to_digest":"b",
                   "added":["KX-C"],"removed":["KX-A","KX-B"]}),
            BooksEndedCause::Unsubscribed,
        ),
    ] {
        let SegmentEvent::Control(ControlEvent::BooksEnded {
            instruments,
            cause: found,
        }) = &events(control(value))[0]
        else {
            panic!("expected ended books")
        };
        assert_eq!(*found, cause);
        let names: Vec<_> = instruments.iter().map(|value| value.as_str()).collect();
        assert_eq!(names, ["kalshi:KX-A", "kalshi:KX-B"]);
    }
    for value in [
        json!({"event":"subscription_updated","from_digest":"a","to_digest":"b",
               "added":["KX-C"],"removed":[]}),
        json!({"event":"subscription_sent","socket":1,"target_digest":"b","target_count":2}),
        json!({"event":"socket_opened","socket":1,"sockets":2,"target_digest":"b"}),
        json!({"event":"socket_closed","socket":1,"reason":"failed","error_type":"E",
               "error":"two\nlines","seconds_open":1.5}),
        json!({"event":"socket_closed","socket":0,"reason":"time_limit","error_type":null,
               "error":null,"seconds_open":1.5}),
        json!({"event":"books_requested","socket":0,"reason":"old","asset_ids":["KX-A"]}),
        json!({"event":"socket_report","socket":0,"frames":9,"written":5,"trimmed":0,
               "repeats":4,"early":0,"holes":0}),
    ] {
        assert!(
            matches!(control(value.clone()), Normalization::Ignored { .. }),
            "{value}"
        );
    }
    for (value, code) in [
        (
            json!({"event":"books_ended","asset_ids":[]}),
            "invalid_control_asset_ids",
        ),
        (
            json!({"event":"books_ended","asset_ids":["KX-A","KX-A"]}),
            "duplicate_control_asset_id",
        ),
        (
            json!({"event":"books_ended","asset_ids":["KX-A"],"new":1}),
            "unknown_field",
        ),
        (json!({"event":"socket_opened"}), "invalid_control_field"),
    ] {
        assert_eq!(reject_code(control(value)), code);
    }
}

#[test]
fn process_lifecycle_is_typed_and_unknown_control_fields_reject() {
    let opened = json!({
        "event":"connection_opened",
        "target_count":2,
        "asset_ids":["KX-A","KX-B"],
        "delivers_deltas":true,
        "target_digest":"digest",
        "targets_path":"targets.json",
        "target_metadata_digest":"metadata",
        "target_metadata_path":"run.json",
        "fsync_interval_seconds":1.0,
        "repaired_bytes_on_start":0,
        "clock_scope":{"lane":"kalshi","clock":"monotonic","scope":"boot","scope_id":"id","comparable_across_processes":true,"platform":"linux"},
        "url":"wss://example.invalid",
        "channels":["orderbook_delta","trade"],
        "send_initial_snapshot":true,
        "verified_against_live_socket":false,
        "snapshot_sweep_seconds":30.0,
        "snapshot_max_age_seconds":600.0,
        "snapshot_request_cooldown_seconds":60.0,
        "key_id":null
    })
    .to_string();
    let opened_source = source(&opened, "process", Value::Null);
    let normalized = events(normalize(&opened_source));
    let SegmentEvent::Control(replay_domain::ControlEvent::ConnectionOpened {
        epoch,
        instruments,
        delivers_deltas,
        target_digest,
    }) = &normalized[0]
    else {
        panic!("expected connection opened")
    };
    assert_eq!(epoch, "epoch");
    assert_eq!(instruments[0].as_str(), "kalshi:KX-A");
    assert!(*delivers_deltas);
    assert_eq!(target_digest.as_deref(), Some("digest"));

    let malformed = json!({
        "event":"connection_closed","seconds_open":1,"records_this_epoch":2,"new":true
    })
    .to_string();
    assert_eq!(
        reject_code(normalize(&source(&malformed, "process", Value::Null))),
        "unknown_field"
    );
}

#[test]
fn process_control_values_are_validated_and_channels_are_open_world() {
    let valid_unknown_channel =
        json!({"id":1,"type":"subscribed","msg":{"channel":"future_channel","sid":2}});
    assert!(matches!(
        normalize(&source(
            &valid_unknown_channel.to_string(),
            "public_book",
            json!({"type":"unsequenced","counter":9}),
        )),
        Normalization::Ignored { .. }
    ));

    for payload in [
        json!({"event":"connection_closed","seconds_open":-0.1,"records_this_epoch":2}),
        json!({"event":"connection_failed","error_type":"IOError","error":"x","seconds_open":1,"frames_this_epoch":-1}),
        json!({"event":"subscription_sent","target_digest":"digest","target_count":-1}),
        json!({"event":"frame_not_utf8","bytes":0}),
        json!({"event":"orderbook_reconciliation_request","sid":1,"command_id":0,"market_tickers":["KX"],"reason":"stale"}),
    ] {
        assert!(matches!(
            normalize(&source(&payload.to_string(), "process", Value::Null)),
            Normalization::Reject(_)
        ));
    }
}

#[test]
fn canonical_record_retains_every_address_and_provenance_coordinate() {
    let source = sequenced(DELTA.trim(), "public_book", 3);
    let event = events(normalize(&source)).pop().unwrap();
    let record = segment_record(&source, 7, event).unwrap();
    let decoded =
        replay_domain::SegmentRecord::from_canonical_json(&record.to_canonical_json()).unwrap();
    let header = decoded.header();
    assert_eq!(header.address().canonical_seq(), 17);
    assert_eq!(header.address().lane().as_str(), "kalshi");
    assert_eq!(header.address().delivery_index(), 41);
    assert_eq!(header.address().event_index(), 7);
    assert_eq!(header.visible_tie_group(), Some(4));
    assert_eq!(header.record_id(), "kx-epoch-41");
    assert_eq!(header.provenance().source_line_number(), 6);
    assert_eq!(
        header.provenance().source_segment_sha256(),
        &source.source_segment_sha256
    );
    assert_eq!(header.provenance().content_hash(), &source.content_hash);
}
