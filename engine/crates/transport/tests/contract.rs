#[allow(dead_code)]
#[path = "../../risk/tests/support/mod.rs"]
mod support;
use replay_domain::*;
use replay_risk::{RiskEngine, RiskLimits};
use replay_tape::LowerBoundPolicy;
use replay_transport::{Config, Input, Plan, Publisher, StreamSink, wire};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use support::*;

#[test]
fn cli_config_io_is_nonretryable() {
    let dir = tempdir::TempDir::new("publish-config").unwrap();
    for path in [dir.path().join("absent.json"), dir.path().to_path_buf()] {
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_replay-publish"))
            .arg(path)
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(20));
    }
}

fn fixture() -> Fixture {
    fn timed(event: SegmentEvent) -> SegmentEvent {
        let time = Some(
            VenueTime::new(
                Some(1),
                Some(Resolution::Microsecond),
                Some(EventKind::ExchangeEvent),
                Some(2),
            )
            .unwrap(),
        );
        match event {
            SegmentEvent::Book(BookEvent::Full(v)) => {
                SegmentEvent::Book(BookEvent::Full(v.with_venue_time(time)))
            }
            SegmentEvent::Book(BookEvent::Delta(v)) => {
                SegmentEvent::Book(BookEvent::Delta(v.with_venue_time(time)))
            }
            _ => panic!(),
        }
    }
    let trade = |q| {
        SegmentEvent::Trade(
            TradeEvent::new(
                id("kalshi:A"),
                ContractOrientation::Outcome,
                ConditionalMarketPrice::from_atoms(37, scale(2)).unwrap(),
                qty(q),
                Some(Side::Ask),
            )
            .with_venue_time(Some(
                VenueTime::new(
                    Some(9007199254740993),
                    Some(Resolution::Millisecond),
                    Some(EventKind::ExchangeEvent),
                    None,
                )
                .unwrap(),
            )),
        )
    };
    Fixture::new(
        0,
        100,
        1,
        vec![
            row(
                "x",
                1,
                vec![
                    timed(full("kalshi:A", &[(17, 3), (37, 11)], &[(83, 2)])),
                    full("kalshi:B", &[(21, 6)], &[]),
                ],
            ),
            row(
                "x",
                2,
                vec![
                    timed(delta("kalshi:A", 37, LevelChange::Increase(qty(3)))),
                    trade(5),
                    delta("kalshi:A", 37, LevelChange::Decrease(qty(7))),
                    trade(9),
                ],
            ),
            row(
                "y",
                2,
                vec![full("polymarket:T", &[], &[(81, 9007199254740993)])],
            ),
            Row {
                continuity: "duplicate",
                ..row(
                    "x",
                    3,
                    vec![
                        delta("kalshi:A", 37, LevelChange::Increase(qty(99))),
                        trade(7),
                    ],
                )
            },
            row(
                "x",
                4,
                vec![
                    delta("kalshi:A", 37, LevelChange::Decrease(qty(8))),
                    delta("kalshi:B", 21, LevelChange::Set(qty(19))),
                ],
            ),
            row(
                "x",
                5,
                vec![
                    full("kalshi:A", &[], &[]),
                    delta("kalshi:A", 12, LevelChange::Increase(qty(4))),
                ],
            ),
            row(
                "x",
                6,
                vec![SegmentEvent::Control(ControlEvent::MetadataChanged {
                    from: Some("before".into()),
                    to: "after".into(),
                })],
            ),
        ],
        |_| {},
    )
}
fn config(f: &Fixture) -> Config {
    Config {
        run_id: "contract".into(),
        attempt_id: "golden".into(),
        scope: "test".into(),
        normalizer: test_normalizer_identity(),
        inputs: vec![Input {
            directory: f.pin.directory.clone(),
            derivative_address: f.pin.pin.derivative_address.clone(),
            receipt_sha256: f.pin.pin.receipt_sha256,
        }],
        start_ns: "0".into(),
        end_ns: "100".into(),
        lower_bound: "clip".into(),
        plans: [("kalshi:A", "x"), ("kalshi:B", "x"), ("polymarket:T", "y")]
            .into_iter()
            .map(|(name, lane)| Plan {
                instrument: id(name),
                orientation: ContractOrientation::Outcome,
                lane: LaneId::new(lane).unwrap(),
                venue: name.split_once(':').unwrap().0.into(),
                price_scale: "2".into(),
                quantity_scale: "0".into(),
            })
            .collect(),
        groups: vec!["fast".into(), "slow".into()],
        retain_boundaries_ns: vec!["0".into(), "100".into()],
        retain_shift_offsets_ns: vec![],
        command_timeout_ms: 1000,
        max_entry_bytes: 65536,
        max_queue_bytes: 1_048_576,
        publish_batch_entries: 100,
    }
}
fn records(f: &Fixture, c: &Config) -> Vec<Value> {
    let mut engine = RiskEngine::open(
        vec![f.pin.clone()],
        0,
        100,
        LowerBoundPolicy::Clip,
        vec![
            plan("kalshi:A", "x"),
            plan("kalshi:B", "x"),
            plan("polymarket:T", "y"),
        ],
        RiskLimits::default(),
    )
    .unwrap();
    let wrap = |seq: u64, kind: &str, body: Value| json!({"version":"3","run_id":c.run_id,"attempt_id":c.attempt_id,"sequence":seq.to_string(),"kind":kind,"body":body});
    let mut output = vec![wrap(0, "initial", c.initial())];
    while let Some(cut) = engine.next_cut().unwrap() {
        output.push(wrap(cut.sequence(), "cut", wire::cut(&cut)));
    }
    let books = wire::books_sha256(&engine);
    let done = engine.finish().unwrap();
    output.push(wrap(
        done.cuts() + 1,
        "terminal",
        wire::terminal(done.cuts(), done.cuts(), books),
    ));
    output
}

/// Re-encodes the fixture's events with only the final line changed, rebinding
/// both identities in manifest, receipt and pin so every hash check passes.
fn corrupt_last_event(pin: &mut replay_materialize::PinnedDerivative) {
    use std::io::Read;
    let directory = pin.directory.clone();
    let mut manifest: replay_materialize::DerivativeManifest =
        serde_json::from_slice(&std::fs::read(directory.join("manifest.json")).unwrap()).unwrap();
    let mut receipt: replay_materialize::DerivativeReceipt =
        serde_json::from_slice(&std::fs::read(directory.join("receipt.json")).unwrap()).unwrap();
    let logical = prediction_encoder::LogicalIdentity {
        sha256: manifest.events.logical.sha256.as_hex(),
        byte_length: manifest.events.logical.byte_length,
        line_count: manifest.events.logical.line_count,
    };
    let mut decoder = prediction_encoder::StreamingDecoder::new(
        std::fs::File::open(directory.join("events.ndjson.zst")).unwrap(),
        &logical,
        None,
        Some(logical.byte_length),
    )
    .unwrap();
    let mut text = String::new();
    decoder.read_to_string(&mut text).unwrap();
    decoder.finish().unwrap();
    let start = text[..text.len() - 1].rfind('\n').unwrap() + 1;
    let last = text[start..].replacen("\"event_index\":0", "\"event_index\":1", 1);
    assert_ne!(last, text[start..]);
    text.replace_range(start.., &last);
    let mut stored = Vec::new();
    let result =
        prediction_encoder::encode_stream(std::io::Cursor::new(text), &mut stored, 3).unwrap();
    std::fs::write(directory.join("events.ndjson.zst"), &stored).unwrap();
    manifest.events.logical = replay_materialize::LogicalIdentity {
        sha256: indexer_types::Sha256::from_hex(&result.logical.sha256).unwrap(),
        byte_length: result.logical.byte_length,
        line_count: result.logical.line_count,
    };
    manifest.events.stored = replay_materialize::StoredIdentity {
        sha256: indexer_types::Sha256::digest(&stored),
        byte_length: stored.len() as u64,
    };
    let bytes = format!("{}\n", serde_json::to_string(&manifest).unwrap()).into_bytes();
    receipt.events = manifest.events.clone();
    receipt.manifest.sha256 = indexer_types::Sha256::digest(&bytes);
    receipt.manifest.byte_length = bytes.len() as u64;
    std::fs::write(directory.join("manifest.json"), bytes).unwrap();
    let bytes = format!("{}\n", serde_json::to_string(&receipt).unwrap()).into_bytes();
    pin.pin.receipt_sha256 = indexer_types::Sha256::digest(&bytes);
    std::fs::write(directory.join("receipt.json"), bytes).unwrap();
}

#[test]
fn late_corruption_streams_cuts_but_never_reaches_a_terminal() {
    // Pinned reads verify while they stream, so cuts from a window can precede
    // its failure. The publisher mints its terminal record only from
    // `RiskEngine::finish`, which this attempt can never reach.
    let mut f = fixture();
    corrupt_last_event(&mut f.pin);
    let mut engine = RiskEngine::open(
        vec![f.pin.clone()],
        0,
        100,
        LowerBoundPolicy::Clip,
        vec![
            plan("kalshi:A", "x"),
            plan("kalshi:B", "x"),
            plan("polymarket:T", "y"),
        ],
        RiskLimits::default(),
    )
    .unwrap();
    let mut cuts = 0;
    let error = loop {
        match engine.next_cut() {
            Ok(Some(_)) => cuts += 1,
            Ok(None) => panic!("corrupt window reached clean EOF"),
            Err(error) => break error,
        }
    };
    assert_eq!(error, "normalized events are not in canonical child order");
    assert!(
        cuts > 0,
        "the window status and earlier groups stream first"
    );
    assert_eq!(engine.next_cut().unwrap_err(), "risk attempt is poisoned");
    assert!(engine.finish().is_err());
}

fn invalid_preflight_configs(f: &Fixture) -> (Vec<(&'static str, Config)>, tempdir::TempDir) {
    let mut cases = Vec::new();

    let mut descriptor = config(f);
    descriptor.normalizer.venues[0]
        .bundle_id
        .push_str("-changed");
    cases.push(("bundle", descriptor));

    let mut config_hash = config(f);
    config_hash.normalizer.venues[2].config.variables.insert(
        "accept_additive_fields".into(),
        canonical_normalizer::ConfigValue::Boolean(false),
    );
    cases.push(("config", config_hash));

    let mut missing = config(f);
    missing.plans[0].venue = "unknown".into();
    cases.push(("venue", missing));

    let mut scale = config(f);
    scale.plans[0].price_scale = "3".into();
    cases.push(("scale", scale));

    let mut profile = config(f);
    let source = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../materialize/tests/fixtures/profile1");
    let profile_root = tempdir::TempDir::new("transport-profile1").unwrap();
    let directory = profile_root
        .path()
        .join("5b2a4358be376144d898f0c0671b25c23dc2f8de946d16cc049b3b9f92685ea4");
    std::fs::create_dir(&directory).unwrap();
    for name in [
        "receipt.json",
        "manifest.json",
        "events.ndjson.zst",
        "rejects.ndjson.zst",
    ] {
        std::fs::copy(source.join(name), directory.join(name)).unwrap();
    }
    let receipt = std::fs::read(directory.join("receipt.json")).unwrap();
    profile.inputs = vec![Input {
        directory,
        derivative_address: "5b2a4358be376144d898f0c0671b25c23dc2f8de946d16cc049b3b9f92685ea4"
            .into(),
        receipt_sha256: indexer_types::Sha256::digest(&receipt),
    }];
    cases.push(("profile", profile));
    (cases, profile_root)
}

#[test]
fn publisher_preflight_binds_descriptor_config_venues_scales_and_profile() {
    let f = fixture();
    config(&f).validate().unwrap();
    let (cases, _profile_root) = invalid_preflight_configs(&f);
    for (name, invalid) in cases {
        let error = invalid.validate().unwrap_err().to_string();
        assert!(error.contains(name), "{name}: {error}");
    }
}

#[test]
fn publish_batch_entries_is_bounded_defaulted_and_not_on_the_wire() {
    let f = fixture();
    let base = config(&f);
    for (batch, valid) in [
        (0, false),
        (1, true),
        (100, true),
        (1024, true),
        (1025, false),
    ] {
        let mut c = base.clone();
        c.publish_batch_entries = batch;
        match c.validate() {
            Ok(()) => assert!(valid, "{batch} admitted"),
            Err(replay_transport::Error::Protocol(message)) => {
                assert!(!valid, "{batch}: {message}");
                assert_eq!(message, "configuration");
            }
            Err(other) => panic!("{batch}: {other:?}"),
        }
        // Buffering never changes delivered content: initial is identical.
        assert_eq!(c.initial(), base.initial());
    }
    let mut value = serde_json::to_value(&base).unwrap();
    assert_eq!(value["publish_batch_entries"], json!(100));
    value
        .as_object_mut()
        .unwrap()
        .remove("publish_batch_entries");
    let parsed: Config = serde_json::from_value(value.clone()).unwrap();
    assert_eq!(parsed.publish_batch_entries, 100);
    value["publish_batch"] = json!(5);
    assert!(serde_json::from_value::<Config>(value).is_err());
}

#[test]
fn golden_wire_from_real_materializer_walker_and_risk() {
    let f = fixture();
    let c = config(&f);
    let values = records(&f, &c);
    let mut bytes = String::new();
    for value in &values {
        bytes.push_str(&serde_json::to_string(value).unwrap());
        bytes.push('\n');
    }
    let path =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/contract.ndjson");
    if std::env::var_os("REPLAY_UPDATE_GOLDEN").is_some() {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, &bytes).unwrap();
    }
    assert_eq!(std::fs::read_to_string(path).unwrap(), bytes);
    // Exercise actual retention -> V4 encoding -> buffering, not only wire::cut.
    // Capture independently reassembles and normalizes only the version tag.
    let sink = Capture::default();
    let capture = sink.clone();
    let mut publisher = Publisher::with_sink(sink, c, RiskLimits::default()).unwrap();
    while publisher.step().unwrap() {}
    assert_eq!(format!("{}\n", capture.0.borrow().join("\n")), bytes);
    let operations = &values[3]["body"]["book_transitions"][0]["decision"];
    assert_eq!(operations["kind"], "operations");
    assert!(operations.get("bids").is_none());
    assert_eq!(
        values[3]["body"]["market_events"].as_array().unwrap().len(),
        5
    );
    assert!(values[6]["body"].get("control_events").is_none());
    assert_eq!(
        values[7]["body"]["control_events"][0]["event"],
        json!({"kind":"metadata_changed","from":"before","to":"after"})
    );
}

#[derive(Clone, Default)]
struct Capture(
    std::rc::Rc<std::cell::RefCell<Vec<String>>>,
    std::rc::Rc<std::cell::RefCell<Vec<u64>>>,
    std::rc::Rc<std::cell::Cell<bool>>,
);
impl StreamSink for Capture {
    fn setup(&mut self, _: &[String], _: usize, _: usize) -> replay_transport::Result<()> {
        Ok(())
    }
    fn append(
        &mut self,
        first: u64,
        entries: &[wire::Fields],
        _: &[Option<u64>],
        _: bool,
    ) -> replay_transport::Result<usize> {
        assert_eq!(first as usize, self.0.borrow().len());
        if self.2.get() {
            return Ok(0);
        }
        self.0.borrow_mut().extend(entries.iter().map(|fields| {
            let mut record = reassemble(fields);
            assert_eq!(record["version"], "4");
            record["version"] = json!("3");
            record.to_string()
        }));
        Ok(entries.len())
    }
    fn liveness(&mut self, risk: u64) -> replay_transport::Result<()> {
        self.1.borrow_mut().push(risk);
        Ok(())
    }
    fn progress(&mut self) -> replay_transport::Result<BTreeMap<String, String>> {
        Ok(BTreeMap::new())
    }
    fn poison(&mut self) {}
}

fn reassemble(fields: &wire::Fields) -> Value {
    let mut record: Value = serde_json::from_str(&fields.record).unwrap();
    let body = record["body"].as_object_mut().unwrap();
    if let Some(events) = &fields.events {
        let events: serde_json::Map<String, Value> = serde_json::from_str(events).unwrap();
        body.extend(events);
    }
    if let Some(deps) = &fields.deps {
        let deps: Vec<Value> = serde_json::from_str(deps).unwrap();
        let transitions = body["book_transitions"].as_array_mut().unwrap();
        assert_eq!(deps.len(), transitions.len());
        for (transition, dependency) in transitions.iter_mut().zip(deps) {
            assert!(transition.get("dependency").is_none());
            transition["dependency"] = dependency;
        }
    }
    record
}

#[test]
fn v4_reassembles_every_v3_fixture_exactly() {
    let fixtures = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
    let mut entries = 0;
    for path in std::fs::read_dir(fixtures).unwrap() {
        let path = path.unwrap().path();
        if path.extension().and_then(|e| e.to_str()) != Some("ndjson") {
            continue;
        }
        for line in std::fs::read_to_string(&path).unwrap().lines() {
            let old: Value = serde_json::from_str(line).unwrap();
            assert_eq!(old["version"], "3");
            let mut next = old.clone();
            next["version"] = json!("4");
            let fields = wire::Fields::encode(next);
            let record: Value = serde_json::from_str(&fields.record).unwrap();
            if record["kind"] == "cut" {
                assert!(record["body"].get("market_events").is_none());
                assert!(record["body"].get("control_events").is_none());
                assert!(fields.deps.is_some());
            } else {
                assert!(fields.events.is_none() && fields.deps.is_none());
            }
            let mut restored = reassemble(&fields);
            restored["version"] = json!("3");
            assert_eq!(restored, old, "{}", path.display());
            assert_eq!(restored.to_string(), line, "canonical bytes");
            entries += 1;
        }
    }
    assert!(entries > 0);
    println!("v3/v4 exact reassembly: {entries} fixture records");
}

#[test]
fn empty_windows_are_always_published_and_terminal_counts_include_omissions() {
    let make = |start, end| {
        Fixture::new(
            start,
            end,
            start.max(1) as i64,
            (start + 1..end)
                .map(|t| row("x", t, vec![full("kalshi:unplanned", &[], &[])]))
                .collect(),
            |_| {},
        )
    };
    let first = make(0, 20);
    let second = make(20, 40);
    let mut c = config(&first);
    c.plans.retain(|p| p.lane.as_str() == "x");
    c.end_ns = "40".into();
    c.retain_boundaries_ns = vec![];
    c.inputs.push(Input {
        directory: second.pin.directory.clone(),
        derivative_address: second.pin.pin.derivative_address.clone(),
        receipt_sha256: second.pin.pin.receipt_sha256,
    });
    let sink = Capture::default();
    let capture = sink.clone();
    let mut p = Publisher::with_sink(sink, c, RiskLimits::default()).unwrap();
    while p.step().unwrap() {}
    let values: Vec<Value> = capture
        .0
        .borrow()
        .iter()
        .map(|r| serde_json::from_str(r).unwrap())
        .collect();
    let cuts = &values[1..values.len() - 1];
    assert_eq!(
        cuts.iter()
            .map(|r| r["body"]["risk_sequence"].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec!["1", "2", "21", "22"]
    );
    assert_eq!(
        cuts.iter()
            .filter(|r| r["body"]["origin"]["kind"] == "window")
            .count(),
        2
    );
    assert!(
        cuts.iter().all(|r| r["body"]["market_events"] == json!([])
            && r["body"]["book_transitions"] == json!([]))
    );
    assert_eq!(values.last().unwrap()["body"]["cuts"], "4");
    assert_eq!(values.last().unwrap()["body"]["risk_cuts"], "40");
}

#[test]
fn liveness_requires_an_empty_buffer_and_is_throttled() {
    for blocked in [false, true] {
        let f = Fixture::new(
            0,
            40,
            1,
            (1..40)
                .map(|t| row("x", t, vec![full("kalshi:unplanned", &[], &[])]))
                .collect(),
            |_| {},
        );
        let mut c = config(&f);
        c.end_ns = "40".into();
        c.retain_boundaries_ns = vec![];
        let sink = Capture::default();
        let capture = sink.clone();
        let mut p = Publisher::with_sink(sink, c, RiskLimits::default()).unwrap();
        capture.2.set(blocked);
        p.step().unwrap();
        p.step().unwrap();
        std::thread::sleep(std::time::Duration::from_millis(
            replay_transport::LIVENESS_MS,
        ));
        p.step().unwrap();
        p.step().unwrap();
        assert_eq!(*capture.1.borrow(), if blocked { vec![] } else { vec![3] });
    }
}

#[test]
fn sparse_strategy_wire_preserves_boundary_and_shift_triggers() {
    let mut rows = vec![];
    for time in 1..40 {
        let events = match time {
            12 => vec![
                full("polymarket:123", &[(35, 10)], &[(40, 10)]),
                full("polymarket:987", &[(40, 10)], &[(45, 10)]),
            ],
            3 | 28 => vec![full("polymarket:123", &[(35, 10)], &[(40, 10)])],
            4 | 29 => vec![full("polymarket:987", &[(40, 10)], &[(45, 10)])],
            _ => vec![full("polymarket:unplanned", &[(11, 1)], &[])],
        };
        rows.push(row("explicit-polymarket", time, events));
    }
    let f = Fixture::new(0, 40, 1, rows, |_| {});
    let mut c = config(&f);
    c.start_ns = "10".into();
    c.end_ns = "40".into();
    c.lower_bound = "expand_to_window_start".into();
    c.groups = vec!["coverage".into()];
    c.retain_boundaries_ns = vec!["10".into(), "23".into(), "40".into()];
    c.retain_shift_offsets_ns = vec!["5".into()];
    c.plans = ["polymarket:123", "polymarket:987"]
        .into_iter()
        .map(|name| Plan {
            instrument: id(name),
            orientation: ContractOrientation::Outcome,
            lane: LaneId::new("explicit-polymarket").unwrap(),
            venue: "polymarket".into(),
            price_scale: "2".into(),
            quantity_scale: "0".into(),
        })
        .collect();
    let sink = Capture::default();
    let capture = sink.clone();
    let mut publisher = Publisher::with_sink(sink, c.clone(), RiskLimits::default()).unwrap();
    while publisher.step().unwrap() {}
    let sparse: Vec<Value> = capture
        .0
        .borrow()
        .iter()
        .map(|r| serde_json::from_str(r).unwrap())
        .collect();
    let mut engine = RiskEngine::open(
        vec![f.pin.clone()],
        10,
        40,
        LowerBoundPolicy::ExpandToWindowStart,
        vec![
            plan("polymarket:123", "explicit-polymarket"),
            plan("polymarket:987", "explicit-polymarket"),
        ],
        RiskLimits::default(),
    )
    .unwrap();
    let wrap = |seq: u64, kind: &str, body: Value| {
        json!({"version":"3", "run_id":c.run_id, "attempt_id":c.attempt_id,
        "sequence":seq.to_string(), "kind":kind, "body":body})
    };
    let mut full = vec![wrap(0, "initial", c.initial())];
    while let Some(cut) = engine.next_cut().unwrap() {
        full.push(wrap(cut.sequence(), "cut", wire::cut(&cut)));
    }
    let books = wire::books_sha256(&engine);
    let done = engine.finish().unwrap();
    full.push(wrap(
        done.cuts() + 1,
        "terminal",
        wire::terminal(done.cuts(), done.cuts(), books),
    ));
    let terminal = &sparse.last().unwrap()["body"];
    assert_eq!(terminal["risk_cuts"], "40");
    assert!(terminal["cuts"].as_str().unwrap().parse::<u64>().unwrap() < done.cuts());
    for (i, record) in sparse.iter().enumerate() {
        assert_eq!(record["sequence"], i.to_string());
    }
    let kept: Vec<u64> = sparse
        .iter()
        .filter(|r| r["kind"] == "cut")
        .map(|r| {
            r["body"]["risk_sequence"]
                .as_str()
                .unwrap()
                .parse()
                .unwrap()
        })
        .collect();
    // All pre-start cuts, initial/window, requested-start, scope, shift and flush crossings.
    for sequence in [1, 2, 3, 4, 5, 10, 11, 13, 14, 16, 17, 18, 19, 24, 25] {
        assert!(kept.contains(&sequence), "missing {sequence}");
    }
    assert!(!kept.contains(&21));
    for (name, records) in [
        ("strategy-full.ndjson", full),
        ("strategy-sparse.ndjson", sparse),
    ] {
        let bytes: String = records
            .iter()
            .map(|r| format!("{}\n", serde_json::to_string(r).unwrap()))
            .collect();
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures")
            .join(name);
        if std::env::var_os("REPLAY_UPDATE_GOLDEN").is_some() {
            std::fs::write(&path, &bytes).unwrap();
        }
        assert_eq!(std::fs::read_to_string(path).unwrap(), bytes);
    }
}

#[test]
fn metadata_change_is_a_noninvalidating_wire_observation() {
    let f = Fixture::new(
        0,
        100,
        1,
        vec![
            row("x", 1, vec![full("kalshi:A", &[(37, 11)], &[])]),
            row(
                "x",
                2,
                vec![SegmentEvent::Control(ControlEvent::MetadataChanged {
                    from: Some("old".into()),
                    to: "new".into(),
                })],
            ),
        ],
        |_| {},
    );
    let mut engine = RiskEngine::open(
        vec![f.pin.clone()],
        0,
        100,
        LowerBoundPolicy::Clip,
        vec![plan("kalshi:A", "x")],
        RiskLimits::default(),
    )
    .unwrap();
    engine.next_cut().unwrap();
    engine.next_cut().unwrap();
    let cut = engine.next_cut().unwrap().unwrap();
    let encoded = wire::cut(&cut);

    assert!(encoded["book_transitions"].as_array().unwrap().is_empty());
    assert!(encoded["market_events"].as_array().unwrap().is_empty());
    assert_eq!(
        encoded["control_events"][0]["event"],
        json!({"kind":"metadata_changed","from":"old","to":"new"})
    );
    assert_eq!(
        encoded["control_events"][0]["reference"]["address"]["event_index"],
        "0"
    );
}

#[test]
#[ignore = "requires explicitly supplied disposable Redis >=8.2"]
fn invalid_preflight_never_creates_redis_keys() {
    use replay_transport::Publisher;

    let url = std::env::var("REPLAY_REDIS_URL").expect("disposable REPLAY_REDIS_URL required");
    let f = fixture();
    let mut admin = redis::Client::open(url.as_str())
        .unwrap()
        .get_connection()
        .unwrap();
    let (cases, _profile_root) = invalid_preflight_configs(&f);
    for (index, (name, mut invalid)) in cases.into_iter().enumerate() {
        invalid.attempt_id = format!("preflight-{index}-{}", std::process::id());
        let keys = invalid.keys();
        let _: () = redis::cmd("DEL").arg(&keys).query(&mut admin).unwrap();
        assert!(
            Publisher::open(&url, invalid, RiskLimits::default()).is_err(),
            "{name}"
        );
        let count: u64 = redis::cmd("EXISTS").arg(&keys).query(&mut admin).unwrap();
        assert_eq!(count, 0, "{name}");
    }
}

#[test]
#[ignore = "requires explicitly supplied disposable Redis >=8.2 and Python SDK"]
fn redis_cli_python_end_to_end() {
    let url = std::env::var("REPLAY_REDIS_URL").expect("disposable REPLAY_REDIS_URL required");
    let f = fixture();
    let mut c = config(&f);
    c.attempt_id = format!("e2e-{}", std::process::id());
    let scratch = tempdir::TempDir::new("replay-transport").unwrap();
    let config_path = scratch.path().join("config.json");
    let initial_path = scratch.path().join("initial.json");
    std::fs::write(&config_path, serde_json::to_vec(&c).unwrap()).unwrap();
    std::fs::write(&initial_path, serde_json::to_vec(&c.initial()).unwrap()).unwrap();
    assert!(
        std::process::Command::new(env!("CARGO_BIN_EXE_replay-publish"))
            .arg(&config_path)
            .env("REDIS_URL", &url)
            .status()
            .unwrap()
            .success()
    );
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..");
    assert!(
        std::process::Command::new(root.join(".venv/bin/python"))
            .current_dir(&root)
            .args(["-m", "replay.tests.test_streams_redis", "--existing"])
            .arg(&initial_path)
            .arg(&c.attempt_id)
            .env("REPLAY_REDIS_URL", &url)
            .status()
            .unwrap()
            .success()
    );
}

#[test]
#[ignore = "flushes script cache on explicitly disposable Redis; run serially"]
fn redis_script_cache_fallback_and_ready_path_failure() {
    use replay_transport::{Error, Publisher};
    let url = std::env::var("REPLAY_REDIS_URL").unwrap();
    let mut admin = redis::Client::open(url.as_str())
        .unwrap()
        .get_connection()
        .unwrap();
    let calls = |admin: &mut redis::Connection| -> u64 {
        let info: String = redis::cmd("INFO").arg("commandstats").query(admin).unwrap();
        info.lines()
            .find_map(|line| line.strip_prefix("cmdstat_eval:calls="))
            .map(|s| s.split(',').next().unwrap().parse().unwrap())
            .unwrap_or(0)
    };
    let f = fixture();
    let mut c = config(&f);
    c.attempt_id = format!("cache-{}", std::process::id());
    let keys = c.keys();
    let _: () = redis::cmd("SCRIPT").arg("FLUSH").query(&mut admin).unwrap();
    let before = calls(&mut admin);
    let mut publisher = Publisher::open(&url, c.clone(), RiskLimits::default()).unwrap();
    assert_eq!(calls(&mut admin), before + 1); // setup loads; initial is cached
    publisher.progress().unwrap();
    assert_eq!(calls(&mut admin), before + 1);
    let _: () = redis::cmd("SCRIPT").arg("FLUSH").query(&mut admin).unwrap();
    publisher.progress().unwrap();
    assert_eq!(calls(&mut admin), before + 2);
    let _: i64 = redis::cmd("XGROUP")
        .arg("DESTROY")
        .arg(&keys[0])
        .arg("slow")
        .query(&mut admin)
        .unwrap();
    // Fixed membership is verified at join/check, not on every publish.
    assert!(publisher.step().unwrap());
    assert!(matches!(publisher.progress(), Err(Error::Protocol(_))));
    assert_eq!(calls(&mut admin), before + 2); // no fallback on an executed error
    assert!(matches!(publisher.step(), Err(Error::Poisoned)));
    let _: () = redis::cmd("DEL").arg(&keys).query(&mut admin).unwrap();

    c.attempt_id = format!("ready-{}", std::process::id());
    let tmp = tempdir::TempDir::new("ready-collision").unwrap();
    let path = tmp.path().join("config.json");
    let ready = tmp.path().join("ready");
    std::fs::write(&path, serde_json::to_vec(&c).unwrap()).unwrap();
    std::fs::write(&ready, b"existing").unwrap();
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_replay-publish"))
        .arg(path)
        .arg(&ready)
        .env("REDIS_URL", &url)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(20));
    assert_eq!(std::fs::read(ready).unwrap(), b"existing");
    let _: () = redis::cmd("DEL").arg(&c.keys()).query(&mut admin).unwrap();
}

#[test]
#[ignore = "mutates maxmemory and pauses explicitly disposable Redis; run with --test-threads=1"]
fn redis_publisher_resource_timeout_oom_and_no_terminal_after_failure() {
    use replay_transport::{Error, Publisher};
    let url = std::env::var("REPLAY_REDIS_URL").unwrap();
    let f = fixture();
    let mut admin = redis::Client::open(url.as_str())
        .unwrap()
        .get_connection()
        .unwrap();
    // A full queue is waited out (see `redis_publisher_waits_on_full_queue_...`);
    // an entry above the per-entry cap can never fit and stays fatal.
    for failure in ["entry", "timeout", "oom", "risk"] {
        let mut c = config(&f);
        c.attempt_id = format!("{}-{}", failure, std::process::id());
        c.command_timeout_ms = 50;
        // One entry per append, so each step reaches Redis immediately.
        c.publish_batch_entries = 1;
        let keys = c.keys();
        let limits = RiskLimits {
            max_levels_per_book: if failure == "risk" { 1 } else { 100_000 },
            ..RiskLimits::default()
        };
        let mut publisher = Publisher::open(&url, c, limits).unwrap();
        if failure == "entry" {
            let _: () = redis::cmd("HSET")
                .arg(&keys[1])
                .arg("entry")
                .arg(1)
                .query(&mut admin)
                .unwrap();
        }
        let settings: BTreeMap<String, String> = redis::cmd("CONFIG")
            .arg("GET")
            .arg("maxmemory")
            .query(&mut admin)
            .unwrap();
        if failure == "timeout" {
            let _: () = redis::cmd("CLIENT")
                .arg("PAUSE")
                .arg(200)
                .arg("ALL")
                .query(&mut admin)
                .unwrap();
        }
        if failure == "oom" {
            let _: () = redis::cmd("CONFIG")
                .arg("SET")
                .arg("maxmemory")
                .arg(1)
                .query(&mut admin)
                .unwrap();
        }
        let result = if failure == "risk" {
            assert!(publisher.step().unwrap());
            publisher.step()
        } else {
            publisher.step()
        };
        if failure == "oom" {
            let _: () = redis::cmd("CONFIG")
                .arg("SET")
                .arg("maxmemory")
                .arg(&settings["maxmemory"])
                .query(&mut admin)
                .unwrap();
        }
        assert!(
            match failure {
                "oom" | "entry" => matches!(result, Err(Error::Resource)),
                "timeout" => matches!(result, Err(Error::Transport)),
                "risk" => matches!(result, Err(Error::Risk(_))),
                _ => unreachable!(),
            },
            "{failure}: {result:?}"
        );
        assert!(matches!(publisher.step(), Err(Error::Poisoned)));
        std::thread::sleep(std::time::Duration::from_millis(250));
        let terminal: String = redis::cmd("HGET")
            .arg(&keys[1])
            .arg("terminal")
            .query(&mut admin)
            .unwrap();
        assert!(terminal.is_empty());
        let _: () = redis::cmd("DEL").arg(&keys).query(&mut admin).unwrap();
    }
}

#[test]
#[ignore = "requires explicitly supplied disposable Redis >=8.2 and Python SDK"]
fn redis_supervisor_retries_entire_attempt() {
    let url = std::env::var("REPLAY_REDIS_URL").expect("disposable REPLAY_REDIS_URL required");
    let f = fixture();
    let c = config(&f);
    let scratch = tempdir::TempDir::new("replay-supervisor").unwrap();
    let path = scratch.path().join("config.json");
    std::fs::write(&path, serde_json::to_vec(&c).unwrap()).unwrap();
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..");
    assert!(
        std::process::Command::new(root.join(".venv/bin/python"))
            .current_dir(&root)
            .args(["-m", "replay.tests.test_supervisor", "--real-publisher"])
            .arg(path)
            .arg(env!("CARGO_BIN_EXE_replay-publish"))
            .env("REPLAY_REDIS_URL", url)
            .status()
            .unwrap()
            .success()
    );
}

#[test]
#[ignore = "requires explicitly supplied disposable Redis >=8.2 and Python SDK"]
fn redis_bundle_coverage_acceptance() {
    let url = std::env::var("REPLAY_REDIS_URL").expect("disposable REPLAY_REDIS_URL required");
    let trade = || {
        SegmentEvent::Trade(TradeEvent::new(
            id("polymarket:123"),
            ContractOrientation::Outcome,
            ConditionalMarketPrice::from_atoms(37, scale(2)).unwrap(),
            qty(5),
            Some(Side::Ask),
        ))
    };
    // Tiny canonical contracts, scripted normalization, REAL materialization.
    // The pre-request Full must be clipped, not used as an implicit warm start.
    let a = Fixture::new(
        0,
        40,
        1,
        vec![
            row("primary", 5, vec![full("polymarket:987", &[(21, 6)], &[])]),
            row(
                "primary",
                14,
                vec![full("polymarket:123", &[(17, 3)], &[(83, 2)])],
            ),
            row("primary", 18, vec![trade()]),
            Row {
                continuity: "duplicate",
                ..row("primary", 19, vec![trade()])
            },
            row("primary", 29, vec![full("polymarket:987", &[], &[])]),
        ],
        |_| {},
    );
    let b = Fixture::new(
        40,
        50,
        6,
        vec![row(
            "primary",
            45,
            vec![SegmentEvent::Control(ControlEvent::ConnectionClosed {
                epoch: "e1".into(),
            })],
        )],
        |r| {
            r.certified = false;
            r.clock_faults.push(indexer_finalize::ClockFault {
                window_start_ns: 40,
                lane: "primary".into(),
                previous_visible_ns: 48,
                observed_visible_ns: 45,
            });
        },
    );
    let c = Fixture::new(50, 60, 7, vec![ignored("primary", 55)], |_| {});
    let d = Fixture::new(
        60,
        80,
        8,
        vec![
            row("primary", 61, vec![full("polymarket:123", &[(31, 7)], &[])]),
            row("primary", 67, vec![full("polymarket:987", &[], &[(81, 9)])]),
        ],
        |_| {},
    );
    let mut cfg = config(&a);
    cfg.inputs = [&a, &b, &c, &d]
        .into_iter()
        .map(|f| Input {
            directory: f.pin.directory.clone(),
            derivative_address: f.pin.pin.derivative_address.clone(),
            receipt_sha256: f.pin.pin.receipt_sha256,
        })
        .collect();
    cfg.start_ns = "10".into();
    cfg.end_ns = "80".into();
    cfg.groups = vec!["coverage".into()];
    cfg.plans = ["polymarket:123", "polymarket:987"]
        .into_iter()
        .map(|name| Plan {
            instrument: id(name),
            orientation: ContractOrientation::Outcome,
            lane: LaneId::new("primary").unwrap(),
            venue: "polymarket".into(),
            price_scale: "2".into(),
            quantity_scale: "0".into(),
        })
        .collect();
    let scratch = tempdir::TempDir::new("coverage-acceptance").unwrap();
    let path = scratch.path().join("config.json");
    std::fs::write(&path, serde_json::to_vec(&cfg).unwrap()).unwrap();
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..");
    assert!(
        std::process::Command::new(root.join(".venv/bin/python"))
            .current_dir(&root)
            .args(["-m", "replay.tests.test_coverage_acceptance"])
            .arg(path)
            .arg(env!("CARGO_BIN_EXE_replay-publish"))
            .env("REPLAY_REDIS_URL", url)
            .status()
            .unwrap()
            .success()
    );
}

const SCRIPT: &str = include_str!("../../../../replay/streams/attempt.lua");

fn state_field(admin: &mut redis::Connection, key: &str, field: &str) -> String {
    redis::cmd("HGET").arg(key).arg(field).query(admin).unwrap()
}

#[test]
#[ignore = "requires explicitly supplied disposable Redis >=8.2; run with --test-threads=1"]
fn redis_publisher_waits_on_full_queue_then_completes_in_order() {
    let url = std::env::var("REPLAY_REDIS_URL").expect("disposable REPLAY_REDIS_URL required");
    // Batch 1 appends per entry, 2 drains mid-stream at the batch and at its
    // hard capacity of 3, and 100 buffers everything until the terminal flush.
    // Every size must append the same longest prefix and then wait.
    for batch in [1, 2, 100] {
        full_queue_case(&url, batch);
    }
}

fn full_queue_case(url: &str, batch: usize) {
    let url = url.to_string();
    let f = fixture();
    let mut c = config(&f);
    c.attempt_id = format!("full-{batch}-{}", std::process::id());
    c.publish_batch_entries = batch;
    // Entries are 0.2–5.6 KB: initial and the first two cuts fit, the third
    // cut does not, so with no consumer the publisher must wait at sequence 3.
    c.max_entry_bytes = 8192;
    c.max_queue_bytes = 8192;
    let expected: Vec<String> = records(&f, &c)
        .iter()
        .map(|v| serde_json::to_string(v).unwrap())
        .collect();
    let sizes: Vec<_> = records(&f, &c)
        .into_iter()
        .map(|mut record| {
            record["version"] = json!("4");
            wire::Fields::encode(record).len()
        })
        .collect();
    assert!(sizes[..3].iter().sum::<usize>() <= c.max_queue_bytes);
    assert!(sizes[..4].iter().sum::<usize>() > c.max_queue_bytes);
    let keys = c.keys();
    let mut admin = redis::Client::open(url.as_str())
        .unwrap()
        .get_connection()
        .unwrap();
    let _: () = redis::cmd("DEL").arg(&keys).query(&mut admin).unwrap();
    let scratch = tempdir::TempDir::new("replay-full-queue").unwrap();
    let path = scratch.path().join("config.json");
    std::fs::write(&path, serde_json::to_vec(&c).unwrap()).unwrap();
    let mut child = std::process::Command::new(env!("CARGO_BIN_EXE_replay-publish"))
        .arg(&path)
        .env("REDIS_URL", &url)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();

    // Phase 1: no consumer reads, so the publisher blocks on a full queue
    // instead of failing; nothing past the limit is written or poisoned.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let exists: u64 = redis::cmd("EXISTS")
            .arg(&keys[1])
            .query(&mut admin)
            .unwrap();
        if exists == 1 && state_field(&mut admin, &keys[1], "published") == "3" {
            break;
        }
        assert!(
            child.try_wait().unwrap().is_none(),
            "publisher exited early"
        );
        assert!(
            std::time::Instant::now() < deadline,
            "publisher never filled"
        );
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    std::thread::sleep(std::time::Duration::from_millis(300));
    assert!(
        child.try_wait().unwrap().is_none(),
        "publisher must wait on a full queue, not fail"
    );
    assert_eq!(state_field(&mut admin, &keys[1], "published"), "3");
    assert_eq!(state_field(&mut admin, &keys[1], "terminal"), "");
    assert_eq!(state_field(&mut admin, &keys[1], "poisoned"), "0");
    let length: u64 = redis::cmd("XLEN").arg(&keys[0]).query(&mut admin).unwrap();
    assert_eq!(length, 3);
    let bytes: usize = state_field(&mut admin, &keys[1], "bytes").parse().unwrap();
    assert!(bytes <= c.max_queue_bytes);

    // Phase 2: both groups resume, one entry at a time; the publisher drains.
    let script = redis::Script::new(SCRIPT);
    let mut delivered: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    while c
        .groups
        .iter()
        .any(|g| delivered.get(g).map_or(0, Vec::len) < expected.len())
    {
        assert!(
            std::time::Instant::now() < deadline,
            "consumers never finished"
        );
        let mut idle = true;
        for group in &c.groups {
            let done = delivered.entry(group.clone()).or_default();
            if done.len() == expected.len() {
                continue;
            }
            type Reply = Option<Vec<(String, Vec<(String, BTreeMap<String, String>)>)>>;
            let reply: Reply = redis::cmd("XREADGROUP")
                .arg("GROUP")
                .arg(group)
                .arg("worker")
                .arg("COUNT")
                .arg(1)
                .arg("STREAMS")
                .arg(&keys[0])
                .arg(">")
                .query(&mut admin)
                .unwrap();
            for (id, fields) in reply.into_iter().flatten().flat_map(|(_, ids)| ids) {
                idle = false;
                let mut record = reassemble(&wire::Fields {
                    record: fields["record"].clone(),
                    events: fields.get("events").cloned(),
                    deps: fields.get("deps").cloned(),
                });
                assert_eq!(record["version"], "4");
                record["version"] = json!("3");
                let previous = if done.is_empty() {
                    "-1".to_string()
                } else {
                    done.len().to_string()
                };
                done.push(record.to_string());
                let acked: u64 = script
                    .key(&keys[0])
                    .key(&keys[1])
                    .arg("ack")
                    .arg(group)
                    .arg(previous)
                    .arg(done.len().to_string())
                    .arg(&id)
                    .invoke(&mut admin)
                    .unwrap();
                assert_eq!(acked, 1);
            }
        }
        if idle {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }
    let output = child.wait_with_output().unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(output.status.success(), "{:?} {stderr}", output.status);
    for group in &c.groups {
        assert_eq!(delivered[group], expected, "{group}: every entry, in order");
    }
    assert_eq!(
        state_field(&mut admin, &keys[1], "terminal"),
        expected.len().to_string()
    );
    assert_eq!(state_field(&mut admin, &keys[1], "bytes"), "0");
    let waits = stderr
        .lines()
        .find_map(|l| l.strip_prefix("replay-publish: queue_full_waits="))
        .and_then(|rest| rest.split(' ').next())
        .and_then(|n| n.parse::<u64>().ok())
        .expect("queue wait summary line");
    assert!(waits > 0, "{stderr}");
    assert!(stderr.contains(" wait_ms="), "{stderr}");
    let field = |name: &str| -> f64 {
        stderr
            .split_whitespace()
            .find_map(|w| w.strip_prefix(name))
            .and_then(|v| v.parse().ok())
            .unwrap_or_else(|| panic!("{name} missing: {stderr}"))
    };
    let (batches, mean) = (field("batches="), field("mean_batch_entries="));
    assert!((1.0..=expected.len() as f64).contains(&batches), "{stderr}");
    // Every entry was appended exactly once across the reported batches.
    assert!(
        (mean * batches - expected.len() as f64).abs() < 0.05 * batches,
        "{stderr}"
    );
    let _: () = redis::cmd("DEL").arg(&keys).query(&mut admin).unwrap();
}

#[test]
#[ignore = "requires explicitly supplied disposable Redis >=8.2"]
fn redis_setup_rejects_maxmemory_below_queue_headroom() {
    use replay_transport::{Error, Publisher};
    let url = std::env::var("REPLAY_REDIS_URL").expect("disposable REPLAY_REDIS_URL required");
    let f = fixture();
    let mut admin = redis::Client::open(url.as_str())
        .unwrap()
        .get_connection()
        .unwrap();
    let settings: BTreeMap<String, String> = redis::cmd("CONFIG")
        .arg("GET")
        .arg("maxmemory")
        .query(&mut admin)
        .unwrap();
    let maxmemory: u64 = settings["maxmemory"].parse().unwrap();
    // Largest queue a server of this size admits: 10 * maxmemory >= 13 * queue.
    let largest = usize::try_from(maxmemory * 10 / 13).unwrap();
    assert!(
        largest < 1_000_000_000,
        "use a disposable Redis below ~1.2 GiB"
    );
    for (queue, admitted) in [(largest + 1, false), (largest, true)] {
        let mut c = config(&f);
        c.attempt_id = format!("guard-{admitted}-{}", std::process::id());
        c.max_queue_bytes = queue;
        let keys = c.keys();
        let _: () = redis::cmd("DEL").arg(&keys).query(&mut admin).unwrap();
        match Publisher::open(&url, c, RiskLimits::default()) {
            Ok(_) => assert!(admitted, "{queue} admitted above the guard"),
            Err(Error::Protocol(message)) => {
                assert!(!admitted, "{queue}: {message}");
                assert!(message.contains("maxmemory"), "{message}");
                // Refused before setup: no Redis key is created.
                let count: u64 = redis::cmd("EXISTS").arg(&keys).query(&mut admin).unwrap();
                assert_eq!(count, 0);
            }
            Err(other) => panic!("{queue}: {other:?}"),
        }
        let _: () = redis::cmd("DEL").arg(&keys).query(&mut admin).unwrap();
    }
}

/// The field strings one publisher run delivers, exactly as a stream backend sees them.
#[derive(Clone, Default)]
struct RawFields(std::rc::Rc<std::cell::RefCell<Vec<wire::Fields>>>);
impl StreamSink for RawFields {
    fn setup(&mut self, _: &[String], _: usize, _: usize) -> replay_transport::Result<()> {
        Ok(())
    }
    fn append(
        &mut self,
        _: u64,
        entries: &[wire::Fields],
        _: &[Option<u64>],
        _: bool,
    ) -> replay_transport::Result<usize> {
        self.0.borrow_mut().extend_from_slice(entries);
        Ok(entries.len())
    }
    fn liveness(&mut self, _: u64) -> replay_transport::Result<()> {
        Ok(())
    }
    fn progress(&mut self) -> replay_transport::Result<BTreeMap<String, String>> {
        Ok(BTreeMap::new())
    }
    fn poison(&mut self) {}
}

fn neutral(f: &Fixture) -> Config {
    use replay_transport::event_file::NEUTRAL_ID;
    let mut c = config(f);
    (c.run_id, c.attempt_id) = (NEUTRAL_ID.into(), NEUTRAL_ID.into());
    c.groups = vec![NEUTRAL_ID.into()];
    c
}

#[test]
fn event_file_is_the_exact_publisher_stream_and_its_receipt_is_last() {
    use replay_transport::event_file::{RECEIPT_NAME, STREAM_NAME, WIRE_VERSION, write_event_file};
    let f = fixture();
    let raw = RawFields::default();
    let mut publisher =
        Publisher::with_sink(raw.clone(), neutral(&f), RiskLimits::default()).unwrap();
    while publisher.step().unwrap() {}
    let mut expected = String::new();
    for fields in raw.0.borrow().iter() {
        for part in [
            Some(&fields.record),
            fields.events.as_ref(),
            fields.deps.as_ref(),
        ] {
            expected.push_str(part.map_or("null", String::as_str));
            expected.push('\n');
        }
        let record: Value = serde_json::from_str(&fields.record).unwrap();
        assert_eq!(record["version"], WIRE_VERSION);
    }
    let mut stored = Vec::new();
    for _ in 0..2 {
        let dir = tempdir::TempDir::new("event-file").unwrap();
        let receipt = write_event_file(neutral(&f), dir.path(), RiskLimits::default()).unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&std::fs::read(dir.path().join(RECEIPT_NAME)).unwrap())
                .unwrap(),
            receipt
        );
        let logical = prediction_encoder::LogicalIdentity {
            sha256: receipt["logical"]["sha256"].as_str().unwrap().into(),
            byte_length: receipt["logical"]["byte_length"].as_u64().unwrap(),
            line_count: receipt["logical"]["line_count"].as_u64().unwrap(),
        };
        assert_eq!(logical.line_count, 3 * raw.0.borrow().len() as u64);
        assert_eq!(receipt["entries"], raw.0.borrow().len());
        let mut decoded = Vec::new();
        prediction_encoder::decode_stream(
            std::fs::File::open(dir.path().join(STREAM_NAME)).unwrap(),
            &mut decoded,
            &logical,
            None,
            None,
        )
        .unwrap();
        assert_eq!(String::from_utf8(decoded).unwrap(), expected);
        // Never overwritten.
        assert!(write_event_file(neutral(&f), dir.path(), RiskLimits::default()).is_err());
        stored.push(std::fs::read(dir.path().join(STREAM_NAME)).unwrap());
    }
    assert_eq!(stored[0], stored[1], "rebuilding gives the same file");
    // Machines reuse event files by version. This catches output that changed without one.
    let digest = indexer_types::Sha256::digest(expected.as_bytes())
        .as_hex()
        .to_string();
    assert_eq!(
        (
            replay_transport::event_file::EVENT_FILE_VERSION,
            digest.as_str()
        ),
        (
            1,
            "5ac5241926a7e604b7ef91302bba47efcf0bf0b628699cb12c04880c96eafd36"
        ),
        "publisher output changed: bump EVENT_FILE_VERSION here and in replay/event_file.py, \
         bump REPLAY_SEMANTICS_VERSION, then update this pair"
    );
}

#[test]
fn event_file_failure_or_run_identity_leaves_no_receipt() {
    use replay_transport::event_file::{RECEIPT_NAME, STREAM_NAME, write_event_file};
    let mut f = fixture();
    let dir = tempdir::TempDir::new("event-file").unwrap();
    assert!(write_event_file(config(&f), dir.path(), RiskLimits::default()).is_err());
    corrupt_last_event(&mut f.pin);
    assert!(write_event_file(neutral(&f), dir.path(), RiskLimits::default()).is_err());
    assert!(!dir.path().join(STREAM_NAME).exists() && !dir.path().join(RECEIPT_NAME).exists());
}
