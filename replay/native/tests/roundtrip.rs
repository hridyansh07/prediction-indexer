//! Offline checks that need no Python; `replay/tests/test_cut_file.py` compares with the plain decoder.
use replay_cutfile::{
    book::Core,
    convert::{Binding, convert, digest, plans},
    model::{Decision, Num, Op, Trans},
    reader::CutReader,
};
use std::{collections::BTreeMap, path::PathBuf};

const KEY: &str = r#""instrument":"venue:a","orientation":"outcome""#;

fn number(atoms: u64, scale: u32, unit: &str) -> String {
    format!(r#"{{"atoms":"{atoms}","scale":"{scale}","unit":"{unit}"}}"#)
}
fn reference(n: u64) -> String {
    format!(
        r#"{{"address":{{"canonical_seq":"{n}","delivery_index":"{n}","event_index":"0","lane":"l"}},"order_ns":"{n}","pin":{{"derivative_address":"d","receipt_sha256":"r"}},"visible_ns":"{n}"}}"#
    )
}
fn record(kind: &str, body: &str, sequence: usize) -> String {
    format!(
        r#"{{"attempt_id":"event-file","body":{body},"kind":"{kind}","run_id":"event-file","sequence":"{sequence}","version":"4"}}"#
    )
}

/// One snapshot, one operation with a trade beside it, one invalidation.
fn event_file() -> Vec<String> {
    let initial = r#"{"plans":[{"instrument":"venue:a","orientation":"outcome","price_scale":"3"}]}"#;
    let decisions = [
        r#"{"asks":[["600","5"]],"bids":[["400","7"],["500","2"]],"kind":"snapshot"}"#.to_string(),
        format!(
            r#"{{"kind":"operations","operations":[{{"book_hash":null,"change":{{"kind":"decrease","value":{}}},{KEY},"price":{},"side":"bid"}}]}}"#,
            number(2, 6, "contracts"),
            number(500, 3, "quote_per_contract")
        ),
        r#"{"kind":"invalidation","reason":{"kind":"connection_closed"}}"#.to_string(),
    ];
    let trade = format!(
        r#"{{"disposition":"observed","event":{{"kind":"trade","value":{{"aggressor":"bid",{KEY},"price":{},"quantity":{},"venue_time":null}}}},"reference":{}}}"#,
        number(500, 3, "quote_per_contract"),
        number(2, 6, "contracts"),
        reference(9)
    );
    let mut lines = vec![record("initial", initial, 0), "null".into(), "null".into()];
    for (i, decision) in decisions.iter().enumerate() {
        let n = i as u64 + 1;
        let address = format!(r#"{{"canonical_seq":"{n}","delivery_index":"{n}","event_index":"0","lane":"l"}}"#);
        let body = format!(
            r#"{{"book_transitions":[{{"decision":{decision},"key":{{{KEY}}},"previous_revision":"{i}","revision":"{n}"}}],"origin":{{"first":{address},"kind":"group","last":{address},"pin":{{"derivative_address":"d","receipt_sha256":"r"}},"visible_ns":"{n}"}},"risk_sequence":"{n}"}}"#
        );
        lines.push(record("cut", &body, i + 1));
        lines.push(format!(r#"{{"market_events":[{}]}}"#, if i == 1 { trade.as_str() } else { "" }));
        lines.push(format!(r#"[{{"anchor":{},"epoch":"one","through":{}}}]"#, reference(n), reference(n)));
    }
    let mut book = Core::new(3);
    book.apply(&Trans { book: 0, prev: 0, rev: 1, decision: Decision::Invalid(0) }).unwrap();
    book.apply(&Trans { book: 0, prev: 1, rev: 2, decision: Decision::Invalid(0) }).unwrap();
    book.apply(&Trans { book: 0, prev: 2, rev: 3, decision: Decision::Invalid(0) }).unwrap();
    let books = digest(&plans(&lines[0]).unwrap(), &[&book]);
    lines.push(record("terminal", &format!(r#"{{"books_sha256":"{books}","cuts":"3","risk_cuts":"3"}}"#), 4));
    lines.extend(["null".into(), "null".into()]);
    lines
}

fn directory(name: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!("replay-cutfile-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&path);
    std::fs::create_dir_all(&path).unwrap();
    path
}
fn build(directory: &std::path::Path, lines: &[String]) -> Result<String, String> {
    let text = lines.iter().map(|l| format!("{l}\n")).collect::<String>();
    let mut stored = Vec::new();
    let identity = prediction_encoder::encode_stream(text.as_bytes(), &mut stored, 3).unwrap();
    let (stream, out) = (directory.join("stream"), directory.join("out"));
    std::fs::write(&stream, stored).unwrap();
    let binding = Binding {
        logical_sha256: identity.logical.sha256,
        logical_bytes: identity.logical.byte_length,
        lines: identity.logical.line_count,
        stored_sha256: identity.stored.sha256,
        stored_bytes: identity.stored.byte_length,
    };
    let out = out.to_str().unwrap().to_string();
    convert(stream.to_str().unwrap(), &out, binding).map(|_| out)
}

#[test]
fn sections_are_read_only_when_asked_for() {
    let directory = directory("sections");
    let path = build(&directory, &event_file()).unwrap();
    for (events, deps) in [(false, false), (true, false), (false, true), (true, true)] {
        let (mut reader, footer) = CutReader::open(&path, events, deps).unwrap();
        assert_eq!(footer.entries, 5);
        let mut cuts = Vec::new();
        while let Some(cut) = reader.read().unwrap() {
            cuts.push(cut)
        }
        assert_eq!(cuts.iter().map(|c| c.risk).collect::<Vec<_>>(), [1, 2, 3]);
        assert_eq!(cuts[1].events.len(), usize::from(events));
        assert_eq!(cuts[1].deps.len(), usize::from(deps));
        assert!(matches!(&cuts[1].trans[0].decision, Decision::Ops(v) if v[0].price.atoms == 500));
    }
    std::fs::remove_dir_all(directory).unwrap();
}

#[test]
fn a_changed_line_or_byte_never_becomes_a_cut_file() {
    let directory = directory("changed");
    let good = event_file();
    for (line, from, to) in [
        (3, "\"5\"", "\"05\""), // not what the publisher would write
        (3, "\"revision\":\"1\"", "\"revision\":\"2\""),
        (6, "\"atoms\":\"2\"", "\"atoms\":\"3\""), // below zero
        (6, "\"sequence\":\"2\"", "\"sequence\":\"3\""),
        (7, "\"trade\"", "\"other\""),
        (12, "\"cuts\":\"3\"", "\"cuts\":\"4\""),
        (12, "\"books_sha256\":\"", "\"books_sha256\":\"0"),
    ] {
        let mut lines = good.clone();
        assert!(lines[line].contains(from), "{line} {from}");
        lines[line] = lines[line].replacen(from, to, 1);
        assert!(build(&directory, &lines).is_err(), "{line} {from}");
        assert!(!directory.join("out").exists() && !directory.join("out.open").exists());
    }
    assert!(build(&directory, &good[..12]).is_err());
    let path = build(&directory, &good).unwrap();
    let bytes = std::fs::read(&path).unwrap();
    for at in [0, 9, bytes.len() / 2, bytes.len() - 36, bytes.len() - 1] {
        let mut damaged = bytes.clone();
        damaged[at] ^= 1;
        std::fs::write(&path, damaged).unwrap();
        assert!(CutReader::open(&path, true, true).is_err(), "byte {at}");
    }
    std::fs::remove_dir_all(directory).unwrap();
}

#[test]
fn dense_and_sparse_books_walk_like_a_sorted_map() {
    for scale in [2, 4, 6] {
        let limit = 10u64.pow(scale);
        let (mut core, mut model) = (Core::new(scale), [BTreeMap::new(), BTreeMap::new()]);
        core.apply(&Trans { book: 0, prev: 0, rev: 1, decision: Decision::Snapshot { bids: vec![], asks: vec![] } })
            .unwrap();
        let mut state = 7u64;
        let mut random = |n: u64| {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (state >> 33) % n
        };
        for step in 1..4000 {
            let (side, price) = (random(2) as u8, [0, limit, random(limit + 1), random(64)][random(4) as usize]);
            let quantity = random(3) * random(50);
            let op = Op {
                hash: 0,
                change: 0,
                qty: Num { atoms: quantity, scale: 6 },
                book: 0,
                price: Num { atoms: price, scale: scale as u8 },
                side,
            };
            core.apply(&Trans { book: 0, prev: step, rev: step + 1, decision: Decision::Ops(vec![op]) }).unwrap();
            let levels = &mut model[side as usize];
            if quantity == 0 {
                levels.remove(&price)
            } else {
                levels.insert(price, quantity)
            };
            for (s, levels) in model.iter().enumerate() {
                let mut sorted: Vec<(u64, u64)> = levels.iter().map(|(p, q)| (*p, *q)).collect();
                if s == 0 {
                    sorted.reverse()
                }
                assert_eq!(core.top(s), sorted.first().copied());
                let atoms = random(400) as i128;
                let mut left = atoms;
                let mut want = Vec::new();
                for level in &sorted {
                    want.push(*level);
                    left -= level.1 as i128;
                    if left <= 0 {
                        break;
                    }
                }
                assert_eq!(core.reach(s, atoms), want);
                assert_eq!(core.quantity(s, price), Some(levels.get(&price).copied().unwrap_or(0)));
            }
        }
        assert_eq!(core.quantity(0, limit + 1), if scale <= 4 { None } else { Some(0) });
    }
}
