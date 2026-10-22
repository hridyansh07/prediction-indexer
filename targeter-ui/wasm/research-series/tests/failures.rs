//! G2: every identity check and every validation `series.py` makes fails here too.

use research_series::{Config, SeriesBuilder, SeriesError, TileKind};
use sha2::{Digest, Sha256};

const T0: i64 = 1_800_000_000_000_000_000;
const S: i64 = 1_000_000_000;

fn config(
    stream: &[u8],
    scopes: &[(i64, i64)],
    books: usize,
    extra: impl Fn(&mut serde_json::Value),
) -> Vec<u8> {
    let digest = Sha256::digest(stream);
    let hex: String = digest.iter().map(|b| format!("{b:02x}")).collect();
    let mut doc = serde_json::json!({
        "books": (0..books).map(|i| serde_json::json!({"instrument": i})).collect::<Vec<_>>(),
        "scopes": scopes.iter().map(|(a, b)| serde_json::json!({"start_ns": a.to_string(), "end_ns": b.to_string()})).collect::<Vec<_>>(),
        "series_config": {"max_buckets": 8, "tile_minutes": 1},
        "identity": {"sha256": hex, "byte_length": stream.len(), "records": stream.iter().filter(|b| **b == b'\n').count()},
    });
    extra(&mut doc);
    serde_json::to_vec(&doc).unwrap()
}

fn top(t: i64, book: &str, scope: i64) -> String {
    format!(
        r#"{{"type":"top","t_ns":"{t}","book":{book},"scope":{scope},"validity":"usable","bid":["100"],"ask":["200"],"cut":1}}"#
    )
}

fn trade(t: i64, qty: &str) -> String {
    format!(r#"{{"type":"trade","t_ns":"{t}","book":0,"scope":0,"qty":"{qty}","cut":1}}"#)
}

fn stream(rows: &[String]) -> Vec<u8> {
    let mut out = rows.join("\n").into_bytes();
    out.push(b'\n');
    out
}

/// Push then finish; the first error is the result.
fn run(config: &[u8], data: &[u8]) -> Result<SeriesBuilder, SeriesError> {
    let mut b = SeriesBuilder::new(Config::from_json(config)?)?;
    for piece in data.chunks(97) {
        b.push(piece)?;
    }
    b.finish()?;
    Ok(b)
}

fn scopes() -> Vec<(i64, i64)> {
    vec![(T0, T0 + 100 * S)]
}

fn fixture(rows: &[String]) -> (Vec<u8>, Vec<u8>) {
    let data = stream(rows);
    (config(&data, &scopes(), 2, |_| {}), data)
}

fn expect_err(result: Result<SeriesBuilder, SeriesError>, needle: &str) {
    match result {
        Ok(_) => panic!("expected an error containing {needle:?}"),
        Err(e) => assert!(e.0.contains(needle), "error {:?} lacks {needle:?}", e.0),
    }
}

#[test]
fn baseline_passes() {
    let (c, d) = fixture(&[top(T0, "0", 0), trade(T0 + S, "5"), top(T0 + 2 * S, "1", 0)]);
    let b = run(&c, &d).unwrap();
    assert_eq!(b.tiles(), vec![0, 1]);
}

#[test]
fn identity_sha_length_and_record_mismatches() {
    let (_, d) = fixture(&[top(T0, "0", 0)]);
    let tamper = |f: &dyn Fn(&mut serde_json::Value)| config(&d, &scopes(), 2, f);
    // sha256
    let c = tamper(&|doc| doc["identity"]["sha256"] = serde_json::json!("0".repeat(64)));
    expect_err(
        run(&c, &d),
        "logical identity mismatch (sha256/byte_length)",
    );
    // The same length but different content: flip a digit of the stream itself.
    let mut flipped = d.clone();
    let at = flipped.windows(7).position(|w| w == b"\"cut\":1").unwrap() + 6;
    flipped[at] = b'2';
    let c = config(&d, &scopes(), 2, |_| {});
    expect_err(run(&c, &flipped), "logical identity mismatch");
    // byte_length: expected longer (found at finish) and shorter (found while pushing)
    let c = tamper(&|doc| doc["identity"]["byte_length"] = serde_json::json!(d.len() + 1));
    expect_err(run(&c, &d), "logical identity mismatch");
    let c = tamper(&|doc| doc["identity"]["byte_length"] = serde_json::json!(d.len() - 1));
    expect_err(run(&c, &d), "logical identity mismatch");
    // LF count
    let c = tamper(&|doc| doc["identity"]["records"] = serde_json::json!(2));
    expect_err(run(&c, &d), "record count mismatch");
}

#[test]
fn unterminated_final_line() {
    let mut d = stream(&[top(T0, "0", 0)]);
    d.pop();
    let c = config(&d, &scopes(), 2, |_| {});
    expect_err(run(&c, &d), "unterminated line");
}

#[test]
fn a_failed_pass_stays_failed() {
    let (c, d) = fixture(&[top(T0 + S, "0", 0), top(T0, "0", 0)]);
    let mut b = SeriesBuilder::new(Config::from_json(&c).unwrap()).unwrap();
    assert!(b.push(&d).is_err());
    assert!(b.push(b"").is_err());
    assert!(b.finish().is_err());
    assert!(b.tile(TileKind::Raw, 0).is_err());
}

#[test]
fn row_validation() {
    let cases: Vec<(Vec<String>, &str)> = vec![
        (vec![top(T0 + S, "0", 0), top(T0, "0", 0)], "not in time order"),
        (vec![top(T0 - 1, "0", 0)], "not in time order"), // below capture start (last_t starts at start)
        (vec![top(T0 + 100 * S, "0", 0)], "outside the capture span"),
        (vec![top(T0, "2", 0)], "transitions row book"),
        (vec![top(T0, "-1", 0)], "transitions row book"),
        (vec![top(T0, "\"0\"", 0)], "transitions row book"),
        (vec![top(T0, "true", 0)], "transitions row book"),
        (vec![top(T0, "0.0", 0)], "transitions row book"),
        (vec![top(T0, "0", 1)], "scope"),
        (vec![top(T0, "0", -1)], "scope"),
        (vec![r#"{"type":"quote","t_ns":"1800000000000000000","book":0}"#.into()], "unknown transitions row type"),
        (vec![r#"{"t_ns":"1800000000000000000","book":0}"#.into()], "no type"),
        (vec![r#"{"type":"top","book":0}"#.into()], "no t_ns"),
        (vec![r#"{"type":"top","t_ns":"x","book":0}"#.into()], "t_ns"),
        (vec![r#"{"type":"top","t_ns":"1800000000000000000","book":0,"scope":0,"validity":"usable","ask":["1"]}"#.into()], "no bid"),
        (vec![r#"{"type":"top","t_ns":"1800000000000000000","book":0,"scope":0,"validity":"usable","bid":[],"ask":null}"#.into()], "price atoms"),
        (vec![r#"{"type":"top","t_ns":"1800000000000000000","book":0,"scope":0,"validity":"usable","bid":["1.5"],"ask":null}"#.into()], "price atoms"),
        (vec![r#"{"type":"top","t_ns":"1800000000000000000","book":0,"scope":0,"validity":"usable","bid":["9007199254740992"],"ask":null}"#.into()], "exceeds 2^53 - 1"),
        (vec![r#"{"type":"top","t_ns":"1800000000000000000","book":0,"scope":0,"validity":"usable","bid":["-9007199254740992"],"ask":null}"#.into()], "exceeds 2^53 - 1"),
        (vec![r#"{"type":"trade","t_ns":"1800000000000000000","book":0}"#.into()], "no qty"),
        (vec![trade(T0, "abc")], "qty"),
        (vec![r#"[1,2]"#.into()], "not an object"),
        (vec![r#"{"type":"top""#.into()], "JSON"),
        (vec![r#"{"type":"top"} x"#.into()], "extra data"),
        (vec![r#"{"a":NaN}"#.into()], "JSON"),
        (vec![r#"{"a":"\ud800"}"#.into()], "surrogate"),
        (vec!["".into(), top(T0, "0", 0)], "JSON"),
    ];
    for (rows, needle) in cases {
        let (c, d) = fixture(&rows);
        expect_err(run(&c, &d), needle);
    }
}

#[test]
fn overlong_line() {
    let long = format!(
        r#"{{"type":"trade","t_ns":"{T0}","book":0,"scope":0,"qty":"1","pad":"{}"}}"#,
        "x".repeat(70_000)
    );
    let (c, d) = fixture(&[long]);
    expect_err(run(&c, &d), "max_line_bytes");
    // The same without any LF in sight is caught while buffering.
    let d = vec![b'x'; 70_000];
    let c = config(&d, &scopes(), 2, |_| {});
    expect_err(run(&c, &d), "max_line_bytes");
}

#[test]
fn trade_qty_safe_integer_bound() {
    let big = "9007199254740991";
    // Two trades in one second sum past the bound in the live tile's 1 s bucket.
    let (c, d) = fixture(&[trade(T0 + S, big), trade(T0 + S + 5, "1")]);
    expect_err(run(&c, &d), "trade_qty exceeds 2^53 - 1");
    // Within the bound in every bucket, including a negative that cancels.
    let (c, d) = fixture(&[trade(T0 + S, big), trade(T0 + S + 5, "-1")]);
    run(&c, &d).unwrap();
}

#[test]
fn config_validation() {
    let (_, d) = fixture(&[top(T0, "0", 0)]);
    let build = |scopes: &[(i64, i64)], books: usize, f: fn(&mut serde_json::Value)| {
        run(&config(&d, scopes, books, f), &d)
    };
    expect_err(build(&[], 2, |_| {}), "no transition_scopes");
    expect_err(build(&scopes(), 0, |_| {}), "no transition_books");
    expect_err(build(&[(T0 + 5, T0 + 5)], 2, |_| {}), "scope is empty");
    expect_err(build(&[(T0 + 5, T0)], 2, |_| {}), "scope is empty");
    expect_err(
        build(&[(T0, T0 + 10 * S), (T0 + 5 * S, T0 + 20 * S)], 2, |_| {}),
        "scopes overlap",
    );
    expect_err(
        build(&[(T0 + 10 * S, T0 + 20 * S), (T0, T0 + 5 * S)], 2, |_| {}),
        "scopes overlap",
    );
    expect_err(
        build(&scopes(), 2, |d| {
            d["series_config"]["max_buckets"] = serde_json::json!(0)
        }),
        "max_buckets",
    );
    expect_err(
        build(&scopes(), 2, |d| {
            d["series_config"]["tile_minutes"] = serde_json::json!(0)
        }),
        "tile_minutes",
    );
    expect_err(
        build(&scopes(), 2, |d| {
            d["scopes"][0]["end_ns"] = serde_json::json!("soon")
        }),
        "end_ns",
    );
    expect_err(
        build(&scopes(), 2, |d| {
            d.as_object_mut().unwrap().remove("identity");
        }),
        "identity",
    );
    assert!(Config::from_json(b"{").is_err());
}

#[test]
fn tile_requests_are_checked() {
    let (c, d) = fixture(&[top(T0, "0", 0)]);
    let b = run(&c, &d).unwrap();
    assert!(b.tile(TileKind::OneSecond, 0).is_ok());
    assert!(b.tile(TileKind::Raw, 1).is_ok());
    assert!(b.tile(TileKind::Raw, 2).is_err());
    assert!(TileKind::parse("5s").is_err());
}
