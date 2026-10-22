//! G1: the Rust output is byte-identical to `replay/research/series.py` +
//! `jsonio.dumps` on a hand-authored stream. The expected bytes were generated once
//! by `tests/golden/generate.py` and are committed.

use research_series::{Config, SeriesBuilder, TileKind};
use std::fs;
use std::path::PathBuf;

fn golden() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/golden")
}

fn run(variant: &str, chunk: usize) {
    let dir = golden().join(variant);
    let stream = fs::read(golden().join("transitions.ndjson")).unwrap();
    let mut builder =
        SeriesBuilder::new(Config::from_json(&fs::read(dir.join("config.json")).unwrap()).unwrap())
            .unwrap();
    for piece in stream.chunks(chunk) {
        builder.push(piece).unwrap();
    }
    let overview = builder.finish().unwrap();
    assert_eq!(
        overview,
        fs::read(dir.join("overview.json")).unwrap(),
        "{variant} overview (chunk {chunk})"
    );

    let index: serde_json::Value =
        serde_json::from_slice(&fs::read(dir.join("tiles.json")).unwrap()).unwrap();
    let expected: Vec<u64> = index["1s"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m.as_str().unwrap().parse().unwrap())
        .collect();
    assert_eq!(builder.tiles(), expected, "{variant} tile index");
    assert_eq!(index["raw"], index["1s"]);
    for minute in &expected {
        for (kind, name) in [(TileKind::OneSecond, "1s"), (TileKind::Raw, "raw")] {
            let want = fs::read(dir.join(format!("tile_{name}_{minute}.json"))).unwrap();
            assert_eq!(
                builder.tile(kind, *minute).unwrap(),
                want,
                "{variant} tile {name} {minute} (chunk {chunk})"
            );
        }
    }
    // Every other minute is not a tile.
    for minute in 0..20u64 {
        if !expected.contains(&minute) {
            assert!(
                builder.tile(TileKind::Raw, minute).is_err(),
                "{variant} minute {minute}"
            );
        }
    }
}

#[test]
fn minute_tiles_match_python_bytes() {
    // Whole, a prime size that splits every line, and one byte at a time.
    for chunk in [usize::MAX, 4099, 7, 1] {
        run("minute", chunk);
    }
}

#[test]
fn wide_tiles_match_python_bytes() {
    for chunk in [usize::MAX, 65, 1] {
        run("wide", chunk);
    }
}

#[test]
fn tile_needs_a_finished_pass() {
    let dir = golden().join("minute");
    let builder =
        SeriesBuilder::new(Config::from_json(&fs::read(dir.join("config.json")).unwrap()).unwrap())
            .unwrap();
    assert!(builder.tile(TileKind::Raw, 0).is_err());
}
