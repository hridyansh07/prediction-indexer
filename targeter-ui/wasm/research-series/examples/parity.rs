//! Parity harness (not shipped to the browser): run the crate over an exported bundle
//! and compare the overview and every tile with the bytes `series.py` produced.
//!
//! `cargo run --release --example parity -- <dir>` where `<dir>` holds
//! `transitions.ndjson`, `config.json` and `expected/{overview,tiles,tile_<kind>_<minute>}.json`.
//! With `--write <out>` it also writes its own bytes there, for the Node comparison.

use research_series::{Config, SeriesBuilder, TileKind};
use std::collections::BTreeSet;
use std::fs;
use std::path::PathBuf;
use std::time::Instant;

fn main() {
    let mut args = std::env::args().skip(1);
    let dir = PathBuf::from(args.next().expect("bundle dir"));
    let write = match (args.next().as_deref(), args.next()) {
        (Some("--write"), Some(out)) => Some(PathBuf::from(out)),
        _ => None,
    };
    let config = fs::read(dir.join("config.json")).unwrap();
    let data = fs::read(dir.join("transitions.ndjson")).unwrap();
    let t = Instant::now();
    let mut series = SeriesBuilder::new(Config::from_json(&config).unwrap()).unwrap();
    for chunk in data.chunks(64 * 1024) {
        series.push(chunk).unwrap();
    }
    let overview = series.finish().unwrap();
    let pass = t.elapsed();

    let expected = dir.join("expected");
    let mut mismatches = 0u64;
    let mut compared = 0u64;
    let mut bytes = overview.len() as u64;
    let mut check = |name: &str, got: &[u8]| {
        compared += 1;
        let want = fs::read(expected.join(name)).unwrap();
        if got != want.as_slice() {
            mismatches += 1;
            let at = got
                .iter()
                .zip(&want)
                .position(|(a, b)| a != b)
                .unwrap_or(got.len().min(want.len()));
            eprintln!(
                "MISMATCH {name}: got {} bytes, want {}, first difference at byte {at}",
                got.len(),
                want.len()
            );
        }
    };
    check("overview.json", &overview);
    if let Some(out) = &write {
        fs::create_dir_all(out).unwrap();
        fs::write(out.join("overview.json"), &overview).unwrap();
    }
    let minutes = series.tiles();
    let mut tile_time = std::time::Duration::ZERO;
    for minute in &minutes {
        for (kind, name) in [(TileKind::OneSecond, "1s"), (TileKind::Raw, "raw")] {
            let t = Instant::now();
            let got = series.tile(kind, *minute).unwrap();
            tile_time += t.elapsed();
            bytes += got.len() as u64;
            check(&format!("tile_{name}_{minute}.json"), &got);
            if let Some(out) = &write {
                fs::write(out.join(format!("tile_{name}_{minute}.json")), &got).unwrap();
            }
        }
    }
    // The expected tile set is exactly the tile index.
    let on_disk: BTreeSet<String> = fs::read_dir(&expected)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .filter(|n| n.starts_with("tile_"))
        .collect();
    let ours: BTreeSet<String> = minutes
        .iter()
        .flat_map(|m| [format!("tile_1s_{m}.json"), format!("tile_raw_{m}.json")])
        .collect();
    if on_disk != ours {
        mismatches += 1;
        eprintln!(
            "MISMATCH tile set: expected {} files, have {}",
            on_disk.len(),
            ours.len()
        );
    }
    let tiles_json = fs::read(expected.join("tiles.json")).unwrap();
    let index: serde_json::Value = serde_json::from_slice(&tiles_json).unwrap();
    let listed: Vec<u64> = index["1s"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m.as_str().unwrap().parse().unwrap())
        .collect();
    if listed != minutes {
        mismatches += 1;
        eprintln!("MISMATCH tile index");
    }
    println!(
        "{} decoded_bytes={} overview_bytes={} tiles={} files_compared={} bytes_out={} mismatches={} pass_ms={} all_tiles_ms={} per_tile_ms={:.3}",
        dir.file_name().unwrap().to_string_lossy(),
        data.len(),
        overview.len(),
        minutes.len(),
        compared,
        bytes,
        mismatches,
        pass.as_millis(),
        tile_time.as_millis(),
        tile_time.as_secs_f64() * 1000.0 / (minutes.len() * 2).max(1) as f64
    );
    if mismatches > 0 {
        std::process::exit(1);
    }
}
