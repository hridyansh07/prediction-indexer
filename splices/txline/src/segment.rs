//! One UTC-aligned segment and the seal that commits it.
//!
//! The Rust twin of `splices/common/segment.py`: same names, same seal, same commit
//! order. `indexer-segment` reads both and is what the tests check this against.

use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use indexer_types::envelope::EnvelopeView;
use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::clock::{NANOSECONDS, random_hex, stamp, wall_ns};

const OPEN: &str = ".ndjson.open";
const DATA: &str = ".ndjson";

/// One encoded envelope and the fields its seal needs.
pub struct Record {
    pub line: Vec<u8>,
    pub visible_ns: u64,
    pub delivery_index: u64,
    pub epoch: Arc<str>,
}

#[derive(Clone, Copy, Debug, Default, Serialize)]
pub struct Metrics {
    pub queue_capacity: u64,
    pub queue_high_water: u64,
    pub queue_full_events: u64,
    pub fsync_interval_seconds: f64,
}

#[derive(Debug, Serialize)]
pub struct Seal {
    pub seal_version: u64,
    pub lane_id: String,
    pub window_start_ns: u64,
    pub window_end_ns: u64,
    pub data_file: String,
    pub byte_length: u64,
    pub line_count: u64,
    pub sha256: String,
    pub first_delivery_index: Option<u64>,
    pub last_delivery_index: Option<u64>,
    pub first_visible_ns: Option<u64>,
    pub last_visible_ns: Option<u64>,
    pub visible_non_decreasing: bool,
    pub delivery_index_dense: bool,
    pub segment_id: String,
    pub segment_index: u64,
    pub seal_reason: String,
    pub ordering_status: &'static str,
    pub epochs: Vec<String>,
    pub repaired_bytes: u64,
    pub created_ns: u64,
    pub writer_version: u64,
    #[serde(flatten)]
    pub metrics: Option<Metrics>,
}

/// Everything a seal asserts, kept up as bytes land so that sealing never rereads.
struct Tally {
    digest: Sha256,
    bytes: u64,
    lines: u64,
    first: Option<(u64, u64)>, // (delivery_index, visible_ns)
    last: Option<(u64, u64)>,
    /// The previous segment's last receive time, so a restart boundary is checked too.
    previous_visible: Option<u64>,
    non_decreasing: bool,
    dense: bool,
    epochs: Vec<String>,
}

impl Tally {
    fn new(previous_visible: Option<u64>) -> Self {
        Tally {
            digest: Sha256::new(),
            bytes: 0,
            lines: 0,
            first: None,
            last: None,
            previous_visible,
            non_decreasing: true,
            dense: true,
            epochs: Vec::new(),
        }
    }

    fn observe(&mut self, line: &[u8], visible_ns: u64, delivery_index: u64, epoch: &str) {
        self.digest.update(line);
        self.bytes += line.len() as u64;
        self.lines += 1;
        let before = self
            .last
            .map(|(_, visible)| visible)
            .or(self.previous_visible);
        self.non_decreasing &= before.is_none_or(|before| visible_ns >= before);
        self.dense &= self
            .last
            .is_none_or(|(index, _)| delivery_index == index + 1);
        self.first.get_or_insert((delivery_index, visible_ns));
        self.last = Some((delivery_index, visible_ns));
        if self.epochs.last().is_none_or(|last| last != epoch) {
            self.epochs.push(epoch.to_owned());
        }
    }
}

struct Name {
    lane: String,
    start_ns: u64,
    end_ns: u64,
    index: u64,
    id: String,
}

pub struct SegmentWriter {
    name: Name,
    directory: PathBuf,
    stem: String,
    file: File,
    tally: Tally,
    fsync_every: Duration,
    last_fsync: Instant,
    unsynced: bool,
}

fn context<T>(what: &str, path: &Path, result: std::io::Result<T>) -> Result<T, String> {
    result.map_err(|error| format!("{what} {}: {error}", path.display()))
}

fn lane_directory(root: &Path, lane: &str) -> PathBuf {
    root.join(format!("lane={lane}"))
}

pub fn sync_directory(path: &Path) -> Result<(), String> {
    context(
        "syncing directory",
        path,
        File::open(path).and_then(|directory| directory.sync_all()),
    )
}

impl SegmentWriter {
    pub fn open(
        root: &Path,
        lane: &str,
        start_ns: u64,
        segment_seconds: u64,
        fsync_every: Duration,
        previous_visible: Option<u64>,
    ) -> Result<Self, String> {
        let (day, moment) = stamp(start_ns);
        let directory = lane_directory(root, lane).join(format!("date={day}"));
        context("creating", &directory, std::fs::create_dir_all(&directory))?;
        // Read from disk: a process that died in this window left its segment there.
        let prefix = format!("{moment}-");
        let index = names(&directory)?
            .iter()
            .filter(|name| {
                name.starts_with(&prefix) && (name.ends_with(DATA) || name.ends_with(OPEN))
            })
            .count() as u64;
        let id = random_hex(4);
        let stem = format!("{moment}-{index:03}-{id}");
        let path = directory.join(format!("{stem}{OPEN}"));
        let file = context(
            "creating",
            &path,
            OpenOptions::new().append(true).create_new(true).open(&path),
        )?;
        Ok(SegmentWriter {
            name: Name {
                lane: lane.to_owned(),
                start_ns,
                end_ns: start_ns + segment_seconds * NANOSECONDS,
                index,
                id,
            },
            directory,
            stem,
            file,
            tally: Tally::new(previous_visible),
            fsync_every,
            last_fsync: Instant::now(),
            unsynced: false,
        })
    }

    pub fn end_ns(&self) -> u64 {
        self.name.end_ns
    }

    pub fn last_visible(&self) -> Option<u64> {
        self.tally
            .last
            .map(|(_, visible)| visible)
            .or(self.tally.previous_visible)
    }

    /// Writes the batch whole or not at all. After an error the file ends where it did
    /// before, so the same batch can be tried again.
    pub fn write(&mut self, records: &[Record]) -> Result<(), String> {
        let bytes: Vec<u8> = records
            .iter()
            .flat_map(|record| record.line.iter().copied())
            .collect();
        if let Err(error) = self.file.write_all(&bytes) {
            self.file
                .set_len(self.tally.bytes)
                .and_then(|()| self.file.sync_all())
                .map_err(|rollback| {
                    format!("writing {}: {error}; rolling back: {rollback}", self.stem)
                })?;
            return Err(format!("writing {}: {error}", self.stem));
        }
        for record in records {
            self.tally.observe(
                &record.line,
                record.visible_ns,
                record.delivery_index,
                &record.epoch,
            );
        }
        self.unsynced |= !records.is_empty();
        Ok(())
    }

    /// `quiet`: nothing is waiting, so no later write would trigger the interval.
    pub fn sync(&mut self, quiet: bool) -> Result<(), String> {
        if self.unsynced && (quiet || self.last_fsync.elapsed() >= self.fsync_every) {
            self.file
                .sync_all()
                .map_err(|error| format!("syncing {}: {error}", self.stem))?;
            self.last_fsync = Instant::now();
            self.unsynced = false;
        }
        Ok(())
    }

    pub fn seal(self, reason: &str, metrics: Metrics) -> Result<Seal, String> {
        self.file
            .sync_all()
            .map_err(|error| format!("syncing {}: {error}", self.stem))?;
        let data = self.directory.join(format!("{}{DATA}", self.stem));
        let open = self.directory.join(format!("{}{OPEN}", self.stem));
        context("renaming", &open, std::fs::rename(&open, &data))?;
        sync_directory(&self.directory)?;
        commit(&data, self.name, self.tally, reason, 0, Some(metrics))
    }
}

/// Publishes the seal of a data file that is already durable under its final name.
fn commit(
    data: &Path,
    name: Name,
    tally: Tally,
    reason: &str,
    repaired_bytes: u64,
    metrics: Option<Metrics>,
) -> Result<Seal, String> {
    let seal = Seal {
        seal_version: 1,
        lane_id: name.lane,
        window_start_ns: name.start_ns,
        window_end_ns: name.end_ns,
        data_file: file_name(data)?,
        byte_length: tally.bytes,
        line_count: tally.lines,
        sha256: format!("{:x}", tally.digest.finalize()),
        first_delivery_index: tally.first.map(|first| first.0),
        last_delivery_index: tally.last.map(|last| last.0),
        first_visible_ns: tally.first.map(|first| first.1),
        last_visible_ns: tally.last.map(|last| last.1),
        visible_non_decreasing: tally.non_decreasing,
        delivery_index_dense: tally.dense,
        segment_id: name.id,
        segment_index: name.index,
        seal_reason: reason.to_owned(),
        ordering_status: if tally.non_decreasing {
            "ok"
        } else {
            "visible_clock_regression"
        },
        epochs: tally.epochs,
        repaired_bytes,
        created_ns: wall_ns(),
        writer_version: 1,
        metrics,
    };
    let path = indexer_segment::seal_path_for(data).ok_or("not a segment path")?;
    let directory = path.parent().ok_or("a segment has a directory")?;
    let temporary = directory.join(format!(".{}.tmp", file_name(&path)?));
    // Through a map, which sorts the keys as the Python writer does.
    let document = serde_json::to_value(&seal).map_err(|error| error.to_string())?;
    let text = format!("{document:#}\n");
    let written = File::create(&temporary).and_then(|mut file| {
        file.write_all(text.as_bytes())?;
        file.sync_all()
    });
    context("writing", &temporary, written)?;
    context("renaming", &temporary, std::fs::rename(&temporary, &path))?;
    sync_directory(directory)?;
    Ok(seal)
}

fn file_name(path: &Path) -> Result<String, String> {
    path.file_name()
        .and_then(|name| name.to_str())
        .map(str::to_owned)
        .ok_or_else(|| format!("unreadable file name: {}", path.display()))
}

/// File names in a directory, sorted; none if it does not exist.
fn names(directory: &Path) -> Result<Vec<String>, String> {
    let entries = match std::fs::read_dir(directory) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        entries => context("listing", directory, entries)?,
    };
    let mut names = Vec::new();
    for entry in entries {
        names.extend(
            context("listing", directory, entry)?
                .file_name()
                .into_string(),
        );
    }
    names.sort();
    Ok(names)
}

/// Where a restarting recorder continues.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Resume {
    pub last_delivery_index: u64,
    pub last_visible_ns: Option<u64>,
    pub repaired_bytes: u64,
}

/// Seals what a dead process left open and finds the last record of the lane.
pub fn recover(root: &Path, lane: &str, segment_seconds: u64) -> Result<Resume, String> {
    let mut resume = Resume::default();
    let base = lane_directory(root, lane);
    for day in names(&base)?
        .iter()
        .filter(|name| name.starts_with("date="))
    {
        let directory = base.join(day);
        for name in names(&directory)? {
            let path = directory.join(&name);
            let last = if name.ends_with(OPEN) || name.ends_with(DATA) && !has_seal(&path) {
                let seal = seal_orphan(&path, lane, segment_seconds)?;
                resume.repaired_bytes += seal.repaired_bytes;
                seal.last_delivery_index.zip(seal.last_visible_ns)
            } else if name.ends_with(DATA) {
                let size = context("reading", &path, std::fs::metadata(&path))?.len();
                match indexer_segment::read_seal(&path) {
                    Ok(seal) if seal.byte_length == size => {
                        seal.last_delivery_index.zip(seal.last_visible_ns)
                    }
                    // The tape is the authority where a seal cannot be believed.
                    _ => read_tape(&path, None)?.0.last,
                }
            } else {
                None
            };
            if let Some((index, visible)) =
                last.filter(|(index, _)| *index > resume.last_delivery_index)
            {
                resume.last_delivery_index = index;
                resume.last_visible_ns = Some(visible);
            }
        }
    }
    Ok(resume)
}

fn has_seal(data: &Path) -> bool {
    indexer_segment::seal_path_for(data).is_some_and(|path| path.exists())
}

/// Reads every whole record. Returns the tally and the bytes after the last newline.
fn read_tape(path: &Path, previous_visible: Option<u64>) -> Result<(Tally, u64), String> {
    let mut reader = BufReader::new(context("opening", path, File::open(path))?);
    let (mut tally, mut line) = (Tally::new(previous_visible), Vec::new());
    loop {
        line.clear();
        let read = context("reading", path, reader.read_until(b'\n', &mut line))? as u64;
        if line.last() != Some(&b'\n') {
            return Ok((tally, read));
        }
        let record = EnvelopeView::parse(&line)
            .map_err(|error| format!("{} record {}: {error}", path.display(), tally.lines + 1))?;
        tally.observe(
            &line,
            record.visible_ns.ns(),
            record.delivery_index,
            record.connection_epoch.as_str(),
        );
    }
}

fn seal_orphan(path: &Path, lane: &str, segment_seconds: u64) -> Result<Seal, String> {
    let name = file_name(path)?;
    let stem = name
        .strip_suffix(OPEN)
        .or_else(|| name.strip_suffix(DATA))
        .unwrap_or(&name);
    let parts: Vec<&str> = stem.split('-').collect();
    let [moment, index, id] = parts[..] else {
        return Err(format!("unreadable segment name: {name}"));
    };
    let index = index
        .parse()
        .map_err(|_| format!("unreadable segment name: {name}"))?;
    let (tally, torn) = read_tape(path, None)?;
    // The window comes from the name; `stamp` is the only spelling accepted.
    let start_ns =
        parse_moment(moment).ok_or_else(|| format!("unreadable segment name: {name}"))?;
    let file = context("opening", path, OpenOptions::new().write(true).open(path))?;
    if torn > 0 {
        // Never a committed byte: a record counts once its newline is on disk.
        context("truncating", path, file.set_len(tally.bytes))?;
    }
    context("syncing", path, file.sync_all())?;
    let directory = path.parent().ok_or("a segment has a directory")?;
    let data = directory.join(format!("{stem}{DATA}"));
    if data != path {
        context("renaming", path, std::fs::rename(path, &data))?;
        sync_directory(directory)?;
    }
    let end_ns = start_ns + segment_seconds * NANOSECONDS;
    let name = Name {
        lane: lane.to_owned(),
        start_ns,
        end_ns,
        index,
        id: id.to_owned(),
    };
    commit(&data, name, tally, "recovery", torn, None)
}

fn parse_moment(text: &str) -> Option<u64> {
    let field = |from: usize, to: usize| text.get(from..to)?.parse::<u64>().ok();
    let (year, month, day) = (field(0, 4)?, field(4, 6)?, field(6, 8)?);
    // Walk from an estimate that is never late to the day whose stamp matches.
    let estimate =
        (year.checked_sub(1970)? * 365 + month.checked_sub(1)? * 28 + day.checked_sub(1)?) * 86_400;
    let clock = field(9, 11)? * 3600 + field(11, 13)? * 60 + field(13, 15)?;
    (0..60)
        .map(|days| (estimate + days * 86_400 + clock) * NANOSECONDS)
        .find(|ns| stamp(*ns).1 == text)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_read_back_to_their_window() {
        for seconds in [
            0,
            951_782_400,
            1_798_106_400,
            1_798_760_000 / 1800 * 1800,
            1_861_920_000,
            4_102_444_800 - 1800,
        ] {
            let ns = seconds * NANOSECONDS;
            assert_eq!(parse_moment(&stamp(ns).1), Some(ns), "{}", stamp(ns).1);
        }
        assert_eq!(parse_moment("20261332T000000000000"), None);
        assert_eq!(parse_moment("nonsense"), None);
    }
}
