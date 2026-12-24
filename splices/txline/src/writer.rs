//! One lane's writer thread: the only code that touches its files.
//!
//! Records and segment boundaries travel through one bounded queue, so a boundary
//! cannot overtake a record. A full queue makes the sockets wait; nothing is dropped.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread::JoinHandle;
use std::time::Duration;

use tokio::sync::mpsc::{Permit, Receiver, Sender, channel, error::TryRecvError};

use crate::clock::{NANOSECONDS, wall_ns, window_start};
use crate::segment::{Metrics, Record, SegmentWriter};

const BATCH: usize = 512;
/// How often a refused write is tried again, a second apart, before giving up.
const WRITE_ATTEMPTS: u32 = 10;

enum Item {
    Record(Record),
    /// A window that has begun, so that a quiet lane still seals the last one.
    Boundary(u64),
}

#[derive(Clone)]
pub struct Settings {
    pub root: PathBuf,
    pub segment_seconds: u64,
    pub queue_capacity: usize,
    pub fsync_every: Duration,
}

#[derive(Default)]
struct Pressure {
    high_water: AtomicU64,
    full_events: AtomicU64,
}

#[derive(Clone)]
pub struct Queue {
    items: Sender<Item>,
    pressure: Arc<Pressure>,
    segment_seconds: u64,
}

/// A place in the queue. Taking it first is what lets a record be stamped and queued
/// in one step, so that receive times never run backwards on the tape.
pub struct Place<'a> {
    permit: Permit<'a, Item>,
    queue: &'a Queue,
}

impl Place<'_> {
    pub fn fill(self, record: Record) {
        self.permit.send(Item::Record(record));
        let used = self.queue.items.max_capacity() - self.queue.items.capacity();
        self.queue
            .pressure
            .high_water
            .fetch_max(used as u64, Ordering::Relaxed);
    }
}

const STOPPED: &str = "the segment writer stopped";

impl Queue {
    pub async fn place(&self) -> Result<Place<'_>, String> {
        if self.items.capacity() == 0 {
            self.pressure.full_events.fetch_add(1, Ordering::Relaxed);
        }
        let permit = self.items.reserve().await.map_err(|_| STOPPED)?;
        Ok(Place {
            permit,
            queue: self,
        })
    }

    /// Announces each window as it begins. Returns only when the writer is gone.
    pub async fn announce_windows(&self) -> String {
        let mut next =
            window_start(wall_ns(), self.segment_seconds) + self.segment_seconds * NANOSECONDS;
        loop {
            let now = wall_ns();
            if now < next {
                tokio::time::sleep(Duration::from_nanos(next - now)).await;
                continue;
            }
            let start = window_start(now, self.segment_seconds);
            if self.items.send(Item::Boundary(start)).await.is_err() {
                return STOPPED.to_owned();
            }
            next = start + self.segment_seconds * NANOSECONDS;
        }
    }
}

/// Starts the thread. It seals and returns once every `Queue` is dropped.
pub fn start(
    settings: Settings,
    lane: &'static str,
    previous_visible: Option<u64>,
) -> Result<(Queue, JoinHandle<Result<(), String>>), String> {
    let (items, received) = channel(settings.queue_capacity);
    let pressure = Arc::new(Pressure::default());
    let queue = Queue {
        items,
        pressure: pressure.clone(),
        segment_seconds: settings.segment_seconds,
    };
    let mut writer = Writer {
        settings,
        lane,
        pressure,
        segment: None,
    };
    writer.open(
        window_start(wall_ns(), writer.settings.segment_seconds),
        previous_visible,
    )?;
    let thread = std::thread::Builder::new()
        .name(lane.to_owned())
        .spawn(move || writer.run(received))
        .map_err(|error| format!("starting the writer of {lane}: {error}"))?;
    Ok((queue, thread))
}

struct Writer {
    settings: Settings,
    lane: &'static str,
    pressure: Arc<Pressure>,
    segment: Option<SegmentWriter>,
}

impl Writer {
    fn run(mut self, mut received: Receiver<Item>) -> Result<(), String> {
        while let Some(first) = received.blocking_recv() {
            let mut batch = vec![first];
            let mut quiet = false;
            while batch.len() < BATCH && !quiet {
                match received.try_recv() {
                    Ok(item) => batch.push(item),
                    Err(TryRecvError::Empty | TryRecvError::Disconnected) => quiet = true,
                }
            }
            self.apply(batch)?;
            self.segment().sync(quiet)?;
        }
        self.seal("shutdown").map(drop)
    }

    fn segment(&mut self) -> &mut SegmentWriter {
        self.segment
            .as_mut()
            .expect("a segment is open until the lane is sealed")
    }

    fn apply(&mut self, batch: Vec<Item>) -> Result<(), String> {
        let mut records = Vec::with_capacity(batch.len());
        for item in batch {
            let at = match &item {
                Item::Record(record) => record.visible_ns,
                Item::Boundary(start) => *start,
            };
            // A record's own receive time decides its window, however late the tick is.
            if at >= self.segment().end_ns() {
                self.write(std::mem::take(&mut records))?;
                let previous = self.seal("boundary")?;
                self.open(window_start(at, self.settings.segment_seconds), previous)?;
            }
            if let Item::Record(record) = item {
                records.push(record);
            }
        }
        self.write(records)
    }

    /// Keeps what the disk refuses and tries again, while the queue holds the rest.
    fn write(&mut self, records: Vec<Record>) -> Result<(), String> {
        let mut attempt = 1;
        while let Err(error) = self.segment().write(&records) {
            eprintln!(
                "{}: write {attempt} of {WRITE_ATTEMPTS} failed: {error}",
                self.lane
            );
            if attempt == WRITE_ATTEMPTS {
                // Not sealed: a seal would claim the tape is complete.
                return Err(format!(
                    "{} accepted records could not be written: {error}",
                    records.len()
                ));
            }
            attempt += 1;
            std::thread::sleep(Duration::from_secs(1));
        }
        Ok(())
    }

    fn open(&mut self, start_ns: u64, previous_visible: Option<u64>) -> Result<(), String> {
        let Settings {
            root,
            segment_seconds,
            fsync_every,
            ..
        } = &self.settings;
        self.segment = Some(SegmentWriter::open(
            root,
            self.lane,
            start_ns,
            *segment_seconds,
            *fsync_every,
            previous_visible,
        )?);
        Ok(())
    }

    /// Returns the lane's last receive time, for the next segment to be checked against.
    fn seal(&mut self, reason: &str) -> Result<Option<u64>, String> {
        let segment = self
            .segment
            .take()
            .expect("a segment is open until the lane is sealed");
        let last_visible = segment.last_visible();
        segment.seal(
            reason,
            Metrics {
                queue_capacity: self.settings.queue_capacity as u64,
                queue_high_water: self.pressure.high_water.load(Ordering::Relaxed),
                queue_full_events: self.pressure.full_events.load(Ordering::Relaxed),
                fsync_interval_seconds: self.settings.fsync_every.as_secs_f64(),
            },
        )?;
        Ok(last_visible)
    }
}
