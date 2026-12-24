//! One lane's tape: what is written, in what order, and what counts as a repeat.

use std::collections::{BTreeMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::Serialize;
use serde_json::value::RawValue;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::Mutex;

use crate::clock::{random_hex, sample, scope};
use crate::envelope::{Cursor, Envelope};
use crate::segment::{Record, Resume};
use crate::sse::{Event, verbatim};
use crate::writer::Queue;

pub const VENUE: &str = "txline";
/// Messages remembered for telling a repeat: about 12 hours at the odds stream's
/// measured 4.4 a second.
const REMEMBERED: usize = 200_000;
/// A socket that has just opened may be sent history the others are not owed.
const HISTORY: Duration = Duration::from_secs(5);

/// A TxLINE stream and the lane it fills.
pub struct Feed {
    pub lane: &'static str,
    pub stream: &'static str,
    pub path: &'static str,
}

pub const FEEDS: [Feed; 2] = [
    Feed {
        lane: "txline_scores",
        stream: "reference_event",
        path: "/api/scores/stream",
    },
    Feed {
        lane: "txline_odds",
        stream: "public_quote",
        path: "/api/odds/stream",
    },
];

/// What one delivery becomes in `raw_payload`: the event's own fields, exact text.
#[derive(Serialize)]
struct Payload<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    event: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    comment: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    data: Option<Box<RawValue>>,
}

struct Socket {
    opened: Instant,
    /// Since when another socket has had a message this one has not been sent.
    owed_since: Option<Instant>,
    reported: Instant,
    messages: u64,
    written: u64,
    repeats: u64,
    heartbeats: u64,
}

struct State {
    epoch: Arc<str>,
    epoch_over: bool,
    opened: Instant,
    local_counter: u64,
    delivery_index: u64,
    last_visible: u64,
    sockets: BTreeMap<usize, Socket>,
    seen: HashSet<[u8; 32]>,
    order: VecDeque<[u8; 32]>,
    last_id: Option<String>,
}

pub struct Lane {
    pub feed: &'static Feed,
    pub queue: Queue,
    /// Fields of `connection_opened` that do not change.
    about: Value,
    /// Held from deciding about a message until it is queued, so two sockets cannot
    /// both decide the same message is new.
    state: Mutex<State>,
}

impl Lane {
    pub fn new(
        feed: &'static Feed,
        queue: Queue,
        resume: Resume,
        sockets: usize,
        fsync: Duration,
    ) -> Result<Self, String> {
        let about = json!({
            "path": feed.path,
            "sockets": sockets,
            "fsync_interval_seconds": fsync.as_secs_f64(),
            "repaired_bytes_on_start": resume.repaired_bytes,
            "clock_scope": scope(feed.lane)?,
        });
        let state = State {
            epoch: random_hex(16).into(),
            epoch_over: false,
            opened: Instant::now(),
            local_counter: 0,
            delivery_index: resume.last_delivery_index,
            last_visible: resume.last_visible_ns.unwrap_or(0),
            sockets: BTreeMap::new(),
            seen: HashSet::new(),
            order: VecDeque::new(),
            last_id: None,
        };
        Ok(Lane {
            feed,
            queue,
            about,
            state: Mutex::new(state),
        })
    }

    /// Stamps one record and queues it. Between the clock and the queue nothing waits,
    /// so tape order is receive order.
    async fn write(
        &self,
        state: &mut State,
        stream: &str,
        kind: &str,
        payload: &str,
    ) -> Result<(), String> {
        let place = self.queue.place().await?;
        let (visible_ns, monotonic_ns) = sample();
        if visible_ns < state.last_visible {
            eprintln!(
                "{}: the wall clock went back {} ns",
                self.feed.lane,
                state.last_visible - visible_ns
            );
        }
        state.last_visible = visible_ns;
        state.local_counter += 1;
        state.delivery_index += 1;
        let line = Envelope {
            envelope_version: 2,
            delivery_index: state.delivery_index,
            record_id: format!("tx-{}-{}", state.epoch, state.local_counter),
            visible_ns,
            monotonic_ns,
            venue: VENUE,
            stream,
            connection_epoch: &state.epoch,
            local_counter: state.local_counter,
            source_cursor: (kind == "venue_frame").then_some(Cursor {
                r#type: "unsequenced",
                counter: state.local_counter,
            }),
            kind,
            raw_payload: payload,
        }
        .line();
        place.fill(Record {
            line,
            visible_ns,
            delivery_index: state.delivery_index,
            epoch: state.epoch.clone(),
        });
        Ok(())
    }

    /// `detail` is a map, so its keys come out sorted, as in every other lane.
    async fn control(
        &self,
        state: &mut State,
        event: &str,
        mut detail: Value,
        fault: bool,
    ) -> Result<(), String> {
        detail["event"] = event.into();
        let payload = detail.to_string();
        if event != "socket_report" {
            eprintln!("{}: {payload}", self.feed.lane);
        }
        self.write(
            state,
            "process",
            if fault { "fault" } else { "control" },
            &payload,
        )
        .await
    }

    /// The id to continue after. Whatever this repeats is dropped as a repeat.
    pub async fn last_id(&self) -> Option<String> {
        self.state.lock().await.last_id.clone()
    }

    pub async fn opened(&self, index: usize, after: Option<&str>) -> Result<(), String> {
        let mut guard = self.state.lock().await;
        let state = &mut *guard;
        if state.sockets.is_empty() {
            if state.epoch_over {
                state.epoch = random_hex(16).into();
                state.local_counter = 0;
                state.epoch_over = false;
            }
            state.opened = Instant::now();
            self.control(state, "connection_opened", self.about.clone(), false)
                .await?;
        }
        let now = Instant::now();
        state.sockets.insert(
            index,
            Socket {
                opened: now,
                owed_since: None,
                reported: now,
                messages: 0,
                written: 0,
                repeats: 0,
                heartbeats: 0,
            },
        );
        self.control(
            state,
            "socket_opened",
            json!({"socket": index, "last_event_id": after}),
            false,
        )
        .await
    }

    pub async fn event(&self, index: usize, event: Event) -> Result<(), String> {
        let payload = serde_json::to_string(&Payload {
            id: event.id.as_deref(),
            event: event.event.as_deref(),
            comment: event.comment.as_deref(),
            data: event.data.as_deref().map(verbatim),
        })
        .expect("a payload is always serializable");
        let key: [u8; 32] = Sha256::digest(&payload).into();

        let mut guard = self.state.lock().await;
        let state = &mut *guard;
        if event.damaged {
            self.control(state, "frame_not_utf8", json!({"socket": index}), true)
                .await?;
        }
        let Some(id) = event.id else {
            // A heartbeat: evidence about this socket, so each one is kept.
            self.write(state, self.feed.stream, "venue_frame", &payload)
                .await?;
            self.socket(state, index).heartbeats += 1;
            return Ok(());
        };
        if state.seen.contains(&key) {
            let socket = self.socket(state, index);
            socket.messages += 1;
            socket.repeats += 1;
            socket.owed_since = None;
            return Ok(());
        }
        self.write(state, self.feed.stream, "venue_frame", &payload)
            .await?;
        // Only now, with the record queued, is a second copy a repeat.
        state.seen.insert(key);
        state.order.push_back(key);
        if state.order.len() > REMEMBERED {
            if let Some(oldest) = state.order.pop_front() {
                state.seen.remove(&oldest);
            }
        }
        state.last_id = Some(id);
        let now = Instant::now();
        let socket = self.socket(state, index);
        socket.messages += 1;
        socket.written += 1;
        socket.owed_since = None;
        if socket.opened.elapsed() > HISTORY {
            for (_, other) in state
                .sockets
                .iter_mut()
                .filter(|(other, _)| **other != index)
            {
                other.owed_since.get_or_insert(now);
            }
        }
        Ok(())
    }

    fn socket<'a>(&self, state: &'a mut State, index: usize) -> &'a mut Socket {
        state
            .sockets
            .get_mut(&index)
            .expect("events come from an open socket")
    }

    /// Reports when due. `Ok(false)`: this socket is not being sent what another is.
    pub async fn tend(
        &self,
        index: usize,
        report_every: Duration,
        behind_after: Duration,
    ) -> Result<bool, String> {
        let mut guard = self.state.lock().await;
        let state = &mut *guard;
        let socket = self.socket(state, index);
        let keeps_up = socket
            .owed_since
            .is_none_or(|since| since.elapsed() < behind_after);
        if socket.reported.elapsed() >= report_every {
            self.report(state, index).await?;
        }
        Ok(keeps_up)
    }

    async fn report(&self, state: &mut State, index: usize) -> Result<(), String> {
        let socket = self.socket(state, index);
        socket.reported = Instant::now();
        let counts = json!({"socket": index, "messages": socket.messages, "written": socket.written,
                            "repeats": socket.repeats, "heartbeats": socket.heartbeats});
        self.control(state, "socket_report", counts, false).await
    }

    /// Also records an attempt that never opened, which has no socket to report.
    pub async fn closed(
        &self,
        index: usize,
        error: Option<&str>,
        unfinished: usize,
    ) -> Result<(), String> {
        let mut guard = self.state.lock().await;
        self.close(&mut guard, index, error, unfinished).await
    }

    async fn close(
        &self,
        state: &mut State,
        index: usize,
        error: Option<&str>,
        unfinished: usize,
    ) -> Result<(), String> {
        let mut seconds_open = None;
        if state.sockets.contains_key(&index) {
            self.report(state, index).await?;
            seconds_open = state
                .sockets
                .remove(&index)
                .map(|socket| seconds(socket.opened));
        }
        let detail = json!({"socket": index, "reason": if error.is_some() { "failed" } else { "shutdown" },
                            "error": error, "seconds_open": seconds_open, "unfinished_bytes": unfinished});
        self.control(state, "socket_closed", detail, error.is_some())
            .await?;
        if seconds_open.is_some() && state.sockets.is_empty() {
            // From here until the next `connection_opened` nothing was listening.
            let detail = json!({"seconds_open": seconds(state.opened), "records_this_epoch": state.local_counter});
            self.control(state, "connection_closed", detail, false)
                .await?;
            state.epoch_over = true;
        }
        Ok(())
    }

    pub async fn shut_down(&self) -> Result<(), String> {
        let mut guard = self.state.lock().await;
        let open: Vec<usize> = guard.sockets.keys().copied().collect();
        for index in open {
            self.close(&mut guard, index, None, 0).await?;
        }
        Ok(())
    }
}

fn seconds(since: Instant) -> f64 {
    since.elapsed().as_millis() as f64 / 1000.0
}
