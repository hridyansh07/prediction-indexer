//! The recorder against a small local server. Every record is hand written.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use indexer_segment::{SegmentSeal, discover_segments, validate_sealed_segment};
use indexer_types::envelope::EnvelopeView;
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};
use txline_capture::http::secret;
use txline_capture::recorder::{Config, run};

const KEY: &str = "key-that-must-never-be-written";
const TOKEN: &str = "guest-token-that-must-never-be-written";
const SCORES: &str = "/api/scores/stream";
const ODDS: &str = "/api/odds/stream";

/// One stream connection the recorder opened. Dropping `send` ends the stream.
struct Connection {
    path: String,
    head: String,
    send: Option<mpsc::UnboundedSender<Vec<u8>>>,
}

#[derive(Default)]
struct Served {
    connections: Vec<Connection>,
    sessions: usize,
    /// Statuses to answer the next stream requests with, before accepting any.
    refusals: Vec<u16>,
}

#[derive(Clone, Default)]
struct Server {
    served: Arc<Mutex<Served>>,
}

impl Server {
    async fn start() -> (Self, String) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = Server::default();
        let accepting = server.clone();
        tokio::spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let server = accepting.clone();
                tokio::spawn(async move {
                    let mut buffer = Vec::new();
                    loop {
                        let end = loop {
                            if let Some(end) =
                                buffer.windows(4).position(|four| four == b"\r\n\r\n")
                            {
                                break end + 4;
                            }
                            if stream.read_buf(&mut buffer).await.unwrap_or(0) == 0 {
                                return;
                            }
                        };
                        let head = String::from_utf8(buffer.drain(..end).collect()).unwrap();
                        let path = head.split(' ').nth(1).unwrap().to_owned();
                        let answer = server.answer(&head, &path);
                        let mut chunks = match answer {
                            Ok(chunks) => chunks,
                            Err(text) => {
                                stream.write_all(text.as_bytes()).await.unwrap();
                                continue;
                            }
                        };
                        let start = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n";
                        stream.write_all(start.as_bytes()).await.unwrap();
                        while let Some(bytes) = chunks.recv().await {
                            let mut chunk = format!("{:x}\r\n", bytes.len()).into_bytes();
                            chunk.extend(bytes);
                            chunk.extend(b"\r\n");
                            if stream.write_all(&chunk).await.is_err() {
                                return;
                            }
                        }
                        let _ = stream.write_all(b"0\r\n\r\n").await;
                    }
                });
            }
        });
        (server, url)
    }

    fn answer(&self, head: &str, path: &str) -> Result<mpsc::UnboundedReceiver<Vec<u8>>, String> {
        let mut served = self.served.lock().unwrap();
        if path == "/auth/guest/start" {
            served.sessions += 1;
            let body = format!("{{\"token\":\"{TOKEN}-{}\"}}", served.sessions);
            return Err(format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            ));
        }
        let lower = head.to_lowercase();
        assert!(
            lower.contains(&format!("x-api-token: {KEY}")),
            "the key is sent"
        );
        assert!(
            lower.contains("accept-encoding: identity"),
            "compression is refused"
        );
        if path == ODDS && !served.refusals.is_empty() {
            let status = served.refusals.remove(0);
            return Err(format!("HTTP/1.1 {status} No\r\nContent-Length: 0\r\n\r\n"));
        }
        let (send, chunks) = mpsc::unbounded_channel();
        served.connections.push(Connection {
            path: path.to_owned(),
            head: lower,
            send: Some(send),
        });
        Ok(chunks)
    }

    /// Waits for the `nth` connection to a stream and returns its position.
    async fn wait_for(&self, path: &str, nth: usize) -> usize {
        for _ in 0..500 {
            let found = {
                let served = self.served.lock().unwrap();
                let mut of_path = served
                    .connections
                    .iter()
                    .enumerate()
                    .filter(|(_, c)| c.path == path);
                of_path.nth(nth).map(|(position, _)| position)
            };
            if let Some(position) = found {
                pause(30).await; // for the recorder to see the answer
                return position;
            }
            pause(10).await;
        }
        panic!("connection {nth} to {path} never came");
    }

    async fn send(&self, connection: usize, text: &str) {
        if let Some(send) = &self.served.lock().unwrap().connections[connection].send {
            send.send(text.as_bytes().to_vec()).unwrap();
        }
        pause(20).await;
    }

    fn drop_stream(&self, connection: usize) {
        self.served.lock().unwrap().connections[connection].send = None;
    }

    fn head(&self, connection: usize) -> String {
        self.served.lock().unwrap().connections[connection]
            .head
            .clone()
    }
}

async fn pause(milliseconds: u64) {
    tokio::time::sleep(Duration::from_millis(milliseconds)).await;
}

struct Spool(PathBuf);

impl Spool {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "txline-{name}-{}",
            txline_capture::clock::random_hex(6)
        ));
        std::fs::create_dir_all(&path).unwrap();
        Spool(path)
    }

    /// Every record of a lane, having proved each segment with the ingester's own checks.
    fn read(&self, lane: &str) -> (Vec<SegmentSeal>, Vec<Value>) {
        let (mut seals, mut records) = (Vec::new(), Vec::new());
        for (found, path) in discover_segments(&self.0).unwrap() {
            if found != lane {
                continue;
            }
            seals.push(validate_sealed_segment(lane, &path).unwrap());
            for line in std::fs::read(&path)
                .unwrap()
                .split_inclusive(|byte| *byte == b'\n')
            {
                EnvelopeView::parse(line).unwrap();
                records.push(serde_json::from_slice(line).unwrap());
            }
        }
        let indexes: Vec<u64> = records
            .iter()
            .map(|r: &Value| r["delivery_index"].as_u64().unwrap())
            .collect();
        assert_eq!(
            indexes,
            (1..=records.len() as u64).collect::<Vec<_>>(),
            "no record is missing or repeated"
        );
        assert!(
            records
                .windows(2)
                .all(|two| two[0]["visible_ns"].as_u64() <= two[1]["visible_ns"].as_u64())
        );
        (seals, records)
    }

    fn messages(&self, lane: &str) -> Vec<String> {
        let (_, records) = self.read(lane);
        records
            .iter()
            .filter(|r| r["kind"] == "venue_frame")
            .map(payload)
            .collect()
    }

    fn controls(&self, lane: &str, event: &str) -> Vec<Value> {
        let (_, records) = self.read(lane);
        let parsed = records.iter().filter(|r| r["stream"] == "process");
        let parsed = parsed.map(|r| serde_json::from_str::<Value>(&payload(r)).unwrap());
        parsed.filter(|control| control["event"] == event).collect()
    }
}

impl Drop for Spool {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn payload(record: &Value) -> String {
    record["raw_payload"].as_str().unwrap().to_owned()
}

fn config(url: &str, spool: &Path) -> Config {
    let mut config = Config::new(url.to_owned(), secret(KEY).unwrap(), spool.to_owned());
    config.stagger = Duration::from_millis(20);
    config.backoff = Duration::from_millis(20);
    config.backoff_max = Duration::from_millis(50);
    config
}

struct Running {
    stop: oneshot::Sender<()>,
    task: tokio::task::JoinHandle<Result<(), String>>,
}

fn record(config: Config) -> Running {
    let (stop, stopped) = oneshot::channel::<()>();
    Running {
        stop,
        task: tokio::spawn(run(config, async {
            let _ = stopped.await;
        })),
    }
}

impl Running {
    async fn finish(self) {
        self.stop.send(()).unwrap();
        self.task.await.unwrap().unwrap();
    }
}

fn no_secret_in(directory: &Path) {
    for entry in std::fs::read_dir(directory).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            no_secret_in(&path);
        } else {
            let text = String::from_utf8_lossy(&std::fs::read(&path).unwrap()).into_owned();
            assert!(
                !text.contains(KEY) && !text.contains(TOKEN),
                "a secret is in {}",
                path.display()
            );
        }
    }
}

#[tokio::test]
async fn two_sockets_write_each_message_once_and_untouched() {
    let ((server, url), spool) = (Server::start().await, Spool::new("once"));
    let running = record(config(&url, &spool.0));
    let (first, second) = (
        server.wait_for(ODDS, 0).await,
        server.wait_for(ODDS, 1).await,
    );
    let scores = server.wait_for(SCORES, 0).await;

    server
        .send(
            first,
            "id: 100:0\ndata: {\"Pct\":[\"1.50\", 2.0],\"N\":\"é\"}\n\n",
        )
        .await;
    server
        .send(
            second,
            "id: 100:0\ndata: {\"Pct\":[\"1.50\", 2.0],\"N\":\"é\"}\n\n",
        )
        .await;
    // The slower socket is first this time, and the message arrives in pieces.
    server.send(second, "id: 100:1\nda").await;
    server.send(second, "ta: {\"Pct\":[]}\n\nid: 100").await;
    server
        .send(first, "id: 100:1\ndata: {\"Pct\":[]}\n\n")
        .await;
    // The same id with other contents is not a repeat.
    server
        .send(first, "id: 100:1\ndata: {\"Pct\":[1]}\n\n")
        .await;
    server
        .send(first, "event: heartbeat\ndata: {\"Ts\":7}\n\n")
        .await;
    server.send(scores, "id: 5:0\ndata: not json\n\n").await;
    running.finish().await;

    assert_eq!(
        spool.messages("txline_odds"),
        [
            r#"{"id":"100:0","data":{"Pct":["1.50", 2.0],"N":"é"}}"#,
            r#"{"id":"100:1","data":{"Pct":[]}}"#,
            r#"{"id":"100:1","data":{"Pct":[1]}}"#,
            r#"{"event":"heartbeat","data":{"Ts":7}}"#,
        ]
    );
    assert_eq!(
        spool.messages("txline_scores"),
        [r#"{"id":"5:0","data":"not json"}"#]
    );
    let reports = spool.controls("txline_odds", "socket_report");
    let total = |field: &str| {
        reports
            .iter()
            .map(|report| report[field].as_u64().unwrap())
            .sum::<u64>()
    };
    assert_eq!(
        (
            total("messages"),
            total("written"),
            total("repeats"),
            total("heartbeats")
        ),
        (5, 3, 2, 1)
    );
    assert_eq!(spool.controls("txline_odds", "connection_opened").len(), 1);
    assert_eq!(spool.controls("txline_odds", "connection_closed").len(), 1);

    let (seals, records) = spool.read("txline_odds");
    assert_eq!(seals.last().unwrap().seal_reason, "shutdown");
    let frame = records.iter().find(|r| r["kind"] == "venue_frame").unwrap();
    assert_eq!(
        (&frame["venue"], &frame["stream"]),
        (&"txline".into(), &"public_quote".into())
    );
    no_secret_in(&spool.0);
}

#[tokio::test]
async fn losing_one_socket_loses_nothing_and_it_resumes() {
    let ((server, url), spool) = (Server::start().await, Spool::new("loss"));
    let running = record(config(&url, &spool.0));
    let (first, second) = (
        server.wait_for(SCORES, 0).await,
        server.wait_for(SCORES, 1).await,
    );
    server.send(first, "id: 1:0\ndata: {\"Seq\":1}\n\n").await;
    server.send(first, "id: 1:1\ndata: {\"cut").await;
    server.drop_stream(first);
    server
        .send(
            second,
            "id: 1:0\ndata: {\"Seq\":1}\n\nid: 1:1\ndata: {\"Seq\":2}\n\n",
        )
        .await;
    let third = server.wait_for(SCORES, 2).await;
    assert!(
        server.head(third).contains("last-event-id: 1:"),
        "it asks for what it missed"
    );
    // History first, then live.
    server
        .send(
            third,
            "id: 1:1\ndata: {\"Seq\":2}\n\nid: 1:2\ndata: {\"Seq\":3}\n\n",
        )
        .await;
    running.finish().await;

    let written = [
        r#"{"id":"1:0","data":{"Seq":1}}"#,
        r#"{"id":"1:1","data":{"Seq":2}}"#,
        r#"{"id":"1:2","data":{"Seq":3}}"#,
    ];
    assert_eq!(spool.messages("txline_scores"), written);
    let closed = spool.controls("txline_scores", "socket_closed");
    assert_eq!(closed[0]["reason"], "failed");
    assert!(
        closed[0]["unfinished_bytes"].as_u64().unwrap() > 0,
        "the cut message is on record"
    );
    assert_eq!(
        spool.controls("txline_scores", "connection_closed").len(),
        1,
        "the lane was never without a socket"
    );
}

#[tokio::test]
async fn losing_every_socket_is_visible_as_a_gap() {
    let ((server, url), spool) = (Server::start().await, Spool::new("gap"));
    let mut config = config(&url, &spool.0);
    config.sockets = 1;
    let running = record(config);
    let first = server.wait_for(ODDS, 0).await;
    server.send(first, "id: 1:0\ndata: {}\n\n").await;
    server.drop_stream(first);
    server.wait_for(ODDS, 1).await;
    running.finish().await;

    let (_, records) = spool.read("txline_odds");
    let events: Vec<String> = records
        .iter()
        .map(
            |r| match serde_json::from_str::<Value>(&payload(r)).unwrap()["event"].as_str() {
                Some(event) => event.to_owned(),
                None => "message".to_owned(),
            },
        )
        .collect();
    let one = [
        "connection_opened",
        "socket_opened",
        "socket_report",
        "socket_closed",
        "connection_closed",
    ];
    let expected: Vec<&str> = one[..2]
        .iter()
        .chain(&["message"])
        .chain(&one[2..])
        .chain(&one)
        .copied()
        .collect();
    assert_eq!(events, expected);
    let epochs: Vec<&Value> = records.iter().map(|r| &r["connection_epoch"]).collect();
    assert_eq!(epochs[0], epochs[5]);
    assert_ne!(epochs[5], epochs[6], "listening again is a new epoch");
}

#[tokio::test]
async fn a_refused_session_is_replaced_and_other_refusals_are_retried() {
    let ((server, url), spool) = (Server::start().await, Spool::new("refused"));
    server.served.lock().unwrap().refusals = vec![401, 503];
    let mut config = config(&url, &spool.0);
    config.sockets = 1;
    let running = record(config);
    server.wait_for(ODDS, 0).await;
    server.wait_for(SCORES, 0).await;
    running.finish().await;

    // One session per lane, and one more after the 401. The 503 keeps its session.
    assert_eq!(server.served.lock().unwrap().sessions, 3);
    let closed = spool.controls("txline_odds", "socket_closed");
    let errors: Vec<&str> = closed.iter().filter_map(|c| c["error"].as_str()).collect();
    assert_eq!(
        errors,
        [
            "/api/odds/stream answered http 401",
            "/api/odds/stream answered http 503"
        ]
    );
    assert_eq!(spool.controls("txline_odds", "connection_opened").len(), 1);
}

#[tokio::test]
async fn silent_and_lagging_sockets_are_replaced() {
    let ((server, url), spool) = (Server::start().await, Spool::new("silent"));
    let mut config = config(&url, &spool.0);
    config.silence = Duration::from_millis(400);
    let running = record(config);
    let (first, second) = (
        server.wait_for(ODDS, 0).await,
        server.wait_for(ODDS, 1).await,
    );
    for _ in 0..8 {
        server.send(first, ": alive\n\n").await;
        pause(80).await;
    }
    server.wait_for(ODDS, 2).await;
    running.finish().await;
    let closed = spool.controls("txline_odds", "socket_closed");
    assert_eq!(
        (&closed[0]["error"], &closed[0]["socket"]),
        (&"silent for 0.4 s".into(), &1.into())
    );
    assert_ne!(first, second);
}

#[tokio::test]
async fn a_socket_that_only_sends_heartbeats_is_replaced() {
    let ((server, url), spool) = (Server::start().await, Spool::new("lagging"));
    let mut config = config(&url, &spool.0);
    config.behind = Duration::from_millis(300);
    let running = record(config);
    let (first, second) = (
        server.wait_for(ODDS, 0).await,
        server.wait_for(ODDS, 1).await,
    );
    pause(5_100).await; // past the time a new socket may be sent history
    for index in 0..6 {
        server
            .send(first, &format!("id: 9:{index}\ndata: {{}}\n\n"))
            .await;
        server
            .send(second, "event: heartbeat\ndata: {\"Ts\":1}\n\n")
            .await;
        pause(80).await;
    }
    server.wait_for(ODDS, 2).await;
    running.finish().await;
    let closed = spool.controls("txline_odds", "socket_closed");
    assert_eq!(closed[0]["socket"], 1);
    assert_eq!(
        closed[0]["error"],
        "another socket is sent messages this one is not"
    );
}

#[tokio::test]
async fn quiet_lanes_seal_every_window_and_a_restart_continues_after_a_crash() {
    let ((server, url), spool) = (Server::start().await, Spool::new("windows"));
    let short = || {
        let mut short = config(&url, &spool.0);
        short.segment_seconds = 1;
        short.sockets = 1;
        short
    };
    let running = record(short());
    let first = server.wait_for(ODDS, 0).await;
    server.send(first, "id: 1:0\ndata: {}\n\n").await;
    pause(2_300).await;
    // A second recorder must not touch the first one's open segments.
    assert!(
        run(short(), async {})
            .await
            .unwrap_err()
            .contains("another recorder")
    );
    running.finish().await;
    let (seals, records) = spool.read("txline_odds");
    assert!(seals.len() >= 3, "{} segments", seals.len());
    assert!(
        seals
            .windows(2)
            .all(|two| two[0].window_end_ns == two[1].window_start_ns)
    );
    assert!(
        seals.iter().any(|seal| seal.line_count == 0),
        "a quiet window is sealed empty"
    );

    // Undo the last commit and tear its last line, as a power cut would.
    let (_, last) = discover_segments(&spool.0)
        .unwrap()
        .into_iter()
        .rfind(|(lane, _)| lane == "txline_odds")
        .unwrap();
    std::fs::remove_file(indexer_segment::seal_path_for(&last).unwrap()).unwrap();
    let open = PathBuf::from(format!("{}.open", last.display()));
    std::fs::rename(&last, &open).unwrap();
    let cut = b"{\"envelope_version\":2,\"deliv";
    let mut torn = std::fs::read(&open).unwrap();
    torn.extend(cut);
    std::fs::write(&open, torn).unwrap();

    let running = record(short());
    server.wait_for(ODDS, 1).await;
    running.finish().await;
    let (seals, after) = spool.read("txline_odds");
    assert_eq!(
        after[..records.len()],
        records[..],
        "no whole record changed"
    );
    assert!(after.len() > records.len());
    let recovered: Vec<&SegmentSeal> = seals
        .iter()
        .filter(|seal| seal.seal_reason == "recovery")
        .collect();
    assert_eq!(
        (recovered.len(), recovered[0].repaired_bytes),
        (1, cut.len() as u64)
    );
    assert_eq!(
        spool.controls("txline_odds", "connection_opened")[1]["repaired_bytes_on_start"],
        cut.len()
    );
}
