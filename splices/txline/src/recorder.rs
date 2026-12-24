//! Keeps every lane's sockets open until told to stop.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use reqwest::header::HeaderValue;
use tokio::task::JoinSet;

use crate::clock::random_hex;
use crate::http::{TxLine, describe};
use crate::lane::{FEEDS, Lane};
use crate::segment::recover;
use crate::sse::Parser;
use crate::writer::{self, Settings};

pub struct Config {
    pub url: String,
    pub key: HeaderValue,
    pub spool: PathBuf,
    pub segment_seconds: u64,
    pub queue_capacity: usize,
    pub fsync_every: Duration,
    /// Connections filling each lane.
    pub sockets: usize,
    /// Opened this far apart, so closing by age never takes them all at once.
    pub stagger: Duration,
    /// Three missed heartbeats.
    pub silence: Duration,
    /// How long a socket may lack a message another has before it is replaced.
    pub behind: Duration,
    pub report_every: Duration,
    pub backoff: Duration,
    pub backoff_max: Duration,
}

impl Config {
    pub fn new(url: String, key: HeaderValue, spool: PathBuf) -> Self {
        Config {
            url,
            key,
            spool,
            segment_seconds: 1_800,
            queue_capacity: 20_000,
            fsync_every: Duration::from_millis(250),
            sockets: 2,
            stagger: Duration::from_secs(10),
            silence: Duration::from_secs(45),
            behind: Duration::from_secs(30),
            report_every: Duration::from_secs(60),
            backoff: Duration::from_secs(1),
            backoff_max: Duration::from_secs(15),
        }
    }
}

/// Records until `stop` resolves, then seals. An error means the tape failed: network
/// trouble is written on the tape and retried for ever.
pub async fn run(config: Config, stop: impl Future<Output = ()>) -> Result<(), String> {
    if config.segment_seconds == 0 || 86_400 % config.segment_seconds != 0 {
        return Err(format!(
            "segment seconds must divide a day, got {}",
            config.segment_seconds
        ));
    }
    if config.sockets == 0 || config.queue_capacity == 0 {
        return Err("at least one socket and one queue place are needed".to_owned());
    }
    let _lock = lock(&config)?;
    let config = Arc::new(config);
    let settings = Settings {
        root: config.spool.clone(),
        segment_seconds: config.segment_seconds,
        queue_capacity: config.queue_capacity,
        fsync_every: config.fsync_every,
    };
    let (mut lanes, mut writers, mut tasks) = (Vec::new(), Vec::new(), JoinSet::new());
    for feed in &FEEDS {
        let resume = recover(&config.spool, feed.lane, config.segment_seconds)?;
        let (queue, thread) = writer::start(settings.clone(), feed.lane, resume.last_visible_ns)?;
        writers.push(thread);
        let lane = Arc::new(Lane::new(
            feed,
            queue,
            resume,
            config.sockets,
            config.fsync_every,
        )?);
        lanes.push(lane.clone());
        for index in 0..config.sockets {
            let client = TxLine::new(&config.url, config.key.clone())?;
            tasks.spawn(keep_socket(config.clone(), lane.clone(), index, client));
        }
        tasks.spawn(async move { lane.queue.announce_windows().await });
    }

    // Every task runs for ever; one that returns has lost its tape.
    let mut outcome = tokio::select! {
        () = stop => Ok(()),
        failed = tasks.join_next() => Err(match failed {
            Some(Ok(error)) => error,
            Some(Err(error)) => format!("a task failed: {error}"),
            None => "nothing to record".to_owned(),
        }),
    };
    // Aborting is safe anywhere: a record is counted and queued in one step.
    tasks.shutdown().await;
    for lane in lanes {
        let closed = lane.shut_down().await;
        outcome = outcome.and(closed);
    }
    // With the lanes gone their queues are closed, so the threads drain and seal.
    for thread in writers {
        let sealed = thread
            .join()
            .unwrap_or_else(|_| Err("a segment writer panicked".to_owned()));
        // The disk's own error says more than "the writer stopped".
        outcome = sealed.and(outcome);
    }
    outcome
}

/// Two recorders on one spool would seal each other's open segments.
fn lock(config: &Config) -> Result<std::fs::File, String> {
    let path = config.spool.join(".txline-capture.lock");
    let file = std::fs::create_dir_all(&config.spool)
        .and_then(|()| std::fs::File::create(&path))
        .map_err(|error| format!("creating {}: {error}", path.display()))?;
    rustix::fs::flock(&file, rustix::fs::FlockOperation::NonBlockingLockExclusive)
        .map_err(|error| format!("another recorder holds {}: {error}", path.display()))?;
    Ok(file)
}

enum Failure {
    Tape(String),
    /// With the bytes of a message that was cut off.
    Stream(String, usize),
}

impl From<String> for Failure {
    fn from(error: String) -> Self {
        Failure::Tape(error)
    }
}

async fn keep_socket(
    config: Arc<Config>,
    lane: Arc<Lane>,
    index: usize,
    mut client: TxLine,
) -> String {
    tokio::time::sleep(config.stagger * index as u32).await;
    let mut attempt = 0;
    loop {
        let started = Instant::now();
        let error = match run_socket(&config, &lane, index, &mut client).await {
            Failure::Tape(error) => return error,
            Failure::Stream(error, unfinished) => {
                lane.closed(index, Some(&error), unfinished).await
            }
        };
        if let Err(error) = error {
            return error;
        }
        attempt = if started.elapsed() > Duration::from_secs(60) {
            0
        } else {
            attempt + 1
        };
        let wait = (config.backoff * 2u32.pow(attempt.clamp(1, 10) - 1)).min(config.backoff_max);
        // Up to a quarter more, so sockets that failed together do not return together.
        let jitter = u8::from_str_radix(&random_hex(1), 16).unwrap_or(0);
        tokio::time::sleep(wait.mul_f64(1.0 + f64::from(jitter) / 1024.0)).await;
    }
}

/// One connection, from opening it to losing it.
async fn run_socket(config: &Config, lane: &Lane, index: usize, client: &mut TxLine) -> Failure {
    match read_stream(config, lane, index, client).await {
        Ok(never) => match never {},
        Err(failure) => failure,
    }
}

async fn read_stream(
    config: &Config,
    lane: &Lane,
    index: usize,
    client: &mut TxLine,
) -> Result<std::convert::Infallible, Failure> {
    let after = lane.last_id().await;
    let mut response = client
        .open(lane.feed.path, after.as_deref())
        .await
        .map_err(|error| Failure::Stream(error, 0))?;
    lane.opened(index, after.as_deref()).await?;
    let mut parser = Parser::default();
    loop {
        let chunk = tokio::time::timeout(config.silence, response.chunk()).await;
        let lost = |error: String, parser: &Parser| Failure::Stream(error, parser.unfinished());
        let bytes = match chunk {
            Err(_) => {
                return Err(lost(
                    format!("silent for {} s", config.silence.as_secs_f64()),
                    &parser,
                ));
            }
            Ok(Err(error)) => return Err(lost(describe(error), &parser)),
            Ok(Ok(None)) => return Err(lost("the server ended the stream".to_owned(), &parser)),
            Ok(Ok(Some(bytes))) => bytes,
        };
        for event in parser
            .feed(&bytes)
            .map_err(|error| Failure::Stream(error, 0))?
        {
            lane.event(index, event).await?;
        }
        if !lane.tend(index, config.report_every, config.behind).await? {
            return Err(lost(
                "another socket is sent messages this one is not".to_owned(),
                &parser,
            ));
        }
    }
}
