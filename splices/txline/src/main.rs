use std::path::PathBuf;
use std::process::ExitCode;
use std::str::FromStr;
use std::time::Duration;

use tokio::signal::unix::{SignalKind, signal};
use txline_capture::http::secret;
use txline_capture::recorder::{Config, run};

const USAGE: &str =
    "usage: txline-capture <spool-root> [--segment-seconds N] [--writer-queue-capacity N]
         [--fsync-interval-seconds S] [--sockets N] [--stop-after-seconds S] [--url URL]
The API key is read from TX_LINE_API_KEY.";

fn main() -> ExitCode {
    let outcome = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| error.to_string())
        .and_then(|runtime| runtime.block_on(record()));
    match outcome {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("txline-capture: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn record() -> Result<(), String> {
    let (config, stop_after) = configure()?;
    let listen = |kind| signal(kind).map_err(|error| format!("listening for signals: {error}"));
    let (mut terminate, mut interrupt) = (
        listen(SignalKind::terminate())?,
        listen(SignalKind::interrupt())?,
    );
    run(config, async move {
        let limit = async {
            match stop_after {
                Some(limit) => tokio::time::sleep(limit).await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            _ = terminate.recv() => {}
            _ = interrupt.recv() => {}
            () = limit => {}
        }
    })
    .await
}

fn configure() -> Result<(Config, Option<Duration>), String> {
    let mut arguments = std::env::args().skip(1);
    let spool = arguments
        .next()
        .filter(|spool| !spool.starts_with('-'))
        .ok_or(USAGE)?;
    let key = std::env::var("TX_LINE_API_KEY").unwrap_or_default();
    if key.trim().is_empty() {
        return Err("TX_LINE_API_KEY is not set".to_owned());
    }
    let mut config = Config::new(
        "https://txline.txodds.com".to_owned(),
        secret(key.trim())?,
        PathBuf::from(spool),
    );
    let mut stop_after = None;
    while let Some(flag) = arguments.next() {
        let value = arguments
            .next()
            .ok_or_else(|| format!("{flag} needs a value\n{USAGE}"))?;
        match flag.as_str() {
            "--segment-seconds" => config.segment_seconds = number(&flag, &value)?,
            "--writer-queue-capacity" => config.queue_capacity = number(&flag, &value)?,
            "--fsync-interval-seconds" => config.fsync_every = seconds(&flag, &value)?,
            "--sockets" => config.sockets = number(&flag, &value)?,
            "--stop-after-seconds" => stop_after = Some(seconds(&flag, &value)?),
            "--url" => config.url = value,
            _ => return Err(format!("unknown argument {flag}\n{USAGE}")),
        }
    }
    Ok((config, stop_after))
}

fn number<T: FromStr>(flag: &str, value: &str) -> Result<T, String> {
    value
        .parse()
        .map_err(|_| format!("{flag}: not a usable number: {value}"))
}

fn seconds(flag: &str, value: &str) -> Result<Duration, String> {
    Duration::try_from_secs_f64(number(flag, value)?).map_err(|error| format!("{flag}: {error}"))
}
