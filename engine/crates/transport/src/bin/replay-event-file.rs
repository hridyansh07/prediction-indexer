//! `replay-event-file CONFIG.json DIRECTORY`, or `--describe`. Exit codes match
//! `replay-publish`: 20 is a nonretryable input failure, 21 a resource failure.
use replay_transport::{Config, Error, event_file};
use std::io::Read;

fn main() {
    if let Err(error) = run() {
        eprintln!("replay-event-file: {error}");
        let retryable = matches!(
            error.downcast_ref::<Error>(),
            Some(Error::Transport | Error::Resource)
        );
        std::process::exit(if retryable { 21 } else { 20 });
    }
}

fn run() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args == ["--describe"] {
        println!("{}", event_file::describe());
        return Ok(());
    }
    let [config, directory] = args.as_slice() else {
        return Err("usage: replay-event-file CONFIG.json DIRECTORY | --describe".into());
    };
    let mut bytes = Vec::new();
    std::fs::File::open(config)?
        .take(1_048_577)
        .read_to_end(&mut bytes)?;
    if bytes.len() > 1_048_576 {
        return Err("config limit".into());
    }
    let config: Config = serde_json::from_slice(&bytes)?;
    let receipt = event_file::write_event_file(
        config,
        std::path::Path::new(directory),
        replay_risk::RiskLimits::default(),
    )?;
    println!("{receipt}");
    Ok(())
}
