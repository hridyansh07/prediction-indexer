//! One event's complete publisher output as a committed file (`docs/specs/EVENT_FILES_V1.md`).
//!
//! `FileSink` is a `StreamSink` like Redis, so retention, encoding and sequencing
//! are the publisher's own. The stream is NDJSON in one Zstandard frame: three
//! lines per entry, `record`, `events`, `deps`, with `null` for an absent field.
//! The receipt is written last and is the commit marker.
use crate::{Config, Error, Publisher, Result, StreamSink, wire::Fields};
use prediction_encoder::{DEFAULT_ZSTD_LEVEL, EncodeResult, StreamingEncoder, encoder_version};
use replay_risk::RiskLimits;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs::{File, OpenOptions},
    io::{BufWriter, Write},
    path::Path,
};

pub const EVENT_FILE_VERSION: u64 = 1;
/// Must equal the envelope version the publisher writes; a test pins it.
pub const WIRE_VERSION: &str = "4";
/// The file belongs to no run, so its envelope carries this fixed identity.
pub const NEUTRAL_ID: &str = "event-file";
pub const STREAM_NAME: &str = "stream.ndjson.zst";
pub const RECEIPT_NAME: &str = "stream_receipt.json";

pub fn describe() -> Value {
    json!({"event_file_version": EVENT_FILE_VERSION, "wire_version": WIRE_VERSION})
}

pub struct FileSink<W: Write> {
    encoder: Option<StreamingEncoder<W>>,
    finished: Option<(W, EncodeResult)>,
    entries: u64,
}

impl<W: Write> FileSink<W> {
    pub fn new(sink: W) -> Result<Self> {
        Ok(Self {
            encoder: Some(
                StreamingEncoder::new(sink, DEFAULT_ZSTD_LEVEL).map_err(|_| Error::Resource)?,
            ),
            finished: None,
            entries: 0,
        })
    }
}

impl<W: Write> StreamSink for FileSink<W> {
    fn setup(&mut self, _: &[String], _: usize, _: usize) -> Result<()> {
        Ok(())
    }
    fn append(
        &mut self,
        first: u64,
        entries: &[Fields],
        _: &[Option<u64>],
        terminal: bool,
    ) -> Result<usize> {
        if first != self.entries {
            return Err(Error::Protocol("event file sequence".into()));
        }
        let encoder = self.encoder.as_mut().ok_or(Error::Poisoned)?;
        for fields in entries {
            for part in [
                Some(fields.record.as_str()),
                fields.events.as_deref(),
                fields.deps.as_deref(),
            ] {
                let line = part.unwrap_or("null");
                if line.contains('\n') {
                    return Err(Error::Protocol("event file line".into()));
                }
                encoder
                    .write_all(line.as_bytes())
                    .and_then(|()| encoder.write_all(b"\n"))
                    .map_err(|_| Error::Resource)?;
            }
        }
        self.entries += entries.len() as u64;
        if terminal {
            let encoder = self.encoder.take().ok_or(Error::Poisoned)?;
            self.finished = Some(encoder.finish().map_err(|_| Error::Resource)?);
        }
        Ok(entries.len())
    }
    fn liveness(&mut self, _: u64) -> Result<()> {
        Ok(())
    }
    fn progress(&mut self) -> Result<BTreeMap<String, String>> {
        Ok(BTreeMap::new())
    }
    /// Without a terminal there is no finished frame and never a receipt.
    fn poison(&mut self) {
        self.encoder = None;
    }
}

impl<W: Write> Publisher<FileSink<W>> {
    /// Only after terminal: the destination, both identities and the entry count.
    fn into_event_file(mut self) -> Result<(W, EncodeResult, u64)> {
        let sink = self.buffer.sink_mut();
        let entries = sink.entries;
        let (writer, result) = sink.finished.take().ok_or(Error::Poisoned)?;
        Ok((writer, result, entries))
    }
}

fn io(_: std::io::Error) -> Error {
    Error::Resource
}

fn create(path: &Path) -> Result<File> {
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .map_err(io)
}

/// Writes `stream.ndjson.zst`, then `stream_receipt.json`, into an existing
/// directory holding neither. Returns the receipt.
pub fn write_event_file(config: Config, directory: &Path, limits: RiskLimits) -> Result<Value> {
    if config.run_id != NEUTRAL_ID
        || config.attempt_id != NEUTRAL_ID
        || config.groups != [NEUTRAL_ID]
    {
        return Err(Error::Protocol(
            "event files carry the neutral identity".into(),
        ));
    }
    let (stream, receipt) = (directory.join(STREAM_NAME), directory.join(RECEIPT_NAME));
    if stream.exists() || receipt.exists() {
        return Err(Error::Protocol("event file already exists".into()));
    }
    let initial = config.initial();
    let open = directory.join(format!("{STREAM_NAME}.open"));
    let sink = FileSink::new(BufWriter::with_capacity(1 << 20, create(&open)?))?;
    let mut publisher = Publisher::with_sink(sink, config, limits)?;
    while publisher.step()? {}
    let (writer, result, entries) = publisher.into_event_file()?;
    let file = writer.into_inner().map_err(|_| Error::Resource)?;
    file.sync_all().map_err(io)?;
    std::fs::rename(&open, &stream).map_err(io)?;
    let sync = || File::open(directory).and_then(|d| d.sync_all()).map_err(io);
    sync()?;
    let value = json!({
        "event_file_version": EVENT_FILE_VERSION,
        "wire_version": WIRE_VERSION,
        "identity": NEUTRAL_ID,
        "initial": initial,
        "entries": entries,
        "logical": {"sha256": result.logical.sha256, "byte_length": result.logical.byte_length,
                    "line_count": result.logical.line_count},
        "stored": {"sha256": result.stored.sha256, "byte_length": result.stored.byte_length},
        "compression": {"algorithm": "zstd", "level": DEFAULT_ZSTD_LEVEL, "frame_checksum": true,
                        "dictionary": null, "frame_count": 1, "encoder": encoder_version()},
    });
    let open = directory.join(format!("{RECEIPT_NAME}.open"));
    let mut file = create(&open)?;
    file.write_all(format!("{value}\n").as_bytes())
        .map_err(io)?;
    file.sync_all().map_err(io)?;
    std::fs::rename(&open, &receipt).map_err(io)?;
    sync()?;
    Ok(value)
}
