//! Event file -> cut file, once per event. Nothing is written as finished unless the event file's
//! stored and logical identities match its receipt, every line renders back to its exact bytes,
//! every book guard holds and the terminal book digest matches.
use crate::{book::Core, codec, model::*};
use prediction_encoder::{LogicalIdentity, StoredIdentity, StreamingDecoder};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{Read, Write},
    sync::{
        Arc,
        mpsc::{Receiver, sync_channel},
    },
    thread,
};

pub const MAGIC: &[u8; 8] = b"CUTFILE2";
const CHUNK: usize = 1 << 20;

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Binding {
    pub logical_sha256: String,
    pub logical_bytes: u64,
    pub lines: u64,
    pub stored_sha256: String,
    pub stored_bytes: u64,
}
#[derive(Serialize, Deserialize)]
pub struct Footer {
    pub binding: Binding,
    pub entries: u64,
    pub initial: String,
    pub terminal: String,
    pub strings: Vec<String>,
    pub raws: Vec<String>,
    pub pins: Vec<(u32, u32)>,
    pub books: Vec<(u32, u32)>,
    pub plans: Vec<(String, String, u32)>,
}
pub fn unescape(raw: &str) -> R<String> {
    if raw.contains('\\') {
        serde_json::from_str(&format!("\"{raw}\"")).map_err(|e| e.to_string())
    } else {
        Ok(raw.to_owned())
    }
}
pub fn hex(d: impl AsRef<[u8]>) -> String {
    d.as_ref().iter().map(|b| format!("{b:02x}")).collect()
}

/// Planned books in the initial record's order: instrument, orientation, price scale.
pub fn plans(initial: &str) -> R<Vec<(String, String, u32)>> {
    let v: serde_json::Value = serde_json::from_str(initial).map_err(|e| e.to_string())?;
    v["body"]["plans"]
        .as_array()
        .ok_or("plans")?
        .iter()
        .map(|p| {
            let f = |k: &str| p[k].as_str().map(str::to_owned).ok_or("plan");
            Ok((f("instrument")?, f("orientation")?, f("price_scale")?.parse().map_err(|_| "scale")?))
        })
        .collect()
}
/// `books_sha256` over cores in plan order.
pub fn digest(plans: &[(String, String, u32)], cores: &[&Core]) -> String {
    let mut order: Vec<usize> = (0..plans.len()).collect();
    order.sort_by(|a, b| (&plans[*a].0, &plans[*a].1).cmp(&(&plans[*b].0, &plans[*b].1)));
    let mut h = Sha256::new();
    let mut line = Vec::new();
    for i in order {
        line.clear();
        cores[i].line(&plans[i].0, &plans[i].1, &mut line);
        h.update(&line)
    }
    hex(h.finalize())
}

type Chunk = Arc<Vec<u8>>;

/// Decode, check and rewrite one event file; returns its entry count and the cut file's size.
pub fn convert(stream: &str, out: &str, want: Binding) -> R<(u64, u64)> {
    let open = format!("{out}.open");
    let written = decode_and_parse(stream, &open, &want);
    if written.is_err() {
        let _ = std::fs::remove_file(&open);
    } else {
        std::fs::rename(&open, out).map_err(|e| e.to_string())?;
    }
    written
}

fn decode_and_parse(stream: &str, open: &str, want: &Binding) -> R<(u64, u64)> {
    let file = File::open(stream).map_err(|e| e.to_string())?;
    let logical = LogicalIdentity {
        sha256: want.logical_sha256.clone(),
        byte_length: want.logical_bytes,
        line_count: want.lines,
    };
    let stored = StoredIdentity { sha256: want.stored_sha256.clone(), byte_length: want.stored_bytes };
    let (send, receive) = sync_channel::<Chunk>(8);
    thread::scope(|scope| {
        let decode = scope.spawn(move || -> R<()> {
            let mut source = StreamingDecoder::new(file, &logical, Some(&stored), None).map_err(|e| e.to_string())?;
            loop {
                let mut chunk = Vec::with_capacity(CHUNK);
                source.by_ref().take(CHUNK as u64).read_to_end(&mut chunk).map_err(|e| e.to_string())?;
                if chunk.is_empty() {
                    break;
                }
                if send.send(Arc::new(chunk)).is_err() {
                    return Err("parser stopped".into());
                }
            }
            source.finish().map(|_| ()).map_err(|e| e.to_string())
        });
        let parsed = parse_all(receive, open, want);
        let decoded = decode.join().map_err(|_| "decode thread")?;
        let written = parsed?; // a parser that stopped early is the first cause
        decoded.map(|()| written)
    })
}

fn parse_all(input: Receiver<Chunk>, open: &str, want: &Binding) -> R<(u64, u64)> {
    let io = |e: std::io::Error| e.to_string();
    let mut file = File::create(open).map_err(io)?;
    let mut seal = Sha256::new();
    let mut size = 0u64;
    let mut buffer = MAGIC.to_vec();
    let mut scratch = Vec::new();
    let mut check = Vec::new();
    let (mut t, mut x, mut back) = (Tables::default(), codec::Context::default(), codec::Context::default());
    let (mut initial, mut terminal, mut count) = (String::new(), String::new(), 0u64);
    let mut risk = 0;
    let mut cores: Vec<Core> = Vec::new();
    let mut planned = Vec::new();
    let mut slot: Vec<Option<usize>> = Vec::new();
    let mut pending: Vec<u8> = Vec::new();
    let mut cur: Chunk = Arc::new(Vec::new());
    let mut at = 0;
    // One entry is three LF-terminated lines; `cur[at..]` or, across chunks, `pending`.
    let find = |b: &[u8]| {
        let mut e = [0; 3];
        let mut i = 0;
        for x in &mut e {
            i += memchr::memchr(b'\n', &b[i..])? + 1;
            *x = i
        }
        Some(e)
    };
    loop {
        let (used, entry): (usize, &[u8]) = if pending.is_empty() {
            match find(&cur[at..]) {
                Some(e) => (e[2], &cur[at..at + e[2]]),
                None => {
                    pending.extend_from_slice(&cur[at..]);
                    match input.recv() {
                        Ok(c) => {
                            cur = c;
                            pending.extend_from_slice(&cur);
                            at = cur.len();
                        }
                        Err(_) => break,
                    }
                    continue;
                }
            }
        } else {
            match find(&pending) {
                Some(e) => (e[2], &pending[..e[2]]),
                None => {
                    match input.recv() {
                        Ok(c) => {
                            cur = c;
                            at = cur.len();
                            pending.extend_from_slice(&cur)
                        }
                        Err(_) => break,
                    }
                    continue;
                }
            }
        };
        let e = find(entry).unwrap();
        let (record, events, deps) = (&entry[..e[0] - 1], &entry[e[0]..e[1] - 1], &entry[e[1]..e[2] - 1]);
        if !terminal.is_empty() {
            return Err("entry after terminal".into());
        }
        if record.starts_with(CUT_HEAD.as_bytes()) {
            if count == 0 {
                return Err("missing initial".into());
            }
            let c = parse(record, events, deps, count, &mut t).map_err(|e| format!("entry {count}: {e}"))?;
            check.clear();
            render(&c, count, &t, &mut check);
            if check != entry {
                return Err(format!("entry {count} does not round-trip"));
            }
            if c.risk <= risk || c.risk < count {
                return Err("risk sequence".into());
            }
            risk = c.risk;
            for tr in &c.trans {
                while slot.len() < t.books.len() {
                    let (i, o) = t.books[slot.len()];
                    let f = |i: u32| unescape(std::str::from_utf8(&t.strings[i as usize]).map_err(|e| e.to_string())?);
                    let k = (f(i)?, f(o)?);
                    slot.push(planned.iter().position(|p: &(String, String, u32)| p.0 == k.0 && p.1 == k.1))
                }
                let i = slot[tr.book as usize].ok_or("unplanned transition")?;
                cores[i].apply(tr).map_err(|e| format!("entry {count}: {e}"))?;
            }
            let start = buffer.len() + 4;
            buffer.extend_from_slice(&[0; 4]);
            codec::write(&c, &mut x, &mut buffer, &mut scratch);
            let length = u32::try_from(buffer.len() - start).map_err(|_| "entry size")?;
            buffer[start - 4..start].copy_from_slice(&length.to_le_bytes());
            // Read the bytes just written: line == render(c) and c == read(bytes), so the file holds the line.
            let mut g = codec::G { b: &buffer, i: start };
            if codec::read(&mut g, &mut back, true, true) != c || g.i != buffer.len() {
                return Err(format!("entry {count} does not re-read"));
            }
        } else {
            if events != b"null" || deps != b"null" {
                return Err("entry fields".into());
            }
            let text = String::from_utf8(record.to_vec()).map_err(|e| e.to_string())?;
            let v: serde_json::Value = serde_json::from_str(&text).map_err(|e| e.to_string())?;
            if v["sequence"] != count.to_string().as_str()
                || v["version"] != "4"
                || v["run_id"] != "event-file"
                || v["attempt_id"] != "event-file"
            {
                return Err("identity/version".into());
            }
            if count == 0 && v["kind"] == "initial" {
                planned = plans(&text)?;
                cores = planned.iter().map(|p| Core::new(p.2)).collect();
                initial = text
            } else if v["kind"] == "terminal" {
                if v["body"]["books_sha256"] != digest(&planned, &cores.iter().collect::<Vec<_>>()).as_str() {
                    return Err("terminal book digest".into());
                }
                if v["body"]["cuts"] != (count - 1).to_string().as_str() {
                    return Err("terminal count".into());
                }
                terminal = text
            } else {
                return Err("record kind".into());
            }
        }
        count += 1;
        if buffer.len() > 1 << 20 {
            seal.update(&buffer);
            file.write_all(&buffer).map_err(io)?;
            size += buffer.len() as u64;
            buffer.clear()
        }
        if pending.is_empty() {
            at += used
        } else {
            // `pending` ends with all of `cur`: go back to borrowing from the chunk.
            let left = pending.len() - used;
            if left <= cur.len() {
                at = cur.len() - left;
                pending.clear()
            } else {
                pending.drain(..used);
            }
        }
    }
    if !pending.is_empty() || terminal.is_empty() || count * 3 != want.lines {
        return Err("event file entries".into());
    }
    let s =
        |v: Vec<Vec<u8>>| v.into_iter().map(|b| String::from_utf8(b).map_err(|e| e.to_string())).collect::<R<Vec<_>>>();
    let footer = serde_json::to_vec(&Footer {
        binding: want.clone(),
        entries: count,
        initial,
        terminal,
        strings: s(t.strings)?,
        raws: s(t.raws)?,
        pins: t.pins,
        books: t.books,
        plans: planned,
    })
    .map_err(|e| e.to_string())?;
    buffer.extend_from_slice(&footer);
    buffer.extend_from_slice(&(footer.len() as u64).to_le_bytes());
    seal.update(&buffer);
    buffer.extend_from_slice(&seal.finalize());
    size += buffer.len() as u64;
    file.write_all(&buffer).map_err(io)?;
    file.sync_all().map_err(io)?;
    Ok((count, size))
}
