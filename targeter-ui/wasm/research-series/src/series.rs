//! Overview and zoom tiles from a profile's `transitions` stream (RESEARCH_SITE_V1
//! §2.4), byte-identical to `replay/research/series.py` + `jsonio.dumps`.
//!
//! `series.py` walks the stream once and splits every open book state at each tile
//! boundary. This module keeps, per book, the list of states the rows install
//! (`Install`) and derives the same numbers from it on demand:
//!
//! * an install holds from its `t_ns` until the earlier of its scope's end and the
//!   book's next install; `series.py` only ever cuts it at those two points or at
//!   tile boundaries, and a cut changes no sum, minimum or maximum, nor the order
//!   in which a bucket's `last` is overwritten (a book's states are added in time
//!   order);
//! * the `initial` state of a tile starting at `L` is the book's latest install
//!   with `t_ns < L` whose scope ends after `L`.

use crate::json::{canon_int, first_element, py_int, JsonError, ObjBufs, Parser};
use sha2::{Digest, Sha256};
use std::fmt;

pub const SECOND: i64 = 1_000_000_000;
const NONE: i64 = i64::MIN;
const MAX_SAFE: i128 = (1i128 << 53) - 1;
/// `profile_stream_io.stream_lines`: a line (without its LF) must be shorter.
const MAX_LINE: usize = 64 * 1024;
const NO_TILE: u32 = u32::MAX;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeriesError(pub String);

impl fmt::Display for SeriesError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for SeriesError {}

impl From<JsonError> for SeriesError {
    fn from(e: JsonError) -> Self {
        SeriesError(format!("transitions row: {}", e.0))
    }
}

type Res<T> = Result<T, SeriesError>;

fn fail<T>(message: impl Into<String>) -> Res<T> {
    Err(SeriesError(message.into()))
}

fn require(condition: bool, message: impl FnOnce() -> String) -> Res<()> {
    if condition {
        Ok(())
    } else {
        Err(SeriesError(message()))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TileKind {
    OneSecond,
    Raw,
}

impl TileKind {
    pub fn parse(name: &str) -> Res<TileKind> {
        match name {
            "1s" => Ok(TileKind::OneSecond),
            "raw" => Ok(TileKind::Raw),
            other => fail(format!(
                "unknown tile kind {other:?} (expected \"1s\" or \"raw\")"
            )),
        }
    }
}

#[derive(Debug, Clone)]
pub struct Identity {
    pub sha256: String,
    pub byte_length: u64,
    pub records: u64,
}

#[derive(Debug, Clone)]
pub struct Config {
    pub books: usize,
    pub spans: Vec<(i64, i64)>,
    pub max_buckets: u64,
    pub tile_minutes: u64,
    pub identity: Identity,
}

fn scope_ns(scope: &serde_json::Value, key: &str) -> Res<i64> {
    match scope.get(key) {
        Some(serde_json::Value::String(s)) => s
            .trim()
            .parse::<i64>()
            .or_else(|_| fail(format!("scope {key} is not an integer: {s:?}"))),
        Some(serde_json::Value::Number(n)) => n
            .as_i64()
            .map_or_else(|| fail(format!("scope {key} is not an integer")), Ok),
        _ => fail(format!("scope has no {key}")),
    }
}

impl Config {
    /// `{"books": [...], "scopes": [...], "series_config": {"max_buckets", "tile_minutes"},
    ///   "identity": {"sha256", "byte_length", "records"}}`
    pub fn from_json(text: &[u8]) -> Res<Config> {
        let doc: serde_json::Value = serde_json::from_slice(text)
            .map_err(|e| SeriesError(format!("config is not JSON: {e}")))?;
        let books = doc.get("books").and_then(|v| v.as_array());
        require(books.is_some_and(|b| !b.is_empty()), || {
            "profile summary has no transition_books (transitions group off?)".into()
        })?;
        let scopes = doc.get("scopes").and_then(|v| v.as_array());
        require(scopes.is_some_and(|b| !b.is_empty()), || {
            "profile summary has no transition_scopes".into()
        })?;
        let spans = scopes
            .unwrap()
            .iter()
            .map(|s| Ok((scope_ns(s, "start_ns")?, scope_ns(s, "end_ns")?)))
            .collect::<Res<Vec<_>>>()?;
        let series = doc.get("series_config");
        let number = |key: &str| -> Res<u64> {
            series
                .and_then(|c| c.get(key))
                .and_then(|v| v.as_u64())
                .map_or_else(
                    || {
                        fail(format!(
                            "series_config.{key} must be a non-negative integer"
                        ))
                    },
                    Ok,
                )
        };
        let identity = doc.get("identity");
        let id_text = |key: &str| -> Res<String> {
            identity
                .and_then(|c| c.get(key))
                .and_then(|v| v.as_str())
                .map(str::to_string)
                .map_or_else(|| fail(format!("identity.{key} must be a string")), Ok)
        };
        let id_number = |key: &str| -> Res<u64> {
            identity
                .and_then(|c| c.get(key))
                .and_then(|v| v.as_u64())
                .map_or_else(
                    || fail(format!("identity.{key} must be a non-negative integer")),
                    Ok,
                )
        };
        Ok(Config {
            books: books.unwrap().len(),
            spans,
            max_buckets: number("max_buckets")?,
            tile_minutes: number("tile_minutes")?,
            identity: Identity {
                sha256: id_text("sha256")?,
                byte_length: id_number("byte_length")?,
                records: id_number("records")?,
            },
        })
    }
}

fn ceil_div(a: i128, b: i128) -> i128 {
    -((-a).div_euclid(b))
}

/// `overview_grid`: the smallest whole-second bucket that fits the span in
/// `max_buckets`, and the bucket count.
pub fn overview_grid(start: i64, end: i64, max_buckets: u64) -> Res<(i64, i64)> {
    let span = end as i128 - start as i128;
    require(span > 0, || "capture span is empty".into())?;
    require(max_buckets >= 1, || {
        "series_config.max_buckets must be at least 1".into()
    })?;
    let seconds = std::cmp::max(1, ceil_div(span, max_buckets as i128 * SECOND as i128));
    let bucket = seconds * SECOND as i128;
    require(bucket <= i64::MAX as i128, || {
        "overview bucket exceeds i64".into()
    })?;
    Ok((bucket as i64, ceil_div(span, bucket) as i64))
}

// ---------------------------------------------------------------------------
// Output writing

fn put_int(out: &mut Vec<u8>, mut v: i128) {
    if v < 0 {
        out.push(b'-');
        v = -v;
    }
    let mut buf = [0u8; 40];
    let mut i = buf.len();
    loop {
        i -= 1;
        buf[i] = b'0' + (v % 10) as u8;
        v /= 10;
        if v == 0 {
            break;
        }
    }
    out.extend_from_slice(&buf[i..]);
}

fn put_ns(out: &mut Vec<u8>, v: i64) {
    out.push(b'"');
    put_int(out, v as i128);
    out.push(b'"');
}

fn put_opt(out: &mut Vec<u8>, v: i64) {
    if v == NONE {
        out.extend_from_slice(b"null");
    } else {
        put_int(out, v as i128);
    }
}

fn put_array<T: Copy>(out: &mut Vec<u8>, values: &[T], mut each: impl FnMut(&mut Vec<u8>, T)) {
    out.push(b'[');
    for (i, v) in values.iter().enumerate() {
        if i > 0 {
            out.push(b',');
        }
        each(out, *v);
    }
    out.push(b']');
}

// ---------------------------------------------------------------------------
// Grid

struct Side {
    min: Vec<i64>,
    max: Vec<i64>,
    last: Vec<i64>,
}

impl Side {
    fn new(n: usize) -> Side {
        Side {
            min: vec![NONE; n],
            max: vec![NONE; n],
            last: vec![NONE; n],
        }
    }

    fn add(&mut self, index: usize, quote: i64) {
        if quote == NONE {
            return;
        }
        if self.min[index] == NONE || quote < self.min[index] {
            self.min[index] = quote;
        }
        if self.max[index] == NONE || quote > self.max[index] {
            self.max[index] = quote;
        }
        self.last[index] = quote;
    }

    fn write(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(b"{\"last\":");
        put_array(out, &self.last, put_opt);
        out.extend_from_slice(b",\"max\":");
        put_array(out, &self.max, put_opt);
        out.extend_from_slice(b",\"min\":");
        put_array(out, &self.min, put_opt);
        out.push(b'}');
    }
}

struct BookGrid {
    bid: Side,
    ask: Side,
    usable_ns: Vec<i64>,
    trades: Vec<u64>,
    trade_qty: Vec<i128>,
}

struct Grid {
    start: i64,
    end: i64,
    bucket_ns: i64,
    buckets: usize,
    books: Vec<BookGrid>,
}

impl Grid {
    fn new(start: i64, end: i64, bucket_ns: i64, books: usize) -> Grid {
        let buckets = ceil_div(end as i128 - start as i128, bucket_ns as i128) as usize;
        let books = (0..books)
            .map(|_| BookGrid {
                bid: Side::new(buckets),
                ask: Side::new(buckets),
                usable_ns: vec![0; buckets],
                trades: vec![0; buckets],
                trade_qty: vec![0; buckets],
            })
            .collect();
        Grid {
            start,
            end,
            bucket_ns,
            buckets,
            books,
        }
    }

    /// A usable state in force over `[a, b)`; zero length or outside the grid adds nothing.
    fn add_state(&mut self, book: usize, a: i64, b: i64, bid: i64, ask: i64) {
        let (a, b) = (a.max(self.start), b.min(self.end));
        if a >= b {
            return;
        }
        let series = &mut self.books[book];
        let first = ((a - self.start) / self.bucket_ns) as usize;
        let last = ((b - 1 - self.start) / self.bucket_ns) as usize;
        for index in first..=last {
            let low = self.start + index as i64 * self.bucket_ns;
            let high = (low + self.bucket_ns).min(self.end);
            series.usable_ns[index] += b.min(high) - a.max(low);
            series.bid.add(index, bid);
            series.ask.add(index, ask);
        }
    }

    fn add_trade(&mut self, book: usize, t: i64, qty: i64) {
        if self.start <= t && t < self.end {
            let index = ((t - self.start) / self.bucket_ns) as usize;
            self.books[book].trades[index] += 1;
            self.books[book].trade_qty[index] += qty as i128;
        }
    }

    fn document(&self, label: &str) -> Res<Vec<u8>> {
        let mut out = Vec::with_capacity(64 + self.books.len() * self.buckets * 24);
        out.extend_from_slice(b"{\"books\":[");
        for (index, series) in self.books.iter().enumerate() {
            if index > 0 {
                out.push(b',');
            }
            out.extend_from_slice(b"{\"ask\":");
            series.ask.write(&mut out);
            out.extend_from_slice(b",\"bid\":");
            series.bid.write(&mut out);
            out.extend_from_slice(b",\"book\":");
            put_int(&mut out, index as i128);
            out.extend_from_slice(b",\"trade_qty\":[");
            for (i, q) in series.trade_qty.iter().enumerate() {
                require((-MAX_SAFE..=MAX_SAFE).contains(q), || {
                    "trade_qty exceeds 2^53 - 1".into()
                })?;
                if i > 0 {
                    out.push(b',');
                }
                put_int(&mut out, *q);
            }
            out.extend_from_slice(b"],\"trades\":");
            put_array(&mut out, &series.trades, |o, v| put_int(o, v as i128));
            out.extend_from_slice(b",\"usable_ppm\":[");
            for (bucket, usable) in series.usable_ns.iter().enumerate() {
                let low = self.start + bucket as i64 * self.bucket_ns;
                let length = (low + self.bucket_ns).min(self.end) - low;
                if bucket > 0 {
                    out.push(b',');
                }
                put_int(&mut out, *usable as i128 * 1_000_000 / length as i128);
            }
            out.extend_from_slice(b"]}");
        }
        out.extend_from_slice(b"],\"bucket_ns\":");
        put_ns(&mut out, self.bucket_ns);
        out.extend_from_slice(b",\"buckets\":");
        put_int(&mut out, self.buckets as i128);
        out.extend_from_slice(b",\"end_ns\":");
        put_ns(&mut out, self.end);
        // Sorted keys: "overview_version" sorts before "start_ns", "tile_version" after.
        if label == "overview_version" {
            out.extend_from_slice(b",\"overview_version\":1,\"start_ns\":");
            put_ns(&mut out, self.start);
        } else {
            out.extend_from_slice(b",\"start_ns\":");
            put_ns(&mut out, self.start);
            out.extend_from_slice(b",\"tile_version\":1");
        }
        out.extend_from_slice(b"}\n");
        Ok(out)
    }
}

// ---------------------------------------------------------------------------
// Retained state

/// A book state installed by a `top` row.
#[derive(Clone, Copy)]
struct Install {
    t: i64,
    scope_end: i64,
    bid: i64,
    ask: i64,
    usable: bool,
    /// Where the row's canonical bytes are kept: a tile's row buffer, or the
    /// orphan buffer (`NO_TILE`) for a row outside every live tile.
    tile: u32,
    off: u32,
    len: u32,
}

#[derive(Default)]
struct BookData {
    installs: Vec<Install>,
    trades: Vec<(i64, i64)>,
}

impl BookData {
    /// When install `i` stops holding.
    fn end(&self, i: usize) -> i64 {
        let this = &self.installs[i];
        match self.installs.get(i + 1) {
            Some(next) => this.scope_end.min(next.t),
            None => this.scope_end,
        }
    }

    /// First install whose state still holds after `low` (ends are non-decreasing).
    fn first_after(&self, low: i64) -> usize {
        let (mut lo, mut hi) = (0, self.installs.len());
        while lo < hi {
            let mid = (lo + hi) / 2;
            if self.end(mid) <= low {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        lo
    }
}

pub struct SeriesBuilder {
    cfg: Config,
    start: i64,
    end: i64,
    tile_ns: i64,
    live: Vec<bool>,
    overview_bucket: i64,
    books: Vec<BookData>,
    tile_rows: Vec<Vec<u8>>,
    orphan: Vec<u8>,
    // stream state
    sha: Sha256,
    length: u64,
    lf: u64,
    carry: Vec<u8>,
    last_t: i64,
    bufs: ObjBufs,
    rowbuf: Vec<u8>,
    failure: Option<SeriesError>,
    finished: bool,
}

impl SeriesBuilder {
    pub fn new(cfg: Config) -> Res<SeriesBuilder> {
        let spans = &cfg.spans;
        require(!spans.is_empty() && cfg.books > 0, || {
            "no books or scopes".into()
        })?;
        let (start, end) = (spans[0].0, spans[spans.len() - 1].1);
        require(spans.iter().all(|(a, b)| a < b), || {
            "a profile scope is empty".into()
        })?;
        require(spans.windows(2).all(|w| w[0].1 <= w[1].0), || {
            "profile scopes overlap".into()
        })?;
        let (overview_bucket, _) = overview_grid(start, end, cfg.max_buckets)?;
        require(cfg.tile_minutes >= 1, || {
            "series_config.tile_minutes must be at least 1".into()
        })?;
        let tile_ns = cfg.tile_minutes as i128 * 60 * SECOND as i128;
        require(tile_ns <= 1i128 << 61, || {
            "series_config.tile_minutes is too large".into()
        })?;
        let tile_ns = tile_ns as i64;
        let tiles = ceil_div(end as i128 - start as i128, tile_ns as i128) as usize;
        let live = (0..tiles)
            .map(|index| {
                let low = start + index as i64 * tile_ns;
                let high = (low + tile_ns).min(end);
                spans.iter().any(|(a, b)| *a < high && low < *b)
            })
            .collect();
        Ok(SeriesBuilder {
            books: (0..cfg.books).map(|_| BookData::default()).collect(),
            tile_rows: (0..tiles).map(|_| Vec::new()).collect(),
            orphan: Vec::new(),
            start,
            end,
            tile_ns,
            live,
            overview_bucket,
            sha: Sha256::new(),
            length: 0,
            lf: 0,
            carry: Vec::new(),
            last_t: start,
            bufs: ObjBufs::default(),
            rowbuf: Vec::new(),
            failure: None,
            finished: false,
            cfg,
        })
    }

    /// Feed the next decoded bytes. A line may be split across calls.
    pub fn push(&mut self, chunk: &[u8]) -> Res<()> {
        if let Some(e) = &self.failure {
            return Err(e.clone());
        }
        match self.push_inner(chunk) {
            Ok(()) => Ok(()),
            Err(e) => {
                self.failure = Some(e.clone());
                Err(e)
            }
        }
    }

    fn push_inner(&mut self, chunk: &[u8]) -> Res<()> {
        require(!self.finished, || "push after finish".into())?;
        self.length += chunk.len() as u64;
        require(self.length <= self.cfg.identity.byte_length, || {
            format!(
                "transitions.ndjson: logical identity mismatch (byte_length exceeds {})",
                self.cfg.identity.byte_length
            )
        })?;
        self.sha.update(chunk);
        let mut rest = chunk;
        while let Some(pos) = memchr::memchr(b'\n', rest) {
            self.lf += 1;
            let (line, tail) = rest.split_at(pos);
            rest = &tail[1..];
            if self.carry.is_empty() {
                self.line(line)?;
            } else {
                self.carry.extend_from_slice(line);
                let joined = std::mem::take(&mut self.carry);
                let result = self.line(&joined);
                self.carry = joined;
                self.carry.clear();
                result?;
            }
        }
        if !rest.is_empty() {
            self.carry.extend_from_slice(rest);
            require(self.carry.len() < MAX_LINE, || {
                format!(
                    "transitions.ndjson line/truncation: line_bytes>={} max_line_bytes={MAX_LINE}",
                    self.carry.len() + 1
                )
            })?;
        }
        Ok(())
    }

    fn line(&mut self, line: &[u8]) -> Res<()> {
        require(line.len() < MAX_LINE, || {
            format!(
                "transitions.ndjson line/truncation: line_bytes={} max_line_bytes={MAX_LINE}",
                line.len() + 1
            )
        })?;
        require(std::str::from_utf8(line).is_ok(), || {
            "transitions row is not valid UTF-8".into()
        })?;
        let mut bufs = std::mem::take(&mut self.bufs);
        let result = Parser::new(line)
            .read_object(&mut bufs)
            .map_err(SeriesError::from)
            .and_then(|()| self.row(&bufs));
        self.bufs = bufs;
        result
    }

    fn row(&mut self, row: &ObjBufs) -> Res<()> {
        let field = |name: &str| -> Res<&[u8]> {
            row.get(name.as_bytes())
                .map_or_else(|| fail(format!("transitions row has no {name}")), Ok)
        };
        let t = py_int(field("t_ns")?)
            .and_then(|v| i64::try_from(v).ok())
            .map_or_else(|| fail("transitions row t_ns is not an integer"), Ok)?;
        require(t >= self.last_t, || {
            "transitions rows are not in time order".into()
        })?;
        require(self.start <= t && t < self.end, || {
            format!("transitions row outside the capture span: {t}")
        })?;
        self.last_t = t;
        let book_value = field("book")?;
        let book = canon_int(book_value);
        let book = match book {
            Some(b) if 0 <= b && (b as usize) < self.books.len() => b as usize,
            _ => {
                return fail(format!(
                    "transitions row book {}",
                    String::from_utf8_lossy(book_value)
                ))
            }
        };
        let tile = ((t - self.start) / self.tile_ns) as usize;
        let live = self.live[tile];
        let kind = field("type")?;
        let mut install = None;
        if kind == b"\"top\"" {
            let scope = canon_int(field("scope")?);
            let scope_end = match scope {
                Some(s) if 0 <= s && (s as usize) < self.cfg.spans.len() => {
                    self.cfg.spans[s as usize].1
                }
                _ => return fail("transitions row scope is not a scope index"),
            };
            if t < scope_end {
                let bid = quote_price(field("bid")?)?;
                let ask = quote_price(field("ask")?)?;
                let usable = field("validity")? == b"\"usable\"";
                install = Some(Install {
                    t,
                    scope_end,
                    bid,
                    ask,
                    usable,
                    tile: NO_TILE,
                    off: 0,
                    len: 0,
                });
            }
        } else if kind == b"\"trade\"" {
            let qty = py_int(field("qty")?)
                .and_then(|v| i64::try_from(v).ok())
                .map_or_else(|| fail("transitions trade qty is not an integer"), Ok)?;
            self.books[book].trades.push((t, qty));
        } else {
            return fail(format!(
                "unknown transitions row type {}",
                String::from_utf8_lossy(kind)
            ));
        }
        if live || install.is_some() {
            self.rowbuf.clear();
            row.emit(&mut self.rowbuf, Some(b"cut"));
            let (store, id) = if live {
                (&mut self.tile_rows[tile], tile as u32)
            } else {
                (&mut self.orphan, NO_TILE)
            };
            if live && !store.is_empty() {
                store.push(b',');
            }
            let off = store.len();
            store.extend_from_slice(&self.rowbuf);
            require(store.len() < u32::MAX as usize, || {
                "retained rows exceed 4 GiB".into()
            })?;
            if let Some(mut install) = install {
                install.tile = id;
                install.off = off as u32;
                install.len = self.rowbuf.len() as u32;
                self.books[book].installs.push(install);
            }
        }
        Ok(())
    }

    /// Verify the logical identity and build the overview document.
    pub fn finish(&mut self) -> Res<Vec<u8>> {
        if let Some(e) = &self.failure {
            return Err(e.clone());
        }
        match self.finish_inner() {
            Ok(doc) => Ok(doc),
            Err(e) => {
                self.failure = Some(e.clone());
                Err(e)
            }
        }
    }

    fn finish_inner(&mut self) -> Res<Vec<u8>> {
        require(!self.finished, || "finish called twice".into())?;
        require(self.carry.is_empty(), || {
            "transitions.ndjson line/truncation: unterminated line".into()
        })?;
        let id = &self.cfg.identity;
        let digest = self.sha.clone().finalize();
        let hex: String = digest.iter().map(|b| format!("{b:02x}")).collect();
        require(self.length == id.byte_length && hex == id.sha256, || {
            format!(
                "transitions.ndjson: logical identity mismatch (sha256/byte_length): got {hex}/{} expected {}/{}",
                self.length, id.sha256, id.byte_length
            )
        })?;
        require(self.lf == id.records, || {
            format!(
                "transitions.ndjson: record count mismatch: got {} expected {}",
                self.lf, id.records
            )
        })?;
        self.check_tile_trades()?;
        let mut grid = Grid::new(self.start, self.end, self.overview_bucket, self.books.len());
        for (index, book) in self.books.iter().enumerate() {
            for i in 0..book.installs.len() {
                let install = &book.installs[i];
                if install.usable {
                    grid.add_state(index, install.t, book.end(i), install.bid, install.ask);
                }
            }
            for &(t, qty) in &book.trades {
                grid.add_trade(index, t, qty);
            }
        }
        let doc = grid.document("overview_version")?;
        self.finished = true;
        Ok(doc)
    }

    /// `series.py` fails the build when a one-second bucket of a written tile has a
    /// trade quantity beyond 2^53 - 1; fail here, once, rather than on a later tile call.
    fn check_tile_trades(&self) -> Res<()> {
        for book in &self.books {
            let mut key: Option<(usize, i64)> = None;
            let mut sum: i128 = 0;
            for &(t, qty) in &book.trades {
                let tile = ((t - self.start) / self.tile_ns) as usize;
                if !self.live[tile] {
                    continue;
                }
                let low = self.start + tile as i64 * self.tile_ns;
                let this = (tile, (t - low) / SECOND);
                if key != Some(this) {
                    key = Some(this);
                    sum = 0;
                }
                sum += qty as i128;
                require((-MAX_SAFE..=MAX_SAFE).contains(&sum), || {
                    "trade_qty exceeds 2^53 - 1".into()
                })?;
            }
        }
        Ok(())
    }

    /// The start offsets, in whole minutes from capture start, of the tiles that
    /// overlap a scope, in order.
    pub fn tiles(&self) -> Vec<u64> {
        (0..self.live.len())
            .filter(|i| self.live[*i])
            .map(|i| i as u64 * self.cfg.tile_minutes)
            .collect()
    }

    /// The document bytes of one tile, as `jsonio.dumps` would write them.
    pub fn tile(&self, kind: TileKind, minute: u64) -> Res<Vec<u8>> {
        require(self.finished, || {
            "tile requested before finish succeeded".into()
        })?;
        let known = minute.is_multiple_of(self.cfg.tile_minutes)
            && self
                .live
                .get((minute / self.cfg.tile_minutes) as usize)
                .copied()
                .unwrap_or(false);
        require(known, || format!("no tile at minute {minute}"))?;
        let index = (minute / self.cfg.tile_minutes) as usize;
        let low = self.start + index as i64 * self.tile_ns;
        let high = (low + self.tile_ns).min(self.end);
        match kind {
            TileKind::OneSecond => self.one_second(low, high),
            TileKind::Raw => self.raw(index, low, high),
        }
    }

    fn one_second(&self, low: i64, high: i64) -> Res<Vec<u8>> {
        let mut grid = Grid::new(low, high, SECOND, self.books.len());
        for (index, book) in self.books.iter().enumerate() {
            for i in book.first_after(low)..book.installs.len() {
                let install = &book.installs[i];
                if install.t >= high {
                    break;
                }
                if install.usable {
                    grid.add_state(index, install.t, book.end(i), install.bid, install.ask);
                }
            }
            let from = book.trades.partition_point(|(t, _)| *t < low);
            for &(t, qty) in book.trades[from..].iter().take_while(|(t, _)| *t < high) {
                grid.add_trade(index, t, qty);
            }
        }
        grid.document("tile_version")
    }

    fn raw(&self, index: usize, low: i64, high: i64) -> Res<Vec<u8>> {
        let rows = &self.tile_rows[index];
        let mut out = Vec::with_capacity(rows.len() + 4096);
        out.extend_from_slice(b"{\"end_ns\":");
        put_ns(&mut out, high);
        out.extend_from_slice(b",\"initial\":[");
        let mut first = true;
        for (book, data) in self.books.iter().enumerate() {
            let before = data.installs.partition_point(|i| i.t < low);
            if before == 0 || data.installs[before - 1].scope_end <= low {
                continue;
            }
            let install = &data.installs[before - 1];
            let source = if install.tile == NO_TILE {
                &self.orphan
            } else {
                &self.tile_rows[install.tile as usize]
            };
            let canonical = &source[install.off as usize..(install.off + install.len) as usize];
            let mut bufs = ObjBufs::default();
            Parser::new(canonical).read_object(&mut bufs)?;
            let get = |name: &str| -> Res<&[u8]> {
                bufs.get(name.as_bytes())
                    .map_or_else(|| fail(format!("retained row has no {name}")), Ok)
            };
            if !first {
                out.push(b',');
            }
            first = false;
            out.extend_from_slice(b"{\"ask\":");
            out.extend_from_slice(get("ask")?);
            out.extend_from_slice(b",\"bid\":");
            out.extend_from_slice(get("bid")?);
            out.extend_from_slice(b",\"book\":");
            put_int(&mut out, book as i128);
            out.extend_from_slice(b",\"scope\":");
            out.extend_from_slice(get("scope")?);
            out.extend_from_slice(b",\"since_ns\":");
            out.extend_from_slice(get("t_ns")?);
            out.extend_from_slice(b",\"validity\":");
            out.extend_from_slice(get("validity")?);
            out.push(b'}');
        }
        out.extend_from_slice(b"],\"rows\":[");
        out.extend_from_slice(rows);
        out.extend_from_slice(b"],\"start_ns\":");
        put_ns(&mut out, low);
        out.extend_from_slice(b",\"tile_version\":1}\n");
        Ok(out)
    }
}

/// `_price`: the first element of a quote as a safe integer, or none.
fn quote_price(quote: &[u8]) -> Res<i64> {
    if quote == b"null" {
        return Ok(NONE);
    }
    let price = first_element(quote)
        .and_then(py_int)
        .map_or_else(|| fail("transitions quote has no integer price atoms"), Ok)?;
    require((-MAX_SAFE..=MAX_SAFE).contains(&price), || {
        "price atoms exceeds 2^53 - 1".into()
    })?;
    Ok(price as i64)
}
