//! One cut as plain integers and table ids; parse from, and render back to, the exact wire text.
use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};

pub type R<T> = Result<T, String>;

#[derive(Default)]
pub struct Fx(u64);
impl Hasher for Fx {
    fn finish(&self) -> u64 {
        self.0 ^ (self.0 >> 29)
    }
    fn write(&mut self, b: &[u8]) {
        let mut c = b.chunks_exact(8);
        for w in &mut c {
            self.0 =
                (self.0.rotate_left(5) ^ u64::from_le_bytes(w.try_into().unwrap())).wrapping_mul(0x517cc1b727220a95);
        }
        for x in c.remainder() {
            self.0 = (self.0.rotate_left(5) ^ *x as u64).wrapping_mul(0x517cc1b727220a95);
        }
    }
}
type Map<K, V> = HashMap<K, V, BuildHasherDefault<Fx>>;

/// Interned text. `strings` are JSON string contents still escaped, `raws` whole JSON values.
#[derive(Default)]
pub struct Tables {
    pub strings: Vec<Vec<u8>>,
    s: Map<Vec<u8>, u32>,
    pub raws: Vec<Vec<u8>>,
    r: Map<Vec<u8>, u32>,
    pub pins: Vec<(u32, u32)>,
    p: Map<(u32, u32), u32>,
    pub books: Vec<(u32, u32)>,
    b: Map<(u32, u32), u32>,
}
impl Tables {
    pub fn string(&mut self, v: &[u8]) -> u32 {
        if let Some(i) = self.s.get(v) {
            return *i;
        }
        let i = self.strings.len() as u32;
        self.strings.push(v.to_vec());
        self.s.insert(v.to_vec(), i);
        i
    }
    pub fn raw(&mut self, v: &[u8]) -> u32 {
        if let Some(i) = self.r.get(v) {
            return *i;
        }
        let i = self.raws.len() as u32;
        self.raws.push(v.to_vec());
        self.r.insert(v.to_vec(), i);
        i
    }
    pub fn pin(&mut self, k: (u32, u32)) -> u32 {
        if let Some(i) = self.p.get(&k) {
            return *i;
        }
        let i = self.pins.len() as u32;
        self.pins.push(k);
        self.p.insert(k, i);
        i
    }
    pub fn book(&mut self, k: (u32, u32)) -> u32 {
        if let Some(i) = self.b.get(&k) {
            return *i;
        }
        let i = self.books.len() as u32;
        self.books.push(k);
        self.b.insert(k, i);
        i
    }
}

#[derive(Clone, Copy, Default, PartialEq, Debug)]
pub struct Addr {
    pub seq: u64,
    pub del: u64,
    pub ev: u64,
    pub lane: u32,
}
#[derive(Clone, Copy, Default, PartialEq, Debug)]
pub struct Ref {
    pub addr: Addr,
    pub order: u64,
    pub pin: u32,
    pub visible: u64,
}
#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Origin {
    Window { pin: u32, start: u64, end: u64 },
    Group { pin: u32, first: Addr, last: Addr, visible: u64 },
}
#[derive(Clone, Copy, Default, PartialEq, Debug)]
pub struct Num {
    pub atoms: u64,
    pub scale: u8,
}
#[derive(Clone, Copy, PartialEq, Debug)]
/// `change`: index into CHANGES. `hash`: string id of the SHA-1 text + 1, or 0 for null.
pub struct Op {
    pub hash: u32,
    pub change: u8,
    pub qty: Num,
    pub book: u32,
    pub price: Num,
    pub side: u8,
}
#[derive(Clone, Copy, PartialEq, Debug, Default)]
/// Every member is optional; ids are string id + 1, `ev`/`sent` use a flag bit.
pub struct Time {
    pub kind: u32,
    pub res: u32,
    pub ev: Option<u64>,
    pub sent: Option<u64>,
}
#[derive(Clone, PartialEq, Debug)]
pub enum Decision {
    Ops(Vec<Op>),
    Snapshot { bids: Vec<(u64, u64)>, asks: Vec<(u64, u64)> },
    Invalid(u32),
}
#[derive(Clone, PartialEq, Debug)]
pub struct Trans {
    pub book: u32,
    pub prev: u64,
    pub rev: u64,
    pub decision: Decision,
}
#[derive(Clone, PartialEq, Debug)]
pub enum Event {
    Delta(Op, Option<Time>),
    Full {
        bids: Vec<(Num, Num)>,
        asks: Vec<(Num, Num)>,
        book: u32,
        hash: u32,
        observed: Option<u64>,
        time: Option<Time>,
    },
    Trade {
        aggressor: u8,
        book: u32,
        price: Num,
        qty: Num,
        time: Option<Time>,
    },
}
#[derive(Clone, PartialEq, Debug)]
pub struct Obs {
    pub disposition: u8,
    pub event: Event,
    pub reference: Ref,
}
#[derive(Clone, Copy, PartialEq, Debug)]
pub struct Dep {
    pub anchor: Ref,
    pub epoch: u32,
    pub through: Ref,
}
#[derive(Clone, PartialEq, Debug)]
pub struct Cut {
    pub risk: u64,
    pub origin: Origin,
    pub trans: Vec<Trans>,
    pub control: u32, // raw id + 1, or 0
    pub events: Vec<Obs>,
    pub deps: Vec<Option<Dep>>,
}

pub const CHANGES: [&str; 4] = ["set", "delete", "increase", "decrease"];
pub const DISPOSITIONS: [&str; 5] = ["observed", "applied", "duplicate", "not_authority", "invalidated"];
pub const SIDES: [&str; 2] = ["bid", "ask"];

pub struct P<'a> {
    pub b: &'a [u8],
    pub i: usize,
}
impl<'a> P<'a> {
    #[inline]
    fn lit(&mut self, s: &str) -> R<()> {
        if self.b[self.i..].starts_with(s.as_bytes()) {
            self.i += s.len();
            Ok(())
        } else {
            Err(format!(
                "expected {s:?} at {}: {:?}",
                self.i,
                String::from_utf8_lossy(&self.b[self.i..self.b.len().min(self.i + 60)])
            ))
        }
    }
    #[inline]
    fn at(&self, s: &str) -> bool {
        self.b[self.i..].starts_with(s.as_bytes())
    }
    #[inline]
    fn opt(&mut self, s: &str) -> bool {
        if self.at(s) {
            self.i += s.len();
            true
        } else {
            false
        }
    }
    #[inline]
    fn uint(&mut self) -> R<u64> {
        self.lit("\"")?;
        let mut n = 0u64;
        let start = self.i;
        while let Some(c) = self.b.get(self.i) {
            let d = c.wrapping_sub(b'0');
            if d > 9 {
                break;
            }
            n = n.checked_mul(10).and_then(|n| n.checked_add(d as u64)).ok_or("integer range")?;
            self.i += 1;
        }
        if self.i == start {
            return Err("integer".into());
        }
        self.lit("\"")?;
        Ok(n)
    }
    #[inline]
    fn text(&mut self) -> R<&'a [u8]> {
        self.lit("\"")?;
        let start = self.i;
        if let Some(n) = memchr::memchr2(b'"', b'\\', &self.b[start..]) {
            if self.b[start + n] == b'"' {
                self.i = start + n + 1;
                return Ok(&self.b[start..start + n]);
            }
        }
        loop {
            match self.b.get(self.i) {
                None => return Err("string".into()),
                Some(b'"') => break,
                Some(b'\\') => self.i += 2,
                _ => self.i += 1,
            }
        }
        let v = &self.b[start..self.i];
        self.i += 1;
        Ok(v)
    }
    fn choice(&mut self, all: &[&str]) -> R<u8> {
        let v = self.text()?;
        all.iter().position(|c| c.as_bytes() == v).map(|i| i as u8).ok_or_else(|| "choice".into())
    }
    /// The extent of any JSON value.
    fn value(&mut self) -> R<&'a [u8]> {
        let start = self.i;
        let mut depth = 0usize;
        loop {
            match *self.b.get(self.i).ok_or("value")? {
                b'"' => {
                    self.text()?;
                }
                b'{' | b'[' => {
                    depth += 1;
                    self.i += 1;
                }
                b'}' | b']' => {
                    depth = depth.checked_sub(1).ok_or("value")?;
                    self.i += 1;
                }
                _ => {
                    self.i += 1;
                }
            }
            if depth == 0 && matches!(self.b.get(self.i), None | Some(b',' | b'}' | b']')) {
                return Ok(&self.b[start..self.i]);
            }
        }
    }
    fn list<T>(&mut self, mut f: impl FnMut(&mut Self) -> R<T>) -> R<Vec<T>> {
        let mut out = Vec::new();
        self.lit("[")?;
        if self.opt("]") {
            return Ok(out);
        }
        loop {
            out.push(f(self)?);
            if self.opt("]") {
                return Ok(out);
            }
            self.lit(",")?;
        }
    }
    fn pin(&mut self, t: &mut Tables) -> R<u32> {
        self.lit("{\"derivative_address\":")?;
        let a = t.string(self.text()?);
        self.lit(",\"receipt_sha256\":")?;
        let b = t.string(self.text()?);
        self.lit("}")?;
        Ok(t.pin((a, b)))
    }
    fn addr(&mut self, t: &mut Tables) -> R<Addr> {
        self.lit("{\"canonical_seq\":")?;
        let seq = self.uint()?;
        self.lit(",\"delivery_index\":")?;
        let del = self.uint()?;
        self.lit(",\"event_index\":")?;
        let ev = self.uint()?;
        self.lit(",\"lane\":")?;
        let lane = t.string(self.text()?);
        self.lit("}")?;
        Ok(Addr { seq, del, ev, lane })
    }
    fn reference(&mut self, t: &mut Tables) -> R<Ref> {
        self.lit("{\"address\":")?;
        let addr = self.addr(t)?;
        self.lit(",\"order_ns\":")?;
        let order = self.uint()?;
        self.lit(",\"pin\":")?;
        let pin = self.pin(t)?;
        self.lit(",\"visible_ns\":")?;
        let visible = self.uint()?;
        self.lit("}")?;
        Ok(Ref { addr, order, pin, visible })
    }
    fn num(&mut self, unit: &str) -> R<Num> {
        self.lit("{\"atoms\":")?;
        let atoms = self.uint()?;
        self.lit(",\"scale\":")?;
        let scale = self.uint()?;
        self.lit(",\"unit\":\"")?;
        self.lit(unit)?;
        self.lit("\"}")?;
        Ok(Num { atoms, scale: u8::try_from(scale).map_err(|_| "scale")? })
    }
    fn hash(&mut self, t: &mut Tables) -> R<u32> {
        if self.opt("null") {
            return Ok(0);
        }
        self.lit("{\"algorithm\":\"sha1\",\"digest\":")?;
        let v = t.string(self.text()?) + 1;
        self.lit("}")?;
        Ok(v)
    }
    fn key(&mut self, t: &mut Tables) -> R<u32> {
        self.lit("\"instrument\":")?;
        let i = t.string(self.text()?);
        self.lit(",\"orientation\":")?;
        let o = t.string(self.text()?);
        Ok(t.book((i, o)))
    }
    /// Everything of a delta up to (not including) its closing brace.
    fn op(&mut self, t: &mut Tables) -> R<Op> {
        self.lit("{\"book_hash\":")?;
        let hash = self.hash(t)?;
        self.lit(",\"change\":{\"kind\":")?;
        let change = self.choice(&CHANGES)?;
        let qty = if change == 1 {
            Num::default()
        } else {
            self.lit(",\"value\":")?;
            self.num("contracts")?
        };
        self.lit("},")?;
        let book = self.key(t)?;
        self.lit(",\"price\":")?;
        let price = self.num("quote_per_contract")?;
        self.lit(",\"side\":")?;
        let side = self.choice(&SIDES)?;
        Ok(Op { hash, change, qty, book, price, side })
    }
    fn maybe(&mut self) -> R<Option<u64>> {
        if self.opt("null") { Ok(None) } else { self.uint().map(Some) }
    }
    fn name(&mut self, t: &mut Tables) -> R<u32> {
        if self.opt("null") { Ok(0) } else { Ok(t.string(self.text()?) + 1) }
    }
    fn time(&mut self, t: &mut Tables) -> R<Option<Time>> {
        if self.opt("null") {
            return Ok(None);
        }
        self.lit("{\"event_kind\":")?;
        let kind = self.name(t)?;
        self.lit(",\"event_ns\":")?;
        let ev = self.maybe()?;
        self.lit(",\"event_resolution\":")?;
        let res = self.name(t)?;
        self.lit(",\"sent_ns\":")?;
        let sent = self.maybe()?;
        self.lit("}")?;
        Ok(Some(Time { kind, res, ev, sent }))
    }
    fn level(&mut self) -> R<(Num, Num)> {
        self.lit("{\"price\":")?;
        let p = self.num("quote_per_contract")?;
        self.lit(",\"quantity\":")?;
        let q = self.num("contracts")?;
        self.lit("}")?;
        Ok((p, q))
    }
    fn pair(&mut self) -> R<(u64, u64)> {
        self.lit("[")?;
        let p = self.uint()?;
        self.lit(",")?;
        let q = self.uint()?;
        self.lit("]")?;
        Ok((p, q))
    }
    fn observation(&mut self, t: &mut Tables) -> R<Obs> {
        self.lit("{\"disposition\":")?;
        let disposition = self.choice(&DISPOSITIONS)?;
        let event = if self.opt(",\"event\":{\"kind\":\"book\",\"value\":{\"kind\":\"delta\",\"value\":") {
            let op = self.op(t)?;
            self.lit(",\"venue_time\":")?;
            let time = self.time(t)?;
            self.lit("}}}")?;
            Event::Delta(op, time)
        } else if self.opt(",\"event\":{\"kind\":\"book\",\"value\":{\"kind\":\"full\",\"value\":{\"asks\":") {
            let asks = self.list(Self::level)?;
            self.lit(",\"bids\":")?;
            let bids = self.list(Self::level)?;
            self.lit(",")?;
            let book = self.key(t)?;
            self.lit(",\"snapshot_hash\":")?;
            let hash = self.hash(t)?;
            self.lit(",\"source_observed_ns\":")?;
            let observed = self.maybe()?;
            self.lit(",\"venue_time\":")?;
            let time = self.time(t)?;
            self.lit("}}}")?;
            Event::Full { bids, asks, book, hash, observed, time }
        } else {
            self.lit(",\"event\":{\"kind\":\"trade\",\"value\":{\"aggressor\":")?;
            let aggressor = if self.opt("null") { 2 } else { self.choice(&SIDES)? };
            self.lit(",")?;
            let book = self.key(t)?;
            self.lit(",\"price\":")?;
            let price = self.num("quote_per_contract")?;
            self.lit(",\"quantity\":")?;
            let qty = self.num("contracts")?;
            self.lit(",\"venue_time\":")?;
            let time = self.time(t)?;
            self.lit("}}")?;
            Event::Trade { aggressor, book, price, qty, time }
        };
        self.lit(",\"reference\":")?;
        let reference = self.reference(t)?;
        self.lit("}")?;
        Ok(Obs { disposition, event, reference })
    }
    fn end(&self) -> R<()> {
        if self.i == self.b.len() { Ok(()) } else { Err("trailing text".into()) }
    }
}

pub const CUT_HEAD: &str = "{\"attempt_id\":\"event-file\",\"body\":{\"book_transitions\":";

pub fn parse(record: &[u8], events: &[u8], deps: &[u8], sequence: u64, t: &mut Tables) -> R<Cut> {
    let mut p = P { b: record, i: 0 };
    p.lit(CUT_HEAD)?;
    let trans = p.list(|p| {
        let decision = if p.opt("{\"decision\":{\"kind\":\"operations\",\"operations\":") {
            let v = p.list(|p| {
                let o = p.op(t)?;
                p.lit("}")?;
                Ok(o)
            })?;
            p.lit("}")?;
            Decision::Ops(v)
        } else if p.opt("{\"decision\":{\"asks\":") {
            let asks = p.list(P::pair)?;
            p.lit(",\"bids\":")?;
            let bids = p.list(P::pair)?;
            p.lit(",\"kind\":\"snapshot\"}")?;
            Decision::Snapshot { bids, asks }
        } else {
            p.lit("{\"decision\":{\"kind\":\"invalidation\",\"reason\":")?;
            let v = p.value()?;
            let v = t.raw(v);
            p.lit("}")?;
            Decision::Invalid(v)
        };
        p.lit(",\"key\":{")?;
        let book = p.key(t)?;
        p.lit("},\"previous_revision\":")?;
        let prev = p.uint()?;
        p.lit(",\"revision\":")?;
        let rev = p.uint()?;
        p.lit("}")?;
        Ok(Trans { book, prev, rev, decision })
    })?;
    p.lit(",\"origin\":")?;
    let origin = if p.opt("{\"first\":") {
        let first = p.addr(t)?;
        p.lit(",\"kind\":\"group\",\"last\":")?;
        let last = p.addr(t)?;
        p.lit(",\"pin\":")?;
        let pin = p.pin(t)?;
        p.lit(",\"visible_ns\":")?;
        let visible = p.uint()?;
        p.lit("}")?;
        Origin::Group { pin, first, last, visible }
    } else {
        p.lit("{\"end_ns\":")?;
        let end = p.uint()?;
        p.lit(",\"kind\":\"window\",\"pin\":")?;
        let pin = p.pin(t)?;
        p.lit(",\"start_ns\":")?;
        let start = p.uint()?;
        p.lit("}")?;
        Origin::Window { pin, start, end }
    };
    p.lit(",\"risk_sequence\":")?;
    let risk = p.uint()?;
    p.lit("},\"kind\":\"cut\",\"run_id\":\"event-file\",\"sequence\":")?;
    if p.uint()? != sequence {
        return Err("stream sequence gap or duplicate".into());
    }
    p.lit(",\"version\":\"4\"}")?;
    p.end()?;
    let mut p = P { b: events, i: 0 };
    p.lit("{")?;
    let control = if p.opt("\"control_events\":") {
        let v = p.value()?;
        p.lit(",")?;
        t.raw(v) + 1
    } else {
        0
    };
    p.lit("\"market_events\":")?;
    let events = p.list(|p| p.observation(t))?;
    p.lit("}")?;
    p.end()?;
    let mut p = P { b: deps, i: 0 };
    let deps = p.list(|p| {
        if p.opt("null") {
            return Ok(None);
        }
        p.lit("{\"anchor\":")?;
        let anchor = p.reference(t)?;
        p.lit(",\"epoch\":")?;
        let epoch = p.name(t)?;
        p.lit(",\"through\":")?;
        let through = p.reference(t)?;
        p.lit("}")?;
        Ok(Some(Dep { anchor, epoch, through }))
    })?;
    p.end()?;
    if deps.len() != trans.len() {
        return Err("deps alignment".into());
    }
    Ok(Cut { risk, origin, trans, control, events, deps })
}

/// The inverse of `parse`: exactly the three wire lines, each ending in LF.
pub fn render(c: &Cut, sequence: u64, t: &Tables, out: &mut Vec<u8>) {
    let mut w = W { o: out, t };
    w.s(CUT_HEAD);
    w.list(&c.trans, |w, x| {
        w.s("{\"decision\":");
        match &x.decision {
            Decision::Ops(v) => {
                w.s("{\"kind\":\"operations\",\"operations\":");
                w.list(v, |w, o| {
                    w.op(o);
                    w.s("}")
                });
                w.s("}")
            }
            Decision::Snapshot { bids, asks } => {
                w.s("{\"asks\":");
                w.list(asks, W::pair);
                w.s(",\"bids\":");
                w.list(bids, W::pair);
                w.s(",\"kind\":\"snapshot\"}")
            }
            Decision::Invalid(r) => {
                w.s("{\"kind\":\"invalidation\",\"reason\":");
                w.o.extend_from_slice(&t.raws[*r as usize]);
                w.s("}")
            }
        }
        w.s(",\"key\":{");
        w.key(x.book);
        w.s("},\"previous_revision\":");
        w.n(x.prev);
        w.s(",\"revision\":");
        w.n(x.rev);
        w.s("}")
    });
    w.s(",\"origin\":");
    match &c.origin {
        Origin::Group { pin, first, last, visible } => {
            w.s("{\"first\":");
            w.addr(first);
            w.s(",\"kind\":\"group\",\"last\":");
            w.addr(last);
            w.s(",\"pin\":");
            w.pin(*pin);
            w.s(",\"visible_ns\":");
            w.n(*visible)
        }
        Origin::Window { pin, start, end } => {
            w.s("{\"end_ns\":");
            w.n(*end);
            w.s(",\"kind\":\"window\",\"pin\":");
            w.pin(*pin);
            w.s(",\"start_ns\":");
            w.n(*start)
        }
    }
    w.s("},\"risk_sequence\":");
    w.n(c.risk);
    w.s("},\"kind\":\"cut\",\"run_id\":\"event-file\",\"sequence\":");
    w.n(sequence);
    w.s(",\"version\":\"4\"}\n{");
    if c.control != 0 {
        w.s("\"control_events\":");
        w.o.extend_from_slice(&t.raws[c.control as usize - 1]);
        w.s(",")
    }
    w.s("\"market_events\":");
    w.list(&c.events, |w, x| {
        w.s("{\"disposition\":\"");
        w.s(DISPOSITIONS[x.disposition as usize]);
        match &x.event {
            Event::Delta(o, time) => {
                w.s("\",\"event\":{\"kind\":\"book\",\"value\":{\"kind\":\"delta\",\"value\":");
                w.op(o);
                w.s(",\"venue_time\":");
                w.time(time);
                w.s("}}}")
            }
            Event::Full { bids, asks, book, hash, observed, time } => {
                w.s("\",\"event\":{\"kind\":\"book\",\"value\":{\"kind\":\"full\",\"value\":{\"asks\":");
                w.list(asks, W::level);
                w.s(",\"bids\":");
                w.list(bids, W::level);
                w.s(",");
                w.key(*book);
                w.s(",\"snapshot_hash\":");
                w.hash(*hash);
                w.s(",\"source_observed_ns\":");
                w.maybe(*observed);
                w.s(",\"venue_time\":");
                w.time(time);
                w.s("}}}")
            }
            Event::Trade { aggressor, book, price, qty, time } => {
                w.s("\",\"event\":{\"kind\":\"trade\",\"value\":{\"aggressor\":");
                if *aggressor == 2 {
                    w.s("null")
                } else {
                    w.s("\"");
                    w.s(SIDES[*aggressor as usize]);
                    w.s("\"")
                }
                w.s(",");
                w.key(*book);
                w.s(",\"price\":");
                w.num(price, "quote_per_contract");
                w.s(",\"quantity\":");
                w.num(qty, "contracts");
                w.s(",\"venue_time\":");
                w.time(time);
                w.s("}}")
            }
        }
        w.s(",\"reference\":");
        w.reference(&x.reference);
        w.s("}")
    });
    w.s("}\n");
    w.list(&c.deps, |w, d| match d {
        None => w.s("null"),
        Some(d) => {
            w.s("{\"anchor\":");
            w.reference(&d.anchor);
            w.s(",\"epoch\":");
            w.name(d.epoch);
            w.s(",\"through\":");
            w.reference(&d.through);
            w.s("}")
        }
    });
    w.s("\n");
}

struct W<'a> {
    o: &'a mut Vec<u8>,
    t: &'a Tables,
}
impl W<'_> {
    #[inline]
    fn s(&mut self, v: &str) {
        self.o.extend_from_slice(v.as_bytes())
    }
    #[inline]
    fn n(&mut self, v: u64) {
        self.o.push(b'"');
        self.o.extend_from_slice(itoa::Buffer::new().format(v).as_bytes());
        self.o.push(b'"')
    }
    fn text(&mut self, id: u32) {
        self.o.push(b'"');
        self.o.extend_from_slice(&self.t.strings[id as usize]);
        self.o.push(b'"')
    }
    fn name(&mut self, id: u32) {
        if id == 0 { self.s("null") } else { self.text(id - 1) }
    }
    fn maybe(&mut self, v: Option<u64>) {
        match v {
            None => self.s("null"),
            Some(v) => self.n(v),
        }
    }
    fn list<T>(&mut self, v: &[T], mut f: impl FnMut(&mut Self, &T)) {
        self.s("[");
        for (i, x) in v.iter().enumerate() {
            if i > 0 {
                self.s(",")
            }
            f(self, x)
        }
        self.s("]")
    }
    fn pin(&mut self, p: u32) {
        let (a, b) = self.t.pins[p as usize];
        self.s("{\"derivative_address\":");
        self.text(a);
        self.s(",\"receipt_sha256\":");
        self.text(b);
        self.s("}")
    }
    fn addr(&mut self, a: &Addr) {
        self.s("{\"canonical_seq\":");
        self.n(a.seq);
        self.s(",\"delivery_index\":");
        self.n(a.del);
        self.s(",\"event_index\":");
        self.n(a.ev);
        self.s(",\"lane\":");
        self.text(a.lane);
        self.s("}")
    }
    fn reference(&mut self, r: &Ref) {
        self.s("{\"address\":");
        self.addr(&r.addr);
        self.s(",\"order_ns\":");
        self.n(r.order);
        self.s(",\"pin\":");
        self.pin(r.pin);
        self.s(",\"visible_ns\":");
        self.n(r.visible);
        self.s("}")
    }
    fn num(&mut self, v: &Num, unit: &str) {
        self.s("{\"atoms\":");
        self.n(v.atoms);
        self.s(",\"scale\":");
        self.n(v.scale as u64);
        self.s(",\"unit\":\"");
        self.s(unit);
        self.s("\"}")
    }
    fn hash(&mut self, h: u32) {
        if h == 0 {
            self.s("null")
        } else {
            self.s("{\"algorithm\":\"sha1\",\"digest\":");
            self.text(h - 1);
            self.s("}")
        }
    }
    fn key(&mut self, b: u32) {
        let (i, o) = self.t.books[b as usize];
        self.s("\"instrument\":");
        self.text(i);
        self.s(",\"orientation\":");
        self.text(o)
    }
    fn op(&mut self, o: &Op) {
        self.s("{\"book_hash\":");
        self.hash(o.hash);
        self.s(",\"change\":{\"kind\":\"");
        self.s(CHANGES[o.change as usize]);
        self.s("\"");
        if o.change != 1 {
            self.s(",\"value\":");
            self.num(&o.qty, "contracts")
        }
        self.s("},");
        self.key(o.book);
        self.s(",\"price\":");
        self.num(&o.price, "quote_per_contract");
        self.s(",\"side\":\"");
        self.s(SIDES[o.side as usize]);
        self.s("\"")
    }
    fn time(&mut self, t: &Option<Time>) {
        match t {
            None => self.s("null"),
            Some(t) => {
                self.s("{\"event_kind\":");
                self.name(t.kind);
                self.s(",\"event_ns\":");
                self.maybe(t.ev);
                self.s(",\"event_resolution\":");
                self.name(t.res);
                self.s(",\"sent_ns\":");
                self.maybe(t.sent);
                self.s("}")
            }
        }
    }
    fn level(&mut self, l: &(Num, Num)) {
        self.s("{\"price\":");
        self.num(&l.0, "quote_per_contract");
        self.s(",\"quantity\":");
        self.num(&l.1, "contracts");
        self.s("}")
    }
    fn pair(&mut self, l: &(u64, u64)) {
        self.s("[");
        self.n(l.0);
        self.s(",");
        self.n(l.1);
        self.s("]")
    }
}
