//! Entry <-> bytes: LEB128 varints, deltas against the previous entry, table ids. Each section is
//! length-prefixed and has its own context, so an undeclared section is skipped without being read.
use crate::model::*;

pub fn put(o: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        o.push(v as u8 | 0x80);
        v >>= 7;
    }
    o.push(v as u8)
}
fn zig(o: &mut Vec<u8>, now: u64, before: u64) {
    let d = now.wrapping_sub(before) as i64;
    put(o, ((d << 1) ^ (d >> 63)) as u64)
}
fn grow<T: Clone + Default>(v: &mut Vec<T>, i: u32) -> &mut T {
    let i = i as usize;
    if v.len() <= i {
        v.resize(i + 1, T::default())
    }
    &mut v[i]
}

pub struct G<'a> {
    pub b: &'a [u8],
    pub i: usize,
}
impl<'a> G<'a> {
    #[inline(always)]
    pub fn u(&mut self) -> u64 {
        let first = self.b[self.i];
        self.i += 1;
        if first < 0x80 {
            return first as u64;
        }
        let (mut v, mut s) = ((first & 0x7f) as u64, 7);
        loop {
            let c = self.b[self.i];
            self.i += 1;
            v |= ((c & 0x7f) as u64) << s;
            if c < 0x80 {
                return v;
            }
            s += 7;
        }
    }
    #[inline(always)]
    fn z(&mut self, before: u64) -> u64 {
        let v = self.u();
        before.wrapping_add((v >> 1) ^ (v & 1).wrapping_neg())
    }
    #[inline(always)]
    fn id(&mut self) -> u32 {
        self.u() as u32
    }
    #[inline(always)]
    fn byte(&mut self) -> u8 {
        let v = self.b[self.i];
        self.i += 1;
        v
    }
    fn section(&mut self) -> G<'a> {
        let n = self.u() as usize;
        let s = G { b: &self.b[self.i..self.i + n], i: 0 };
        self.i += n;
        s
    }
}

#[derive(Default)]
pub struct Context {
    risk: u64,
    seq: u64,
    visible: u64,
    del: Vec<u64>,
    rev: Vec<u64>,
    clock: u64,
    dep: Vec<(Ref, Ref, u32)>,
}

fn put_num(o: &mut Vec<u8>, n: &Num) {
    put(o, n.atoms);
    o.push(n.scale)
}
fn num(g: &mut G) -> Num {
    Num { atoms: g.u(), scale: g.byte() }
}

/// Group address with nothing implied except the running counters.
fn put_first(o: &mut Vec<u8>, x: &mut Context, a: &Addr) {
    put(o, a.lane as u64);
    zig(o, a.seq, x.seq);
    x.seq = a.seq;
    let d = grow(&mut x.del, a.lane);
    zig(o, a.del, *d);
    *d = a.del;
    put(o, a.ev)
}
fn first(g: &mut G, x: &mut Context) -> Addr {
    let lane = g.id();
    let seq = g.z(x.seq);
    x.seq = seq;
    let d = grow(&mut x.del, lane);
    let del = g.z(*d);
    *d = del;
    Addr { seq, del, ev: g.u(), lane }
}
/// An address near `base`: one byte when only the event index differs.
fn put_near(o: &mut Vec<u8>, a: &Addr, base: &Addr) {
    let same = Addr { ev: base.ev, ..*a } == *base;
    put(o, a.ev << 1 | same as u64);
    if !same {
        put(o, a.lane as u64);
        zig(o, a.seq, base.seq);
        zig(o, a.del, base.del)
    }
}
fn near(g: &mut G, base: &Addr) -> Addr {
    let v = g.u();
    if v & 1 == 1 {
        return Addr { ev: v >> 1, ..*base };
    }
    let lane = g.id();
    Addr { ev: v >> 1, lane, seq: g.z(base.seq), del: g.z(base.del) }
}
fn put_ref(o: &mut Vec<u8>, r: &Ref, base: &Ref) {
    put_near(o, &r.addr, &base.addr);
    let same = r.order == base.order && r.pin == base.pin && r.visible == base.visible;
    o.push(same as u8);
    if !same {
        put(o, r.pin as u64);
        zig(o, r.order, base.order);
        zig(o, r.visible, base.visible)
    }
}
fn reference(g: &mut G, base: &Ref) -> Ref {
    let addr = near(g, &base.addr);
    if g.byte() == 1 {
        return Ref { addr, ..*base };
    }
    let pin = g.id();
    Ref { addr, pin, order: g.z(base.order), visible: g.z(base.visible) }
}
fn base(c: &Origin) -> Ref {
    match c {
        Origin::Group { pin, first, visible, .. } => {
            Ref { addr: *first, order: *visible, pin: *pin, visible: *visible }
        }
        Origin::Window { pin, start, .. } => Ref { addr: Addr::default(), order: *start, pin: *pin, visible: *start },
    }
}
fn put_op(o: &mut Vec<u8>, v: &Op) {
    o.push(v.change | v.side << 2 | ((v.hash != 0) as u8) << 3);
    put(o, v.book as u64);
    put_num(o, &v.price);
    if v.change != 1 {
        put_num(o, &v.qty)
    }
    if v.hash != 0 {
        put(o, v.hash as u64)
    }
}
fn op(g: &mut G) -> Op {
    let f = g.byte();
    let book = g.id();
    let price = num(g);
    let change = f & 3;
    let qty = if change != 1 { num(g) } else { Num::default() };
    Op { hash: if f & 8 != 0 { g.id() } else { 0 }, change, qty, book, price, side: f >> 2 & 1 }
}
fn put_time(o: &mut Vec<u8>, x: &mut Context, t: &Option<Time>) {
    let Some(t) = t else { return o.push(0) };
    o.push(1 | (t.ev.is_some() as u8) << 1 | (t.sent.is_some() as u8) << 2);
    put(o, t.kind as u64);
    put(o, t.res as u64);
    if let Some(v) = t.ev {
        zig(o, v, x.clock);
        x.clock = v
    }
    if let Some(v) = t.sent {
        zig(o, v, x.clock);
        x.clock = v
    }
}
fn time(g: &mut G, x: &mut Context) -> Option<Time> {
    let f = g.byte();
    if f == 0 {
        return None;
    }
    let (kind, res) = (g.id(), g.id());
    let mut clock = |on: bool| {
        on.then(|| {
            x.clock = g.z(x.clock);
            x.clock
        })
    };
    let ev = clock(f & 2 != 0);
    let sent = clock(f & 4 != 0);
    Some(Time { kind, res, ev, sent })
}

pub fn write(c: &Cut, x: &mut Context, o: &mut Vec<u8>, s: &mut Vec<u8>) {
    s.clear();
    zig(s, c.risk, x.risk);
    x.risk = c.risk;
    let window = matches!(c.origin, Origin::Window { .. });
    put(s, (c.trans.len() as u64) << 1 | window as u64);
    match &c.origin {
        Origin::Window { pin, start, end } => {
            put(s, *pin as u64);
            put(s, *start);
            put(s, *end)
        }
        Origin::Group { pin, first, last, visible } => {
            put(s, *pin as u64);
            zig(s, *visible, x.visible);
            x.visible = *visible;
            put_first(s, x, first);
            put_near(s, last, first)
        }
    }
    for t in &c.trans {
        put(s, t.book as u64);
        let r = grow(&mut x.rev, t.book);
        zig(s, t.prev, *r);
        zig(s, t.rev, t.prev);
        *r = t.rev;
        match &t.decision {
            Decision::Ops(v) => {
                put(s, (v.len() as u64) << 2);
                for v in v {
                    put_op(s, v)
                }
            }
            Decision::Snapshot { bids, asks } => {
                put(s, (bids.len() as u64) << 2 | 1);
                put(s, asks.len() as u64);
                for (p, q) in bids.iter().chain(asks) {
                    put(s, *p);
                    put(s, *q)
                }
            }
            Decision::Invalid(r) => put(s, (*r as u64) << 2 | 2),
        }
    }
    put(o, s.len() as u64);
    o.extend_from_slice(s);
    s.clear();
    let near = base(&c.origin);
    if c.control != 0 || !c.events.is_empty() {
        put(s, c.control as u64);
        put(s, c.events.len() as u64);
        for e in &c.events {
            let kind = match &e.event {
                Event::Delta(..) => 0,
                Event::Full { .. } => 1,
                Event::Trade { .. } => 2,
            };
            s.push(e.disposition << 2 | kind);
            match &e.event {
                Event::Delta(v, t) => {
                    put_op(s, v);
                    put_time(s, x, t)
                }
                Event::Full { bids, asks, book, hash, observed, time } => {
                    put(s, *book as u64);
                    put(s, *hash as u64);
                    s.push(observed.is_some() as u8);
                    if let Some(v) = observed {
                        zig(s, *v, x.clock)
                    }
                    put_time(s, x, time);
                    put(s, bids.len() as u64);
                    put(s, asks.len() as u64);
                    for (p, q) in bids.iter().chain(asks) {
                        put_num(s, p);
                        put_num(s, q)
                    }
                }
                Event::Trade { aggressor, book, price, qty, time } => {
                    s.push(*aggressor);
                    put(s, *book as u64);
                    put_num(s, price);
                    put_num(s, qty);
                    put_time(s, x, time)
                }
            }
            put_ref(s, &e.reference, &near)
        }
    }
    put(o, s.len() as u64);
    o.extend_from_slice(s);
    s.clear();
    for (d, t) in c.deps.iter().zip(&c.trans) {
        let Some(d) = d else {
            s.push(0);
            continue;
        };
        let old = grow(&mut x.dep, t.book);
        let same = (d.anchor == old.0) as u8;
        s.push(1 | same << 1 | ((d.epoch == old.2) as u8) << 2);
        if same == 0 {
            put_ref(s, &d.anchor, &near)
        }
        if d.epoch != old.2 {
            put(s, d.epoch as u64)
        }
        put_ref(s, &d.through, &near);
        *old = (d.anchor, d.through, d.epoch)
    }
    put(o, s.len() as u64);
    o.extend_from_slice(s)
}

/// `events` / `deps` say whether to decode those sections; a skipped one comes back empty.
pub fn read(g: &mut G, x: &mut Context, events: bool, deps: bool) -> Cut {
    let mut s = g.section();
    let risk = s.z(x.risk);
    x.risk = risk;
    let head = s.u();
    let pin = s.id();
    let origin = if head & 1 == 1 {
        Origin::Window { pin, start: s.u(), end: s.u() }
    } else {
        let visible = s.z(x.visible);
        x.visible = visible;
        let first = first(&mut s, x);
        Origin::Group { pin, first, last: near(&mut s, &first), visible }
    };
    let trans: Vec<Trans> = (0..head >> 1)
        .map(|_| {
            let book = s.id();
            let r = grow(&mut x.rev, book);
            let prev = s.z(*r);
            let rev = s.z(prev);
            *r = rev;
            let h = s.u();
            let decision = match h & 3 {
                0 => Decision::Ops((0..h >> 2).map(|_| op(&mut s)).collect()),
                1 => {
                    let n = s.u();
                    Decision::Snapshot {
                        bids: (0..h >> 2).map(|_| (s.u(), s.u())).collect(),
                        asks: (0..n).map(|_| (s.u(), s.u())).collect(),
                    }
                }
                _ => Decision::Invalid((h >> 2) as u32),
            };
            Trans { book, prev, rev, decision }
        })
        .collect();
    let base = base(&origin);
    let mut out = Cut { risk, origin, trans, control: 0, events: Vec::new(), deps: Vec::new() };
    let mut s = g.section();
    if events && !s.b.is_empty() {
        out.control = s.id();
        let n = s.u();
        out.events = (0..n)
            .map(|_| {
                let f = s.byte();
                let event = match f & 3 {
                    0 => {
                        let v = op(&mut s);
                        Event::Delta(v, time(&mut s, x))
                    }
                    1 => {
                        let book = s.id();
                        let hash = s.id();
                        let observed = (s.byte() == 1).then(|| s.z(x.clock));
                        let time = time(&mut s, x);
                        let (b, a) = (s.u(), s.u());
                        Event::Full {
                            bids: (0..b).map(|_| (num(&mut s), num(&mut s))).collect(),
                            asks: (0..a).map(|_| (num(&mut s), num(&mut s))).collect(),
                            book,
                            hash,
                            observed,
                            time,
                        }
                    }
                    _ => Event::Trade {
                        aggressor: s.byte(),
                        book: s.id(),
                        price: num(&mut s),
                        qty: num(&mut s),
                        time: time(&mut s, x),
                    },
                };
                Obs { disposition: f >> 2, event, reference: reference(&mut s, &base) }
            })
            .collect();
    }
    let mut s = g.section();
    if deps {
        out.deps = out
            .trans
            .iter()
            .map(|t| {
                let f = s.byte();
                if f == 0 {
                    return None;
                }
                let old = grow(&mut x.dep, t.book);
                let anchor = if f & 2 != 0 { old.0 } else { reference(&mut s, &base) };
                let epoch = if f & 4 != 0 { old.2 } else { s.id() };
                let through = reference(&mut s, &base);
                *old = (anchor, through, epoch);
                Some(Dep { anchor, epoch, through })
            })
            .collect();
    }
    out
}
