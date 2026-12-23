//! Reconstructed book state: the same rules as `replay.streams.protocol.Book`.
use crate::model::*;
use std::collections::BTreeMap;

pub const DENSE_MAX: u32 = 4;
pub enum Side {
    Dense { q: Vec<u64>, set: Vec<u64> },
    Sparse(BTreeMap<u64, u64>),
}
impl Side {
    fn new(scale: u32) -> Side {
        let n = 10usize.pow(scale.min(DENSE_MAX)) + 1;
        if scale <= DENSE_MAX {
            Side::Dense { q: vec![0; n], set: vec![0; n.div_ceil(64)] }
        } else {
            Side::Sparse(BTreeMap::new())
        }
    }
    #[inline]
    fn get(&self, p: u64) -> u64 {
        match self {
            Side::Dense { q, .. } => q[p as usize],
            Side::Sparse(m) => m.get(&p).copied().unwrap_or(0),
        }
    }
    #[inline]
    fn put(&mut self, p: u64, v: u64) {
        match self {
            Side::Dense { q, set } => {
                q[p as usize] = v;
                let (w, b) = (p as usize / 64, 1u64 << (p % 64));
                if v == 0 { set[w] &= !b } else { set[w] |= b }
            }
            Side::Sparse(m) => {
                if v == 0 {
                    m.remove(&p);
                } else {
                    m.insert(p, v);
                }
            }
        }
    }
    fn clear(&mut self) {
        match self {
            Side::Dense { q, set } => {
                for (i, w) in set.iter_mut().enumerate() {
                    while *w != 0 {
                        q[i * 64 + w.trailing_zeros() as usize] = 0;
                        *w &= *w - 1
                    }
                }
            }
            Side::Sparse(m) => m.clear(),
        }
    }
    pub fn each(&self, descending: bool, mut f: impl FnMut(u64, u64)) {
        match self {
            Side::Dense { q, set } if descending => {
                for (i, w) in set.iter().enumerate().rev() {
                    let mut w = *w;
                    while w != 0 {
                        let b = 63 - w.leading_zeros() as usize;
                        f((i * 64 + b) as u64, q[i * 64 + b]);
                        w &= !(1 << b)
                    }
                }
            }
            Side::Dense { q, set } => {
                for (i, w) in set.iter().enumerate() {
                    let mut w = *w;
                    while w != 0 {
                        let b = w.trailing_zeros() as usize;
                        f((i * 64 + b) as u64, q[i * 64 + b]);
                        w &= w - 1
                    }
                }
            }
            Side::Sparse(m) if descending => m.iter().rev().for_each(|(p, q)| f(*p, *q)),
            Side::Sparse(m) => m.iter().for_each(|(p, q)| f(*p, *q)),
        }
    }
    /// `each`, stopping once `f` returns false.
    fn until(&self, descending: bool, mut f: impl FnMut(u64, u64) -> bool) {
        let mut at = self.extreme(descending);
        while let Some(p) = at {
            if !f(p, self.get(p)) {
                return;
            }
            at = self.after(p, descending);
        }
    }
    /// The next occupied price beyond `p`, away from the best.
    fn after(&self, p: u64, descending: bool) -> Option<u64> {
        match self {
            Side::Dense { set, .. } => {
                let (i, b) = (p as usize / 64, p % 64);
                let first = if descending { set[i] & ((1 << b) - 1) } else { set[i] & !(u64::MAX >> (63 - b)) };
                let pick = |i: usize, w: u64| {
                    (i * 64 + if descending { 63 - w.leading_zeros() } else { w.trailing_zeros() } as usize) as u64
                };
                if first != 0 {
                    return Some(pick(i, first));
                }
                if descending {
                    (0..i).rev().find(|i| set[*i] != 0).map(|i| pick(i, set[i]))
                } else {
                    (i + 1..set.len()).find(|i| set[*i] != 0).map(|i| pick(i, set[i]))
                }
            }
            Side::Sparse(m) if descending => m.range(..p).next_back().map(|(p, _)| *p),
            Side::Sparse(m) => m.range(p + 1..).next().map(|(p, _)| *p),
        }
    }
    pub fn count(&self) -> usize {
        match self {
            Side::Dense { set, .. } => set.iter().map(|w| w.count_ones() as usize).sum(),
            Side::Sparse(m) => m.len(),
        }
    }
    fn extreme(&self, highest: bool) -> Option<u64> {
        match self {
            Side::Dense { set, .. } if highest => set
                .iter()
                .enumerate()
                .rev()
                .find(|(_, w)| **w != 0)
                .map(|(i, w)| (i * 64 + 63 - w.leading_zeros() as usize) as u64),
            Side::Dense { set, .. } => set
                .iter()
                .enumerate()
                .find(|(_, w)| **w != 0)
                .map(|(i, w)| (i * 64 + w.trailing_zeros() as usize) as u64),
            Side::Sparse(m) => {
                if highest {
                    m.keys().next_back().copied()
                } else {
                    m.keys().next().copied()
                }
            }
        }
    }
}
#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Validity {
    NotInitialized,
    Usable,
    Unusable,
}
pub struct Core {
    pub revision: u64,
    pub validity: Validity,
    limit: u64,
    scale: u32,
    pub sides: Option<[Side; 2]>,
    pub best: [Option<u64>; 2],
}
impl Core {
    pub fn new(scale: u32) -> Core {
        Core {
            revision: 0,
            validity: Validity::NotInitialized,
            limit: 10u64.pow(scale),
            scale,
            sides: None,
            best: [None, None],
        }
    }
    pub fn top(&self, s: usize) -> Option<(u64, u64)> {
        if self.validity != Validity::Usable {
            return None;
        }
        self.best[s].map(|p| (p, self.sides.as_ref().unwrap()[s].get(p)))
    }
    /// Quantity at `p`; 0 for an absent level or an unusable book. `None`: outside a dense side,
    /// where the Python book raises IndexError.
    pub fn quantity(&self, s: usize, p: u64) -> Option<u64> {
        if self.validity != Validity::Usable {
            return Some(0);
        }
        if p > self.limit {
            return if self.scale <= DENSE_MAX { None } else { Some(0) };
        }
        Some(self.sides.as_ref().map_or(0, |v| v[s].get(p)))
    }
    /// The best-first levels a walk of `atoms` can touch; see `replay.streams.protocol.Book.reach`.
    pub fn reach(&self, s: usize, mut atoms: i128) -> Vec<(u64, u64)> {
        let mut out = Vec::new();
        let Some(best) = self.top(s) else { return out };
        if i128::from(best.1) >= atoms {
            return vec![best];
        }
        if let Some(sides) = &self.sides {
            sides[s].until(s == 0, |p, q| {
                out.push((p, q));
                atoms -= i128::from(q);
                atoms > 0
            });
        }
        out
    }
    /// Applies one transition; returns which sides changed (bit 0 bid, bit 1 ask).
    pub fn apply(&mut self, t: &Trans) -> R<u8> {
        if t.prev != self.revision || t.rev != self.revision + 1 {
            return Err("book revision gap".into());
        }
        let mut touched = 3;
        match &t.decision {
            Decision::Ops(v) => {
                if self.validity != Validity::Usable {
                    return Err("operations on unusable book".into());
                }
                touched = 0;
                for o in v {
                    if o.price.atoms > self.limit {
                        return Err("price outside plan scale".into());
                    }
                    if o.book != t.book {
                        return Err("operation for another book".into());
                    }
                    let (s, p) = (o.side as usize, o.price.atoms);
                    let side = &mut self.sides.as_mut().unwrap()[s];
                    let old = side.get(p);
                    let new = match o.change {
                        0 => o.qty.atoms,
                        2 => old.checked_add(o.qty.atoms).ok_or("quantity range")?,
                        3 => old.checked_sub(o.qty.atoms).ok_or("invalid authoritative operation")?,
                        _ => 0,
                    };
                    side.put(p, new);
                    touched |= 1 << s;
                    let b = self.best[s];
                    if new > 0 {
                        if b.is_none_or(|b| if s == 0 { p > b } else { p < b }) {
                            self.best[s] = Some(p)
                        }
                    } else if b == Some(p) {
                        self.best[s] = side.extreme(s == 0)
                    }
                }
            }
            Decision::Snapshot { bids, asks } => {
                let scale = self.scale;
                let sides = self.sides.get_or_insert_with(|| [Side::new(scale), Side::new(scale)]);
                for (s, v) in [bids, asks].into_iter().enumerate() {
                    sides[s].clear();
                    for (p, q) in v {
                        if *p > self.limit {
                            return Err("price outside plan scale".into());
                        }
                        if *q == 0 {
                            return Err("empty snapshot level".into());
                        }
                        sides[s].put(*p, *q)
                    }
                    self.best[s] = sides[s].extreme(s == 0);
                }
                self.validity = Validity::Usable;
            }
            Decision::Invalid(_) => {
                if let Some(s) = &mut self.sides {
                    s[0].clear();
                    s[1].clear()
                }
                self.best = [None, None];
                self.validity = Validity::Unusable
            }
        }
        self.revision = t.rev;
        Ok(touched)
    }
    /// This book's line of the terminal digest.
    pub fn line(&self, instrument: &str, orientation: &str, out: &mut Vec<u8>) {
        use std::io::Write;
        let v = match self.validity {
            Validity::NotInitialized => "not_initialized",
            Validity::Usable => "usable",
            Validity::Unusable => "unusable",
        };
        write!(out, "{instrument}\t{orientation}\t{}\t{v}", self.revision).unwrap();
        for s in 0..2 {
            out.push(b'\t');
            let mut n = 0;
            if self.validity == Validity::Usable {
                self.sides.as_ref().unwrap()[s].each(s == 0, |p, q| {
                    if n > 0 {
                        out.push(b',')
                    }
                    n += 1;
                    write!(out, "{p}:{q}").unwrap()
                })
            }
        }
        out.push(b'\n')
    }
}
