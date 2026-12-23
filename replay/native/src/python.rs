//! The Python face: cut bodies as ordinary dicts, lists and strings, and `Book` with the interface of
//! `replay.streams.protocol.Book`. Everything goes through PyO3's checked calls.
use crate::{
    book::{Core, Validity},
    convert as conv,
    model::*,
    reader::CutReader,
};
use pyo3::{
    exceptions::{PyIndexError, PyKeyError, PyValueError},
    intern,
    prelude::*,
    types::{PyDict, PyInt, PyList, PyString, PyTuple},
};

/// Raised together with `replay/cut_file.py`'s, whenever this module's interface or output changes.
const API: u32 = 1;
const PRICE_SCALES: u32 = 5; // cached price objects: scales 0 to 4
const SMALL: u64 = 1024;

type Value<'py> = Bound<'py, PyAny>;
type Text = Py<PyString>;

fn bad(e: impl Into<String>) -> PyErr {
    PyValueError::new_err(e.into())
}
fn int(py: Python<'_>, v: u64) -> Value<'_> {
    PyString::new(py, itoa::Buffer::new().format(v)).into_any()
}
fn none(py: Python<'_>) -> Value<'_> {
    py.None().into_bound(py)
}
fn dict<'py, const N: usize>(py: Python<'py>, items: [(&Text, Value<'py>); N]) -> PyResult<Value<'py>> {
    let d = PyDict::new(py);
    for (k, v) in items {
        d.set_item(k.bind(py), v)?
    }
    Ok(d.into_any())
}
fn list<'py, T>(py: Python<'py>, v: &[T], f: impl FnMut(&T) -> PyResult<Value<'py>>) -> PyResult<Value<'py>> {
    Ok(PyList::new(py, v.iter().map(f).collect::<PyResult<Vec<_>>>()?)?.into_any())
}

macro_rules! names { ($($n:ident)*) => {
    struct Names { $($n: Text),* }
    impl Names { fn new(py: Python<'_>) -> Names { Names { $($n: PyString::intern(py, stringify!($n)).unbind()),* } } }
} }
names!(address aggressor algorithm anchor applied ask asks atoms bid bids book book_hash book_transitions canonical_seq
    change contracts control_events cut decision decrease delete delivery_index delta dependency derivative_address digest
    disposition duplicate end_ns epoch event event_index event_kind event_ns event_resolution first full group increase
    instrument invalidated invalidation key kind lane last market_events not_authority not_initialized observed operations
    order_ns orientation origin pin previous_revision price quantity quote_per_contract reason receipt_sha256 reference
    revision risk_sequence scale sent_ns set sha1 side snapshot snapshot_hash source_observed_ns start_ns through trade unit
    unusable usable value venue_time visible_ns window);

/// Objects reused between cuts, as the wire decoder's strings are not: ids, pins, book keys, prices, small integers.
/// Strategies must not change them; `check` proves at the end that none did.
struct Shared {
    n: Names,
    strings: Vec<Text>,
    raws: Vec<String>,
    reasons: Vec<Py<PyAny>>,
    pins: Vec<Py<PyAny>>,
    keys: Vec<Py<PyAny>>,
    table: Vec<(u32, u32)>, // book id -> instrument, orientation string ids
    pin_table: Vec<(u32, u32)>,
    small: Vec<Py<PyAny>>,
    prices: Vec<Vec<Option<Py<PyAny>>>>,
    delete: Py<PyAny>,
    clock: Option<(u64, Py<PyAny>)>, // most clocks in a cut repeat
}

impl Shared {
    fn t<'py>(&self, py: Python<'py>, name: &Text) -> Value<'py> {
        name.bind(py).clone().into_any()
    }
    fn string<'py>(&self, py: Python<'py>, id: u32) -> Value<'py> {
        self.t(py, &self.strings[id as usize])
    }
    fn name<'py>(&self, py: Python<'py>, id: u32) -> Value<'py> {
        if id == 0 { none(py) } else { self.string(py, id - 1) }
    }
    fn maybe<'py>(&self, py: Python<'py>, v: Option<u64>) -> Value<'py> {
        v.map_or_else(|| none(py), |v| int(py, v))
    }
    fn count<'py>(&self, py: Python<'py>, v: u64) -> Value<'py> {
        if v < SMALL { self.small[v as usize].bind(py).clone() } else { int(py, v) }
    }
    fn clock<'py>(&mut self, py: Python<'py>, v: u64) -> Value<'py> {
        if let Some((last, object)) = &self.clock {
            if *last == v {
                return object.bind(py).clone();
            }
        }
        let object = int(py, v);
        self.clock = Some((v, object.clone().unbind()));
        object
    }
    fn number<'py>(&self, py: Python<'py>, v: &Num, unit: &Text) -> PyResult<Value<'py>> {
        let n = &self.n;
        let scale = self.count(py, v.scale.into());
        dict(py, [(&n.atoms, int(py, v.atoms)), (&n.scale, scale), (&n.unit, self.t(py, unit))])
    }
    fn price<'py>(&mut self, py: Python<'py>, p: &Num) -> PyResult<Value<'py>> {
        let slot = (p.scale as usize, p.atoms as usize);
        let known = self.prices.get(slot.0).and_then(|v| v.get(slot.1));
        if let Some(Some(object)) = known {
            return Ok(object.bind(py).clone());
        }
        let cached = known.is_some();
        let object = self.number(py, p, &self.n.quote_per_contract)?;
        if cached {
            self.prices[slot.0][slot.1] = Some(object.clone().unbind())
        }
        Ok(object)
    }
    fn quantity<'py>(&self, py: Python<'py>, q: &Num) -> PyResult<Value<'py>> {
        self.number(py, q, &self.n.contracts)
    }
    fn pin<'py>(&self, py: Python<'py>, id: u32) -> Value<'py> {
        self.pins[id as usize].bind(py).clone()
    }
    fn address<'py>(&self, py: Python<'py>, a: &Addr) -> PyResult<Value<'py>> {
        let n = &self.n;
        let items = [
            (&n.canonical_seq, int(py, a.seq)),
            (&n.delivery_index, int(py, a.del)),
            (&n.event_index, self.count(py, a.ev)),
            (&n.lane, self.string(py, a.lane)),
        ];
        dict(py, items)
    }
    fn reference<'py>(&mut self, py: Python<'py>, r: &Ref) -> PyResult<Value<'py>> {
        let (address, order, visible) =
            (self.address(py, &r.addr)?, self.clock(py, r.order), self.clock(py, r.visible));
        let n = &self.n;
        let pin = self.pin(py, r.pin);
        dict(py, [(&n.address, address), (&n.order_ns, order), (&n.pin, pin), (&n.visible_ns, visible)])
    }
    fn hash<'py>(&self, py: Python<'py>, id: u32) -> PyResult<Value<'py>> {
        let n = &self.n;
        if id == 0 {
            return Ok(none(py));
        }
        dict(py, [(&n.algorithm, self.t(py, &n.sha1)), (&n.digest, self.string(py, id - 1))])
    }
    fn side<'py>(&self, py: Python<'py>, side: u8) -> Value<'py> {
        self.t(py, if side == 0 { &self.n.bid } else { &self.n.ask })
    }
    fn book<'py>(&self, py: Python<'py>, id: u32) -> (Value<'py>, Value<'py>) {
        let (instrument, orientation) = self.table[id as usize];
        (self.string(py, instrument), self.string(py, orientation))
    }
    /// An operation; an observed delta is the same object with a venue time.
    fn operation<'py>(&mut self, py: Python<'py>, o: &Op, time: Option<&Option<Time>>) -> PyResult<Value<'py>> {
        let price = self.price(py, &o.price)?;
        let n = &self.n;
        let change = if o.change == 1 {
            self.delete.bind(py).clone()
        } else {
            let kind = [&n.set, &n.delete, &n.increase, &n.decrease][o.change as usize];
            dict(py, [(&n.kind, self.t(py, kind)), (&n.value, self.quantity(py, &o.qty)?)])?
        };
        let (instrument, orientation) = self.book(py, o.book);
        let items = [
            (&n.book_hash, self.hash(py, o.hash)?),
            (&n.change, change),
            (&n.instrument, instrument),
            (&n.orientation, orientation),
            (&n.price, price),
            (&n.side, self.side(py, o.side)),
        ];
        let d = dict(py, items)?;
        if let Some(time) = time {
            d.set_item(n.venue_time.bind(py), self.time(py, time)?)?
        }
        Ok(d)
    }
    fn time<'py>(&self, py: Python<'py>, time: &Option<Time>) -> PyResult<Value<'py>> {
        let Some(t) = time else { return Ok(none(py)) };
        let n = &self.n;
        let items = [
            (&n.event_kind, self.name(py, t.kind)),
            (&n.event_ns, self.maybe(py, t.ev)),
            (&n.event_resolution, self.name(py, t.res)),
            (&n.sent_ns, self.maybe(py, t.sent)),
        ];
        dict(py, items)
    }
    fn tagged<'py>(&self, py: Python<'py>, kind: &Text, value: Value<'py>) -> PyResult<Value<'py>> {
        dict(py, [(&self.n.kind, self.t(py, kind)), (&self.n.value, value)])
    }
    fn observation<'py>(&mut self, py: Python<'py>, x: &Obs) -> PyResult<Value<'py>> {
        let event = match &x.event {
            Event::Delta(operation, time) => {
                let value = self.operation(py, operation, Some(time))?;
                self.tagged(py, &self.n.book, self.tagged(py, &self.n.delta, value)?)?
            }
            Event::Full { bids, asks, book, hash, observed, time } => {
                let mut side = |levels: &[(Num, Num)]| {
                    list(py, levels, |(p, q)| {
                        let price = self.price(py, p)?;
                        dict(py, [(&self.n.price, price), (&self.n.quantity, self.quantity(py, q)?)])
                    })
                };
                let (asks, bids) = (side(asks)?, side(bids)?);
                let (instrument, orientation) = self.book(py, *book);
                let n = &self.n;
                let items = [
                    (&n.asks, asks),
                    (&n.bids, bids),
                    (&n.instrument, instrument),
                    (&n.orientation, orientation),
                    (&n.snapshot_hash, self.hash(py, *hash)?),
                    (&n.source_observed_ns, self.maybe(py, *observed)),
                    (&n.venue_time, self.time(py, time)?),
                ];
                self.tagged(py, &n.book, self.tagged(py, &n.full, dict(py, items)?)?)?
            }
            Event::Trade { aggressor, book, price, qty, time } => {
                let price = self.price(py, price)?;
                let (instrument, orientation) = self.book(py, *book);
                let n = &self.n;
                let items = [
                    (&n.aggressor, if *aggressor == 2 { none(py) } else { self.side(py, *aggressor) }),
                    (&n.instrument, instrument),
                    (&n.orientation, orientation),
                    (&n.price, price),
                    (&n.quantity, self.quantity(py, qty)?),
                    (&n.venue_time, self.time(py, time)?),
                ];
                self.tagged(py, &n.trade, dict(py, items)?)?
            }
        };
        let reference = self.reference(py, &x.reference)?;
        let n = &self.n;
        let kinds = [&n.observed, &n.applied, &n.duplicate, &n.not_authority, &n.invalidated];
        let disposition = self.t(py, kinds[x.disposition as usize]);
        dict(py, [(&n.disposition, disposition), (&n.event, event), (&n.reference, reference)])
    }
    fn origin<'py>(&mut self, py: Python<'py>, o: &Origin) -> PyResult<Value<'py>> {
        match o {
            Origin::Group { pin, first, last, visible } => {
                let (first, last) = (self.address(py, first)?, self.address(py, last)?);
                let visible = self.clock(py, *visible);
                let n = &self.n;
                let items = [
                    (&n.first, first),
                    (&n.kind, self.t(py, &n.group)),
                    (&n.last, last),
                    (&n.pin, self.pin(py, *pin)),
                    (&n.visible_ns, visible),
                ];
                dict(py, items)
            }
            Origin::Window { pin, start, end } => {
                let n = &self.n;
                let items = [
                    (&n.end_ns, int(py, *end)),
                    (&n.kind, self.t(py, &n.window)),
                    (&n.pin, self.pin(py, *pin)),
                    (&n.start_ns, int(py, *start)),
                ];
                dict(py, items)
            }
        }
    }
    /// The decision, and what an invalidation leaves as the book's reason.
    fn decision<'py>(&mut self, py: Python<'py>, d: &Decision) -> PyResult<Value<'py>> {
        match d {
            Decision::Ops(v) => {
                let operations = list(py, v, |o| self.operation(py, o, None))?;
                let n = &self.n;
                dict(py, [(&n.kind, self.t(py, &n.operations)), (&n.operations, operations)])
            }
            Decision::Snapshot { bids, asks } => {
                let side = |v: &[(u64, u64)]| {
                    list(py, v, |(p, q)| Ok(PyList::new(py, [int(py, *p), int(py, *q)])?.into_any()))
                };
                let n = &self.n;
                dict(py, [(&n.asks, side(asks)?), (&n.bids, side(bids)?), (&n.kind, self.t(py, &n.snapshot))])
            }
            Decision::Invalid(reason) => {
                let n = &self.n;
                let reason = self.reasons[*reason as usize].bind(py).clone();
                dict(py, [(&n.kind, self.t(py, &n.invalidation)), (&n.reason, reason)])
            }
        }
    }
    fn dependency<'py>(&mut self, py: Python<'py>, d: &Option<Dep>) -> PyResult<Value<'py>> {
        let Some(d) = d else { return Ok(none(py)) };
        let (anchor, through) = (self.reference(py, &d.anchor)?, self.reference(py, &d.through)?);
        let n = &self.n;
        dict(py, [(&n.anchor, anchor), (&n.epoch, self.name(py, d.epoch)), (&n.through, through)])
    }

    /// Every shared object still holds exactly what it was built with.
    fn check(&self, py: Python<'_>) -> PyResult<()> {
        let n = &self.n;
        let holds = |object: &Py<PyAny>, items: &[(&Text, &Value<'_>)]| -> PyResult<bool> {
            let d = object.bind(py).cast::<PyDict>()?;
            let mut same = d.len() == items.len();
            for (k, v) in items {
                same &= d.get_item(k.bind(py))?.is_some_and(|x| x.eq(v).unwrap_or(false))
            }
            Ok(same)
        };
        let mut same = holds(&self.delete, &[(&n.kind, &self.t(py, &n.delete))])?;
        for (object, (a, b)) in self.keys.iter().zip(&self.table) {
            let (a, b) = (self.string(py, *a), self.string(py, *b));
            same &= holds(object, &[(&n.instrument, &a), (&n.orientation, &b)])?
        }
        for (object, (a, b)) in self.pins.iter().zip(&self.pin_table) {
            let (a, b) = (self.string(py, *a), self.string(py, *b));
            same &= holds(object, &[(&n.derivative_address, &a), (&n.receipt_sha256, &b)])?
        }
        let unit = self.t(py, &n.quote_per_contract);
        for (scale, prices) in self.prices.iter().enumerate() {
            let scale = int(py, scale as u64);
            for (atoms, object) in prices.iter().enumerate() {
                if let Some(object) = object {
                    let atoms = int(py, atoms as u64);
                    same &= holds(object, &[(&n.atoms, &atoms), (&n.scale, &scale), (&n.unit, &unit)])?
                }
            }
        }
        let json = py.import(intern!(py, "json"))?;
        for (object, raw) in self.reasons.iter().zip(&self.raws) {
            same &= json.call_method1(intern!(py, "loads"), (raw,))?.eq(object.bind(py))?
        }
        if same { Ok(()) } else { Err(bad("a strategy changed an object shared between cuts")) }
    }
}

/// One planned book, changed in place by its reader; see `replay.streams.protocol.Book`.
#[pyclass(module = "replay_cutfile")]
struct Book {
    core: Core,
    levels: [Option<Py<PyTuple>>; 2],
    as_of: Option<Py<PyAny>>,
    reason: Option<Py<PyAny>>,
    dependency: Option<Py<PyAny>>,
    deps: bool,
    names: [Text; 3],
    error: Py<PyAny>,
}

impl Book {
    fn refuse(&self, py: Python<'_>, message: &str) -> PyErr {
        self.error.bind(py).call1((message,)).map_or_else(|e| e, PyErr::from_value)
    }
    fn side(side: &Bound<'_, PyAny>) -> Option<usize> {
        match side.cast::<PyString>().ok()?.to_str().ok()? {
            "bid" => Some(0),
            "ask" => Some(1),
            _ => None,
        }
    }
    fn full<'py>(&mut self, py: Python<'py>, s: usize) -> PyResult<Bound<'py, PyTuple>> {
        if let Some(levels) = &self.levels[s] {
            return Ok(levels.bind(py).clone());
        }
        let mut levels = Vec::new();
        if self.core.validity == Validity::Usable {
            if let Some(sides) = &self.core.sides {
                sides[s].each(s == 0, |p, q| levels.push((p, q)))
            }
        }
        let levels = PyTuple::new(py, levels)?;
        self.levels[s] = Some(levels.clone().unbind());
        Ok(levels)
    }
}

#[pymethods]
impl Book {
    #[getter]
    fn revision(&self) -> u64 {
        self.core.revision
    }
    #[getter]
    fn validity(&self, py: Python<'_>) -> Text {
        self.names[self.core.validity as usize].clone_ref(py)
    }
    #[getter]
    fn as_of(&self, py: Python<'_>) -> Option<Py<PyAny>> {
        self.as_of.as_ref().map(|v| v.clone_ref(py))
    }
    #[getter]
    fn reason(&self, py: Python<'_>) -> Option<Py<PyAny>> {
        self.reason.as_ref().map(|v| v.clone_ref(py))
    }
    #[getter]
    fn dependency(&self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        if !self.deps {
            return Err(self.refuse(py, "undeclared section: deps"));
        }
        Ok(self.dependency.as_ref().map(|v| v.clone_ref(py)))
    }
    #[pyo3(signature = (side, n=None))]
    fn levels<'py>(
        &mut self,
        py: Python<'py>,
        side: &Bound<'py, PyAny>,
        n: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyTuple>> {
        let s = Book::side(side).ok_or_else(|| self.refuse(py, "invalid wire value"))?;
        let Some(n) = n else { return self.full(py, s) };
        if !n.is_exact_instance_of::<PyInt>() || n.lt(0)? {
            return Err(self.refuse(py, "level count"));
        }
        if n.eq(1)? {
            return PyTuple::new(py, self.core.top(s));
        }
        let full = self.full(py, s)?;
        let n = n.extract::<usize>().unwrap_or(usize::MAX).min(full.len());
        Ok(full.get_slice(0, n))
    }
    fn quantity(&self, side: &Bound<'_, PyAny>, price: u64) -> PyResult<u64> {
        if self.core.validity != Validity::Usable {
            return Ok(0);
        }
        let s = Book::side(side).ok_or_else(|| PyKeyError::new_err(side.clone().unbind()))?;
        self.core.quantity(s, price).ok_or_else(|| PyIndexError::new_err("list index out of range"))
    }
    fn reach<'py>(&self, py: Python<'py>, side: &Bound<'py, PyAny>, atoms: i128) -> PyResult<Bound<'py, PyTuple>> {
        if self.core.validity != Validity::Usable {
            return Ok(PyTuple::empty(py));
        }
        let s = Book::side(side).ok_or_else(|| PyKeyError::new_err(side.clone().unbind()))?;
        PyTuple::new(py, self.core.reach(s, atoms))
    }
    fn best_bid(&self) -> Option<(u64, u64)> {
        self.core.top(0)
    }
    fn best_ask(&self) -> Option<(u64, u64)> {
        self.core.top(1)
    }
    #[getter]
    fn bids<'py>(&mut self, py: Python<'py>) -> PyResult<Bound<'py, PyTuple>> {
        self.full(py, 0)
    }
    #[getter]
    fn asks<'py>(&mut self, py: Python<'py>) -> PyResult<Bound<'py, PyTuple>> {
        self.full(py, 1)
    }
    fn __repr__(&self, py: Python<'_>) -> PyResult<String> {
        let n = |s: usize| self.core.sides.as_ref().map_or(0, |v| v[s].count());
        let validity = self.validity(py);
        let validity = validity.bind(py).to_str()?;
        Ok(format!("Book(revision={}, validity='{validity}', bids={}, asks={})", self.core.revision, n(0), n(1)))
    }
}

/// Iterates the cuts between the initial and the terminal record, whose wire text it carries unread.
#[pyclass(module = "replay_cutfile")]
struct Reader {
    source: CutReader,
    shared: Shared,
    plans: Vec<(String, String, u32)>,
    books: Vec<Py<Book>>,
    slot: Vec<Option<usize>>, // book id -> position in `books`
    revisions: Vec<Option<Py<PyAny>>>,
    sequence: u64,
    failed: bool,
    events: bool,
    deps: bool,
    cut: Py<PyAny>,
    body: Py<PyAny>,
    view: Py<PyAny>,
    #[pyo3(get)]
    entries: u64,
    #[pyo3(get)]
    risk_sequence: u64,
    #[pyo3(get)]
    initial: String,
    #[pyo3(get)]
    terminal: String,
    #[pyo3(get)]
    logical_sha256: String,
    #[pyo3(get)]
    stored_sha256: String,
}

impl Reader {
    fn build<'py>(&mut self, py: Python<'py>, c: &Cut) -> PyResult<Value<'py>> {
        let origin = self.shared.origin(py, &c.origin)?;
        let mut transitions = Vec::with_capacity(c.trans.len());
        for (i, t) in c.trans.iter().enumerate() {
            let slot = self.slot[t.book as usize].ok_or_else(|| bad("unplanned transition"))?;
            let mut book = self.books[slot].bind(py).try_borrow_mut()?;
            let touched = book.core.apply(t).map_err(bad)?;
            for s in 0..2 {
                if touched >> s & 1 == 1 {
                    book.levels[s] = None
                }
            }
            let decision = self.shared.decision(py, &t.decision)?;
            book.as_of = Some(origin.clone().unbind());
            match &t.decision {
                Decision::Ops(_) => {}
                Decision::Snapshot { .. } => book.reason = None,
                Decision::Invalid(r) => book.reason = Some(self.shared.reasons[*r as usize].clone_ref(py)),
            }
            let previous = self.revisions[slot].take().map_or_else(|| int(py, t.prev), |v| v.into_bound(py));
            let revision = int(py, t.rev);
            self.revisions[slot] = Some(revision.clone().unbind());
            let dependency = if self.deps { Some(self.shared.dependency(py, &c.deps[i])?) } else { None };
            let n = &self.shared.n;
            let key = self.shared.keys[t.book as usize].bind(py).clone();
            let items =
                [(&n.decision, decision), (&n.key, key), (&n.previous_revision, previous), (&n.revision, revision)];
            let transition = dict(py, items)?;
            if let Some(dependency) = dependency {
                let keep = !dependency.is_none() && !matches!(t.decision, Decision::Invalid(_));
                book.dependency = keep.then(|| dependency.clone().unbind());
                transition.set_item(n.dependency.bind(py), dependency)?
            }
            transitions.push(transition)
        }
        let body = if self.events { PyDict::new(py).into_any() } else { self.body.bind(py).call0()? };
        body.set_item(self.shared.n.book_transitions.bind(py), PyList::new(py, transitions)?)?;
        body.set_item(self.shared.n.origin.bind(py), origin)?;
        body.set_item(self.shared.n.risk_sequence.bind(py), int(py, c.risk))?;
        if self.events {
            if c.control != 0 {
                let raw = &self.shared.raws[c.control as usize - 1];
                let control = py.import(intern!(py, "json"))?.call_method1(intern!(py, "loads"), (raw,))?;
                body.set_item(self.shared.n.control_events.bind(py), control)?
            }
            let events = list(py, &c.events, |x| self.shared.observation(py, x))?;
            body.set_item(self.shared.n.market_events.bind(py), events)?
        }
        self.cut.bind(py).call1((self.sequence, c.risk, self.shared.n.cut.bind(py), body, self.view.bind(py)))
    }
}

#[pymethods]
impl Reader {
    /// `cut` builds a Cut, `body` the body of a reader without events, `view` is the read-only book mapping,
    /// `books` receives this file's books and `error` is raised by them.
    #[new]
    #[allow(clippy::too_many_arguments)]
    fn new(
        py: Python<'_>,
        path: String,
        events: bool,
        deps: bool,
        cut: Py<PyAny>,
        body: Py<PyAny>,
        view: Py<PyAny>,
        books: &Bound<'_, PyDict>,
        error: Py<PyAny>,
    ) -> PyResult<Self> {
        let (source, f) = py.detach(|| CutReader::open(&path, events, deps)).map_err(bad)?;
        let n = Names::new(py);
        let text = f.strings.iter().map(|s| conv::unescape(s)).collect::<R<Vec<_>>>().map_err(bad)?;
        let strings: Vec<Text> = text.iter().map(|s| PyString::new(py, s).unbind()).collect();
        let loads = py.import("json")?.getattr("loads")?;
        let reasons = f.raws.iter().map(|r| Ok(loads.call1((r,))?.unbind())).collect::<PyResult<_>>()?;
        let pair = |a: &Text, b: &Text, ids: &(u32, u32)| -> PyResult<Py<PyAny>> {
            let of = |i: u32| {
                let s = strings.get(i as usize).ok_or_else(|| bad("cut file string id"))?;
                Ok::<_, PyErr>(s.bind(py).clone().into_any())
            };
            Ok(dict(py, [(a, of(ids.0)?), (b, of(ids.1)?)])?.unbind())
        };
        let pins = f.pins.iter().map(|p| pair(&n.derivative_address, &n.receipt_sha256, p)).collect::<PyResult<_>>()?;
        let keys = f.books.iter().map(|b| pair(&n.instrument, &n.orientation, b)).collect::<PyResult<_>>()?;
        let slot = f
            .books
            .iter()
            .map(|(i, o)| f.plans.iter().position(|p| p.0 == text[*i as usize] && p.1 == text[*o as usize]))
            .collect();
        let mut all = Vec::new();
        for (instrument, orientation, scale) in &f.plans {
            let names = [&n.not_initialized, &n.usable, &n.unusable].map(|v| v.clone_ref(py));
            let book = Book {
                core: Core::new(*scale),
                levels: [None, None],
                as_of: None,
                reason: None,
                dependency: None,
                deps,
                names,
                error: error.clone_ref(py),
            };
            let book = Py::new(py, book)?;
            books.set_item((instrument, orientation), &book)?;
            all.push(book)
        }
        let delete = dict(py, [(&n.kind, n.delete.bind(py).clone().into_any())])?.unbind();
        let shared = Shared {
            strings,
            raws: f.raws,
            reasons,
            pins,
            keys,
            table: f.books,
            pin_table: f.pins,
            small: (0..SMALL).map(|v| int(py, v).unbind()).collect(),
            prices: (0..PRICE_SCALES).map(|s| (0..=10u64.pow(s)).map(|_| None).collect()).collect(),
            delete,
            clock: None,
            n,
        };
        Ok(Reader {
            source,
            shared,
            revisions: all.iter().map(|_| None).collect(),
            plans: f.plans,
            books: all,
            slot,
            sequence: 0,
            failed: false,
            events,
            deps,
            cut,
            body,
            view,
            entries: f.entries,
            risk_sequence: 0,
            initial: f.initial,
            terminal: f.terminal,
            logical_sha256: f.binding.logical_sha256,
            stored_sha256: f.binding.stored_sha256,
        })
    }
    fn __iter__(s: PyRef<'_, Self>) -> PyRef<'_, Self> {
        s
    }
    fn __next__<'py>(&mut self, py: Python<'py>) -> PyResult<Option<Value<'py>>> {
        if self.failed {
            return Err(bad("closed cut reader"));
        }
        self.failed = true; // cleared on success: any error below closes the reader
        let Some(c) = self.source.read().map_err(bad)? else {
            if self.sequence + 2 != self.entries {
                return Err(bad("cut file entries"));
            }
            self.failed = false;
            return Ok(None);
        };
        self.sequence += 1;
        if c.risk <= self.risk_sequence || c.risk < self.sequence {
            return Err(bad("risk sequence"));
        }
        self.risk_sequence = c.risk;
        let cut = self.build(py, &c)?;
        self.failed = false;
        Ok(Some(cut))
    }
    /// The terminal digest of the reconstructed books.
    fn books_sha256(&self, py: Python<'_>) -> String {
        let books: Vec<_> = self.books.iter().map(|b| b.bind(py).borrow()).collect();
        conv::digest(&self.plans, &books.iter().map(|b| &b.core).collect::<Vec<_>>())
    }
    fn check_shared(&self, py: Python<'_>) -> PyResult<()> {
        self.shared.check(py)
    }
}

/// Write the cut file of one event file; returns its entry count and size.
#[pyfunction]
fn convert(
    py: Python<'_>,
    stream: String,
    out: String,
    logical: (String, u64, u64),
    stored: (String, u64),
) -> PyResult<(u64, u64)> {
    let binding = conv::Binding {
        logical_sha256: logical.0,
        logical_bytes: logical.1,
        lines: logical.2,
        stored_sha256: stored.0,
        stored_bytes: stored.1,
    };
    py.detach(|| conv::convert(&stream, &out, binding)).map_err(bad)
}

#[pymodule]
fn replay_cutfile(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add("API", API)?;
    m.add_class::<Reader>()?;
    m.add_class::<Book>()?;
    m.add_function(wrap_pyfunction!(convert, m)?)
}
