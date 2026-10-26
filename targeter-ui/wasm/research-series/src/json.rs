//! A JSON reader that writes the canonical form Python's
//! `json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))`
//! produces for what `json.loads` read.
//!
//! Integers stay exact text (never `f64`). Floats are re-rendered with Python's
//! `float.__repr__`. NaN, the infinities and lone surrogates, which Python reads
//! but cannot write back, are errors.

use std::fmt;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JsonError(pub String);

impl fmt::Display for JsonError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

type Res<T> = Result<T, JsonError>;

fn fail<T>(message: impl Into<String>) -> Res<T> {
    Err(JsonError(message.into()))
}

const MAX_DEPTH: usize = 128;

/// One `key: value` pair of an object being read; ranges index `ObjBufs`.
#[derive(Clone, Copy, Debug)]
pub struct Ent {
    /// Canonical (escaped, quoted) key in `body`.
    ks: usize,
    ke: usize,
    /// Canonical value in `body`.
    vs: usize,
    ve: usize,
    /// Decoded key in `dkeys`, used for ordering.
    ds: usize,
    de: usize,
}

/// Reusable buffers for one object. The top-level row reader keeps one alive so
/// that a row costs no allocation once warm.
#[derive(Default)]
pub struct ObjBufs {
    body: Vec<u8>,
    dkeys: Vec<u8>,
    ents: Vec<Ent>,
}

impl ObjBufs {
    fn clear(&mut self) {
        self.body.clear();
        self.dkeys.clear();
        self.ents.clear();
    }

    fn dkey(&self, e: &Ent) -> &[u8] {
        &self.dkeys[e.ds..e.de]
    }

    /// Order by decoded key (code point order equals UTF-8 byte order); on a
    /// duplicate key the last value wins, as in `json.loads`.
    fn sort_dedupe(&mut self) {
        let dkeys = std::mem::take(&mut self.dkeys);
        self.ents
            .sort_by(|a, b| dkeys[a.ds..a.de].cmp(&dkeys[b.ds..b.de]));
        let mut out: Vec<Ent> = Vec::with_capacity(self.ents.len());
        for e in self.ents.iter().copied() {
            match out.last_mut() {
                Some(last) if dkeys[last.ds..last.de] == dkeys[e.ds..e.de] => *last = e,
                _ => out.push(e),
            }
        }
        self.ents = out;
        self.dkeys = dkeys;
    }

    /// The canonical bytes of `key`'s value. Call after `sort_dedupe`.
    pub fn get(&self, key: &[u8]) -> Option<&[u8]> {
        self.ents
            .iter()
            .find(|e| self.dkey(e) == key)
            .map(|e| &self.body[e.vs..e.ve])
    }

    /// Append `{"k":v,...}` in key order, leaving out `skip` when given.
    pub fn emit(&self, out: &mut Vec<u8>, skip: Option<&[u8]>) {
        out.push(b'{');
        let mut first = true;
        for e in &self.ents {
            if skip == Some(self.dkey(e)) {
                continue;
            }
            if !first {
                out.push(b',');
            }
            first = false;
            out.extend_from_slice(&self.body[e.ks..e.ke]);
            out.push(b':');
            out.extend_from_slice(&self.body[e.vs..e.ve]);
        }
        out.push(b'}');
    }
}

pub struct Parser<'a> {
    s: &'a [u8],
    i: usize,
}

impl<'a> Parser<'a> {
    /// `s` must be valid UTF-8; the caller checks it once per line.
    pub fn new(s: &'a [u8]) -> Self {
        Parser { s, i: 0 }
    }

    fn ws(&mut self) {
        while let Some(&b) = self.s.get(self.i) {
            if b == b' ' || b == b'\t' || b == b'\n' || b == b'\r' {
                self.i += 1;
            } else {
                break;
            }
        }
    }

    fn peek(&self) -> Option<u8> {
        self.s.get(self.i).copied()
    }

    fn expect(&mut self, b: u8) -> Res<()> {
        if self.peek() == Some(b) {
            self.i += 1;
            Ok(())
        } else {
            fail(format!("JSON: expected {:?} at byte {}", b as char, self.i))
        }
    }

    /// Read one whole document that must be an object into `bufs`, sorted and
    /// de-duplicated.
    pub fn read_object(&mut self, bufs: &mut ObjBufs) -> Res<()> {
        self.ws();
        if self.peek() != Some(b'{') {
            return fail("JSON: the row is not an object");
        }
        self.i += 1;
        self.object(bufs, 0)?;
        self.ws();
        if self.i != self.s.len() {
            return fail(format!("JSON: extra data at byte {}", self.i));
        }
        bufs.sort_dedupe();
        Ok(())
    }

    /// Read one whole document of any kind and append its canonical form.
    pub fn read_any(&mut self, out: &mut Vec<u8>) -> Res<()> {
        self.ws();
        self.value(out, 0)?;
        self.ws();
        if self.i != self.s.len() {
            return fail(format!("JSON: extra data at byte {}", self.i));
        }
        Ok(())
    }

    /// After `{`.
    fn object(&mut self, bufs: &mut ObjBufs, depth: usize) -> Res<()> {
        bufs.clear();
        self.ws();
        if self.peek() == Some(b'}') {
            self.i += 1;
            return Ok(());
        }
        loop {
            self.ws();
            self.expect(b'"')?;
            let ks = bufs.body.len();
            let ds = bufs.dkeys.len();
            self.string(&mut bufs.body, Some(&mut bufs.dkeys))?;
            let ke = bufs.body.len();
            let de = bufs.dkeys.len();
            self.ws();
            self.expect(b':')?;
            self.ws();
            let vs = bufs.body.len();
            self.value(&mut bufs.body, depth + 1)?;
            let ve = bufs.body.len();
            bufs.ents.push(Ent {
                ks,
                ke,
                vs,
                ve,
                ds,
                de,
            });
            self.ws();
            match self.peek() {
                Some(b',') => self.i += 1,
                Some(b'}') => {
                    self.i += 1;
                    return Ok(());
                }
                _ => return fail(format!("JSON: expected ',' or '}}' at byte {}", self.i)),
            }
        }
    }

    fn value(&mut self, out: &mut Vec<u8>, depth: usize) -> Res<()> {
        if depth > MAX_DEPTH {
            return fail("JSON: nesting too deep");
        }
        match self.peek() {
            None => fail("JSON: unexpected end"),
            Some(b'"') => {
                self.i += 1;
                self.string(out, None)
            }
            Some(b'{') => {
                self.i += 1;
                let mut nested = ObjBufs::default();
                self.object(&mut nested, depth)?;
                nested.sort_dedupe();
                nested.emit(out, None);
                Ok(())
            }
            Some(b'[') => {
                self.i += 1;
                out.push(b'[');
                self.ws();
                if self.peek() == Some(b']') {
                    self.i += 1;
                    out.push(b']');
                    return Ok(());
                }
                loop {
                    self.ws();
                    self.value(out, depth + 1)?;
                    self.ws();
                    match self.peek() {
                        Some(b',') => {
                            self.i += 1;
                            out.push(b',');
                        }
                        Some(b']') => {
                            self.i += 1;
                            out.push(b']');
                            return Ok(());
                        }
                        _ => return fail(format!("JSON: expected ',' or ']' at byte {}", self.i)),
                    }
                }
            }
            Some(b't') => self.literal(b"true", out),
            Some(b'f') => self.literal(b"false", out),
            Some(b'n') => self.literal(b"null", out),
            Some(b'-') | Some(b'0'..=b'9') => self.number(out),
            Some(c) => fail(format!(
                "JSON: unexpected {:?} at byte {}",
                c as char, self.i
            )),
        }
    }

    fn literal(&mut self, word: &[u8], out: &mut Vec<u8>) -> Res<()> {
        if self.s[self.i..].starts_with(word) {
            self.i += word.len();
            out.extend_from_slice(word);
            Ok(())
        } else {
            fail(format!("JSON: bad literal at byte {}", self.i))
        }
    }

    fn digits(&mut self) -> usize {
        let from = self.i;
        while matches!(self.peek(), Some(b'0'..=b'9')) {
            self.i += 1;
        }
        self.i - from
    }

    fn number(&mut self, out: &mut Vec<u8>) -> Res<()> {
        let from = self.i;
        if self.peek() == Some(b'-') {
            self.i += 1;
        }
        match self.peek() {
            Some(b'0') => self.i += 1,
            Some(b'1'..=b'9') => {
                self.digits();
            }
            _ => return fail(format!("JSON: bad number at byte {}", from)),
        }
        let int_end = self.i;
        let mut is_float = false;
        if self.peek() == Some(b'.') && matches!(self.s.get(self.i + 1), Some(b'0'..=b'9')) {
            self.i += 1;
            self.digits();
            is_float = true;
        }
        if matches!(self.peek(), Some(b'e') | Some(b'E')) {
            let mut j = self.i + 1;
            if matches!(self.s.get(j), Some(b'+') | Some(b'-')) {
                j += 1;
            }
            if matches!(self.s.get(j), Some(b'0'..=b'9')) {
                self.i = j;
                self.digits();
                is_float = true;
            }
        }
        if !is_float {
            let text = &self.s[from..int_end];
            if text == b"-0" {
                out.push(b'0');
            } else {
                out.extend_from_slice(text);
            }
            return Ok(());
        }
        let text = std::str::from_utf8(&self.s[from..self.i]).expect("ascii number");
        let value: f64 = text
            .parse()
            .map_err(|_| JsonError(format!("JSON: bad number {text:?}")))?;
        if !value.is_finite() {
            return fail(format!("JSON: number {text:?} is not a finite float"));
        }
        out.extend_from_slice(py_float_repr(value).as_bytes());
        Ok(())
    }

    /// After the opening quote. Writes the canonical string (with quotes) to
    /// `out` and, for keys, the decoded text to `decoded`.
    fn string(&mut self, out: &mut Vec<u8>, decoded: Option<&mut Vec<u8>>) -> Res<()> {
        let from = self.i;
        let mut j = from;
        loop {
            match self.s.get(j) {
                None => return fail("JSON: unterminated string"),
                Some(b'"') => {
                    let raw = &self.s[from..j];
                    out.push(b'"');
                    out.extend_from_slice(raw);
                    out.push(b'"');
                    if let Some(d) = decoded {
                        d.extend_from_slice(raw);
                    }
                    self.i = j + 1;
                    return Ok(());
                }
                Some(b'\\') => break,
                Some(&c) if c < 0x20 => {
                    return fail(format!("JSON: control character in string at byte {j}"))
                }
                Some(_) => j += 1,
            }
        }
        // Slow path: there is an escape. Decode to UTF-8 first.
        let mut text: Vec<u8> = self.s[from..j].to_vec();
        loop {
            match self.s.get(j) {
                None => return fail("JSON: unterminated string"),
                Some(b'"') => {
                    self.i = j + 1;
                    break;
                }
                Some(b'\\') => {
                    j += 1;
                    let esc = *self
                        .s
                        .get(j)
                        .ok_or_else(|| JsonError("JSON: bad escape".into()))?;
                    j += 1;
                    match esc {
                        b'"' => text.push(b'"'),
                        b'\\' => text.push(b'\\'),
                        b'/' => text.push(b'/'),
                        b'b' => text.push(8),
                        b'f' => text.push(12),
                        b'n' => text.push(b'\n'),
                        b'r' => text.push(b'\r'),
                        b't' => text.push(b'\t'),
                        b'u' => {
                            let unit = self.hex4(j)?;
                            j += 4;
                            let code = if (0xD800..0xDC00).contains(&unit) {
                                if self.s.get(j) == Some(&b'\\') && self.s.get(j + 1) == Some(&b'u')
                                {
                                    let low = self.hex4(j + 2)?;
                                    if (0xDC00..0xE000).contains(&low) {
                                        j += 6;
                                        0x10000 + ((unit - 0xD800) << 10) + (low - 0xDC00)
                                    } else {
                                        return fail("JSON: lone surrogate in string");
                                    }
                                } else {
                                    return fail("JSON: lone surrogate in string");
                                }
                            } else if (0xDC00..0xE000).contains(&unit) {
                                return fail("JSON: lone surrogate in string");
                            } else {
                                unit
                            };
                            let ch = char::from_u32(code).expect("scalar value");
                            let mut buf = [0u8; 4];
                            text.extend_from_slice(ch.encode_utf8(&mut buf).as_bytes());
                        }
                        _ => return fail("JSON: invalid escape"),
                    }
                }
                Some(&c) if c < 0x20 => {
                    return fail(format!("JSON: control character in string at byte {j}"))
                }
                Some(&c) => {
                    text.push(c);
                    j += 1;
                }
            }
        }
        out.push(b'"');
        escape_into(out, &text);
        out.push(b'"');
        if let Some(d) = decoded {
            d.extend_from_slice(&text);
        }
        Ok(())
    }

    fn hex4(&self, at: usize) -> Res<u32> {
        let digits = self
            .s
            .get(at..at + 4)
            .ok_or_else(|| JsonError("JSON: bad \\u escape".into()))?;
        let mut value = 0u32;
        for &d in digits {
            value = value * 16
                + match d {
                    b'0'..=b'9' => (d - b'0') as u32,
                    b'a'..=b'f' => (d - b'a') as u32 + 10,
                    b'A'..=b'F' => (d - b'A') as u32 + 10,
                    _ => return fail("JSON: bad \\u escape"),
                };
        }
        Ok(value)
    }
}

/// Python's `ESCAPE` set for `ensure_ascii=False`: the quote, the backslash and
/// the C0 controls. Everything else, DEL and non-ASCII included, is verbatim.
pub fn escape_into(out: &mut Vec<u8>, text: &[u8]) {
    for &b in text {
        match b {
            b'"' => out.extend_from_slice(b"\\\""),
            b'\\' => out.extend_from_slice(b"\\\\"),
            b'\n' => out.extend_from_slice(b"\\n"),
            b'\r' => out.extend_from_slice(b"\\r"),
            b'\t' => out.extend_from_slice(b"\\t"),
            8 => out.extend_from_slice(b"\\b"),
            12 => out.extend_from_slice(b"\\f"),
            0..=0x1f => {
                const HEX: &[u8; 16] = b"0123456789abcdef";
                out.extend_from_slice(b"\\u00");
                out.push(HEX[(b >> 4) as usize]);
                out.push(HEX[(b & 15) as usize]);
            }
            _ => out.push(b),
        }
    }
}

/// `repr(float)`: the shortest round-trip digits, fixed notation for decimal
/// exponents in [-4, 16), otherwise `d.ddde+XX` with at least two exponent digits.
pub fn py_float_repr(value: f64) -> String {
    if value == 0.0 {
        return if value.is_sign_negative() {
            "-0.0".into()
        } else {
            "0.0".into()
        };
    }
    let sci = format!("{:e}", value.abs());
    let (mantissa, exp) = sci.split_once('e').expect("exponent");
    let exp: i32 = exp.parse().expect("exponent digits");
    let digits: String = mantissa.chars().filter(|c| *c != '.').collect();
    let sign = if value < 0.0 { "-" } else { "" };
    if (-4..16).contains(&exp) {
        let point = exp + 1; // digits before the decimal point
        if point <= 0 {
            format!("{sign}0.{}{digits}", "0".repeat((-point) as usize))
        } else if (point as usize) >= digits.len() {
            format!(
                "{sign}{digits}{}.0",
                "0".repeat(point as usize - digits.len())
            )
        } else {
            format!(
                "{sign}{}.{}",
                &digits[..point as usize],
                &digits[point as usize..]
            )
        }
    } else {
        let frac = if digits.len() > 1 {
            format!(".{}", &digits[1..])
        } else {
            String::new()
        };
        let esign = if exp < 0 { '-' } else { '+' };
        format!("{sign}{}{frac}e{esign}{:02}", &digits[..1], exp.abs())
    }
}

/// A JSON integer in canonical form (`-?digits`, no leading zeros).
pub fn canon_int(v: &[u8]) -> Option<i128> {
    let digits = v.strip_prefix(b"-").unwrap_or(v);
    if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    parse_digits(v)
}

/// What Python's `int(x)` accepts for the values this crate reads: a JSON
/// integer, or a string holding an optionally signed run of ASCII digits.
pub fn py_int(v: &[u8]) -> Option<i128> {
    if v.first() == Some(&b'"') {
        let inner = v.get(1..v.len().checked_sub(1)?)?;
        let digits = inner
            .strip_prefix(b"+")
            .or_else(|| inner.strip_prefix(b"-"))
            .unwrap_or(inner);
        if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
            return None;
        }
        let negative = inner.first() == Some(&b'-');
        let magnitude = parse_digits(digits)?;
        Some(if negative { -magnitude } else { magnitude })
    } else {
        canon_int(v)
    }
}

fn parse_digits(v: &[u8]) -> Option<i128> {
    let (negative, digits) = match v.strip_prefix(b"-") {
        Some(rest) => (true, rest),
        None => (false, v),
    };
    let mut value: i128 = 0;
    for &d in digits {
        value = value.checked_mul(10)?.checked_add((d - b'0') as i128)?;
    }
    Some(if negative { -value } else { value })
}

/// The first element's canonical bytes of a canonical JSON array.
pub fn first_element(v: &[u8]) -> Option<&[u8]> {
    if v.first() != Some(&b'[') || v.get(1) == Some(&b']') {
        return None;
    }
    let mut j = 1;
    let mut depth = 0usize;
    let mut in_string = false;
    while j < v.len() {
        let c = v[j];
        if in_string {
            if c == b'\\' {
                j += 1;
            } else if c == b'"' {
                in_string = false;
            }
        } else {
            match c {
                b'"' => in_string = true,
                b'[' | b'{' => depth += 1,
                b']' | b'}' if depth > 0 => depth -= 1,
                b',' | b']' if depth == 0 => return Some(&v[1..j]),
                _ => {}
            }
        }
        j += 1;
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn canon(text: &str) -> String {
        let mut out = Vec::new();
        Parser::new(text.as_bytes()).read_any(&mut out).unwrap();
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn floats_follow_python_repr() {
        // Expected values from CPython 3 `repr(float)`.
        let cases: &[(f64, &str)] = &[
            (1.0, "1.0"),
            (-0.0, "-0.0"),
            (0.5, "0.5"),
            (100.0, "100.0"),
            (1e15, "1000000000000000.0"),
            (1e16, "1e+16"),
            (1.5e16, "1.5e+16"),
            (12345678901234567.0, "1.2345678901234568e+16"),
            (1e22, "1e+22"),
            (0.0001, "0.0001"),
            (0.00001, "1e-05"),
            (1.5e-5, "1.5e-05"),
            (123.456, "123.456"),
            (-2.5e-7, "-2.5e-07"),
            (1e100, "1e+100"),
            (5e-324, "5e-324"),
            (1.7976931348623157e308, "1.7976931348623157e+308"),
            (0.1, "0.1"),
            (1.0 / 3.0, "0.3333333333333333"),
        ];
        for (value, expected) in cases {
            assert_eq!(&py_float_repr(*value), expected, "{value:e}");
        }
    }

    #[test]
    fn objects_sort_and_dedupe() {
        assert_eq!(
            canon(r#" { "b" : 1 , "a" : [ 1 , 2.0 , null ] , "b" : 2 } "#),
            r#"{"a":[1,2.0,null],"b":2}"#
        );
        assert_eq!(canon("-0"), "0");
        assert_eq!(canon("1e2"), "100.0");
        assert_eq!(
            canon(r#""a\u00e9\n\"\u0001\u007f""#),
            "\"a\u{e9}\\n\\\"\\u0001\u{7f}\""
        );
        assert_eq!(canon(r#""\ud83d\ude00""#), "\"\u{1F600}\"");
        assert_eq!(canon(r#"{"z":{"y":1,"x":2}}"#), r#"{"z":{"x":2,"y":1}}"#);
    }

    #[test]
    fn python_accepts_but_cannot_write_are_errors() {
        for bad in [
            "NaN",
            "Infinity",
            "-Infinity",
            "1e999",
            r#""\ud800""#,
            r#""\udc00x""#,
            "01",
            "[1,]",
            "{\"a\":1,}",
            "\"a\tb\"",
        ] {
            let mut out = Vec::new();
            assert!(
                Parser::new(bad.as_bytes()).read_any(&mut out).is_err(),
                "{bad}"
            );
        }
    }

    #[test]
    fn integers_and_first_element() {
        assert_eq!(py_int(b"\"123\""), Some(123));
        assert_eq!(py_int(b"-5"), Some(-5));
        assert_eq!(py_int(b"\"1.5\""), None);
        assert_eq!(py_int(b"1.5"), None);
        assert_eq!(first_element(br#"["12","3"]"#), Some(&b"\"12\""[..]));
        assert_eq!(first_element(br#"["a,]"]"#), Some(&b"\"a,]\""[..]));
        assert_eq!(first_element(b"[]"), None);
    }
}
