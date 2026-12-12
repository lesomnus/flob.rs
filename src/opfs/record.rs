//! The record files of the OPFS layout (Go's `opfs.md`): a blob record and a
//! reference marker are lines of one JSON object each, and the record a file
//! holds is its last complete line that is a valid record.
//!
//! This is plain Rust, built on every target with the `opfs` feature so its
//! tests run natively; only the store (wasm32) uses it.
//!
//! Lines are written byte for byte as Go's `json.Encoder` with
//! `SetEscapeHTML(false)` writes them, and read as Go's `json.Unmarshal` reads
//! them into the store's structs: members matched by name without regard to
//! case (Go's `strings.EqualFold`), the last of a repeated member winning,
//! unknown members skipped, `null` leaving a member as it was, and bytes that
//! are not UTF-8 read as U+FFFD.

use crate::Labels;

/// One line of a reference marker: `{"added":…,"size":…,"labels":…}`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RefLine {
    /// RFC 3339, as written.
    pub(crate) added: String,
    pub(crate) size: u64,
    pub(crate) labels: Labels,
}

/// The line of a blob record: `{"size":…,"data":…}`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct BlobLine {
    pub(crate) size: u64,
    pub(crate) data: String,
}

/// A record of either kind, as it is decoded from a line.
pub(crate) trait Record: Sized {
    fn decode(line: &[u8]) -> Option<Self>;
}

/// The record in `content`: its last line that ends in `\n` and holds a valid
/// record, and where the complete lines end (Go's `opfsLast`). Bytes after the
/// last `\n` are a line whose writing was cut short.
///
/// Each line is decoded on its own. Go decodes every line into the same
/// value, so members of a later line that failed to be a record can leak into
/// the earlier line it then takes; no writer leaves such a line.
pub(crate) fn last<T: Record>(content: &[u8]) -> (usize, Option<T>) {
    let end = content
        .iter()
        .rposition(|&b| b == b'\n')
        .map_or(0, |i| i + 1);
    let mut lines = &content[..end];
    while !lines.is_empty() {
        let body = &lines[..lines.len() - 1];
        let start = body.iter().rposition(|&b| b == b'\n').map_or(0, |i| i + 1);
        if let Some(r) = T::decode(&body[start..]) {
            return (end, Some(r));
        }
        lines = &lines[..start];
    }
    (end, None)
}

/// Whether `name` is a data file's: 32 lowercase hex characters.
pub(crate) fn data_name(name: &str) -> bool {
    name.len() == 32
        && name
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

impl RefLine {
    /// The line, with its `\n`.
    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(64);
        out.extend_from_slice(b"{\"added\":");
        quote(&mut out, &self.added);
        out.extend_from_slice(b",\"size\":");
        out.extend_from_slice(self.size.to_string().as_bytes());
        if !self.labels.is_empty() {
            out.extend_from_slice(b",\"labels\":{");
            for (i, (k, vs)) in self.labels.iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                quote(&mut out, k);
                out.extend_from_slice(b":[");
                for (j, v) in vs.iter().enumerate() {
                    if j > 0 {
                        out.push(b',');
                    }
                    quote(&mut out, v);
                }
                out.push(b']');
            }
            out.push(b'}');
        }
        out.extend_from_slice(b"}\n");
        out
    }

    /// When it was added, in seconds and nanoseconds since the Unix epoch.
    pub(crate) fn added_unix(&self) -> Option<(i64, u32)> {
        parse_rfc3339(&self.added)
    }
}

impl BlobLine {
    /// The line, with its `\n`.
    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(64);
        out.extend_from_slice(b"{\"size\":");
        out.extend_from_slice(self.size.to_string().as_bytes());
        out.extend_from_slice(b",\"data\":");
        quote(&mut out, &self.data);
        out.extend_from_slice(b"}\n");
        out
    }
}

impl Record for RefLine {
    fn decode(line: &[u8]) -> Option<RefLine> {
        let members = object(line)?;
        let (mut added, mut size, mut labels) = (String::new(), 0i64, Labels::new());
        for (k, v) in members {
            if fold_eq(&k, "added") {
                match v {
                    Value::Null => {}
                    Value::String(s) => added = s,
                    _ => return None,
                }
            } else if fold_eq(&k, "size") {
                if let Some(n) = int(v)? {
                    size = n;
                }
            } else if fold_eq(&k, "labels") {
                labels = match v {
                    Value::Null => Labels::new(),
                    Value::Object(entries) => {
                        let mut l = Labels::new();
                        for (key, vs) in entries {
                            let values = match vs {
                                Value::Null => Vec::new(),
                                Value::Array(items) => items
                                    .into_iter()
                                    .map(|item| match item {
                                        Value::Null => Some(String::new()),
                                        Value::String(s) => Some(s),
                                        _ => None,
                                    })
                                    .collect::<Option<Vec<_>>>()?,
                                _ => return None,
                            };
                            l.insert(key, values);
                        }
                        l
                    }
                    _ => return None,
                };
            }
        }
        if size < 0 || parse_rfc3339(&added).is_none() {
            return None;
        }
        Some(RefLine {
            added,
            size: size as u64,
            labels,
        })
    }
}

impl Record for BlobLine {
    fn decode(line: &[u8]) -> Option<BlobLine> {
        let members = object(line)?;
        let (mut size, mut data) = (0i64, String::new());
        for (k, v) in members {
            if fold_eq(&k, "size") {
                if let Some(n) = int(v)? {
                    size = n;
                }
            } else if fold_eq(&k, "data") {
                match v {
                    Value::Null => {}
                    Value::String(s) => data = s,
                    _ => return None,
                }
            }
        }
        if size < 0 || !data_name(&data) {
            return None;
        }
        Some(BlobLine {
            size: size as u64,
            data,
        })
    }
}

/// An `int64` member: `Some(None)` for `null`, which leaves it as it was;
/// `None` for anything Go fails to decode into one (a fraction, an exponent,
/// out of range, another type).
fn int(v: Value) -> Option<Option<i64>> {
    match v {
        Value::Null => Some(None),
        Value::Number(n) => {
            if n.bytes().any(|b| matches!(b, b'.' | b'e' | b'E')) {
                return None;
            }
            n.parse::<i64>().ok().map(Some)
        }
        _ => None,
    }
}

/// Whether a member's name `k` names the field `field` (lowercase ASCII), as
/// Go's `strings.EqualFold`: ASCII letters in either case, and the two
/// non-ASCII letters that fold to ASCII ones, U+017F (ſ) to `s` and U+212A
/// (Kelvin) to `k`.
fn fold_eq(k: &str, field: &str) -> bool {
    let mut f = field.bytes();
    for c in k.chars() {
        let Some(want) = f.next() else {
            return false;
        };
        let ok = match c {
            '\u{17f}' => want == b's',
            '\u{212a}' => want == b'k',
            c if c.is_ascii() => (c as u8).to_ascii_lowercase() == want,
            _ => false,
        };
        if !ok {
            return false;
        }
    }
    f.next().is_none()
}

/// Appends `s` as a JSON string, escaped as Go's encoder escapes with HTML
/// escaping off: `"` and `\`, the control characters (`\b`, `\f`, `\n`, `\r`,
/// `\t` by name, the rest as `\u00xx`), and U+2028 and U+2029.
fn quote(out: &mut Vec<u8>, s: &str) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    out.push(b'"');
    for c in s.chars() {
        match c {
            '"' => out.extend_from_slice(b"\\\""),
            '\\' => out.extend_from_slice(b"\\\\"),
            '\u{8}' => out.extend_from_slice(b"\\b"),
            '\u{c}' => out.extend_from_slice(b"\\f"),
            '\n' => out.extend_from_slice(b"\\n"),
            '\r' => out.extend_from_slice(b"\\r"),
            '\t' => out.extend_from_slice(b"\\t"),
            c if (c as u32) < 0x20 => {
                out.extend_from_slice(b"\\u00");
                out.push(HEX[(c as usize) >> 4]);
                out.push(HEX[(c as usize) & 15]);
            }
            '\u{2028}' => out.extend_from_slice(b"\\u2028"),
            '\u{2029}' => out.extend_from_slice(b"\\u2029"),
            c => {
                let mut buf = [0u8; 4];
                out.extend_from_slice(c.encode_utf8(&mut buf).as_bytes());
            }
        }
    }
    out.push(b'"');
}

/// A JSON value as a line holds it. Numbers are kept as written.
#[derive(Debug)]
enum Value {
    Null,
    Bool,
    Number(String),
    String(String),
    Array(Vec<Value>),
    Object(Vec<(String, Value)>),
}

/// The members of the one JSON object `line` is, in order, or `None` when it
/// is not valid JSON or not an object. (Go answers no error for `null`, and
/// decodes nothing; that leaves no valid record either.)
fn object(line: &[u8]) -> Option<Vec<(String, Value)>> {
    let mut p = Parser { s: line, i: 0 };
    p.ws();
    let v = p.value(0)?;
    p.ws();
    if p.i != p.s.len() {
        return None;
    }
    match v {
        Value::Object(m) => Some(m),
        _ => None,
    }
}

struct Parser<'a> {
    s: &'a [u8],
    i: usize,
}

/// Deeper than this is refused, as Go refuses past 10000.
const MAX_DEPTH: usize = 10000;

impl Parser<'_> {
    fn peek(&self) -> Option<u8> {
        self.s.get(self.i).copied()
    }

    fn ws(&mut self) {
        while matches!(self.peek(), Some(b' ' | b'\t' | b'\n' | b'\r')) {
            self.i += 1;
        }
    }

    fn lit(&mut self, word: &[u8]) -> Option<()> {
        if self.s[self.i..].starts_with(word) {
            self.i += word.len();
            Some(())
        } else {
            None
        }
    }

    fn value(&mut self, depth: usize) -> Option<Value> {
        if depth > MAX_DEPTH {
            return None;
        }
        match self.peek()? {
            b'n' => self.lit(b"null").map(|()| Value::Null),
            b't' => self.lit(b"true").map(|()| Value::Bool),
            b'f' => self.lit(b"false").map(|()| Value::Bool),
            b'"' => self.string().map(Value::String),
            b'[' => {
                self.i += 1;
                let mut items = Vec::new();
                self.ws();
                if self.peek() == Some(b']') {
                    self.i += 1;
                    return Some(Value::Array(items));
                }
                loop {
                    self.ws();
                    items.push(self.value(depth + 1)?);
                    self.ws();
                    match self.peek()? {
                        b',' => self.i += 1,
                        b']' => {
                            self.i += 1;
                            return Some(Value::Array(items));
                        }
                        _ => return None,
                    }
                }
            }
            b'{' => {
                self.i += 1;
                let mut members = Vec::new();
                self.ws();
                if self.peek() == Some(b'}') {
                    self.i += 1;
                    return Some(Value::Object(members));
                }
                loop {
                    self.ws();
                    if self.peek()? != b'"' {
                        return None;
                    }
                    let k = self.string()?;
                    self.ws();
                    if self.peek()? != b':' {
                        return None;
                    }
                    self.i += 1;
                    self.ws();
                    let v = self.value(depth + 1)?;
                    members.push((k, v));
                    self.ws();
                    match self.peek()? {
                        b',' => self.i += 1,
                        b'}' => {
                            self.i += 1;
                            return Some(Value::Object(members));
                        }
                        _ => return None,
                    }
                }
            }
            b'-' | b'0'..=b'9' => self.number().map(Value::Number),
            _ => None,
        }
    }

    /// RFC 8259's number grammar.
    fn number(&mut self) -> Option<String> {
        let start = self.i;
        if self.peek() == Some(b'-') {
            self.i += 1;
        }
        match self.peek()? {
            b'0' => self.i += 1,
            b'1'..=b'9' => {
                while matches!(self.peek(), Some(b'0'..=b'9')) {
                    self.i += 1;
                }
            }
            _ => return None,
        }
        if self.peek() == Some(b'.') {
            self.i += 1;
            if !matches!(self.peek(), Some(b'0'..=b'9')) {
                return None;
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.i += 1;
            }
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            self.i += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.i += 1;
            }
            if !matches!(self.peek(), Some(b'0'..=b'9')) {
                return None;
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.i += 1;
            }
        }
        Some(String::from_utf8_lossy(&self.s[start..self.i]).into_owned())
    }

    fn hex4(&mut self) -> Option<u32> {
        let h = self.s.get(self.i..self.i + 4)?;
        let mut n = 0u32;
        for &b in h {
            n = n * 16 + (b as char).to_digit(16)?;
        }
        self.i += 4;
        Some(n)
    }

    /// A string, its escapes undone; a byte that is not part of valid UTF-8,
    /// and an escaped surrogate that is not half of a pair, are U+FFFD each.
    fn string(&mut self) -> Option<String> {
        self.i += 1; // the opening quote
        let mut out = String::new();
        loop {
            let b = self.peek()?;
            match b {
                b'"' => {
                    self.i += 1;
                    return Some(out);
                }
                b'\\' => {
                    self.i += 1;
                    let e = self.peek()?;
                    self.i += 1;
                    match e {
                        b'"' => out.push('"'),
                        b'\\' => out.push('\\'),
                        b'/' => out.push('/'),
                        b'b' => out.push('\u{8}'),
                        b'f' => out.push('\u{c}'),
                        b'n' => out.push('\n'),
                        b'r' => out.push('\r'),
                        b't' => out.push('\t'),
                        b'u' => {
                            let u = self.hex4()?;
                            if (0xd800..0xdc00).contains(&u) && self.s[self.i..].starts_with(b"\\u")
                            {
                                let save = self.i;
                                self.i += 2;
                                let lo = self.hex4()?;
                                if (0xdc00..0xe000).contains(&lo) {
                                    let c = 0x10000 + ((u - 0xd800) << 10) + (lo - 0xdc00);
                                    out.push(char::from_u32(c).unwrap_or('\u{fffd}'));
                                    continue;
                                }
                                self.i = save;
                            }
                            out.push(char::from_u32(u).unwrap_or('\u{fffd}'));
                        }
                        _ => return None,
                    }
                }
                0..0x20 => return None,
                0x20..0x80 => {
                    out.push(b as char);
                    self.i += 1;
                }
                _ => {
                    let n = utf8_len(&self.s[self.i..]);
                    if n == 0 {
                        out.push('\u{fffd}');
                        self.i += 1;
                    } else {
                        let c = core::str::from_utf8(&self.s[self.i..self.i + n])
                            .expect("a checked sequence");
                        out.push_str(c);
                        self.i += n;
                    }
                }
            }
        }
    }
}

/// The length of the valid UTF-8 sequence `s` starts with, or 0 when it does
/// not start with one (Go's `utf8.DecodeRune` answering `RuneError, 1`).
fn utf8_len(s: &[u8]) -> usize {
    let n = match s[0] {
        0xc2..=0xdf => 2,
        0xe0..=0xef => 3,
        0xf0..=0xf4 => 4,
        _ => return 0,
    };
    match s.get(..n) {
        Some(seq) if core::str::from_utf8(seq).is_ok() => n,
        _ => 0,
    }
}

/// The time `s` stands for, as Go's `time.Parse(time.RFC3339Nano, s)` reads
/// it, in seconds and nanoseconds since the Unix epoch; `None` when Go refuses
/// it. That is `YYYY-MM-DDTHH:MM:SS`, a fraction of any number of digits after
/// `.` or `,` (the first nine count), and `Z` or `±HH:MM`, with Go's leniency:
/// a one-digit hour, a zone of up to 24 hours and 60 minutes.
pub(crate) fn parse_rfc3339(s: &str) -> Option<(i64, u32)> {
    let b = s.as_bytes();
    let mut i = 0;
    let digits = |i: &mut usize, n: usize| -> Option<i64> {
        let d = b.get(*i..*i + n)?;
        if !d.iter().all(u8::is_ascii_digit) {
            return None;
        }
        *i += n;
        Some(
            d.iter()
                .fold(0i64, |acc, &c| acc * 10 + i64::from(c - b'0')),
        )
    };
    let expect = |i: &mut usize, c: u8| -> Option<()> { (b.get(*i) == Some(&c)).then(|| *i += 1) };
    let year = digits(&mut i, 4)?;
    expect(&mut i, b'-')?;
    let month = digits(&mut i, 2)?;
    if !(1..=12).contains(&month) {
        return None;
    }
    expect(&mut i, b'-')?;
    let day = digits(&mut i, 2)?;
    expect(&mut i, b'T')?;
    // Go's getnum without `fixed`: one digit, or two.
    let hour = if b.get(i + 1).is_some_and(u8::is_ascii_digit) {
        digits(&mut i, 2)?
    } else {
        digits(&mut i, 1)?
    };
    if hour >= 24 {
        return None;
    }
    expect(&mut i, b':')?;
    let min = digits(&mut i, 2)?;
    if min >= 60 {
        return None;
    }
    expect(&mut i, b':')?;
    let sec = digits(&mut i, 2)?;
    if sec >= 60 {
        return None;
    }
    let mut nsec = 0u32;
    if matches!(b.get(i), Some(b'.' | b',')) && b.get(i + 1).is_some_and(u8::is_ascii_digit) {
        i += 1;
        let mut n = 0;
        while b.get(i).is_some_and(u8::is_ascii_digit) {
            if n < 9 {
                nsec = nsec * 10 + u32::from(b[i] - b'0');
            }
            n += 1;
            i += 1;
        }
        for _ in n..9 {
            nsec *= 10;
        }
    }
    let offset = match b.get(i)? {
        b'Z' => {
            i += 1;
            0
        }
        &sign => {
            if b.len() < i + 6 || b[i + 3] != b':' {
                return None;
            }
            i += 1;
            let hh = digits(&mut i, 2)?;
            i += 1;
            let mm = digits(&mut i, 2)?;
            if hh > 24 || mm > 60 {
                return None;
            }
            let off = (hh * 60 + mm) * 60;
            match sign {
                b'+' => off,
                b'-' => -off,
                _ => return None,
            }
        }
    };
    if i != b.len() || day < 1 || day > days_in(month, year) {
        return None;
    }
    let days = days_from_civil(year, month, day);
    Some((days * 86400 + hour * 3600 + min * 60 + sec - offset, nsec))
}

fn days_in(month: i64, year: i64) -> i64 {
    match month {
        2 if (year % 4 == 0 && year % 100 != 0) || year % 400 == 0 => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// Days since 1970-01-01 of a proleptic Gregorian date (Howard Hinnant's
/// `days_from_civil`).
fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146097 + doe - 719468
}

/// The date of a day since 1970-01-01 (Hinnant's `civil_from_days`).
fn civil_from_days(z: i64) -> (i64, i64, i64) {
    let z = z + 719468;
    let era = z.div_euclid(146097);
    let doe = z - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (yoe + era * 400 + i64::from(m <= 2), m, d)
}

/// A time since the Unix epoch as Go's `t.UTC().Format(time.RFC3339Nano)`
/// writes it: UTC, up to nine fraction digits with the trailing zeros dropped.
pub(crate) fn format_rfc3339(secs: i64, nsec: u32) -> String {
    let (days, rem) = (secs.div_euclid(86400), secs.rem_euclid(86400));
    let (y, m, d) = civil_from_days(days);
    let mut s = format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}",
        rem / 3600,
        rem / 60 % 60,
        rem % 60
    );
    if nsec > 0 {
        let frac = format!("{nsec:09}");
        s.push('.');
        s.push_str(frac.trim_end_matches('0'));
    }
    s.push('Z');
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    const ZERO: &str = "00000000000000000000000000000000";

    /// Go's `TestOpfsLast`.
    #[test]
    fn last_line() {
        let one = format!("{{\"size\":1,\"data\":\"{ZERO}\"}}\n");
        let two = format!("{{\"size\":2,\"data\":\"{ZERO}\"}}\n");
        let neg = format!("{{\"size\":-1,\"data\":\"{ZERO}\"}}\n");
        let cases: Vec<(String, usize, Option<u64>)> = vec![
            (String::new(), 0, None),
            (one[..one.len() - 1].to_owned(), 0, None),
            (one.clone(), one.len(), Some(1)),
            (format!("{one}{}", &two[..12]), one.len(), Some(1)),
            (format!("{one}{two}"), one.len() + two.len(), Some(2)),
            (format!("{one}garbage\n"), one.len() + 8, Some(1)),
            (neg, 54, None),
            ("{\"size\":1,\"data\":\"0000\"}\n".to_owned(), 25, None),
        ];
        for (content, end, size) in cases {
            let (got_end, got) = last::<BlobLine>(content.as_bytes());
            assert_eq!((got_end, got.map(|b| b.size)), (end, size), "{content:?}");
        }
    }

    #[test]
    fn encodes_as_go() {
        let line = RefLine {
            added: "2026-12-12T08:09:10.123Z".into(),
            size: 7,
            labels: Labels::from([("Media-Type", ["text/plain"])]),
        };
        assert_eq!(
            line.encode(),
            b"{\"added\":\"2026-12-12T08:09:10.123Z\",\"size\":7,\"labels\":{\"Media-Type\":[\"text/plain\"]}}\n"
        );
        let line = RefLine {
            labels: Labels::new(),
            ..line
        };
        assert_eq!(
            line.encode(),
            b"{\"added\":\"2026-12-12T08:09:10.123Z\",\"size\":7}\n"
        );
        let blob = BlobLine {
            size: 7,
            data: "8c1f6a0e3b2d4c5e6f708192a3b4c5d6".into(),
        };
        assert_eq!(
            blob.encode(),
            b"{\"size\":7,\"data\":\"8c1f6a0e3b2d4c5e6f708192a3b4c5d6\"}\n"
        );
        let mut out = Vec::new();
        quote(
            &mut out,
            "a\"\\\u{8}\u{c}\n\r\t\u{1}\u{1f}\u{7f}<>&\u{2028}\u{2029}é",
        );
        assert_eq!(
            out,
            "\"a\\\"\\\\\\b\\f\\n\\r\\t\\u0001\\u001f\u{7f}<>&\\u2028\\u2029é\"".as_bytes()
        );
    }

    #[test]
    fn decodes_as_go() {
        let ok = |s: &str| RefLine::decode(s.as_bytes());
        let r = ok(r#"{"ADDED":"2026-01-02T03:04:05Z","ſize":3,"Labels":{"a":["x",null],"b":null},"x":[1,{"y":true}]}"#).unwrap();
        assert_eq!(r.size, 3);
        assert_eq!(
            r.labels.raw("a"),
            Some(&["x".to_owned(), String::new()][..])
        );
        assert_eq!(r.labels.raw("b"), Some(&[][..]));
        // The last of a repeated member wins; null leaves it.
        let r = ok(r#"{"added":"2026-01-02T03:04:05Z","size":3,"SIZE":4,"size":null}"#).unwrap();
        assert_eq!(r.size, 4);
        for bad in [
            r#"{"added":"2026-01-02T03:04:05Z","size":1.0}"#,
            r#"{"added":"2026-01-02T03:04:05Z","size":1e0}"#,
            r#"{"added":"2026-01-02T03:04:05Z","size":-1}"#,
            r#"{"added":"2026-01-02T03:04:05Z","size":"1"}"#,
            r#"{"added":"2026-01-02T03:04:05Z","size":01}"#,
            r#"{"added":"2026-01-02T03:04:05Z","size":1,}"#,
            r#"{"added":"2026-01-02T03:04:05Z","labels":{"a":"x"}}"#,
            r#"{"added":"2026-01-02T03:04:05Z","labels":{"a":[1]}}"#,
            r#"{"added":"2026-01-02 03:04:05Z"}"#,
            r#"{"size":1}"#,
            r#"[]"#,
            r#"null"#,
            r#"{"added":"2026-01-02T03:04:05Z"} x"#,
        ] {
            assert_eq!(ok(bad), None, "{bad}");
        }
        assert_eq!(ok(r#"{"added":"2026-01-02T03:04:05Z"}"#).unwrap().size, 0);
        // Not UTF-8: each byte is U+FFFD; a lone surrogate too.
        let r = RefLine::decode(b"{\"added\":\"2026-01-02T03:04:05Z\",\"labels\":{\"k\":[\"a\xe2\x82b\\ud800\\ud83d\\ude00\"]}}").unwrap();
        assert_eq!(
            r.labels.raw("k").unwrap()[0],
            "a\u{fffd}\u{fffd}b\u{fffd}\u{1f600}"
        );
    }

    #[test]
    fn times_as_go() {
        let t = |s: &str| parse_rfc3339(s);
        assert_eq!(t("1970-01-01T00:00:00Z"), Some((0, 0)));
        assert_eq!(
            t("2026-12-12T08:09:10.123Z"),
            Some((1_797_062_950, 123_000_000))
        );
        assert_eq!(t("1970-01-01T09:00:00+09:00"), Some((0, 0)));
        assert_eq!(t("1970-01-01T00:00:00,5Z"), Some((0, 500_000_000)));
        assert_eq!(t("1970-01-01T00:00:00.1234567891Z"), Some((0, 123_456_789)));
        assert_eq!(t("1970-01-01T0:00:00Z"), Some((0, 0)));
        assert_eq!(t("1970-01-02T00:00:00+24:00"), Some((0, 0)));
        assert!(t("2024-02-29T00:00:00Z").is_some());
        for bad in [
            "",
            "2023-02-29T00:00:00Z",
            "1970-01-01T24:00:00Z",
            "1970-01-01T00:00:60Z",
            "1970-01-01t00:00:00Z",
            "1970-01-01T00:00:00z",
            "1970-01-01T00:00:00",
            "1970-01-01T00:00:00+0900",
            "1970-01-01T00:00:00+25:00",
            "1970-01-01T00:00:00.Z",
            "1970-1-01T00:00:00Z",
            "1970-01-01T00:00:00Z ",
        ] {
            assert_eq!(t(bad), None, "{bad}");
        }
        assert_eq!(
            format_rfc3339(1_797_062_950, 123_000_000),
            "2026-12-12T08:09:10.123Z"
        );
        assert_eq!(format_rfc3339(0, 0), "1970-01-01T00:00:00Z");
        assert_eq!(format_rfc3339(-1, 5), "1969-12-31T23:59:59.000000005Z");
        for (s, n) in [
            (1_797_062_950i64, 0u32),
            (-86_400 * 400 * 365, 1),
            (253_402_300_799, 999_999_999),
        ] {
            assert_eq!(parse_rfc3339(&format_rfc3339(s, n)), Some((s, n)));
        }
    }
}
