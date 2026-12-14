//! Labels as bytes: what Go flob's `writeLabels` (`http.Header.Write`) writes
//! and its `readLabels` (`textproto.Reader.ReadMIMEHeader`, an end of file
//! taken as the end of the header) reads, byte for byte. The file system keeps
//! them in an entry's `labels` file, SQL in the `labels` column of a reference.

use core::fmt;
use std::collections::BTreeMap;

use crate::Labels;
use crate::labels::is_token_byte;

/// The bytes Go's `http.Header.Write` writes for `labels`.
///
/// - Keys in byte order, each as it is in the map (not canonicalized).
/// - A key that is not a valid field name (empty, or a byte that is not a
///   token character) is left out, as Go drops it.
/// - One `key: value\r\n` line per value, in order. A `\n` or `\r` in the
///   value becomes a space, then ASCII space, tab, `\r` and `\n` are trimmed
///   from both ends. Nothing else is escaped: a control byte is written as it
///   is, and the file then does not read back, in Go or here.
/// - No blank line at the end; no labels is an empty file.
pub(crate) fn encode(labels: &Labels) -> Vec<u8> {
    let mut out = Vec::new();
    for (key, values) in labels.iter() {
        if key.is_empty() || !key.bytes().all(is_token_byte) {
            continue;
        }
        for value in values {
            let value: Vec<u8> = value
                .bytes()
                .map(|b| if b == b'\n' || b == b'\r' { b' ' } else { b })
                .collect();
            out.extend_from_slice(key.as_bytes());
            out.extend_from_slice(b": ");
            out.extend_from_slice(trim_ascii_space(&value));
            out.extend_from_slice(b"\r\n");
        }
    }
    out
}

/// Why a `labels` file does not read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DecodeError {
    /// What Go's `ReadMIMEHeader` refuses with a `ProtocolError`.
    Malformed(String),
    /// A value Go reads as bytes that are not UTF-8, which `Labels` cannot
    /// hold.
    NotUtf8(String),
}

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DecodeError::Malformed(what) => f.write_str(what),
            DecodeError::NotUtf8(key) => write!(f, "label {key:?}: a value is not UTF-8"),
        }
    }
}

impl std::error::Error for DecodeError {}

/// The labels Go's `readLabels` reads from `data`.
///
/// Lines end at `\n`, a `\r` before it dropped. A line beginning with a space
/// or a tab continues the one before. A key is up to the first `:`, and is
/// canonicalized unless it holds a space; a value has its leading spaces and
/// tabs dropped. The first line may not begin with a space or a tab, a line
/// must hold a `:`, a key must be token characters (and spaces), and a value
/// may not hold a control byte other than tab: otherwise the file is
/// malformed. A blank line ends the labels, and so does the end of the file,
/// even in the middle of a continued line.
pub(crate) fn decode(data: &[u8]) -> Result<Labels, DecodeError> {
    let mut r = Reader { data, pos: 0 };
    let mut map: BTreeMap<String, Vec<String>> = BTreeMap::new();

    if matches!(data.first(), Some(b' ' | b'\t')) {
        let line = r.line().unwrap_or_default();
        let quoted: String = String::from_utf8_lossy(&line[..line.len().min(80)]).into_owned();
        return Err(DecodeError::Malformed(format!(
            "malformed MIME header initial line: {quoted:?}"
        )));
    }

    loop {
        let kv = match r.continued_line()? {
            None => return Ok(Labels::from(map)),
            Some(kv) => kv,
        };
        if kv.is_empty() {
            return Ok(Labels::from(map));
        }
        let malformed = || {
            DecodeError::Malformed(format!(
                "malformed MIME header line: {:?}",
                String::from_utf8_lossy(&kv)
            ))
        };
        let colon = kv.iter().position(|&b| b == b':').ok_or_else(malformed)?;
        let (k, v) = (&kv[..colon], &kv[colon + 1..]);
        if k.is_empty() || !k.iter().all(|&b| is_token_byte(b) || b == b' ') {
            return Err(malformed());
        }
        if !v.iter().all(|&b| valid_value_byte(b)) {
            return Err(malformed());
        }
        let k = core::str::from_utf8(k).expect("token bytes are ASCII");
        let key = crate::canonical_label_key(k).into_owned();
        let start = v
            .iter()
            .position(|&b| b != b' ' && b != b'\t')
            .unwrap_or(v.len());
        let value = String::from_utf8(v[start..].to_vec())
            .map_err(|_| DecodeError::NotUtf8(key.clone()))?;
        map.entry(key).or_default().push(value);
    }
}

/// Go's `validHeaderValueByte`: VCHAR, SP, HTAB, and obs-text (0x80 and up).
fn valid_value_byte(b: u8) -> bool {
    b == b'\t' || (0x20..0x7f).contains(&b) || b >= 0x80
}

/// `textproto.TrimString`: ASCII space, tab, `\r` and `\n` off both ends.
fn trim_ascii_space(mut s: &[u8]) -> &[u8] {
    let space = |b: &u8| matches!(b, b' ' | b'\t' | b'\n' | b'\r');
    while s.first().is_some_and(space) {
        s = &s[1..];
    }
    while s.last().is_some_and(space) {
        s = &s[..s.len() - 1];
    }
    s
}

/// `textproto`'s `trim`: spaces and tabs off both ends.
fn trim_space_tab(mut s: &[u8]) -> &[u8] {
    while matches!(s.first(), Some(b' ' | b'\t')) {
        s = &s[1..];
    }
    while matches!(s.last(), Some(b' ' | b'\t')) {
        s = &s[..s.len() - 1];
    }
    s
}

struct Reader<'a> {
    data: &'a [u8],
    pos: usize,
}

impl Reader<'_> {
    /// `bufio.Reader.ReadLine` as `readLineSlice` uses it: the next line
    /// without its `\n` or `\r\n`, or `None` at the end of the data.
    fn line(&mut self) -> Option<Vec<u8>> {
        let rest = &self.data[self.pos..];
        if rest.is_empty() {
            return None;
        }
        let (mut line, used) = match rest.iter().position(|&b| b == b'\n') {
            Some(i) => (&rest[..i], i + 1),
            None => (rest, rest.len()),
        };
        self.pos += used;
        if used > line.len() && line.last() == Some(&b'\r') {
            line = &line[..line.len() - 1];
        }
        Some(line.to_vec())
    }

    /// `skipSpace`: spaces and tabs at the reader, and how many.
    fn skip_space(&mut self) -> usize {
        let n = self.data[self.pos..]
            .iter()
            .take_while(|&&b| b == b' ' || b == b'\t')
            .count();
        self.pos += n;
        n
    }

    /// `readContinuedLineSlice` with `mustHaveFieldNameColon`: `None` at the
    /// end of the data.
    fn continued_line(&mut self) -> Result<Option<Vec<u8>>, DecodeError> {
        let Some(line) = self.line() else {
            return Ok(None);
        };
        if line.is_empty() {
            return Ok(Some(line));
        }
        if !line.contains(&b':') {
            return Err(DecodeError::Malformed(format!(
                "malformed MIME header: missing colon: {:?}",
                String::from_utf8_lossy(&line)
            )));
        }
        let mut buf = trim_space_tab(&line).to_vec();
        while self.skip_space() > 0 {
            buf.push(b' ');
            let Some(line) = self.line() else {
                return Ok(None);
            };
            buf.extend_from_slice(trim_space_tab(&line));
        }
        Ok(Some(buf))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn labels(entries: &[(&str, &[&str])]) -> Labels {
        entries
            .iter()
            .map(|(k, vs)| (*k, vs.iter().copied()))
            .collect()
    }

    #[test]
    fn encodes_as_header_write() {
        let l = labels(&[
            ("b", &["2"]),
            ("A", &["1", " padded\t", "multi\r\nline"]),
            ("bad key", &["dropped"]),
            ("", &["dropped"]),
            ("x", &[]),
        ]);
        assert_eq!(
            encode(&l),
            b"A: 1\r\nA: padded\r\nA: multi  line\r\nb: 2\r\n".to_vec()
        );
        assert!(encode(&Labels::new()).is_empty());
    }

    #[test]
    fn decodes_as_read_mime_header() {
        let got =
            decode(b"a: 1\r\nA: 2\nfoo-bar:   x  \r\nk: v\r\n  cont\r\n\r\nz: after").unwrap();
        assert_eq!(got.raw("A"), Some(&["1".to_owned(), "2".to_owned()][..]));
        assert_eq!(got.raw("Foo-Bar"), Some(&["x".to_owned()][..]));
        assert_eq!(got.raw("K"), Some(&["v cont".to_owned()][..]));
        assert_eq!(got.raw("Z"), None, "a blank line ends the header");
        assert!(decode(b"").unwrap().is_empty());
        assert_eq!(
            decode(b"a b: v").unwrap().raw("a b"),
            Some(&["v".to_owned()][..])
        );
        // The end of the data in a continued line drops that line, as Go
        // 1.27 does (1.26 keeps it).
        assert_eq!(decode(b"a: 1\r\nb: 2\r\n  ").unwrap().raw("B"), None);
        for bad in [
            &b" a: 1"[..],
            b"no colon",
            b": v",
            b"k\x01: v",
            b"k: a\x00b",
            b"k: a\x7fb",
            b"k: a\rb\r\n",
        ] {
            assert!(
                matches!(decode(bad), Err(DecodeError::Malformed(_))),
                "{bad:?}"
            );
        }
        assert!(matches!(decode(b"k: \xff"), Err(DecodeError::NotUtf8(_))));
    }
}
