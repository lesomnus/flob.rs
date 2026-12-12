//! Namespace IDs as one path segment: Go flob's `namespace.go`, byte for byte.
//!
//! The OS store names a namespace's directory, S3 and OPFS its reference
//! prefix, by this encoding, so a pool Go wrote is read here by the same names.

use core::fmt;
use std::borrow::Cow;

/// The one path segment that names the namespace `id` on storage.
///
/// A nonempty ID of ASCII letters, digits, `_`, `-` and `.` stays as it is,
/// unless it ends in `.` or is a Windows device name (`CON`, `PRN`, `AUX`,
/// `NUL`, `COM1`-`COM9`, `LPT1`-`LPT9`, in any case, alone or before a `.`).
/// Any other ID is `~` followed by the unpadded URL-safe base64 of its bytes,
/// so `a/b` is `~YS9i`, `..` is `~Li4` and the empty ID is `~`. No preserved
/// name starts with `~`.
pub fn namespace_segment(id: &str) -> Cow<'_, str> {
    if plain(id) {
        Cow::Borrowed(id)
    } else {
        let mut s = String::with_capacity(1 + id.len().div_ceil(3) * 4);
        s.push('~');
        encode_base64url(id.as_bytes(), &mut s);
        Cow::Owned(s)
    }
}

/// Why a segment names no namespace.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum NamespaceError {
    /// The part after `~` is not unpadded URL-safe base64.
    Base64,
    /// The segment is not what [`namespace_segment`] makes of the ID it
    /// decodes to, so it would alias that ID: a `~` form of a plain name, a
    /// padded or non-strict encoding, or a raw name that needs encoding.
    Noncanonical,
    /// The ID's bytes are not UTF-8. Go accepts any bytes as an ID; this port
    /// takes IDs as `str`, so such a namespace, which Go could have written,
    /// is not readable here.
    NotUtf8,
}

impl fmt::Display for NamespaceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            NamespaceError::Base64 => "illegal base64 data in namespace segment",
            NamespaceError::Noncanonical => "noncanonical namespace encoding",
            NamespaceError::NotUtf8 => "namespace ID is not UTF-8",
        })
    }
}

impl std::error::Error for NamespaceError {}

/// The namespace ID a segment on storage names: the inverse of
/// [`namespace_segment`], accepting only segments it makes.
///
/// This is Go's `namespaceID` together with the check every Go reader of a
/// layout makes after it (`namespaceSegment(id) == segment`), so a segment Go
/// would skip when it enumerates is an error here.
pub fn namespace_id(segment: &str) -> Result<String, NamespaceError> {
    let id = match segment.strip_prefix('~') {
        Some(encoded) => {
            let bytes = decode_base64url(encoded).ok_or(NamespaceError::Base64)?;
            String::from_utf8(bytes).map_err(|_| NamespaceError::NotUtf8)?
        }
        None => segment.to_owned(),
    };
    if namespace_segment(&id) != segment {
        return Err(NamespaceError::Noncanonical);
    }
    Ok(id)
}

fn plain(id: &str) -> bool {
    if id.is_empty() || id.ends_with('.') {
        return false;
    }
    if !id
        .bytes()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-' | b'.'))
    {
        return false;
    }
    // Windows reserves these names even when followed by an extension.
    let base = id
        .split('.')
        .next()
        .unwrap_or_default()
        .to_ascii_uppercase();
    if matches!(base.as_str(), "CON" | "PRN" | "AUX" | "NUL") {
        return false;
    }
    let b = base.as_bytes();
    if b.len() == 4
        && (base.starts_with("COM") || base.starts_with("LPT"))
        && (b'1'..=b'9').contains(&b[3])
    {
        return false;
    }
    true
}

const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

fn encode_base64url(data: &[u8], out: &mut String) {
    for chunk in data.chunks(3) {
        let n = chunk
            .iter()
            .enumerate()
            .fold(0u32, |n, (i, &b)| n | (u32::from(b) << (16 - 8 * i)));
        for i in 0..=chunk.len() {
            out.push(ALPHABET[((n >> (18 - 6 * i)) & 0x3f) as usize] as char);
        }
    }
}

/// Decodes unpadded URL-safe base64. A string that decodes but is not the
/// encoding of what it decodes to (nonzero trailing bits) is caught by the
/// round trip in [`namespace_id`], as Go's `Strict` decoding and its own round
/// trip catch it.
fn decode_base64url(s: &str) -> Option<Vec<u8>> {
    if s.len() % 4 == 1 {
        return None;
    }
    let mut out = Vec::with_capacity(s.len() * 3 / 4);
    let (mut acc, mut bits) = (0u32, 0u32);
    for c in s.bytes() {
        let v = ALPHABET.iter().position(|&a| a == c)? as u32;
        acc = (acc << 6) | v;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((acc >> bits) as u8);
            acc &= (1 << bits) - 1;
        }
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Go's `namespaceIDs`.
    const IDS: &[&str] = &[
        "simple",
        "a.b-c_1",
        "",
        ".",
        "..",
        "~",
        "~YQ",
        "a/b",
        "a",
        "../escaped",
        "a/../../b",
        "/abs",
        "a\\b",
        "%2F",
        "/",
        "#?\\\x00",
        "nul",
        "CON.txt",
        "trailing.",
        "한글",
    ];

    /// Go's `TestNamespaceSegments`.
    #[test]
    fn segments() {
        let mut seen = std::collections::HashMap::new();
        for id in IDS {
            let segment = namespace_segment(id);
            assert!(
                !(segment.is_empty()
                    || segment == "."
                    || segment == ".."
                    || segment.contains(['/', '\\', '\0'])),
                "unsafe segment {segment:?} for {id:?}"
            );
            if let Some(previous) = seen.insert(segment.clone().into_owned(), id) {
                panic!("collision: {id:?} and {previous:?}");
            }
            assert_eq!(
                namespace_id(&segment).as_deref(),
                Ok(*id),
                "decode {segment:?}"
            );
        }
        for id in ["simple", "a.b-c_1", "Upper123"] {
            assert_eq!(namespace_segment(id), id);
        }
        for segment in ["~YQ", "~!", "~Lh", "~Lw=="] {
            assert!(namespace_id(segment).is_err(), "accepted {segment:?}");
        }
        assert_eq!(namespace_segment("a/b"), "~YS9i");
        assert_eq!(namespace_segment(".."), "~Li4");
        assert_eq!(namespace_segment(""), "~");
        assert_eq!(namespace_id("trailing."), Err(NamespaceError::Noncanonical));
        assert_eq!(namespace_id("~_w"), Err(NamespaceError::NotUtf8));
    }
}
