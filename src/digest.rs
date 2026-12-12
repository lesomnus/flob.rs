//! Digests, as Go flob's `Digest` and the `go-digest` rules it validates by.

use core::fmt;
use core::str::FromStr;

/// A hash algorithm a [`Digest`] may name: the three Go flob accepts.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Algorithm {
    /// `sha256`, the canonical algorithm.
    Sha256,
    /// `sha384`.
    Sha384,
    /// `sha512`.
    Sha512,
}

impl Algorithm {
    /// The algorithm [`crate::Store::add`] uses when no digest is given (Go's `Canonical`).
    pub const CANONICAL: Algorithm = Algorithm::Sha256;

    /// Every algorithm, in the order Go lists them.
    pub const ALL: [Algorithm; 3] = [Algorithm::Sha256, Algorithm::Sha384, Algorithm::Sha512];

    /// The name a digest string carries before its `:`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Algorithm::Sha256 => "sha256",
            Algorithm::Sha384 => "sha384",
            Algorithm::Sha512 => "sha512",
        }
    }

    /// The length of the hash in bytes; the encoded form is twice that in hex.
    pub const fn size(self) -> usize {
        match self {
            Algorithm::Sha256 => 32,
            Algorithm::Sha384 => 48,
            Algorithm::Sha512 => 64,
        }
    }

    /// The algorithm named exactly `name`, or `None`. Names are case-sensitive,
    /// as in Go.
    pub fn from_name(name: &str) -> Option<Algorithm> {
        Algorithm::ALL.into_iter().find(|a| a.as_str() == name)
    }

    /// A fresh hasher for this algorithm.
    pub fn hasher(self) -> Hasher {
        Hasher::new(self)
    }

    /// The digest of `data` under this algorithm (Go's `Algorithm.FromBytes`).
    pub fn digest(self, data: &[u8]) -> Digest {
        let mut h = self.hasher();
        h.update(data);
        h.finalize()
    }
}

impl fmt::Display for Algorithm {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A valid digest: `<algorithm>:<lowercase hex>`, such as
/// `sha256:` followed by 64 hex digits.
///
/// It can only be built valid, by [`Digest::parse`] (Go's `Digest.Sanitize`) or
/// by hashing, so the operations of a [`crate::Store`] take one that is. Where
/// Go answers `ErrNotExist` for a malformed digest (`Stat`, `Open`, `Label`), a
/// Rust caller fails at parsing instead; a host that serves Go's contract maps
/// that failure to "not found" itself.
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Digest(String);

/// Why a string is not a [`Digest`]: the three errors of `go-digest`'s
/// `Validate`, which Go flob's `Sanitize` returns unwrapped.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum DigestError {
    /// No `:`, nothing before or after it, or characters outside the digest
    /// grammar (`go-digest`'s `ErrDigestInvalidFormat`).
    InvalidFormat,
    /// A known algorithm whose encoded part is not twice its hash size
    /// (`ErrDigestInvalidLength`).
    InvalidLength,
    /// A well-formed digest of an algorithm that is not sha256, sha384 or sha512
    /// (`ErrDigestUnsupported`).
    Unsupported,
}

impl fmt::Display for DigestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            DigestError::InvalidFormat => "invalid checksum digest format",
            DigestError::InvalidLength => "invalid checksum digest length",
            DigestError::Unsupported => "unsupported digest algorithm",
        })
    }
}

impl std::error::Error for DigestError {}

impl Digest {
    /// Validates `s` as Go's `Digest.Sanitize` does, by `go-digest`'s rules:
    ///
    /// 1. split at the first `:`; nothing before it, or nothing after it, is
    ///    [`DigestError::InvalidFormat`];
    /// 2. an algorithm that is not `sha256`, `sha384` or `sha512` is
    ///    [`DigestError::Unsupported`] when the whole string matches
    ///    `[a-z0-9]+(?:[.+_-][a-z0-9]+)*:[a-zA-Z0-9=_-]+`, and
    ///    [`DigestError::InvalidFormat`] when it does not;
    /// 3. an encoded part whose length in bytes is not twice the hash size is
    ///    [`DigestError::InvalidLength`];
    /// 4. one that is not all lowercase hex is [`DigestError::InvalidFormat`].
    ///
    /// Go then lowercases the string; after these rules that changes nothing.
    pub fn parse(s: &str) -> Result<Digest, DigestError> {
        validate(s)?;
        Ok(Digest(s.to_owned()))
    }

    /// The canonical (sha256) digest of `data` (Go's `DigestFromBytes`).
    pub fn from_bytes(data: &[u8]) -> Digest {
        Algorithm::CANONICAL.digest(data)
    }

    /// The algorithm the digest names.
    pub fn algorithm(&self) -> Algorithm {
        let (name, _) = self.0.split_once(':').expect("a valid digest has a ':'");
        Algorithm::from_name(name).expect("a valid digest names a known algorithm")
    }

    /// The lowercase hex after the `:`.
    pub fn encoded(&self) -> &str {
        let (_, encoded) = self.0.split_once(':').expect("a valid digest has a ':'");
        encoded
    }

    /// The whole digest string.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The whole digest string, owned.
    pub fn into_string(self) -> String {
        self.0
    }
}

fn validate(s: &str) -> Result<Algorithm, DigestError> {
    let i = match s.find(':') {
        Some(i) if i > 0 && i + 1 != s.len() => i,
        _ => return Err(DigestError::InvalidFormat),
    };
    let (name, encoded) = (&s[..i], &s[i + 1..]);
    let Some(algorithm) = Algorithm::from_name(name) else {
        return Err(if matches_digest_grammar(name, encoded) {
            DigestError::Unsupported
        } else {
            DigestError::InvalidFormat
        });
    };
    if encoded.len() != algorithm.size() * 2 {
        return Err(DigestError::InvalidLength);
    }
    if !encoded
        .bytes()
        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(DigestError::InvalidFormat);
    }
    Ok(algorithm)
}

/// `go-digest`'s `DigestRegexpAnchored`,
/// `^[a-z0-9]+(?:[.+_-][a-z0-9]+)*:[a-zA-Z0-9=_-]+$`, given the string split at
/// its first `:` (neither side of the pattern's `:` can hold one).
fn matches_digest_grammar(name: &str, encoded: &str) -> bool {
    let component = |c: &str| {
        !c.is_empty()
            && c.bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
    };
    let name_ok = name.split(['.', '+', '_', '-']).all(component);
    let encoded_ok = !encoded.is_empty()
        && encoded
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'=' | b'_' | b'-'));
    name_ok && encoded_ok
}

impl fmt::Display for Digest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl fmt::Debug for Digest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.0, f)
    }
}

impl FromStr for Digest {
    type Err = DigestError;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Digest::parse(s)
    }
}

impl TryFrom<&str> for Digest {
    type Error = DigestError;
    fn try_from(s: &str) -> Result<Self, Self::Error> {
        Digest::parse(s)
    }
}

impl TryFrom<String> for Digest {
    type Error = DigestError;
    fn try_from(s: String) -> Result<Self, Self::Error> {
        validate(&s)?;
        Ok(Digest(s))
    }
}

impl AsRef<str> for Digest {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl From<Digest> for String {
    fn from(d: Digest) -> String {
        d.0
    }
}

impl PartialEq<str> for Digest {
    fn eq(&self, other: &str) -> bool {
        self.0 == other
    }
}

impl PartialEq<&str> for Digest {
    fn eq(&self, other: &&str) -> bool {
        self.0 == *other
    }
}

/// An incremental hasher that ends in a [`Digest`]: what a backend runs over
/// the bytes of an `add` as they stream past, to produce or verify the digest
/// without holding the blob.
#[derive(Clone)]
pub struct Hasher(HasherInner);

#[derive(Clone)]
enum HasherInner {
    Sha256(sha2::Sha256),
    Sha384(sha2::Sha384),
    Sha512(sha2::Sha512),
}

impl Hasher {
    /// A fresh hasher for `algorithm`.
    pub fn new(algorithm: Algorithm) -> Hasher {
        use sha2::Digest as _;
        Hasher(match algorithm {
            Algorithm::Sha256 => HasherInner::Sha256(sha2::Sha256::new()),
            Algorithm::Sha384 => HasherInner::Sha384(sha2::Sha384::new()),
            Algorithm::Sha512 => HasherInner::Sha512(sha2::Sha512::new()),
        })
    }

    /// The algorithm this hasher computes.
    pub fn algorithm(&self) -> Algorithm {
        match self.0 {
            HasherInner::Sha256(_) => Algorithm::Sha256,
            HasherInner::Sha384(_) => Algorithm::Sha384,
            HasherInner::Sha512(_) => Algorithm::Sha512,
        }
    }

    /// Feeds `data` to the hash.
    pub fn update(&mut self, data: &[u8]) {
        use sha2::Digest as _;
        match &mut self.0 {
            HasherInner::Sha256(h) => h.update(data),
            HasherInner::Sha384(h) => h.update(data),
            HasherInner::Sha512(h) => h.update(data),
        }
    }

    /// The digest of everything fed so far.
    pub fn finalize(self) -> Digest {
        use sha2::Digest as _;
        let algorithm = self.algorithm();
        let sum: Vec<u8> = match self.0 {
            HasherInner::Sha256(h) => h.finalize().to_vec(),
            HasherInner::Sha384(h) => h.finalize().to_vec(),
            HasherInner::Sha512(h) => h.finalize().to_vec(),
        };
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let mut s = String::with_capacity(algorithm.as_str().len() + 1 + sum.len() * 2);
        s.push_str(algorithm.as_str());
        s.push(':');
        for b in sum {
            s.push(HEX[usize::from(b >> 4)] as char);
            s.push(HEX[usize::from(b & 0xf)] as char);
        }
        Digest(s)
    }
}

impl fmt::Debug for Hasher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Hasher").field(&self.algorithm()).finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HEX64: &str = "0000000000000000000000000000000000000000000000000000000000000000";

    #[test]
    fn parse_matches_go_digest_rules() {
        let ok = format!("sha256:{HEX64}");
        assert_eq!(Digest::parse(&ok).unwrap().as_str(), ok);
        for (input, want) in [
            ("", DigestError::InvalidFormat),
            ("malformed", DigestError::InvalidFormat),
            (":abc", DigestError::InvalidFormat),
            ("sha256:", DigestError::InvalidFormat),
            ("unknown:abcd", DigestError::Unsupported),
            ("sha512:abcd", DigestError::InvalidLength),
            ("sha256:../invalid", DigestError::InvalidLength),
            ("SHA256:abcd", DigestError::InvalidFormat),
        ] {
            assert_eq!(Digest::parse(input), Err(want), "{input:?}");
        }
        let upper = format!("sha256:{}", HEX64.replace('0', "A"));
        assert_eq!(Digest::parse(&upper), Err(DigestError::InvalidFormat));
    }

    #[test]
    fn known_digests() {
        assert_eq!(
            Digest::from_bytes(b"").as_str(),
            "sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        let d = Algorithm::Sha512.digest(b"abc");
        assert_eq!(d.algorithm(), Algorithm::Sha512);
        assert_eq!(d.encoded().len(), 128);
        assert_eq!(Digest::parse(d.as_str()).unwrap(), d);
    }
}
