//! Labels: Go flob's `Labels`, which is an `http.Header`.

use std::borrow::Cow;
use std::collections::BTreeMap;

/// A blob's labels in one store: keys to lists of values, as Go's `Labels`
/// (an `http.Header`).
///
/// Like a Go map, the raw accessors ([`Labels::insert`], [`Labels::raw`],
/// [`FromIterator`], [`From`] an array) keep keys exactly as given, and so does
/// every store that keeps them as given in Go (memory, OPFS). The accessors
/// named after `http.Header`'s methods ([`Labels::get`], [`Labels::values`],
/// [`Labels::set`], [`Labels::add`], [`Labels::del`]) first put the key in
/// canonical form by [`canonical_label_key`], as Go's do.
///
/// Go puts no limit on labels; a backend may (S3 keeps them in object metadata,
/// 2 KiB in all, US-ASCII values).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Labels(BTreeMap<String, Vec<String>>);

impl Labels {
    /// No labels.
    pub fn new() -> Labels {
        Labels(BTreeMap::new())
    }

    /// The first value of the canonical `key`, as Go's `Header.Get` (which
    /// answers `""` where this answers `None`).
    pub fn get(&self, key: &str) -> Option<&str> {
        self.values(key).first().map(String::as_str)
    }

    /// Every value of the canonical `key`, as Go's `Header.Values`.
    pub fn values(&self, key: &str) -> &[String] {
        self.0
            .get(canonical_label_key(key).as_ref())
            .map_or(&[], Vec::as_slice)
    }

    /// Replaces the values of the canonical `key` with `value`, as Go's `Header.Set`.
    pub fn set(&mut self, key: &str, value: impl Into<String>) {
        self.0
            .insert(canonical_label_key(key).into_owned(), vec![value.into()]);
    }

    /// Appends `value` to the canonical `key`, as Go's `Header.Add`.
    pub fn add(&mut self, key: &str, value: impl Into<String>) {
        self.0
            .entry(canonical_label_key(key).into_owned())
            .or_default()
            .push(value.into());
    }

    /// Removes the canonical `key`, as Go's `Header.Del`.
    pub fn del(&mut self, key: &str) {
        self.0.remove(canonical_label_key(key).as_ref());
    }

    /// Sets the values of `key` exactly as given, as assigning to a Go map.
    pub fn insert(&mut self, key: impl Into<String>, values: Vec<String>) -> Option<Vec<String>> {
        self.0.insert(key.into(), values)
    }

    /// The values of `key` exactly as given, as indexing a Go map.
    pub fn raw(&self, key: &str) -> Option<&[String]> {
        self.0.get(key).map(Vec::as_slice)
    }

    /// The values of `key` exactly as given, to change in place.
    pub fn raw_mut(&mut self, key: &str) -> Option<&mut Vec<String>> {
        self.0.get_mut(key)
    }

    /// Removes `key` exactly as given.
    pub fn remove(&mut self, key: &str) -> Option<Vec<String>> {
        self.0.remove(key)
    }

    /// How many keys there are.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether there are no keys.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The keys and their values, keys in byte order.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &[String])> {
        self.0.iter().map(|(k, v)| (k.as_str(), v.as_slice()))
    }

    /// The map beneath.
    pub fn as_map(&self) -> &BTreeMap<String, Vec<String>> {
        &self.0
    }

    /// The map beneath, owned.
    pub fn into_map(self) -> BTreeMap<String, Vec<String>> {
        self.0
    }
}

impl From<BTreeMap<String, Vec<String>>> for Labels {
    fn from(m: BTreeMap<String, Vec<String>>) -> Labels {
        Labels(m)
    }
}

impl<K, I, V> FromIterator<(K, I)> for Labels
where
    K: Into<String>,
    I: IntoIterator<Item = V>,
    V: Into<String>,
{
    fn from_iter<T: IntoIterator<Item = (K, I)>>(iter: T) -> Labels {
        Labels(
            iter.into_iter()
                .map(|(k, vs)| (k.into(), vs.into_iter().map(Into::into).collect()))
                .collect(),
        )
    }
}

impl<K, I, V, const N: usize> From<[(K, I); N]> for Labels
where
    K: Into<String>,
    I: IntoIterator<Item = V>,
    V: Into<String>,
{
    fn from(entries: [(K, I); N]) -> Labels {
        entries.into_iter().collect()
    }
}

impl IntoIterator for Labels {
    type Item = (String, Vec<String>);
    type IntoIter = std::collections::btree_map::IntoIter<String, Vec<String>>;
    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

/// The canonical form of a label key, as Go's
/// `textproto.CanonicalMIMEHeaderKey`: when every byte is a token character
/// (`A-Z a-z 0-9` and ``!#$%&'*+-.^_`|~``), the first letter and each letter
/// after a `-` upper case and the rest lower case (`media-type` is
/// `Media-Type`); otherwise -- a space, `:`, a byte that is not ASCII -- the key
/// unchanged.
///
/// Go's OS store reads labels back through this, so a key it wrote raw comes
/// back canonical.
pub fn canonical_label_key(key: &str) -> Cow<'_, str> {
    let bytes = key.as_bytes();
    if !bytes.iter().all(|&b| is_token_byte(b)) {
        return Cow::Borrowed(key);
    }
    let mut upper = true;
    let mut changed = false;
    let mut out = Vec::with_capacity(bytes.len());
    for &b in bytes {
        let c = if upper && b.is_ascii_lowercase() {
            b.to_ascii_uppercase()
        } else if !upper && b.is_ascii_uppercase() {
            b.to_ascii_lowercase()
        } else {
            b
        };
        changed |= c != b;
        out.push(c);
        upper = c == b'-';
    }
    if changed {
        Cow::Owned(String::from_utf8(out).expect("ASCII stays UTF-8"))
    } else {
        Cow::Borrowed(key)
    }
}

/// `tchar` of RFC 7230, which Go's `validHeaderFieldByte` accepts.
pub(crate) fn is_token_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric()
        || matches!(
            b,
            b'!' | b'#'
                | b'$'
                | b'%'
                | b'&'
                | b'\''
                | b'*'
                | b'+'
                | b'-'
                | b'.'
                | b'^'
                | b'_'
                | b'`'
                | b'|'
                | b'~'
        )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_keys() {
        for (key, want) in [
            ("media-type", "Media-Type"),
            ("MEDIA-TYPE", "Media-Type"),
            ("Foo", "Foo"),
            ("", ""),
            ("a b", "a b"),
            ("x:y", "x:y"),
            ("café", "café"),
            ("foo--bar", "Foo--Bar"),
            ("-foo", "-Foo"),
        ] {
            assert_eq!(canonical_label_key(key), want, "{key:?}");
        }
    }

    #[test]
    fn header_accessors_canonicalize_raw_ones_do_not() {
        let mut l = Labels::from([("foo", ["raw"])]);
        assert_eq!(l.get("foo"), None);
        assert_eq!(l.raw("foo"), Some(&["raw".to_owned()][..]));
        l.add("foo", "a");
        l.add("FOO", "b");
        assert_eq!(l.values("Foo"), ["a", "b"]);
        l.set("foo", "c");
        assert_eq!(l.get("foo"), Some("c"));
        l.del("foo");
        assert_eq!(l.get("foo"), None);
        assert_eq!(l.len(), 1);
    }
}
