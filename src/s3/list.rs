//! ListObjectsV2, a page at a time (Go's `listRefs`).

use core::pin::Pin;
use core::task::{Context, Poll, ready};
use std::collections::{HashSet, VecDeque};
use std::sync::Arc;

use futures_core::Stream;
use reqwest::{Method, StatusCode};

use super::Inner;
use super::client::{Request, fail, fail_with, read_limited, status_error};
use super::time::parse_rfc3339;
use super::xml;
use crate::{BoxFuture, Result, SystemTime};

/// One key of a listing, or a common prefix (which has no time).
#[derive(Debug)]
pub(crate) struct Listed {
    pub key: String,
    pub modified: Option<SystemTime>,
    pub size: u64,
}

struct Page {
    entries: Vec<Listed>,
    next: Option<String>,
}

/// The keys under a prefix, rolled up at `delimiter` when it is not empty,
/// in pages of the service's size, URL-encoded on the wire. A failure is
/// yielded once and ends it; so do a truncated page without a continuation
/// token and one whose token was seen before. Dropping it stops it.
pub(crate) struct Lister {
    inner: Arc<Inner>,
    prefix: String,
    delimiter: String,
    token: Option<String>,
    seen: HashSet<String>,
    pending: Option<BoxFuture<'static, Result<Page>>>,
    queue: VecDeque<Result<Listed>>,
    done: bool,
}

impl Lister {
    pub fn new(inner: Arc<Inner>, prefix: String, delimiter: &str) -> Lister {
        Lister {
            inner,
            prefix,
            delimiter: delimiter.to_owned(),
            token: None,
            seen: HashSet::new(),
            pending: None,
            queue: VecDeque::new(),
            done: false,
        }
    }

    fn fetch(&self) -> BoxFuture<'static, Result<Page>> {
        let inner = self.inner.clone();
        let mut req = Request::new(Method::GET, "")
            .query("list-type", "2")
            .query("prefix", self.prefix.clone())
            .query("encoding-type", "url");
        if !self.delimiter.is_empty() {
            req = req.query("delimiter", self.delimiter.clone());
        }
        if let Some(t) = &self.token {
            req = req.query("continuation-token", t.clone());
        }
        Box::pin(async move {
            let res = inner.send(req).await?;
            if res.status() != StatusCode::OK {
                return Err(status_error("list refs", res).await);
            }
            let body = read_limited(res, 64 << 20).await?;
            parse_page(&body)
        })
    }
}

fn parse_page(body: &[u8]) -> Result<Page> {
    let root = xml::parse(body).map_err(|e| fail_with("decode list refs", e))?;
    if root.name != "ListBucketResult" {
        return Err(fail(format!(
            "decode list refs: expected element type <ListBucketResult> but have <{}>",
            root.name
        )));
    }
    let encoding = root.text_of("EncodingType");
    if !encoding.is_empty() && encoding != "url" {
        return Err(fail(format!("unsupported list encoding {encoding:?}")));
    }
    let decode = |k: &str| -> Result<String> {
        if encoding == "url" {
            path_unescape(k).ok_or_else(|| fail(format!("decode ref key: invalid escape in {k:?}")))
        } else {
            Ok(k.to_owned())
        }
    };
    let mut entries = Vec::new();
    for c in root.all("Contents") {
        let modified = match c.text_of("LastModified").trim() {
            "" => None,
            t => Some(
                parse_rfc3339(t)
                    .ok_or_else(|| fail(format!("decode list refs: LastModified {t:?}")))?,
            ),
        };
        let size = match c.text_of("Size").trim() {
            "" => 0,
            s => s
                .parse::<i64>()
                .map_err(|e| fail_with("decode list refs: Size", e))?
                .max(0) as u64,
        };
        entries.push(Listed {
            key: decode(c.text_of("Key"))?,
            modified,
            size,
        });
    }
    for p in root.all("CommonPrefixes") {
        entries.push(Listed {
            key: decode(p.text_of("Prefix"))?,
            modified: None,
            size: 0,
        });
    }
    let truncated = match root.text_of("IsTruncated").trim() {
        "" | "false" | "False" | "FALSE" | "0" | "f" | "F" => false,
        "true" | "True" | "TRUE" | "1" | "t" | "T" => true,
        v => return Err(fail(format!("decode list refs: IsTruncated {v:?}"))),
    };
    Ok(Page {
        entries,
        next: truncated.then(|| root.text_of("NextContinuationToken").to_owned()),
    })
}

impl Stream for Lister {
    type Item = Result<Listed>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        loop {
            if let Some(item) = this.queue.pop_front() {
                return Poll::Ready(Some(item));
            }
            if this.done {
                return Poll::Ready(None);
            }
            if this.pending.is_none() {
                this.pending = Some(this.fetch());
            }
            let page = ready!(this.pending.as_mut().expect("set").as_mut().poll(cx));
            this.pending = None;
            match page {
                Err(e) => {
                    this.done = true;
                    return Poll::Ready(Some(Err(e)));
                }
                Ok(page) => {
                    this.queue.extend(page.entries.into_iter().map(Ok));
                    match page.next {
                        None => this.done = true,
                        Some(t) if t.is_empty() || this.seen.contains(&t) => {
                            this.done = true;
                            this.queue
                                .push_back(Err(fail("invalid list continuation token")));
                        }
                        Some(t) => {
                            this.seen.insert(t.clone());
                            this.token = Some(t);
                        }
                    }
                }
            }
        }
    }
}

/// The entries of a listing `f` keeps, mapped; an error ends it.
pub(crate) struct FilterMap<F> {
    list: Lister,
    f: F,
    done: bool,
}

impl<F> FilterMap<F> {
    pub fn new(list: Lister, f: F) -> FilterMap<F> {
        FilterMap {
            list,
            f,
            done: false,
        }
    }
}

impl<T, F: FnMut(Listed) -> Option<T> + Unpin> Stream for FilterMap<F> {
    type Item = Result<T>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<T>>> {
        let this = &mut *self;
        while !this.done {
            match ready!(Pin::new(&mut this.list).poll_next(cx)) {
                None => this.done = true,
                Some(Err(e)) => {
                    this.done = true;
                    return Poll::Ready(Some(Err(e)));
                }
                Some(Ok(entry)) => {
                    if let Some(v) = (this.f)(entry) {
                        return Poll::Ready(Some(Ok(v)));
                    }
                }
            }
        }
        Poll::Ready(None)
    }
}

/// `%XX` decoded, as Go's `url.PathUnescape` does it (`+` is itself); `None`
/// for a malformed escape or bytes that are not UTF-8.
pub(crate) fn path_unescape(s: &str) -> Option<String> {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' {
            let h = b.get(i + 1..i + 3)?;
            let v = u8::from_str_radix(core::str::from_utf8(h).ok()?, 16).ok()?;
            if !h.iter().all(u8::is_ascii_hexdigit) {
                return None;
            }
            out.push(v);
            i += 3;
        } else {
            out.push(b[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unescape() {
        assert_eq!(path_unescape("a%2Fb+c%7E").as_deref(), Some("a/b+c~"));
        assert_eq!(path_unescape("%bad%"), None);
        assert_eq!(path_unescape("%2"), None);
        assert_eq!(path_unescape("%+1"), None);
    }

    #[test]
    fn pages() {
        let p = parse_page(br#"<ListBucketResult><EncodingType>url</EncodingType><IsTruncated>true</IsTruncated><NextContinuationToken>t</NextContinuationToken><Contents><Key>refs%2F~</Key><LastModified>2026-09-15T12:00:00.123Z</LastModified><Size>3</Size></Contents><CommonPrefixes><Prefix>refs/a%2Fb/</Prefix></CommonPrefixes></ListBucketResult>"#).unwrap();
        assert_eq!(p.next.as_deref(), Some("t"));
        assert_eq!(p.entries[0].key, "refs/~");
        assert_eq!(p.entries[0].size, 3);
        assert!(p.entries[0].modified.is_some());
        assert_eq!(p.entries[1].key, "refs/a/b/");
        assert!(parse_page(b"<broken>").is_err());
        assert!(parse_page(b"<Other/>").is_err());
        assert!(
            parse_page(b"<ListBucketResult><EncodingType>x</EncodingType></ListBucketResult>")
                .is_err()
        );
    }
}
