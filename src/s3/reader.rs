//! A blob read in ranged GETs, opened lazily (Go's `httpRangeReader`, as the
//! S3 store uses it).
//!
//! Seeking costs nothing: it drops the response being read, and the next read
//! opens a range from the new position to the end. Each GET carries `If-Match`
//! with the strong ETag the blob's HEAD gave and must answer that ETag, a
//! `Content-Range` that starts where it was asked to and ends within the blob,
//! and exactly that many bytes, with no `Content-Encoding`; otherwise reading
//! fails rather than mixing two versions of the object. A server that ignores
//! the range is accepted at offset zero only.

use core::pin::Pin;
use core::task::{Context, Poll, ready};
use std::io;
use std::sync::Arc;

use bytes::Bytes;
use futures_core::Stream;
use futures_io::{AsyncRead, AsyncSeek, SeekFrom};
use reqwest::{Method, StatusCode};

use super::Inner;
use super::client::{Request, content_length, header, identity, strong_etag};
use crate::{BoxFuture, Error, Result};

type Chunks = Pin<Box<dyn Stream<Item = reqwest::Result<Bytes>> + Send>>;

/// A response being read: its bytes, those of the last chunk not yet handed
/// out, and the offset of its last byte.
struct Opened {
    body: Chunks,
    end: u64,
    etag: String,
}

enum State {
    Idle,
    Opening(BoxFuture<'static, Result<Opened>>),
    Reading { body: Chunks, buf: Bytes },
}

pub(crate) struct RangeReader {
    inner: Arc<Inner>,
    key: String,
    size: u64,
    offset: u64,
    /// The strong ETag every GET must answer: the HEAD's, and once one GET
    /// has answered, that GET's. Empty when there is none.
    etag: String,
    fetched: bool,
    end: u64,
    state: State,
    /// A failure while reading a response, given again until a seek.
    failed: Option<(io::ErrorKind, String)>,
}

impl RangeReader {
    pub fn new(inner: Arc<Inner>, key: String, size: u64, etag: &str) -> RangeReader {
        RangeReader {
            inner,
            key,
            size,
            offset: 0,
            etag: strong_etag(etag),
            fetched: false,
            end: 0,
            state: State::Idle,
            failed: None,
        }
    }

    fn open(&self) -> BoxFuture<'static, Result<Opened>> {
        let inner = self.inner.clone();
        let key = self.key.clone();
        let (offset, size, etag) = (self.offset, self.size, self.etag.clone());
        Box::pin(async move {
            let mut req = Request::new(Method::GET, key)
                .header("accept-encoding", "identity")
                .header("range", format!("bytes={offset}-{}", size - 1));
            // The S3 store's first GET is conditional too, on the HEAD's ETag.
            if !etag.is_empty() {
                req = req.header("if-match", etag.clone());
            }
            let res = inner.send(req).await?;
            if res.status() == StatusCode::NOT_FOUND {
                return Err(Error::NotExist);
            }
            if !identity(&res) {
                return Err(bad("encoded blob response cannot be ranged"));
            }
            let mut end = size - 1;
            match res.status() {
                StatusCode::PARTIAL_CONTENT => {
                    let cr = header(&res, "content-range").unwrap_or("");
                    match parse_content_range(cr) {
                        Some((start, last, total))
                            if start == offset && last < size && total == size =>
                        {
                            end = last;
                        }
                        _ => {
                            return Err(bad(format!(
                                "invalid Content-Range {cr:?} for offset {offset} and size {size}"
                            )));
                        }
                    }
                }
                StatusCode::OK => {
                    if offset != 0 {
                        return Err(bad("server ignored a nonzero blob range"));
                    }
                    if res.headers().contains_key("content-range") {
                        return Err(bad("unexpected Content-Range on full blob response"));
                    }
                }
                s => return Err(bad(format!("unexpected ranged GET status: {}", s.as_u16()))),
            }
            let want = end - offset + 1;
            if let Some(n) = content_length(&res) {
                if n != want {
                    return Err(bad(format!("ranged GET length {n}, want {want}")));
                }
            }
            let got = strong_etag(header(&res, "etag").unwrap_or(""));
            if !etag.is_empty() && got != etag {
                return Err(bad("blob representation changed during read"));
            }
            Ok(Opened {
                body: Box::pin(res.bytes_stream()),
                end,
                etag: got,
            })
        })
    }

    fn fail(&mut self, kind: io::ErrorKind, msg: String) -> io::Error {
        self.state = State::Idle;
        self.failed = Some((kind, msg.clone()));
        io::Error::new(kind, msg)
    }
}

fn bad(msg: impl Into<String>) -> Error {
    super::client::fail(msg)
}

fn to_io(e: Error) -> io::Error {
    match e {
        Error::NotExist => io::Error::new(io::ErrorKind::NotFound, Error::NotExist),
        Error::Io(e) => e,
        e => io::Error::other(e),
    }
}

impl AsyncRead for RangeReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        out: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        let this = &mut *self;
        if let Some((kind, msg)) = &this.failed {
            return Poll::Ready(Err(io::Error::new(*kind, msg.clone())));
        }
        if out.is_empty() || this.offset >= this.size {
            return Poll::Ready(Ok(0));
        }
        loop {
            match &mut this.state {
                State::Idle => {
                    if this.fetched && this.etag.is_empty() {
                        return Poll::Ready(Err(io::Error::other(
                            "cannot reopen blob without a strong ETag",
                        )));
                    }
                    this.state = State::Opening(this.open());
                }
                State::Opening(f) => match ready!(f.as_mut().poll(cx)) {
                    Ok(o) => {
                        if !this.fetched {
                            this.etag = o.etag;
                            this.fetched = true;
                        }
                        this.end = o.end;
                        this.state = State::Reading {
                            body: o.body,
                            buf: Bytes::new(),
                        };
                    }
                    Err(e) => {
                        // Not kept: the next read opens the range again.
                        this.state = State::Idle;
                        return Poll::Ready(Err(to_io(e)));
                    }
                },
                State::Reading { body, buf } => {
                    let left = this.end - this.offset + 1;
                    if buf.is_empty() {
                        match ready!(body.as_mut().poll_next(cx)) {
                            Some(Ok(chunk)) => *buf = chunk,
                            Some(Err(e)) => {
                                return Poll::Ready(Err(
                                    this.fail(io::ErrorKind::Other, e.to_string())
                                ));
                            }
                            None => {
                                return Poll::Ready(Err(this.fail(
                                    io::ErrorKind::UnexpectedEof,
                                    "unexpected EOF".to_owned(),
                                )));
                            }
                        }
                        continue;
                    }
                    if buf.len() as u64 > left {
                        return Poll::Ready(Err(this.fail(
                            io::ErrorKind::InvalidData,
                            "ranged GET exceeded advertised blob size".to_owned(),
                        )));
                    }
                    let n = out.len().min(buf.len());
                    if n as u64 == left {
                        // The last bytes of the response are handed out only
                        // once it is known to end there.
                        match ready!(body.as_mut().poll_next(cx)) {
                            Some(Ok(c)) if c.is_empty() => continue,
                            Some(Ok(_)) => {
                                return Poll::Ready(Err(this.fail(
                                    io::ErrorKind::InvalidData,
                                    "ranged GET exceeded advertised blob size".to_owned(),
                                )));
                            }
                            Some(Err(e)) => {
                                return Poll::Ready(Err(
                                    this.fail(io::ErrorKind::Other, e.to_string())
                                ));
                            }
                            None => {}
                        }
                        out[..n].copy_from_slice(&buf[..n]);
                        this.offset += n as u64;
                        this.state = State::Idle;
                        return Poll::Ready(Ok(n));
                    }
                    out[..n].copy_from_slice(&buf[..n]);
                    let _ = buf.split_to(n);
                    this.offset += n as u64;
                    return Poll::Ready(Ok(n));
                }
            }
        }
    }
}

impl AsyncSeek for RangeReader {
    fn poll_seek(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        pos: SeekFrom,
    ) -> Poll<io::Result<u64>> {
        let this = &mut *self;
        let (base, off) = match pos {
            SeekFrom::Start(n) => (0i128, i128::from(n)),
            SeekFrom::Current(n) => (i128::from(this.offset), i128::from(n)),
            SeekFrom::End(n) => (i128::from(this.size), i128::from(n)),
        };
        let next = base + off;
        if next < 0 || next > i128::from(i64::MAX) {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid seek offset",
            )));
        }
        let next = next as u64;
        if next != this.offset {
            this.state = State::Idle;
            this.offset = next;
            this.failed = None;
        }
        Poll::Ready(Ok(next))
    }
}

/// `bytes <start>-<end>/<total>`, all three plain decimals, `start <= end <
/// total` (Go's `parseContentRange`).
fn parse_content_range(v: &str) -> Option<(u64, u64, u64)> {
    let rest = v.strip_prefix("bytes ")?;
    let (bounds, total) = rest.split_once('/')?;
    let (first, last) = bounds.split_once('-')?;
    let num = |s: &str| -> Option<u64> {
        if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        s.parse::<i64>().ok().map(|n| n as u64)
    };
    let (start, end, total) = (num(first)?, num(last)?, num(total)?);
    (start <= end && end < total).then_some((start, end, total))
}

#[cfg(test)]
mod tests {
    use super::parse_content_range;

    #[test]
    fn content_range() {
        assert_eq!(parse_content_range("bytes 0-9/10"), Some((0, 9, 10)));
        assert_eq!(parse_content_range("bytes 5-5/6"), Some((5, 5, 6)));
        for bad in [
            "bytes 0-10/10",
            "bytes 3-2/10",
            "bytes -1/10",
            "bytes 0-1/*",
            "bits 0-1/2",
            "bytes +1-2/3",
            "",
        ] {
            assert_eq!(parse_content_range(bad), None, "{bad:?}");
        }
    }
}
