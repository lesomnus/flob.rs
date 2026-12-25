//! Signed requests to the bucket: Go's `newRequest`, `send`, `head`,
//! `putObject`, `deleteKeyIf` and `statusError`, on reqwest.

use core::future::{Future, poll_fn};
use core::pin::Pin;
use core::task::{Context, Poll};
use std::io;
use std::time::Duration;

use futures_channel::mpsc;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use reqwest::{Method, Response, StatusCode};

use super::Inner;
use super::hex_bytes;
use super::sigv4::{EMPTY_PAYLOAD_HASH, base64, canonical_query, set, uri_encode};
use crate::{Error, Result, SystemTime};

/// What a request carries.
pub(crate) enum Body {
    /// Nothing, and no `Content-Length` (HEAD, GET, DELETE).
    None,
    /// These bytes, all of them known (an empty one is a PUT of nothing).
    Bytes(Vec<u8>),
    /// Bytes fed as they are sent, exactly `len` of them: a blob streamed
    /// from the caller's reader or from the spool.
    Stream {
        rx: mpsc::Receiver<io::Result<Vec<u8>>>,
        len: u64,
    },
}

/// A request to the bucket, before it is signed.
pub(crate) struct Request {
    pub method: Method,
    /// The in-bucket key; empty addresses the bucket (a listing).
    pub key: String,
    pub query: Vec<(String, String)>,
    /// Lowercase names. All of them are signed (but `accept-encoding`).
    pub headers: Vec<(String, String)>,
    pub body: Body,
    pub payload_hash: String,
    /// How long the whole exchange may take; without one, as long as it does.
    pub timeout: Option<Duration>,
}

impl Request {
    pub fn new(method: Method, key: impl Into<String>) -> Request {
        Request {
            method,
            key: key.into(),
            query: Vec::new(),
            headers: Vec::new(),
            body: Body::None,
            payload_hash: EMPTY_PAYLOAD_HASH.to_owned(),
            timeout: None,
        }
    }

    pub fn header(mut self, name: &str, value: impl Into<String>) -> Request {
        super::sigv4::set(&mut self.headers, name, &value.into());
        self
    }

    pub fn query(mut self, name: &str, value: impl Into<String>) -> Request {
        self.query.push((name.to_owned(), value.into()));
        self
    }

    pub fn body(mut self, body: Body, payload_hash: impl Into<String>) -> Request {
        self.body = body;
        self.payload_hash = payload_hash.into();
        self
    }

    /// Gives a PutObject whose body's SHA-256 is its signed payload hash that
    /// hash as `x-amz-checksum-sha256` too, unless it carries one (Go's
    /// `setPutChecksum`). A bucket with Object Lock refuses a PutObject with no
    /// checksum header. A copy has no body, and a part of a multipart upload may
    /// carry one only if the upload was created with its algorithm.
    fn set_put_checksum(&mut self) {
        let has = |name: &str| self.headers.iter().any(|(n, _)| n == name);
        if self.method != Method::PUT
            || self.payload_hash.len() != EMPTY_PAYLOAD_HASH.len()
            || has("x-amz-copy-source")
            || has("x-amz-checksum-sha256")
            || self.query.iter().any(|(n, _)| n == "uploadId")
        {
            return;
        }
        let sum = base64(&hex_bytes(&self.payload_hash));
        set(&mut self.headers, "x-amz-checksum-sha256", &sum);
    }
}

/// A failure of the transport or of what the service answered.
#[derive(Debug)]
pub(crate) struct S3Error(
    pub String,
    pub Option<Box<dyn std::error::Error + Send + Sync>>,
);

impl core::fmt::Display for S3Error {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match &self.1 {
            Some(e) => write!(f, "{}: {e}", self.0),
            None => f.write_str(&self.0),
        }
    }
}

impl std::error::Error for S3Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.1
            .as_ref()
            .map(|e| &**e as &(dyn std::error::Error + 'static))
    }
}

pub(crate) fn fail(msg: impl Into<String>) -> Error {
    Error::other(S3Error(msg.into(), None))
}

pub(crate) fn fail_with(
    msg: impl Into<String>,
    e: impl Into<Box<dyn std::error::Error + Send + Sync>>,
) -> Error {
    Error::other(S3Error(msg.into(), Some(e.into())))
}

impl Inner {
    /// The URL a request for `key` goes to and the host that is signed:
    /// path-style `host/bucket/key`, or virtual-hosted `bucket.host/key`.
    pub(crate) fn target(&self, public: bool, key: &str) -> (String, String, String) {
        let (scheme, host) = if public {
            (&self.pub_scheme, &self.pub_host)
        } else {
            (&self.scheme, &self.host)
        };
        let (host, raw_path) = if self.path_style {
            (host.clone(), format!("/{}/{key}", self.bucket))
        } else {
            (format!("{}.{host}", self.bucket), format!("/{key}"))
        };
        (scheme.clone(), host, uri_encode(&raw_path, false))
    }

    /// Signs and sends a request, and answers the response, whatever its
    /// status. Credentials are asked for first; their failure sends nothing.
    pub(crate) async fn send(&self, mut req: Request) -> Result<Response> {
        req.set_put_checksum();
        let t: SystemTime = self.signer.now();
        let creds = self.signer.retrieve(t).await?;
        let (scheme, host, path) = self.target(false, &req.key);
        let query = canonical_query(&req.query);
        let url = if query.is_empty() {
            format!("{scheme}://{host}{path}")
        } else {
            format!("{scheme}://{host}{path}?{query}")
        };
        let url = reqwest::Url::parse(&url).map_err(|e| fail_with(format!("s3: URL {url}"), e))?;
        let mut headers = req.headers;
        self.signer.sign(
            &creds,
            t,
            req.method.as_str(),
            &path,
            &query,
            &host,
            &mut headers,
            &req.payload_hash,
        );

        let mut map = HeaderMap::with_capacity(headers.len() + 1);
        for (name, value) in &headers {
            let n = HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| fail(format!("s3: invalid header field name {name:?}")))?;
            let v = HeaderValue::from_bytes(value.as_bytes())
                .map_err(|_| fail(format!("s3: invalid header field value for {name:?}")))?;
            map.insert(n, v);
        }
        let mut out = reqwest::Request::new(req.method.clone(), url);
        match req.body {
            Body::None => {}
            Body::Bytes(b) => {
                map.insert(reqwest::header::CONTENT_LENGTH, b.len().into());
                *out.body_mut() = Some(b.into());
            }
            Body::Stream { rx, len } => {
                map.insert(reqwest::header::CONTENT_LENGTH, len.into());
                *out.body_mut() = Some(reqwest::Body::wrap_stream(rx));
            }
        }
        *out.headers_mut() = map;
        *out.timeout_mut() = req.timeout;
        self.exec(out).await
    }

    /// Runs the request where reqwest can: on the caller's tokio runtime, or
    /// spawned onto [`super::S3Config::runtime`] when the caller is on none.
    async fn exec(&self, req: reqwest::Request) -> Result<Response> {
        let what = format!("s3: {} {}", req.method(), req.url());
        // Called inside the runtime: a timeout's timer is made by the call.
        let http = self.http.clone();
        let fut = async move { http.execute(req).await };
        let res = if tokio::runtime::Handle::try_current().is_ok() {
            fut.await
        } else if let Some(rt) = &self.runtime {
            Abort(rt.spawn(fut))
                .await
                .map_err(|e| fail_with(what.clone(), e))?
        } else {
            return Err(fail(
                "s3: no tokio runtime: call from within one, or set S3Config::runtime",
            ));
        };
        res.map_err(|e| fail_with(what, e))
    }

    /// Sends a request whose body `feed` writes into `tx` as it is sent, and
    /// answers the response once there is one; `feed` is dropped then, done
    /// or not, as Go's transport stops reading a body once it has answered.
    pub(crate) async fn send_fed<F: Future<Output = ()>>(
        &self,
        req: Request,
        feed: F,
    ) -> Result<Response> {
        let send = self.send(req);
        let mut send = core::pin::pin!(send);
        let mut feed = core::pin::pin!(feed);
        let mut fed = false;
        poll_fn(|cx| {
            if !fed && feed.as_mut().poll(cx).is_ready() {
                fed = true;
            }
            send.as_mut().poll(cx)
        })
        .await
    }

    /// A HEAD of `key`: the response on 200, [`Error::NotExist`] on 404.
    pub(crate) async fn head(&self, key: &str) -> Result<Response> {
        let res = self.send(Request::new(Method::HEAD, key)).await?;
        match res.status() {
            StatusCode::OK => Ok(res),
            StatusCode::NOT_FOUND => Err(Error::NotExist),
            _ => Err(status_error("head", res).await),
        }
    }

    /// Whether `key` is there.
    pub(crate) async fn exists(&self, key: &str) -> Result<bool> {
        match self.head(key).await {
            Ok(_) => Ok(true),
            Err(Error::NotExist) => Ok(false),
            Err(e) => Err(e),
        }
    }

    /// Removes `key` if its ETag is `etag` (any, when `None`); a missing key is
    /// not an error.
    pub(crate) async fn delete(&self, key: &str, etag: Option<&str>) -> Result<()> {
        let mut req = Request::new(Method::DELETE, key);
        if let Some(etag) = etag {
            req = req.header("if-match", etag);
        }
        let res = self.send(req).await?;
        match res.status() {
            StatusCode::OK | StatusCode::NO_CONTENT | StatusCode::NOT_FOUND => Ok(()),
            _ => Err(status_error("delete", res).await),
        }
    }
}

/// A spawned request, aborted when it is dropped, so that dropping an
/// operation cancels it there too.
struct Abort<T>(tokio::task::JoinHandle<T>);

impl<T> Future for Abort<T> {
    type Output = core::result::Result<T, tokio::task::JoinError>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.0).poll(cx)
    }
}

impl<T> Drop for Abort<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// The error a response that is not the one wanted stands for, with the start
/// of what the service said (Go's `statusError`).
pub(crate) async fn status_error(op: &str, res: Response) -> Error {
    let status = res.status();
    let body = read_limited(res, 2048).await.unwrap_or_default();
    let msg = String::from_utf8_lossy(&body);
    let msg = msg.trim();
    if msg.is_empty() {
        fail(format!("s3 {op}: {status}"))
    } else {
        fail(format!("s3 {op}: {status}: {msg}"))
    }
}

/// Up to `limit` bytes of a response's body.
pub(crate) async fn read_limited(mut res: Response, limit: usize) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    while out.len() < limit {
        match res.chunk().await {
            Ok(Some(c)) => out.extend_from_slice(&c[..c.len().min(limit - out.len())]),
            Ok(None) => break,
            Err(e) => return Err(fail_with("s3: read response", e)),
        }
    }
    Ok(out)
}

/// A response header as text, if it is there and is.
pub(crate) fn header<'a>(res: &'a Response, name: &str) -> Option<&'a str> {
    res.headers().get(name).and_then(|v| v.to_str().ok())
}

/// The `Content-Length` a response gives, if it gives one: for a HEAD, the
/// object's size.
pub(crate) fn content_length(res: &Response) -> Option<u64> {
    header(res, "content-length").and_then(|v| v.parse().ok())
}

/// Whether a response carries the object's bytes as they are stored: no
/// `Content-Encoding`, or `identity` (Go's `identityResponse`; nothing here
/// decodes, so there is no "uncompressed" to ask about).
pub(crate) fn identity(res: &Response) -> bool {
    match res.headers().get("content-encoding") {
        None => true,
        Some(v) => v.as_bytes().is_empty() || v.as_bytes().eq_ignore_ascii_case(b"identity"),
    }
}

/// `etag` if it is a strong one, as `"…"` with no space, quote or control
/// byte inside (Go's `strongETag`), or empty.
pub(crate) fn strong_etag(etag: &str) -> String {
    let b = etag.as_bytes();
    if b.len() < 2 || b[0] != b'"' || b[b.len() - 1] != b'"' {
        return String::new();
    }
    if b[1..b.len() - 1]
        .iter()
        .any(|&c| c < 0x21 || c == b'"' || c == 0x7f)
    {
        return String::new();
    }
    etag.to_owned()
}
