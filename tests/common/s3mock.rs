//! An in-process S3 for the S3 tests: a plain HTTP/1.1 server on a thread per
//! connection, path-style, one bucket, in memory.
//!
//! It verifies what the service verifies, on the request as it arrived:
//!
//! - the SigV4 signature of every request, header or presigned, recomputed
//!   from the method, path, query and the signed headers' values as sent
//!   (`content-length` included when it is signed), with the secret of the
//!   access key; `host` must be signed, and so must every `x-amz-*` header the
//!   request carries; a header signature dated more than 15 minutes from the
//!   mock's clock is refused, and so is a presigned URL past its expiry;
//! - a PUT's `x-amz-content-sha256` against the body (unless
//!   `UNSIGNED-PAYLOAD`), and `x-amz-checksum-sha256` against it (unless told
//!   to ignore it, as a service that does not know the header would);
//! - `If-None-Match: *` and `If-Match` on PUT, GET, HEAD and DELETE;
//! - a body sent without `Content-Length` (411).
//!
//! It serves back a stored checksum on `x-amz-checksum-mode: ENABLED`.
//!
//! It serves ListObjectsV2 with pagination (`max-keys`, continuation tokens,
//! delimiters, URL encoding), CopyObject, and UploadPartCopy multipart copies.
//! Every request is logged; a hook may answer one in its stead or hold it.
#![allow(dead_code)]

use std::collections::{BTreeMap, HashMap};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use sha2::Digest as _;

pub const BUCKET: &str = "flob-test";
pub const ACCESS_KEY: &str = "AKIAEXAMPLE";
pub const SECRET_KEY: &str = "secretexample";

#[derive(Clone, Debug)]
pub struct Object {
    pub data: Vec<u8>,
    pub modified: SystemTime,
    /// Lowercase `x-amz-meta-*` names and their values, as S3 keeps them.
    pub meta: BTreeMap<String, String>,
    pub content_type: String,
    pub content_encoding: String,
    /// The `x-amz-checksum-sha256` of the PUT, served back on
    /// `x-amz-checksum-mode: ENABLED`.
    pub checksum: String,
}

/// A request as it arrived.
#[derive(Clone, Debug)]
pub struct Req {
    pub method: String,
    /// The request target as sent: the raw path and query.
    pub target: String,
    /// The path, percent-decoded.
    pub path: String,
    /// The in-bucket key, decoded; empty for the bucket.
    pub key: String,
    pub query: Vec<(String, String)>,
    /// Lowercase names, values as sent.
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
    pub content_length: Option<u64>,
}

impl Req {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, v)| v.as_str())
    }

    pub fn q(&self, name: &str) -> Option<&str> {
        self.query
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, v)| v.as_str())
    }

    /// The access key the request was signed with.
    pub fn access_key(&self) -> Option<String> {
        let cred = match self.q("X-Amz-Credential") {
            Some(c) => c.to_owned(),
            None => {
                let auth = self.header("authorization")?;
                let i = auth.find("Credential=")? + "Credential=".len();
                auth[i..].split(',').next()?.to_owned()
            }
        };
        cred.split('/').next().map(str::to_owned)
    }
}

/// An answer: status, headers, body.
#[derive(Clone, Debug, Default)]
pub struct Resp {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
    /// For HEAD: the length to announce without a body.
    pub head_length: Option<u64>,
}

impl Resp {
    pub fn status(status: u16) -> Resp {
        Resp {
            status,
            ..Resp::default()
        }
    }

    pub fn error(status: u16, code: &str) -> Resp {
        Resp {
            status,
            headers: vec![("content-type".into(), "application/xml".into())],
            body: format!("<Error><Code>{code}</Code><Message>{code}</Message></Error>")
                .into_bytes(),
            head_length: None,
        }
    }

    pub fn xml(body: String) -> Resp {
        Resp {
            status: 200,
            headers: vec![("content-type".into(), "application/xml".into())],
            body: body.into_bytes(),
            head_length: None,
        }
    }
}

/// What a request was answered, for the log.
#[derive(Clone, Debug)]
pub struct Logged {
    pub req: Req,
    pub status: u16,
}

pub type Hook = Box<dyn Fn(&Req) -> Option<Resp> + Send + Sync>;

#[derive(Default)]
pub struct State {
    pub secrets: Mutex<HashMap<String, String>>,
    /// The mock's clock; `None` is the system's.
    pub now: Mutex<Option<SystemTime>>,
    pub ignore_checksum: AtomicBool,
    /// A copy overwrites its destination despite `If-None-Match: *`, as MinIO's
    /// does; AWS S3 and versitygw answer 412.
    pub copy_ignores_if_none_match: AtomicBool,
    pub objects: Mutex<BTreeMap<String, Object>>,
    uploads: Mutex<HashMap<String, BTreeMap<u32, Vec<u8>>>>,
    next_upload: AtomicUsize,
    pub log: Mutex<Vec<Logged>>,
    /// Asked first, after the signature is verified: an answer replaces the
    /// mock's own. It may block, holding that request.
    pub hook: Mutex<Option<Arc<Hook>>>,
    /// The longest page a listing answers (S3's 1000 by default).
    pub max_keys: AtomicUsize,
    /// UNSIGNED-PAYLOAD PUTs of `blob/` keys.
    pub unsigned_puts: AtomicUsize,
}

pub struct MockS3 {
    pub addr: SocketAddr,
    pub state: Arc<State>,
}

impl MockS3 {
    pub fn start() -> MockS3 {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind the mock");
        let addr = listener.local_addr().unwrap();
        let state = Arc::new(State::default());
        state.max_keys.store(1000, Ordering::Relaxed);
        state
            .secrets
            .lock()
            .unwrap()
            .insert(ACCESS_KEY.into(), SECRET_KEY.into());
        let s = state.clone();
        std::thread::spawn(move || {
            for conn in listener.incoming() {
                let Ok(conn) = conn else { continue };
                let s = s.clone();
                std::thread::spawn(move || serve(conn, s));
            }
        });
        MockS3 { addr, state }
    }

    pub fn endpoint(&self) -> String {
        format!("http://{}", self.addr)
    }

    pub fn set_hook(&self, hook: impl Fn(&Req) -> Option<Resp> + Send + Sync + 'static) {
        *self.state.hook.lock().unwrap() = Some(Arc::new(Box::new(hook)));
    }

    pub fn clear_hook(&self) {
        *self.state.hook.lock().unwrap() = None;
    }

    pub fn set_now(&self, t: Option<SystemTime>) {
        *self.state.now.lock().unwrap() = t;
    }

    pub fn has(&self, key: &str) -> bool {
        self.state.objects.lock().unwrap().contains_key(key)
    }

    pub fn get(&self, key: &str) -> Option<Object> {
        self.state.objects.lock().unwrap().get(key).cloned()
    }

    pub fn put(&self, key: &str, o: Object) {
        self.state.objects.lock().unwrap().insert(key.to_owned(), o);
    }

    pub fn remove(&self, key: &str) {
        self.state.objects.lock().unwrap().remove(key);
    }

    pub fn keys(&self) -> Vec<String> {
        self.state.objects.lock().unwrap().keys().cloned().collect()
    }

    pub fn count(&self) -> usize {
        self.state.objects.lock().unwrap().len()
    }

    pub fn count_prefix(&self, prefix: &str) -> usize {
        self.keys().iter().filter(|k| k.starts_with(prefix)).count()
    }

    /// Moves an object's modification time back, as though it had been
    /// written that long ago.
    pub fn age(&self, key: &str, by: Duration) {
        let mut objects = self.state.objects.lock().unwrap();
        let o = objects
            .get_mut(key)
            .unwrap_or_else(|| panic!("no {key} to age"));
        o.modified -= by;
    }

    /// The log since the last call, as `METHOD key`.
    pub fn take_log(&self) -> Vec<Logged> {
        std::mem::take(&mut *self.state.log.lock().unwrap())
    }

    pub fn calls(&self) -> Vec<String> {
        self.take_log()
            .into_iter()
            .map(|l| format!("{} {}", l.req.method, l.req.key))
            .collect()
    }
}

fn now(s: &State) -> SystemTime {
    s.now.lock().unwrap().unwrap_or_else(SystemTime::now)
}

fn serve(conn: TcpStream, s: Arc<State>) {
    let mut w = match conn.try_clone() {
        Ok(w) => w,
        Err(_) => return,
    };
    let mut r = BufReader::new(conn);
    loop {
        let req = match read_request(&mut r) {
            Ok(Some(req)) => req,
            Ok(None) => return,
            Err(resp) => {
                let _ = write_response(&mut w, "PUT", &resp, true);
                return;
            }
        };
        let resp = handle(&s, &req);
        s.log.lock().unwrap().push(Logged {
            req: req.clone(),
            status: resp.status,
        });
        if write_response(&mut w, &req.method, &resp, false).is_err() {
            return;
        }
    }
}

fn read_request(r: &mut BufReader<TcpStream>) -> Result<Option<Req>, Resp> {
    let mut line = String::new();
    match r.read_line(&mut line) {
        Ok(0) | Err(_) => return Ok(None),
        Ok(_) => {}
    }
    let mut parts = line.trim_end().splitn(3, ' ');
    let (method, target) = (
        parts.next().unwrap_or("").to_owned(),
        parts.next().unwrap_or("").to_owned(),
    );
    let mut headers = Vec::new();
    loop {
        let mut h = Vec::new();
        if r.read_until(b'\n', &mut h).map_err(|_| Resp::status(400))? == 0 {
            return Ok(None);
        }
        let h = String::from_utf8_lossy(&h).into_owned();
        let h = h.trim_end_matches(['\r', '\n']);
        if h.is_empty() {
            break;
        }
        let (n, v) = h.split_once(':').ok_or_else(|| Resp::status(400))?;
        // The value as sent, less the optional white space around it.
        headers.push((
            n.to_ascii_lowercase(),
            v.trim_matches([' ', '\t']).to_owned(),
        ));
    }
    let find = |name: &str| {
        headers
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, v)| v.clone())
    };
    let content_length = find("content-length").and_then(|v| v.parse::<u64>().ok());
    if find("transfer-encoding").is_some() {
        return Err(Resp::error(411, "MissingContentLength"));
    }
    let mut body = vec![0; content_length.unwrap_or(0) as usize];
    r.read_exact(&mut body).map_err(|_| Resp::status(400))?;
    let (raw_path, raw_query) = target.split_once('?').unwrap_or((&target, ""));
    let path = unescape(raw_path).ok_or_else(|| Resp::status(400))?;
    let query = raw_query
        .split('&')
        .filter(|p| !p.is_empty())
        .map(|p| {
            let (k, v) = p.split_once('=').unwrap_or((p, ""));
            (
                unescape(k).unwrap_or_default(),
                unescape(v).unwrap_or_default(),
            )
        })
        .collect();
    let key = path
        .strip_prefix(&format!("/{BUCKET}"))
        .map(|k| k.strip_prefix('/').unwrap_or(k).to_owned())
        .unwrap_or_default();
    Ok(Some(Req {
        method,
        target,
        path,
        key,
        query,
        headers,
        body,
        content_length,
    }))
}

fn write_response(
    w: &mut TcpStream,
    method: &str,
    resp: &Resp,
    close: bool,
) -> std::io::Result<()> {
    let mut out = format!("HTTP/1.1 {} X\r\n", resp.status);
    for (n, v) in &resp.headers {
        out.push_str(&format!("{n}: {v}\r\n"));
    }
    let len = if method == "HEAD" {
        resp.head_length.unwrap_or(resp.body.len() as u64)
    } else {
        resp.body.len() as u64
    };
    out.push_str(&format!("content-length: {len}\r\n"));
    if close {
        out.push_str("connection: close\r\n");
    }
    out.push_str("\r\n");
    w.write_all(out.as_bytes())?;
    if method != "HEAD" {
        w.write_all(&resp.body)?;
    }
    w.flush()
}

fn handle(s: &State, req: &Req) -> Resp {
    if !req.path.starts_with(&format!("/{BUCKET}")) {
        return Resp::error(404, "NoSuchBucket");
    }
    if let Err(resp) = verify(s, req) {
        return resp;
    }
    let hook = s.hook.lock().unwrap().clone();
    if let Some(hook) = hook {
        if let Some(resp) = hook(req) {
            return resp;
        }
    }
    if req.q("uploads").is_some() || req.q("uploadId").is_some() {
        return multipart(s, req);
    }
    match req.method.as_str() {
        "GET" if req.q("list-type") == Some("2") => list(s, req),
        "PUT" if req.header("x-amz-copy-source").is_some() => copy(s, req),
        "PUT" => put(s, req),
        "HEAD" | "GET" => get(s, req),
        "DELETE" => {
            let mut objects = s.objects.lock().unwrap();
            if let Some(m) = req.header("if-match") {
                match objects.get(&req.key) {
                    Some(o) if etag(&o.data) == m => {}
                    _ => return Resp::error(412, "PreconditionFailed"),
                }
            }
            objects.remove(&req.key);
            Resp::status(204)
        }
        _ => Resp::error(405, "MethodNotAllowed"),
    }
}

pub fn etag(data: &[u8]) -> String {
    format!("\"{}\"", hex(&sha2::Sha256::digest(data)))
}

fn verify(s: &State, req: &Req) -> Result<(), Resp> {
    let presigned = req.q("X-Amz-Signature").is_some();
    let (signed, scope, date, given) = if presigned {
        let signed: Vec<String> = req
            .q("X-Amz-SignedHeaders")
            .unwrap_or("")
            .split(';')
            .map(str::to_owned)
            .collect();
        let date = req.q("X-Amz-Date").unwrap_or("").to_owned();
        let cred = req.q("X-Amz-Credential").unwrap_or("").to_owned();
        let (_, scope) = cred.split_once('/').unwrap_or(("", ""));
        let t = parse_amz_date(&date)
            .ok_or_else(|| Resp::error(403, "AuthorizationQueryParametersError"))?;
        let expires: u64 = req
            .q("X-Amz-Expires")
            .and_then(|e| e.parse().ok())
            .ok_or_else(|| Resp::error(403, "AuthorizationQueryParametersError"))?;
        if now(s) > t + Duration::from_secs(expires) {
            return Err(Resp::error(403, "AccessDenied: Request has expired"));
        }
        (
            signed,
            scope.to_owned(),
            date,
            req.q("X-Amz-Signature").unwrap().to_owned(),
        )
    } else {
        let Some(auth) = req.header("authorization") else {
            return Err(Resp::error(403, "AccessDenied"));
        };
        let field = |name: &str| -> String {
            auth.split([',', ' '])
                .find_map(|p| p.strip_prefix(name))
                .unwrap_or("")
                .to_owned()
        };
        let cred = field("Credential=");
        let (_, scope) = cred.split_once('/').unwrap_or(("", ""));
        let signed: Vec<String> = field("SignedHeaders=")
            .split(';')
            .map(str::to_owned)
            .collect();
        let date = req.header("x-amz-date").unwrap_or("").to_owned();
        let t =
            parse_amz_date(&date).ok_or_else(|| Resp::error(403, "AccessDenied: no x-amz-date"))?;
        let n = now(s);
        let skew = if n > t {
            n.duration_since(t)
        } else {
            t.duration_since(n)
        }
        .unwrap();
        if skew > Duration::from_secs(15 * 60) {
            return Err(Resp::error(403, "RequestTimeTooSkewed"));
        }
        if !signed.iter().any(|h| h == "x-amz-content-sha256")
            || !signed.iter().any(|h| h == "x-amz-date")
        {
            return Err(Resp::error(
                403,
                "AccessDenied: x-amz-date and x-amz-content-sha256 must be signed",
            ));
        }
        if req.header("x-amz-content-sha256").is_none() {
            return Err(Resp::error(400, "MissingSecurityHeader"));
        }
        (signed, scope.to_owned(), date, field("Signature="))
    };
    if !signed.iter().any(|h| h == "host") {
        return Err(Resp::error(403, "AccessDenied: host is not signed"));
    }
    for (name, _) in &req.headers {
        if name.starts_with("x-amz-") && !signed.contains(name) {
            return Err(Resp::error(
                403,
                &format!(
                    "AccessDenied: There were headers present in the request which were not signed: {name}"
                ),
            ));
        }
    }
    let scope_parts: Vec<&str> = scope.split('/').collect();
    if scope_parts.len() != 4 || !date.starts_with(scope_parts[0]) {
        return Err(Resp::error(403, "AuthorizationHeaderMalformed"));
    }
    let access = req.access_key().unwrap_or_default();
    let Some(secret) = s.secrets.lock().unwrap().get(&access).cloned() else {
        return Err(Resp::error(403, "InvalidAccessKeyId"));
    };
    let mut canonical_headers = String::new();
    for name in &signed {
        let value = match name.as_str() {
            "content-length" => match req.content_length {
                Some(n) => n.to_string(),
                None => {
                    return Err(Resp::error(
                        403,
                        "AccessDenied: content-length is signed but not sent",
                    ));
                }
            },
            _ => {
                let values: Vec<&str> = req
                    .headers
                    .iter()
                    .filter(|(n, _)| n == name)
                    .map(|(_, v)| v.as_str())
                    .collect();
                if values.is_empty() {
                    return Err(Resp::error(
                        403,
                        &format!("AccessDenied: {name} is signed but not sent"),
                    ));
                }
                values.join(",")
            }
        };
        canonical_headers.push_str(&format!(
            "{name}:{}\n",
            value.split_whitespace().collect::<Vec<_>>().join(" ")
        ));
    }
    let mut q: Vec<(String, String)> = req
        .query
        .iter()
        .filter(|(k, _)| k != "X-Amz-Signature")
        .map(|(k, v)| (uri_encode(k, true), uri_encode(v, true)))
        .collect();
    q.sort();
    let query = q
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&");
    let payload = if presigned {
        "UNSIGNED-PAYLOAD".to_owned()
    } else {
        req.header("x-amz-content-sha256").unwrap_or("").to_owned()
    };
    let canonical_request = [
        req.method.as_str(),
        &uri_encode(&req.path, false),
        &query,
        &canonical_headers,
        &signed.join(";"),
        &payload,
    ]
    .join("\n");
    let string_to_sign = [
        "AWS4-HMAC-SHA256",
        &date,
        &scope,
        &hex(&sha2::Sha256::digest(canonical_request.as_bytes())),
    ]
    .join("\n");
    let k = hmac(
        format!("AWS4{secret}").as_bytes(),
        scope_parts[0].as_bytes(),
    );
    let k = hmac(&k, scope_parts[1].as_bytes());
    let k = hmac(&k, scope_parts[2].as_bytes());
    let k = hmac(&k, b"aws4_request");
    if hex(&hmac(&k, string_to_sign.as_bytes())) != given {
        return Err(Resp::error(403, "SignatureDoesNotMatch"));
    }
    Ok(())
}

fn put(s: &State, req: &Req) -> Resp {
    if req.content_length.is_none() {
        return Resp::error(411, "MissingContentLength");
    }
    let presigned = req.q("X-Amz-Signature").is_some();
    let sum = sha2::Sha256::digest(&req.body);
    let payload = req.header("x-amz-content-sha256").unwrap_or(if presigned {
        "UNSIGNED-PAYLOAD"
    } else {
        ""
    });
    if payload == "UNSIGNED-PAYLOAD" {
        if req.key.contains("blob/") {
            s.unsigned_puts.fetch_add(1, Ordering::Relaxed);
        }
    } else if payload != hex(&sum) {
        return Resp::error(400, "XAmzContentSHA256Mismatch");
    }
    if let Some(c) = req.header("x-amz-checksum-sha256") {
        if !s.ignore_checksum.load(Ordering::Relaxed) && c != base64(&sum) {
            return Resp::error(400, "BadDigest");
        }
    }
    let meta = meta_of(req);
    let mut objects = s.objects.lock().unwrap();
    if req.header("if-none-match") == Some("*") && objects.contains_key(&req.key) {
        return Resp::error(412, "PreconditionFailed");
    }
    if let Some(m) = req.header("if-match") {
        match objects.get(&req.key) {
            Some(o) if etag(&o.data) == m => {}
            _ => return Resp::error(412, "PreconditionFailed"),
        }
    }
    objects.insert(
        req.key.clone(),
        Object {
            data: req.body.clone(),
            modified: now(s),
            meta,
            content_type: req.header("content-type").unwrap_or("").to_owned(),
            content_encoding: req.header("content-encoding").unwrap_or("").to_owned(),
            checksum: if s.ignore_checksum.load(Ordering::Relaxed) {
                String::new()
            } else {
                req.header("x-amz-checksum-sha256").unwrap_or("").to_owned()
            },
        },
    );
    Resp {
        status: 200,
        headers: vec![("etag".into(), etag(&req.body))],
        ..Resp::default()
    }
}

fn meta_of(req: &Req) -> BTreeMap<String, String> {
    req.headers
        .iter()
        .filter(|(n, _)| n.starts_with("x-amz-meta-"))
        .cloned()
        .collect()
}

fn copy_source(req: &Req) -> Option<String> {
    let src = unescape(req.header("x-amz-copy-source")?)?;
    Some(src.strip_prefix(&format!("/{BUCKET}/"))?.to_owned())
}

fn copy(s: &State, req: &Req) -> Resp {
    let Some(src) = copy_source(req) else {
        return Resp::error(400, "InvalidArgument");
    };
    let mut objects = s.objects.lock().unwrap();
    let Some(mut o) = objects.get(&src).cloned() else {
        return Resp::error(404, "NoSuchKey");
    };
    if req.header("if-none-match") == Some("*")
        && objects.contains_key(&req.key)
        && !s.copy_ignores_if_none_match.load(Ordering::Relaxed)
    {
        return Resp::error(412, "PreconditionFailed");
    }
    // The source's metadata, or with REPLACE the request's.
    if req.header("x-amz-metadata-directive") == Some("REPLACE") {
        o.meta = meta_of(req);
        o.content_type = req.header("content-type").unwrap_or("").to_owned();
        o.content_encoding = req.header("content-encoding").unwrap_or("").to_owned();
    }
    let e = etag(&o.data);
    objects.insert(
        req.key.clone(),
        Object {
            modified: now(s),
            ..o
        },
    );
    Resp::xml(format!(
        "<CopyObjectResult><ETag>{}</ETag></CopyObjectResult>",
        e.replace('"', "&quot;")
    ))
}

fn get(s: &State, req: &Req) -> Resp {
    let Some(o) = s.objects.lock().unwrap().get(&req.key).cloned() else {
        return Resp::error(404, "NoSuchKey");
    };
    let tag = etag(&o.data);
    if let Some(m) = req.header("if-match") {
        if m != tag {
            return Resp::error(412, "PreconditionFailed");
        }
    }
    let mut headers: Vec<(String, String)> = o.meta.clone().into_iter().collect();
    headers.push(("etag".into(), tag));
    headers.push((
        "content-type".into(),
        if o.content_type.is_empty() {
            "application/octet-stream".into()
        } else {
            o.content_type.clone()
        },
    ));
    if !o.content_encoding.is_empty() {
        headers.push(("content-encoding".into(), o.content_encoding.clone()));
    }
    if !o.checksum.is_empty() && req.header("x-amz-checksum-mode") == Some("ENABLED") {
        headers.push(("x-amz-checksum-sha256".into(), o.checksum.clone()));
    }
    headers.push(("last-modified".into(), http_date(o.modified)));
    headers.push(("accept-ranges".into(), "bytes".into()));
    let size = o.data.len() as u64;
    if let Some(range) = req.header("range").and_then(|r| r.strip_prefix("bytes=")) {
        let (a, b) = range.split_once('-').unwrap_or((range, ""));
        let start: u64 = a.parse().unwrap_or(0);
        let end: u64 = b
            .parse()
            .unwrap_or(size.saturating_sub(1))
            .min(size.saturating_sub(1));
        if start >= size || start > end {
            return Resp::error(416, "InvalidRange");
        }
        headers.push((
            "content-range".into(),
            format!("bytes {start}-{end}/{size}"),
        ));
        return Resp {
            status: 206,
            headers,
            body: o.data[start as usize..=end as usize].to_vec(),
            head_length: Some(end - start + 1),
        };
    }
    Resp {
        status: 200,
        headers,
        body: if req.method == "HEAD" {
            Vec::new()
        } else {
            o.data
        },
        head_length: Some(size),
    }
}

fn list(s: &State, req: &Req) -> Resp {
    let prefix = req.q("prefix").unwrap_or("").to_owned();
    let delimiter = req.q("delimiter").unwrap_or("").to_owned();
    let token = req.q("continuation-token").unwrap_or("").to_owned();
    let max = req
        .q("max-keys")
        .and_then(|m| m.parse().ok())
        .unwrap_or_else(|| s.max_keys.load(Ordering::Relaxed));
    let url = req.q("encoding-type") == Some("url");
    let objects = s.objects.lock().unwrap();
    let mut keys: Vec<(String, bool)> = Vec::new();
    for key in objects.keys() {
        let Some(rest) = key.strip_prefix(&prefix) else {
            continue;
        };
        let mut entry = (key.clone(), false);
        if !delimiter.is_empty() {
            if let Some(i) = rest.find(&delimiter) {
                entry = (format!("{prefix}{}", &rest[..i + delimiter.len()]), true);
            }
        }
        if entry.0 > token && keys.last() != Some(&entry) {
            keys.push(entry);
        }
    }
    let truncated = keys.len() > max;
    keys.truncate(max);
    let mut body = String::from(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">",
    );
    body.push_str(&format!(
        "<Name>{BUCKET}</Name><Prefix>{}</Prefix><KeyCount>{}</KeyCount><MaxKeys>{max}</MaxKeys>",
        xml_escape(&prefix),
        keys.len()
    ));
    if url {
        body.push_str("<EncodingType>url</EncodingType>");
    }
    body.push_str(&format!("<IsTruncated>{truncated}</IsTruncated>"));
    if truncated {
        body.push_str(&format!(
            "<NextContinuationToken>{}</NextContinuationToken>",
            xml_escape(&keys.last().unwrap().0)
        ));
    }
    let name = |k: &str| {
        if url {
            uri_encode(k, true)
        } else {
            xml_escape(k)
        }
    };
    for (key, common) in &keys {
        if *common {
            body.push_str(&format!(
                "<CommonPrefixes><Prefix>{}</Prefix></CommonPrefixes>",
                name(key)
            ));
        } else {
            let o = &objects[key];
            body.push_str(&format!(
                "<Contents><Key>{}</Key><LastModified>{}</LastModified><ETag>{}</ETag><Size>{}</Size><StorageClass>STANDARD</StorageClass></Contents>",
                name(key),
                rfc3339_millis(o.modified),
                xml_escape(&etag(&o.data)),
                o.data.len()
            ));
        }
    }
    body.push_str("</ListBucketResult>");
    Resp::xml(body)
}

fn multipart(s: &State, req: &Req) -> Resp {
    match (req.method.as_str(), req.q("uploadId")) {
        ("POST", None) => {
            let id = format!("upload-{}", s.next_upload.fetch_add(1, Ordering::Relaxed));
            s.uploads
                .lock()
                .unwrap()
                .insert(id.clone(), BTreeMap::new());
            Resp::xml(format!(
                "<InitiateMultipartUploadResult><Bucket>{BUCKET}</Bucket><Key>{}</Key><UploadId>{id}</UploadId></InitiateMultipartUploadResult>",
                xml_escape(&req.key)
            ))
        }
        ("PUT", Some(id)) => {
            let n: u32 = req
                .q("partNumber")
                .and_then(|n| n.parse().ok())
                .unwrap_or(0);
            let Some(src) = copy_source(req) else {
                return Resp::error(400, "only UploadPartCopy here");
            };
            let Some(o) = s.objects.lock().unwrap().get(&src).cloned() else {
                return Resp::error(404, "NoSuchKey");
            };
            let range = req
                .header("x-amz-copy-source-range")
                .and_then(|r| r.strip_prefix("bytes="));
            let (a, b) = range.and_then(|r| r.split_once('-')).unwrap_or(("0", ""));
            let a: usize = a.parse().unwrap_or(0);
            let b: usize = b.parse().unwrap_or(o.data.len() - 1);
            let part = o.data[a..=b].to_vec();
            let e = etag(&part);
            let mut uploads = s.uploads.lock().unwrap();
            let Some(u) = uploads.get_mut(id) else {
                return Resp::error(404, "NoSuchUpload");
            };
            u.insert(n, part);
            Resp::xml(format!(
                "<CopyPartResult><ETag>{}</ETag></CopyPartResult>",
                xml_escape(&e)
            ))
        }
        ("POST", Some(id)) => {
            let Some(parts) = s.uploads.lock().unwrap().remove(id) else {
                return Resp::error(404, "NoSuchUpload");
            };
            let body = String::from_utf8_lossy(&req.body);
            let mut data = Vec::new();
            for (i, chunk) in body.split("<PartNumber>").skip(1).enumerate() {
                let n: u32 = chunk.split('<').next().unwrap_or("").parse().unwrap_or(0);
                let Some(p) = parts.get(&n) else {
                    return Resp::error(400, "InvalidPart");
                };
                if n as usize != i + 1 {
                    return Resp::error(400, "InvalidPartOrder");
                }
                data.extend_from_slice(p);
            }
            let e = etag(&data);
            s.objects.lock().unwrap().insert(
                req.key.clone(),
                Object {
                    data,
                    modified: now(s),
                    meta: BTreeMap::new(),
                    content_type: String::new(),
                    content_encoding: String::new(),
                    checksum: String::new(),
                },
            );
            Resp::xml(format!(
                "<CompleteMultipartUploadResult><Key>{}</Key><ETag>{}</ETag></CompleteMultipartUploadResult>",
                xml_escape(&req.key),
                xml_escape(&e)
            ))
        }
        ("DELETE", Some(id)) => {
            s.uploads.lock().unwrap().remove(id);
            Resp::status(204)
        }
        _ => Resp::error(400, "InvalidRequest"),
    }
}

pub fn hex(b: &[u8]) -> String {
    b.iter().map(|b| format!("{b:02x}")).collect()
}

pub fn hmac(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut k = [0u8; 64];
    if key.len() > 64 {
        k[..32].copy_from_slice(&sha2::Sha256::digest(key));
    } else {
        k[..key.len()].copy_from_slice(key);
    }
    let mut inner = sha2::Sha256::new();
    inner.update(k.map(|b| b ^ 0x36));
    inner.update(data);
    let mut outer = sha2::Sha256::new();
    outer.update(k.map(|b| b ^ 0x5c));
    outer.update(inner.finalize());
    outer.finalize().to_vec()
}

pub fn base64(b: &[u8]) -> String {
    const A: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut s = String::new();
    for c in b.chunks(3) {
        let n = (u32::from(c[0]) << 16)
            | (u32::from(*c.get(1).unwrap_or(&0)) << 8)
            | u32::from(*c.get(2).unwrap_or(&0));
        s.push(A[(n >> 18) as usize & 63] as char);
        s.push(A[(n >> 12) as usize & 63] as char);
        s.push(if c.len() > 1 {
            A[(n >> 6) as usize & 63] as char
        } else {
            '='
        });
        s.push(if c.len() > 2 {
            A[n as usize & 63] as char
        } else {
            '='
        });
    }
    s
}

pub fn uri_encode(s: &str, encode_slash: bool) -> String {
    let mut out = String::new();
    for &c in s.as_bytes() {
        match c {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(c as char)
            }
            b'/' if !encode_slash => out.push('/'),
            _ => out.push_str(&format!("%{c:02X}")),
        }
    }
    out
}

pub fn unescape(s: &str) -> Option<String> {
    let b = s.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' {
            let h = std::str::from_utf8(b.get(i + 1..i + 3)?).ok()?;
            out.push(u8::from_str_radix(h, 16).ok()?);
            i += 3;
        } else {
            out.push(b[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

fn xml_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

fn civil(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let y = yoe + era * 400;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

fn days(y: i64, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let m = i64::from(m);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + i64::from(d) - 1;
    era * 146_097 + yoe * 365 + yoe / 4 - yoe / 100 + doy - 719_468
}

fn split(t: SystemTime) -> (i64, u32, u32, i64, i64, i64, u32) {
    let d = t.duration_since(UNIX_EPOCH).unwrap();
    let s = d.as_secs() as i64;
    let (y, m, dd) = civil(s / 86400);
    let r = s % 86400;
    (y, m, dd, r / 3600, r / 60 % 60, r % 60, d.subsec_millis())
}

pub fn http_date(t: SystemTime) -> String {
    const WD: [&str; 7] = ["Thu", "Fri", "Sat", "Sun", "Mon", "Tue", "Wed"];
    const MON: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    let (y, m, d, hh, mm, ss, _) = split(t);
    let wd = WD[(t.duration_since(UNIX_EPOCH).unwrap().as_secs() / 86400 % 7) as usize];
    format!(
        "{wd}, {d:02} {} {y:04} {hh:02}:{mm:02}:{ss:02} GMT",
        MON[m as usize - 1]
    )
}

pub fn rfc3339_millis(t: SystemTime) -> String {
    let (y, m, d, hh, mm, ss, ms) = split(t);
    format!("{y:04}-{m:02}-{d:02}T{hh:02}:{mm:02}:{ss:02}.{ms:03}Z")
}

pub fn parse_amz_date(s: &str) -> Option<SystemTime> {
    let b = s.as_bytes();
    if b.len() != 16 || b[8] != b'T' || b[15] != b'Z' {
        return None;
    }
    let n = |r: std::ops::Range<usize>| s.get(r)?.parse::<i64>().ok();
    let secs = days(n(0..4)?, n(4..6)? as u32, n(6..8)? as u32) * 86400
        + n(9..11)? * 3600
        + n(11..13)? * 60
        + n(13..15)?;
    Some(UNIX_EPOCH + Duration::from_secs(secs as u64))
}

// --- What the tests of the S3 backend share.

/// The tokio runtime the tests' requests run on.
pub fn runtime() -> &'static tokio::runtime::Runtime {
    static RT: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RT.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .expect("a tokio runtime")
    })
}

/// A plain HTTP client for presigned URLs, as a browser would send them.
pub fn http() -> reqwest::Client {
    static PROVIDER: std::sync::Once = std::sync::Once::new();
    PROVIDER.call_once(|| {
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("an HTTP client")
}

/// Runs `f` on the tests' runtime.
pub fn block_on<F: core::future::Future>(f: F) -> F::Output {
    runtime().block_on(f)
}

impl MockS3 {
    /// The configuration of a pool in the mock's bucket under `prefix`.
    pub fn config(&self, prefix: &str) -> flob::S3Config {
        flob::S3Config {
            endpoint: self.endpoint(),
            bucket: BUCKET.into(),
            prefix: prefix.into(),
            path_style: true,
            credentials: Some(Arc::new(flob::Credentials {
                access_key_id: ACCESS_KEY.into(),
                secret_access_key: SECRET_KEY.into(),
                ..flob::Credentials::default()
            })),
            ..flob::S3Config::default()
        }
    }

    pub fn stores(&self, prefix: &str) -> flob::S3Stores {
        flob::S3Stores::new(self.config(prefix)).expect("S3 stores")
    }

    /// Requests whose key starts with `prefix`, as `METHOD key` less the
    /// prefix; the log is taken.
    pub fn calls_under(&self, prefix: &str) -> Vec<String> {
        self.take_log()
            .into_iter()
            .map(|l| {
                let key = l
                    .req
                    .key
                    .strip_prefix(prefix)
                    .unwrap_or(&l.req.key)
                    .to_owned();
                format!("{} {key}", l.req.method)
            })
            .collect()
    }
}

/// Reads the whole of `r`.
pub async fn read_all<R: flob::AsyncRead + Unpin + ?Sized>(r: &mut R) -> std::io::Result<Vec<u8>> {
    let mut out = Vec::new();
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        let n = core::future::poll_fn(|cx| core::pin::Pin::new(&mut *r).poll_read(cx, &mut buf))
            .await?;
        if n == 0 {
            return Ok(out);
        }
        out.extend_from_slice(&buf[..n]);
    }
}

/// The blob `d` of `s`, read whole.
pub async fn read_blob(s: &dyn flob::Store, d: &flob::Digest) -> flob::Result<Vec<u8>> {
    let (mut r, _) = s.open(d).await?;
    Ok(read_all(&mut r).await?)
}

/// The next item of a stream.
pub async fn next<S: flob::Stream + Unpin + ?Sized>(s: &mut S) -> Option<S::Item> {
    core::future::poll_fn(|cx| core::pin::Pin::new(&mut *s).poll_next(cx)).await
}

/// Everything a stream yields, failing on an error.
pub async fn collect<T, S: flob::Stream<Item = flob::Result<T>> + Unpin + ?Sized>(
    s: &mut S,
) -> Vec<T> {
    let mut out = Vec::new();
    while let Some(v) = next(s).await {
        out.push(v.expect("stream item"));
    }
    out
}

/// The real service of `FLOB_TEST_S3` (`http://<key>:<secret>@<host:port>/<bucket>`),
/// path-style: `None`, and the test skipped, when it is not set; a failure
/// instead when `FLOB_REQUIRE_S3` is set, as CI's service job sets it.
pub fn service_config(prefix: &str) -> Option<flob::S3Config> {
    let Some(raw) = std::env::var("FLOB_TEST_S3").ok().filter(|s| !s.is_empty()) else {
        assert!(
            std::env::var_os("FLOB_REQUIRE_S3").is_none(),
            "FLOB_REQUIRE_S3 is set and FLOB_TEST_S3 is not: no service to test on"
        );
        return None;
    };
    let u = reqwest::Url::parse(&raw).expect("FLOB_TEST_S3 is a URL");
    let endpoint = format!(
        "{}://{}{}",
        u.scheme(),
        u.host_str().expect("FLOB_TEST_S3 has a host"),
        u.port().map(|p| format!(":{p}")).unwrap_or_default()
    );
    let key = unescape(u.username()).expect("a key");
    let secret = unescape(u.password().expect("FLOB_TEST_S3 has a secret")).expect("a secret");
    Some(flob::S3Config {
        endpoint,
        bucket: u.path().trim_matches('/').to_owned(),
        prefix: prefix.to_owned(),
        path_style: true,
        credentials: Some(Arc::new(flob::Credentials {
            access_key_id: key,
            secret_access_key: secret,
            ..flob::Credentials::default()
        })),
        ..flob::S3Config::default()
    })
}

/// A prefix no other run uses: `<tag>-<pid>-<nanos>/`.
pub fn fresh_prefix(tag: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("{tag}-{}-{nanos}/", std::process::id())
}

/// Reports a skipped service test.
pub fn skip(test: &str) {
    eprintln!("FLOB_TEST_S3 is not set: {test} is skipped");
}
