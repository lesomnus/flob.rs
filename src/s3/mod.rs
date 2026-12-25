//! The S3 backend: Go flob's `S3Stores`, on the same bucket layout and the
//! same requests, so a Go server and a Rust server can serve one bucket.
//!
//! ```text
//! <prefix>blob/<algo>/<hex>             the one shared copy of each blob
//! <prefix>refs/<segment>/<algo>/<hex>   one namespace's reference (empty body;
//!                                       labels and size in x-amz-meta-*)
//! <prefix>up/<segment>/<algo>/<hex>     a client's upload for one namespace, until
//!                                       it is taken
//! <prefix>trash/<algo>/<hex>            a blob a reclaim has put aside
//! <prefix>probe/checksum                the checksum probe's object, for a moment
//! ```
//!
//! Every visibility decision reads the namespace's `refs/` marker; `blob/`'s
//! presence alone never makes a blob visible. Requests are signed with SigV4
//! here, without the AWS SDK.

mod client;
mod list;
mod reader;
mod reclaim;
mod sigv4;
mod spool;
mod time;
mod xml;

use core::future::poll_fn;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures_channel::mpsc;
use reqwest::{Method, Response, StatusCode};

use crate::io::{next, read};
use crate::{
    AddMeta, Algorithm, BlobReader, BoxFuture, BoxStream, Digest, Error, Hasher, Info, Labels,
    Linker, Meta, NamespaceUploader, Namespacer, PoolLinker, PresignChecker, PresignedUpload,
    Presigner, ReclaimError, Reclaimer, Result, Source, Store, Stores, SystemTime, UploadPresigner,
    Walker, canonical_label_key, innermost, loader, namespace_id, namespace_segment,
};

use client::{Body, Request, content_length, fail, fail_with, header, identity, status_error};
use list::{FilterMap, Lister};
pub use sigv4::{Clock, Credentials, CredentialsError, CredentialsFn, CredentialsProvider};
use sigv4::{Signer, UNSIGNED_PAYLOAD, base64};
use spool::Spool;

/// The reserved metadata entry that holds a reference's blob size.
const META_SIZE: &str = "Flob-Size";
/// The canonical form of the user metadata headers' prefix.
const META_PREFIX: &str = "X-Amz-Meta-";

/// The largest object one PUT stores, on AWS S3 and MinIO alike.
const PUT_LIMIT: u64 = 5 << 30;

/// How much of a blob passes at once between the caller's reader and the
/// request body.
const CHUNK: usize = 256 * 1024;

/// Whether [`Store::add`] streams a blob straight to the bucket instead of
/// spooling it first, and whether [`UploadPresigner::presign_add`] and
/// [`NamespaceUploader::presign_upload`] issue URLs (Go's `S3DirectAdd`).
///
/// Only an add given a sha256 digest and a size above zero can stream: the
/// body is sent as `UNSIGNED-PAYLOAD` with the digest in
/// `x-amz-checksum-sha256`, and the service, not the spool, refuses bytes that
/// do not match. A service that ignores that header would store them, which is
/// why the default asks the service first.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum S3DirectAdd {
    /// Checks, on the first add that could stream or the first presigned
    /// upload, that the service refuses a PUT whose `x-amz-checksum-sha256` is
    /// wrong with 400 and stores one whose checksum is right. Others wait for
    /// the answer, 30 seconds at most. A service that passed is not asked
    /// again. One that did not is, at most once a minute or when
    /// [`PresignChecker::check_presign`] asks, and one that gave no answer is by
    /// the next that needs it; until then adds spool.
    #[default]
    Probe,
    /// Streams, and presigns uploads, without checking the service.
    Always,
    /// Always spools, and never presigns an upload.
    Never,
}

/// How an [`S3Stores`] reaches its bucket (Go's `S3Config`). Build it with
/// `..S3Config::default()`.
#[derive(Clone, Default)]
pub struct S3Config {
    /// The service's base URL, as `https://s3.us-east-1.amazonaws.com` or
    /// `http://127.0.0.1:9000`; a bare `host:port` is taken as HTTPS. Empty is
    /// `https://s3.<region>.amazonaws.com`. Only the scheme and the host are
    /// used.
    pub endpoint: String,
    /// The region signatures are scoped to. Empty is `us-east-1`.
    pub region: String,
    /// The bucket every store lives in. Required.
    pub bucket: String,
    /// A key prefix within the bucket, so several pools share one bucket; a
    /// trailing `/` is added if missing.
    pub prefix: String,
    /// Path-style addressing (`host/bucket/key`) instead of virtual-hosted
    /// (`bucket.host/key`). MinIO and most S3-compatible services need it.
    pub path_style: bool,
    /// The base URL clients reach the service at, which presigned URLs are
    /// built from, when it is not `endpoint` (a public host or a CDN). Empty
    /// is `endpoint`.
    pub public_endpoint: String,
    /// The credentials requests are signed with, asked for before each
    /// signature. A fixed set is a [`Credentials`]; a set replaced while
    /// running a [`CredentialsFn`]. `None` signs with empty credentials.
    pub credentials: Option<Arc<dyn CredentialsProvider>>,
    /// Where an add that cannot stream writes the blob before it uploads it.
    /// `None` is [`std::env::temp_dir`].
    ///
    /// Every blob being added this way is a whole file there at once, so it
    /// has to hold the largest of them times however many are added at once.
    /// On a memory-backed file system (a tmpfs `/tmp`, a Kubernetes
    /// `emptyDir` with `medium: Memory`) that is memory: point it at a disk.
    pub spool_dir: Option<PathBuf>,
    /// Whether an add may skip the spool; see [`S3DirectAdd`].
    pub direct_add: S3DirectAdd,
    /// The tokio runtime requests run on when the caller is not on one.
    ///
    /// The HTTP client (reqwest) runs its connections on tokio. A caller
    /// already on a tokio runtime needs nothing; one on another executor
    /// (smol, `futures::executor`) keeps a multi-threaded tokio runtime and
    /// gives its handle here, and each request is spawned onto it. Without
    /// either, a request fails.
    pub runtime: Option<tokio::runtime::Handle>,
    /// The clock signatures are dated by and a reclaim measures its grace
    /// against. `None` is the system clock. A service refuses a signature
    /// dated far from its own clock (AWS S3 and MinIO: 15 minutes).
    pub clock: Option<Clock>,
    /// The largest object one CopyObject copies, when a reclaim puts a blob
    /// aside or back; a larger one is copied in parts of `copy_part`. Zero is
    /// 5 GiB, S3's limit.
    pub copy_limit: u64,
    /// The part a larger object is copied in. Zero is 1 GiB.
    pub copy_part: u64,
}

/// How long a service that was found not to check `x-amz-checksum-sha256` is
/// taken at its word before it is asked again, and how long one ask may take.
const PROBE_AGAIN: Duration = Duration::from_secs(60);
const PROBE_TIMEOUT: Duration = Duration::from_secs(30);
const PROBE_BODY: &[u8] = b"flob checksum probe";

/// What the service answered the checksum probe.
enum Answer {
    Checks,
    /// It was not shown to check, and why.
    Refused(String),
    /// It gave no answer.
    Nothing(Arc<Error>),
}

/// What the checksum probe has found (Go's `checksumProbe`).
#[derive(Default)]
struct Probe {
    /// The last answer. [`Answer::Checks`] stands; a refusal is asked again
    /// after [`PROBE_AGAIN`], as a right that was missing may be given.
    last: Option<Answer>,
    asked: Option<SystemTime>,
    /// How many times the service was asked.
    asks: u64,
    /// The service stored a body its checksum did not match. It stands
    /// whatever a probe says: one that passed is what let that body be sent.
    stored: bool,
}

impl Probe {
    fn answer(&self) -> Result<()> {
        if self.stored {
            return Err(Error::PresignUnavailable(
                "the service stored a blob that does not match its x-amz-checksum-sha256".into(),
            ));
        }
        match &self.last {
            Some(Answer::Checks) => Ok(()),
            Some(Answer::Refused(why)) => Err(Error::PresignUnavailable(why.clone())),
            Some(Answer::Nothing(e)) => Err(Error::other(e.clone())),
            None => Err(fail("s3 probe checksum: not asked")),
        }
    }
}

/// One pool's connection to its bucket.
pub(crate) struct Inner {
    http: reqwest::Client,
    signer: Signer,
    scheme: String,
    host: String,
    pub_scheme: String,
    pub_host: String,
    bucket: String,
    prefix: String,
    path_style: bool,
    spool_dir: Option<PathBuf>,
    direct_add: S3DirectAdd,
    probe: Mutex<Probe>,
    /// Held by the one caller that is asking the service (see `probe`).
    asking: tokio::sync::Mutex<()>,
    runtime: Option<tokio::runtime::Handle>,
    copy_limit: u64,
    copy_part: u64,
}

/// A pool in one S3 bucket (Go's `S3Stores`): the bucket layout, the requests
/// and the reclaim of Go flob's S3 backend.
///
/// It implements [`Namespacer`], [`Reclaimer`] and [`PresignChecker`]; its
/// stores implement [`Linker`], [`PoolLinker`], [`Presigner`],
/// [`UploadPresigner`], [`NamespaceUploader`] and [`Walker`]. Making one sends
/// nothing. A clone is the same pool. Requests run on tokio: see
/// [`S3Config::runtime`].
#[derive(Clone)]
pub struct S3Stores {
    inner: Arc<Inner>,
}

/// One namespace of an [`S3Stores`] (Go's `S3Store`).
#[derive(Clone)]
pub struct S3Store {
    inner: Arc<Inner>,
    id: String,
}

impl core::fmt::Debug for S3Stores {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("S3Stores")
            .field("host", &self.inner.host)
            .field("bucket", &self.inner.bucket)
            .field("prefix", &self.inner.prefix)
            .finish_non_exhaustive()
    }
}

impl core::fmt::Debug for S3Store {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("S3Store")
            .field("bucket", &self.inner.bucket)
            .field("prefix", &self.inner.prefix)
            .field("id", &self.id)
            .finish()
    }
}

/// `scheme` and `host[:port]` of an endpoint, a bare `host:port` taken as
/// HTTPS (Go's `parseEndpoint`).
fn parse_endpoint(s: &str) -> Result<(String, String)> {
    let parsed = match reqwest::Url::parse(s) {
        Ok(u) if u.host_str().is_some_and(|h| !h.is_empty()) => u,
        _ => reqwest::Url::parse(&format!("https://{s}"))
            .map_err(|e| fail_with(format!("s3: parse endpoint {s:?}"), e))?,
    };
    let host = parsed
        .host_str()
        .filter(|h| !h.is_empty())
        .ok_or_else(|| fail(format!("s3: endpoint {s:?} has no host")))?;
    let host = match parsed.port() {
        Some(p) => format!("{host}:{p}"),
        None => host.to_owned(),
    };
    Ok((parsed.scheme().to_owned(), host))
}

/// rustls on ring, with the platform's verifier.
fn tls() -> Result<rustls::ClientConfig> {
    // rustls deprecates ring's provider for having no post-quantum key
    // exchange (Go's crypto/tls offers X25519MLKEM768); aws-lc-rs has one, at
    // the cost of building a C library. The key exchange is X25519 or ECDHE.
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let verifier = rustls_platform_verifier::Verifier::new(provider.clone())
        .map_err(|e| fail_with("s3: TLS verifier", e))?;
    Ok(rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| fail_with("s3: TLS", e))?
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(verifier))
        .with_no_client_auth())
}

impl S3Stores {
    /// A pool on the bucket `config` names (Go's `NewS3Stores`). Fails when
    /// the bucket is missing, an endpoint does not parse, or the prefix has a
    /// `.` or `..` segment (a URL would not keep it).
    pub fn new(config: S3Config) -> Result<S3Stores> {
        if config.bucket.is_empty() {
            return Err(fail("s3: bucket is required"));
        }
        let region = if config.region.is_empty() {
            "us-east-1".to_owned()
        } else {
            config.region
        };
        let (scheme, host) = if config.endpoint.is_empty() {
            ("https".to_owned(), format!("s3.{region}.amazonaws.com"))
        } else {
            parse_endpoint(&config.endpoint)?
        };
        let (pub_scheme, pub_host) = if config.public_endpoint.is_empty() {
            (scheme.clone(), host.clone())
        } else {
            parse_endpoint(&config.public_endpoint)?
        };
        let mut prefix = config.prefix;
        if !prefix.is_empty() && !prefix.ends_with('/') {
            prefix.push('/');
        }
        if prefix.split('/').any(|s| s == "." || s == "..") {
            return Err(fail(format!(
                "s3: prefix {prefix:?} has a dot segment, which a URL does not keep"
            )));
        }
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .tls_backend_preconfigured(tls()?)
            .build()
            .map_err(|e| fail_with("s3: HTTP client", e))?;
        let clock = config
            .clock
            .unwrap_or_else(|| Arc::new(std::time::SystemTime::now));
        Ok(S3Stores {
            inner: Arc::new(Inner {
                http,
                signer: Signer {
                    creds: config.credentials,
                    region,
                    clock,
                },
                scheme,
                host,
                pub_scheme,
                pub_host,
                bucket: config.bucket,
                prefix,
                path_style: config.path_style,
                spool_dir: config.spool_dir,
                direct_add: config.direct_add,
                probe: Mutex::new(Probe::default()),
                asking: tokio::sync::Mutex::new(()),
                runtime: config.runtime,
                copy_limit: if config.copy_limit == 0 {
                    5 << 30
                } else {
                    config.copy_limit
                },
                copy_part: if config.copy_part == 0 {
                    1 << 30
                } else {
                    config.copy_part
                },
            }),
        })
    }

    /// The store of namespace `id`, as its own type.
    pub fn s3_store(&self, id: &str) -> S3Store {
        S3Store {
            inner: self.inner.clone(),
            id: id.to_owned(),
        }
    }

    /// The bucket.
    pub fn bucket(&self) -> &str {
        &self.inner.bucket
    }

    /// The key prefix, with its trailing `/`, or empty.
    pub fn prefix(&self) -> &str {
        &self.inner.prefix
    }
}

impl S3Store {
    /// The namespace ID.
    pub fn id(&self) -> &str {
        &self.id
    }
}

impl Inner {
    fn blob_key(&self, d: &Digest) -> String {
        format!("{}blob/{}/{}", self.prefix, d.algorithm(), d.encoded())
    }

    fn trash_key(&self, d: &Digest) -> String {
        format!("{}trash/{}/{}", self.prefix, d.algorithm(), d.encoded())
    }

    fn ref_prefix(&self, id: &str) -> String {
        format!("{}refs/{}/", self.prefix, namespace_segment(id))
    }

    fn ref_key(&self, d: &Digest, id: &str) -> String {
        format!("{}{}/{}", self.ref_prefix(id), d.algorithm(), d.encoded())
    }

    fn upload_prefix(&self, id: &str) -> String {
        format!("{}up/{}/", self.prefix, namespace_segment(id))
    }

    /// Where a client's upload of `d` for the store `id` goes.
    fn upload_key(&self, d: &Digest, id: &str) -> String {
        format!(
            "{}{}/{}",
            self.upload_prefix(id),
            d.algorithm(),
            d.encoded()
        )
    }

    fn probe_key(&self) -> String {
        format!("{}probe/checksum", self.prefix)
    }

    /// A HEAD of `d`'s bytes, and the key they are under: `blob/`, or `trash/`
    /// while a reclaim has put them aside, which a reference written as the
    /// reclaim ran still reads.
    async fn head_blob(&self, d: &Digest) -> Result<(String, Response)> {
        let key = self.blob_key(d);
        match self.head(&key).await {
            Err(Error::NotExist) => {}
            other => return other.map(|r| (key, r)),
        }
        let key = self.trash_key(d);
        self.head(&key).await.map(|r| (key, r))
    }

    /// The reference marker's PUT: labels as `x-amz-meta-*`, the size in the
    /// reserved entry, an empty body; conditional when `create_only`.
    fn ref_request(
        &self,
        d: &Digest,
        id: &str,
        labels: &Labels,
        size: u64,
        create_only: bool,
    ) -> Request {
        let mut req = Request::new(Method::PUT, self.ref_key(d, id))
            .body(Body::Bytes(Vec::new()), sigv4::EMPTY_PAYLOAD_HASH);
        if create_only {
            req = req.header("if-none-match", "*");
        }
        for (key, values) in labels.iter() {
            if key.is_empty() {
                continue;
            }
            // Go's `Header.Set` on `X-Amz-Meta-<key>`: one header per key,
            // canonicalized, so keys differing in case are one header and the
            // last one set wins (Go's map order; here, the labels' order).
            req = req.header(
                &format!("x-amz-meta-{}", key.to_ascii_lowercase()),
                values.join(","),
            );
        }
        req.header("x-amz-meta-flob-size", size.to_string())
    }

    /// Writes `id`'s reference to `d` (Go's `putRef`). It replaces any there
    /// was, so it is also how a store labels.
    async fn put_ref(&self, d: &Digest, id: &str, labels: &Labels, size: u64) -> Result<()> {
        let res = self
            .send(self.ref_request(d, id, labels, size, false))
            .await?;
        if !res.status().is_success() {
            return Err(status_error("put ref", res).await);
        }
        Ok(())
    }

    /// Whether an add may stream rather than spool (Go's `streams`).
    async fn streams(&self) -> bool {
        self.checks_checksums(false).await.is_ok()
    }

    /// `Ok` where the service is known to check `x-amz-checksum-sha256`,
    /// [`Error::PresignUnavailable`] with the cause where it is known not to
    /// have been shown to, and any other error where it gave no answer (Go's
    /// `checksChecksums`). A caller that arrives while the service is being
    /// asked waits for that answer. `again` asks a service that refused before
    /// without waiting for [`PROBE_AGAIN`].
    async fn checks_checksums(&self, again: bool) -> Result<()> {
        match self.direct_add {
            S3DirectAdd::Always => return Ok(()),
            S3DirectAdd::Never => {
                return Err(Error::PresignUnavailable(
                    "S3Config::direct_add is S3DirectAdd::Never".into(),
                ));
            }
            S3DirectAdd::Probe => {}
        }
        let asks = {
            let p = self.probe.lock().expect("probe state");
            if p.stored {
                return p.answer();
            }
            match &p.last {
                Some(Answer::Checks) => return Ok(()),
                Some(Answer::Refused(_))
                    if !again && p.asked.is_some_and(|t| self.signer.now() < t + PROBE_AGAIN) =>
                {
                    return p.answer();
                }
                _ => p.asks,
            }
        };
        // Whoever holds this asks. One that is dropped half way leaves it to
        // the next that waits, which then asks itself.
        let _asking = self.asking.lock().await;
        {
            let p = self.probe.lock().expect("probe state");
            if p.asks != asks {
                return p.answer();
            }
        }
        let answer = match self.probe_checksums().await {
            Ok(()) => Answer::Checks,
            Err(Error::PresignUnavailable(why)) => Answer::Refused(why),
            Err(e) => Answer::Nothing(Arc::new(e)),
        };
        let mut p = self.probe.lock().expect("probe state");
        p.asks += 1;
        p.asked = Some(self.signer.now());
        p.last = Some(answer);
        p.answer()
    }

    /// Records that the service stored a body its checksum did not match.
    fn checksum_ignored(&self) {
        self.probe.lock().expect("probe state").stored = true;
    }

    /// Asks the service whether it checks `x-amz-checksum-sha256` on an
    /// `UNSIGNED-PAYLOAD` PUT (Go's `probeChecksums`): a wrong checksum must be
    /// refused with 400 and a right one stored. Any other refusal is also a no,
    /// [`Error::PresignUnavailable`] with what the service said. Another error
    /// is for no answer: a failed request, a 5xx, or a 4xx that asks to try
    /// later. The probe object is deleted after, if the service lets it.
    async fn probe_checksums(&self) -> Result<()> {
        let key = self.probe_key();
        let started = Instant::now();
        let refused = |s: StatusCode| {
            s.is_client_error()
                && s != StatusCode::REQUEST_TIMEOUT
                && s != StatusCode::TOO_MANY_REQUESTS
        };
        match self.put_probe(sigv4::sha256(b""), started).await? {
            (s, _) if s.is_success() => {
                return Err(Error::PresignUnavailable(format!(
                    "the service does not check x-amz-checksum-sha256: it stored {key} with a wrong one"
                )));
            }
            (StatusCode::BAD_REQUEST, _) => {}
            (s, said) if refused(s) => return Err(Error::PresignUnavailable(said.to_string())),
            (_, said) => return Err(said),
        }
        match self.put_probe(sigv4::sha256(PROBE_BODY), started).await? {
            (s, _) if s.is_success() => Ok(()),
            (s, said) if refused(s) => Err(Error::PresignUnavailable(said.to_string())),
            (_, said) => Err(said),
        }
    }

    /// One PUT of the probe: its status, and what the service said, for when it
    /// did not store it.
    async fn put_probe(&self, checksum: [u8; 32], started: Instant) -> Result<(StatusCode, Error)> {
        let key = self.probe_key();
        let left = || Some(PROBE_TIMEOUT.saturating_sub(started.elapsed()));
        let mut req = Request::new(Method::PUT, key.clone())
            .header("x-amz-checksum-sha256", base64(&checksum))
            .body(Body::Bytes(PROBE_BODY.to_vec()), UNSIGNED_PAYLOAD);
        req.timeout = left();
        let res = self
            .send(req)
            .await
            .map_err(|e| fail_with("s3 probe checksum", e))?;
        let status = res.status();
        if status.is_success() {
            let mut tidy = Request::new(Method::DELETE, key.clone());
            tidy.timeout = left();
            let _ = self.send(tidy).await;
        }
        let said = status_error(&format!("probe checksum: PUT {key}"), res).await;
        Ok((status, said))
    }

    /// Why no upload of `d`, `size` bytes long, is issued, if none is (Go's
    /// `presignable`).
    async fn presignable(&self, d: &Digest, size: u64) -> Result<()> {
        if d.algorithm() != Algorithm::Sha256 {
            return Err(Error::PresignUnavailable(format!(
                "{} is not sha256",
                d.algorithm()
            )));
        }
        if size > PUT_LIMIT {
            return Err(Error::BlobTooLarge(PUT_LIMIT));
        }
        self.checks_checksums(false).await
    }

    /// A presigned PUT of the sha256 blob `d`, `size` bytes long, to `key`: it
    /// is signed over its length, its content type and its checksum, which the
    /// service checks the body against, and with `create_only` over
    /// `If-None-Match: *`.
    async fn presign_put(
        &self,
        key: &str,
        d: &Digest,
        size: u64,
        create_only: bool,
        ttl: Duration,
    ) -> Result<PresignedUpload> {
        let mut headers = vec![
            ("Content-Length".to_owned(), size.to_string()),
            // Signed so the client cannot choose how the bucket serves the
            // bytes to everyone a presigned GET sends there.
            (
                "Content-Type".to_owned(),
                "application/octet-stream".to_owned(),
            ),
        ];
        if create_only {
            headers.push(("If-None-Match".to_owned(), "*".to_owned()));
        }
        headers.push((
            "X-Amz-Checksum-Sha256".to_owned(),
            base64(&hex_bytes(d.encoded())),
        ));
        let url = self.presign("PUT", key, &headers, ttl).await?;
        Ok(PresignedUpload {
            pooled: false,
            method: "PUT".to_owned(),
            url,
            headers,
        })
    }

    /// A presigned URL for `method` on `key`, from the public endpoint,
    /// signing `headers` too (Go's `presign`).
    async fn presign(
        &self,
        method: &str,
        key: &str,
        headers: &[(String, String)],
        ttl: Duration,
    ) -> Result<String> {
        let t = self.signer.now();
        let creds = self.signer.retrieve(t).await?;
        let (scheme, host, path) = self.target(true, key);
        let query = self
            .signer
            .presign_query(&creds, t, method, &path, &host, headers, ttl)?;
        Ok(format!("{scheme}://{host}{path}?{query}"))
    }
}

/// Labels and the size from a reference's response headers (Go's
/// `metaToLabels`): each `x-amz-meta-<key>` is the label of `<key>` as the
/// whole header name canonicalizes, the reserved size entry aside. A size that
/// is missing or does not parse is 0, as in Go.
fn meta_to_labels(res: &Response) -> Result<(Labels, i64)> {
    let mut labels = Labels::new();
    let mut size = 0;
    for name in res.headers().keys() {
        let canonical = canonical_label_key(name.as_str());
        let Some(key) = canonical.strip_prefix(META_PREFIX) else {
            continue;
        };
        let mut values = res.headers().get_all(name).iter();
        if key.eq_ignore_ascii_case(META_SIZE) {
            if let Some(v) = values.next() {
                size = core::str::from_utf8(v.as_bytes())
                    .ok()
                    .and_then(|v| v.parse::<i64>().ok())
                    .unwrap_or(0);
            }
            continue;
        }
        let mut all = labels.raw(key).map(<[String]>::to_vec).unwrap_or_default();
        for v in values {
            all.push(
                String::from_utf8(v.as_bytes().to_vec())
                    .map_err(|_| fail(format!("s3: label {key:?} is not UTF-8")))?,
            );
        }
        labels.insert(key.to_owned(), all);
    }
    Ok((labels, size))
}

fn last_modified(res: &Response) -> Option<SystemTime> {
    header(res, "last-modified").and_then(time::parse_http_date)
}

/// The size of a [`Meta`] or an [`Info`]: Go's int64, never negative here.
fn unsigned(size: i64) -> u64 {
    size.max(0) as u64
}

/// Hashes and counts what passes through it, and keeps the first failure of
/// its source (Go's `verifyReader`).
struct Verify {
    hasher: Hasher,
    sum: Option<Digest>,
    n: u64,
    eof: bool,
    err: Option<std::io::Error>,
}

impl Verify {
    fn new(a: Algorithm) -> Verify {
        Verify {
            hasher: Hasher::new(a),
            sum: None,
            n: 0,
            eof: false,
            err: None,
        }
    }

    /// Reads into `buf`, hashing; 0 at the end (remembered) or on a failure
    /// (kept).
    async fn read(&mut self, r: &mut dyn Source, buf: &mut [u8]) -> usize {
        match read(r, buf).await {
            Ok(0) => {
                self.eof = true;
                0
            }
            Ok(n) => {
                self.hasher.update(&buf[..n]);
                self.n += n as u64;
                n
            }
            Err(e) => {
                self.err.get_or_insert(e);
                0
            }
        }
    }

    /// The digest of what was read; read no more after.
    fn sum(&mut self) -> Digest {
        if self.sum.is_none() {
            let h = core::mem::replace(&mut self.hasher, Hasher::new(Algorithm::Sha256));
            self.sum = Some(h.finalize());
        }
        self.sum.clone().expect("set")
    }
}

/// Sends `chunk` into the body, false when the request no longer reads it.
async fn feed_chunk(
    tx: &mut mpsc::Sender<std::io::Result<Vec<u8>>>,
    chunk: std::io::Result<Vec<u8>>,
) -> bool {
    if poll_fn(|cx| tx.poll_ready(cx)).await.is_err() {
        return false;
    }
    tx.start_send(chunk).is_ok()
}

impl S3Store {
    fn ref_key(&self, d: &Digest) -> String {
        self.inner.ref_key(d, &self.id)
    }

    async fn add_ref(&self, d: Digest, labels: Labels, size: u64) -> Result<Meta> {
        self.inner.put_ref(&d, &self.id, &labels, size).await?;
        Ok(Meta {
            digest: d,
            size,
            labels,
        })
    }

    async fn add_inner(&self, meta: AddMeta, r: &mut dyn Source) -> Result<Meta> {
        let g = &*self.inner;
        let Some(d) = meta.digest.clone() else {
            return self.spool(meta, Algorithm::CANONICAL, r).await;
        };
        // Only this store's reference makes it a duplicate.
        if g.exists(&self.ref_key(&d)).await? {
            return Err(Error::AlreadyExists(d));
        }
        // What the bucket has from another store is not uploaded again, nor
        // spooled: the bytes are read only to verify them.
        if g.exists(&g.blob_key(&d)).await? {
            let mut v = Verify::new(d.algorithm());
            let mut buf = vec![0; CHUNK];
            while v.read(r, &mut buf).await > 0 {}
            if let Some(e) = v.err {
                return Err(Error::Io(e));
            }
            if v.sum() != d {
                return Err(Error::DigestMismatch);
            }
            return self.add_ref(d, meta.labels, v.n).await;
        }
        if d.algorithm() == Algorithm::Sha256
            && meta.size.is_some_and(|s| s > 0)
            && g.streams().await
        {
            return self.stream(meta, r).await;
        }
        let a = d.algorithm();
        self.spool(meta, a, r).await
    }

    /// Sends the reader straight to the blob's key as `UNSIGNED-PAYLOAD`,
    /// leaving it to the service to refuse a body whose SHA-256 is not the
    /// digest's (Go's `stream`).
    async fn stream(&self, meta: AddMeta, r: &mut dyn Source) -> Result<Meta> {
        let g = &*self.inner;
        let d = meta.digest.clone().expect("a digest to stream to");
        let size = meta.size.expect("a size to stream");
        let sum = hex_bytes(d.encoded());
        let (mut tx, rx) = mpsc::channel(2);
        let req = Request::new(Method::PUT, g.blob_key(&d))
            .header("x-amz-checksum-sha256", base64(&sum))
            .body(Body::Stream { rx, len: size }, UNSIGNED_PAYLOAD);
        let mut v = Verify::new(Algorithm::Sha256);
        let res = {
            let v = &mut v;
            let r = &mut *r;
            let feed = async move {
                let mut buf = vec![0; CHUNK];
                while v.n < size {
                    let want = CHUNK.min((size - v.n) as usize);
                    let n = v.read(r, &mut buf[..want]).await;
                    if n == 0 {
                        if let Some(e) = &v.err {
                            let e = std::io::Error::new(e.kind(), e.to_string());
                            feed_chunk(&mut tx, Err(e)).await;
                        }
                        // Ending short of the length fails the request.
                        return;
                    }
                    if !feed_chunk(&mut tx, Ok(buf[..n].to_vec())).await {
                        return;
                    }
                }
            };
            g.send_fed(req, feed).await
        };
        if let Some(e) = v.err {
            return Err(Error::Io(e));
        }
        if v.n < size && v.eof {
            return Err(Error::DigestMismatch);
        }
        let res = match res {
            Ok(res) if res.status().is_success() => res,
            other => {
                if v.n == size && v.sum() != d {
                    // Refused for its checksum.
                    return Err(Error::DigestMismatch);
                }
                return match other {
                    Ok(res) => Err(status_error("put blob", res).await),
                    Err(e) => Err(e),
                };
            }
        };
        if v.sum() != d {
            // Stored though it does not match: the service ignores the
            // checksum. Take the object back, and spool from now on.
            g.checksum_ignored();
            let etag = client::strong_etag(header(&res, "etag").unwrap_or(""));
            let _ = g
                .delete(&g.blob_key(&d), (!etag.is_empty()).then_some(etag.as_str()))
                .await;
            return Err(Error::DigestMismatch);
        }
        // The service took `size` bytes, so the reader must end there.
        let mut b = [0u8; 1];
        match read(r, &mut b).await {
            Ok(0) => {}
            Ok(_) => return Err(Error::DigestMismatch),
            Err(e) => return Err(Error::Io(e)),
        }
        self.add_ref(d, meta.labels, size).await
    }

    /// Writes the reader to a spool file while hashing it with `a` and, for
    /// the signature, SHA-256, then uploads it (Go's `spool`).
    async fn spool(&self, meta: AddMeta, a: Algorithm, r: &mut dyn Source) -> Result<Meta> {
        let g = &*self.inner;
        let dir = g.spool_dir.clone().unwrap_or_else(std::env::temp_dir);
        let mut f = Spool::create(&dir).await?;
        let mut v = Verify::new(a);
        let mut payload = (a != Algorithm::Sha256).then(|| Hasher::new(Algorithm::Sha256));
        let mut buf = vec![0; CHUNK];
        loop {
            let n = v.read(r, &mut buf).await;
            if n == 0 {
                break;
            }
            if let Some(p) = &mut payload {
                p.update(&buf[..n]);
            }
            f.write_all(&buf[..n]).await?;
        }
        if let Some(e) = v.err {
            return Err(fail_with("buffer blob", e));
        }
        let n = v.n;
        let d = v.sum();
        match &meta.digest {
            None => {
                if g.exists(&self.ref_key(&d)).await? {
                    return Err(Error::AlreadyExists(d));
                }
            }
            Some(want) if *want != d => return Err(Error::DigestMismatch),
            Some(_) => {}
        }
        // HEAD first: what another store put there is not uploaded again.
        if !g.exists(&g.blob_key(&d)).await? {
            f.rewind().await?;
            let payload_hash = match payload {
                Some(p) => p.finalize().encoded().to_owned(),
                None => d.encoded().to_owned(),
            };
            let (mut tx, rx) = mpsc::channel(2);
            let req = Request::new(Method::PUT, g.blob_key(&d))
                .body(Body::Stream { rx, len: n }, payload_hash);
            let f = &mut f;
            let feed = async move {
                let mut buf = vec![0; CHUNK];
                loop {
                    match f.read(&mut buf).await {
                        Ok(0) => return,
                        Ok(k) => {
                            if !feed_chunk(&mut tx, Ok(buf[..k].to_vec())).await {
                                return;
                            }
                        }
                        Err(e) => {
                            feed_chunk(&mut tx, Err(e)).await;
                            return;
                        }
                    }
                }
            };
            let res = g.send_fed(req, feed).await?;
            if !res.status().is_success() {
                return Err(status_error("put blob", res).await);
            }
        }
        drop(f);
        self.add_ref(d, meta.labels, n).await
    }

    async fn stat_inner(&self, d: &Digest) -> Result<Info> {
        let res = self.inner.head(&self.ref_key(d)).await?;
        let (labels, size) = meta_to_labels(&res)?;
        Ok(Info::with_labels(
            d.clone(),
            unsigned(size),
            last_modified(&res),
            labels,
        ))
    }

    async fn open_inner(&self, d: &Digest) -> Result<(Box<dyn BlobReader>, Info)> {
        let g = &self.inner;
        // The reference gates the read, and holds the labels and size.
        let res = g.head(&self.ref_key(d)).await?;
        let (labels, size) = meta_to_labels(&res)?;
        let added = last_modified(&res);
        // The blob's own HEAD: there, its size and its validator.
        let (key, blob) = g.head_blob(d).await?;
        let length = content_length(&blob);
        if size < 0 || length != Some(size as u64) || !identity(&blob) {
            return Err(fail(format!(
                "blob size {} disagrees with reference size {size}",
                length.map_or(-1, |n| n as i64)
            )));
        }
        let etag = header(&blob, "etag").unwrap_or("").to_owned();
        let size = size as u64;
        let r = reader::RangeReader::new(g.clone(), key, size, &etag);
        Ok((
            Box::new(r),
            Info::with_labels(d.clone(), size, added, labels),
        ))
    }

    async fn label_inner(&self, d: &Digest, labels: Labels) -> Result<()> {
        let res = self.inner.head(&self.ref_key(d)).await?;
        let (_, size) = meta_to_labels(&res)?;
        self.inner
            .put_ref(d, &self.id, &labels, unsigned(size))
            .await
    }

    /// Writes this store's reference with If-None-Match: a 412 is a duplicate.
    async fn create_ref(&self, d: &Digest, labels: &Labels, size: u64, op: &str) -> Result<()> {
        let res = self
            .inner
            .send(self.inner.ref_request(d, &self.id, labels, size, true))
            .await?;
        if res.status() == StatusCode::PRECONDITION_FAILED {
            return Err(Error::AlreadyExists(d.clone()));
        }
        if !res.status().is_success() {
            // A concurrent delete can make S3 answer 409: the caller may try
            // the whole operation again.
            return Err(status_error(op, res).await);
        }
        Ok(())
    }

    async fn link_inner(&self, d: &Digest, from: &dyn Store) -> Result<Meta> {
        let source = innermost(from)
            .downcast_ref::<S3Store>()
            .filter(|s| Arc::ptr_eq(&s.inner, &self.inner))
            .ok_or(Error::IncompatibleStore)?;
        // The source's reference, not merely the blob.
        let res = self.inner.head(&source.ref_key(d)).await?;
        let (labels, size) = meta_to_labels(&res)?;
        let size = unsigned(size);
        self.create_ref(d, &labels, size, "link ref").await?;
        Ok(Meta {
            digest: d.clone(),
            size,
            labels,
        })
    }

    async fn link_pool_inner(&self, d: &Digest, want: Option<u64>, labels: Labels) -> Result<Meta> {
        let g = &self.inner;
        if g.exists(&self.ref_key(d)).await? {
            return Err(Error::AlreadyExists(d.clone()));
        }
        // blob/ only: a blob a reclaim has put aside goes with its next sweep
        // unless a reference written before it was put aside reads it.
        let res = g.head(&g.blob_key(d)).await?;
        let size = match content_length(&res) {
            Some(n) if identity(&res) => n,
            _ => {
                return Err(fail(format!(
                    "s3: blob {d} is not stored as its plain bytes"
                )));
            }
        };
        if want.is_some_and(|w| w != size) {
            return Err(Error::DigestMismatch);
        }
        self.create_ref(d, &labels, size, "link pool ref").await?;
        Ok(Meta {
            digest: d.clone(),
            size,
            labels,
        })
    }

    async fn presign_open_inner(&self, d: &Digest, ttl: Duration) -> Result<(String, Meta)> {
        let g = &self.inner;
        // The URL points at the shared object: this HEAD is what keeps a store
        // from handing out a URL for what it never added.
        let res = g.head(&self.ref_key(d)).await?;
        let (labels, size) = meta_to_labels(&res)?;
        let (key, _) = g.head_blob(d).await?;
        let url = g.presign("GET", &key, &[], ttl).await?;
        Ok((
            url,
            Meta {
                digest: d.clone(),
                size: unsigned(size),
                labels,
            },
        ))
    }

    async fn presign_add_inner(
        &self,
        d: &Digest,
        size: u64,
        ttl: Duration,
    ) -> Result<PresignedUpload> {
        let g = &self.inner;
        g.presignable(d, size).await?;
        if g.exists(&self.ref_key(d)).await? {
            return Err(Error::AlreadyExists(d.clone()));
        }
        // blob/ only: a blob in trash/ is not one to link to, and an upload
        // puts it back in blob/.
        if g.exists(&g.blob_key(d)).await? {
            return Ok(PresignedUpload {
                pooled: true,
                ..PresignedUpload::default()
            });
        }
        // Create-only, so that the URL cannot replace how a blob other stores
        // reference is stored.
        g.presign_put(&g.blob_key(d), d, size, true, ttl).await
    }

    /// The presigned PUT of `presign_add`, but of `up/<store>/...`, a key of
    /// this store's own, and without If-None-Match: a second PUT can only store
    /// the same bytes again, so it is not refused. It reads only this store's
    /// reference: whatever `blob/` holds, the client sends the bytes.
    async fn presign_upload_inner(
        &self,
        d: &Digest,
        size: u64,
        ttl: Duration,
    ) -> Result<PresignedUpload> {
        let g = &self.inner;
        g.presignable(d, size).await?;
        if g.exists(&self.ref_key(d)).await? {
            return Err(Error::AlreadyExists(d.clone()));
        }
        g.presign_put(&g.upload_key(d, &self.id), d, size, false, ttl)
            .await
    }

    /// Go's `TakeUpload`: HEAD of the upload for its size, HEAD of `blob/` and,
    /// when that is missing, a copy of the upload to it inside the bucket, a
    /// conditional PUT of the reference, and a DELETE of the upload.
    ///
    /// That the upload holds the digest's bytes is the service's check: an
    /// `up/` key is written only through a URL of `presign_upload`, signed over
    /// the digest's SHA-256 and issued only where the service was shown to
    /// refuse a body that does not match it. The HEAD asks for the stored
    /// checksum too; one that is not the digest's (something else wrote the
    /// key) is a mismatch, and a service that answers none is trusted on the
    /// above.
    ///
    /// Nothing but `up/<store>/...` is read before an upload is found, so a
    /// store that knows only a digest learns nothing of who has it. Every step
    /// can be repeated: a take that copied and stopped leaves the upload, and
    /// the next skips the copy; one that wrote the reference and stopped leaves
    /// the upload, which the next answers `AlreadyExists` for and deletes.
    async fn take_upload_inner(
        &self,
        d: &Digest,
        want: Option<u64>,
        labels: Labels,
    ) -> Result<Meta> {
        let g = &self.inner;
        let up = g.upload_key(d, &self.id);
        let req = Request::new(Method::HEAD, up.clone())
            .header("x-amz-checksum-mode", "ENABLED")
            // Its length as stored, whatever Content-Encoding the client gave
            // it; the copy drops that.
            .header("accept-encoding", "identity");
        let res = g.send(req).await?;
        match res.status() {
            StatusCode::OK => {}
            StatusCode::NOT_FOUND => return Err(Error::NotExist),
            _ => return Err(status_error("head upload", res).await),
        }
        let size =
            content_length(&res).ok_or_else(|| fail(format!("s3: upload of {d} has no length")))?;
        let sum = header(&res, "x-amz-checksum-sha256").unwrap_or("");
        if !sum.is_empty() && sum != base64(&hex_bytes(d.encoded())) {
            return Err(Error::DigestMismatch);
        }
        if want.is_some_and(|w| w != size) {
            return Err(Error::DigestMismatch);
        }

        // A blob the pool has is not copied again: a copy would rewrite an
        // object other stores are reading.
        let blob = g.blob_key(d);
        if !g.exists(&blob).await? {
            reclaim::copy_upload(g, &blob, &up, size).await?;
        }
        let made = self.create_ref(d, &labels, size, "take upload ref").await;
        if matches!(made, Ok(()) | Err(Error::AlreadyExists(_))) {
            // What a failure leaves goes with the next take of it, or a reclaim.
            let _ = g.delete(&up, None).await;
        }
        made?;
        Ok(Meta {
            digest: d.clone(),
            size,
            labels,
        })
    }

    async fn drop_uploads_inner(&self) -> Result<()> {
        // Listed whole before anything is deleted, so that no page is read of
        // a listing that is changing.
        let g = &self.inner;
        let mut keys = Vec::new();
        let mut list = Lister::new(g.clone(), g.upload_prefix(&self.id), "");
        while let Some(entry) = next(&mut list).await {
            keys.push(entry?.key);
        }
        for key in keys {
            g.delete(&key, None).await?;
        }
        Ok(())
    }

    /// Only what is this store's: the shared blob is left for a reclaim, since
    /// deleting it here could race an add that found it and has not yet written
    /// its reference. The upload goes first: a take that is running and has not
    /// found it yet then finds nothing, and the reference of one that has is
    /// removed after, if it is written by then. Both are tried.
    async fn erase_inner(&self, d: &Digest) -> Result<()> {
        let g = &self.inner;
        let dropped = g.delete(&g.upload_key(d, &self.id), None).await;
        let erased = g.delete(&self.ref_key(d), None).await;
        dropped.and(erased)
    }

    fn walk_stream(&self) -> BoxStream<'_, Result<Info>> {
        let inner = self.inner.clone();
        let id = self.id.clone();
        let list = Lister::new(inner.clone(), inner.ref_prefix(&id), "");
        Box::pin(FilterMap::new(list, move |entry: list::Listed| {
            let (d, _) = parse_ref_key(&inner, &entry.key)?;
            Some(lazy_info(
                S3Store {
                    inner: inner.clone(),
                    id: id.clone(),
                },
                d,
                entry.modified,
            ))
        }))
    }
}

/// An entry of a walk: its time from the listing, its size and labels from
/// one HEAD of its reference on the first use of either (Go's `lazyInfo`).
fn lazy_info(store: S3Store, d: Digest, listed: Option<SystemTime>) -> Info {
    type Loaded = Arc<Mutex<Option<(u64, Labels, Option<SystemTime>)>>>;
    let loaded: Loaded = Arc::default();
    let load = {
        let d = d.clone();
        move |loaded: Loaded| {
            let store = store.clone();
            let d = d.clone();
            async move {
                if let Some(v) = loaded.lock().expect("lazy info").clone() {
                    return Ok(v);
                }
                let mut info = store.stat_inner(&d).await?;
                let v = (
                    info.size().await?,
                    info.labels().await?,
                    info.added().await.ok(),
                );
                *loaded.lock().expect("lazy info") = Some(v.clone());
                Ok(v)
            }
        }
    };
    let (l1, l2, l3) = (loaded.clone(), loaded.clone(), loaded);
    let (f1, f2, f3) = (load.clone(), load.clone(), load);
    Info::lazy(
        d,
        loader(move || {
            let f = f1(l1.clone());
            async move { f.await.map(|v| v.0) }
        }),
        Some(loader(move || {
            let f = f3(l3.clone());
            async move {
                match listed {
                    Some(t) => Ok(Some(t)),
                    None => f.await.map(|v| v.2),
                }
            }
        })),
        Some(loader(move || {
            let f = f2(l2.clone());
            async move { f.await.map(|v| v.1) }
        })),
    )
}

/// The digest and namespace of a `refs/` key, if it is one exactly: three
/// segments, a canonical namespace segment and a canonical digest (Go's
/// `parseRefKey`).
fn parse_ref_key(g: &Inner, key: &str) -> Option<(Digest, String)> {
    parse_store_key(key.strip_prefix(&format!("{}refs/", g.prefix))?)
}

/// The digest and namespace of an `up/` key, by the same rule (Go's
/// `parseUploadKey`).
fn parse_upload_key(g: &Inner, key: &str) -> Option<(Digest, String)> {
    parse_store_key(key.strip_prefix(&format!("{}up/", g.prefix))?)
}

fn parse_store_key(rest: &str) -> Option<(Digest, String)> {
    let parts: Vec<&str> = rest.splitn(4, '/').collect();
    let [segment, algo, hex] = parts[..] else {
        return None;
    };
    let id = ref_namespace(segment)?;
    let d = Digest::parse(&format!("{algo}:{hex}")).ok()?;
    Some((d, id))
}

/// The namespace a segment names, unless it is a noncanonical encoding that
/// would alias another (Go's `refNamespace`).
fn ref_namespace(segment: &str) -> Option<String> {
    let id = namespace_id(segment).ok()?;
    (namespace_segment(&id) == segment).then_some(id)
}

/// The bytes of a digest's lowercase hex.
fn hex_bytes(hex: &str) -> Vec<u8> {
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).expect("a digest's hex"))
        .collect()
}

impl Stores for S3Stores {
    fn store(&self, id: &str) -> Arc<dyn Store> {
        Arc::new(self.s3_store(id))
    }

    fn namespacer(&self) -> Option<&dyn Namespacer> {
        Some(self)
    }

    fn reclaimer(&self) -> Option<&dyn Reclaimer> {
        Some(self)
    }

    fn presign_checker(&self) -> Option<&dyn PresignChecker> {
        Some(self)
    }
}

impl Store for S3Store {
    fn add<'a>(&'a self, meta: AddMeta, reader: &'a mut dyn Source) -> BoxFuture<'a, Result<Meta>> {
        Box::pin(self.add_inner(meta, reader))
    }

    fn stat<'a>(&'a self, digest: &'a Digest) -> BoxFuture<'a, Result<Info>> {
        Box::pin(self.stat_inner(digest))
    }

    fn open<'a>(
        &'a self,
        digest: &'a Digest,
    ) -> BoxFuture<'a, Result<(Box<dyn BlobReader>, Info)>> {
        Box::pin(self.open_inner(digest))
    }

    fn label<'a>(&'a self, digest: &'a Digest, labels: Labels) -> BoxFuture<'a, Result<()>> {
        Box::pin(self.label_inner(digest, labels))
    }

    fn erase<'a>(&'a self, digest: &'a Digest) -> BoxFuture<'a, Result<()>> {
        Box::pin(self.erase_inner(digest))
    }

    fn linker(&self) -> Option<&dyn Linker> {
        Some(self)
    }

    fn pool_linker(&self) -> Option<&dyn PoolLinker> {
        Some(self)
    }

    fn presigner(&self) -> Option<&dyn Presigner> {
        Some(self)
    }

    fn upload_presigner(&self) -> Option<&dyn UploadPresigner> {
        Some(self)
    }

    fn namespace_uploader(&self) -> Option<&dyn NamespaceUploader> {
        Some(self)
    }

    fn walker(&self) -> Option<&dyn Walker> {
        Some(self)
    }
}

impl Linker for S3Store {
    fn link<'a>(&'a self, digest: &'a Digest, from: &'a dyn Store) -> BoxFuture<'a, Result<Meta>> {
        Box::pin(self.link_inner(digest, from))
    }
}

impl PoolLinker for S3Store {
    fn link_pool<'a>(
        &'a self,
        digest: &'a Digest,
        size: Option<u64>,
        labels: Labels,
    ) -> BoxFuture<'a, Result<Meta>> {
        Box::pin(self.link_pool_inner(digest, size, labels))
    }
}

impl Presigner for S3Store {
    fn presign_open<'a>(
        &'a self,
        digest: &'a Digest,
        ttl: Duration,
    ) -> BoxFuture<'a, Result<(String, Meta)>> {
        Box::pin(self.presign_open_inner(digest, ttl))
    }
}

impl UploadPresigner for S3Store {
    fn presign_add<'a>(
        &'a self,
        digest: &'a Digest,
        size: u64,
        ttl: Duration,
    ) -> BoxFuture<'a, Result<PresignedUpload>> {
        Box::pin(self.presign_add_inner(digest, size, ttl))
    }
}

impl NamespaceUploader for S3Store {
    fn presign_upload<'a>(
        &'a self,
        digest: &'a Digest,
        size: u64,
        ttl: Duration,
    ) -> BoxFuture<'a, Result<PresignedUpload>> {
        Box::pin(self.presign_upload_inner(digest, size, ttl))
    }

    fn take_upload<'a>(
        &'a self,
        digest: &'a Digest,
        size: Option<u64>,
        labels: Labels,
    ) -> BoxFuture<'a, Result<Meta>> {
        Box::pin(self.take_upload_inner(digest, size, labels))
    }

    fn drop_uploads(&self) -> BoxFuture<'_, Result<()>> {
        Box::pin(self.drop_uploads_inner())
    }
}

impl Walker for S3Store {
    fn walk(&self) -> BoxStream<'_, Result<Info>> {
        self.walk_stream()
    }
}

impl Namespacer for S3Stores {
    fn namespaces(&self) -> BoxStream<'_, Result<String>> {
        let inner = self.inner.clone();
        let refs = format!("{}refs/", inner.prefix);
        let list = Lister::new(inner, refs.clone(), "/");
        Box::pin(FilterMap::new(list, move |entry: list::Listed| {
            let segment = entry.key.strip_prefix(&refs)?.strip_suffix('/')?;
            ref_namespace(segment)
        }))
    }
}

impl PresignChecker for S3Stores {
    /// What [`S3Config::direct_add`] says, and with [`S3DirectAdd::Probe`] what
    /// the service answers the probe, asked anew unless it has passed. It says
    /// nothing of the credentials' rights to `blob/` and `up/`: a URL signed by
    /// credentials that may not write there is refused when it is used.
    fn check_presign(&self) -> BoxFuture<'_, Result<()>> {
        Box::pin(self.inner.checks_checksums(true))
    }
}

impl Reclaimer for S3Stores {
    fn reclaim(&self, grace: Duration) -> BoxFuture<'_, Result<usize, ReclaimError>> {
        Box::pin(reclaim::reclaim(self.inner.clone(), grace))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stores(config: S3Config) -> S3Stores {
        S3Stores::new(S3Config {
            bucket: "my-bucket".into(),
            ..config
        })
        .unwrap()
    }

    /// Go's "virtual-hosted addressing builds bucket host".
    #[test]
    fn virtual_hosted_addressing() {
        let s = stores(S3Config {
            region: "us-west-2".into(),
            ..S3Config::default()
        });
        let (scheme, host, path) = s.inner.target(false, "refs/~/sha256/ab");
        assert_eq!(scheme, "https");
        assert_eq!(host, "my-bucket.s3.us-west-2.amazonaws.com");
        assert_eq!(path, "/refs/~/sha256/ab");

        let s = stores(S3Config {
            endpoint: "http://127.0.0.1:9000".into(),
            path_style: true,
            prefix: "a b".into(),
            ..S3Config::default()
        });
        let (scheme, host, path) = s.inner.target(false, "a b/blob/x");
        assert_eq!((scheme.as_str(), host.as_str()), ("http", "127.0.0.1:9000"));
        assert_eq!(path, "/my-bucket/a%20b/blob/x");
    }

    #[test]
    fn endpoints() {
        for (endpoint, scheme, host) in [
            ("localhost:9000", "https", "localhost:9000"),
            ("10.0.0.5:9000", "https", "10.0.0.5:9000"),
            ("http://minio:9000", "http", "minio:9000"),
            ("https://s3.example.com", "https", "s3.example.com"),
            ("https://s3.example.com/path", "https", "s3.example.com"),
            ("http://[::1]:9000", "http", "[::1]:9000"),
        ] {
            assert_eq!(
                parse_endpoint(endpoint).unwrap(),
                (scheme.to_owned(), host.to_owned()),
                "{endpoint}"
            );
        }
    }
}
