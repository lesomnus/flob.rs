//! The S3 backend on a real service (`FLOB_TEST_S3`,
//! `http://<key>:<secret>@<host:port>/<bucket>`; versitygw in CI): the
//! contract of `flob::testkit`, credentials that run out, and a large blob
//! streamed in and read back in ranges without the process growing with it.
//!
//! Without `FLOB_TEST_S3` every test is skipped, unless `FLOB_REQUIRE_S3` is
//! set, as CI's `s3` job sets it; the other jobs have no service and skip
//! them. The bucket must exist (`tests/s3_go.rs` makes it; CI makes it first).

#![cfg(not(target_arch = "wasm32"))]

mod common;

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime};

use common::s3mock::{base64, block_on, fresh_prefix, http, read_blob, service_config, skip};
use flob::{
    AddMeta, AsyncRead, Credentials, Digest, Error, Hasher, Labels, NamespaceUploader,
    PresignChecker, PresignedUpload, Presigner, Reclaimer, S3Config, S3Stores, Store, testkit,
};

macro_rules! contract {
    ($($name:ident),* $(,)?) => {$(
        #[test]
        fn $name() {
            if service_config("").is_none() {
                return skip(stringify!($name));
            }
            let base = fresh_prefix(concat!("contract-", stringify!($name)));
            let n = AtomicUsize::new(0);
            let new_stores = || {
                let prefix = format!("{base}{}/", n.fetch_add(1, Ordering::Relaxed));
                let stores = S3Stores::new(service_config(&prefix).unwrap()).unwrap();
                async move { stores }
            };
            block_on(testkit::$name(&new_stores));
        }
    )*};
}

contract!(
    store,
    stat,
    namespace_isolation,
    link,
    walk,
    namespaces,
    enumeration_cancellation,
    added,
    reclaim_refuses_no_grace,
);

/// `pool_link` labels each claimant with its own ID, `"한글!"` among them, and
/// S3 user metadata is US-ASCII on the wire. A service either keeps the raw
/// UTF-8 bytes and answers them back (versitygw, SeaweedFS, Garage: the case
/// passes whole), or answers the value RFC 2047-encoded (MinIO and Silo
/// `=?UTF-8?q?=ED=95=9C=EA=B8=80!?=`, RustFS `=?UTF-8?B?7ZWc6riAIQ==?=`),
/// which flob reads back as it is, as Go flob does (`tests/s3_go.rs` compares
/// the two). So the case passes, or fails at that claimant and only there,
/// on an encoded word that decodes to the ID.
#[test]
fn pool_link() {
    if service_config("").is_none() {
        return skip("pool_link");
    }
    let base = fresh_prefix("contract-pool_link");
    let n = AtomicUsize::new(0);
    let new_stores = || {
        let prefix = format!("{base}{}/", n.fetch_add(1, Ordering::Relaxed));
        let stores = S3Stores::new(service_config(&prefix).unwrap()).unwrap();
        async move { stores }
    };
    let Err(panic) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        block_on(testkit::pool_link(&new_stores))
    })) else {
        eprintln!("pool_link: the service keeps non-ASCII metadata as it is");
        return;
    };
    let msg = panic
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| panic.downcast_ref::<&str>().map(|s| s.to_string()))
        .unwrap_or_default();
    let word = msg
        .strip_prefix("flob contract pool_link/sha256 lifecycle: \"한글\" after link_pool:")
        .and_then(|rest| rest.split("\"Owner\": [\"").nth(1))
        .and_then(|rest| rest.split("\"]").next());
    assert!(
        word.and_then(rfc2047_utf8).as_deref() == Some("한글!"),
        "pool_link failed otherwise: {msg}"
    );
    eprintln!("pool_link: the service answers non-ASCII metadata RFC 2047-encoded: {word:?}");
}

/// The text of one RFC 2047 encoded word in UTF-8 (`=?UTF-8?Q?…?=` or
/// `=?UTF-8?B?…?=`, either case), or `None` when `s` is not one.
fn rfc2047_utf8(s: &str) -> Option<String> {
    let inner = s.strip_prefix("=?")?.strip_suffix("?=")?;
    let mut parts = inner.splitn(3, '?');
    let (charset, encoding, text) = (parts.next()?, parts.next()?, parts.next()?);
    if !charset.eq_ignore_ascii_case("utf-8") {
        return None;
    }
    let bytes = match encoding {
        "Q" | "q" => {
            let mut out = Vec::new();
            let mut b = text.bytes();
            while let Some(c) = b.next() {
                match c {
                    b'_' => out.push(b' '),
                    b'=' => {
                        let hex = [b.next()?, b.next()?];
                        out.push(u8::from_str_radix(std::str::from_utf8(&hex).ok()?, 16).ok()?);
                    }
                    c => out.push(c),
                }
            }
            out
        }
        "B" | "b" => {
            const A: &[u8; 64] =
                b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
            let (mut out, mut acc, mut bits) = (Vec::new(), 0u32, 0);
            for c in text.trim_end_matches('=').bytes() {
                acc = (acc << 6) | A.iter().position(|&a| a == c)? as u32;
                bits += 6;
                if bits >= 8 {
                    bits -= 8;
                    out.push((acc >> bits) as u8);
                    acc &= (1 << bits) - 1;
                }
            }
            out
        }
        _ => return None,
    };
    String::from_utf8(bytes).ok()
}

/// Credentials that run out: a presigned URL does not outlive them, and once
/// they have, nothing is sent.
#[test]
fn credentials_that_expire() {
    let Some(mut config) = service_config(&fresh_prefix("expire")) else {
        return skip("credentials_that_expire");
    };
    let base = config.credentials.take().unwrap();
    let base = block_on(base.retrieve()).unwrap();
    let expires = SystemTime::now() + Duration::from_secs(4);
    config.credentials = Some(Arc::new(Credentials {
        expires: Some(expires),
        ..base
    }));
    let stores = S3Stores::new(config).unwrap();
    let s = stores.s3_store("t");
    let m = block_on(s.add(AddMeta::default(), &mut &b"short-lived"[..])).unwrap();
    let (url, _) = block_on(s.presign_open(&m.digest, Duration::from_secs(15 * 60))).unwrap();
    let secs: u64 = url
        .split("X-Amz-Expires=")
        .nth(1)
        .and_then(|v| v.split('&').next())
        .unwrap()
        .parse()
        .unwrap();
    assert!((1..=4).contains(&secs), "X-Amz-Expires={secs}");
    let get =
        |url: &str| block_on(async { http().get(url).send().await.unwrap().status().as_u16() });
    assert_eq!(get(&url), 200);
    std::thread::sleep(
        expires
            .duration_since(SystemTime::now())
            .unwrap_or_default()
            + Duration::from_secs(2),
    );
    assert_eq!(get(&url), 403, "a presigned URL outlived its credentials");
    let err = block_on(s.stat(&m.digest)).unwrap_err();
    assert!(
        err.to_string().starts_with("s3: credentials: expired at "),
        "{err}"
    );
}

/// Bytes `[0, len)` of a stream that is random to look at but can be read
/// from any offset again: byte `i` comes from SplitMix64 of `i / 8`.
#[derive(Clone)]
struct Pattern {
    pos: u64,
    len: u64,
}

fn pattern_at(i: u64) -> u8 {
    let mut z = (i / 8).wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^= z >> 31;
    z.to_le_bytes()[(i % 8) as usize]
}

impl AsyncRead for Pattern {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<std::io::Result<usize>> {
        let n = (buf.len() as u64).min(self.len - self.pos) as usize;
        for (k, b) in buf[..n].iter_mut().enumerate() {
            *b = pattern_at(self.pos + k as u64);
        }
        self.pos += n as u64;
        Poll::Ready(Ok(n))
    }
}

fn pattern_digest(len: u64) -> Digest {
    let mut h = Hasher::new(flob::Algorithm::Sha256);
    let mut buf = vec![0u8; 1 << 20];
    let mut pos = 0;
    while pos < len {
        let n = (buf.len() as u64).min(len - pos) as usize;
        for (k, b) in buf[..n].iter_mut().enumerate() {
            *b = pattern_at(pos + k as u64);
        }
        h.update(&buf[..n]);
        pos += n as u64;
    }
    h.finalize()
}

/// The process's resident set and its peak since the last reset, in MiB.
fn rss() -> (u64, u64) {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let field = |name: &str| {
        status
            .lines()
            .find_map(|l| l.strip_prefix(name))
            .and_then(|v| v.trim().trim_end_matches("kB").trim().parse::<u64>().ok())
            .map_or(0, |kb| kb / 1024)
    };
    (field("VmRSS:"), field("VmHWM:"))
}

/// Resets the peak (`VmHWM`) to what is resident now.
fn reset_peak() {
    let _ = std::fs::write("/proc/self/clear_refs", "5");
}

/// Reads `r` to its end through a hasher, a MiB at a time.
async fn hash_all(r: &mut dyn flob::BlobReader, a: flob::Algorithm) -> (Digest, u64) {
    let mut h = Hasher::new(a);
    let mut buf = vec![0u8; 1 << 20];
    let mut n = 0u64;
    loop {
        let k = core::future::poll_fn(|cx| Pin::new(&mut *r).poll_read(cx, &mut buf))
            .await
            .unwrap();
        if k == 0 {
            return (h.finalize(), n);
        }
        h.update(&buf[..k]);
        n += k as u64;
    }
}

/// A blob of `FLOB_TEST_S3_LARGE_MIB` MiB (256 by default) streamed in with
/// its digest and size, then spooled in without them, then read back whole
/// and in ranges; the peak resident set of each phase is printed and must
/// stay far below the blob.
#[test]
fn a_large_blob_in_flat_memory() {
    let Some(config) = service_config(&fresh_prefix("large")) else {
        return skip("a_large_blob_in_flat_memory");
    };
    let mib: u64 = std::env::var("FLOB_TEST_S3_LARGE_MIB")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(256);
    let len = mib << 20;
    let spool = common::TempRoot::new("s3-large");
    let stores = S3Stores::new(S3Config {
        spool_dir: Some(spool.path().to_owned()),
        ..config
    })
    .unwrap();
    let d = pattern_digest(len);
    let budget = 64; // MiB of growth a phase may show.
    let mut report = Vec::new();
    let phase = |name: &str, report: &mut Vec<String>, before: u64| {
        let (now, peak) = rss();
        report.push(format!(
            "{name}: peak {peak} MiB (resident before {before}, after {now})"
        ));
        assert!(
            peak < before + budget,
            "{name}: peak {peak} MiB from {before} MiB for a {mib} MiB blob"
        );
    };

    // Streamed: a digest and a size.
    let s = stores.s3_store("streamed");
    reset_peak();
    let before = rss().0;
    let t = std::time::Instant::now();
    let m = block_on(s.add(
        AddMeta {
            digest: Some(d.clone()),
            size: Some(len),
            ..AddMeta::default()
        },
        &mut Pattern { pos: 0, len },
    ))
    .unwrap();
    assert_eq!(m.size, len);
    phase(
        &format!("streamed add ({:.1?})", t.elapsed()),
        &mut report,
        before,
    );

    // Spooled: neither digest nor size. In a pool of its own, so the bytes
    // are uploaded again rather than verified against the first.
    let prefix2 = format!("{}again/", stores.prefix());
    let stores2 = S3Stores::new(S3Config {
        spool_dir: Some(spool.path().to_owned()),
        ..service_config(&prefix2).unwrap()
    })
    .unwrap();
    reset_peak();
    let before = rss().0;
    let t = std::time::Instant::now();
    let m2 = block_on(
        stores2
            .s3_store("spooled")
            .add(AddMeta::default(), &mut Pattern { pos: 0, len }),
    )
    .unwrap();
    assert_eq!(m2.digest, d);
    phase(
        &format!("spooled add ({:.1?})", t.elapsed()),
        &mut report,
        before,
    );

    // Read whole.
    reset_peak();
    let before = rss().0;
    let t = std::time::Instant::now();
    let (got, n) = block_on(async {
        let (mut r, _) = s.open(&d).await.unwrap();
        hash_all(&mut *r, flob::Algorithm::Sha256).await
    });
    assert_eq!((got, n), (d.clone(), len));
    phase(
        &format!("open, read whole ({:.1?})", t.elapsed()),
        &mut report,
        before,
    );

    // Ranges: the middle, the last byte, then from the start again.
    reset_peak();
    let before = rss().0;
    block_on(async {
        use std::io::SeekFrom;
        let (mut r, _) = s.open(&d).await.unwrap();
        for (at, want) in [(len / 2, 1u64 << 20), (len - 1, 1), (12345, 4096)] {
            let pos =
                core::future::poll_fn(|cx| Pin::new(&mut *r).poll_seek(cx, SeekFrom::Start(at)))
                    .await
                    .unwrap();
            assert_eq!(pos, at);
            let mut buf = vec![0u8; want as usize];
            let mut k = 0;
            while k < buf.len() {
                let n = core::future::poll_fn(|cx| Pin::new(&mut *r).poll_read(cx, &mut buf[k..]))
                    .await
                    .unwrap();
                assert!(n > 0, "short read at {}", at + k as u64);
                k += n;
            }
            for (i, b) in buf.iter().enumerate() {
                assert_eq!(*b, pattern_at(at + i as u64), "byte {}", at + i as u64);
            }
        }
        let end = core::future::poll_fn(|cx| Pin::new(&mut *r).poll_seek(cx, SeekFrom::End(0)))
            .await
            .unwrap();
        assert_eq!(end, len);
        let mut b = [0u8; 1];
        let n = core::future::poll_fn(|cx| Pin::new(&mut *r).poll_read(cx, &mut b))
            .await
            .unwrap();
        assert_eq!(n, 0);
    });
    phase("open, ranged reads", &mut report, before);
    assert_eq!(
        std::fs::read_dir(spool.path()).unwrap().count(),
        0,
        "a spool file stayed"
    );

    // A wrong length streamed is refused by the service, and nothing stays.
    let r = block_on(stores.s3_store("wrong").add(
        AddMeta {
            digest: Some(Digest::from_bytes(b"something else")),
            size: Some(1 << 20),
            ..AddMeta::default()
        },
        &mut Pattern {
            pos: 0,
            len: 1 << 20,
        },
    ));
    assert!(matches!(r, Err(Error::DigestMismatch)), "{r:?}");
    eprintln!("{mib} MiB blob:\n  {}", report.join("\n  "));
}

/// Sends `body` to `up` with `headers`, as a client would, and answers the
/// status (0 for a connection the service closed on it).
fn put(up: &PresignedUpload, headers: &[(String, String)], body: &[u8]) -> u16 {
    block_on(async {
        let mut req = http().put(&up.url).body(body.to_vec());
        for (n, v) in headers {
            if !n.eq_ignore_ascii_case("content-length") {
                req = req.header(n, v);
            }
        }
        req.send().await.map_or(0, |r| r.status().as_u16())
    })
}

/// Uploads for one namespace on the service: what it refuses, that another
/// namespace gets nothing for a digest, and that an erase, a drop and a
/// reclaim remove what was not taken.
#[test]
fn namespace_upload() {
    const CONTENT: &[u8] = b"uploaded straight to the service, for one namespace";
    let Some(config) = service_config(&fresh_prefix("namespace-upload")) else {
        return skip("namespace_upload");
    };
    let stores = S3Stores::new(config).unwrap();
    block_on(stores.check_presign()).expect("the service checks x-amz-checksum-sha256");
    let (a, b) = (stores.s3_store("a"), stores.s3_store("b"));
    let presign = |s: &flob::S3Store, content: &[u8]| {
        let (d, n) = (Digest::from_bytes(content), content.len() as u64);
        block_on(s.presign_upload(&d, n, Duration::from_secs(60))).unwrap()
    };
    let take = |s: &flob::S3Store, content: &[u8]| {
        let d = Digest::from_bytes(content);
        block_on(s.take_upload(&d, None, Labels::from([("Owner", [s.id()])])))
    };
    let absent = |s: &flob::S3Store, content: &[u8], what: &str| {
        let r = take(s, content);
        assert!(matches!(r, Err(Error::NotExist)), "{what}: {r:?}");
    };
    let d = Digest::from_bytes(CONTENT);

    let up = presign(&a, CONTENT);
    let with = |name: &str, value: Option<&str>| {
        let mut h = up.headers.clone();
        h.retain(|(n, _)| n != name);
        h.extend(value.map(|v| (name.to_owned(), v.to_owned())));
        h
    };
    let other = CONTENT.to_ascii_uppercase();
    let sum = base64(&common::unhex(Digest::from_bytes(&other).encoded()));
    let checksum = "X-Amz-Checksum-Sha256";
    for (what, headers, body) in [
        ("other bytes of the length", up.headers.clone(), &other[..]),
        ("their own checksum", with(checksum, Some(&sum)), &other),
        ("no checksum", with(checksum, None), &other),
        ("fewer bytes", up.headers.clone(), &CONTENT[1..]),
        (
            "another content type",
            with("Content-Type", Some("text/html")),
            CONTENT,
        ),
    ] {
        let status = put(&up, &headers, body);
        eprintln!("{what}: {status}");
        assert!(!(200..300).contains(&status), "{what}: stored ({status})");
        absent(&a, CONTENT, what);
    }

    // The client adds an encoding it need not sign; the blob does not keep it.
    // The same PUT again is not refused.
    for _ in 0..2 {
        let headers = with("Content-Encoding", Some("gzip"));
        assert_eq!(put(&up, &headers, CONTENT), 200);
    }
    // b knows the digest; it gets what it gets for one nobody uploaded.
    absent(&b, CONTENT, "b, of a's upload");
    absent(&b, b"nobody uploaded this", "b, of nothing");
    let wrong = Some(CONTENT.len() as u64 + 1);
    let r = block_on(a.take_upload(&d, wrong, Labels::new()));
    assert!(matches!(r, Err(Error::DigestMismatch)), "{r:?}");
    let m = take(&a, CONTENT).unwrap();
    assert_eq!(m.size, CONTENT.len() as u64);
    let stat = block_on(async { a.stat(&d).await?.meta().await }).unwrap();
    assert_eq!(stat, m);
    assert_eq!(block_on(read_blob(&a, &d)).unwrap(), CONTENT);
    absent(&a, CONTENT, "a second take");
    absent(&b, CONTENT, "b, of a's blob");
    let r = block_on(a.presign_upload(&d, 1, Duration::from_secs(60)));
    assert!(matches!(r, Err(Error::AlreadyExists(_))), "{r:?}");

    // b uploads the same bytes itself.
    let send = |s: &flob::S3Store, content: &[u8]| {
        let up = presign(s, content);
        assert_eq!(put(&up, &up.headers, content), 200);
    };
    send(&b, CONTENT);
    take(&b, CONTENT).unwrap();
    assert_eq!(block_on(read_blob(&b, &d)).unwrap(), CONTENT);

    // Sent again by a URL that has not expired: a duplicate, and gone.
    assert_eq!(put(&up, &up.headers, CONTENT), 200);
    let r = take(&a, CONTENT);
    assert!(matches!(r, Err(Error::AlreadyExists(_))), "{r:?}");
    absent(&a, CONTENT, "after a duplicate");

    // Erased with the reference, and again with neither there.
    assert_eq!(put(&up, &up.headers, CONTENT), 200);
    block_on(a.erase(&d)).unwrap();
    absent(&a, CONTENT, "after an erase");
    let r = block_on(a.stat(&d)).err();
    assert!(matches!(r, Some(Error::NotExist)), "{r:?}");
    block_on(a.erase(&d)).unwrap();
    assert_eq!(block_on(read_blob(&b, &d)).unwrap(), CONTENT);

    // Dropped, a's only.
    send(&a, b"dropped");
    send(&b, b"dropped");
    block_on(a.drop_uploads()).unwrap();
    absent(&a, b"dropped", "after a drop");
    take(&b, b"dropped").unwrap();

    // Reclaimed past the grace, not within it.
    send(&a, b"kept");
    send(&a, b"never taken");
    block_on(stores.reclaim(Duration::from_secs(600))).unwrap();
    take(&a, b"kept").unwrap();
    std::thread::sleep(Duration::from_secs(3));
    block_on(stores.reclaim(Duration::from_secs(1))).unwrap();
    absent(&a, b"never taken", "after a reclaim");
    assert_eq!(
        block_on(read_blob(&a, &Digest::from_bytes(b"kept"))).unwrap(),
        b"kept"
    );
}
