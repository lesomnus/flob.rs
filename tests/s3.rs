//! The S3 backend's own behavior on the mock S3 (`tests/common/s3mock.rs`):
//! Go's `s3_test.go`, `s3_presign_add_test.go`, `s3_namespace_upload_test.go`,
//! `s3_check_presign_test.go`, `s3_credentials_test.go` and the S3 cases of `reclaim_test.go`, ported, and the requests each operation
//! sends, in order.

#![cfg(not(target_arch = "wasm32"))]

mod common;

use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime};

use common::TempRoot;
use common::s3mock::{
    ACCESS_KEY, BUCKET, MockS3, Object, Req, Resp, base64, block_on, collect, etag, next, read_all,
    read_blob, runtime, uri_encode,
};
use flob::{
    AddMeta, Algorithm, AsyncRead, Credentials, CredentialsError, CredentialsFn, Digest, Error,
    Labels, Linker, Meta, NamespaceUploader, Namespacer, PoolLinker, PresignChecker,
    PresignedUpload, Presigner, Reclaimer, S3Config, S3DirectAdd, S3Stores, Store, Stores,
    UploadPresigner, Walker,
};

const DATA: &[u8] = b"Royale with Cheese";
const HOUR: Duration = Duration::from_secs(3600);
const MINUTE: Duration = Duration::from_secs(60);

fn labels(pairs: &[(&str, &str)]) -> Labels {
    let mut l = Labels::new();
    for (k, v) in pairs {
        l.add(k, *v);
    }
    l
}

fn add(s: &dyn Store, meta: AddMeta, content: &[u8]) -> flob::Result<Meta> {
    block_on(s.add(meta, &mut &content[..]))
}

fn add_plain(s: &dyn Store, content: &[u8]) -> flob::Result<Meta> {
    add(s, AddMeta::default(), content)
}

fn read(s: &dyn Store, d: &Digest) -> flob::Result<Vec<u8>> {
    block_on(read_blob(s, d))
}

fn stat_meta(s: &dyn Store, d: &Digest) -> flob::Result<Meta> {
    block_on(async { s.stat(d).await?.meta().await })
}

fn blob_key(d: &Digest) -> String {
    format!("blob/{}/{}", d.algorithm(), d.encoded())
}

fn trash_key(d: &Digest) -> String {
    format!("trash/{}/{}", d.algorithm(), d.encoded())
}

fn ref_key(id: &str, d: &Digest) -> String {
    format!(
        "refs/{}/{}/{}",
        flob::namespace_segment(id),
        d.algorithm(),
        d.encoded()
    )
}

fn up_key(id: &str, d: &Digest) -> String {
    ref_key(id, d).replacen("refs/", "up/", 1)
}

fn sha256(b: &[u8]) -> Vec<u8> {
    common::unhex(Digest::from_bytes(b).encoded())
}

/// A mock and a pool at its bucket's root, configured by `tweak`.
fn setup(tweak: impl FnOnce(&mut S3Config)) -> (MockS3, S3Stores) {
    let mock = MockS3::start();
    let mut config = mock.config("");
    tweak(&mut config);
    let stores = S3Stores::new(config).expect("S3 stores");
    (mock, stores)
}

/// A hook that holds the PUT of `key` until told: `reached` hears when it
/// arrives, and a send on `release` lets it through.
fn hold_put(mock: &MockS3, key: String) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
    let (reached_tx, reached) = mpsc::channel::<()>();
    let (release, release_rx) = mpsc::channel::<()>();
    let (reached_tx, release_rx) = (Mutex::new(reached_tx), Mutex::new(release_rx));
    mock.set_hook(move |req: &Req| {
        if req.method == "PUT" && req.key == key {
            reached_tx.lock().unwrap().send(()).unwrap();
            release_rx.lock().unwrap().recv().unwrap();
        }
        None
    });
    (reached, release)
}

// --- Go's TestS3Store.

#[test]
fn identical_content_across_stores_is_stored_once() {
    let (mock, stores) = setup(|_| {});
    let m1 = add_plain(&stores.s3_store("a"), DATA).unwrap();
    let m2 = add_plain(&stores.s3_store("b"), DATA).unwrap();
    assert_eq!(m1.digest, m2.digest);
    assert_eq!(mock.count_prefix("blob/"), 1);
    assert_eq!(mock.count_prefix("refs/"), 2);
}

#[test]
fn erase_removes_only_the_stores_reference() {
    let (mock, stores) = setup(|_| {});
    let (a, b) = (stores.s3_store("a"), stores.s3_store("b"));
    let added = add_plain(&a, DATA).unwrap();
    add_plain(&b, DATA).unwrap();

    block_on(a.erase(&added.digest)).unwrap();
    assert_eq!(mock.count_prefix("refs/"), 1);
    assert_eq!(mock.count_prefix("blob/"), 1);
    stat_meta(&b, &added.digest).unwrap();

    // The last reference goes; the blob stays for a reclaim.
    block_on(b.erase(&added.digest)).unwrap();
    assert_eq!(mock.count_prefix("refs/"), 0);
    assert_eq!(mock.count_prefix("blob/"), 1);
    assert!(matches!(stat_meta(&b, &added.digest), Err(Error::NotExist)));
    // Erasing what is not there is no error, as in Go.
    block_on(b.erase(&added.digest)).unwrap();

    // Adding again reuses it.
    let m2 = add_plain(&b, DATA).unwrap();
    assert_eq!(m2.digest, added.digest);
    assert_eq!(mock.count_prefix("blob/"), 1);
    assert_eq!(mock.count_prefix("refs/"), 1);
}

/// Go's "erase during an in-flight add of the same digest keeps content
/// readable": b's add has found the blob and not yet written its reference
/// when a erases the last one. The mock holds b's reference PUT to order it.
#[test]
fn erase_during_an_add_of_the_same_digest_keeps_it_readable() {
    let (mock, stores) = setup(|_| {});
    let d = Digest::from_bytes(DATA);
    add_plain(&stores.s3_store("a"), DATA).unwrap();

    let (reached, release) = hold_put(&mock, ref_key("b", &d));
    let b = stores.s3_store("b");
    let adding = runtime().spawn(async move {
        b.add(
            AddMeta {
                digest: Some(Digest::from_bytes(DATA)),
                ..AddMeta::default()
            },
            &mut &DATA[..],
        )
        .await
    });
    reached
        .recv_timeout(Duration::from_secs(5))
        .expect("b's PUT of its reference");
    block_on(stores.s3_store("a").erase(&d)).unwrap();
    release.send(()).unwrap();
    block_on(adding).unwrap().unwrap();
    mock.clear_hook();

    assert_eq!(read(&stores.s3_store("b"), &d).unwrap(), DATA);
    assert_eq!(mock.count_prefix("blob/"), 1);
}

#[test]
fn concurrent_add_erase_is_race_free() {
    let (_mock, stores) = setup(|_| {});
    let d = Digest::from_bytes(DATA);
    const N: usize = 32;
    block_on(async {
        let mut tasks = Vec::new();
        for i in 0..N {
            let s = stores.s3_store(&format!("s-{i}"));
            tasks.push(tokio::spawn(async move {
                let _ = s.add(AddMeta::default(), &mut &DATA[..]).await;
                let _ = s.erase(&Digest::from_bytes(DATA)).await;
                let _ = s.add(AddMeta::default(), &mut &DATA[..]).await;
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }
    });
    for i in 0..N {
        let s = stores.s3_store(&format!("s-{i}"));
        stat_meta(&s, &d).unwrap_or_else(|e| panic!("store {i} stat: {e}"));
        assert_eq!(
            read(&s, &d).unwrap_or_else(|e| panic!("store {i} open: {e}")),
            DATA
        );
    }
}

#[test]
fn labels_live_in_the_references_metadata() {
    let (mock, stores) = setup(|_| {});
    let s = stores.s3_store("t");
    let l = labels(&[("Media-Type", "application/json"), ("Version", "3")]);
    let added = add(
        &s,
        AddMeta {
            labels: l,
            ..AddMeta::default()
        },
        DATA,
    )
    .unwrap();
    let obj = mock.get(&ref_key("t", &added.digest)).unwrap();
    assert_eq!(obj.meta["x-amz-meta-media-type"], "application/json");
    assert_eq!(obj.meta["x-amz-meta-version"], "3");
    assert_eq!(obj.meta["x-amz-meta-flob-size"], DATA.len().to_string());
    assert!(obj.data.is_empty());

    let got = stat_meta(&s, &added.digest).unwrap();
    assert_eq!(got.labels.get("Media-Type"), Some("application/json"));
    assert_eq!(got.labels.get("Version"), Some("3"));
    assert_eq!(got.labels.len(), 2, "{:?}", got.labels);
}

/// Labels as Go reads them back: every `x-amz-meta-*` header, its name
/// canonicalized whole, several values joined by commas when written, the
/// reserved size entry aside.
#[test]
fn labels_read_back_as_go_reads_them() {
    let (mock, stores) = setup(|_| {});
    let s = stores.s3_store("t");
    let mut l = Labels::new();
    l.insert("raw_key", vec!["v".into()]);
    l.insert("lower-case", vec!["a".into(), "b".into()]);
    l.insert("Flob-Size", vec!["99".into()]);
    let m = add(
        &s,
        AddMeta {
            labels: l,
            ..AddMeta::default()
        },
        DATA,
    )
    .unwrap();
    let mut obj = mock.get(&ref_key("t", &m.digest)).unwrap();
    assert_eq!(obj.meta["x-amz-meta-lower-case"], "a,b");
    assert_eq!(obj.meta["x-amz-meta-raw_key"], "v");
    // A label named like the reserved entry is overwritten by it.
    assert_eq!(obj.meta["x-amz-meta-flob-size"], DATA.len().to_string());

    // A header written by hand, as S3 would give it back.
    obj.meta.insert("x-amz-meta-some_key".into(), "x".into());
    mock.put(&ref_key("t", &m.digest), obj);
    let got = stat_meta(&s, &m.digest).unwrap();
    assert_eq!(got.size, DATA.len() as u64);
    assert_eq!(got.labels.raw("Lower-Case"), Some(&["a,b".to_owned()][..]));
    assert_eq!(got.labels.raw("Raw_key"), Some(&["v".to_owned()][..]));
    assert_eq!(got.labels.raw("Some_key"), Some(&["x".to_owned()][..]));
    assert!(got.labels.raw("Flob-Size").is_none());
}

#[test]
fn presign_open_is_gated_per_store() {
    let (_mock, stores) = setup(|_| {});
    let added = add_plain(&stores.s3_store("a"), DATA).unwrap();
    let b = stores.s3_store("b");
    assert!(matches!(
        block_on(b.presign_open(&added.digest, MINUTE)),
        Err(Error::NotExist)
    ));
    let a = stores.s3_store("a");
    let (url, m) = block_on(a.presign_open(&added.digest, MINUTE)).unwrap();
    assert_eq!(m.digest, added.digest);
    assert_eq!(m.size, DATA.len() as u64);
    assert!(
        url.contains("X-Amz-Signature=") && url.contains("/blob/"),
        "{url}"
    );
    // The URL downloads the bytes; the mock verifies its signature.
    let got = block_on(async {
        let res = common::s3mock::http().get(&url).send().await.unwrap();
        assert_eq!(res.status(), 200);
        res.bytes().await.unwrap()
    });
    assert_eq!(&got[..], DATA);
}

/// Presigned URLs are built from the public endpoint, parsed as Go parses an
/// endpoint: a bare `host:port` is HTTPS, a path is dropped.
#[test]
fn presign_uses_the_public_endpoint() {
    let mock = MockS3::start();
    add_plain(&mock.stores("").s3_store("a"), DATA).unwrap();
    for (endpoint, want) in [
        ("localhost:9000", "https://localhost:9000/"),
        ("10.0.0.5:9000", "https://10.0.0.5:9000/"),
        ("192.168.1.10:9000", "https://192.168.1.10:9000/"),
        ("http://minio:9000", "http://minio:9000/"),
        ("https://cdn.example.com", "https://cdn.example.com/"),
        (
            "https://cdn.example.com/ignored/path",
            "https://cdn.example.com/",
        ),
    ] {
        let mut config = mock.config("");
        config.public_endpoint = endpoint.into();
        let stores = S3Stores::new(config).unwrap_or_else(|e| panic!("{endpoint}: {e}"));
        let (url, _) = block_on(
            stores
                .s3_store("a")
                .presign_open(&Digest::from_bytes(DATA), MINUTE),
        )
        .unwrap();
        assert!(
            url.starts_with(&format!("{want}{BUCKET}/blob/sha256/")),
            "{endpoint}: {url}"
        );
    }
}

#[test]
fn a_pool_needs_a_bucket_and_a_prefix_a_url_keeps() {
    assert!(S3Stores::new(S3Config::default()).is_err());
    for prefix in ["a/../b", "./a", "a/."] {
        let config = S3Config {
            bucket: "b".into(),
            prefix: prefix.into(),
            ..S3Config::default()
        };
        assert!(S3Stores::new(config).is_err(), "{prefix}");
    }
    let stores = S3Stores::new(S3Config {
        bucket: "b".into(),
        prefix: "a.b/..c".into(),
        ..S3Config::default()
    })
    .unwrap();
    assert_eq!(stores.prefix(), "a.b/..c/");
    assert_eq!(stores.bucket(), "b");
}

// --- Go's TestS3Link*.

#[test]
fn link_only_transfers_the_reference() {
    let (mock, stores) = setup(|_| {});
    let (source, dest) = (stores.s3_store("source"), stores.s3_store("dest"));
    let added = add(
        &source,
        AddMeta {
            labels: labels(&[("Owner", "source")]),
            ..AddMeta::default()
        },
        b"content",
    )
    .unwrap();
    mock.take_log();
    let linked = block_on(dest.link(&added.digest, &source)).unwrap();
    assert_eq!(linked.digest, added.digest);
    assert_eq!(linked.size, 7);
    assert_eq!(linked.labels.get("Owner"), Some("source"));
    let log = mock.take_log();
    let calls: Vec<String> = log
        .iter()
        .map(|l| format!("{} {}", l.req.method, l.req.key))
        .collect();
    assert_eq!(
        calls,
        [
            format!("HEAD {}", ref_key("source", &added.digest)),
            format!("PUT {}", ref_key("dest", &added.digest)),
        ]
    );
    assert!(log[1].req.body.is_empty());
    assert_eq!(log[1].req.header("if-none-match"), Some("*"));

    block_on(source.erase(&added.digest)).unwrap();
    let (mut r, mut info) = block_on(dest.open(&added.digest)).unwrap();
    assert_eq!(block_on(read_all(&mut r)).unwrap(), b"content");
    assert_eq!(
        block_on(info.labels()).unwrap().get("Owner"),
        Some("source")
    );
}

#[test]
fn link_visibility_and_duplicates() {
    let (mock, stores) = setup(|_| {});
    let (source, dest) = (stores.s3_store("source"), stores.s3_store("dest"));
    let m = add(
        &source,
        AddMeta {
            labels: labels(&[("Owner", "source")]),
            ..AddMeta::default()
        },
        b"content",
    )
    .unwrap();
    let missing = stores.s3_store("missing");
    assert!(matches!(
        block_on(dest.link(&m.digest, &missing)),
        Err(Error::NotExist)
    ));
    assert!(matches!(stat_meta(&dest, &m.digest), Err(Error::NotExist)));

    // Twelve at once: one wins.
    let results: Vec<flob::Result<Meta>> = block_on(async {
        let mut tasks = Vec::new();
        for _ in 0..12 {
            let (source, dest, d) = (source.clone(), dest.clone(), m.digest.clone());
            tasks.push(tokio::spawn(async move { dest.link(&d, &source).await }));
        }
        let mut out = Vec::new();
        for t in tasks {
            out.push(t.await.unwrap());
        }
        out
    });
    assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
    for r in &results {
        assert!(matches!(r, Ok(_) | Err(Error::AlreadyExists(_))), "{r:?}");
    }

    block_on(dest.label(&m.digest, labels(&[("Owner", "dest")]))).unwrap();
    for from in [&source, &dest] {
        assert!(matches!(
            block_on(dest.link(&m.digest, from)),
            Err(Error::AlreadyExists(_))
        ));
    }
    assert_eq!(
        stat_meta(&dest, &m.digest).unwrap().labels.get("Owner"),
        Some("dest")
    );
    // The source's absence is told before the duplicate.
    assert!(matches!(
        block_on(dest.link(&m.digest, &missing)),
        Err(Error::NotExist)
    ));

    // Another pool, even of the same bucket and configuration, and another
    // backend.
    let (_other_mock, other) = setup(|_| {});
    let same_config = S3Stores::new(mock.config("")).unwrap();
    let mem = flob::MemStores::new();
    for from in [
        other.store("source"),
        same_config.store("source"),
        mem.store("source"),
    ] {
        assert!(matches!(
            block_on(dest.link(&m.digest, &*from)),
            Err(Error::IncompatibleStore)
        ));
    }
    // A clone is the same pool.
    let third = stores.clone().s3_store("third");
    block_on(third.link(&m.digest, &source)).unwrap();
}

#[test]
fn link_conditional_conflict_is_an_error() {
    let (mock, stores) = setup(|_| {});
    let source = stores.s3_store("source");
    let m = add_plain(&source, b"content").unwrap();
    mock.set_hook(|req| {
        (req.method == "PUT" && req.header("if-none-match") == Some("*"))
            .then(|| Resp::error(409, "OperationAborted"))
    });
    let err = block_on(stores.s3_store("dest").link(&m.digest, &source)).unwrap_err();
    assert!(matches!(err, Error::Other(_)), "{err:?}");
    assert!(err.to_string().contains("409"), "{err}");
}

// --- Go's TestS3WalkPages and TestS3EnumerationStops.

fn list_page(keys: &[&str], prefixes: &[&str], next: &str) -> Resp {
    let mut body = String::from("<ListBucketResult><EncodingType>url</EncodingType>");
    body.push_str(&format!("<IsTruncated>{}</IsTruncated>", !next.is_empty()));
    if !next.is_empty() {
        body.push_str(&format!(
            "<NextContinuationToken>{}</NextContinuationToken>",
            next.replace('&', "&amp;")
        ));
    }
    for k in keys {
        body.push_str(&format!(
            "<Contents><Key>{}</Key><LastModified>2026-09-15T12:00:00.123Z</LastModified><Size>0</Size></Contents>",
            uri_encode(k, false)
        ));
    }
    for p in prefixes {
        body.push_str(&format!(
            "<CommonPrefixes><Prefix>{}</Prefix></CommonPrefixes>",
            uri_encode(p, false)
        ));
    }
    body.push_str("</ListBucketResult>");
    Resp::xml(body)
}

#[test]
fn walk_pages() {
    let (mock, stores) = setup(|_| {});
    let d = Digest::from_bytes(b"hello");
    let erased = Digest::from_bytes(b"erased");
    let reference = |d: &Digest| format!("refs/~YS9i/{}/{}", d.algorithm(), d.encoded());
    let (rd, re) = (reference(&d), reference(&erased));
    let lists = Arc::new(Mutex::new(Vec::<String>::new()));
    let heads = Arc::new(AtomicUsize::new(0));
    {
        let (lists, heads, erased) = (lists.clone(), heads.clone(), erased.clone());
        mock.set_hook(move |req| match req.method.as_str() {
            "GET" => {
                let request = format!(
                    "{}|{}|{}|{}",
                    req.q("prefix").unwrap_or(""),
                    req.q("delimiter").unwrap_or(""),
                    req.q("continuation-token").unwrap_or(""),
                    req.q("encoding-type").unwrap_or(""),
                );
                lists.lock().unwrap().push(request.clone());
                let extra = format!("{rd}/extra");
                Some(match request.as_str() {
                    "refs/~YS9i/|||url" => {
                        list_page(&[&rd, "refs/~YS9i/sha256/bad", &extra], &[], "next+/=&")
                    }
                    "refs/~YS9i/||next+/=&|url" => list_page(&[&re], &[], ""),
                    "refs/|/||url" => list_page(
                        &["refs/stray"],
                        &["refs/~YS9i/", "refs/other/", "refs/~YQ/"],
                        "next+/=&",
                    ),
                    "refs/|/|next+/=&|url" => list_page(&[], &["refs/~/"], ""),
                    _ => Resp::error(400, "UnexpectedList"),
                })
            }
            "HEAD" => {
                heads.fetch_add(1, Ordering::Relaxed);
                if req.key.contains(erased.encoded()) {
                    return Some(Resp::error(404, "NoSuchKey"));
                }
                Some(Resp {
                    status: 200,
                    headers: vec![
                        ("x-amz-meta-flob-size".into(), "5".into()),
                        ("x-amz-meta-owner".into(), "value".into()),
                    ],
                    ..Resp::default()
                })
            }
            _ => Some(Resp::error(400, "UnexpectedBlobIO")),
        });
    }
    let s = stores.s3_store("a/b");
    let mut walk = s.walk();
    let mut infos = block_on(collect(&mut walk));
    drop(walk);
    assert_eq!(infos.len(), 2, "{:?}", lists.lock().unwrap());
    assert_eq!(infos[0].digest(), &d);
    assert_eq!(infos[1].digest(), &erased);
    assert_eq!(lists.lock().unwrap().len(), 2);
    assert_eq!(heads.load(Ordering::Relaxed), 0);

    let listed = SystemTime::UNIX_EPOCH + Duration::from_millis(1_789_473_600_123);
    assert_eq!(block_on(infos[0].added()).unwrap(), listed);
    assert_eq!(
        heads.load(Ordering::Relaxed),
        0,
        "the listing's time needs no HEAD"
    );
    assert_eq!(block_on(infos[0].size()).unwrap(), 5);
    assert_eq!(
        block_on(infos[0].labels()).unwrap().get("owner"),
        Some("value")
    );
    assert_eq!(
        heads.load(Ordering::Relaxed),
        1,
        "size and labels share one HEAD"
    );
    assert!(matches!(block_on(infos[1].size()), Err(Error::NotExist)));

    lists.lock().unwrap().clear();
    heads.store(0, Ordering::Relaxed);
    let mut ns = stores.namespaces();
    let mut got = block_on(collect(&mut ns));
    drop(ns);
    got.sort();
    assert_eq!(got, ["", "a/b", "other"]);
    assert_eq!(lists.lock().unwrap().len(), 2);
    assert_eq!(heads.load(Ordering::Relaxed), 0);
}

#[test]
fn enumeration_stops() {
    for mode in [
        "break",
        "missing-token",
        "repeated-token",
        "bad-xml",
        "http-error",
        "bad-escape",
        "bad-root",
    ] {
        let (mock, stores) = setup(|_| {});
        let calls = Arc::new(AtomicUsize::new(0));
        {
            let calls = calls.clone();
            mock.set_hook(move |_req| {
                calls.fetch_add(1, Ordering::Relaxed);
                let page = |token: &str, prefix: &str, enc: &str| {
                    Resp::xml(format!(
                        "<ListBucketResult>{enc}<IsTruncated>true</IsTruncated>{token}<CommonPrefixes><Prefix>{prefix}</Prefix></CommonPrefixes></ListBucketResult>"
                    ))
                };
                let same = "<NextContinuationToken>same</NextContinuationToken>";
                Some(match mode {
                    "http-error" => Resp::status(503),
                    "bad-xml" => Resp::xml("<broken>".into()),
                    "bad-root" => Resp::xml("<Error><Code>X</Code></Error>".into()),
                    "bad-escape" => page(same, "%bad%", "<EncodingType>url</EncodingType>"),
                    "missing-token" => page("", "refs/a/", ""),
                    _ => page(same, "refs/a/", ""),
                })
            });
        }
        let (mut values, mut errs) = (0, 0);
        block_on(async {
            let mut ns = stores.namespaces();
            while let Some(item) = next(&mut ns).await {
                match item {
                    Ok(_) => {
                        values += 1;
                        if mode == "break" {
                            break;
                        }
                    }
                    Err(_) => errs += 1,
                }
            }
        });
        let calls = calls.load(Ordering::Relaxed);
        if mode == "break" {
            assert_eq!((values, errs, calls), (1, 0, 1), "{mode}");
        } else {
            assert_eq!(errs, 1, "{mode}: values {values}, calls {calls}");
        }
        if mode == "repeated-token" {
            assert_eq!(calls, 2, "{mode}");
        }
    }
}

// --- Go's TestS3StoreLazyRanges and TestS3StoreLazyMissingAndReplacement.

async fn seek(r: &mut dyn flob::BlobReader, pos: std::io::SeekFrom) -> std::io::Result<u64> {
    core::future::poll_fn(|cx| Pin::new(&mut *r).poll_seek(cx, pos)).await
}

async fn read_exact(r: &mut dyn flob::BlobReader, buf: &mut [u8]) -> std::io::Result<()> {
    let mut n = 0;
    while n < buf.len() {
        let k = core::future::poll_fn(|cx| Pin::new(&mut *r).poll_read(cx, &mut buf[n..])).await?;
        if k == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        n += k;
    }
    Ok(())
}

#[test]
fn lazy_ranges() {
    use std::io::SeekFrom;
    let (mock, stores) = setup(|_| {});
    let s = stores.s3_store("t");
    const CONTENT: &[u8] = b"0123456789abcdefghijklmnopqrstuvwxyz";
    let m = add_plain(&s, CONTENT).unwrap();
    mock.take_log();
    block_on(async {
        let (mut r, mut info) = s.open(&m.digest).await.unwrap();
        assert_eq!(info.size().await.unwrap(), CONTENT.len() as u64);
        seek(&mut *r, SeekFrom::End(0)).await.unwrap();
        seek(&mut *r, SeekFrom::Start(0)).await.unwrap();
        let methods: Vec<String> = mock.take_log().into_iter().map(|l| l.req.method).collect();
        assert_eq!(methods, ["HEAD", "HEAD"]);
        let mut b = [0u8; 4];
        read_exact(&mut *r, &mut b).await.unwrap();
        assert_eq!(&b, &CONTENT[..4]);
        seek(&mut *r, SeekFrom::End(-5)).await.unwrap();
        assert_eq!(
            read_all(&mut r).await.unwrap(),
            &CONTENT[CONTENT.len() - 5..]
        );
    });
    let gets: Vec<Req> = mock
        .take_log()
        .into_iter()
        .filter(|l| l.req.method == "GET")
        .map(|l| l.req)
        .collect();
    let ranges: Vec<&str> = gets
        .iter()
        .map(|r| r.header("range").unwrap_or(""))
        .collect();
    assert_eq!(ranges, ["bytes=0-35", "bytes=31-35"]);
    for g in &gets {
        assert_eq!(g.header("if-match"), Some(etag(CONTENT).as_str()));
        assert_eq!(g.header("accept-encoding"), Some("identity"));
    }
}

#[test]
fn lazy_missing_and_replacement() {
    for mode in [
        "missing before open",
        "missing before read",
        "replaced before read",
        "size mismatch",
        "encoded",
        "empty",
    ] {
        let (mock, stores) = setup(|_| {});
        let s = stores.s3_store("t");
        let content: &[u8] = if mode == "empty" { b"" } else { b"content" };
        let m = add_plain(&s, content).unwrap();
        let key = blob_key(&m.digest);
        let mut obj = mock.get(&key).unwrap();
        match mode {
            "missing before open" => mock.remove(&key),
            "size mismatch" => {
                obj.data = b"x".to_vec();
                mock.put(&key, obj.clone());
            }
            "encoded" => {
                obj.content_encoding = "gzip".into();
                mock.put(&key, obj.clone());
            }
            _ => {}
        }
        let opened = block_on(s.open(&m.digest));
        match mode {
            "missing before open" => {
                assert!(matches!(opened, Err(Error::NotExist)), "{mode}");
                continue;
            }
            "size mismatch" | "encoded" => {
                assert!(opened.is_err(), "{mode}: accepted");
                continue;
            }
            _ => {}
        }
        let (mut r, _) = opened.unwrap();
        match mode {
            "missing before read" => mock.remove(&key),
            "replaced before read" => {
                obj.data = b"changed".to_vec();
                mock.put(&key, obj.clone());
            }
            _ => {}
        }
        let got = block_on(read_all(&mut r));
        match mode {
            "empty" => assert_eq!(got.unwrap(), b""),
            "missing before read" => {
                let e = got.unwrap_err();
                assert_eq!(e.kind(), std::io::ErrorKind::NotFound, "{mode}: {e}");
            }
            _ => assert!(got.is_err(), "{mode}: read {got:?}"),
        }
    }
}

// --- Go's TestS3SpoolDir and TestS3DirectAdd.

/// A reader that notes what a directory holds when it is first read: the
/// spool file, if the add spools (Go's `spoolWatch`).
struct SpoolWatch {
    data: Vec<u8>,
    pos: usize,
    dir: PathBuf,
    seen: Option<Vec<String>>,
}

impl SpoolWatch {
    fn new(data: &[u8], dir: &Path) -> SpoolWatch {
        SpoolWatch {
            data: data.to_vec(),
            pos: 0,
            dir: dir.to_owned(),
            seen: None,
        }
    }
}

impl AsyncRead for SpoolWatch {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<std::io::Result<usize>> {
        if self.seen.is_none() {
            let mut names: Vec<String> = std::fs::read_dir(&self.dir)
                .map(|rd| {
                    rd.map(|e| e.unwrap().file_name().into_string().unwrap())
                        .collect()
                })
                .unwrap_or_default();
            names.sort();
            self.seen = Some(names);
        }
        let n = buf.len().min(self.data.len() - self.pos);
        let pos = self.pos;
        buf[..n].copy_from_slice(&self.data[pos..pos + n]);
        self.pos += n;
        Poll::Ready(Ok(n))
    }
}

#[test]
fn spool_dir() {
    let tmp = TempRoot::new("s3-spool");
    let dir = tmp.sub("spool");
    std::fs::create_dir(&dir).unwrap();
    let (_mock, stores) = setup(|c| c.spool_dir = Some(dir.clone()));
    let mut w = SpoolWatch::new(b"spooled", &dir);
    block_on(stores.s3_store("ns").add(AddMeta::default(), &mut w)).unwrap();
    let seen = w.seen.unwrap();
    assert_eq!(seen.len(), 1, "{seen:?}");
    assert!(seen[0].starts_with("flob-s3-"), "{seen:?}");
    assert_eq!(
        std::fs::read_dir(&dir).unwrap().count(),
        0,
        "the spool file stayed"
    );

    let missing = tmp.sub("missing");
    let (_mock, stores) = setup(|c| c.spool_dir = Some(missing.clone()));
    let err = add_plain(&stores.s3_store("ns"), b"x").unwrap_err();
    assert!(err.to_string().contains(missing.to_str().unwrap()), "{err}");
}

struct DirectEnv {
    mock: MockS3,
    stores: S3Stores,
    spool: PathBuf,
    _tmp: TempRoot,
}

fn direct_env(mode: S3DirectAdd, prepare: impl FnOnce(&MockS3)) -> DirectEnv {
    let tmp = TempRoot::new("s3-direct");
    let spool = tmp.sub("spool");
    std::fs::create_dir(&spool).unwrap();
    let mock = MockS3::start();
    prepare(&mock);
    let mut config = mock.config("");
    config.spool_dir = Some(spool.clone());
    config.direct_add = mode;
    let stores = S3Stores::new(config).unwrap();
    DirectEnv {
        mock,
        stores,
        spool,
        _tmp: tmp,
    }
}

impl DirectEnv {
    /// Adds `data` to `ns` under its digest and `size`, and answers what the
    /// spool held while it was read.
    fn add(&self, ns: &str, data: &[u8], size: u64) -> (Vec<String>, flob::Result<Meta>) {
        let mut w = SpoolWatch::new(data, &self.spool);
        let m = block_on(self.stores.s3_store(ns).add(
            AddMeta {
                digest: Some(Digest::from_bytes(data)),
                size: Some(size),
                ..AddMeta::default()
            },
            &mut w,
        ));
        (w.seen.unwrap_or_default(), m)
    }

    fn unsigned_puts(&self) -> usize {
        self.mock.state.unsigned_puts.load(Ordering::Relaxed)
    }
}

const STREAMED: &[u8] = b"streamed straight to the bucket";

#[test]
fn direct_add_streams_a_known_sha256_blob() {
    let e = direct_env(S3DirectAdd::Probe, |_| {});
    let (seen, m) = e.add("ns", STREAMED, STREAMED.len() as u64);
    let m = m.unwrap();
    assert!(seen.is_empty(), "{seen:?}");
    assert_eq!(e.unsigned_puts(), 1);
    assert_eq!(m.size, STREAMED.len() as u64);
    assert_eq!(
        e.mock.count_prefix("probe/"),
        0,
        "the probe left its object"
    );
    // The streamed PUT: UNSIGNED-PAYLOAD with the checksum, signed.
    let log = e.mock.take_log();
    let put = log
        .iter()
        .find(|l| l.req.method == "PUT" && l.req.key.starts_with("blob/"))
        .unwrap();
    assert_eq!(
        put.req.header("x-amz-content-sha256"),
        Some("UNSIGNED-PAYLOAD")
    );
    assert_eq!(
        put.req.header("x-amz-checksum-sha256").map(str::to_owned),
        Some(base64(&sha256(STREAMED)))
    );
    assert!(
        put.req
            .header("authorization")
            .unwrap()
            .contains("x-amz-checksum-sha256")
    );
    assert_eq!(read(&e.stores.s3_store("ns"), &m.digest).unwrap(), STREAMED);
}

#[test]
fn direct_add_spools_anything_else() {
    let e = direct_env(S3DirectAdd::Probe, |_| {});
    let n = STREAMED.len() as u64;
    let content = |tag: &[u8]| [STREAMED, tag].concat();
    for (name, data, meta) in [
        (
            "no digest",
            content(b"1"),
            AddMeta {
                size: Some(n + 1),
                ..AddMeta::default()
            },
        ),
        (
            "no size",
            content(b"2"),
            AddMeta {
                digest: Some(Digest::from_bytes(&content(b"2"))),
                ..AddMeta::default()
            },
        ),
        (
            "sha512",
            content(b"3"),
            AddMeta {
                digest: Some(Algorithm::Sha512.digest(&content(b"3"))),
                size: Some(n + 1),
                ..AddMeta::default()
            },
        ),
        (
            "size zero",
            content(b"4"),
            AddMeta {
                digest: Some(Digest::from_bytes(&content(b"4"))),
                size: Some(0),
                ..AddMeta::default()
            },
        ),
    ] {
        let mut w = SpoolWatch::new(&data, &e.spool);
        block_on(e.stores.s3_store(name).add(meta, &mut w))
            .unwrap_or_else(|err| panic!("{name}: {err}"));
        assert_eq!(w.seen.unwrap().len(), 1, "{name}");
    }
    assert_eq!(e.unsigned_puts(), 0);
}

fn add_upper(e: &DirectEnv) -> flob::Result<Meta> {
    let upper = STREAMED.to_ascii_uppercase();
    block_on(e.stores.s3_store("ns").add(
        AddMeta {
            digest: Some(Digest::from_bytes(STREAMED)),
            size: Some(STREAMED.len() as u64),
            ..AddMeta::default()
        },
        &mut &upper[..],
    ))
}

#[test]
fn direct_add_wrong_content_is_refused_by_the_service() {
    let e = direct_env(S3DirectAdd::Probe, |_| {});
    let r = add_upper(&e);
    assert!(matches!(r, Err(Error::DigestMismatch)), "{r:?}");
    assert_eq!(e.unsigned_puts(), 1);
    assert_eq!(e.mock.count(), 0);
}

#[test]
fn direct_add_size_not_the_length_is_a_mismatch() {
    let n = STREAMED.len() as u64;
    for (name, size) in [("short", n + 1), ("long", n - 1)] {
        let e = direct_env(S3DirectAdd::Probe, |_| {});
        let (_, r) = e.add("ns", STREAMED, size);
        assert!(matches!(r, Err(Error::DigestMismatch)), "{name}: {r:?}");
        assert_eq!(e.mock.count_prefix("refs/"), 0, "{name}");
    }
}

#[test]
fn direct_add_content_in_the_bucket_is_only_verified() {
    let e = direct_env(S3DirectAdd::Never, |_| {});
    e.add("a", STREAMED, 0).1.unwrap();
    let (seen, m) = e.add("b", STREAMED, 0);
    let m = m.unwrap();
    assert!(seen.is_empty(), "{seen:?}");
    assert_eq!(m.size, STREAMED.len() as u64);

    let upper = STREAMED.to_ascii_uppercase();
    let mut r = &upper[..];
    let got = block_on(e.stores.s3_store("c").add(
        AddMeta {
            digest: Some(m.digest.clone()),
            ..AddMeta::default()
        },
        &mut r,
    ));
    assert!(matches!(got, Err(Error::DigestMismatch)), "{got:?}");
    assert!(r.is_empty(), "add c did not read to the end");
    assert!(matches!(
        stat_meta(&e.stores.s3_store("c"), &m.digest),
        Err(Error::NotExist)
    ));
}

#[test]
fn direct_add_probe_finds_a_service_that_ignores_the_checksum() {
    let e = direct_env(S3DirectAdd::Probe, |m| {
        m.state.ignore_checksum.store(true, Ordering::Relaxed)
    });
    let (seen, m) = e.add("ns", STREAMED, STREAMED.len() as u64);
    m.unwrap();
    assert_eq!(seen.len(), 1, "{seen:?}");
    assert_eq!(e.unsigned_puts(), 0);
    assert_eq!(e.mock.count_prefix("probe/"), 0);
}

#[test]
fn direct_add_probe_needs_no_permission_to_delete() {
    let e = direct_env(S3DirectAdd::Probe, |m| {
        m.set_hook(|req| (req.method == "DELETE").then(|| Resp::error(403, "AccessDenied")))
    });
    let (seen, m) = e.add("ns", STREAMED, STREAMED.len() as u64);
    m.unwrap();
    assert!(seen.is_empty(), "{seen:?}");
    assert_eq!(e.mock.count_prefix("probe/"), 1);
}

#[test]
fn direct_add_probe_without_an_answer_is_tried_again() {
    let fail = Arc::new(AtomicBool::new(true));
    let f = fail.clone();
    let e = direct_env(S3DirectAdd::Probe, move |m| {
        m.set_hook(move |req| {
            (f.load(Ordering::Relaxed) && req.key.starts_with("probe/")).then(|| Resp::status(503))
        })
    });
    let (seen, m) = e.add("a", STREAMED, STREAMED.len() as u64);
    m.unwrap();
    assert_eq!(seen.len(), 1);
    fail.store(false, Ordering::Relaxed);
    let more = [STREAMED, b"!"].concat();
    let (seen, m) = e.add("b", &more, more.len() as u64);
    m.unwrap();
    assert!(seen.is_empty(), "{seen:?}");
}

#[test]
fn direct_add_always_streams_and_takes_back_what_an_ignoring_service_stored() {
    let e = direct_env(S3DirectAdd::Always, |m| {
        m.state.ignore_checksum.store(true, Ordering::Relaxed)
    });
    let r = add_upper(&e);
    assert!(matches!(r, Err(Error::DigestMismatch)), "{r:?}");
    assert_eq!(e.mock.count(), 0);
    assert_eq!(e.unsigned_puts(), 1);
    assert!(e.mock.calls().iter().all(|c| !c.contains("probe/")));
}

#[test]
fn direct_add_never_streams() {
    let e = direct_env(S3DirectAdd::Never, |_| {});
    let (seen, m) = e.add("ns", STREAMED, STREAMED.len() as u64);
    m.unwrap();
    assert_eq!(seen.len(), 1);
    assert_eq!(e.unsigned_puts(), 0);
}

/// A reader that fails part way: neither a stream nor a spool leaves
/// anything behind, and the reader's error is the add's.
#[test]
fn a_failing_reader_leaves_nothing() {
    struct Failing(usize);
    impl AsyncRead for Failing {
        fn poll_read(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
            buf: &mut [u8],
        ) -> Poll<std::io::Result<usize>> {
            if self.0 == 0 {
                return Poll::Ready(Err(std::io::Error::other("reader broke")));
            }
            let n = buf.len().min(self.0);
            buf[..n].fill(b'x');
            self.0 -= n;
            Poll::Ready(Ok(n))
        }
    }
    for mode in [S3DirectAdd::Always, S3DirectAdd::Never] {
        let e = direct_env(mode, |_| {});
        let r = block_on(e.stores.s3_store("ns").add(
            AddMeta {
                digest: Some(Digest::from_bytes(&[b'x'; 1_000_000])),
                size: Some(1_000_000),
                ..AddMeta::default()
            },
            &mut Failing(500_000),
        ));
        let err = r.unwrap_err();
        assert!(err.to_string().contains("reader broke"), "{mode:?}: {err}");
        assert_eq!(e.mock.count(), 0, "{mode:?}");
        assert_eq!(std::fs::read_dir(&e.spool).unwrap().count(), 0, "{mode:?}");
    }
}

// --- Go's TestS3PresignAdd, TestS3PresignAddReclaim and
// TestS3LinkPoolRefusesAnEncodedBlob.

const UPLOADED: &[u8] = b"uploaded by the client itself";

fn presign(e: &DirectEnv, ns: &str) -> PresignedUpload {
    let up = block_on(e.stores.s3_store(ns).presign_add(
        &Digest::from_bytes(UPLOADED),
        UPLOADED.len() as u64,
        MINUTE,
    ))
    .expect("presign add");
    assert!(
        !up.pooled && up.method == "PUT" && !up.url.is_empty(),
        "{up:?}"
    );
    up
}

/// A one-chunk body stream, so that the `Content-Length` sent is the one the
/// headers say rather than the body's own.
struct Once(Option<Vec<u8>>);

impl flob::Stream for Once {
    type Item = std::io::Result<Vec<u8>>;
    fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Ready(self.0.take().map(Ok))
    }
}

/// Sends `body` to the upload as a client would, with `headers` in place of
/// the upload's own when given, and answers the status (0 when the request
/// did not get an answer: a body that does not fill its length).
fn send(up: &PresignedUpload, headers: Option<Headers>, body: &[u8]) -> u16 {
    let headers = headers.unwrap_or_else(|| up.headers.clone());
    block_on(async {
        let client = common::s3mock::http();
        let mut req = client.request(up.method.parse().unwrap(), &up.url);
        for (n, v) in &headers {
            req = req.header(n, v);
        }
        req = req.body(reqwest::Body::wrap_stream(Once(Some(body.to_vec()))));
        match req.send().await {
            Ok(res) => res.status().as_u16(),
            Err(_) => 0,
        }
    })
}

/// Request headers, by name and value, in order.
type Headers = Vec<(String, String)>;

fn with(up: &PresignedUpload, name: &str, value: Option<&str>) -> Headers {
    let mut h: Vec<(String, String)> = up
        .headers
        .iter()
        .filter(|(n, _)| !n.eq_ignore_ascii_case(name))
        .cloned()
        .collect();
    if let Some(v) = value {
        h.push((name.to_owned(), v.to_owned()));
    }
    h
}

#[test]
fn presign_add_signs_the_checksum_and_the_length() {
    let e = direct_env(S3DirectAdd::Probe, |_| {});
    let up = presign(&e, "ns");
    let url = reqwest::Url::parse(&up.url).unwrap();
    let q = |name: &str| {
        url.query_pairs()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.into_owned())
    };
    assert_eq!(
        q("X-Amz-SignedHeaders").as_deref(),
        Some("content-length;content-type;host;if-none-match;x-amz-checksum-sha256")
    );
    let h = |name: &str| {
        up.headers
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, v)| v.clone())
    };
    assert_eq!(h("X-Amz-Checksum-Sha256"), Some(base64(&sha256(UPLOADED))));
    assert_eq!(h("Content-Length"), Some(UPLOADED.len().to_string()));
    assert_eq!(
        h("Content-Type").as_deref(),
        Some("application/octet-stream")
    );
    assert_eq!(h("If-None-Match").as_deref(), Some("*"));
    assert!(
        url.path()
            .ends_with(&format!("/{}", blob_key(&Digest::from_bytes(UPLOADED))))
    );
}

#[test]
fn presign_add_right_bytes_are_stored_and_found_once_linked() {
    let e = direct_env(S3DirectAdd::Probe, |_| {});
    let d = Digest::from_bytes(UPLOADED);
    let up = presign(&e, "ns");
    assert_eq!(send(&up, None, UPLOADED), 200);
    assert!(e.mock.has(&blob_key(&d)));
    assert_eq!(e.mock.count_prefix("refs/"), 0);
    let s = e.stores.s3_store("ns");
    assert!(matches!(stat_meta(&s, &d), Err(Error::NotExist)));

    let m =
        block_on(s.link_pool(&d, Some(UPLOADED.len() as u64), labels(&[("Owner", "ns")]))).unwrap();
    assert_eq!(m.size, UPLOADED.len() as u64);
    assert_eq!(m.labels.get("Owner"), Some("ns"));
    assert_eq!(stat_meta(&s, &d).unwrap().size, UPLOADED.len() as u64);
    assert_eq!(read(&s, &d).unwrap(), UPLOADED);
    let (url, pm) = block_on(s.presign_open(&d, MINUTE)).unwrap();
    assert_eq!(pm.size, UPLOADED.len() as u64);
    let got = block_on(async {
        common::s3mock::http()
            .get(&url)
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap()
    });
    assert_eq!(&got[..], UPLOADED);
    assert!(matches!(
        stat_meta(&e.stores.s3_store("other"), &d),
        Err(Error::NotExist)
    ));
}

#[test]
fn presign_add_the_service_refuses_what_was_not_signed() {
    let e = direct_env(S3DirectAdd::Probe, |_| {});
    let d = Digest::from_bytes(UPLOADED);
    let up = presign(&e, "ns");
    let other = UPLOADED.to_ascii_uppercase();
    let n = UPLOADED.len();
    let other_sum = base64(&sha256(&other));
    let (fewer, more) = ((n - 1).to_string(), (n + 1).to_string());
    let cases: Vec<(&str, Option<Headers>, Vec<u8>, u16)> = vec![
        ("other bytes of the same length", None, other.clone(), 400),
        (
            "other bytes with their own checksum",
            Some(with(&up, "X-Amz-Checksum-Sha256", Some(&other_sum))),
            other.clone(),
            403,
        ),
        (
            "other bytes without the checksum",
            Some(with(&up, "X-Amz-Checksum-Sha256", None)),
            other.clone(),
            403,
        ),
        (
            "fewer bytes",
            Some(with(&up, "Content-Length", Some(&fewer))),
            UPLOADED[..n - 1].to_vec(),
            403,
        ),
        (
            "more bytes",
            Some(with(&up, "Content-Length", Some(&more))),
            [UPLOADED, b"!"].concat(),
            403,
        ),
        (
            "another content type",
            Some(with(&up, "Content-Type", Some("text/html"))),
            UPLOADED.to_vec(),
            403,
        ),
        (
            "no If-None-Match",
            Some(with(&up, "If-None-Match", None)),
            UPLOADED.to_vec(),
            403,
        ),
        (
            "metadata of its own",
            Some(with(&up, "X-Amz-Meta-Owner", Some("client"))),
            UPLOADED.to_vec(),
            403,
        ),
    ];
    for (name, headers, body, want) in cases {
        assert_eq!(send(&up, headers, &body), want, "{name}");
        assert!(!e.mock.has(&blob_key(&d)), "{name}: stored");
    }
    assert_eq!(send(&up, None, UPLOADED), 200);
    assert_eq!(
        send(&up, None, UPLOADED),
        412,
        "the URL replaced what was there"
    );
}

#[test]
fn presign_add_an_expired_url_is_refused() {
    let e = direct_env(S3DirectAdd::Always, |_| {});
    let up = presign(&e, "ns");
    e.mock.set_now(Some(SystemTime::now() + 2 * MINUTE));
    assert_eq!(send(&up, None, UPLOADED), 403);
}

#[test]
fn presign_add_no_url_where_the_service_was_not_shown_to_check() {
    let d = Digest::from_bytes(UPLOADED);
    let n = UPLOADED.len() as u64;
    for (name, e) in [
        (
            "probe failed",
            direct_env(S3DirectAdd::Probe, |m| {
                m.state.ignore_checksum.store(true, Ordering::Relaxed)
            }),
        ),
        ("never", direct_env(S3DirectAdd::Never, |_| {})),
    ] {
        for _ in 0..2 {
            let r = block_on(e.stores.s3_store("ns").presign_add(&d, n, MINUTE));
            assert!(
                matches!(r, Err(Error::PresignUnavailable(_))),
                "{name}: {r:?}"
            );
        }
    }

    // A probe that got no answer: its error, and asked again next time.
    let fail = Arc::new(AtomicBool::new(true));
    let f = fail.clone();
    let e = direct_env(S3DirectAdd::Probe, move |m| {
        m.set_hook(move |req| {
            (f.load(Ordering::Relaxed) && req.key.starts_with("probe/")).then(|| Resp::status(503))
        })
    });
    let r = block_on(e.stores.s3_store("ns").presign_add(&d, n, MINUTE));
    assert!(
        matches!(&r, Err(e @ Error::Other(_)) if e.to_string().contains("503")),
        "{r:?}"
    );
    fail.store(false, Ordering::Relaxed);
    presign(&e, "ns");

    // A stream found the service storing a wrong body: refused from then on.
    let e = direct_env(S3DirectAdd::Probe, |_| {});
    presign(&e, "ns");
    e.mock.state.ignore_checksum.store(true, Ordering::Relaxed);
    let other = UPLOADED.to_ascii_uppercase();
    let r = block_on(e.stores.s3_store("ns").add(
        AddMeta {
            digest: Some(d.clone()),
            size: Some(n),
            ..AddMeta::default()
        },
        &mut &other[..],
    ));
    assert!(matches!(r, Err(Error::DigestMismatch)), "{r:?}");
    let r = block_on(e.stores.s3_store("ns").presign_add(&d, n, MINUTE));
    assert!(matches!(r, Err(Error::PresignUnavailable(_))), "{r:?}");
}

#[test]
fn presign_add_always_issues_without_a_probe() {
    let e = direct_env(S3DirectAdd::Always, |_| {});
    presign(&e, "ns");
    assert_eq!(e.mock.count(), 0);
    assert!(e.mock.calls().iter().all(|c| !c.contains("probe/")));
}

#[test]
fn presign_add_only_one_put_of_sha256() {
    let e = direct_env(S3DirectAdd::Always, |_| {});
    let s = e.stores.s3_store("ns");
    let r = block_on(s.presign_add(
        &Algorithm::Sha512.digest(UPLOADED),
        UPLOADED.len() as u64,
        MINUTE,
    ));
    assert!(matches!(r, Err(Error::PresignUnavailable(_))), "{r:?}");
    let r = block_on(s.presign_add(&Digest::from_bytes(UPLOADED), (5 << 30) + 1, MINUTE));
    assert!(
        matches!(r, Err(Error::BlobTooLarge(n)) if n == 5 << 30),
        "{r:?}"
    );
    // Refused before a request.
    assert!(e.mock.calls().is_empty());
    block_on(s.presign_add(&Digest::from_bytes(UPLOADED), 5 << 30, MINUTE)).unwrap();
}

#[test]
fn presign_add_a_blob_in_the_pool_needs_no_upload() {
    let e = direct_env(S3DirectAdd::Always, |_| {});
    let d = Digest::from_bytes(UPLOADED);
    add_plain(&e.stores.s3_store("a"), UPLOADED).unwrap();
    let up = block_on(
        e.stores
            .s3_store("b")
            .presign_add(&d, UPLOADED.len() as u64, MINUTE),
    )
    .unwrap();
    assert!(up.pooled && up.url.is_empty(), "{up:?}");
    let r = block_on(
        e.stores
            .s3_store("a")
            .presign_add(&d, UPLOADED.len() as u64, MINUTE),
    );
    assert!(matches!(r, Err(Error::AlreadyExists(_))), "{r:?}");
}

const UNREFERENCED: &[u8] = b"uploaded and not yet referenced";

fn upload_unreferenced() -> DirectEnv {
    let e = direct_env(S3DirectAdd::Always, |_| {});
    let up = block_on(e.stores.s3_store("ns").presign_add(
        &Digest::from_bytes(UNREFERENCED),
        UNREFERENCED.len() as u64,
        MINUTE,
    ))
    .unwrap();
    assert_eq!(send(&up, None, UNREFERENCED), 200);
    e
}

#[test]
fn presign_add_reclaim_within_the_grace_leaves_it() {
    let e = upload_unreferenced();
    let d = Digest::from_bytes(UNREFERENCED);
    e.mock.age(&blob_key(&d), HOUR - MINUTE);
    block_on(e.stores.reclaim(HOUR)).unwrap();
    assert!(e.mock.has(&blob_key(&d)));
    block_on(e.stores.s3_store("ns").link_pool(&d, None, Labels::new())).unwrap();
}

#[test]
fn presign_add_reclaim_past_the_grace_takes_it() {
    let e = upload_unreferenced();
    let d = Digest::from_bytes(UNREFERENCED);
    e.mock.age(&blob_key(&d), HOUR + MINUTE);
    block_on(e.stores.reclaim(HOUR)).unwrap();
    assert!(!e.mock.has(&blob_key(&d)) && e.mock.has(&trash_key(&d)));

    let s = e.stores.s3_store("ns");
    let r = block_on(s.link_pool(&d, None, Labels::new()));
    assert!(matches!(r, Err(Error::NotExist)), "{r:?}");
    assert_eq!(e.mock.count_prefix("refs/"), 0);
    let up = block_on(s.presign_add(&d, UNREFERENCED.len() as u64, MINUTE)).unwrap();
    assert!(!up.pooled);

    e.mock.age(&trash_key(&d), HOUR + MINUTE);
    assert_eq!(block_on(e.stores.reclaim(HOUR)).unwrap(), 1);
    assert!(!e.mock.has(&trash_key(&d)) && !e.mock.has(&blob_key(&d)));
}

#[test]
fn link_pool_refuses_an_encoded_blob() {
    const CONTENT: &[u8] = b"stored with an encoding";
    let e = direct_env(S3DirectAdd::Always, |_| {});
    let d = Digest::from_bytes(CONTENT);
    let up = block_on(
        e.stores
            .s3_store("ns")
            .presign_add(&d, CONTENT.len() as u64, MINUTE),
    )
    .unwrap();
    let mut h = up.headers.clone();
    h.push(("Content-Encoding".into(), "gzip".into()));
    assert_eq!(send(&up, Some(h), CONTENT), 200);
    assert!(block_on(e.stores.s3_store("ns").link_pool(&d, None, Labels::new())).is_err());
    assert_eq!(e.mock.count_prefix("refs/"), 0);
}

#[test]
fn link_pool_checks_the_size_it_is_given() {
    let (mock, stores) = setup(|_| {});
    let m = add_plain(&stores.s3_store("a"), DATA).unwrap();
    let b = stores.s3_store("b");
    for size in [DATA.len() as u64 + 1, 0] {
        let r = block_on(b.link_pool(&m.digest, Some(size), Labels::new()));
        assert!(matches!(r, Err(Error::DigestMismatch)), "{size}: {r:?}");
    }
    assert_eq!(mock.count_prefix("refs/"), 1);
    let r = block_on(b.link_pool(&Digest::from_bytes(b"absent"), None, Labels::new()));
    assert!(matches!(r, Err(Error::NotExist)), "{r:?}");
    block_on(b.link_pool(&m.digest, Some(DATA.len() as u64), Labels::new())).unwrap();
    let r = block_on(b.link_pool(&m.digest, None, Labels::new()));
    assert!(matches!(r, Err(Error::AlreadyExists(_))), "{r:?}");
}

// --- Go's TestS3NamespaceUpload, TestS3NamespaceUploadRequests,
// TestS3CheckPresign and TestS3PresignWaitsForTheProbe.

/// A URL for `UPLOADED` in `ns`'s own upload place.
fn presign_up(e: &DirectEnv, ns: &str) -> PresignedUpload {
    let n = UPLOADED.len() as u64;
    let s = e.stores.s3_store(ns);
    let up = block_on(s.presign_upload(&Digest::from_bytes(UPLOADED), n, MINUTE))
        .expect("presign upload");
    assert!(
        !up.pooled && up.method == "PUT" && !up.url.is_empty(),
        "{up:?}"
    );
    up
}

/// Uploads `UPLOADED` for `ns`.
fn upload(e: &DirectEnv, ns: &str) {
    assert_eq!(send(&presign_up(e, ns), None, UPLOADED), 200);
}

fn take(e: &DirectEnv, ns: &str) -> flob::Result<Meta> {
    let d = Digest::from_bytes(UPLOADED);
    block_on(
        e.stores
            .s3_store(ns)
            .take_upload(&d, None, labels(&[("Owner", ns)])),
    )
}

/// How many objects are in `blob/`, `refs/` and `up/`.
fn counts(e: &DirectEnv) -> [usize; 3] {
    ["blob/", "refs/", "up/"].map(|p| e.mock.count_prefix(p))
}

/// The requests since the last call, as `HEAD refs`, `COPY blob`, `LIST up`.
fn kinds(e: &DirectEnv) -> Vec<String> {
    e.mock
        .take_log()
        .iter()
        .map(|l| {
            let (kind, key) = if l.req.header("x-amz-copy-source").is_some() {
                ("COPY", l.req.key.as_str())
            } else if l.req.q("list-type").is_some() {
                ("LIST", l.req.q("prefix").unwrap())
            } else {
                (l.req.method.as_str(), l.req.key.as_str())
            };
            format!("{kind} {}", key.split('/').next().unwrap())
        })
        .collect()
}

#[test]
fn namespace_upload_is_signed_to_the_namespaces_key() {
    let e = direct_env(S3DirectAdd::Probe, |_| {});
    let d = Digest::from_bytes(UPLOADED);
    for ns in ["ns", "", "a/b", "한글"] {
        let up = presign_up(&e, ns);
        let url = reqwest::Url::parse(&up.url).unwrap();
        let signed = url
            .query_pairs()
            .find(|(k, _)| k == "X-Amz-SignedHeaders")
            .unwrap()
            .1
            .into_owned();
        assert_eq!(
            signed,
            "content-length;content-type;host;x-amz-checksum-sha256"
        );
        let header = |n: &str, v: &str| (n.to_owned(), v.to_owned());
        assert_eq!(
            up.headers,
            [
                header("Content-Length", &UPLOADED.len().to_string()),
                header("Content-Type", "application/octet-stream"),
                header("X-Amz-Checksum-Sha256", &base64(&sha256(UPLOADED))),
            ]
        );
        assert_eq!(
            url.path(),
            format!("/{BUCKET}/{}", uri_encode(&up_key(ns, &d), false))
        );
        assert_eq!(send(&up, None, UPLOADED), 200);
        assert!(e.mock.has(&up_key(ns, &d)));
        take(&e, ns).unwrap();
        assert_eq!(read(&e.stores.s3_store(ns), &d).unwrap(), UPLOADED);
    }
    assert_eq!(counts(&e), [1, 4, 0]);
}

#[test]
fn namespace_upload_taken_is_the_namespaces_blob() {
    let e = direct_env(S3DirectAdd::Probe, |_| {});
    let d = Digest::from_bytes(UPLOADED);
    let n = UPLOADED.len() as u64;
    let s = e.stores.s3_store("ns");
    upload(&e, "ns");
    assert_eq!(counts(&e), [0, 0, 1]);
    assert!(matches!(stat_meta(&s, &d), Err(Error::NotExist)));
    assert!(block_on(collect(&mut s.walk())).is_empty());

    // A size that is not the upload's adds nothing.
    for wrong in [n - 1, n + 1, 0] {
        let r = block_on(s.take_upload(&d, Some(wrong), Labels::new()));
        assert!(matches!(r, Err(Error::DigestMismatch)), "{wrong}: {r:?}");
    }
    assert_eq!(counts(&e), [0, 0, 1]);

    let m = block_on(s.take_upload(&d, Some(n), labels(&[("Owner", "ns")]))).unwrap();
    assert_eq!((&m.digest, m.size), (&d, n));
    assert_eq!(m.labels.get("Owner"), Some("ns"));
    assert_eq!(stat_meta(&s, &d).unwrap(), m);
    assert_eq!(read(&s, &d).unwrap(), UPLOADED);
    assert_eq!(counts(&e), [1, 1, 0]);
    let (url, _) = block_on(s.presign_open(&d, MINUTE)).unwrap();
    let got = block_on(async {
        let res = common::s3mock::http().get(&url).send().await.unwrap();
        res.bytes().await.unwrap()
    });
    assert_eq!(&got[..], UPLOADED);
}

/// A namespace that knows only a digest is answered, after the same requests,
/// what it is for one nobody has.
#[test]
fn namespace_upload_a_digest_alone_gets_nothing() {
    const PENDING: &[u8] = b"uploaded by a, not yet taken";
    let e = direct_env(S3DirectAdd::Always, |_| {});
    upload(&e, "a");
    take(&e, "a").unwrap();
    let pending = Digest::from_bytes(PENDING);
    let a = e.stores.s3_store("a");
    let up = block_on(a.presign_upload(&pending, PENDING.len() as u64, MINUTE)).unwrap();
    assert_eq!(send(&up, None, PENDING), 200);
    let before = e.mock.keys();
    kinds(&e);

    let b = e.stores.s3_store("b");
    for d in [
        Digest::from_bytes(b"nobody has uploaded this"),
        Digest::from_bytes(UPLOADED),
        pending,
    ] {
        let up = block_on(b.presign_upload(&d, 9, MINUTE)).unwrap();
        assert!(!up.pooled && up.url.contains(&up_key("b", &d)), "{up:?}");
        let r = block_on(b.take_upload(&d, None, Labels::new()));
        assert!(matches!(r, Err(Error::NotExist)), "{d}: {r:?}");
        assert_eq!(kinds(&e), ["HEAD refs", "HEAD up"], "{d}");
    }
    assert_eq!(e.mock.keys(), before);
    // link_pool, which b's host no longer calls, is as it was.
    block_on(b.link_pool(&Digest::from_bytes(UPLOADED), None, Labels::new())).unwrap();
}

#[test]
fn namespace_upload_two_namespaces_share_one_blob() {
    let e = direct_env(S3DirectAdd::Always, |_| {});
    let d = Digest::from_bytes(UPLOADED);
    // The same bytes sent twice are harmless.
    let up = presign_up(&e, "a");
    assert_eq!(send(&up, None, UPLOADED), 200);
    assert_eq!(send(&up, None, UPLOADED), 200);
    upload(&e, "b");
    kinds(&e);
    take(&e, "a").unwrap();
    assert_eq!(
        kinds(&e),
        ["HEAD up", "HEAD blob", "COPY blob", "PUT refs", "DELETE up"]
    );
    take(&e, "b").unwrap();
    assert_eq!(kinds(&e), ["HEAD up", "HEAD blob", "PUT refs", "DELETE up"]);
    assert_eq!(counts(&e), [1, 2, 0]);
    for ns in ["a", "b"] {
        assert_eq!(read(&e.stores.s3_store(ns), &d).unwrap(), UPLOADED);
    }
}

#[test]
fn namespace_upload_taken_twice() {
    let e = direct_env(S3DirectAdd::Always, |_| {});
    let d = Digest::from_bytes(UPLOADED);
    let s = e.stores.s3_store("ns");
    let up = presign_up(&e, "ns");
    assert_eq!(send(&up, None, UPLOADED), 200);
    take(&e, "ns").unwrap();
    // The upload went with the first.
    let r = take(&e, "ns");
    assert!(matches!(r, Err(Error::NotExist)), "{r:?}");
    let r = block_on(s.presign_upload(&d, UPLOADED.len() as u64, MINUTE));
    assert!(
        matches!(&r, Err(Error::AlreadyExists(got)) if *got == d),
        "{r:?}"
    );
    // Sent again by the URL that has not expired, it is a duplicate.
    assert_eq!(send(&up, None, UPLOADED), 200);
    let r = block_on(s.take_upload(&d, None, labels(&[("Owner", "other")])));
    assert!(
        matches!(&r, Err(Error::AlreadyExists(got)) if *got == d),
        "{r:?}"
    );
    assert_eq!(counts(&e), [1, 1, 0]);
    assert_eq!(stat_meta(&s, &d).unwrap().labels.get("Owner"), Some("ns"));
}

#[test]
fn namespace_upload_takes_at_once() {
    for ignores in [false, true] {
        let e = direct_env(S3DirectAdd::Always, |m| {
            m.state
                .copy_ignores_if_none_match
                .store(ignores, Ordering::Relaxed)
        });
        upload(&e, "ns");
        let results: Vec<_> = std::thread::scope(|sc| {
            let takes: Vec<_> = (0..8).map(|_| sc.spawn(|| take(&e, "ns"))).collect();
            takes.into_iter().map(|t| t.join().unwrap()).collect()
        });
        for r in &results {
            assert!(
                matches!(r, Ok(_) | Err(Error::AlreadyExists(_) | Error::NotExist)),
                "{r:?}"
            );
        }
        assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
        assert_eq!(counts(&e), [1, 1, 0]);
        let d = Digest::from_bytes(UPLOADED);
        assert_eq!(read(&e.stores.s3_store("ns"), &d).unwrap(), UPLOADED);
    }
}

#[test]
fn namespace_upload_a_take_that_stopped_is_repeated() {
    let refuse = |e: &DirectEnv, method: &'static str, part: &'static str| {
        e.mock.set_hook(move |req| {
            (req.method == method && req.key.starts_with(part)).then(|| Resp::status(503))
        })
    };
    // Copied, and the reference refused.
    let e = direct_env(S3DirectAdd::Always, |_| {});
    upload(&e, "ns");
    refuse(&e, "PUT", "refs/");
    assert!(matches!(take(&e, "ns"), Err(Error::Other(_))));
    assert_eq!(counts(&e), [1, 0, 1]);
    e.mock.clear_hook();
    kinds(&e);
    take(&e, "ns").unwrap();
    assert_eq!(kinds(&e), ["HEAD up", "HEAD blob", "PUT refs", "DELETE up"]);

    // Referenced, and the delete of the upload refused: taken all the same.
    let e = direct_env(S3DirectAdd::Always, |_| {});
    upload(&e, "ns");
    refuse(&e, "DELETE", "up/");
    take(&e, "ns").unwrap();
    assert_eq!(counts(&e), [1, 1, 1]);
    e.mock.clear_hook();
    let r = take(&e, "ns");
    assert!(matches!(r, Err(Error::AlreadyExists(_))), "{r:?}");
    assert_eq!(counts(&e), [1, 1, 0]);
}

#[test]
fn namespace_upload_a_blob_in_trash_is_copied_from_the_upload() {
    let e = direct_env(S3DirectAdd::Always, |_| {});
    let d = Digest::from_bytes(UPLOADED);
    let old = e.stores.s3_store("old");
    add_plain(&old, UPLOADED).unwrap();
    block_on(old.erase(&d)).unwrap();
    e.mock.age(&blob_key(&d), HOUR + MINUTE);
    block_on(e.stores.reclaim(HOUR)).unwrap();
    assert!(!e.mock.has(&blob_key(&d)) && e.mock.has(&trash_key(&d)));

    upload(&e, "ns");
    take(&e, "ns").unwrap();
    assert!(e.mock.has(&blob_key(&d)));
    e.mock.age(&trash_key(&d), HOUR + MINUTE);
    assert_eq!(block_on(e.stores.reclaim(HOUR)).unwrap(), 0);
    assert!(e.mock.has(&blob_key(&d)) && !e.mock.has(&trash_key(&d)));
    assert_eq!(read(&e.stores.s3_store("ns"), &d).unwrap(), UPLOADED);
}

#[test]
fn namespace_upload_not_taken_is_reclaimed_past_the_grace() {
    let e = direct_env(S3DirectAdd::Always, |_| {});
    let key = up_key("ns", &Digest::from_bytes(UPLOADED));
    upload(&e, "ns");
    // Not a key flob writes: left alone.
    let foreign = "up/ns/notes.txt";
    e.mock.put(foreign, e.mock.get(&key).unwrap());
    e.mock.age(foreign, 2 * HOUR);
    e.mock.age(&key, HOUR - MINUTE);
    assert_eq!(block_on(e.stores.reclaim(HOUR)).unwrap(), 0);
    assert!(e.mock.has(&key));
    e.mock.age(&key, 2 * MINUTE);
    // Uploads are not counted.
    assert_eq!(block_on(e.stores.reclaim(HOUR)).unwrap(), 0);
    assert_eq!(e.mock.keys(), [foreign]);
    assert!(matches!(take(&e, "ns"), Err(Error::NotExist)));
}

#[test]
fn namespace_upload_is_erased_with_the_reference() {
    let e = direct_env(S3DirectAdd::Always, |_| {});
    let d = Digest::from_bytes(UPLOADED);
    let s = e.stores.s3_store("ns");
    let up = presign_up(&e, "ns");
    upload(&e, "other");
    let send_again = || assert_eq!(send(&up, None, UPLOADED), 200);

    // Never taken.
    send_again();
    block_on(s.erase(&d)).unwrap();
    assert!(matches!(take(&e, "ns"), Err(Error::NotExist)));

    // Taken, and sent again by the URL that has not expired.
    send_again();
    take(&e, "ns").unwrap();
    send_again();
    block_on(s.erase(&d)).unwrap();
    assert!(matches!(stat_meta(&s, &d), Err(Error::NotExist)));
    assert!(matches!(take(&e, "ns"), Err(Error::NotExist)));
    assert!(e.mock.has(&up_key("other", &d)));

    // One that cannot remove one of them says so and removes the other.
    for part in ["up/ns/", "refs/ns/"] {
        send_again();
        take(&e, "ns").unwrap();
        send_again();
        e.mock.set_hook(move |req| {
            (req.method == "DELETE" && req.key.starts_with(part))
                .then(|| Resp::error(403, "AccessDenied"))
        });
        assert!(block_on(s.erase(&d)).is_err(), "{part}");
        let left = e.mock.count_prefix("up/ns/") + e.mock.count_prefix("refs/ns/");
        assert_eq!((left, e.mock.count_prefix(part)), (1, 1), "{part}");
        e.mock.clear_hook();
        block_on(s.erase(&d)).unwrap();
    }
}

#[test]
fn namespace_uploads_dropped() {
    const MORE: &[u8] = b"another upload";
    let e = direct_env(S3DirectAdd::Always, |_| {});
    // "ns2" and "n" share a prefix of the name with "ns".
    for ns in ["ns", "ns2", "n"] {
        upload(&e, ns);
    }
    let s = e.stores.s3_store("ns");
    let d = Digest::from_bytes(MORE);
    let up = block_on(s.presign_upload(&d, MORE.len() as u64, MINUTE)).unwrap();
    assert_eq!(send(&up, None, MORE), 200);
    block_on(s.take_upload(&d, None, Labels::new())).unwrap();
    kinds(&e);
    block_on(s.drop_uploads()).unwrap();
    assert_eq!(kinds(&e), ["LIST up", "DELETE up"]);
    assert_eq!(e.mock.count_prefix("up/ns/"), 0);
    assert_eq!(counts(&e), [1, 1, 2]);
    stat_meta(&s, &d).unwrap();
    // With none.
    block_on(s.drop_uploads()).unwrap();
    e.mock
        .set_hook(|req| (req.method == "DELETE").then(|| Resp::error(403, "AccessDenied")));
    assert!(block_on(e.stores.s3_store("n").drop_uploads()).is_err());
}

#[test]
fn namespace_upload_the_service_refuses_what_was_not_signed() {
    let e = direct_env(S3DirectAdd::Probe, |_| {});
    let up = presign_up(&e, "ns");
    let other = UPLOADED.to_ascii_uppercase();
    let sum = base64(&sha256(&other));
    let n = UPLOADED.len();
    let (fewer, more) = ((n - 1).to_string(), (n + 1).to_string());
    let checksum = "X-Amz-Checksum-Sha256";
    let longer = [UPLOADED, b"!"].concat();
    for (headers, body, want) in [
        (up.headers.clone(), &other[..], 400),
        (with(&up, checksum, Some(&sum)), &other, 403),
        (with(&up, checksum, None), &other, 403),
        (
            with(&up, "Content-Length", Some(&fewer)),
            &UPLOADED[..n - 1],
            403,
        ),
        (with(&up, "Content-Length", Some(&more)), &longer, 403),
        (with(&up, "Content-Type", Some("text/html")), UPLOADED, 403),
        (with(&up, "X-Amz-Meta-Owner", Some("client")), UPLOADED, 403),
    ] {
        assert_eq!(send(&up, Some(headers.clone()), body), want, "{headers:?}");
        assert_eq!(counts(&e), [0, 0, 0], "{headers:?}: stored");
    }
    e.mock.set_now(Some(SystemTime::now() + 2 * MINUTE));
    assert_eq!(send(&up, None, UPLOADED), 403, "an expired URL");
}

#[test]
fn namespace_upload_what_the_client_adds_does_not_reach_the_blob() {
    let e = direct_env(S3DirectAdd::Always, |_| {});
    let d = Digest::from_bytes(UPLOADED);
    let up = presign_up(&e, "ns");
    let headers = with(&up, "Content-Encoding", Some("gzip"));
    assert_eq!(send(&up, Some(headers), UPLOADED), 200);
    take(&e, "ns").unwrap();
    let o = e.mock.get(&blob_key(&d)).unwrap();
    assert_eq!(
        (o.content_encoding.as_str(), o.content_type.as_str()),
        ("", "application/octet-stream")
    );
    assert_eq!(read(&e.stores.s3_store("ns"), &d).unwrap(), UPLOADED);
}

/// Something other than a URL of `presign_upload` wrote the key.
#[test]
fn namespace_upload_a_stored_checksum_not_the_digests_is_refused() {
    let e = direct_env(S3DirectAdd::Always, |_| {});
    upload(&e, "ns");
    let key = up_key("ns", &Digest::from_bytes(UPLOADED));
    let data = UPLOADED.to_ascii_uppercase();
    let checksum = base64(&sha256(&data));
    let o = e.mock.get(&key).unwrap();
    e.mock.put(
        &key,
        Object {
            data,
            checksum,
            ..o
        },
    );
    let r = take(&e, "ns");
    assert!(matches!(r, Err(Error::DigestMismatch)), "{r:?}");
    assert_eq!(counts(&e), [0, 0, 1]);
}

#[test]
fn namespace_upload_is_issued_where_presign_add_is() {
    let d = Digest::from_bytes(UPLOADED);
    for (why, e) in [
        (
            "does not check",
            direct_env(S3DirectAdd::Probe, |m| {
                m.state.ignore_checksum.store(true, Ordering::Relaxed)
            }),
        ),
        ("Never", direct_env(S3DirectAdd::Never, |_| {})),
    ] {
        let r = block_on(e.stores.s3_store("ns").presign_upload(&d, 9, MINUTE));
        for r in [r.map(drop), block_on(e.stores.check_presign())] {
            assert!(
                matches!(&r, Err(Error::PresignUnavailable(w)) if w.contains(why)),
                "{r:?}"
            );
        }
    }
    let e = direct_env(S3DirectAdd::Always, |_| {});
    block_on(e.stores.check_presign()).unwrap();
    let s = e.stores.s3_store("ns");
    let r = block_on(s.presign_upload(&Algorithm::Sha512.digest(UPLOADED), 9, MINUTE));
    assert!(
        matches!(&r, Err(Error::PresignUnavailable(w)) if w == "sha512 is not sha256"),
        "{r:?}"
    );
    let r = block_on(s.presign_upload(&d, (5 << 30) + 1, MINUTE));
    assert!(
        matches!(r, Err(Error::BlobTooLarge(n)) if n == 5 << 30),
        "{r:?}"
    );
    // Refused before a request.
    assert!(e.mock.calls().is_empty());
    block_on(s.presign_upload(&d, 5 << 30, MINUTE)).unwrap();
}

/// A pool whose probe is answered `status` while that is not 0, on a clock
/// `ahead` seconds fast; and how many of the probe's PUTs there were.
struct Refusal {
    stores: S3Stores,
    status: Arc<AtomicUsize>,
    ahead: Arc<AtomicUsize>,
    asked: Arc<AtomicUsize>,
    mock: MockS3,
}

fn refusal(status: usize) -> Refusal {
    let status = Arc::new(AtomicUsize::new(status));
    let (ahead, asked) = (Arc::<AtomicUsize>::default(), Arc::<AtomicUsize>::default());
    let clock = ahead.clone();
    let (mock, stores) = setup(|c| {
        c.clock = Some(Arc::new(move || {
            SystemTime::now() + Duration::from_secs(clock.load(Ordering::Relaxed) as u64)
        }))
    });
    let (st, n) = (status.clone(), asked.clone());
    mock.set_hook(move |req| {
        if req.method != "PUT" || !req.key.starts_with("probe/") {
            return None;
        }
        n.fetch_add(1, Ordering::Relaxed);
        match st.load(Ordering::Relaxed) {
            0 => None,
            s => Some(Resp::status(s as u16)),
        }
    });
    Refusal {
        stores,
        status,
        ahead,
        asked,
        mock,
    }
}

impl Refusal {
    fn check(&self) -> flob::Result<()> {
        block_on(self.stores.check_presign())
    }

    fn presign(&self) -> flob::Result<()> {
        let d = Digest::from_bytes(b"checked");
        block_on(self.stores.s3_store("ns").presign_upload(&d, 7, MINUTE)).map(drop)
    }

    fn asked(&self) -> usize {
        self.asked.load(Ordering::Relaxed)
    }
}

#[test]
fn check_presign_asks_a_service_that_checks_once() {
    let p = refusal(0);
    for _ in 0..2 {
        p.check().unwrap();
        p.presign().unwrap();
    }
    // The wrong checksum and the right one.
    assert_eq!(p.asked(), 2);

    // Caught storing a wrong body, it is refused, and not asked again.
    p.mock.state.ignore_checksum.store(true, Ordering::Relaxed);
    let r = block_on(p.stores.s3_store("ns").add(
        AddMeta {
            digest: Some(Digest::from_bytes(b"right")),
            size: Some(5),
            ..AddMeta::default()
        },
        &mut &b"wrong"[..],
    ));
    assert!(matches!(r, Err(Error::DigestMismatch)), "{r:?}");
    for r in [p.check(), p.presign()] {
        assert!(matches!(r, Err(Error::PresignUnavailable(_))), "{r:?}");
    }
    assert_eq!(p.asked(), 2);
}

#[test]
fn check_presign_tells_a_refusal_with_its_cause_and_asks_again() {
    let refused = |r: flob::Result<()>| {
        assert!(
            matches!(&r, Err(Error::PresignUnavailable(w)) if w.contains("403") && w.contains("probe/checksum")),
            "{r:?}"
        );
    };
    let p = refusal(403);
    refused(p.check());
    refused(p.presign());
    assert_eq!(p.asked(), 1, "the refusal is kept");
    refused(p.check());
    assert_eq!(p.asked(), 2, "check_presign asks anew");
    // The right is given. An upload finds out after a while.
    p.status.store(0, Ordering::Relaxed);
    refused(p.presign());
    p.ahead.store(61, Ordering::Relaxed);
    p.presign().unwrap();

    // Or at once, on request.
    let p = refusal(403);
    refused(p.presign());
    p.status.store(0, Ordering::Relaxed);
    p.check().unwrap();
    p.presign().unwrap();
}

#[test]
fn check_presign_no_answer_is_not_a_refusal() {
    for status in [503, 429, 408] {
        let p = refusal(status);
        for r in [p.check(), p.presign()] {
            assert!(
                matches!(&r, Err(e @ Error::Other(_)) if e.to_string().contains(&status.to_string())),
                "{r:?}"
            );
        }
        p.status.store(0, Ordering::Relaxed);
        p.presign().unwrap();
    }
}

/// Holds the probe's PUTs until told, and counts them.
fn hold_probe(mock: &MockS3) -> (Arc<AtomicUsize>, Arc<AtomicBool>) {
    let (asked, let_go) = (Arc::<AtomicUsize>::default(), Arc::<AtomicBool>::default());
    let (n, go) = (asked.clone(), let_go.clone());
    mock.set_hook(move |req| {
        if req.method == "PUT" && req.key.starts_with("probe/") {
            n.fetch_add(1, Ordering::SeqCst);
            while !go.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(2));
            }
        }
        None
    });
    (asked, let_go)
}

/// Callers that arrive while the service is asked wait for its answer, also
/// when the one that asked goes away.
#[test]
fn presign_waits_for_the_probe() {
    let (mock, stores) = setup(|_| {});
    let (asked, let_go) = hold_probe(&mock);
    let ask = || {
        let s = stores.s3_store("ns");
        runtime().spawn(async move {
            let d = Digest::from_bytes(b"x");
            s.presign_upload(&d, 1, MINUTE).await.map(drop)
        })
    };
    let until = |n: usize| {
        while asked.load(Ordering::SeqCst) < n {
            std::thread::sleep(Duration::from_millis(2));
        }
    };
    let first = ask();
    until(1);
    let waiting: Vec<_> = (0..8).map(|_| ask()).collect();
    std::thread::sleep(Duration::from_millis(100));
    assert!(waiting.iter().all(|w| !w.is_finished()));
    assert_eq!(asked.load(Ordering::SeqCst), 1);
    // Another asks in its stead.
    first.abort();
    until(2);
    let_go.store(true, Ordering::SeqCst);
    for w in waiting {
        block_on(w).unwrap().unwrap();
    }
    assert_eq!(asked.load(Ordering::SeqCst), 3);
}

#[test]
fn the_probe_is_given_up_on() {
    let (mock, stores) = setup(|_| {});
    let (_, let_go) = hold_probe(&mock);
    // On a clock that jumps to the next timer when there is nothing to do.
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap();
    let (r, took) = rt.block_on(async {
        let start = tokio::time::Instant::now();
        (stores.check_presign().await, start.elapsed())
    });
    let_go.store(true, Ordering::SeqCst);
    assert!(matches!(r, Err(Error::Other(_))), "{r:?}");
    assert!(
        (Duration::from_secs(25)..Duration::from_secs(35)).contains(&took),
        "{took:?}"
    );
}

/// Go's TestS3PutObjectCarriesAChecksum: a bucket with Object Lock refuses a
/// PutObject without one.
#[test]
fn every_put_object_carries_a_checksum_of_its_body() {
    let (mock, stores) = setup(|_| {});
    let a = stores.s3_store("a");
    let m = add(&a, AddMeta::default(), DATA).unwrap();
    add_plain(&a, b"").unwrap();
    let streamed = AddMeta {
        digest: Some(Digest::from_bytes(STREAMED)),
        size: Some(STREAMED.len() as u64),
        ..AddMeta::default()
    };
    add(&a, streamed, STREAMED).unwrap();
    block_on(a.label(&m.digest, labels(&[("K", "v")]))).unwrap();
    block_on(stores.s3_store("b").link(&m.digest, &a)).unwrap();
    let mut puts = 0;
    for l in mock.take_log() {
        if l.req.method == "PUT" && l.status == 200 {
            puts += 1;
            assert_eq!(
                l.req.header("x-amz-checksum-sha256"),
                Some(base64(&sha256(&l.req.body)).as_str()),
                "{}",
                l.req.key
            );
        }
    }
    assert_eq!(puts, 9);
}

// --- Go's TestS3CredentialsProvider and TestS3PresignWithinCredentialsLifetime.

#[test]
fn credentials_provider_is_asked_for_each_signature() {
    let mock = MockS3::start();
    for (k, s) in [("AKIDOLD", "old"), ("AKIDNEW", "new")] {
        mock.state
            .secrets
            .lock()
            .unwrap()
            .insert(k.into(), s.into());
    }
    let current = Arc::new(Mutex::new(Credentials {
        access_key_id: "AKIDOLD".into(),
        secret_access_key: "old".into(),
        ..Credentials::default()
    }));
    let failing = Arc::new(AtomicBool::new(false));
    let provider = {
        let (current, failing) = (current.clone(), failing.clone());
        CredentialsFn(move || {
            let r: Result<Credentials, CredentialsError> = if failing.load(Ordering::Relaxed) {
                Err("credentials source unavailable".into())
            } else {
                Ok(current.lock().unwrap().clone())
            };
            async move { r }
        })
    };
    let mut config = mock.config("");
    config.credentials = Some(Arc::new(provider));
    config.direct_add = S3DirectAdd::Never;
    let stores = S3Stores::new(config).unwrap();
    let s = stores.s3_store("t");
    let keys = |mock: &MockS3| -> Vec<String> {
        mock.take_log()
            .into_iter()
            .map(|l| {
                assert_ne!(l.status, 403, "{} {}", l.req.method, l.req.key);
                l.req.access_key().unwrap()
            })
            .collect()
    };

    let added = add_plain(&s, DATA).unwrap();
    let k = keys(&mock);
    assert!(!k.is_empty() && k.iter().all(|k| k == "AKIDOLD"), "{k:?}");

    *current.lock().unwrap() = Credentials {
        access_key_id: "AKIDNEW".into(),
        secret_access_key: "new".into(),
        ..Credentials::default()
    };
    stat_meta(&s, &added.digest).unwrap();
    let k = keys(&mock);
    assert!(!k.is_empty() && k.iter().all(|k| k == "AKIDNEW"), "{k:?}");
    let (url, _) = block_on(s.presign_open(&added.digest, MINUTE)).unwrap();
    assert!(url.contains("X-Amz-Credential=AKIDNEW%2F"), "{url}");
    mock.take_log();

    failing.store(true, Ordering::Relaxed);
    let err = stat_meta(&s, &added.digest).unwrap_err();
    assert!(
        err.to_string().contains("credentials source unavailable"),
        "{err}"
    );
    let err = block_on(s.presign_open(&added.digest, MINUTE)).unwrap_err();
    assert!(
        err.to_string().contains("credentials source unavailable"),
        "{err}"
    );
    assert!(
        mock.take_log().is_empty(),
        "requests sent despite the provider error"
    );
}

#[test]
fn presign_within_the_credentials_lifetime() {
    // 2026-10-01T00:00:00Z.
    let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_790_812_800);
    let mock = MockS3::start();
    mock.set_now(Some(now));
    mock.state
        .secrets
        .lock()
        .unwrap()
        .insert("k".into(), "s".into());
    let mut config = mock.config("");
    config.credentials = Some(Arc::new(Credentials {
        access_key_id: "k".into(),
        secret_access_key: "s".into(),
        session_token: "t".into(),
        expires: Some(now + 2 * MINUTE),
    }));
    config.clock = Some(Arc::new(move || now));
    let stores = S3Stores::new(config).unwrap();
    let s = stores.s3_store("t");
    let added = add_plain(&s, DATA).unwrap();
    // Every request carried the session token, signed.
    for l in mock.take_log() {
        assert_eq!(l.req.header("x-amz-security-token"), Some("t"));
        assert_ne!(l.status, 403);
    }
    let (url, _) = block_on(s.presign_open(&added.digest, 15 * MINUTE)).unwrap();
    assert!(url.contains("X-Amz-Expires=120&"), "{url}");
    assert!(url.contains("X-Amz-Security-Token=t&"), "{url}");
}

#[test]
fn expired_credentials_are_refused_before_a_request() {
    let mock = MockS3::start();
    let mut config = mock.config("");
    config.credentials = Some(Arc::new(Credentials {
        access_key_id: ACCESS_KEY.into(),
        secret_access_key: "x".into(),
        expires: Some(SystemTime::now() - MINUTE),
        ..Credentials::default()
    }));
    let stores = S3Stores::new(config).unwrap();
    let err = add_plain(&stores.s3_store("t"), DATA).unwrap_err();
    assert!(
        err.to_string().starts_with("s3: credentials: expired at "),
        "{err}"
    );
    assert!(mock.take_log().is_empty());
}

#[test]
fn a_wrong_secret_is_refused_by_the_mock() {
    let mock = MockS3::start();
    let mut config = mock.config("");
    config.credentials = Some(Arc::new(Credentials {
        access_key_id: ACCESS_KEY.into(),
        secret_access_key: "not the secret".into(),
        ..Credentials::default()
    }));
    let stores = S3Stores::new(config).unwrap();
    let err = add_plain(&stores.s3_store("t"), DATA).unwrap_err();
    assert!(err.to_string().contains("403"), "{err}");
    let log = mock.take_log();
    assert!(!log.is_empty() && log.iter().all(|l| l.status == 403));
}

// --- The S3 cases of Go's reclaim_test.go.

#[test]
fn reclaim_puts_aside_and_then_removes() {
    let (mock, stores) = setup(|_| {});
    let a = stores.s3_store("a");
    let m = add_plain(&a, b"what an erasure has to make go").unwrap();
    block_on(a.erase(&m.digest)).unwrap();
    let (blob, trash) = (blob_key(&m.digest), trash_key(&m.digest));
    assert!(mock.has(&blob));

    assert_eq!(block_on(stores.reclaim(HOUR)).unwrap(), 0);
    assert!(mock.has(&blob), "a blob younger than the grace was taken");

    mock.age(&blob, 2 * HOUR);
    assert_eq!(block_on(stores.reclaim(HOUR)).unwrap(), 0);
    assert!(!mock.has(&blob) && mock.has(&trash), "not put aside");

    assert_eq!(block_on(stores.reclaim(HOUR)).unwrap(), 0);
    assert!(mock.has(&trash), "what was put aside went before the grace");

    mock.age(&trash, 2 * HOUR);
    assert_eq!(block_on(stores.reclaim(HOUR)).unwrap(), 1);
    assert!(!mock.has(&blob) && !mock.has(&trash));

    let r = block_on(stores.reclaim(Duration::ZERO));
    assert!(
        matches!(
            r,
            Err(flob::ReclaimError {
                removed: 0,
                error: Error::NoGrace
            })
        ),
        "{r:?}"
    );
}

/// The race that keeps erase from deleting inline: an add finds the blob,
/// skips its upload, and writes its reference after a sweep has listed the
/// references, while it puts the blob aside. The mock holds the add's
/// reference PUT until the sweep is done.
#[test]
fn reclaim_keeps_what_a_racing_add_referenced() {
    const CONTENT: &[u8] = b"found by an Add that skipped its upload";
    let (mock, stores) = setup(|_| {});
    let a = stores.s3_store("a");
    let m = add_plain(&a, CONTENT).unwrap();
    block_on(a.erase(&m.digest)).unwrap();
    let (blob, trash) = (blob_key(&m.digest), trash_key(&m.digest));
    mock.age(&blob, 2 * HOUR);

    let (reached, release) = hold_put(&mock, ref_key("b", &m.digest));
    let b = stores.s3_store("b");
    let d = m.digest.clone();
    let adding = runtime().spawn(async move {
        b.add(
            AddMeta {
                digest: Some(d),
                ..AddMeta::default()
            },
            &mut &CONTENT[..],
        )
        .await
    });
    reached
        .recv_timeout(Duration::from_secs(5))
        .expect("b's reference PUT");
    // b found the blob in blob/ and verified it; the sweep runs now.
    assert_eq!(block_on(stores.reclaim(HOUR)).unwrap(), 0);
    assert!(
        !mock.has(&blob) && mock.has(&trash),
        "the sweep did not put it aside"
    );
    release.send(()).unwrap();
    block_on(adding).unwrap().unwrap();
    mock.clear_hook();

    let b = stores.s3_store("b");
    assert_eq!(read(&b, &m.digest).unwrap(), CONTENT);
    let (url, _) = block_on(b.presign_open(&m.digest, MINUTE)).unwrap();
    assert!(url.contains("/trash/"), "{url}");

    mock.age(&trash, 2 * HOUR);
    assert_eq!(
        block_on(stores.reclaim(HOUR)).unwrap(),
        0,
        "a referenced blob was reclaimed"
    );
    assert!(mock.has(&blob) && !mock.has(&trash), "not put back");
    assert_eq!(read(&b, &m.digest).unwrap(), CONTENT);
}

#[test]
fn reclaim_leaves_referenced_blobs() {
    let (mock, stores) = setup(|_| {});
    let m = add_plain(&stores.s3_store("a"), b"still wanted").unwrap();
    mock.age(&blob_key(&m.digest), 2 * HOUR);
    assert_eq!(block_on(stores.reclaim(HOUR)).unwrap(), 0);
    assert!(mock.has(&blob_key(&m.digest)));
}

#[test]
fn reclaim_copies_a_large_blob_in_parts() {
    let (mock, stores) = setup(|c| {
        c.copy_limit = 6 << 20;
        c.copy_part = 5 << 20;
    });
    let data: Vec<u8> = b"0123456789abcdef".repeat((11 << 20) / 16);
    let a = stores.s3_store("a");
    let m = add_plain(&a, &data).unwrap();
    block_on(a.erase(&m.digest)).unwrap();
    mock.age(&blob_key(&m.digest), 2 * HOUR);
    mock.take_log();
    block_on(stores.reclaim(HOUR)).unwrap();
    let log = mock.take_log();
    let parts: Vec<String> = log
        .iter()
        .filter(|l| l.req.q("partNumber").is_some())
        .map(|l| l.req.header("x-amz-copy-source-range").unwrap().to_owned())
        .collect();
    assert_eq!(
        parts,
        [
            format!("bytes=0-{}", (5 << 20) - 1),
            format!("bytes={}-{}", 5 << 20, (10 << 20) - 1),
            format!("bytes={}-{}", 10 << 20, data.len() - 1),
        ]
    );
    assert!(mock.has(&trash_key(&m.digest)));

    // Referenced while aside, it reads whole from trash/.
    mock.put(
        &ref_key("b", &m.digest),
        Object {
            data: Vec::new(),
            modified: SystemTime::now(),
            meta: [("x-amz-meta-flob-size".to_owned(), data.len().to_string())].into(),
            content_type: String::new(),
            content_encoding: String::new(),
            checksum: String::new(),
        },
    );
    assert_eq!(read(&stores.s3_store("b"), &m.digest).unwrap(), data);
}

// --- What a caller on no tokio runtime needs.

#[test]
fn a_caller_on_another_executor_names_a_runtime() {
    let mock = MockS3::start();
    let stores = mock.stores("");
    let err =
        futures_executor::block_on(stores.s3_store("t").add(AddMeta::default(), &mut &DATA[..]))
            .unwrap_err();
    assert!(err.to_string().contains("no tokio runtime"), "{err}");

    let mut config = mock.config("");
    config.runtime = Some(runtime().handle().clone());
    let stores = S3Stores::new(config).unwrap();
    let s = stores.s3_store("t");
    let m = futures_executor::block_on(s.add(AddMeta::default(), &mut &DATA[..])).unwrap();
    assert_eq!(
        futures_executor::block_on(read_blob(&s, &m.digest)).unwrap(),
        DATA
    );
    let mut walk = s.walk();
    assert_eq!(futures_executor::block_on(collect(&mut walk)).len(), 1);
}

#[test]
fn a_current_thread_runtime_is_enough() {
    let mock = MockS3::start();
    let stores = mock.stores("");
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let s = stores.s3_store("t");
        let m = s.add(AddMeta::default(), &mut &DATA[..]).await.unwrap();
        assert_eq!(read_blob(&s, &m.digest).await.unwrap(), DATA);
    });
}

// --- The requests each operation sends, in order (the README's table).

#[test]
fn request_sequences() {
    let (mock, stores) = setup(|_| {});
    let a = stores.s3_store("a");
    let b = stores.s3_store("b");
    let d = Digest::from_bytes(DATA);
    let (blob, ra, rb) = (blob_key(&d), ref_key("a", &d), ref_key("b", &d));
    let calls = || mock.calls();

    // Add, no digest: spool, HEAD ref, HEAD blob, PUT blob, PUT ref.
    add_plain(&a, DATA).unwrap();
    assert_eq!(
        calls(),
        [
            format!("HEAD {ra}"),
            format!("HEAD {blob}"),
            format!("PUT {blob}"),
            format!("PUT {ra}")
        ]
    );

    // A digest the pool holds: HEAD ref, HEAD blob, read to verify, PUT ref.
    let meta = |d: &Digest, size: Option<usize>| AddMeta {
        digest: Some(d.clone()),
        size: size.map(|n| n as u64),
        ..AddMeta::default()
    };
    add(&b, meta(&d, Some(DATA.len())), DATA).unwrap();
    assert_eq!(
        calls(),
        [
            format!("HEAD {rb}"),
            format!("HEAD {blob}"),
            format!("PUT {rb}")
        ]
    );

    // A new sha256 blob with its size: the probe, the first time; a stream.
    let d2 = Digest::from_bytes(STREAMED);
    let (blob2, ra2) = (blob_key(&d2), ref_key("a", &d2));
    add(&a, meta(&d2, Some(STREAMED.len())), STREAMED).unwrap();
    assert_eq!(
        calls(),
        [
            format!("HEAD {ra2}"),
            format!("HEAD {blob2}"),
            "PUT probe/checksum".into(),
            "PUT probe/checksum".into(),
            "DELETE probe/checksum".into(),
            format!("PUT {blob2}"),
            format!("PUT {ra2}"),
        ]
    );

    // A digest without a size: spool, HEAD blob again, PUT blob, PUT ref.
    let d3 = Digest::from_bytes(UPLOADED);
    let (blob3, ra3) = (blob_key(&d3), ref_key("a", &d3));
    add(&a, meta(&d3, None), UPLOADED).unwrap();
    assert_eq!(
        calls(),
        [
            format!("HEAD {ra3}"),
            format!("HEAD {blob3}"),
            format!("HEAD {blob3}"),
            format!("PUT {blob3}"),
            format!("PUT {ra3}")
        ]
    );

    // A duplicate: the HEAD of the reference only.
    let r = add(&a, meta(&d, None), DATA);
    assert!(matches!(r, Err(Error::AlreadyExists(_))));
    assert_eq!(calls(), [format!("HEAD {ra}")]);

    stat_meta(&a, &d).unwrap();
    assert_eq!(calls(), [format!("HEAD {ra}")]);

    let (mut r, _) = block_on(a.open(&d)).unwrap();
    assert_eq!(calls(), [format!("HEAD {ra}"), format!("HEAD {blob}")]);
    block_on(read_all(&mut r)).unwrap();
    drop(r);
    assert_eq!(calls(), [format!("GET {blob}")]);

    block_on(a.label(&d, labels(&[("K", "v")]))).unwrap();
    assert_eq!(calls(), [format!("HEAD {ra}"), format!("PUT {ra}")]);

    let c = stores.s3_store("c");
    let rc = ref_key("c", &d);
    block_on(c.link(&d, &a)).unwrap();
    assert_eq!(calls(), [format!("HEAD {ra}"), format!("PUT {rc}")]);

    let e = stores.s3_store("e");
    let re = ref_key("e", &d);
    block_on(e.link_pool(&d, None, Labels::new())).unwrap();
    assert_eq!(
        calls(),
        [
            format!("HEAD {re}"),
            format!("HEAD {blob}"),
            format!("PUT {re}")
        ]
    );

    block_on(a.presign_open(&d, MINUTE)).unwrap();
    assert_eq!(calls(), [format!("HEAD {ra}"), format!("HEAD {blob}")]);

    let f = stores.s3_store("f");
    let d4 = Digest::from_bytes(b"to upload");
    block_on(f.presign_add(&d4, 9, MINUTE)).unwrap();
    assert_eq!(
        calls(),
        [
            format!("HEAD {}", ref_key("f", &d4)),
            format!("HEAD {}", blob_key(&d4))
        ]
    );

    let mut w = a.walk();
    let mut infos = block_on(collect(&mut w));
    drop(w);
    assert_eq!(infos.len(), 3);
    assert_eq!(calls(), ["GET "]);
    block_on(infos[0].labels()).unwrap();
    block_on(infos[0].size()).unwrap();
    assert_eq!(calls().len(), 1);

    let mut ns = stores.namespaces();
    block_on(collect(&mut ns));
    drop(ns);
    assert_eq!(calls(), ["GET "]);

    block_on(c.erase(&d)).unwrap();
    assert_eq!(
        calls(),
        [
            format!("DELETE {}", up_key("c", &d)),
            format!("DELETE {rc}")
        ]
    );

    // Every reference, then trash/, blob/ and up/: nothing old to take.
    block_on(stores.reclaim(HOUR)).unwrap();
    assert_eq!(calls(), ["GET ", "GET ", "GET ", "GET "]);
}

/// Nothing is decoded: no request asks for an encoding but `identity`, and
/// a blob answered encoded all the same is refused, not read decoded.
#[test]
fn nothing_is_decoded() {
    let (mock, stores) = setup(|_| {});
    let s = stores.s3_store("a");
    let m = add(
        &s,
        AddMeta {
            labels: labels(&[("K", "v")]),
            ..AddMeta::default()
        },
        DATA,
    )
    .unwrap();
    block_on(s.label(&m.digest, labels(&[("K", "w")]))).unwrap();
    assert_eq!(read(&s, &m.digest).unwrap(), DATA);
    let mut w = s.walk();
    block_on(collect(&mut w));
    drop(w);
    for l in mock.take_log() {
        let ae = l.req.header("accept-encoding");
        assert!(
            ae.is_none() || ae == Some("identity"),
            "{} {} asks for {ae:?}",
            l.req.method,
            l.req.key
        );
    }

    let blob = blob_key(&m.digest);
    mock.set_hook(move |req| {
        (req.method == "GET" && req.key == blob).then(|| Resp {
            status: 200,
            headers: vec![
                ("content-encoding".into(), "gzip".into()),
                ("etag".into(), etag(DATA)),
            ],
            body: DATA.to_vec(),
            head_length: None,
        })
    });
    let r = read(&s, &m.digest);
    assert!(r.is_err(), "an encoded answer was read: {r:?}");
}

/// A label value that cannot be a header value is refused, as Go's client
/// refuses it.
#[test]
fn a_label_that_is_not_a_header_value_is_refused() {
    let (mock, stores) = setup(|_| {});
    let r = add(
        &stores.s3_store("t"),
        AddMeta {
            labels: labels(&[("K", "a\nb")]),
            ..AddMeta::default()
        },
        DATA,
    );
    assert!(r.is_err());
    assert_eq!(mock.count_prefix("refs/"), 0);
}

/// Prefixes keep pools apart in one bucket, and are encoded in URLs.
#[test]
fn prefixes_keep_pools_apart() {
    let mock = MockS3::start();
    let p1 = mock.stores("one");
    let p2 = mock.stores("two/x y+");
    assert_eq!(p1.prefix(), "one/");
    assert_eq!(p2.prefix(), "two/x y+/");
    let m = add_plain(&p1.s3_store("a"), DATA).unwrap();
    assert!(matches!(
        stat_meta(&p2.s3_store("a"), &m.digest),
        Err(Error::NotExist)
    ));
    add_plain(&p2.s3_store("a"), DATA).unwrap();
    let keys = mock.keys();
    assert!(
        keys.contains(&format!("one/{}", blob_key(&m.digest))),
        "{keys:?}"
    );
    assert!(
        keys.contains(&format!("two/x y+/{}", ref_key("a", &m.digest))),
        "{keys:?}"
    );
    let mut ns = p2.namespaces();
    assert_eq!(block_on(collect(&mut ns)), ["a"]);
}
