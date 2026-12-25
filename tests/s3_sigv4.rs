//! The requests the S3 backend signs, byte for byte as Go flob signs them.
//!
//! The Go program (`tests/go/s3.go`, `s3 sigvec`) runs a script of every
//! operation on an in-process fake S3, with a fixed clock and fixed
//! credentials (a session token among them), in a region other than the
//! default and under a prefix that needs encoding, and prints each request as
//! it would go out. The port runs the same script on the mock S3, on the same
//! clock, and must send the same requests: the same method and target, the
//! same values for every signed header and the same `Authorization`, so the
//! same canonical request; and its presigned URLs must be Go's, signature and
//! all. Nothing goes on the network but loopback.
//!
//! Without `go` the test is skipped, unless `FLOB_REQUIRE_GO` is set (CI sets
//! it).

#![cfg(not(target_arch = "wasm32"))]

mod common;

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use common::s3mock::{BUCKET, Logged, MockS3, Object, block_on, collect, read_all};
use common::{go_helper, go_json, hex};
use flob::{
    AddMeta, Algorithm, Credentials, Digest, Error, Labels, Linker, NamespaceUploader, Namespacer,
    PoolLinker, PresignedUpload, Presigner, Reclaimer, S3Config, S3Stores, Store, UploadPresigner,
    Walker,
};
use serde_json::{Value, json};

/// 2026-01-02T03:04:05Z, Go's `vectorTime`.
fn vector_time() -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_secs(1_767_323_045)
}

fn kind(e: &Error) -> String {
    match e {
        Error::NotExist => "not_exist".into(),
        Error::AlreadyExists(_) => "already_exists".into(),
        Error::DigestMismatch => "digest_mismatch".into(),
        Error::IncompatibleStore => "incompatible".into(),
        Error::PresignUnavailable(_) => "presign_unavailable".into(),
        Error::BlobTooLarge(_) => "blob_too_large".into(),
        e => format!("other: {e}"),
    }
}

fn meta(r: flob::Result<flob::Meta>) -> Value {
    match r {
        Ok(m) => json!({"digest": m.digest.as_str(), "size": m.size, "error": ""}),
        Err(e) => json!({"error": kind(&e)}),
    }
}

fn upload(r: flob::Result<PresignedUpload>) -> Value {
    let (up, error) = match r {
        Ok(up) => (up, String::new()),
        Err(e) => (PresignedUpload::default(), kind(&e)),
    };
    let headers = up.headers.iter().map(|(k, v)| (k.clone(), json!(v)));
    json!({
        "pooled": up.pooled,
        "method": up.method,
        "url": up.url,
        "headers": Value::Object(headers.collect()),
        "error": error,
    })
}

fn err_of(r: flob::Result<()>) -> Value {
    json!({"error": r.err().map(|e| kind(&e)).unwrap_or_default()})
}

fn labels_json(l: &Labels) -> Value {
    Value::Object(l.iter().map(|(k, v)| (k.to_owned(), json!(v))).collect())
}

/// A request as the comparison sees it: method, target, `Authorization`, and
/// the signed headers' values with their white space folded as SigV4 folds
/// it (a server reads a value trimmed; the signature covers the folded form).
fn request_view(
    method: &str,
    target: &str,
    header: impl Fn(&str) -> Option<String>,
    content_length: Option<u64>,
) -> Value {
    let auth = header("authorization").unwrap_or_default();
    let signed = auth
        .split("SignedHeaders=")
        .nth(1)
        .and_then(|s| s.split(',').next())
        .unwrap_or("")
        .to_owned();
    let mut values = serde_json::Map::new();
    for name in signed.split(';').filter(|n| !n.is_empty()) {
        let v = header(name).map(|v| v.split_whitespace().collect::<Vec<_>>().join(" "));
        values.insert(name.to_owned(), json!(v));
    }
    json!({
        "method": method,
        "target": target,
        "authorization": auth,
        "signed": values,
        "content_length": content_length,
    })
}

fn rust_view(l: &Logged) -> Value {
    let cl = match l.req.method.as_str() {
        "PUT" | "POST" => l.req.content_length,
        _ => None,
    };
    request_view(
        &l.req.method,
        &l.req.target,
        |n| {
            let vs: Vec<&str> = l
                .req
                .headers
                .iter()
                .filter(|(k, _)| k == n)
                .map(|(_, v)| v.as_str())
                .collect();
            (!vs.is_empty()).then(|| vs.join(","))
        },
        cl,
    )
}

fn go_view(r: &Value) -> Value {
    let method = r["method"].as_str().unwrap();
    let cl = match method {
        "PUT" | "POST" => r["content_length"].as_u64(),
        _ => None,
    };
    request_view(
        method,
        r["target"].as_str().unwrap(),
        |n| r["headers"][n].as_str().map(str::to_owned),
        cl,
    )
}

async fn seek(r: &mut dyn flob::BlobReader, pos: std::io::SeekFrom) -> std::io::Result<u64> {
    core::future::poll_fn(|cx| core::pin::Pin::new(&mut *r).poll_seek(cx, pos)).await
}

#[test]
fn requests_are_signed_as_go_signs_them() {
    let Some(go) = go_helper() else { return };
    let mock = MockS3::start();
    mock.state
        .secrets
        .lock()
        .unwrap()
        .insert("AKIDVECTOR".into(), "vector/secret+key".into());
    mock.set_now(Some(vector_time()));
    let want = go_json(go, &["s3", "sigvec", &mock.endpoint()], "");

    let tmp = common::TempRoot::new("s3-sigvec");
    let stores = S3Stores::new(S3Config {
        endpoint: mock.endpoint(),
        region: "eu-central-1".into(),
        bucket: BUCKET.into(),
        prefix: "pre fix+".into(),
        path_style: true,
        credentials: Some(Arc::new(Credentials {
            access_key_id: "AKIDVECTOR".into(),
            secret_access_key: "vector/secret+key".into(),
            session_token: "tok/en+==".into(),
            expires: None,
        })),
        spool_dir: Some(tmp.path().to_owned()),
        clock: Some(Arc::new(vector_time)),
        ..S3Config::default()
    })
    .unwrap();
    let s = |id: &str| stores.s3_store(id);
    let hello = b"hello";
    let streamed = b"streamed content";
    let sha512 = b"sha512 content";
    let d_hello = Digest::from_bytes(hello);
    let d_streamed = Digest::from_bytes(streamed);
    let d512 = Algorithm::Sha512.digest(sha512);
    let labels = |pairs: &[(&str, &[&str])]| -> Labels {
        pairs
            .iter()
            .map(|(k, vs)| {
                (
                    k.to_string(),
                    vs.iter().map(|v| v.to_string()).collect::<Vec<_>>(),
                )
            })
            .collect()
    };

    let mut got = serde_json::Map::new();
    let mut order = Vec::new();
    let mut step = |name: &str, result: Value| {
        let requests: Vec<Value> = mock.take_log().iter().map(rust_view).collect();
        order.push(name.to_owned());
        got.insert(
            name.to_owned(),
            json!({"requests": requests, "result": result}),
        );
    };

    let r = block_on(s("a").add(
        AddMeta {
            labels: labels(&[
                ("Media-Type", &["text/plain"]),
                ("owner", &["raw key"]),
                ("X-Multi", &["a", "b", " c"]),
                ("Spaces", &["a  b\u{a0}c\u{3000}d"]),
                ("Flob-Size", &["99"]),
            ]),
            ..AddMeta::default()
        },
        &mut &hello[..],
    ));
    step("add_spooled", meta(r));
    let r = block_on(s("a").add(
        AddMeta {
            digest: Some(d_streamed.clone()),
            size: Some(streamed.len() as u64),
            ..AddMeta::default()
        },
        &mut &streamed[..],
    ));
    step("add_streamed", meta(r));
    let r = block_on(s("b/c").add(
        AddMeta {
            digest: Some(d512.clone()),
            labels: labels(&[("K", &["v"])]),
            ..AddMeta::default()
        },
        &mut &sha512[..],
    ));
    step("add_sha512", meta(r));
    let r = block_on(s("b/c").add(
        AddMeta {
            digest: Some(d_hello.clone()),
            ..AddMeta::default()
        },
        &mut &hello[..],
    ));
    step("add_pooled", meta(r));
    let r = block_on(s("a").add(
        AddMeta {
            digest: Some(d_hello.clone()),
            ..AddMeta::default()
        },
        &mut &hello[..],
    ));
    step("add_duplicate", meta(r));
    let r = block_on(async {
        let mut info = s("a").stat(&d_hello).await?;
        Ok::<_, Error>(
            json!({"size": info.size().await?, "labels": labels_json(&info.labels().await?)}),
        )
    });
    step("stat", r.unwrap_or_else(|e| json!({"error": kind(&e)})));
    let r = block_on(s("a").label(&d_hello, labels(&[("Version", &["2"])])));
    step("label", err_of(r));
    let r = block_on(s("한글").link(&d_hello, &s("a")));
    step("link", meta(r));
    let r = block_on(s("~").link_pool(
        &d_streamed,
        Some(streamed.len() as u64),
        labels(&[("Pooled", &["yes"])]),
    ));
    step("link_pool", meta(r));
    let r = block_on(async {
        use std::io::SeekFrom;
        let (mut r, _) = s("a").open(&d_hello).await?;
        seek(&mut *r, SeekFrom::Start(1)).await?;
        let mut b = [0u8; 2];
        let mut n = 0;
        while n < 2 {
            let k =
                core::future::poll_fn(|cx| core::pin::Pin::new(&mut *r).poll_read(cx, &mut b[n..]))
                    .await?;
            assert!(k > 0);
            n += k;
        }
        seek(&mut *r, SeekFrom::Start(0)).await?;
        let all = read_all(&mut r).await?;
        Ok::<_, Error>(json!({
            "partial": String::from_utf8(b.to_vec()).unwrap(),
            "all": String::from_utf8(all).unwrap(),
        }))
    });
    step(
        "open_read",
        r.unwrap_or_else(|e| json!({"error": kind(&e)})),
    );
    let r = block_on(s("a").presign_open(&d_hello, Duration::from_secs(15 * 60)));
    step(
        "presign_open",
        match r {
            Ok((url, m)) => json!({"url": url, "size": m.size, "error": ""}),
            Err(e) => json!({"url": "", "size": 0, "error": kind(&e)}),
        },
    );
    let r = block_on(s("e").presign_add(
        &Digest::from_bytes(b"upload me"),
        9,
        Duration::from_secs(5 * 60),
    ));
    step("presign_add", upload(r));
    let r = block_on(s("e").presign_add(&d_hello, 5, Duration::from_secs(5 * 60)));
    step(
        "presign_add_pooled",
        match r {
            Ok(up) => json!({"pooled": up.pooled, "error": ""}),
            Err(e) => json!({"pooled": false, "error": kind(&e)}),
        },
    );
    // What a client would put through a presigned URL.
    let uploaded = |data: &[u8]| {
        mock.put(
            &format!(
                "pre fix+/up/up/sha256/{}",
                Digest::from_bytes(data).encoded()
            ),
            Object {
                data: data.to_vec(),
                modified: vector_time(),
                meta: Default::default(),
                content_type: String::new(),
                content_encoding: String::new(),
                checksum: String::new(),
            },
        );
    };
    let up = s("up");
    let ttl = Duration::from_secs(5 * 60);
    let mine = b"upload mine";
    let (d_mine, n) = (Digest::from_bytes(mine), mine.len() as u64);
    let r = block_on(up.presign_upload(&d_mine, n, ttl));
    step("presign_upload", upload(r));
    let r = block_on(up.presign_upload(&d_hello, 5, ttl));
    step("presign_upload_pooled", upload(r));
    let r = block_on(up.presign_upload(&d_mine, (5 << 30) + 1, ttl));
    step("presign_upload_too_large", upload(r));
    let r = block_on(up.take_upload(&d_hello, None, Labels::new()));
    step("take_upload_absent", meta(r));
    uploaded(mine);
    let r = block_on(up.take_upload(&d_mine, Some(n), labels(&[("Taken", &["yes"])])));
    step("take_upload", meta(r));
    uploaded(hello);
    let r = block_on(up.take_upload(&d_hello, None, Labels::new()));
    step("take_upload_pooled", meta(r));
    uploaded(hello);
    let r = block_on(up.take_upload(&d_hello, None, Labels::new()));
    step("take_upload_duplicate", meta(r));
    uploaded(b"dropped");
    let r = block_on(up.drop_uploads());
    step("drop_uploads", err_of(r));
    let a = s("a");
    let mut walk = a.walk();
    let infos = block_on(collect(&mut walk));
    drop(walk);
    step(
        "walk",
        json!(
            infos
                .iter()
                .map(|i| i.digest().as_str())
                .collect::<Vec<_>>()
        ),
    );
    let mut ns = stores.namespaces();
    let ids = block_on(collect(&mut ns));
    drop(ns);
    step(
        "namespaces",
        json!(ids.iter().map(|id| hex(id.as_bytes())).collect::<Vec<_>>()),
    );
    let r = block_on(s("b/c").erase(&d512));
    step("erase", err_of(r));
    // The erased sha512 blob, as though written two hours ago.
    mock.age(
        &format!("pre fix+/blob/sha512/{}", d512.encoded()),
        Duration::from_secs(2 * 3600),
    );
    // And an upload that was not taken, as old.
    uploaded(b"never taken");
    mock.age(
        &format!(
            "pre fix+/up/up/sha256/{}",
            Digest::from_bytes(b"never taken").encoded()
        ),
        Duration::from_secs(2 * 3600),
    );
    let r = block_on(stores.reclaim(Duration::from_secs(3600)));
    step(
        "reclaim",
        match r {
            Ok(n) => json!({"removed": n, "error": ""}),
            Err(e) => json!({"removed": e.removed, "error": kind(&e.error)}),
        },
    );

    assert_eq!(json!(order), want["order"], "the steps");
    let mut total = 0;
    for name in &order {
        let (g, w) = (&got[name], &want[name]);
        let want_requests: Vec<Value> = w["requests"]
            .as_array()
            .unwrap()
            .iter()
            .map(go_view)
            .collect();
        let got_requests = g["requests"].as_array().unwrap();
        for (i, (g, w)) in got_requests.iter().zip(&want_requests).enumerate() {
            assert_eq!(g, w, "{name}: request {i}");
        }
        assert_eq!(
            got_requests.len(),
            want_requests.len(),
            "{name}: requests\nport: {got_requests:#?}\nGo: {want_requests:#?}"
        );
        total += got_requests.len();
        let (mut result, mut want_result) = (g["result"].clone(), w["result"].clone());
        // Go answers partial metadata beside an error; only the error is
        // compared then.
        for r in [&mut result, &mut want_result] {
            if r["error"].as_str().is_some_and(|e| !e.is_empty()) && r.get("digest").is_some() {
                *r = json!({"error": r["error"].clone()});
            }
        }
        assert_eq!(result, want_result, "{name}: result");
    }
    assert!(total > 40, "only {total} requests compared");
}
