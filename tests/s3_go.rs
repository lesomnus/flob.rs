//! The S3 backend against Go flob's `S3Stores` on one bucket of a real
//! service, both ways: what Go writes the port reads as Go does, what the
//! port writes Go reads as it wrote it, the objects either writes are the
//! same keys with the same metadata, each one's reclaim finds what the other's
//! erases left, and a URL either presigns the other's pool takes.
//!
//! It needs the service of `FLOB_TEST_S3`
//! (`http://<key>:<secret>@<host:port>/<bucket>`, versitygw in CI) and the
//! program of `tests/go`; without either it is skipped, unless
//! `FLOB_REQUIRE_S3` and `FLOB_REQUIRE_GO` are set, as CI's `s3` job sets
//! them. Each test works under a prefix of its own.

#![cfg(not(target_arch = "wasm32"))]

mod common;

use std::sync::OnceLock;
use std::time::Duration;

use common::s3mock::{block_on, collect, fresh_prefix, http, read_all, service_config, skip};
use common::{go_helper, go_json, hex, unhex};
use flob::{
    AddMeta, Algorithm, Digest, Error, Labels, Linker, NamespaceUploader, Namespacer, PoolLinker,
    Presigner, Reclaimer, S3Stores, Store, UploadPresigner, Walker,
};
use serde_json::{Value, json};

/// The Go program and a pool of the service under a fresh prefix, the
/// bucket made once; `None` when either is missing.
fn setup(test: &str) -> Option<(&'static std::path::Path, String)> {
    let go = go_helper()?;
    if service_config("").is_none() {
        skip(test);
        return None;
    }
    static BUCKET: OnceLock<()> = OnceLock::new();
    BUCKET.get_or_init(|| {
        go_json(go, &["s3", "mkbucket"], "");
    });
    Some((go, fresh_prefix(test)))
}

fn stores(prefix: &str) -> S3Stores {
    S3Stores::new(service_config(prefix).unwrap()).unwrap()
}

/// Namespace IDs that need encoding, or are not paths at all.
const NS: [&str; 10] = [
    "simple",
    "",
    "..",
    "a/b",
    "#?\\\x00",
    "한글",
    "~",
    "with space",
    "%2F",
    ".",
];

fn ns(i: usize) -> String {
    hex(NS[i].as_bytes())
}

fn labels(entries: &[(&str, &[&str])]) -> Value {
    Value::Object(
        entries
            .iter()
            .map(|(k, vs)| ((*k).to_owned(), json!(vs)))
            .collect(),
    )
}

fn add(i: usize, content: &[u8], digest: Option<&Digest>, size: Option<u64>, l: Value) -> Value {
    json!({"op": "add", "ns": ns(i), "content": hex(content),
           "digest": digest.map_or("", |d| d.as_str()), "size": size, "labels": l})
}

/// The operations both sides run on an empty pool, in order: every path of
/// an add (spooled, verified against the pool, streamed, sha512), every
/// refusal, links and pool links, labels at the edges of what metadata
/// holds, erasures.
fn script() -> Vec<Value> {
    let hello = b"hello";
    let d_hello = Digest::from_bytes(hello);
    let streamed = b"streamed straight to the bucket";
    let d_streamed = Digest::from_bytes(streamed);
    let spooled = b"spooled with its digest";
    let d512 = Algorithm::Sha512.digest(b"sha512 content");
    let gone = Digest::from_bytes(b"erased everywhere");
    let never = Digest::from_bytes(b"never added");
    let y = Digest::from_bytes(b"y");
    let n = |b: &[u8]| Some(b.len() as u64);
    vec![
        add(
            0,
            hello,
            None,
            None,
            labels(&[("Media-Type", &["text/plain"]), ("owner", &["raw key"])]),
        ),
        add(1, hello, Some(&d_hello), n(hello), json!({})),
        add(
            2,
            streamed,
            Some(&d_streamed),
            n(streamed),
            labels(&[("X-Multi", &["a", "b", " c"])]),
        ),
        add(
            3,
            spooled,
            Some(&Digest::from_bytes(spooled)),
            None,
            json!({}),
        ),
        add(
            4,
            b"sha512 content",
            Some(&d512),
            n(b"sha512 content"),
            labels(&[("K", &["v1", "v2"])]),
        ),
        add(0, hello, Some(&d_hello), None, json!({})),
        add(0, hello, None, None, json!({})),
        // Other bytes: streamed (the service refuses them), then spooled.
        add(5, b"x", Some(&y), Some(1), json!({})),
        add(5, b"z", Some(&y), None, json!({})),
        add(5, b"yy", Some(&y), Some(2), json!({})),
        json!({"op": "link", "ns": ns(6), "from": ns(0), "digest": d_hello.as_str()}),
        json!({"op": "link", "ns": ns(6), "from": ns(0), "digest": d_hello.as_str()}),
        json!({"op": "link", "ns": ns(7), "from": ns(8), "digest": d_hello.as_str()}),
        json!({"op": "label", "ns": ns(6), "digest": d_hello.as_str(),
               "labels": labels(&[("Owner", &["relabelled"]), ("version", &["2"])])}),
        json!({"op": "label", "ns": ns(7), "digest": d_hello.as_str(), "labels": {}}),
        json!({"op": "pool", "ns": ns(7), "digest": d_streamed.as_str(), "size": streamed.len(),
               "labels": labels(&[("Pooled", &["yes"])])}),
        json!({"op": "pool", "ns": ns(8), "digest": d_streamed.as_str(), "size": streamed.len() + 1, "labels": {}}),
        json!({"op": "pool", "ns": ns(8), "digest": never.as_str(), "size": null, "labels": {}}),
        json!({"op": "pool", "ns": ns(7), "digest": d_streamed.as_str(), "size": null, "labels": {}}),
        add(9, b"erased everywhere", None, None, json!({})),
        add(
            8,
            b"erased everywhere",
            Some(&gone),
            n(b"erased everywhere"),
            json!({}),
        ),
        json!({"op": "erase", "ns": ns(9), "digest": gone.as_str()}),
        json!({"op": "erase", "ns": ns(8), "digest": gone.as_str()}),
        json!({"op": "erase", "ns": ns(8), "digest": gone.as_str()}),
        // Labels: canonical keys, several values, a value of 1 KiB, one of
        // 3 KiB (over S3's 2 KiB of metadata), one that is not ASCII, an
        // empty key (skipped), white space inside a value.
        add(
            1,
            b"canonical keys",
            None,
            None,
            labels(&[
                ("with_underscore", &["u"]),
                ("UPPER", &["U"]),
                ("multi", &["a", "b"]),
                ("", &["skipped"]),
                ("Spaces", &["a  b"]),
            ]),
        ),
        add(
            2,
            b"a big label",
            None,
            None,
            labels(&[("Big", &[&"x".repeat(1024)])]),
        ),
        add(
            3,
            b"a huge label",
            None,
            None,
            labels(&[("Huge", &[&"y".repeat(3 * 1024)])]),
        ),
        add(
            4,
            b"a unicode label",
            None,
            None,
            labels(&[("Unicode", &["caf\u{e9}"])]),
        ),
        add(9, &big(), None, None, json!({})),
        add(
            9,
            &big()[1..],
            Some(&Digest::from_bytes(&big()[1..])),
            Some(big().len() as u64 - 1),
            json!({}),
        ),
    ]
}

fn big() -> Vec<u8> {
    (0..1_000_000u32).map(|i| (i % 251) as u8).collect()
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

/// Any other failure is the same failure whatever its message says.
fn without_messages(v: &Value) -> Value {
    match v {
        Value::String(s) if s.starts_with("other: ") => json!("other"),
        Value::Array(a) => Value::Array(a.iter().map(without_messages).collect()),
        Value::Object(o) => Value::Object(
            o.iter()
                .map(|(k, v)| (k.clone(), without_messages(v)))
                .collect(),
        ),
        v => v.clone(),
    }
}

fn to_labels(v: &Value) -> Labels {
    v.as_object()
        .map(|m| {
            m.iter()
                .map(|(k, vs)| {
                    let vs: Vec<String> = vs
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|v| v.as_str().unwrap().to_owned())
                        .collect();
                    (k.clone(), vs)
                })
                .collect()
        })
        .unwrap_or_default()
}

fn id_of(v: &Value) -> String {
    String::from_utf8(unhex(v.as_str().unwrap())).unwrap()
}

/// The port runs the script under `prefix`, answering as the Go program does.
fn apply(prefix: &str, ops: &[Value]) -> Value {
    let stores = stores(prefix);
    let mut out = Vec::new();
    for o in ops {
        let s = stores.s3_store(&id_of(&o["ns"]));
        let digest = || Digest::parse(o["digest"].as_str().unwrap()).unwrap();
        let res: Result<Option<flob::Meta>, Error> = block_on(async {
            match o["op"].as_str().unwrap() {
                "add" => {
                    let content = unhex(o["content"].as_str().unwrap());
                    let d = o["digest"].as_str().unwrap();
                    let meta = AddMeta {
                        digest: (!d.is_empty()).then(|| Digest::parse(d).unwrap()),
                        size: o["size"].as_u64(),
                        labels: to_labels(&o["labels"]),
                    };
                    s.add(meta, &mut content.as_slice()).await.map(Some)
                }
                "link" => s
                    .link(&digest(), &stores.s3_store(&id_of(&o["from"])))
                    .await
                    .map(Some),
                "pool" => s
                    .link_pool(&digest(), o["size"].as_u64(), to_labels(&o["labels"]))
                    .await
                    .map(Some),
                "label" => s
                    .label(&digest(), to_labels(&o["labels"]))
                    .await
                    .map(|_| None),
                "erase" => s.erase(&digest()).await.map(|_| None),
                op => panic!("op {op}"),
            }
        });
        out.push(match res {
            Ok(m) => json!({
                "digest": m.as_ref().map_or("", |m| m.digest.as_str()),
                "size": m.map_or(0, |m| m.size),
                "error": "",
            }),
            Err(e) => json!({"digest": "", "size": 0, "error": kind(&e)}),
        });
    }
    Value::Array(out)
}

fn labels_json(l: &Labels) -> Value {
    Value::Object(l.iter().map(|(k, v)| (k.to_owned(), json!(v))).collect())
}

/// What the port sees under `prefix`, in the shape of the Go program's
/// `s3 dump`.
fn dump(prefix: &str) -> Value {
    let stores = stores(prefix);
    block_on(async {
        let mut ns = stores.namespaces();
        let ids = collect(&mut ns).await;
        drop(ns);
        let mut namespaces: Vec<String> = ids.iter().map(|id| hex(id.as_bytes())).collect();
        namespaces.sort();
        let mut entries = serde_json::Map::new();
        for id in &ids {
            let s = stores.s3_store(id);
            let mut list = Vec::new();
            let mut walk = s.walk();
            let infos = collect(&mut walk).await;
            drop(walk);
            for mut info in infos {
                let d = info.digest().clone();
                let size = info.size().await.expect("size");
                let added = info.added().await.expect("added");
                let l = info.labels().await.expect("labels");
                let mut st = s.stat(&d).await.expect("stat");
                let stat_size = st.size().await.unwrap();
                let stat_added = st.added().await.unwrap();
                let stat_labels = st.labels().await.unwrap();
                let (read_digest, open_error) = match s.open(&d).await {
                    Ok((mut r, _)) => match read_all(&mut r).await {
                        Ok(b) => (d.algorithm().digest(&b).as_str().to_owned(), String::new()),
                        Err(e) => (String::new(), format!("other: {e}")),
                    },
                    Err(e) => (String::new(), kind(&e)),
                };
                let secs =
                    |t: flob::SystemTime| t.duration_since(flob::SystemTime::UNIX_EPOCH).unwrap();
                list.push(json!({
                    "digest": d.as_str(),
                    "size": size,
                    "stat_size": stat_size,
                    "walk_added_ms": secs(added).as_millis() as i64,
                    "stat_added_s": secs(stat_added).as_secs() as i64,
                    "labels": labels_json(&l),
                    "stat_labels": labels_json(&stat_labels),
                    "read_digest": read_digest,
                    "open_error": open_error,
                }));
            }
            list.sort_by(|a, b| a["digest"].as_str().cmp(&b["digest"].as_str()));
            entries.insert(hex(id.as_bytes()), Value::Array(list));
        }
        json!({"namespaces": namespaces, "entries": entries})
    })
}

fn assert_same(what: &str, go: &Value, rust: &Value) {
    if go != rust {
        panic!(
            "{what}: Go and the port differ\nGo:   {}\nport: {}",
            serde_json::to_string_pretty(go).unwrap(),
            serde_json::to_string_pretty(rust).unwrap()
        );
    }
}

/// The objects under `prefix` as Go's own requests list them: key (less the
/// prefix), size, type, encoding, ETag, metadata, and a hash of the body.
fn raw(go: &std::path::Path, prefix: &str) -> Value {
    go_json(go, &["s3", "raw", prefix], "")
}

fn go_apply(go: &std::path::Path, prefix: &str, ops: &[Value]) -> Value {
    go_json(
        go,
        &["s3", "apply", prefix],
        &Value::Array(ops.to_vec()).to_string(),
    )
}

fn go_dump(go: &std::path::Path, prefix: &str) -> Value {
    go_json(go, &["s3", "dump", prefix], "")
}

/// Go and the port each run the script on a pool of their own; each reads
/// the other's pool as its writer does; the two pools are the same objects
/// with the same metadata, key by key. Then each changes the other's pool
/// with the same operations, and the two are compared again.
#[test]
fn go_and_port_share_a_bucket() {
    let Some((go, base)) = setup("cross") else {
        return;
    };
    let (p_go, p_rust) = (format!("{base}go/"), format!("{base}port x+/"));
    let ops = script();
    let r_go = go_apply(go, &p_go, &ops);
    let r_rust = apply(&p_rust, &ops);
    assert_same(
        "results",
        &without_messages(&r_go),
        &without_messages(&r_rust),
    );
    // What the script promised.
    let errors: Vec<&str> = r_rust
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["error"].as_str().unwrap())
        .collect();
    assert_eq!(errors[5], "already_exists");
    assert_eq!(errors[6], "already_exists");
    assert_eq!(&errors[7..10], ["digest_mismatch"; 3]);
    assert_eq!(errors[11], "already_exists");
    assert_eq!(errors[12], "not_exist");
    assert_eq!(errors[14], "not_exist");
    assert_eq!(errors[16], "digest_mismatch");
    assert_eq!(errors[17], "not_exist");
    assert_eq!(errors[18], "already_exists");
    eprintln!("label of 3 KiB: {:?}", errors[26]);
    eprintln!("non-ASCII label: {:?}", errors[27]);

    for p in [&p_go, &p_rust] {
        assert_same(&format!("dump of {p}"), &go_dump(go, p), &dump(p));
    }
    let (raw_go, raw_rust) = (raw(go, &p_go), raw(go, &p_rust));
    assert_same("objects", &raw_go, &raw_rust);
    let keys = raw_go.as_array().unwrap().len();
    assert!(keys > 20, "only {keys} objects");

    // Each changes the other's pool.
    let d_hello = Digest::from_bytes(b"hello");
    let d_streamed = Digest::from_bytes(b"streamed straight to the bucket");
    let more = vec![
        json!({"op": "link", "ns": ns(8), "from": ns(2), "digest": d_streamed.as_str()}),
        json!({"op": "label", "ns": ns(0), "digest": d_hello.as_str(), "labels": labels(&[("Changed", &["by the other"])])}),
        json!({"op": "erase", "ns": ns(1), "digest": d_hello.as_str()}),
        json!({"op": "pool", "ns": ns(1), "digest": d_hello.as_str(), "size": 5, "labels": labels(&[("Again", &["yes"])])}),
        add(5, b"y", Some(&Digest::from_bytes(b"y")), Some(1), json!({})),
        add(4, b"hello", None, None, json!({})),
    ];
    let r_go = go_apply(go, &p_rust, &more);
    let r_rust = apply(&p_go, &more);
    assert_same(
        "results of the changes",
        &without_messages(&r_go),
        &without_messages(&r_rust),
    );
    for p in [&p_go, &p_rust] {
        assert_same(&format!("dump of {p} after"), &go_dump(go, p), &dump(p));
    }
    assert_same("objects after", &raw(go, &p_go), &raw(go, &p_rust));

    // An empty blob, both ways: the port adds it and Go reads it; Go adds it
    // (with Content-Length: 0 since flob#65) and the port reads it.
    let empty = Digest::from_bytes(b"");
    let m = block_on(
        stores(&p_rust)
            .s3_store(NS[0])
            .add(AddMeta::default(), &mut &b""[..]),
    )
    .unwrap();
    assert_eq!((m.digest.clone(), m.size), (empty.clone(), 0));
    let r = go_json(go, &["s3", "read", &p_rust, &ns(0), empty.as_str()], "");
    assert_eq!(r, json!({"hex": "", "error": ""}));
    let r = go_apply(go, &p_go, &[add(0, b"", None, None, json!({}))]);
    assert_eq!(r[0]["error"], "", "Go's add of an empty blob: {r}");
    let (mut r, _) = block_on(stores(&p_go).s3_store(NS[0]).open(&empty)).unwrap();
    let got = block_on(read_all(&mut r)).unwrap();
    assert!(got.is_empty(), "the port read {got:?}");
}

fn go_reclaim(go: &std::path::Path, prefix: &str, grace: Duration) -> Value {
    go_json(
        go,
        &["s3", "reclaim", prefix, &grace.as_millis().to_string()],
        "",
    )
}

fn keys(go: &std::path::Path, prefix: &str) -> Vec<String> {
    raw(go, prefix)
        .as_array()
        .unwrap()
        .iter()
        .map(|o| o["key"].as_str().unwrap().to_owned())
        .collect()
}

/// Erasures by one, reclaims by the other, with a short grace on the
/// service's own clock: young bytes stay, old unreferenced bytes are put
/// aside and then removed, referenced ones stay, and a reference written
/// while its blob is aside reads it and puts it back.
#[test]
fn erase_and_reclaim_across() {
    let Some((go, prefix)) = setup("reclaim") else {
        return;
    };
    let grace = Duration::from_secs(3);
    let wait = || std::thread::sleep(grace + Duration::from_millis(1500));
    let s = stores(&prefix);
    let (x, y, z) = (
        b"erased by the port".as_slice(),
        b"still referenced".as_slice(),
        b"put aside, then wanted".as_slice(),
    );
    let (dx, dy, dz) = (
        Digest::from_bytes(x),
        Digest::from_bytes(y),
        Digest::from_bytes(z),
    );
    let r = go_apply(
        go,
        &prefix,
        &[
            add(0, x, None, None, json!({})),
            add(0, y, None, None, json!({})),
            add(1, z, None, None, json!({})),
            json!({"op": "erase", "ns": ns(1), "digest": dz.as_str()}),
        ],
    );
    assert!(
        r.as_array().unwrap().iter().all(|r| r["error"] == ""),
        "{r}"
    );
    block_on(s.s3_store(NS[0]).erase(&dx)).unwrap();

    // Young: nothing moves.
    assert_eq!(block_on(s.reclaim(grace)).unwrap(), 0);
    assert_eq!(
        go_reclaim(go, &prefix, grace),
        json!({"removed": 0, "error": ""})
    );
    let blob = |d: &Digest| format!("blob/sha256/{}", d.encoded());
    let trash = |d: &Digest| format!("trash/sha256/{}", d.encoded());
    let k = keys(go, &prefix);
    for d in [&dx, &dy, &dz] {
        assert!(k.contains(&blob(d)), "{k:?}");
    }

    // Old: Go puts the two unreferenced blobs aside.
    wait();
    assert_eq!(
        go_reclaim(go, &prefix, grace),
        json!({"removed": 0, "error": ""})
    );
    let k = keys(go, &prefix);
    assert!(k.contains(&trash(&dx)) && !k.contains(&blob(&dx)), "{k:?}");
    assert!(k.contains(&trash(&dz)) && !k.contains(&blob(&dz)), "{k:?}");
    assert!(k.contains(&blob(&dy)) && !k.contains(&trash(&dy)), "{k:?}");

    // Aside, it is not in the pool for a link, nor pooled for an upload.
    let r = block_on(s.s3_store("other").link_pool(&dx, None, Labels::new()));
    assert!(matches!(r, Err(Error::NotExist)), "{r:?}");
    let up = block_on(s.s3_store("other").presign_add(
        &dx,
        x.len() as u64,
        Duration::from_secs(60),
    ))
    .unwrap();
    assert!(!up.pooled);

    // A reference written while z is aside, as a racing add writes it.
    let r = go_json(
        go,
        &["s3", "rawput", &prefix],
        &json!({"key": format!("refs/{}/sha256/{}", flob::namespace_segment(NS[2]), dz.encoded()),
                "meta": {"x-amz-meta-flob-size": z.len().to_string()}})
        .to_string(),
    );
    assert_eq!(r["status"], 200, "{r}");
    let b = s.s3_store(NS[2]);
    assert_eq!(block_on(common::s3mock::read_blob(&b, &dz)).unwrap(), z);
    let (url, _) = block_on(b.presign_open(&dz, Duration::from_secs(60))).unwrap();
    assert!(url.contains("/trash/"), "{url}");

    // The port's sweep: x removed, z put back.
    wait();
    assert_eq!(block_on(s.reclaim(grace)).unwrap(), 1);
    let k = keys(go, &prefix);
    assert!(!k.contains(&trash(&dx)) && !k.contains(&blob(&dx)), "{k:?}");
    assert!(k.contains(&blob(&dz)) && !k.contains(&trash(&dz)), "{k:?}");
    let r = go_json(go, &["s3", "read", &prefix, &ns(2), dz.as_str()], "");
    assert_eq!(r, json!({"hex": hex(z), "error": ""}));
    assert_same(
        "dump after the sweeps",
        &go_dump(go, &prefix),
        &dump(&prefix),
    );

    // And the other way: the port erases y's last reference, Go sweeps
    // twice.
    block_on(s.s3_store(NS[0]).erase(&dy)).unwrap();
    wait();
    assert_eq!(
        go_reclaim(go, &prefix, grace),
        json!({"removed": 0, "error": ""})
    );
    wait();
    assert_eq!(
        go_reclaim(go, &prefix, grace),
        json!({"removed": 1, "error": ""})
    );
    let k = keys(go, &prefix);
    assert!(!k.iter().any(|k| k.ends_with(dy.encoded())), "{k:?}");

    // A grace of nothing is refused on both sides.
    let r = block_on(s.reclaim(Duration::ZERO));
    assert!(
        matches!(
            r,
            Err(flob::ReclaimError {
                error: Error::NoGrace,
                ..
            })
        ),
        "{r:?}"
    );
    assert!(
        go_reclaim(go, &prefix, Duration::ZERO)["error"]
            .as_str()
            .unwrap()
            != ""
    );
}

/// Sends `body` to a presigned upload, with `headers` in place of its own
/// when given, and answers the status and what the service said.
fn send(url: &str, headers: &[(String, String)], body: &[u8]) -> (u16, String) {
    block_on(async {
        let mut req = http().put(url);
        for (n, v) in headers {
            req = req.header(n, v);
        }
        let len = body.len();
        let res = req
            .body(reqwest::Body::wrap_stream(Once(Some(body.to_vec()))))
            .send()
            .await;
        match res {
            Ok(res) => {
                let status = res.status().as_u16();
                let text = res.text().await.unwrap_or_default();
                let code = text
                    .split("<Code>")
                    .nth(1)
                    .and_then(|c| c.split('<').next())
                    .unwrap_or("")
                    .to_owned();
                (status, code)
            }
            Err(e) => (0, format!("{len} bytes: {e}")),
        }
    })
}

struct Once(Option<Vec<u8>>);

impl flob::Stream for Once {
    type Item = std::io::Result<Vec<u8>>;
    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        std::task::Poll::Ready(self.0.take().map(Ok))
    }
}

/// Request headers, by name and value, in order.
type Headers = Vec<(String, String)>;

fn with(headers: &[(String, String)], name: &str, value: Option<&str>) -> Headers {
    let mut h: Vec<(String, String)> = headers
        .iter()
        .filter(|(n, _)| !n.eq_ignore_ascii_case(name))
        .cloned()
        .collect();
    if let Some(v) = value {
        h.push((name.to_owned(), v.to_owned()));
    }
    h
}

/// The port's presigned upload on the service, as Go's was tried in
/// lesomnus/flob#61: the right bytes are stored, anything else is refused,
/// the URL cannot replace what it stored; Go's pool then links and reads the
/// blob. And the other way: Go's presigned upload, linked and read by the
/// port. Presigned downloads from each are read by plain GETs.
#[test]
fn presigned_urls_across() {
    let Some((go, prefix)) = setup("presign") else {
        return;
    };
    let content = b"uploaded by the client itself".as_slice();
    let d = Digest::from_bytes(content);
    let n = content.len();
    let s = stores(&prefix);
    let up = block_on(
        s.s3_store("ns")
            .presign_add(&d, n as u64, Duration::from_secs(300)),
    )
    .unwrap();
    assert!(!up.pooled && up.method == "PUT");
    let other = content.to_ascii_uppercase();
    let other_sum = {
        let h = Digest::from_bytes(&other);
        let bytes = unhex(h.encoded());
        common::s3mock::base64(&bytes)
    };
    let h = &up.headers;
    let (fewer, more) = ((n - 1).to_string(), (n + 1).to_string());
    let cases: Vec<(&str, Headers, Vec<u8>)> = vec![
        ("other bytes of the same length", h.clone(), other.clone()),
        (
            "other bytes with their own checksum",
            with(h, "X-Amz-Checksum-Sha256", Some(&other_sum)),
            other.clone(),
        ),
        (
            "other bytes without the checksum",
            with(h, "X-Amz-Checksum-Sha256", None),
            other.clone(),
        ),
        (
            "fewer bytes",
            with(h, "Content-Length", Some(&fewer)),
            content[..n - 1].to_vec(),
        ),
        (
            "more bytes",
            with(h, "Content-Length", Some(&more)),
            [content, b"!"].concat(),
        ),
        (
            "another content type",
            with(h, "Content-Type", Some("text/html")),
            content.to_vec(),
        ),
        (
            "no If-None-Match",
            with(h, "If-None-Match", None),
            content.to_vec(),
        ),
        (
            "metadata of its own",
            with(h, "X-Amz-Meta-Owner", Some("client")),
            content.to_vec(),
        ),
        (
            "a content encoding of its own",
            with(h, "Content-Encoding", Some("gzip")),
            content.to_vec(),
        ),
    ];
    let mut table = Vec::new();
    let blob = format!("blob/sha256/{}", d.encoded());
    for (name, headers, body) in cases {
        let (status, code) = send(&up.url, &headers, &body);
        let stored = keys(go, &prefix).contains(&blob);
        table.push(format!(
            "{name}: {status} {code}{}",
            if stored { " (STORED)" } else { "" }
        ));
        if name == "a content encoding of its own" {
            // Not signed (not an x-amz-* header): stored, as Go's was; a link
            // refuses what it stored, and the bytes are taken out again.
            if stored {
                assert!(block_on(s.s3_store("ns").link_pool(&d, None, Labels::new())).is_err());
            }
            continue;
        }
        assert!(!stored, "{name}: stored ({status} {code})");
        assert!((400..500).contains(&status), "{name}: {status} {code}");
    }
    eprintln!(
        "presigned upload refusals on the service:\n  {}",
        table.join("\n  ")
    );
    // The encoded object, if the service stored it, would answer the next
    // PUT 412: start again under a fresh digest for the rest.
    let content = b"uploaded by the client, for real".as_slice();
    let d = Digest::from_bytes(content);
    let up = block_on(s.s3_store("ns").presign_add(
        &d,
        content.len() as u64,
        Duration::from_secs(300),
    ))
    .unwrap();
    assert_eq!(send(&up.url, &up.headers, content).0, 200);
    let (status, code) = send(&up.url, &up.headers, content);
    assert_eq!(
        (status, code.as_str()),
        (412, "PreconditionFailed"),
        "the second PUT"
    );
    eprintln!("  right bytes: 200\n  the same PUT again: {status} {code}");

    // Go's pool links what the port's URL uploaded, and reads it.
    let r = go_apply(
        go,
        &prefix,
        &[
            json!({"op": "pool", "ns": ns(3), "digest": d.as_str(), "size": content.len(), "labels": {}}),
        ],
    );
    assert_eq!(r[0]["error"], "", "{r}");
    let r = go_json(go, &["s3", "read", &prefix, &ns(3), d.as_str()], "");
    assert_eq!(r["hex"], hex(content));
    // The port's presigned download, of what Go linked: read by a plain GET.
    let (url, m) = block_on(s.s3_store(NS[3]).presign_open(&d, Duration::from_secs(60))).unwrap();
    assert_eq!(m.size, content.len() as u64);
    let got = block_on(async {
        http()
            .get(&url)
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap()
    });
    assert_eq!(&got[..], content);

    // Go's presigned upload, linked and read by the port.
    let content = b"uploaded through Go's URL".as_slice();
    let d = Digest::from_bytes(content);
    let r = go_json(
        go,
        &[
            "s3",
            "presign-add",
            &prefix,
            &ns(4),
            d.as_str(),
            &content.len().to_string(),
        ],
        "",
    );
    assert_eq!(r["error"], "", "{r}");
    let headers: Vec<(String, String)> = r["headers"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(k, v)| (k.clone(), v.as_str().unwrap().to_owned()))
        .collect();
    assert_eq!(send(r["url"].as_str().unwrap(), &headers, content).0, 200);
    let m = block_on(
        s.s3_store(NS[5])
            .link_pool(&d, Some(content.len() as u64), Labels::new()),
    )
    .unwrap();
    assert_eq!(m.size, content.len() as u64);
    assert_eq!(
        block_on(common::s3mock::read_blob(&s.s3_store(NS[5]), &d)).unwrap(),
        content
    );
    // Go's presigned download, read by a plain GET.
    let r = go_json(go, &["s3", "presign-open", &prefix, &ns(5), d.as_str()], "");
    assert_eq!(r["error"], "", "{r}");
    let got = block_on(async {
        http()
            .get(r["url"].as_str().unwrap())
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap()
    });
    assert_eq!(&got[..], content);
    // Pooled for both, now.
    let up = block_on(s.s3_store("third").presign_add(
        &d,
        content.len() as u64,
        Duration::from_secs(60),
    ))
    .unwrap();
    assert!(up.pooled);
    let r = go_json(
        go,
        &[
            "s3",
            "presign-add",
            &prefix,
            &hex(b"third"),
            d.as_str(),
            &content.len().to_string(),
        ],
        "",
    );
    assert_eq!(r["pooled"], true, "{r}");
}

/// An upload for one namespace is at the same key for both: what the port's
/// URL put, Go takes, and the other way; neither takes it for another.
#[test]
fn namespace_uploads_across() {
    let Some((go, prefix)) = setup("namespace-upload") else {
        return;
    };
    let s = stores(&prefix);
    let ttl = Duration::from_secs(300);
    for (i, id) in NS.iter().enumerate() {
        let mine = s.s3_store(id);
        let content = format!("uploaded for namespace {i} through the port's URL").into_bytes();
        let d = Digest::from_bytes(&content);
        let n = content.len();
        let go_take = |ns: &str| {
            let n = n.to_string();
            let args = ["s3", "take-upload", &prefix, ns, d.as_str(), &n];
            go_json(go, &args, "")["error"].as_str().unwrap().to_owned()
        };
        let up = block_on(mine.presign_upload(&d, n as u64, ttl)).unwrap();
        assert_eq!(send(&up.url, &up.headers, &content).0, 200, "{id:?}");
        assert_eq!(go_take(&hex(b"another")), "not_exist", "{id:?}");
        assert_eq!(go_take(&ns(i)), "", "{id:?}");
        let got = block_on(common::s3mock::read_blob(&mine, &d)).unwrap();
        assert_eq!(got, content, "{id:?}");

        let content = format!("uploaded for namespace {i} through Go's URL").into_bytes();
        let d = Digest::from_bytes(&content);
        let n = content.len();
        let args = ["s3", "presign-upload", &prefix, &ns(i), d.as_str()];
        let r = go_json(go, &[&args[..], &[&n.to_string()]].concat(), "");
        assert_eq!(r["error"], "", "{r}");
        let headers: Headers = r["headers"]
            .as_object()
            .unwrap()
            .iter()
            .map(|(k, v)| (k.clone(), v.as_str().unwrap().to_owned()))
            .collect();
        assert_eq!(
            send(r["url"].as_str().unwrap(), &headers, &content).0,
            200,
            "{id:?}"
        );
        let r = block_on(s.s3_store("another").take_upload(&d, None, Labels::new()));
        assert!(matches!(r, Err(Error::NotExist)), "{id:?}: {r:?}");
        block_on(mine.take_upload(&d, Some(n as u64), Labels::new())).unwrap();
        let r = go_json(go, &["s3", "read", &prefix, &ns(i), d.as_str()], "");
        assert_eq!(r["hex"], hex(&content), "{id:?}");
    }
    // Both left the same: a blob and a reference for each, and no upload.
    let keys = keys(go, &prefix);
    let count = |p: &str| keys.iter().filter(|k| k.starts_with(p)).count();
    let n = 2 * NS.len();
    assert_eq!(
        (count("blob/"), count("refs/"), count("up/")),
        (n, n, 0),
        "{keys:?}"
    );
}
