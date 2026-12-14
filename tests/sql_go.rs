//! The SQL backend against Go flob's `SqlStores`, on the same tables, both
//! ways: what Go writes the port reads as Go does, what the port writes Go
//! reads as it wrote it, the rows of the two are the same but for times and
//! row IDs, and each one's erase is seen by the other's reclaim. On SQLite (a
//! file each side writes) and on PostgreSQL (`FLOB_TEST_POSTGRES`, a table
//! prefix each side writes under).
//!
//! It runs the program of `tests/go` (Go flob at the commit its `go.mod`
//! pins). Without `go` it is skipped, unless `FLOB_REQUIRE_GO` is set.

#![cfg(not(target_arch = "wasm32"))]

mod common;

use std::time::Duration;

use common::sql::{Backend, Db, random_prefix};
use common::{TempRoot, go_helper, go_json, hex, unhex};
use flob::{
    AddMeta, Algorithm, AsyncRead, Digest, Error, Labels, Linker, Namespacer, PoolLinker,
    Reclaimer, SqlConfig, SqlStores, Store, Walker,
};
use futures_executor::block_on;
use serde_json::{Value, json};

/// Namespace IDs from the contract's list: empty, dots, slashes, a NUL byte,
/// `~`, a device name, non-ASCII.
const NS: [&str; 8] = [
    "simple", "", "..", "a/b", "#?\\\x00", "한글", "~", "CON.txt",
];

/// The chunk size both sides write with; the readers use another, since a
/// blob keeps the one it was written with.
const CHUNK: usize = 1000;
const READ_CHUNK: usize = 77;

fn big() -> Vec<u8> {
    (0..100_000u32).map(|i| (i % 251) as u8).collect()
}

fn labels(entries: &[(&str, &[&str])]) -> Value {
    Value::Object(
        entries
            .iter()
            .map(|(k, vs)| ((*k).to_owned(), json!(vs)))
            .collect(),
    )
}

/// The operations both sides run, in order, as the Go program reads them.
fn script() -> Vec<Value> {
    let hello = b"hello".to_vec();
    let d384 = Algorithm::Sha384.digest(b"sha384 content");
    let d512 = Algorithm::Sha512.digest(b"sha512 content");
    let linked = Digest::from_bytes(b"linked content");
    let pooled = Digest::from_bytes(b"pooled content");
    let gone = Digest::from_bytes(b"erased everywhere");
    let never = Digest::from_bytes(b"never added");
    let ns = |i: usize| hex(NS[i].as_bytes());
    let add = |i: usize, content: &[u8], digest: Option<&Digest>, l: Value| {
        json!({"op": "add", "ns": ns(i), "content": hex(content),
               "digest": digest.map_or("", |d| d.as_str()), "labels": l})
    };
    vec![
        add(
            0,
            &hello,
            None,
            labels(&[
                ("Media-Type", &["text/plain"]),
                ("owner", &["raw key"]),
                ("X-Multi", &["a", "b", " c "]),
            ]),
        ),
        add(1, &hello, None, json!({})),
        add(0, &hello, None, json!({})),
        add(
            2,
            b"",
            None,
            labels(&[
                ("Odd", &["line\nbreak", "cr\rin", "\ttabbed "]),
                ("Bad Key", &["dropped"]),
                ("", &["dropped"]),
                ("ü", &["dropped"]),
                ("a", &["1"]),
                ("A", &["2"]),
            ]),
        ),
        // Only keys Go drops: the column is NULL, as for no labels.
        add(1, b"", None, labels(&[("Bad Key", &["dropped"])])),
        add(3, &big(), None, labels(&[("Utf8", &["é", "한글"])])),
        add(
            4,
            b"sha384 content",
            Some(&d384),
            labels(&[("Ctl", &["nul\u{0}byte"])]),
        ),
        add(5, b"sha512 content", Some(&d512), json!({})),
        add(5, b"wrong", Some(&Digest::from_bytes(b"right")), json!({})),
        add(5, b"sha512 content", Some(&d512), json!({})),
        add(
            6,
            b"linked content",
            None,
            labels(&[("Owner", &["source"])]),
        ),
        json!({"op": "link", "ns": ns(7), "from": ns(6), "digest": linked.as_str()}),
        json!({"op": "link", "ns": ns(7), "from": ns(6), "digest": linked.as_str()}),
        json!({"op": "link", "ns": ns(1), "from": ns(0), "digest": never.as_str()}),
        json!({"op": "label", "ns": ns(6), "digest": linked.as_str(),
               "labels": labels(&[("Owner", &["relabelled"]), ("version", &["2"])])}),
        add(0, b"pooled content", None, json!({})),
        json!({"op": "pool", "ns": ns(1), "digest": pooled.as_str(), "size": 14,
               "labels": labels(&[("Pooled", &["yes"])])}),
        json!({"op": "pool", "ns": ns(2), "digest": pooled.as_str(), "size": 15, "labels": {}}),
        json!({"op": "pool", "ns": ns(2), "digest": never.as_str(), "size": null, "labels": {}}),
        add(0, b"erased everywhere", None, json!({})),
        add(1, b"erased everywhere", None, json!({})),
        json!({"op": "erase", "ns": ns(0), "digest": gone.as_str()}),
        json!({"op": "erase", "ns": ns(1), "digest": gone.as_str()}),
        json!({"op": "erase", "ns": ns(6), "digest": linked.as_str()}),
        json!({"op": "label", "ns": ns(3), "digest": never.as_str(), "labels": {}}),
        json!({"op": "erase", "ns": ns(3), "digest": never.as_str()}),
        add(0, &big(), None, json!({})),
    ]
}

fn kind(e: &Error) -> String {
    match e {
        Error::NotExist => "not_exist".into(),
        Error::AlreadyExists(_) => "already_exists".into(),
        Error::DigestMismatch => "digest_mismatch".into(),
        Error::IncompatibleStore => "incompatible".into(),
        e => format!("other: {e}"),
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

fn labels_json(l: &Labels) -> Value {
    Value::Object(l.iter().map(|(k, vs)| (k.to_owned(), json!(vs))).collect())
}

/// The port runs the script, answering as the Go program does.
fn apply(stores: &SqlStores, ops: &[Value]) -> Value {
    let mut out = Vec::new();
    for o in ops {
        let id = String::from_utf8(unhex(o["ns"].as_str().unwrap())).unwrap();
        let s = stores.sql_store(&id);
        let digest = || Digest::parse(o["digest"].as_str().unwrap()).unwrap();
        let res: Result<Option<flob::Meta>, Error> = block_on(async {
            match o["op"].as_str().unwrap() {
                "add" => {
                    let content = unhex(o["content"].as_str().unwrap());
                    let d = o["digest"].as_str().unwrap();
                    let meta = AddMeta {
                        digest: (!d.is_empty()).then(|| Digest::parse(d).unwrap()),
                        labels: to_labels(&o["labels"]),
                        ..AddMeta::default()
                    };
                    s.add(meta, &mut content.as_slice()).await.map(Some)
                }
                "link" => {
                    let from = String::from_utf8(unhex(o["from"].as_str().unwrap())).unwrap();
                    s.link(&digest(), &stores.sql_store(&from)).await.map(Some)
                }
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

async fn next<S: flob::Stream + Unpin + ?Sized>(s: &mut S) -> Option<S::Item> {
    core::future::poll_fn(|cx| core::pin::Pin::new(&mut *s).poll_next(cx)).await
}

/// What the port sees of a pool, in the shape of the Go program's `sql dump`
/// but for the rows.
fn dump(stores: &SqlStores) -> Value {
    block_on(async {
        let mut ids = Vec::new();
        let mut ns = stores.namespaces();
        while let Some(id) = next(&mut ns).await {
            ids.push(id.expect("namespaces"));
        }
        drop(ns);
        let mut namespaces: Vec<String> = ids.iter().map(|id| hex(id.as_bytes())).collect();
        namespaces.sort();
        let mut entries = serde_json::Map::new();
        for id in &ids {
            let s = stores.sql_store(id);
            let mut list = Vec::new();
            let mut walk = s.walk();
            while let Some(info) = next(&mut walk).await {
                let mut info = info.expect("walk");
                let d = info.digest().clone();
                let size = info.size().await.expect("size");
                let added = info.added().await.expect("added");
                let added_ns = added
                    .duration_since(flob::SystemTime::UNIX_EPOCH)
                    .unwrap()
                    .as_nanos() as i64;
                let (labels, labels_error) = match info.labels().await {
                    Ok(l) => (labels_json(&l), false),
                    Err(_) => (json!({}), true),
                };
                let stat_size = s.stat(&d).await.expect("stat").size().await.unwrap();
                let (mut r, _) = s.open(&d).await.expect("open");
                let mut hasher = d.algorithm().hasher();
                let mut buf = vec![0u8; 4096];
                loop {
                    let n = core::future::poll_fn(|cx| {
                        core::pin::Pin::new(&mut r).poll_read(cx, &mut buf)
                    })
                    .await
                    .expect("read");
                    if n == 0 {
                        break;
                    }
                    hasher.update(&buf[..n]);
                }
                list.push(json!({
                    "digest": d.as_str(),
                    "size": size,
                    "stat_size": stat_size,
                    "added_ns": added_ns,
                    "labels": labels,
                    "labels_error": labels_error,
                    "read_digest": hasher.finalize().as_str(),
                }));
            }
            list.sort_by(|a, b| a["digest"].as_str().cmp(&b["digest"].as_str()));
            entries.insert(hex(id.as_bytes()), Value::Array(list));
        }
        json!({"namespaces": namespaces, "entries": entries})
    })
}

/// The part of Go's dump the port's dump has.
fn api(go: &Value) -> Value {
    json!({"namespaces": go["namespaces"], "entries": go["entries"]})
}

/// The rows Go read, without what differs between two pools written apart:
/// times.
fn rows_without_times(go: &Value) -> Value {
    let mut t = go["tables"].clone();
    for b in t["blobs"].as_array_mut().unwrap() {
        b.as_object_mut().unwrap().remove("touched");
    }
    for r in t["refs"].as_array_mut().unwrap() {
        r.as_object_mut().unwrap().remove("added");
    }
    t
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

/// One database for the two sides: the name the Go program opens it by, a
/// connector to it, and the two prefixes (Go's pool, the port's pool).
struct Target {
    name: &'static str,
    go_a: String,
    go_b: String,
    a: SqlStores,
    b: SqlStores,
    db_a: Db,
    db_b: Db,
    _tmp: Option<TempRoot>,
}

fn pool(db: &Db, prefix: &str, chunk: usize) -> SqlStores {
    db.uninitialised(|c: &mut SqlConfig| {
        c.table_prefix = prefix.to_owned();
        c.chunk_size = chunk;
    })
}

fn targets() -> Vec<Target> {
    let mut out = Vec::new();
    let tmp = TempRoot::new("sql-go");
    let (pa, pb) = (tmp.sub("written-by-go.db"), tmp.sub("written-by-rust.db"));
    let (db_a, db_b) = (Db::sqlite_file(&pa), Db::sqlite_file(&pb));
    out.push(Target {
        name: "sqlite",
        go_a: format!("sqlite:{}", pa.display()),
        go_b: format!("sqlite:{}", pb.display()),
        a: pool(&db_a, "flob_", READ_CHUNK),
        b: pool(&db_b, "flob_", CHUNK),
        db_a,
        db_b,
        _tmp: Some(tmp),
    });
    if let Some(url) = common::sql::postgres_url() {
        let (prefix_a, prefix_b) = (random_prefix(), random_prefix());
        // Two connectors: two databases to a link, as Go's two handles are.
        let db = Backend::Postgres(url.clone()).db("sql-go");
        let db_b = Backend::Postgres(url.clone()).db("sql-go");
        out.push(Target {
            name: "postgres",
            go_a: url.clone(),
            go_b: url,
            a: pool(&db, &prefix_a, READ_CHUNK),
            b: pool(&db_b, &prefix_b, CHUNK),
            db_a: db,
            db_b,
            _tmp: None,
        });
    } else {
        eprintln!("FLOB_TEST_POSTGRES is not set: the PostgreSQL side is skipped");
    }
    out
}

#[test]
fn go_and_port_share_tables() {
    let Some(go) = go_helper() else { return };
    for t in targets() {
        eprintln!("on {}", t.name);
        let (pa, pb) = (t.a.table_prefix().to_owned(), t.b.table_prefix().to_owned());
        let chunk = CHUNK.to_string();
        let read_chunk = READ_CHUNK.to_string();
        let sql = |args: &[&str], stdin: &str| {
            let mut all = vec!["sql"];
            all.extend_from_slice(args);
            go_json(go, &all, stdin)
        };
        let ops = script();
        let script_json = serde_json::to_string(&ops).unwrap();

        // Go writes A (and makes its tables); the port writes B (and makes
        // its); they answer each operation alike.
        let go_results = sql(&["apply", &t.go_a, &pa, &chunk], &script_json);
        block_on(t.b.init()).expect("init B");
        let rust_results = apply(&t.b, &ops);
        assert_same("results of the script", &go_results, &rust_results);
        eprintln!("results agree on {} operations", ops.len());

        // Each checks and initialises the other's tables.
        block_on(t.a.check()).expect("the port checks Go's tables");
        block_on(t.a.init()).expect("the port inits Go's tables");
        let go_check = sql(&["check", &t.go_b, &pb], "");
        assert_eq!(go_check, json!({"error": "", "not_initialized": false}));

        // What Go wrote, the port reads as Go does, in chunks of another size;
        // and the other way.
        let go_a = sql(&["dump", &t.go_a, &pa, &read_chunk], "");
        assert_same("pool written by Go", &api(&go_a), &dump(&t.a));
        let go_b = sql(&["dump", &t.go_b, &pb, &read_chunk], "");
        assert_same("pool written by the port", &api(&go_b), &dump(&t.b));
        // The rows of the two are the same but for the times: the same
        // digests, sizes, chunk sizes, chunk rows, `ns` values, labels bytes,
        // meta and column types.
        assert_same(
            "the rows of the two pools",
            &rows_without_times(&go_a),
            &rows_without_times(&go_b),
        );
        check_rows(&go_b);

        // Every blob is old; then the port erases the last reference to
        // `linked` in Go's pool, and Go in the port's.
        let linked = Digest::from_bytes(b"linked content");
        for (db, p) in [(&t.db_a, &pa), (&t.db_b, &pb)] {
            db.exec(p, "UPDATE {p}blob SET touched = 0");
        }
        block_on(t.a.sql_store(NS[7]).erase(&linked)).unwrap();
        let erase =
            json!([{"op": "erase", "ns": hex(NS[7].as_bytes()), "digest": linked.as_str()}]);
        let go_erased = sql(&["apply", &t.go_b, &pb, &chunk], &erase.to_string());
        assert_eq!(go_erased, json!([{"digest": "", "size": 0, "error": ""}]));
        for go_dump in [
            sql(&["dump", &t.go_a, &pa, &read_chunk], ""),
            sql(&["dump", &t.go_b, &pb, &read_chunk], ""),
        ] {
            // The erase left the bytes, and touched them.
            let row = blob_row(&go_dump, &linked).expect("the erased blob's row");
            assert!(row["touched"].as_i64().unwrap() > 0, "{row}");
            assert_eq!(row["chunks"], json!([14]));
        }

        // A reclaim within an hour takes only what was not touched since:
        // what the script erased. One after the grace takes the erased one.
        let go_reclaim = sql(&["reclaim", &t.go_a, &pa, "3600000"], "");
        assert_eq!(
            go_reclaim,
            json!({"removed": 1, "error": ""}),
            "Go's reclaim"
        );
        let n = block_on(t.b.reclaim(Duration::from_secs(3600))).unwrap();
        assert_eq!(n, 1, "the port's reclaim");
        std::thread::sleep(Duration::from_millis(100));
        let go_reclaim = sql(&["reclaim", &t.go_a, &pa, "50"], "");
        assert_eq!(
            go_reclaim,
            json!({"removed": 1, "error": ""}),
            "Go's reclaim"
        );
        let n = block_on(t.b.reclaim(Duration::from_millis(50))).unwrap();
        assert_eq!(n, 1, "the port's reclaim");

        let go_a = sql(&["dump", &t.go_a, &pa, &read_chunk], "");
        let go_b = sql(&["dump", &t.go_b, &pb, &read_chunk], "");
        assert_same("Go's pool after the reclaims", &api(&go_a), &dump(&t.a));
        assert_same(
            "the port's pool after the reclaims",
            &api(&go_b),
            &dump(&t.b),
        );
        assert_same(
            "the rows of the two pools after the reclaims",
            &rows_without_times(&go_a),
            &rows_without_times(&go_b),
        );
        for go_dump in [&go_a, &go_b] {
            assert!(blob_row(go_dump, &linked).is_none(), "linked stayed");
            let gone = Digest::from_bytes(b"erased everywhere");
            assert!(blob_row(go_dump, &gone).is_none(), "gone stayed");
            assert_eq!(go_dump["tables"]["orphan_chunks"], 0);
        }
        eprintln!(
            "{}: both read both pools alike; each reclaim took what the other erased",
            t.name
        );
    }
}

fn blob_row<'a>(dump: &'a Value, d: &Digest) -> Option<&'a Value> {
    dump["tables"]["blobs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|b| b["digest"] == d.as_str())
}

/// What the port's rows hold, spelled out.
fn check_rows(dump: &Value) {
    let t = &dump["tables"];
    assert_eq!(t["meta"], json!({"schema": "1"}));
    assert_eq!(t["orphan_chunks"], 0);
    for b in t["blobs"].as_array().unwrap() {
        assert_eq!(b["id_form"], true, "{b}");
        assert_eq!(b["chunk_size"], CHUNK, "{b}");
        let size = b["size"].as_u64().unwrap() as usize;
        let mut want = vec![CHUNK; size / CHUNK];
        if size % CHUNK != 0 {
            want.push(size % CHUNK);
        }
        assert_eq!(b["chunks"], json!(want), "{b}");
    }
    let big = blob_row(dump, &Digest::from_bytes(&big())).unwrap();
    assert_eq!(big["chunks"].as_array().unwrap().len(), 100);
    let empty = blob_row(dump, &Digest::from_bytes(b"")).unwrap();
    assert_eq!(empty["chunks"], json!([]));
    let refs = t["refs"].as_array().unwrap();
    let ns_values: std::collections::BTreeSet<&str> =
        refs.iter().map(|r| r["ns"].as_str().unwrap()).collect();
    for id in NS {
        if id == "~" {
            // The script erases its one blob.
            continue;
        }
        assert!(
            ns_values.contains(&*flob::namespace_segment(id)),
            "{id:?} not as {:?} in {ns_values:?}",
            flob::namespace_segment(id)
        );
    }
    // Labels as `http.Header.Write` writes them, NULL for none.
    let hello = Digest::from_bytes(b"hello");
    let labelled = refs
        .iter()
        .find(|r| r["ns"] == "simple" && r["digest"] == hello.as_str())
        .unwrap();
    assert_eq!(
        String::from_utf8(unhex(labelled["labels_hex"].as_str().unwrap())).unwrap(),
        "Media-Type: text/plain\r\nX-Multi: a\r\nX-Multi: b\r\nX-Multi: c\r\nowner: raw key\r\n"
    );
    let plain = refs
        .iter()
        .find(|r| r["ns"] == "~" && r["digest"] == hello.as_str())
        .unwrap();
    assert_eq!(plain["labels_hex"], Value::Null, "{plain}");
    let dropped = refs
        .iter()
        .find(|r| r["ns"] == "~" && r["digest"] == Digest::from_bytes(b"").as_str())
        .unwrap();
    assert_eq!(dropped["labels_hex"], Value::Null, "{dropped}");
}
