//! The file system backend against Go flob's `OsStores`, on the same
//! directories, both ways: what Go writes the port reads as Go does, what the
//! port writes Go reads as it wrote it, the labels files are the same bytes,
//! and each one's reclaim finds what the other's erases left.
//!
//! It runs the program of `tests/go` (Go flob at the commit its `go.mod`
//! pins). Without `go` it is skipped, unless `FLOB_REQUIRE_GO` is set.
#![cfg(unix)]

mod common;

use std::fs::{File, FileTimes};
use std::path::Path;
use std::time::{Duration, SystemTime};

use common::{
    TempRoot, dump, entry_path, go_helper, go_json, hex, share_path, unhex, without_times,
};
use flob::{
    AddMeta, Algorithm, Digest, Error, FsStores, Labels, Linker, PoolLinker, Reclaimer, Store,
};
use futures_executor::block_on;
use serde_json::{Value, json};

/// Namespace IDs from the contract's list: empty, dots, slashes, a NUL byte,
/// `~`, a device name, non-ASCII.
const NS: [&str; 8] = [
    "simple", "", "..", "a/b", "#?\\\x00", "한글", "~", "CON.txt",
];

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

/// The port runs the script on `root`, answering as the Go program does.
fn apply(root: &Path, ops: &[Value]) -> Value {
    let stores = FsStores::new(root);
    let mut out = Vec::new();
    for o in ops {
        let id = String::from_utf8(unhex(o["ns"].as_str().unwrap())).unwrap();
        let s = stores.fs_store(&id);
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
                    s.link(&digest(), &stores.fs_store(&from)).await.map(Some)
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

fn assert_same(what: &str, go: &Value, rust: &Value) {
    if go != rust {
        panic!(
            "{what}: Go and the port differ\nGo:   {}\nport: {}",
            serde_json::to_string_pretty(go).unwrap(),
            serde_json::to_string_pretty(rust).unwrap()
        );
    }
}

/// What a crash between an erase and its cleanup leaves, made by hand: the
/// entry gone, the pool's link not, and, when `old`, the bytes two hours old.
fn orphan(root: &Path, id: &str, d: &Digest, old: bool) {
    std::fs::remove_dir_all(entry_path(root, id, d)).unwrap();
    if old {
        let t = SystemTime::now() - Duration::from_secs(2 * 3600);
        File::open(share_path(root, d))
            .unwrap()
            .set_times(FileTimes::new().set_accessed(t).set_modified(t))
            .unwrap();
    }
}

fn shared(dump: &Value) -> Vec<String> {
    dump["share"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["digest"].as_str().unwrap().to_owned())
        .collect()
}

#[test]
fn go_and_port_share_a_root() {
    let Some(go) = go_helper() else { return };
    let tmp = TempRoot::new("go-cross");
    let (a, b) = (tmp.sub("written-by-go"), tmp.sub("written-by-rust"));
    let (a_str, b_str) = (a.to_str().unwrap(), b.to_str().unwrap());
    let ops = script();
    let script_json = serde_json::to_string(&ops).unwrap();

    // Go writes A; the port writes B; they answer each operation alike.
    let go_results = go_json(go, &["fs", "apply", a_str], &script_json);
    let rust_results = apply(&b, &ops);
    assert_same("results of the script", &go_results, &rust_results);
    eprintln!("results agree on {} operations", ops.len());

    // What Go wrote, the port reads as Go does; and the other way.
    let go_a = go_json(go, &["fs", "dump", a_str], "");
    assert_same("root written by Go", &go_a, &dump(&a));
    let go_b = go_json(go, &["fs", "dump", b_str], "");
    assert_same("root written by the port", &go_b, &dump(&b));
    // And the two roots are the same but for the times: the same entries,
    // labels files of the same bytes, the same link counts.
    assert_same(
        "the two roots",
        &without_times(go_a.clone()),
        &without_times(go_b.clone()),
    );
    let entries = go_a["entries"].as_object().unwrap();
    // Every namespace but `~`, whose one blob the script erases.
    assert_eq!(entries.len(), NS.len() - 1, "{go_a}");
    assert!(!entries.contains_key(&hex(NS[6].as_bytes())));
    let unreadable = entries
        .values()
        .flat_map(|l| l.as_array().unwrap())
        .filter(|e| e["labels_error"] == true)
        .count();
    assert_eq!(unreadable, 1, "the label with a NUL byte reads in neither");
    eprintln!(
        "both read both roots alike: {} namespaces, {} entries, {} pooled blobs",
        entries.len(),
        entries
            .values()
            .map(|l| l.as_array().unwrap().len())
            .sum::<usize>(),
        go_a["share"].as_array().unwrap().len()
    );

    let hello = Digest::from_bytes(b"hello");
    let linked = Digest::from_bytes(b"linked content");
    let d384 = Algorithm::Sha384.digest(b"sha384 content");
    let d512 = Algorithm::Sha512.digest(b"sha512 content");
    // In `simple` and `a/b`.
    let big_d = Digest::from_bytes(&big());

    // The port erases on Go's root; Go erases on the port's.
    for d in [&hello, &linked] {
        let id = if *d == hello { NS[1] } else { NS[7] };
        block_on(FsStores::new(&a).fs_store(id).erase(d)).unwrap();
    }
    let erase = |id: &str, d: &Digest| json!({"op": "erase", "ns": hex(id.as_bytes()), "digest": d.as_str()});
    let go_erased = go_json(
        go,
        &["fs", "apply", b_str],
        &serde_json::to_string(&[erase(NS[1], &hello), erase(NS[7], &linked)]).unwrap(),
    );
    assert_eq!(
        go_erased,
        json!([{"digest": "", "size": 0, "error": ""}, {"digest": "", "size": 0, "error": ""}])
    );
    for root in [&a, &b] {
        // An old orphan, a young one, and an old one another entry still links.
        orphan(root, NS[4], &d384, true);
        orphan(root, NS[5], &d512, false);
        orphan(root, NS[0], &big_d, true);
    }

    // Go's reclaim on what the port erased; the port's on what Go erased.
    let go_reclaim = go_json(go, &["fs", "reclaim", a_str, "3600"], "");
    assert_eq!(
        go_reclaim,
        json!({"removed": 1, "error": ""}),
        "Go's reclaim"
    );
    let removed = block_on(FsStores::new(&b).reclaim(Duration::from_secs(3600))).unwrap();
    assert_eq!(removed, 1, "the port's reclaim");

    let go_a = go_json(go, &["fs", "dump", a_str], "");
    let go_b = go_json(go, &["fs", "dump", b_str], "");
    assert_same("Go's root after the reclaim", &go_a, &dump(&a));
    assert_same("the port's root after the reclaim", &go_b, &dump(&b));
    assert_same(
        "the two roots after the reclaim",
        &without_times(go_a.clone()),
        &without_times(go_b),
    );
    let pooled = shared(&go_a);
    assert!(!pooled.contains(&d384.to_string()), "the old orphan stayed");
    assert!(pooled.contains(&d512.to_string()), "the young orphan went");
    assert!(pooled.contains(&big_d.to_string()), "a linked blob went");
    assert!(pooled.contains(&hello.to_string()), "a linked blob went");
    assert!(
        !pooled.contains(&linked.to_string()),
        "the last erase kept the blob"
    );
    eprintln!("each reclaim took the one old orphan of the other's erasures");
}

/// The labels files Go writes and the port writes for the same labels are
/// the same bytes, and a file reads alike in both, or fails in both.
#[test]
fn labels_files_are_the_same_bytes() {
    let Some(go) = go_helper() else { return };
    let v = go_json(go, &["fs", "labelvec"], "");
    let tmp = TempRoot::new("labelvec");
    let stores = FsStores::new(tmp.path());
    let writes = v["writes"].as_array().unwrap();
    for (i, w) in writes.iter().enumerate() {
        assert_eq!(
            w["file_hex"], w["header_hex"],
            "Go writes http.Header.Write"
        );
        let s = stores.fs_store(&format!("w{i}"));
        let l = to_labels(&w["labels"]);
        let m = block_on(s.add(
            AddMeta {
                labels: l.clone(),
                ..AddMeta::default()
            },
            &mut &b"content"[..],
        ))
        .unwrap();
        let file =
            std::fs::read(entry_path(tmp.path(), &format!("w{i}"), &m.digest).join("labels"))
                .unwrap();
        assert_eq!(
            hex(&file),
            w["file_hex"].as_str().unwrap(),
            "labels {l:?}: the port wrote {:?}, Go {:?}",
            String::from_utf8_lossy(&file),
            String::from_utf8_lossy(&unhex(w["file_hex"].as_str().unwrap()))
        );
    }
    let reads = v["reads"].as_array().unwrap();
    for (i, r) in reads.iter().enumerate() {
        let id = format!("r{i}");
        let s = stores.fs_store(&id);
        let m = block_on(s.add(AddMeta::default(), &mut &b"content"[..])).unwrap();
        let file = unhex(r["file_hex"].as_str().unwrap());
        std::fs::write(entry_path(tmp.path(), &id, &m.digest).join("labels"), &file).unwrap();
        let got = block_on(async { s.stat(&m.digest).await.unwrap().labels().await });
        match (r["error"].as_bool().unwrap(), got) {
            (true, Err(_)) => {}
            (false, Ok(l)) => assert_eq!(
                common::labels_json(&l),
                r["labels"],
                "{:?}",
                String::from_utf8_lossy(&file)
            ),
            (want_err, got) => panic!(
                "{:?}: Go error {want_err}, port {got:?}",
                String::from_utf8_lossy(&file)
            ),
        }
    }
    eprintln!(
        "{} labels files written byte for byte alike, {} read alike",
        writes.len(),
        reads.len()
    );
}
