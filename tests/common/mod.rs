//! What the file system tests share: fresh roots under Cargo's target tmp.
#![allow(dead_code)]

#[cfg(all(feature = "s3", not(target_arch = "wasm32")))]
pub mod s3mock;
#[cfg(all(
    feature = "sql-sqlite",
    feature = "sql-postgres",
    not(target_arch = "wasm32")
))]
pub mod sql;

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

/// A fresh directory under `CARGO_TARGET_TMPDIR`, removed when dropped.
pub struct TempRoot(PathBuf);

impl TempRoot {
    pub fn new(tag: &str) -> TempRoot {
        static N: AtomicUsize = AtomicUsize::new(0);
        let p = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!(
            "flob-{tag}-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).expect("make a temp root");
        TempRoot(p)
    }

    pub fn path(&self) -> &Path {
        &self.0
    }

    /// A fresh subdirectory name, not made.
    pub fn sub(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for TempRoot {
    fn drop(&mut self) {
        if std::env::var_os("FLOB_KEEP_TMP").is_none() {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
}

/// The Go program of `tests/go`, built once per test binary, or `None` when
/// there is no `go` and `FLOB_REQUIRE_GO` is not set.
pub fn go_helper() -> Option<&'static Path> {
    use std::process::Command;
    use std::sync::OnceLock;
    static BIN: OnceLock<Option<PathBuf>> = OnceLock::new();
    BIN.get_or_init(|| {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/go");
        let go = std::env::var("FLOB_GO").unwrap_or_else(|_| "go".to_owned());
        let out =
            Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("flob-go-{}", std::process::id()));
        match Command::new(&go)
            .args(["build", "-o"])
            .arg(&out)
            .arg(".")
            .current_dir(&dir)
            .status()
        {
            Err(e)
                if e.kind() == std::io::ErrorKind::NotFound
                    && std::env::var_os("FLOB_REQUIRE_GO").is_none() =>
            {
                eprintln!("{go:?} not found: the Go cross tests are skipped");
                None
            }
            Err(e) => panic!("run {go:?}: {e}"),
            Ok(status) => {
                assert!(status.success(), "go build: {status}");
                Some(out)
            }
        }
    })
    .as_deref()
}

/// Runs the Go program with `args` and `stdin`, and parses what it prints.
pub fn go_json(bin: &Path, args: &[&str], stdin: &str) -> serde_json::Value {
    use std::io::Write;
    use std::process::{Command, Stdio};
    let mut child = Command::new(bin)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("run the Go program");
    child
        .stdin
        .take()
        .unwrap()
        .write_all(stdin.as_bytes())
        .unwrap();
    let out = child.wait_with_output().unwrap();
    assert!(
        out.status.success(),
        "go {args:?}: {}\n{}",
        out.status,
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).expect("the Go program prints JSON")
}

pub fn hex(b: &[u8]) -> String {
    use std::fmt::Write;
    b.iter().fold(String::new(), |mut s, b| {
        let _ = write!(s, "{b:02x}");
        s
    })
}

pub fn unhex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).expect("hex"))
        .collect()
}

/// Where the layout keeps `id`'s entry of `d`, spelled out from the outside.
#[cfg(unix)]
pub fn entry_path(root: &Path, id: &str, d: &flob::Digest) -> PathBuf {
    let v = d.encoded();
    root.join("repos")
        .join(&*flob::namespace_segment(id))
        .join(d.algorithm().as_str())
        .join(&v[0..2])
        .join(&v[2..4])
        .join(&v[4..])
}

/// The pool's link to `d`.
#[cfg(unix)]
pub fn share_path(root: &Path, d: &flob::Digest) -> PathBuf {
    let v = d.encoded();
    root.join("share")
        .join(d.algorithm().as_str())
        .join(&v[0..2])
        .join(&v[2..4])
        .join(&v[4..])
}

#[cfg(unix)]
pub fn nlink(p: &Path) -> u64 {
    use std::os::unix::fs::MetadataExt;
    std::fs::metadata(p).map(|m| m.nlink()).unwrap_or(0)
}

#[cfg(all(unix, feature = "fs"))]
pub fn labels_json(l: &flob::Labels) -> serde_json::Value {
    serde_json::Value::Object(
        l.iter()
            .map(|(k, vs)| (k.to_owned(), serde_json::json!(vs)))
            .collect(),
    )
}

/// What the port sees of a root, in the shape of the Go program's `fs dump`.
#[cfg(all(unix, feature = "fs"))]
pub fn dump(root: &Path) -> serde_json::Value {
    use flob::{AsyncRead, FsStores, Namespacer, Store, Walker};
    use futures_executor::block_on;
    use serde_json::json;

    async fn next<S: flob::Stream + Unpin + ?Sized>(s: &mut S) -> Option<S::Item> {
        core::future::poll_fn(|cx| core::pin::Pin::new(&mut *s).poll_next(cx)).await
    }

    block_on(async {
        let stores = FsStores::new(root);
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
            let s = stores.fs_store(id);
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
                let mut buf = vec![0u8; 64 * 1024];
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
                let entry = entry_path(root, id, &d);
                let labels_hex = std::fs::read(entry.join("labels"))
                    .map(|b| hex(&b))
                    .unwrap_or_default();
                list.push(json!({
                    "digest": d.as_str(),
                    "size": size,
                    "stat_size": stat_size,
                    "added_ns": added_ns,
                    "labels": labels,
                    "labels_error": labels_error,
                    "read_digest": hasher.finalize().as_str(),
                    "labels_hex": labels_hex,
                    "nlink": nlink(&entry.join("blob")),
                }));
            }
            list.sort_by(|a, b| a["digest"].as_str().cmp(&b["digest"].as_str()));
            entries.insert(hex(id.as_bytes()), serde_json::Value::Array(list));
        }
        let mut share = Vec::new();
        let base = root.join("share");
        let mut stack = vec![(base.clone(), 0)];
        while let Some((dir, depth)) = stack.pop() {
            let Ok(rd) = std::fs::read_dir(&dir) else {
                continue;
            };
            for e in rd.flatten() {
                if e.file_type().unwrap().is_dir() {
                    stack.push((e.path(), depth + 1));
                } else if depth == 3 {
                    let rel = e.path().strip_prefix(&base).unwrap().to_owned();
                    let parts: Vec<_> = rel.iter().map(|p| p.to_str().unwrap()).collect();
                    share.push(json!({
                        "digest": format!("{}:{}{}{}", parts[0], parts[1], parts[2], parts[3]),
                        "nlink": nlink(&e.path()),
                    }));
                }
            }
        }
        share.sort_by(|a, b| a["digest"].as_str().cmp(&b["digest"].as_str()));
        let stage = std::fs::read_dir(root.join("stage"))
            .map(|rd| rd.count())
            .unwrap_or(0);
        json!({
            "namespaces": namespaces,
            "entries": entries,
            "share": share,
            "stage": stage,
        })
    })
}

/// A dump without the times, which differ between two roots written apart.
pub fn without_times(mut v: serde_json::Value) -> serde_json::Value {
    if let Some(entries) = v["entries"].as_object_mut() {
        for list in entries.values_mut() {
            for e in list.as_array_mut().unwrap() {
                e.as_object_mut().unwrap().remove("added_ns");
            }
        }
    }
    v
}
