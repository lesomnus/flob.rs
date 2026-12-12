//! The file system backend across processes: a writer killed in the middle
//! of an add leaves no other bytes under a digest's name, and two processes
//! -- two of the port's, or the port and Go flob -- adding the same blobs to
//! one root at once end with one inode per blob and every reference right,
//! because both take Go's per-digest lock.
//!
//! The children are this test binary run again with `FLOB_CHILD` set (see
//! [`child`]), and the program of `tests/go`.
#![cfg(unix)]

mod common;

use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::pin::Pin;
use std::process::{Child, Command, Stdio};
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime};

use common::{TempRoot, dump, go_helper, nlink, share_path};
use flob::{AddMeta, Algorithm, Digest, Error, FsStores, Reclaimer, Store};
use futures_executor::block_on;

/// What a slow writer writes: byte `i` of a blob.
fn byte_at(i: u64) -> u8 {
    (i % 251) as u8 ^ ((i >> 16) as u8)
}

fn slow_content(size: u64) -> Vec<u8> {
    (0..size).map(byte_at).collect()
}

/// A source that gives 64 KiB every 2 ms, and says so on stdout once begun.
struct Slow {
    at: u64,
    size: u64,
}

impl flob::AsyncRead for Slow {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<std::io::Result<usize>> {
        if self.at == 0 {
            println!("writing");
            std::io::stdout().flush().unwrap();
        } else {
            std::thread::sleep(Duration::from_millis(2));
        }
        let n = (buf.len() as u64).min(self.size - self.at).min(64 * 1024) as usize;
        for (k, b) in buf[..n].iter_mut().enumerate() {
            *b = byte_at(self.at + k as u64);
        }
        self.at += n as u64;
        Poll::Ready(Ok(n))
    }
}

fn env(key: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| panic!("{key}"))
}

fn wait_until(ms: u64) {
    let at = SystemTime::UNIX_EPOCH + Duration::from_millis(ms);
    if let Ok(d) = at.duration_since(SystemTime::now()) {
        std::thread::sleep(d);
    }
}

fn start_in(d: Duration) -> u64 {
    (SystemTime::now() + d)
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

/// Not a test: the role a child plays when this binary is run with
/// `FLOB_CHILD`, and nothing otherwise.
#[test]
fn child() {
    let Ok(role) = std::env::var("FLOB_CHILD") else {
        return;
    };
    let stores = FsStores::new(env("FLOB_ROOT"));
    let s = stores.fs_store(&env("FLOB_NS"));
    let mut errors = Vec::new();
    match role.as_str() {
        "slowadd" => {
            let size: u64 = env("FLOB_SIZE").parse().unwrap();
            let digest =
                (env("FLOB_WITH_DIGEST") == "1").then(|| Digest::from_bytes(&slow_content(size)));
            let res = block_on(s.add(
                AddMeta {
                    digest,
                    ..AddMeta::default()
                },
                &mut Slow { at: 0, size },
            ));
            if let Err(e) = res {
                errors.push(e.to_string());
            }
        }
        "hammer" | "churn" => {
            let n: usize = env("FLOB_N").parse().unwrap();
            let tag = env("FLOB_TAG");
            wait_until(env("FLOB_START").parse().unwrap());
            for i in 0..n {
                let content = if role == "hammer" {
                    format!("{tag}-{i}")
                } else {
                    tag.clone()
                };
                match block_on(s.add(AddMeta::default(), &mut content.as_bytes())) {
                    Ok(_) | Err(Error::AlreadyExists(_)) => {}
                    Err(e) => errors.push(e.to_string()),
                }
                let erased = match role.as_str() {
                    "churn" => block_on(s.erase(&Digest::from_bytes(content.as_bytes()))),
                    _ => Ok(()),
                };
                if let Err(e) = erased {
                    errors.push(e.to_string());
                }
            }
        }
        other => panic!("role {other}"),
    }
    println!("RESULT {}", serde_json::json!({ "errors": errors }));
    std::io::stdout().flush().unwrap();
    std::process::exit(0);
}

fn spawn_child(role: &str, vars: &[(&str, String)]) -> Child {
    let mut cmd = Command::new(std::env::current_exe().unwrap());
    cmd.args(["child", "--exact", "--nocapture", "--test-threads=1"])
        .env("FLOB_CHILD", role)
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit());
    for (k, v) in vars {
        cmd.env(k, v);
    }
    cmd.spawn().expect("spawn this test binary")
}

/// The errors a child (of either kind) reported.
fn child_errors(child: Child) -> Vec<String> {
    let out = child.wait_with_output().unwrap();
    assert!(out.status.success(), "child: {}", out.status);
    let text = String::from_utf8(out.stdout).unwrap();
    let json = text
        .lines()
        // libtest's `test child ... ` comes first on the line.
        .find_map(|l| l.split_once("RESULT ").map(|(_, r)| r))
        .map(str::to_owned)
        .unwrap_or(text);
    let v: serde_json::Value = serde_json::from_str(&json).expect("a result");
    v["errors"]
        .as_array()
        .map(|a| a.iter().map(|e| e.as_str().unwrap().to_owned()).collect())
        .unwrap_or_default()
}

/// Waits until a child says it is writing.
fn wait_writing(child: &mut Child) -> BufReader<std::process::ChildStdout> {
    let mut out = BufReader::new(child.stdout.take().unwrap());
    let mut line = String::new();
    loop {
        line.clear();
        assert!(
            out.read_line(&mut line).unwrap() > 0,
            "the child ended first"
        );
        if line.trim_end().ends_with("writing") {
            return out;
        }
    }
}

fn hash_file(p: &Path, algorithm: Algorithm) -> Digest {
    algorithm.digest(&std::fs::read(p).unwrap())
}

/// Every file under `share/` and every entry's `blob` holds the bytes its
/// path names.
fn check_names(root: &Path) -> usize {
    let mut checked = 0;
    let mut stack = vec![(root.join("share"), Vec::<String>::new())];
    let mut repos = vec![];
    if let Ok(rd) = std::fs::read_dir(root.join("repos")) {
        for e in rd.flatten() {
            repos.push(e.path());
        }
    }
    for r in repos {
        stack.push((r, vec!["repo".to_owned()]));
    }
    while let Some((dir, parts)) = stack.pop() {
        let Ok(rd) = std::fs::read_dir(&dir) else {
            continue;
        };
        for e in rd.flatten() {
            let name = e.file_name().into_string().unwrap();
            let mut sub = parts.clone();
            sub.push(name.clone());
            let ft = e.file_type().unwrap();
            if ft.is_dir() {
                stack.push((e.path(), sub));
                continue;
            }
            let p = if sub[0] == "repo" {
                &sub[1..]
            } else {
                &sub[..]
            };
            let spelled = match (sub[0] == "repo", p.len()) {
                (false, 4) => format!("{}:{}{}{}", p[0], p[1], p[2], p[3]),
                (true, 5) if p[4] == "blob" => format!("{}:{}{}{}", p[0], p[1], p[2], p[3]),
                _ => continue,
            };
            let d = Digest::parse(&spelled).unwrap();
            assert_eq!(
                hash_file(&e.path(), d.algorithm()),
                d,
                "{} holds other bytes than its name",
                e.path().display()
            );
            checked += 1;
        }
    }
    checked
}

/// When to kill the `i`th writer, for an add that takes `full` once begun:
/// across the whole add, and densely around its end, where it publishes.
fn kill_at(i: usize, full: Duration) -> Duration {
    const FRACTIONS: [f64; 16] = [
        0.0, 0.2, 0.4, 0.6, 0.8, 0.9, 0.95, 0.97, 0.98, 0.99, 1.0, 1.01, 1.02, 1.05, 1.1, 1.3,
    ];
    full.mul_f64(FRACTIONS[i % FRACTIONS.len()])
}

/// How long a writer takes from saying it writes to ending, run once whole.
fn time_whole(mut child: Child) -> Duration {
    let _out = wait_writing(&mut child);
    let begun = std::time::Instant::now();
    assert!(child.wait().unwrap().success(), "a whole add failed");
    begun.elapsed()
}

/// Writers killed at every point of an add -- the port's and Go's -- leave
/// nothing under a digest's name but the bytes of that digest; what they
/// leave in `stage/` the port's reclaim sweeps, and the root reads alike in
/// Go and the port after.
#[test]
fn killed_writers_leave_no_wrong_bytes() {
    const SIZE: u64 = 4 * 1024 * 1024;
    let tmp = TempRoot::new("killed");
    let root = tmp.path();
    let content = slow_content(SIZE);
    let d = Digest::from_bytes(&content);
    let stores = FsStores::new(root);
    let vars = |ns: &str, with_digest: bool| {
        vec![
            ("FLOB_ROOT", root.display().to_string()),
            ("FLOB_NS", ns.to_owned()),
            ("FLOB_SIZE", SIZE.to_string()),
            ("FLOB_WITH_DIGEST", u8::from(with_digest).to_string()),
        ]
    };
    let full = time_whole(spawn_child("slowadd", &vars("timing", false)));
    block_on(stores.fs_store("timing").erase(&d)).unwrap();
    let (mut killed, mut finished) = (0, 0);
    for i in 0..32 {
        // Each namespace gets the blob once, so that every add publishes.
        let ns = format!("w{i}");
        let mut child = spawn_child("slowadd", &vars(&ns, i % 2 == 0));
        let _out = wait_writing(&mut child);
        std::thread::sleep(kill_at(i, full));
        child.kill().unwrap();
        if child.wait().unwrap().success() {
            finished += 1;
        } else {
            killed += 1;
        }
        check_names(root);
        match block_on(stores.fs_store(&ns).open(&d)) {
            Ok(_) => assert_eq!(common_read(&stores, &ns, &d), content),
            Err(Error::NotExist) => {}
            Err(e) => panic!("{e}"),
        }
    }
    let (mut go_killed, mut go_finished) = (0, 0);
    if let Some(go) = go_helper() {
        let go_add = |ns: &str| {
            Command::new(go)
                .args(["fs", "slowadd", root.to_str().unwrap(), ns])
                .arg(SIZE.to_string())
                .stdout(Stdio::piped())
                .spawn()
                .unwrap()
        };
        let go_full = time_whole(go_add("go-timing"));
        for i in 0..16 {
            let mut child = go_add(&format!("go{i}"));
            let _out = wait_writing(&mut child);
            std::thread::sleep(kill_at(i, go_full));
            child.kill().unwrap();
            if child.wait().unwrap().success() {
                go_finished += 1;
            } else {
                go_killed += 1;
            }
            check_names(root);
        }
        eprintln!("a whole Go add takes {go_full:?}");
    }
    let leftovers = std::fs::read_dir(root.join("stage")).unwrap().count();
    eprintln!(
        "a whole add takes {full:?}; port writers: {killed} killed, {finished} finished; \
         Go writers: {go_killed} killed, {go_finished} finished; {leftovers} leftovers in stage/"
    );
    assert!(
        killed > 0 && finished > 0,
        "the kills missed one end of the add"
    );

    // Nothing is writing now: a reclaim of the shortest grace sweeps all.
    std::thread::sleep(Duration::from_millis(5));
    let removed = block_on(stores.reclaim(Duration::from_millis(1))).unwrap();
    assert_eq!(std::fs::read_dir(root.join("stage")).unwrap().count(), 0);
    let checked = check_names(root);
    eprintln!("reclaim removed {removed} blobs; {checked} names hold their bytes");
    if share_path(root, &d).exists() {
        assert!(
            nlink(&share_path(root, &d)) > 1,
            "an orphan outlived the reclaim"
        );
    }
    if let Some(go) = go_helper() {
        let go_dump = common::go_json(go, &["fs", "dump", root.to_str().unwrap()], "");
        assert_eq!(go_dump, dump(root), "Go and the port read the root alike");
    }
}

fn common_read(stores: &FsStores, ns: &str, d: &Digest) -> Vec<u8> {
    use flob::AsyncRead;
    block_on(async {
        let (mut r, _) = stores.fs_store(ns).open(d).await.unwrap();
        let mut out = Vec::new();
        let mut buf = vec![0u8; 64 * 1024];
        loop {
            let n = core::future::poll_fn(|cx| Pin::new(&mut r).poll_read(cx, &mut buf))
                .await
                .unwrap();
            if n == 0 {
                return out;
            }
            out.extend_from_slice(&buf[..n]);
        }
    })
}

const N: usize = 300;

fn hammer_vars(root: &Path, ns: &str, tag: &str, start: u64) -> Vec<(&'static str, String)> {
    vec![
        ("FLOB_ROOT", root.display().to_string()),
        ("FLOB_NS", ns.to_owned()),
        ("FLOB_N", N.to_string()),
        ("FLOB_TAG", tag.to_owned()),
        ("FLOB_START", start.to_string()),
    ]
}

fn go_child(go: &Path, args: &[&str]) -> Child {
    Command::new(go)
        .args(args)
        .stdout(Stdio::piped())
        .spawn()
        .unwrap()
}

/// After two processes added the blobs `<tag>-<i>` to `p1` and `p2`: one
/// inode each, linked by the pool and both entries, every entry reading its
/// bytes, and nothing left in `stage/`.
fn check_hammered(root: &Path, tag: &str) {
    let stores = FsStores::new(root);
    for i in 0..N {
        let content = format!("{tag}-{i}");
        let d = Digest::from_bytes(content.as_bytes());
        assert_eq!(nlink(&share_path(root, &d)), 3, "{content}: references");
        for ns in ["p1", "p2"] {
            assert_eq!(common_read(&stores, ns, &d), content.as_bytes(), "{ns}");
        }
    }
    assert_eq!(std::fs::read_dir(root.join("stage")).unwrap().count(), 0);
}

#[test]
fn two_port_processes_add_the_same_blobs() {
    let tmp = TempRoot::new("two-rust");
    let start = start_in(Duration::from_millis(700));
    let a = spawn_child("hammer", &hammer_vars(tmp.path(), "p1", "same", start));
    let b = spawn_child("hammer", &hammer_vars(tmp.path(), "p2", "same", start));
    let (ea, eb) = (child_errors(a), child_errors(b));
    assert!(ea.is_empty() && eb.is_empty(), "errors: {ea:?} {eb:?}");
    check_hammered(tmp.path(), "same");
}

#[test]
fn the_port_and_go_add_the_same_blobs() {
    let Some(go) = go_helper() else { return };
    let tmp = TempRoot::new("rust-go");
    let start = start_in(Duration::from_millis(700));
    let root = tmp.path().to_str().unwrap();
    let a = spawn_child("hammer", &hammer_vars(tmp.path(), "p1", "same", start));
    let n = N.to_string();
    let b = go_child(
        go,
        &["fs", "hammer", root, "p2", &n, "same", &start.to_string()],
    );
    let (ea, eb) = (child_errors(a), child_errors(b));
    assert!(
        ea.is_empty() && eb.is_empty(),
        "errors: port {ea:?} Go {eb:?}"
    );
    check_hammered(tmp.path(), "same");
}

/// Go's "concurrent add and erase on the same repo always succeeds", with
/// the port in one process and Go in another.
#[test]
fn the_port_and_go_churn_one_namespace() {
    let Some(go) = go_helper() else { return };
    let tmp = TempRoot::new("churn");
    let start = start_in(Duration::from_millis(700));
    let root = tmp.path().to_str().unwrap();
    let a = spawn_child("churn", &hammer_vars(tmp.path(), "one", "churned", start));
    let n = N.to_string();
    let b = go_child(
        go,
        &[
            "fs",
            "churn",
            root,
            "one",
            &n,
            "churned",
            &start.to_string(),
        ],
    );
    let (ea, eb) = (child_errors(a), child_errors(b));
    assert!(
        ea.is_empty() && eb.is_empty(),
        "errors: port {ea:?} Go {eb:?}"
    );
    let stores = FsStores::new(tmp.path());
    let s = stores.fs_store("one");
    block_on(s.add(AddMeta::default(), &mut &b"churned"[..]))
        .or_else(|e| match e {
            Error::AlreadyExists(_) => Ok(flob::Meta {
                digest: Digest::from_bytes(b"churned"),
                size: 7,
                labels: Default::default(),
            }),
            e => Err(e),
        })
        .unwrap();
    assert_eq!(
        common_read(&stores, "one", &Digest::from_bytes(b"churned")),
        b"churned"
    );
    check_names(tmp.path());
}

/// Go flob's own locker holds a digest's lock (the file `locks/<digest>`,
/// flock(2)): every operation of the port that takes it waits until Go lets
/// it go, and then succeeds. flock conflicts both ways, so Go waits for the
/// port's lock as well.
#[test]
fn go_s_lock_holds_off_the_port() {
    use flob::{Linker, PoolLinker};
    let Some(go) = go_helper() else { return };
    let tmp = TempRoot::new("go-lock");
    let root = tmp.path();
    let stores = FsStores::new(root);
    let (a, b) = (stores.fs_store("a"), stores.fs_store("b"));
    const HOLD: u64 = 600;

    let held = |content: &[u8], op: &dyn Fn() -> flob::Result<()>| {
        let d = Digest::from_bytes(content);
        let mut child = Command::new(go)
            .args(["fs", "hold", root.to_str().unwrap(), d.as_str()])
            .arg(HOLD.to_string())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut out = BufReader::new(child.stdout.take().unwrap());
        let mut line = String::new();
        out.read_line(&mut line).unwrap();
        assert_eq!(line.trim(), "held");
        let begun = std::time::Instant::now();
        op().unwrap();
        let waited = begun.elapsed();
        assert!(child.wait().unwrap().success());
        waited
    };
    let at_least = Duration::from_millis(HOLD * 2 / 3);
    fn add<'a>(s: &'a flob::FsStore, content: &'static [u8]) -> impl Fn() -> flob::Result<()> + 'a {
        move || block_on(s.add(AddMeta::default(), &mut &content[..])).map(|_| ())
    }

    let waited = held(b"locked", &add(&a, b"locked"));
    assert!(waited >= at_least, "add went ahead after {waited:?}");
    let d = Digest::from_bytes(b"locked");
    let waited = held(b"locked", &|| block_on(b.link(&d, &a)).map(|_| ()));
    assert!(waited >= at_least, "link went ahead after {waited:?}");
    block_on(b.erase(&d)).unwrap();
    let waited = held(b"locked", &|| {
        block_on(b.link_pool(&d, Some(6), Default::default())).map(|_| ())
    });
    assert!(waited >= at_least, "link_pool went ahead after {waited:?}");
    block_on(b.erase(&d)).unwrap();
    // The last erase removes the pool's link under the lock.
    let waited = held(b"locked", &|| block_on(a.erase(&d)));
    assert!(
        waited >= at_least,
        "the last erase went ahead after {waited:?}"
    );
    assert!(!share_path(root, &d).exists());

    // A reclaim takes the lock of each orphan it removes.
    let m = block_on(a.add(AddMeta::default(), &mut &b"orphan"[..])).unwrap();
    std::fs::remove_dir_all(common::entry_path(root, "a", &m.digest)).unwrap();
    std::thread::sleep(Duration::from_millis(5));
    let waited = held(b"orphan", &|| {
        let n = block_on(stores.reclaim(Duration::from_millis(1))).map_err(|e| e.error)?;
        assert_eq!(n, 1);
        Ok(())
    });
    assert!(waited >= at_least, "reclaim went ahead after {waited:?}");

    // A lock held on another digest holds nothing up.
    let waited = held(b"something else", &add(&a, b"unrelated"));
    assert!(
        waited < at_least,
        "an add waited {waited:?} on another digest"
    );
}
