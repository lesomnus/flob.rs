//! What is the SQL backend's own, beyond the contract: Go's `sqltest` cases,
//! on SQLite and on PostgreSQL (`FLOB_TEST_POSTGRES`; see
//! `tests/common/sql.rs`), checked on the tables themselves.

#![cfg(not(target_arch = "wasm32"))]

mod common;

use core::future::poll_fn;
use core::pin::Pin;
use core::task::{Context, Poll};
use std::io::{self, SeekFrom};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

use common::sql::{Backend, Db, backends};
use flob::{
    AddMeta, AsyncRead, AsyncSeek, Digest, Error, Labels, Linker, Meta, Namespacer, PoolLinker,
    Reclaimer, SqlStore, SqlStores, Store, Walker,
};
use futures_executor::block_on;

/// Bytes that differ from call to call: xorshift from the clock and a counter.
fn random_bytes(n: usize) -> Vec<u8> {
    static SEED: AtomicUsize = AtomicUsize::new(0);
    let mut x = (std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64)
        ^ ((SEED.fetch_add(1, Ordering::Relaxed) as u64) << 32)
        | 1;
    (0..n)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x as u8
        })
        .collect()
}

fn add(s: &SqlStore, content: &[u8]) -> flob::Result<Meta> {
    block_on(s.add(AddMeta::default(), &mut &content[..]))
}

fn add_with(s: &SqlStore, meta: AddMeta, content: &[u8]) -> flob::Result<Meta> {
    block_on(s.add(meta, &mut &content[..]))
}

async fn read_to_end<R: AsyncRead + Unpin + ?Sized>(r: &mut R) -> io::Result<Vec<u8>> {
    let mut out = Vec::new();
    let mut buf = [0u8; 3];
    loop {
        let n = poll_fn(|cx| Pin::new(&mut *r).poll_read(cx, &mut buf)).await?;
        if n == 0 {
            return Ok(out);
        }
        out.extend_from_slice(&buf[..n]);
    }
}

async fn seek<R: AsyncSeek + Unpin + ?Sized>(r: &mut R, pos: SeekFrom) -> io::Result<u64> {
    poll_fn(|cx| Pin::new(&mut *r).poll_seek(cx, pos)).await
}

fn read(s: &SqlStore, d: &Digest) -> flob::Result<Vec<u8>> {
    block_on(async {
        let (mut r, _) = s.open(d).await?;
        Ok(read_to_end(&mut r).await?)
    })
}

fn next<S: flob::Stream + Unpin + ?Sized>(s: &mut S) -> Option<S::Item> {
    block_on(poll_fn(|cx| Pin::new(&mut *s).poll_next(cx)))
}

/// Runs `f` on every backend, each on a database of its own.
fn for_each(name: &str, f: impl Fn(&Db)) {
    for b in backends() {
        eprintln!("{name} on {}", b.name());
        let db = b.db(name);
        f(&db);
    }
}

/// The ID of the blob row of `d`, as a subquery.
fn blob_of(d: &Digest) -> String {
    format!("(SELECT id FROM {{p}}blob WHERE digest = '{d}')")
}

fn nanos_ago(d: Duration) -> i64 {
    (std::time::SystemTime::now() - d)
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos() as i64
}

/// Go's `TestReadAndSeekAcrossChunks`.
#[test]
fn read_and_seek_across_chunks() {
    const CHUNK: usize = 8;
    for_each("read_and_seek", |db| {
        let p = db.stores(|c| c.chunk_size = CHUNK);
        let s = p.sql_store("a");
        for size in [0, 1, CHUNK - 1, CHUNK, CHUNK + 1, 5 * CHUNK + 3] {
            let content = random_bytes(size);
            let m = add(&s, &content).unwrap();
            assert_eq!(m.size, size as u64);
            assert_eq!(
                db.count(
                    p.table_prefix(),
                    "chunk",
                    &format!("blob_id = {}", blob_of(&m.digest))
                ),
                size.div_ceil(CHUNK) as i64,
                "chunk rows of {size} bytes"
            );
            assert_eq!(read(&s, &m.digest).unwrap(), content);

            block_on(async {
                let (mut r, mut info) = s.open(&m.digest).await.unwrap();
                assert_eq!(info.size().await.unwrap(), size as u64);
                for off in 0..=size {
                    for whence in 0..3 {
                        let pos = match whence {
                            0 => SeekFrom::Start(off as u64),
                            1 => {
                                let mid = seek(&mut r, SeekFrom::Start((size / 2) as u64))
                                    .await
                                    .unwrap();
                                assert_eq!(mid, (size / 2) as u64);
                                SeekFrom::Current(off as i64 - (size / 2) as i64)
                            }
                            _ => SeekFrom::End(off as i64 - size as i64),
                        };
                        assert_eq!(seek(&mut r, pos).await.unwrap(), off as u64, "{pos:?}");
                        let rest = read_to_end(&mut r).await.unwrap();
                        assert_eq!(rest, &content[off..], "read from {pos:?}");
                    }
                }
                let past = seek(&mut r, SeekFrom::Start(size as u64 + 3)).await;
                assert_eq!(past.unwrap(), size as u64 + 3);
                let n = poll_fn(|cx| Pin::new(&mut r).poll_read(cx, &mut [0u8; 1]))
                    .await
                    .unwrap();
                assert_eq!(n, 0, "a read past the end");
                let before = seek(&mut r, SeekFrom::Current(-(size as i64) - 4)).await;
                assert!(before.is_err(), "a seek before the start");
            });
        }
    });
}

/// Go's `TestMaxBlobSize`.
#[test]
fn max_blob_size() {
    for_each("max_blob_size", |db| {
        let p = db.stores(|c| {
            c.chunk_size = 4;
            c.max_blob_size = Some(10);
        });
        let s = p.sql_store("a");
        add(&s, &random_bytes(10)).expect("at the limit");
        let over = random_bytes(11);
        assert!(matches!(add(&s, &over), Err(Error::BlobTooLarge(10))));
        let meta = AddMeta {
            digest: Some(Digest::from_bytes(&over)),
            ..AddMeta::default()
        };
        assert!(matches!(
            add_with(&s, meta, &over),
            Err(Error::BlobTooLarge(10))
        ));

        let unlimited = db
            .stores(|c| {
                c.table_prefix = format!("u{}", p.table_prefix());
                c.chunk_size = 4;
                c.max_blob_size = None;
            })
            .sql_store("a");
        let large = random_bytes(1000);
        let m = add(&unlimited, &large).expect("no limit");
        assert_eq!(read(&unlimited, &m.digest).unwrap(), large);
    });
}

/// A reader that fails after its first bytes.
struct Failing(usize);

impl AsyncRead for Failing {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        if self.0 == 0 {
            return Poll::Ready(Err(io::Error::new(io::ErrorKind::TimedOut, "timeout")));
        }
        let n = buf.len().min(self.0);
        buf[..n].fill(7);
        self.0 -= n;
        Poll::Ready(Ok(n))
    }
}

/// Go's `TestFailedAddLeavesNoRows`.
#[test]
fn failed_add_leaves_no_rows() {
    for_each("failed_add", |db| {
        let p = db.stores(|c| {
            c.chunk_size = 4;
            c.max_blob_size = Some(10);
        });
        let s = p.sql_store("a");
        let meta = AddMeta {
            digest: Some(Digest::from_bytes(b"other")),
            ..AddMeta::default()
        };
        assert!(matches!(
            add_with(&s, meta, &random_bytes(9)),
            Err(Error::DigestMismatch)
        ));
        assert!(matches!(
            add(&s, &random_bytes(30)),
            Err(Error::BlobTooLarge(_))
        ));
        let failed = block_on(s.add(AddMeta::default(), &mut Failing(9)));
        assert!(matches!(failed, Err(Error::Io(_))), "{failed:?}");
        for table in ["blob", "chunk", "ref"] {
            assert_eq!(db.count(p.table_prefix(), table, ""), 0, "{table} rows");
        }
    });
}

/// Go's `TestConcurrentAddsShareOneBlob`.
#[test]
fn concurrent_adds_share_one_blob() {
    const N: usize = 16;
    for_each("concurrent_adds", |db| {
        let p = db.stores(|c| c.chunk_size = 16);
        let content = random_bytes(100);
        std::thread::scope(|scope| {
            let handles: Vec<_> = (0..N)
                .map(|i| {
                    let (p, content) = (&p, &content);
                    scope.spawn(move || add(&p.sql_store(&format!("ns-{i}")), content))
                })
                .collect();
            for (i, h) in handles.into_iter().enumerate() {
                h.join().unwrap().unwrap_or_else(|e| panic!("add {i}: {e}"));
            }
        });
        let prefix = p.table_prefix();
        assert_eq!(db.count(prefix, "blob", ""), 1);
        assert_eq!(db.count(prefix, "blob", "digest IS NOT NULL"), 1);
        assert_eq!(db.count(prefix, "ref", ""), N as i64);
        assert_eq!(db.count(prefix, "chunk", ""), 7);
        for i in 0..N {
            let got = read(
                &p.sql_store(&format!("ns-{i}")),
                &Digest::from_bytes(&content),
            );
            assert_eq!(got.unwrap(), content, "ns-{i}");
        }
    });
}

/// Go's `TestAddReclaimRace`: one blob added, read and erased over and over in
/// several namespaces, with pauses that leave it unreferenced for longer than
/// the grace, while reclaims run beside them. No reference may ever be left
/// without its bytes.
#[test]
fn add_reclaim_race() {
    for_each("add_reclaim_race", |db| {
        let p = db.stores(|c| c.chunk_size = 16);
        let content = random_bytes(50);
        let d = Digest::from_bytes(&content);
        let stop = AtomicBool::new(false);
        let (added, failed) = (AtomicUsize::new(0), AtomicUsize::new(0));
        let reclaimed = std::thread::scope(|scope| {
            let reclaimer = scope.spawn(|| {
                let mut n = 0;
                while !stop.load(Ordering::Relaxed) {
                    n += block_on(p.reclaim(Duration::from_millis(30))).expect("reclaim");
                }
                n
            });
            let workers: Vec<_> = (0..4)
                .map(|w| {
                    let (p, content, d) = (&p, &content, &d);
                    let (added, failed) = (&added, &failed);
                    scope.spawn(move || {
                        let s = p.sql_store(&format!("w-{w}"));
                        for _ in 0..30 {
                            let pause = u64::from(random_bytes(1)[0]) % 45;
                            std::thread::sleep(Duration::from_millis(pause));
                            if let Err(e) = add(&s, content) {
                                // An add slower than the grace, which a loaded
                                // machine makes some, may lose what it staged:
                                // it fails, and nothing is referenced.
                                if failed.fetch_add(1, Ordering::Relaxed) < 3 {
                                    eprintln!("add: {e}");
                                }
                                continue;
                            }
                            added.fetch_add(1, Ordering::Relaxed);
                            assert_eq!(read(&s, d).unwrap(), *content, "w-{w} reads");
                            block_on(s.erase(d)).unwrap();
                        }
                    })
                })
                .collect();
            for w in workers {
                w.join().unwrap();
            }
            stop.store(true, Ordering::Relaxed);
            reclaimer.join().unwrap()
        });
        eprintln!(
            "{} adds, {} failed, {reclaimed} blobs reclaimed",
            added.load(Ordering::Relaxed),
            failed.load(Ordering::Relaxed)
        );
        assert!(added.load(Ordering::Relaxed) > 0, "no add succeeded");
        assert_eq!(
            db.count(
                p.table_prefix(),
                "ref",
                "NOT EXISTS (SELECT 1 FROM {p}blob b WHERE b.id = {p}ref.blob_id)"
            ),
            0,
            "references without a blob"
        );
    });
}

/// Go's `TestReclaimTakesOldStagedLeftovers`.
#[test]
fn reclaim_takes_old_staged_leftovers() {
    for_each("staged_leftovers", |db| {
        let p = db.stores(|_| {});
        let prefix = p.table_prefix();
        for (id, age, data) in [
            ("old", Duration::from_secs(3600), b"left"),
            ("young", Duration::ZERO, b"kept"),
        ] {
            db.exec(
                prefix,
                &format!(
                    "INSERT INTO {{p}}blob (id, digest, size, chunk_size, touched) VALUES ('{id}', NULL, 0, 4, {})",
                    nanos_ago(age)
                ),
            );
            db.exec(
                prefix,
                &format!(
                    "INSERT INTO {{p}}chunk (blob_id, seq, data) VALUES ('{id}', 0, {})",
                    db.bytes(data)
                ),
            );
        }
        assert_eq!(block_on(p.reclaim(Duration::from_secs(600))).unwrap(), 1);
        assert_eq!(db.count(prefix, "blob", "id = 'old'"), 0);
        assert_eq!(db.count(prefix, "chunk", "blob_id = 'old'"), 0);
        assert_eq!(db.count(prefix, "blob", "id = 'young'"), 1);
        assert_eq!(db.count(prefix, "chunk", "blob_id = 'young'"), 1);
    });
}

/// Go's `TestReclaimAfterTheLastErase`: an erase leaves the bytes, touched,
/// until a reclaim after the grace takes them; a reader that had begun fails
/// rather than ending short.
#[test]
fn reclaim_after_the_last_erase() {
    for_each("last_erase", |db| {
        let p = db.stores(|c| c.chunk_size = 4);
        let prefix = p.table_prefix();
        let (s, other) = (p.sql_store("a"), p.sql_store("b"));
        let content = b"erased bytes";
        let m = add(&s, content).unwrap();
        add(&other, content).unwrap();
        let kept = add(&s, b"still referenced").unwrap();
        let blob = format!("blob_id = {}", blob_of(&m.digest));
        assert_eq!(db.count(prefix, "chunk", &blob), 3);
        let published = format!("digest = '{}'", m.digest);

        block_on(async {
            let (mut r, _) = s.open(&m.digest).await.unwrap();
            let mut one = [0u8; 1];
            let n = poll_fn(|cx| Pin::new(&mut r).poll_read(cx, &mut one))
                .await
                .unwrap();
            assert_eq!(n, 1);

            s.erase(&m.digest).await.unwrap();
            std::thread::sleep(Duration::from_millis(50));
            let n = p.reclaim(Duration::from_millis(20)).await.unwrap();
            assert_eq!(n, 0, "reclaim with a reference left");
            // Long untouched; then the last erase.
            db.exec(
                prefix,
                &format!("UPDATE {{p}}blob SET touched = 0 WHERE {published}"),
            );
            other.erase(&m.digest).await.unwrap();
            // The last erase left the bytes, and touched the blob: a reclaim
            // within the grace leaves it.
            assert_eq!(
                db.count(prefix, "blob", &published),
                1,
                "erase took the blob"
            );
            assert_eq!(
                db.count(prefix, "blob", &format!("{published} AND touched > 0")),
                1,
                "erase did not touch the blob"
            );
            let n = p.reclaim(Duration::from_secs(3600)).await.unwrap();
            assert_eq!(n, 0, "reclaim within the grace");
            assert_eq!(db.count(prefix, "chunk", &blob), 3);
            std::thread::sleep(Duration::from_millis(50));
            let n = p.reclaim(Duration::from_millis(20)).await.unwrap();
            assert_eq!(n, 1, "reclaim after the grace");
            // What is left is the chunks of "still referenced".
            assert_eq!(db.count(prefix, "chunk", ""), 4);
            assert_eq!(db.count(prefix, "blob", &published), 0);

            let e = read_to_end(&mut r)
                .await
                .expect_err("a read of reclaimed chunks");
            assert_eq!(e.kind(), io::ErrorKind::NotFound, "{e}");
        });
        assert_eq!(read(&s, &kept.digest).unwrap(), b"still referenced");
    });
}

/// Go's `TestLinkAcrossPools`: pools of one connector and prefix link; pools
/// of two connectors do not, even on one database.
#[test]
fn link_across_pools() {
    for_each("link_across", |db| {
        let one = db.stores(|_| {});
        let same = db.uninitialised(|c| c.table_prefix = one.table_prefix().to_owned());
        let labels: Labels = [("Owner", ["a"])].into_iter().collect();
        let m = add_with(
            &one.sql_store("a"),
            AddMeta {
                labels,
                ..AddMeta::default()
            },
            b"linked",
        )
        .unwrap();
        let linked = block_on(same.sql_store("b").link(&m.digest, &one.sql_store("a"))).unwrap();
        assert_eq!(linked.size, 6);
        assert_eq!(linked.labels.get("Owner"), Some("a"));
        assert_eq!(read(&one.sql_store("b"), &m.digest).unwrap(), b"linked");

        let other_db = db.backend.db("link_across_other");
        let other = other_db.stores(|c| c.table_prefix = one.table_prefix().to_owned());
        let res = block_on(other.sql_store("c").link(&m.digest, &one.sql_store("a")));
        assert!(matches!(res, Err(Error::IncompatibleStore)), "{res:?}");
    });
}

/// Go's `TestInitTwice`: init is idempotent, safe at once from several
/// callers, and refuses a layout it does not know.
#[test]
fn init_twice() {
    for_each("init_twice", |db| {
        let p = db.stores(|_| {});
        let prefix = p.table_prefix().to_owned();
        let m = add(&p.sql_store("a"), b"kept").unwrap();
        block_on(p.init()).expect("a second init");
        assert_eq!(read(&p.sql_store("a"), &m.digest).unwrap(), b"kept");
        assert_eq!(
            db.count(&prefix, "meta", "k = 'schema' AND v = '1'"),
            1,
            "schema rows"
        );

        // Several at once, on tables that are not there yet.
        let racing: Vec<SqlStores> = (0..4)
            .map(|_| db.uninitialised(|c| c.table_prefix = format!("racing_{prefix}")))
            .collect();
        std::thread::scope(|scope| {
            let hs: Vec<_> = racing
                .iter()
                .map(|s| scope.spawn(move || block_on(s.init())))
                .collect();
            for (i, h) in hs.into_iter().enumerate() {
                h.join()
                    .unwrap()
                    .unwrap_or_else(|e| panic!("init {i}: {e}"));
            }
        });
        add(&racing[0].sql_store("a"), b"fresh").expect("add after racing inits");
        block_on(racing[1].check()).expect("check after racing inits");

        db.exec(&prefix, "UPDATE {p}meta SET v = '2' WHERE k = 'schema'");
        let e = block_on(p.init()).expect_err("init took a schema it does not know");
        assert!(matches!(e, Error::SqlNotInitialized(_)), "{e}");
    });
}

/// Go's `TestPrefixesKeepApart`.
#[test]
fn prefixes_keep_apart() {
    for_each("prefixes", |db| {
        let a = db.stores(|_| {});
        let other = db.stores(|c| c.table_prefix = format!("other_{}", a.table_prefix()));
        let m = add(&a.sql_store("ns"), b"only in a").unwrap();
        let erased = add(&a.sql_store("ns"), b"erased in a").unwrap();
        block_on(a.sql_store("ns").erase(&erased.digest)).unwrap();
        assert!(matches!(
            block_on(other.sql_store("ns").stat(&m.digest)),
            Err(Error::NotExist)
        ));
        let mut ns = other.namespaces();
        assert!(next(&mut ns).is_none(), "the other has a namespace");
        drop(ns);
        let res = block_on(other.sql_store("ns").link(&m.digest, &a.sql_store("ns")));
        assert!(matches!(res, Err(Error::IncompatibleStore)), "{res:?}");
        std::thread::sleep(Duration::from_millis(10));
        assert_eq!(
            block_on(other.reclaim(Duration::from_millis(1))).unwrap(),
            0
        );
        assert_eq!(block_on(a.reclaim(Duration::from_millis(1))).unwrap(), 1);
        assert_eq!(read(&a.sql_store("ns"), &m.digest).unwrap(), b"only in a");
    });
}

/// A reader that gives `after` bytes, then tells `paused` and blocks until
/// `resume`, then gives the rest.
struct Pausing {
    content: Vec<u8>,
    after: usize,
    given: Arc<AtomicUsize>,
    paused: Option<mpsc::Sender<()>>,
    resume: Arc<Mutex<mpsc::Receiver<()>>>,
}

impl AsyncRead for Pausing {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        let given = self.given.load(Ordering::SeqCst);
        if given == self.after {
            if let Some(tx) = self.paused.take() {
                tx.send(()).unwrap();
                // The add runs on a thread of its own: block it.
                self.resume.lock().unwrap().recv().unwrap();
            }
        }
        let end = if given < self.after {
            self.after
        } else {
            self.content.len()
        };
        let n = buf.len().min(end - given);
        buf[..n].copy_from_slice(&self.content[given..given + n]);
        self.given.fetch_add(n, Ordering::SeqCst);
        Poll::Ready(Ok(n))
    }
}

/// Go's `TestStagedBlobReclaimedMidUpload`: a reclaim takes an add's staged
/// blob while the add waits on its reader after the first chunk; the add stops
/// at its next chunk, without reading the rest, and leaves no rows.
#[test]
fn staged_blob_reclaimed_mid_upload() {
    const CHUNK: usize = 8;
    for_each("staged_mid_upload", |db| {
        let p = db.stores(|c| c.chunk_size = CHUNK);
        let prefix = p.table_prefix();
        let (paused_tx, paused) = mpsc::channel();
        let (resume, resume_rx) = mpsc::channel();
        let given = Arc::new(AtomicUsize::new(0));
        let mut reader = Pausing {
            content: random_bytes(6 * CHUNK),
            after: CHUNK,
            given: given.clone(),
            paused: Some(paused_tx),
            resume: Arc::new(Mutex::new(resume_rx)),
        };
        std::thread::scope(|scope| {
            let s = p.sql_store("a");
            let h = scope.spawn(move || block_on(s.add(AddMeta::default(), &mut reader)));
            paused
                .recv_timeout(Duration::from_secs(30))
                .expect("the reader paused");
            let staged = db.strings(prefix, "SELECT id AS v FROM {p}blob WHERE digest IS NULL");
            assert_eq!(staged.len(), 1);
            std::thread::sleep(Duration::from_millis(5));
            assert_eq!(block_on(p.reclaim(Duration::from_millis(1))).unwrap(), 1);
            resume.send(()).unwrap();

            let e = h.join().unwrap().expect_err("the add of a reclaimed blob");
            assert!(e.to_string().contains("reclaimed"), "{e}");
            // The first chunk, and the one it was writing when it found out.
            assert_eq!(given.load(Ordering::SeqCst), 2 * CHUNK);
            let id = &staged[0];
            assert_eq!(db.count(prefix, "chunk", &format!("blob_id = '{id}'")), 0);
            assert_eq!(db.count(prefix, "blob", ""), 0);
        });
    });
}

/// Go's `TestCheck`: check tells a database init ran on from one it did not,
/// without writing, naming what is missing.
#[test]
fn check() {
    fn not_initialized(res: flob::Result<()>, mentions: &[&str]) -> String {
        let msg = match res {
            Err(Error::SqlNotInitialized(msg)) => msg,
            other => panic!("check = {other:?}; want SqlNotInitialized"),
        };
        for m in mentions {
            assert!(msg.contains(m), "check = {msg:?}; does not mention {m:?}");
        }
        msg
    }
    for_each("check", |db| {
        let p = db.uninitialised(|_| {});
        let prefix = p.table_prefix().to_owned();
        let names: Vec<String> = ["blob", "chunk", "ref", "meta"]
            .iter()
            .map(|t| format!("{prefix}{t}"))
            .collect();
        let mut mentions: Vec<&str> = names.iter().map(String::as_str).collect();
        mentions.push("Init");
        let msg = not_initialized(block_on(p.check()), &mentions);
        assert!(msg.starts_with("tables "), "{msg}");
        let tables = if db.backend.is_postgres() {
            "SELECT tablename AS v FROM pg_tables"
        } else {
            "SELECT name AS v FROM sqlite_master WHERE type = 'table'"
        };
        let made = db
            .strings(&prefix, tables)
            .into_iter()
            .filter(|t| t.starts_with(&prefix))
            .count();
        assert_eq!(made, 0, "a failed check made tables");

        block_on(p.init()).unwrap();
        block_on(p.check()).expect("check after init");
        // Check holds nothing: an add right after works.
        add(&p.sql_store("a"), b"after check").expect("add after check");

        db.exec(&prefix, "UPDATE {p}meta SET v = '7' WHERE k = 'schema'");
        not_initialized(block_on(p.check()), &["\"7\"", "\"1\""]);
        db.exec(&prefix, "UPDATE {p}meta SET v = '1' WHERE k = 'schema'");

        db.exec(&prefix, "DELETE FROM {p}meta");
        not_initialized(block_on(p.check()), &[&format!("{prefix}meta"), "Init"]);

        db.exec(&prefix, "DROP TABLE {p}chunk");
        let msg = not_initialized(block_on(p.check()), &[&format!("{prefix}chunk")]);
        for other in ["blob", "ref", "meta"] {
            assert!(!msg.contains(&format!("{prefix}{other}")), "{msg}");
        }
        // The error is the one a caller matches on, in Go's words.
        let e = block_on(p.check()).unwrap_err();
        assert_eq!(
            e.to_string(),
            format!("sql tables not initialized: table {prefix}chunk is missing; Init makes them")
        );
    });
}

/// A database that cannot be reached is the connector's error, not "not
/// initialized".
#[test]
fn check_without_a_database() {
    let cfg = flob::SqlConfig::new(|| {
        Err(diesel::ConnectionError::BadConnection(
            "unreachable".to_owned(),
        ))
    });
    let p = SqlStores::new(cfg).unwrap();
    let e = block_on(p.check()).unwrap_err();
    assert!(!matches!(e, Error::SqlNotInitialized(_)), "{e}");
    assert!(e.to_string().contains("unreachable"), "{e}");
}

/// The `ns` column holds the namespace's segment, so any ID is kept, a NUL
/// byte (which a PostgreSQL `TEXT` cannot hold) included; Namespaces answers
/// the IDs, and skips a value that is not the segment of one.
#[test]
fn namespace_encoding() {
    const IDS: &[&str] = &[
        "simple",
        "",
        ".",
        "..",
        "~",
        "~YQ",
        "a/b",
        "#?\\\x00",
        "nul",
        "CON.txt",
        "trailing.",
        "한글",
        "a",
    ];
    for_each("namespace_encoding", |db| {
        let p = db.stores(|_| {});
        let prefix = p.table_prefix();
        for id in IDS {
            add(&p.sql_store(id), id.as_bytes()).unwrap();
        }
        let mut got = db.strings(prefix, "SELECT ns AS v FROM {p}ref");
        got.sort();
        let mut want: Vec<String> = IDS
            .iter()
            .map(|id| flob::namespace_segment(id).into_owned())
            .collect();
        want.sort();
        assert_eq!(got, want);
        // As Go's README spells them.
        for segment in ["simple", "~", "~Li4", "~YS9i", "a"] {
            assert!(got.iter().any(|s| s == segment), "{segment} in {got:?}");
        }

        // A value Go never writes: `~YQ` is "a" spelled another way.
        let d = Digest::from_bytes(b"a");
        db.exec(
            prefix,
            &format!(
                "INSERT INTO {{p}}ref (ns, digest, blob_id, size, labels, added) \
                 SELECT '~YQ', digest, blob_id, size, labels, added FROM {{p}}ref WHERE ns = 'a' AND digest = '{d}'"
            ),
        );
        let mut ids = Vec::new();
        let mut ns = p.namespaces();
        while let Some(id) = next(&mut ns) {
            ids.push(id.unwrap());
        }
        ids.sort();
        let mut want: Vec<String> = IDS.iter().map(|s| (*s).to_owned()).collect();
        want.sort();
        assert_eq!(ids, want);
    });
}

/// Walk, Namespaces and Reclaim read 256 rows at a time: with more rows than
/// a page, each sees every row once.
#[test]
fn paging_past_256() {
    const N: usize = 600;
    for_each("paging", |db| {
        let p = db.stores(|_| {});
        let prefix = p.table_prefix();
        let m = add(&p.sql_store("seed"), b"shared").unwrap();
        let blob = db.strings(
            prefix,
            &format!(
                "SELECT blob_id AS v FROM {{p}}ref WHERE digest = '{}'",
                m.digest
            ),
        );
        let blob = &blob[0];
        let digests: Vec<String> = (0..N)
            .map(|i| Digest::from_bytes(format!("blob {i}").as_bytes()).into_string())
            .collect();
        let insert = |rows: Vec<String>| {
            db.exec(
                prefix,
                &format!(
                    "INSERT INTO {{p}}ref (ns, digest, blob_id, size, labels, added) VALUES {}",
                    rows.join(", ")
                ),
            )
        };
        // Spread over 300 namespaces.
        insert(
            digests
                .iter()
                .enumerate()
                .map(|(i, d)| format!("('ns-{}', '{d}', '{blob}', 6, NULL, {i})", i % 300))
                .collect(),
        );
        // In one namespace, and one digest not as Go writes it, which is not a
        // blob.
        let mut many: Vec<String> = digests
            .iter()
            .enumerate()
            .map(|(i, d)| format!("('many', '{d}', '{blob}', 6, NULL, {i})"))
            .collect();
        many.push(format!(
            "('many', '{}', '{blob}', 6, NULL, 0)",
            m.digest.as_str().to_uppercase()
        ));
        insert(many);

        let s = p.sql_store("many");
        let mut walk = s.walk();
        let mut seen = Vec::new();
        while let Some(info) = next(&mut walk) {
            let mut info = info.unwrap();
            assert_eq!(block_on(info.size()).unwrap(), 6);
            seen.push(info.digest().as_str().to_owned());
        }
        drop(walk);
        seen.sort();
        let mut want = digests.clone();
        want.sort();
        assert_eq!(seen, want, "walk");

        let mut ns = p.namespaces();
        let mut ids = Vec::new();
        while let Some(id) = next(&mut ns) {
            ids.push(id.unwrap());
        }
        drop(ns);
        assert_eq!(ids.len(), 302, "namespaces");
        ids.sort();
        ids.dedup();
        assert_eq!(ids.len(), 302, "a namespace twice");

        // More unreferenced blobs than a page, all old.
        let old = nanos_ago(Duration::from_secs(3600));
        let blobs: Vec<String> = (0..N)
            .map(|i| format!("('x{i:04}', NULL, 0, 4, {old})"))
            .collect();
        db.exec(
            prefix,
            &format!(
                "INSERT INTO {{p}}blob (id, digest, size, chunk_size, touched) VALUES {}",
                blobs.join(", ")
            ),
        );
        assert_eq!(block_on(p.reclaim(Duration::from_secs(60))).unwrap(), N);
        assert_eq!(db.count(prefix, "blob", ""), 1);
    });
}

/// A pool link takes a blob no store references until a reclaim takes it,
/// checks a size it is given, and touches the blob as an add does.
#[test]
fn link_pool_until_reclaimed() {
    for_each("link_pool", |db| {
        let p = db.stores(|_| {});
        let prefix = p.table_prefix();
        let m = add(&p.sql_store("a"), b"pooled").unwrap();
        block_on(p.sql_store("a").erase(&m.digest)).unwrap();
        let b = p.sql_store("b");
        assert!(matches!(
            block_on(b.link_pool(&m.digest, Some(7), Labels::new())),
            Err(Error::DigestMismatch)
        ));
        let blob = format!("digest = '{}'", m.digest);
        db.exec(
            prefix,
            &format!("UPDATE {{p}}blob SET touched = 0 WHERE {blob}"),
        );
        let labels: Labels = [("Pooled", ["yes"])].into_iter().collect();
        let linked = block_on(b.link_pool(&m.digest, Some(6), labels.clone())).unwrap();
        assert_eq!((linked.size, &linked.labels), (6, &labels));
        assert_eq!(
            db.count(prefix, "blob", &format!("{blob} AND touched > 0")),
            1,
            "a pool link did not touch the blob"
        );
        assert!(matches!(
            block_on(b.link_pool(&m.digest, None, Labels::new())),
            Err(Error::AlreadyExists(_))
        ));
        block_on(b.erase(&m.digest)).unwrap();
        std::thread::sleep(Duration::from_millis(20));
        assert_eq!(block_on(p.reclaim(Duration::from_millis(10))).unwrap(), 1);
        assert!(matches!(
            block_on(p.sql_store("c").link_pool(&m.digest, None, Labels::new())),
            Err(Error::NotExist)
        ));
    });
}

/// A dropped add removes what it staged, off the caller's thread.
#[test]
fn dropped_add_leaves_no_rows() {
    struct Endless;
    impl AsyncRead for Endless {
        fn poll_read(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            buf: &mut [u8],
        ) -> Poll<io::Result<usize>> {
            buf.fill(1);
            Poll::Ready(Ok(buf.len()))
        }
    }
    let db = Backend::Sqlite.db("dropped_add");
    let p = db.stores(|c| c.chunk_size = 4);
    let prefix = p.table_prefix();
    let s = p.sql_store("a");
    let mut reader = Endless;
    let mut add = s.add(AddMeta::default(), &mut reader);
    let deadline = Instant::now() + Duration::from_secs(30);
    block_on(poll_fn(|cx| {
        let _ = add.as_mut().poll(cx);
        if db.count(prefix, "chunk", "") >= 3 || Instant::now() > deadline {
            Poll::Ready(())
        } else {
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }));
    drop(add);
    while db.count(prefix, "blob", "") > 0 || db.count(prefix, "chunk", "") > 0 {
        assert!(Instant::now() < deadline, "the dropped add's rows stay");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Counts the live connections of a connector: dropped with its connection.
struct LiveGuard(Arc<AtomicUsize>);

impl diesel::connection::Instrumentation for LiveGuard {
    fn on_connection_event(&mut self, _: diesel::connection::InstrumentationEvent<'_>) {}
}

impl Drop for LiveGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// How many connections a counting connector has live, and the most it had.
#[derive(Clone, Default)]
struct Live {
    now: Arc<AtomicUsize>,
    max: Arc<AtomicUsize>,
    /// While set, opening a connection waits for a message.
    gate: Arc<Mutex<Option<mpsc::Receiver<()>>>>,
    /// How many opens have reached the gate.
    at_gate: Arc<AtomicUsize>,
}

/// A pool on a fresh SQLite file whose connector counts live connections,
/// with `max_open`.
fn bounded(max_open: usize, live: &Live) -> (common::TempRoot, SqlStores) {
    use diesel::Connection;
    use diesel::connection::SimpleConnection;
    let tmp = common::TempRoot::new("sql-bounded");
    let path = tmp.sub("flob.db").to_str().unwrap().to_owned();
    let live = live.clone();
    let mut cfg = flob::SqlConfig::new(move || {
        if let Some(gate) = &*live.gate.lock().unwrap() {
            live.at_gate.fetch_add(1, Ordering::SeqCst);
            gate.recv().unwrap();
        }
        let mut c = diesel::SqliteConnection::establish(&path)?;
        // No sync per commit: these tests count connections, and the disk
        // they would keep busy is the other tests' too.
        c.batch_execute(
            "PRAGMA busy_timeout = 10000; PRAGMA journal_mode = WAL; PRAGMA synchronous = OFF;",
        )
        .map_err(diesel::ConnectionError::CouldntSetupConfiguration)?;
        let n = live.now.fetch_add(1, Ordering::SeqCst) + 1;
        live.max.fetch_max(n, Ordering::SeqCst);
        c.set_instrumentation(LiveGuard(live.now.clone()));
        Ok(flob::SqlConnection::Sqlite(c))
    });
    cfg.max_open = Some(max_open);
    (tmp, SqlStores::new(cfg).unwrap())
}

/// Runs `f` on a thread, failing if it takes longer than a minute: a pool that
/// lost a slot would wait forever.
fn within_a_minute<T: Send + 'static>(what: &str, f: impl FnOnce() -> T + Send + 'static) -> T {
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let _ = tx.send(f());
    });
    rx.recv_timeout(Duration::from_secs(60))
        .unwrap_or_else(|_| panic!("{what}: did not finish; the pool lost a slot"))
}

/// Concurrent adds, reads, walks and stats from more threads than the bound:
/// all complete, and no more connections than the bound are ever live.
fn hammer(p: &SqlStores, threads: usize) {
    std::thread::scope(|scope| {
        for t in 0..threads {
            scope.spawn(move || {
                let s = p.sql_store(&format!("t{t}"));
                for i in 0..3 {
                    let content = format!("blob {t} {i}");
                    let m = add(&s, content.as_bytes()).unwrap();
                    assert_eq!(read(&s, &m.digest).unwrap(), content.as_bytes());
                    block_on(s.stat(&m.digest)).unwrap();
                }
                let mut walk = s.walk();
                let mut n = 0;
                while let Some(info) = next(&mut walk) {
                    info.unwrap();
                    n += 1;
                }
                assert_eq!(n, 3);
            });
        }
    });
}

/// `max_open` bounds the connections open at once; past it, operations wait
/// and complete.
#[test]
fn max_open_bounds_connections() {
    let live = Live::default();
    let (_tmp, p) = bounded(2, &live);
    block_on(p.init()).unwrap();
    let p2 = p.clone();
    within_a_minute("8 threads on 2 connections", move || hammer(&p2, 8));
    let max = live.max.load(Ordering::SeqCst);
    assert!(max <= 2, "{max} connections live at once");
    assert!(max >= 1);
    eprintln!("8 threads, at most {max} connections live");
}

/// A future dropped while it waits for a connection takes none with it.
#[test]
fn max_open_cancelled_waiter_takes_nothing() {
    let live = Live::default();
    let (_tmp, p) = bounded(1, &live);
    // Init takes the one slot and waits in the connector.
    let (open, gate) = mpsc::channel();
    *live.gate.lock().unwrap() = Some(gate);
    let p2 = p.clone();
    let holder = std::thread::spawn(move || block_on(p2.init()));
    while live.at_gate.load(Ordering::SeqCst) == 0 {
        std::thread::sleep(Duration::from_millis(5));
    }
    // Waiters, polled until they wait, then dropped.
    let waker = std::task::Waker::noop();
    let mut cx = Context::from_waker(waker);
    let s = p.sql_store("a");
    let d = Digest::from_bytes(b"none");
    for _ in 0..5 {
        let mut waiting = s.stat(&d);
        assert!(waiting.as_mut().poll(&mut cx).is_pending());
        drop(waiting);
    }
    open.send(()).unwrap();
    holder.join().unwrap().unwrap();
    *live.gate.lock().unwrap() = None;
    // The bound still admits its one connection, over and over.
    let p2 = p.clone();
    within_a_minute("after dropped waiters", move || hammer(&p2, 3));
    assert!(live.max.load(Ordering::SeqCst) <= 1);
}

/// A connection closed after a database error gives its slot back.
#[test]
fn max_open_slot_comes_back_after_a_database_error() {
    let live = Live::default();
    let (_tmp, p) = bounded(2, &live);
    // No tables: every stat fails in the database, and closes its connection.
    let d = Digest::from_bytes(b"none");
    for _ in 0..6 {
        match block_on(p.sql_store("a").stat(&d)) {
            Err(Error::Other(_)) => {}
            other => panic!("stat without tables = {other:?}"),
        }
    }
    assert_eq!(
        live.now.load(Ordering::SeqCst),
        0,
        "a failed connection stays"
    );
    let p2 = p.clone();
    within_a_minute("after database errors", move || {
        block_on(p2.init()).unwrap();
        hammer(&p2, 4);
    });
    assert!(live.max.load(Ordering::SeqCst) <= 2);
}
