//! The file system backend's own behavior: Go's `os_test.go` and the OS case
//! of `reclaim_test.go`, ported, and what the layout must look like on disk.
#![cfg(unix)]

mod common;

use std::fs::{self, File, FileTimes};
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::Path;
use std::time::{Duration, SystemTime};

use common::{TempRoot, entry_path, nlink, share_path};
use flob::{
    AddMeta, Digest, Error, FsStore, FsStores, Labels, Linker, Namespacer, Reclaimer, Store, Walker,
};
use futures_executor::block_on;

const DATA: &[u8] = b"Royale with Cheese";

fn add(s: &dyn Store, content: &[u8]) -> flob::Result<flob::Meta> {
    block_on(s.add(AddMeta::default(), &mut &content[..]))
}

fn add_labeled(s: &dyn Store, l: Labels, content: &[u8]) -> flob::Result<flob::Meta> {
    block_on(s.add(
        AddMeta {
            labels: l,
            ..AddMeta::default()
        },
        &mut &content[..],
    ))
}

fn read(s: &dyn Store, d: &Digest) -> flob::Result<Vec<u8>> {
    use flob::AsyncRead;
    block_on(async {
        let (mut r, _) = s.open(d).await?;
        let mut out = Vec::new();
        let mut buf = [0u8; 4096];
        loop {
            let n = core::future::poll_fn(|cx| core::pin::Pin::new(&mut r).poll_read(cx, &mut buf))
                .await?;
            if n == 0 {
                return Ok(out);
            }
            out.extend_from_slice(&buf[..n]);
        }
    })
}

fn next<S: flob::Stream + Unpin + ?Sized>(s: &mut S) -> Option<S::Item> {
    block_on(core::future::poll_fn(|cx| {
        core::pin::Pin::new(&mut *s).poll_next(cx)
    }))
}

fn stage_entries(root: &Path) -> Vec<String> {
    fs::read_dir(root.join("stage"))
        .map(|rd| {
            rd.map(|e| e.unwrap().file_name().into_string().unwrap())
                .collect()
        })
        .unwrap_or_default()
}

fn age(p: &Path, by: Duration) {
    let t = SystemTime::now() - by;
    File::open(p)
        .unwrap()
        .set_times(FileTimes::new().set_accessed(t).set_modified(t))
        .unwrap();
}

/// Go's `TestOsStore` link-count cases: the pool's link plus one per entry,
/// and the pool's link goes with the last entry.
#[test]
fn link_counts() {
    let tmp = TempRoot::new("nlink");
    let stores = FsStores::new(tmp.path());
    let (s1, s2) = (stores.fs_store("store1"), stores.fs_store("store2"));

    let m = add(&s1, DATA).unwrap();
    let pb = share_path(tmp.path(), &m.digest);
    assert_eq!(nlink(&pb), 2, "single reference");
    block_on(s1.erase(&m.digest)).unwrap();
    assert!(!pb.exists(), "single-ref erase kept the pool's link");

    add(&s1, DATA).unwrap();
    add(&s2, DATA).unwrap();
    assert_eq!(nlink(&pb), 3, "two stores share one inode");
    block_on(s1.erase(&m.digest)).unwrap();
    assert_eq!(nlink(&pb), 2, "multi-ref erase");
    assert!(matches!(block_on(s1.stat(&m.digest)), Err(Error::NotExist)));
    block_on(s2.stat(&m.digest)).unwrap();
    block_on(s2.erase(&m.digest)).unwrap();
    assert!(!pb.exists(), "all refs erased kept the pool's link");
    assert!(stage_entries(tmp.path()).is_empty());
}

/// Go's "add recovers from a leftover repo directory" and "label existence
/// check matches stat and open": an entry with labels and no blob does not
/// exist, and an add replaces it.
#[test]
fn leftover_entry_without_a_blob() {
    let tmp = TempRoot::new("leftover");
    let s = FsStores::new(tmp.path()).fs_store("test");
    let d = Digest::from_bytes(DATA);
    let entry = entry_path(tmp.path(), "test", &d);
    fs::create_dir_all(&entry).unwrap();
    fs::write(entry.join("labels"), b"X-Foo: bar\r\n\r\n").unwrap();

    assert!(matches!(block_on(s.stat(&d)), Err(Error::NotExist)));
    assert!(matches!(
        block_on(s.open(&d)).map(|_| ()),
        Err(Error::NotExist)
    ));
    assert!(matches!(
        block_on(s.label(&d, Labels::from([("A", ["b"])]))),
        Err(Error::NotExist)
    ));
    let m = add(&s, DATA).unwrap();
    assert_eq!(m.digest, d);
    assert_eq!(read(&s, &d).unwrap(), DATA);
    block_on(s.label(&d, Labels::from([("A", ["b"])]))).unwrap();
}

/// Go's "concurrent add of same content across stores dedupes".
#[test]
fn concurrent_adds_across_stores_share_one_inode() {
    let tmp = TempRoot::new("dedupe");
    let stores = FsStores::new(tmp.path());
    const N: usize = 16;
    let digests: Vec<_> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..N)
            .map(|i| {
                let stores = &stores;
                scope.spawn(move || add(&stores.fs_store(&format!("store-{i}")), DATA).unwrap())
            })
            .collect();
        handles
            .into_iter()
            .map(|h| h.join().unwrap().digest)
            .collect()
    });
    assert!(digests.iter().all(|d| *d == digests[0]));
    assert_eq!(nlink(&share_path(tmp.path(), &digests[0])), N as u64 + 1);
    for i in 0..N {
        assert_eq!(
            read(&stores.fs_store(&format!("store-{i}")), &digests[0]).unwrap(),
            DATA
        );
    }
    // And the same content from many threads into one store: one entry.
    let s = stores.fs_store("one");
    let results: Vec<_> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..N).map(|_| scope.spawn(|| add(&s, DATA))).collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });
    assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
    assert!(
        results
            .iter()
            .all(|r| matches!(r, Ok(_) | Err(Error::AlreadyExists(_))))
    );
    assert_eq!(nlink(&share_path(tmp.path(), &digests[0])), N as u64 + 2);
    assert!(stage_entries(tmp.path()).is_empty());
}

/// Go's "concurrent add and erase on the same repo always succeeds".
#[test]
fn concurrent_add_and_erase_always_succeed() {
    let tmp = TempRoot::new("churn");
    let s = FsStores::new(tmp.path()).fs_store("test");
    let d = Digest::from_bytes(DATA);
    std::thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| {
                for _ in 0..100 {
                    match add(&s, DATA) {
                        Ok(_) | Err(Error::AlreadyExists(_)) => {}
                        Err(e) => panic!("add under concurrency: {e}"),
                    }
                    block_on(s.erase(&d)).unwrap();
                }
            });
        }
    });
    match add(&s, DATA) {
        Ok(_) | Err(Error::AlreadyExists(_)) => {}
        Err(e) => panic!("final add: {e}"),
    }
    assert_eq!(read(&s, &d).unwrap(), DATA);
}

/// Go's `TestOsLinkSharesSourceInode`: a link shares the source's inode,
/// even when the pool's link is gone, and leaves nothing in `stage/`.
#[test]
fn link_shares_the_source_inode() {
    let tmp = TempRoot::new("link-inode");
    let stores = FsStores::new(tmp.path());
    let (source, target) = (stores.fs_store("source"), stores.fs_store("target"));
    let m = add_labeled(&source, Labels::from([("Owner", ["source"])]), b"content").unwrap();
    fs::remove_file(share_path(tmp.path(), &m.digest)).unwrap();
    block_on(target.link(&m.digest, &source)).unwrap();
    let a = fs::metadata(entry_path(tmp.path(), "source", &m.digest).join("blob")).unwrap();
    let b = fs::metadata(entry_path(tmp.path(), "target", &m.digest).join("blob")).unwrap();
    assert_eq!(
        (a.dev(), a.ino()),
        (b.dev(), b.ino()),
        "link copied the content"
    );
    block_on(source.erase(&m.digest)).unwrap();
    assert_eq!(read(&target, &m.digest).unwrap(), b"content");
    assert!(stage_entries(tmp.path()).is_empty());
}

/// Go's `TestOsLinkLabelsFailureLeavesNoDestination`.
#[test]
fn link_with_unreadable_labels_adds_nothing() {
    let tmp = TempRoot::new("link-labels");
    let stores = FsStores::new(tmp.path());
    let (source, target) = (stores.fs_store("source"), stores.fs_store("target"));
    let m = add(&source, b"content").unwrap();
    let labels = entry_path(tmp.path(), "source", &m.digest).join("labels");
    fs::remove_file(&labels).unwrap();
    fs::create_dir(&labels).unwrap();
    assert!(block_on(target.link(&m.digest, &source)).is_err());
    assert!(matches!(
        block_on(target.stat(&m.digest)),
        Err(Error::NotExist)
    ));
}

/// Go's `TestOsLinkSourceEraseRace`.
#[test]
fn link_races_source_erase() {
    let tmp = TempRoot::new("link-race");
    let stores = FsStores::new(tmp.path());
    let (source, target) = (stores.fs_store("source"), stores.fs_store("target"));
    for _ in 0..30 {
        let m = add(&source, b"content").unwrap();
        let (linked, erased) = std::thread::scope(|scope| {
            let l = scope.spawn(|| block_on(target.link(&m.digest, &source)));
            let e = scope.spawn(|| block_on(source.erase(&m.digest)));
            (l.join().unwrap(), e.join().unwrap())
        });
        erased.unwrap();
        match linked {
            Ok(_) => assert_eq!(read(&target, &m.digest).unwrap(), b"content"),
            Err(Error::NotExist) => {}
            Err(e) => panic!("link race: {e}"),
        }
        block_on(target.erase(&m.digest)).unwrap();
    }
}

/// A link from a pool at another root is refused, one at the same root by
/// another path is not.
#[test]
fn link_needs_the_same_root() {
    let tmp = TempRoot::new("link-root");
    let a = FsStores::new(tmp.sub("a"));
    let b = FsStores::new(tmp.sub("b"));
    let m = add(&a.fs_store("x"), b"content").unwrap();
    assert!(matches!(
        block_on(b.fs_store("y").link(&m.digest, &a.fs_store("x"))),
        Err(Error::IncompatibleStore)
    ));
    let same = FsStores::new(tmp.path().join("b/../a/."));
    block_on(same.fs_store("y").link(&m.digest, &a.fs_store("x"))).unwrap();
    assert_eq!(read(&a.fs_store("y"), &m.digest).unwrap(), b"content");
}

/// Go's `TestOsWalkSkipsMalformedAndSymlinkEntries`.
#[test]
fn walk_skips_malformed_and_symlinked_entries() {
    let tmp = TempRoot::new("walk-malformed");
    let stores = FsStores::new(tmp.path());
    let s = stores.fs_store("valid");
    let m = add(&s, b"content").unwrap();
    let repo = tmp.path().join("repos/valid");
    for bad in [
        repo.join("sha256/00/00/bad/blob"),
        repo.join(format!("unknown/00/00/{}/blob", "0".repeat(60))),
        repo.join(format!("sha256/000/0/{}/blob", "0".repeat(60))),
    ] {
        fs::create_dir_all(bad.parent().unwrap()).unwrap();
        fs::write(&bad, b"invalid").unwrap();
    }
    let orphan = entry_path(tmp.path(), "orphan", &m.digest).join("labels");
    fs::create_dir_all(orphan.parent().unwrap()).unwrap();
    fs::write(&orphan, b"").unwrap();
    std::os::unix::fs::symlink(&repo, tmp.path().join("repos/alias")).unwrap();
    let link = entry_path(tmp.path(), "symlink", &m.digest).join("blob");
    fs::create_dir_all(link.parent().unwrap()).unwrap();
    std::os::unix::fs::symlink(
        entry_path(tmp.path(), "valid", &m.digest).join("blob"),
        &link,
    )
    .unwrap();

    let mut walk = s.walk();
    let mut count = 0;
    while let Some(info) = next(&mut walk) {
        assert_eq!(info.unwrap().digest(), &m.digest);
        count += 1;
    }
    assert_eq!(count, 1);
    let mut ids = Vec::new();
    let mut ns = stores.namespaces();
    while let Some(id) = next(&mut ns) {
        ids.push(id.unwrap());
    }
    assert_eq!(ids, ["valid"]);
}

/// Go's `TestOsWalkDoesNotReadLabels`: a walk's labels are read when asked
/// for, fail as the file does, and are NotExist once the blob is erased.
#[test]
fn walk_does_not_read_labels() {
    let tmp = TempRoot::new("walk-labels");
    let s = FsStores::new(tmp.path()).fs_store("namespace");
    let m = add(&s, b"content").unwrap();
    let labels = entry_path(tmp.path(), "namespace", &m.digest).join("labels");
    fs::remove_file(&labels).unwrap();
    fs::create_dir(&labels).unwrap();
    let mut walk = s.walk();
    let mut info = next(&mut walk).unwrap().unwrap();
    assert!(next(&mut walk).is_none());
    assert_eq!(block_on(info.size()).unwrap(), 7);
    assert!(
        block_on(info.labels()).is_err(),
        "labels ignored a read failure"
    );
    block_on(s.erase(&m.digest)).unwrap();
    assert!(matches!(block_on(info.labels()), Err(Error::NotExist)));
}

/// Go's `TestOsReclaimTakesOnlyOrphans`, with the leftovers of killed
/// writers in `stage/`, which both sweep (Go's
/// `TestOsReclaimTakesWhatAKilledAddLeft`).
#[test]
fn reclaim_takes_only_old_orphans() {
    let tmp = TempRoot::new("reclaim");
    let stores = FsStores::new(tmp.path());
    let s = stores.fs_store("a");
    let orphan = add(&s, b"left behind by a crash").unwrap();
    let kept = add(&s, b"still in a store").unwrap();
    fs::remove_dir_all(entry_path(tmp.path(), "a", &orphan.digest)).unwrap();
    for d in [&orphan.digest, &kept.digest] {
        age(&share_path(tmp.path(), d), Duration::from_secs(7200));
    }
    let hour = Duration::from_secs(3600);
    assert_eq!(block_on(stores.reclaim(hour)).unwrap(), 1);
    assert!(!share_path(tmp.path(), &orphan.digest).exists());
    assert_eq!(read(&s, &kept.digest).unwrap(), b"still in a store");

    // One younger than the grace stays.
    let young = add(&s, b"just written").unwrap();
    fs::remove_dir_all(entry_path(tmp.path(), "a", &young.digest)).unwrap();
    assert_eq!(block_on(stores.reclaim(hour)).unwrap(), 0);
    assert!(share_path(tmp.path(), &young.digest).exists());

    // A writer killed after linking the pool leaves its staged directory,
    // whose link keeps the count at two. Old leftovers go first, then the
    // blob; young ones stay.
    let stage = tmp.path().join("stage");
    let staged = stage.join("12345");
    fs::create_dir(&staged).unwrap();
    fs::hard_link(share_path(tmp.path(), &young.digest), staged.join("blob")).unwrap();
    fs::write(staged.join("labels"), b"").unwrap();
    fs::write(stage.join("flob-1"), b"half a blob").unwrap();
    fs::write(stage.join("fresh"), b"being written").unwrap();
    age(
        &share_path(tmp.path(), &young.digest),
        Duration::from_secs(7200),
    );
    age(&staged.join("labels"), Duration::from_secs(7200));
    age(&staged, Duration::from_secs(7200));
    age(&stage.join("flob-1"), Duration::from_secs(7200));
    assert_eq!(nlink(&share_path(tmp.path(), &young.digest)), 2);
    assert_eq!(block_on(stores.reclaim(hour)).unwrap(), 1);
    assert!(!share_path(tmp.path(), &young.digest).exists());
    assert_eq!(stage_entries(tmp.path()), ["fresh"]);
}

/// A staged directory is judged by the newest time of itself and what is
/// directly in it, as Go judges it: Go's adopt stamps its staged directory
/// with the adoption time, which may be long past, just before it moves it;
/// and an add copying a blob into its staged directory does not touch the
/// directory's time. On a root Go shares, neither may be taken while it is
/// being written.
#[test]
fn reclaim_judges_a_staged_directory_by_what_is_in_it() {
    let tmp = TempRoot::new("reclaim-staged");
    let stores = FsStores::new(tmp.path());
    let hour = Duration::from_secs(3600);
    let stage = tmp.path().join("stage");
    fs::create_dir_all(&stage).unwrap();

    // Go's adopt, between its stamp and its rename: the directory and the
    // adopted file are old, the labels it has just written are not.
    let adopt = stage.join("adopt-1");
    fs::create_dir(&adopt).unwrap();
    fs::write(adopt.join("blob"), b"adopted").unwrap();
    fs::write(adopt.join("labels"), b"").unwrap();
    age(&adopt.join("blob"), Duration::from_secs(30 * 86400));
    age(&adopt, Duration::from_secs(30 * 86400));
    // Go's add, copying the blob into its staged directory.
    let copying = stage.join("12345");
    fs::create_dir(&copying).unwrap();
    fs::write(copying.join("labels"), b"").unwrap();
    age(&copying.join("labels"), Duration::from_secs(7200));
    fs::write(copying.join("blob"), b"being copied").unwrap();
    age(&copying, Duration::from_secs(7200));

    assert_eq!(block_on(stores.reclaim(hour)).unwrap(), 0);
    let mut left = stage_entries(tmp.path());
    left.sort();
    assert_eq!(
        left,
        ["12345", "adopt-1"],
        "a live writer's staged directory was taken"
    );

    // Once nothing in them has been touched for the grace, both go.
    for p in [adopt.join("labels"), copying.join("blob")] {
        age(&p, Duration::from_secs(7200));
    }
    assert_eq!(block_on(stores.reclaim(hour)).unwrap(), 0);
    assert!(stage_entries(tmp.path()).is_empty());
}

/// What is synced, and when (Go's `TestOsSyncsWhatItPublishes`): an add's
/// staged bytes and labels before anything names them, the staged directory
/// before it is moved, the directory that gains the entry after, and the
/// parent of each directory made on the way; a link's, a pool link's and a
/// label's labels and directories; and nothing without sync.
#[cfg(feature = "testkit")]
#[test]
fn syncs_what_it_publishes() {
    use std::path::PathBuf;
    use std::sync::{Arc, Mutex};

    type Seen = Arc<Mutex<Vec<(PathBuf, bool, bool)>>>;
    // One hook for the process: this is the only test that sets it, and it
    // keeps only what is under its own roots.
    let tmp = TempRoot::new("syncs");
    let root = tmp.path().to_owned();
    let d = Digest::from_bytes(DATA);
    let seen: Seen = Arc::default();
    {
        let (seen, root, d) = (seen.clone(), root.clone(), d.clone());
        FsStores::set_test_sync_hook(Some(Arc::new(move |p: &Path| {
            // Under root/<case>/: what was named at the time, in that case's
            // pool.
            let Some(case) = p.strip_prefix(&root).ok().and_then(|r| r.iter().next()) else {
                return;
            };
            let base = root.join(case);
            let shared = share_path(&base, &d).exists();
            // add and nosync publish in a; link and pool in b, beside a's.
            let ns = if case == "link" || case == "pool" {
                "b"
            } else {
                "a"
            };
            let entry = entry_path(&base, ns, &d).join("blob").exists();
            let rel = p.strip_prefix(&root).unwrap().to_owned();
            seen.lock().unwrap().push((rel, shared, entry));
        })));
    }
    let take = |seen: &Seen, case: &str| -> Vec<(String, bool, bool)> {
        let mut v = seen.lock().unwrap();
        let out = v
            .drain(..)
            .filter_map(|(p, s, e)| {
                let p = p.strip_prefix(case).ok()?.to_string_lossy().into_owned();
                Some((p, s, e))
            })
            .collect();
        out
    };
    let find = |v: &[(String, bool, bool)], f: &dyn Fn(&str) -> bool| {
        v.iter().find(|(p, _, _)| f(p)).cloned()
    };
    let in_stage = |name: &'static str| {
        move |p: &str| p.starts_with("stage/") && p.ends_with(&format!("/{name}"))
    };

    // add
    let s = FsStores::new(root.join("add")).fs_store("a");
    add_labeled(&s, Labels::from([("K", ["v"])]), DATA).unwrap();
    let v = take(&seen, "add");
    eprintln!("add synced {v:?}");
    let blob = find(&v, &|p| p.starts_with("stage/flob-")).expect("the temp blob was not synced");
    assert!(
        !blob.1 && !blob.2,
        "the blob was synced after it was named: {blob:?}"
    );
    let labels = find(&v, &in_stage("labels")).expect("the labels were not synced");
    assert!(
        !labels.2,
        "the labels were synced after the entry was published"
    );
    let staged = find(&v, &|p| {
        p.starts_with("stage/") && p.matches('/').count() == 1 && !p.starts_with("stage/flob-")
    })
    .expect("the staged directory was not synced");
    assert!(
        !staged.2,
        "the staged directory was synced after it was moved"
    );
    let entry = entry_path(Path::new(""), "a", &d);
    let parent = entry.parent().unwrap().to_string_lossy().into_owned();
    let after =
        find(&v, &|p| p == parent).expect("the directory that gained the entry was not synced");
    assert!(
        after.2,
        "the directory that gained the entry was synced before it gained it"
    );
    // Each directory the add made below the root, in the one that gained it.
    let mut dir = entry.parent().unwrap().parent().unwrap();
    loop {
        let want = dir.to_string_lossy().into_owned();
        assert!(
            v.iter().any(|(p, _, _)| *p == want),
            "{want:?} gained a directory and was not synced"
        );
        match dir.parent() {
            Some(p) if !p.as_os_str().is_empty() => dir = p,
            _ => break,
        }
    }
    assert!(
        v.iter().any(|(p, _, _)| p.is_empty()),
        "the root gained repos/ and was not synced"
    );

    // label
    s.label_blocking(&d);
    let v = take(&seen, "add");
    eprintln!("label synced {v:?}");
    assert!(
        find(&v, &|p| p.starts_with("stage/")).is_some(),
        "the labels were not synced before they were moved"
    );
    let entry_dir = entry.to_string_lossy().into_owned();
    assert!(
        find(&v, &|p| p == entry_dir).is_some(),
        "the entry that gained the labels was not synced"
    );

    // link and pool link
    let stores = FsStores::new(root.join("link"));
    add(&stores.fs_store("a"), DATA).unwrap();
    take(&seen, "link");
    let b = stores.fs_store("b");
    block_on(b.link(&d, &stores.fs_store("a"))).unwrap();
    let v = take(&seen, "link");
    eprintln!("link synced {v:?}");
    let parent_b = entry_path(Path::new(""), "b", &d)
        .parent()
        .unwrap()
        .to_string_lossy()
        .into_owned();
    assert!(
        find(&v, &in_stage("labels")).is_some(),
        "a link's labels were not synced"
    );
    let staged = find(&v, &|p| {
        p.starts_with("stage/link-") && p.matches('/').count() == 1
    })
    .expect("a link's staged directory was not synced");
    assert!(!staged.2);
    let after =
        find(&v, &|p| p == parent_b).expect("the directory that gained the link was not synced");
    assert!(after.2);
    assert!(
        v.iter().any(|(p, _, _)| p == "repos"),
        "repos/ gained b and was not synced"
    );

    let stores = FsStores::new(root.join("pool"));
    add(&stores.fs_store("a"), DATA).unwrap();
    take(&seen, "pool");
    block_on(flob::PoolLinker::link_pool(
        &stores.fs_store("b"),
        &d,
        None,
        Labels::default(),
    ))
    .unwrap();
    let v = take(&seen, "pool");
    eprintln!("pool link synced {v:?}");
    assert!(
        find(&v, &in_stage("labels")).is_some(),
        "a pool link's labels were not synced"
    );
    assert!(
        find(&v, &|p| p == parent_b).is_some_and(|x| x.2),
        "the directory that gained the pool link was not synced after"
    );

    // without sync
    let s = FsStores::new(root.join("nosync"))
        .without_sync()
        .fs_store("a");
    add(&s, DATA).unwrap();
    s.label_blocking(&d);
    let v = take(&seen, "nosync");
    FsStores::set_test_sync_hook(None);
    assert!(v.is_empty(), "synced without sync: {v:?}");
}

trait LabelBlocking {
    fn label_blocking(&self, d: &Digest);
}

impl LabelBlocking for FsStore {
    fn label_blocking(&self, d: &Digest) {
        block_on(self.label(d, Labels::from([("K", ["w"])]))).unwrap();
    }
}

/// Files and directories have Go's modes (before the umask): blobs and an
/// add's labels 0666, a label's labels 0600, entries 0700, other
/// directories 0755, lock files 0600 at `locks/<digest>`.
#[test]
fn modes_and_paths_are_go_s() {
    let tmp = TempRoot::new("modes");
    let s = FsStores::new(tmp.path()).fs_store("a");
    let m = add_labeled(&s, Labels::from([("K", ["v"])]), DATA).unwrap();
    let umask = {
        let probe = tmp.path().join("probe");
        fs::write(&probe, b"").unwrap();
        let mode = fs::metadata(&probe).unwrap().permissions().mode() & 0o777;
        fs::remove_file(&probe).unwrap();
        0o666 & !mode
    };
    let mode = |p: &Path| fs::metadata(p).unwrap().permissions().mode() & 0o777;
    let entry = entry_path(tmp.path(), "a", &m.digest);
    assert_eq!(mode(&entry.join("blob")), 0o666 & !umask);
    assert_eq!(mode(&share_path(tmp.path(), &m.digest)), 0o666 & !umask);
    assert_eq!(mode(&entry.join("labels")), 0o666 & !umask);
    assert_eq!(mode(&entry), 0o700 & !umask);
    assert_eq!(mode(entry.parent().unwrap()), 0o755 & !umask);
    assert_eq!(mode(&tmp.path().join("stage")), 0o755 & !umask);
    let lock = tmp.path().join("locks").join(m.digest.as_str());
    assert_eq!(mode(&lock), 0o600 & !umask);
    assert_eq!(fs::metadata(&lock).unwrap().len(), 0);
    block_on(s.label(&m.digest, Labels::from([("K", ["w"])]))).unwrap();
    assert_eq!(mode(&entry.join("labels")), 0o600 & !umask);
    assert_eq!(fs::read(entry.join("labels")).unwrap(), b"K: w\r\n");
    assert!(stage_entries(tmp.path()).is_empty());
}

/// An add dropped in the middle of reading leaves nothing visible, and its
/// temporary file goes.
#[test]
fn a_dropped_add_leaves_nothing() {
    use core::pin::Pin;
    use core::task::{Context, Poll};

    /// Gives one chunk, then never again.
    struct Stalls(bool);
    impl flob::AsyncRead for Stalls {
        fn poll_read(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
            buf: &mut [u8],
        ) -> Poll<std::io::Result<usize>> {
            if self.0 {
                return Poll::Pending;
            }
            self.0 = true;
            let n = buf.len().min(4096);
            buf[..n].fill(7);
            Poll::Ready(Ok(n))
        }
    }

    let tmp = TempRoot::new("dropped");
    let stores = FsStores::new(tmp.path());
    let s = stores.fs_store("a");
    let mut r = Stalls(false);
    {
        let mut fut = s.add(AddMeta::default(), &mut r);
        let waker = std::task::Waker::noop();
        let mut cx = Context::from_waker(waker);
        for _ in 0..1000 {
            assert!(fut.as_mut().poll(&mut cx).is_pending());
            if !stage_entries(tmp.path()).is_empty() {
                break;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(
            stage_entries(tmp.path()).len(),
            1,
            "the add began a temp file"
        );
    }
    for _ in 0..1000 {
        if stage_entries(tmp.path()).is_empty() {
            break;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    assert!(stage_entries(tmp.path()).is_empty(), "the temp file stayed");
    let mut ns = stores.namespaces();
    assert!(next(&mut ns).is_none());
}

/// A store's own type and accessors.
#[test]
fn accessors() {
    let tmp = TempRoot::new("accessors");
    let stores = FsStores::new(tmp.path());
    assert_eq!(stores.root(), tmp.path());
    let s: FsStore = stores.fs_store("a/b");
    assert_eq!(s.id(), "a/b");
    add(&s, DATA).unwrap();
    assert!(tmp.path().join("repos/~YS9i").is_dir());
}
