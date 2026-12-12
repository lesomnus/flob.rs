//! The file system backend: Go flob's `OsStores`, on the same directory layout,
//! so a Go process and a Rust process read and write one root, even at once.
//!
//! ```text
//! <root>/
//! ├─ share/<algo>/<xx>/<yy>/<rest>            the pool's link to each blob's inode
//! ├─ repos/<segment>/<algo>/<xx>/<yy>/<rest>/ one namespace's entry (0700)
//! │     ├─ blob                               a hard link to the same inode
//! │     └─ labels                             `http.Header.Write` form
//! ├─ locks/<algo>:<hex>                       per-digest flock(2) files (0600)
//! └─ stage/                                   temporary files and directories
//! ```
//!
//! `<xx>`, `<yy>` and `<rest>` are the hex of the digest cut after two and four
//! characters, `<segment>` is [`crate::namespace_segment`] of the namespace ID.
//! A blob's inode link count is its reference count: the pool's link plus one
//! per entry.

mod labels;
mod reader;
mod sys;
mod walk;

use std::fs::{self, File};
use std::io::{ErrorKind, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use crate::io::read;
use crate::{
    AddMeta, Algorithm, BlobReader, BoxFuture, BoxStream, Digest, Error, Info, Labels, Linker,
    Meta, Namespacer, PoolLinker, ReclaimError, Reclaimer, Result, Source, Store, Stores,
    SystemTime, Walker, innermost, loader,
};

use sys::{Lock, ctx};
use walk::{BATCH, Batched, BlobWalk};

/// How much of an added blob is held in memory at once, between the reader
/// and the file.
const CHUNK: usize = 1024 * 1024;

const BLOB: &str = "blob";
const LABELS: &str = "labels";

/// A pool on a file system (Go's `OsStores`): the layout Go flob's OS backend
/// reads and writes, on Unix.
///
/// Its stores keep one inode per blob, hard-linked from the pool's `share/`
/// and from every namespace's entry, so the link count is the reference
/// count. An add is staged under `stage/` and published by one rename, under
/// a per-digest lock it shares with Go processes on the same root. Blocking
/// file I/O runs on the [`blocking`] crate's thread pool, so any executor
/// drives it.
///
/// It implements [`Namespacer`] and [`Reclaimer`]; its stores implement
/// [`Linker`], [`PoolLinker`] and [`Walker`]. Making one does no I/O; the
/// directories are made as they are needed. A clone is the same pool.
#[derive(Clone, Debug)]
pub struct FsStores {
    root: Arc<PathBuf>,
    sync: bool,
}

/// One namespace of an [`FsStores`] (Go's `OsStore`).
#[derive(Clone, Debug)]
pub struct FsStore {
    root: Arc<PathBuf>,
    id: String,
    repo: PathBuf,
    sync: bool,
}

/// Runs `f` on the blocking pool.
async fn run<T: Send + 'static>(f: impl FnOnce() -> Result<T> + Send + 'static) -> Result<T> {
    blocking::unblock(f).await
}

/// `<base>/<algo>/<xx>/<yy>/<rest>`.
fn digest_path(base: &Path, d: &Digest) -> PathBuf {
    let v = d.encoded();
    base.join(d.algorithm().as_str())
        .join(&v[0..2])
        .join(&v[2..4])
        .join(&v[4..])
}

fn share_path(root: &Path, d: &Digest) -> PathBuf {
    digest_path(&root.join("share"), d)
}

fn lock_path(root: &Path, d: &Digest) -> PathBuf {
    root.join("locks").join(d.as_str())
}

fn ensure_stage(root: &Path) -> Result<PathBuf> {
    let p = root.join("stage");
    // Not synced: nothing in stage/ is published.
    sys::mkdir_all(&p, false).map_err(ctx("mkdir stage"))?;
    Ok(p)
}

fn lock(root: &Path, d: &Digest) -> Result<Lock> {
    Lock::acquire(&lock_path(root, d)).map_err(ctx("lock"))
}

/// Go's `checkDup`: [`Error::AlreadyExists`] when `entry` holds a blob.
fn check_dup(entry: &Path, d: &Digest) -> Result<()> {
    if sys::exists(&entry.join(BLOB)).map_err(ctx("stat"))? {
        return Err(Error::AlreadyExists(d.clone()));
    }
    Ok(())
}

fn read_labels(p: &Path) -> Result<Labels> {
    let data = match fs::read(p) {
        Ok(data) => data,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Labels::new()),
        Err(e) => return Err(ctx("open labels")(e)),
    };
    labels::decode(&data).map_err(|e| Error::other(format!("read labels: {e}")))
}

/// The time an entry was published or last labelled: its directory's
/// modification time, as Go reads it.
fn entry_added(entry: &Path) -> Result<Option<SystemTime>> {
    match fs::metadata(entry) {
        Ok(m) => Ok(Some(m.modified().map_err(ctx("stat entry"))?)),
        Err(e) if e.kind() == ErrorKind::NotFound => Err(Error::NotExist),
        Err(e) => Err(ctx("stat entry")(e)),
    }
}

fn blob_size(entry: &Path) -> Result<u64> {
    match fs::metadata(entry.join(BLOB)) {
        Ok(m) => Ok(m.len()),
        Err(e) if e.kind() == ErrorKind::NotFound => Err(Error::NotExist),
        Err(e) => Err(ctx("stat")(e)),
    }
}

/// The [`Info`] of the entry `entry` for `d`. `size` is known to stat and
/// open, and loaded for a walk. A walk's labels are of the blob as it is when
/// they are asked for, so they are [`Error::NotExist`] once it is erased, as
/// Go's walk answers; stat's and open's read the labels file only.
fn entry_info(d: Digest, entry: PathBuf, size: Option<u64>) -> Info {
    let for_added = entry.clone();
    let added = loader(move || {
        let entry = for_added.clone();
        run(move || entry_added(&entry))
    });
    let for_labels = entry.clone();
    let walked = size.is_none();
    let labels = loader(move || {
        let entry = for_labels.clone();
        run(move || {
            if walked {
                blob_size(&entry)?;
            }
            read_labels(&entry.join(LABELS))
        })
    });
    let size = match size {
        Some(size) => loader(move || async move { Ok(size) }),
        None => loader(move || {
            let entry = entry.clone();
            run(move || blob_size(&entry))
        }),
    };
    Info::lazy(d, size, Some(added), Some(labels))
}

impl FsStores {
    /// The pool at `root`. Nothing is read or made until a store is used.
    pub fn new(root: impl Into<PathBuf>) -> FsStores {
        FsStores {
            root: Arc::new(root.into()),
            sync: true,
        }
    }

    /// The pool on the same root, not syncing what it writes (Go's
    /// `OsStores.WithoutSync`). By default an add, a link, a pool link or a
    /// label syncs the bytes and labels it stages before naming them, and
    /// each directory that gains a name, so that what it published outlives
    /// a power loss; that is several syncs per call, most of the time of an
    /// add of a small blob. Without them a crash of the machine (not of the
    /// process) may lose what was published shortly before, or leave an
    /// entry whose blob is not whole: for a cache that can fetch again, or a
    /// root on a file system not kept across a reboot.
    pub fn without_sync(mut self) -> FsStores {
        self.sync = false;
        self
    }

    /// For tests: `hook` is called with the path of each file or directory
    /// about to be synced, by every pool of this process, until it is
    /// replaced. `None` removes it.
    #[cfg(feature = "testkit")]
    pub fn set_test_sync_hook(hook: Option<std::sync::Arc<dyn Fn(&Path) + Send + Sync>>) {
        *sys::SYNC_HOOK.lock().unwrap_or_else(|e| e.into_inner()) = hook;
    }

    /// The directory the pool is in.
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// The store of the namespace `id`, as its own type.
    pub fn fs_store(&self, id: &str) -> FsStore {
        FsStore {
            root: self.root.clone(),
            id: id.to_owned(),
            repo: self.root.join("repos").join(&*crate::namespace_segment(id)),
            sync: self.sync,
        }
    }
}

impl Stores for FsStores {
    fn store(&self, id: &str) -> Arc<dyn Store> {
        Arc::new(self.fs_store(id))
    }
    fn namespacer(&self) -> Option<&dyn Namespacer> {
        Some(self)
    }
    fn reclaimer(&self) -> Option<&dyn Reclaimer> {
        Some(self)
    }
}

impl FsStore {
    /// The namespace ID of this store.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// The entry directory of `d` in this namespace.
    fn entry(&self, d: &Digest) -> PathBuf {
        digest_path(&self.repo, d)
    }
}

/// A file being written under `stage/`, removed unless it is handed on.
struct Temp {
    path: Option<PathBuf>,
    file: Option<File>,
}

impl Temp {
    async fn create(root: Arc<PathBuf>) -> Result<Temp> {
        let (path, file) = run(move || {
            let stage = ensure_stage(&root)?;
            // 0666 before the umask, as Go's `os.Create` makes the blob it
            // copies to: this file becomes the blob.
            sys::create_temp_file(&stage, "flob-", 0o666).map_err(ctx("create temp"))
        })
        .await?;
        Ok(Temp {
            path: Some(path),
            file: Some(file),
        })
    }

    /// Writes `buf[..n]`, and gives the buffer back.
    async fn write(&mut self, buf: Vec<u8>, n: usize) -> Result<Vec<u8>> {
        let mut file = self.file.take().expect("an open temp file");
        let (file, buf, res) = blocking::unblock(move || {
            let res = file.write_all(&buf[..n]);
            (file, buf, res)
        })
        .await;
        self.file = Some(file);
        res.map_err(ctx("write temp blob"))?;
        Ok(buf)
    }

    /// Removes the file now.
    async fn discard(mut self) {
        let (path, file) = (self.path.take(), self.file.take());
        blocking::unblock(move || {
            drop(file);
            if let Some(p) = path {
                let _ = sys::remove_file(&p);
            }
        })
        .await;
    }

    fn into_parts(mut self) -> (PathBuf, File) {
        (
            self.path.take().expect("a temp path"),
            self.file.take().expect("an open temp file"),
        )
    }
}

impl Drop for Temp {
    fn drop(&mut self) {
        // The add was dropped mid-write: remove the file off this thread.
        if let Some(p) = self.path.take() {
            let file = self.file.take();
            blocking::unblock(move || {
                drop(file);
                let _ = sys::remove_file(&p);
            })
            .detach();
        }
    }
}

/// Removes a staged directory unless it was moved into place.
struct StageDir(Option<PathBuf>);

impl StageDir {
    fn path(&self) -> &Path {
        self.0.as_deref().expect("a staged directory")
    }
    fn published(mut self) {
        self.0 = None;
    }
}

impl Drop for StageDir {
    fn drop(&mut self) {
        if let Some(p) = self.0.take() {
            let _ = sys::remove_all(&p);
        }
    }
}

/// Go's `publish`, for bytes already hashed to `d` in the temp file `temp`.
///
/// The bytes are synced before any name is given to them. Under `d`'s lock:
/// the entry is checked again; a staged directory gets the labels and the
/// blob -- a link to the pool's inode when the pool has one, the temp file
/// otherwise, which is then linked into the pool -- and is stamped and
/// renamed onto the entry. The directories the new names are in are synced.
fn publish(
    root: &Path,
    entry: &Path,
    d: &Digest,
    labels: &Labels,
    temp: PathBuf,
    mut file: File,
    sync: bool,
) -> Result<()> {
    let result = publish_temp(root, entry, d, labels, &temp, &mut file, sync);
    let _ = sys::remove_file(&temp);
    result
}

fn publish_temp(
    root: &Path,
    entry: &Path,
    d: &Digest,
    labels: &Labels,
    temp: &Path,
    file: &mut File,
    sync: bool,
) -> Result<()> {
    sys::sync_file(sync, file, temp).map_err(ctx("sync temp blob"))?;
    let _lock = lock(root, d)?;
    check_dup(entry, d)?;

    let stage_root = ensure_stage(root)?;
    let stage = StageDir(Some(
        sys::create_temp_dir(&stage_root, "").map_err(ctx("mkdir temp at stage"))?,
    ));
    sys::write_new(sync, &stage.path().join(LABELS), &labels::encode(labels))
        .map_err(ctx("write labels"))?;

    let staged = stage.path().join(BLOB);
    let share = share_path(root, d);
    match fs::metadata(&share) {
        Ok(_) => fs::hard_link(&share, &staged).map_err(ctx("link blob"))?,
        Err(e) if e.kind() == ErrorKind::NotFound => {
            if let Err(e) = fs::rename(temp, &staged) {
                if e.kind() != ErrorKind::NotFound {
                    return Err(ctx("stage blob")(e));
                }
                // A reclaim took the temp file's name after the grace
                // passed; the bytes are still the open file's.
                copy_into(file, &staged, sync).map_err(ctx("copy blob"))?;
            }
            let dir = share.parent().expect("a share path has a parent");
            sys::mkdir_all(dir, sync).map_err(ctx("mkdir blob dir"))?;
            fs::hard_link(&staged, &share).map_err(ctx("link blob to global path"))?;
            sys::sync_dir(sync, dir).map_err(ctx("sync blob dir"))?;
        }
        Err(e) => return Err(ctx("stat blob")(e)),
    }
    place(stage, entry, sync)
}

fn copy_into(file: &mut File, to: &Path, sync: bool) -> std::io::Result<()> {
    file.seek(SeekFrom::Start(0))?;
    let mut out = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(to)?;
    std::io::copy(file, &mut out)?;
    sys::sync_file(sync, &out, to)
}

/// Stamps the staged directory, syncs it, renames it onto `entry`, and syncs
/// the directory that now names it.
fn place(stage: StageDir, entry: &Path, sync: bool) -> Result<()> {
    let parent = entry.parent().expect("an entry has a parent");
    sys::mkdir_all(parent, sync).map_err(ctx("mkdir repo"))?;
    sys::stamp(stage.path()).map_err(ctx("stamp entry"))?;
    sys::sync_dir(sync, stage.path()).map_err(ctx("sync stage"))?;
    sys::move_stage_to_repo(stage.path(), entry).map_err(ctx("move from stage to repo"))?;
    stage.published();
    sys::sync_dir(sync, parent).map_err(ctx("sync repo"))?;
    Ok(())
}

/// Go's `tryCleanup`: removes the pool's link to `d` when it is the last
/// link, checking again under `d`'s lock.
fn try_cleanup(root: &Path, d: &Digest) -> std::io::Result<bool> {
    let share = share_path(root, d);
    if sys::nlink(&share)? > 1 {
        return Ok(false);
    }
    let _lock = Lock::acquire(&lock_path(root, d))?;
    if sys::nlink(&share)? > 1 {
        return Ok(false);
    }
    sys::remove_file(&share)?;
    Ok(true)
}

/// Writes `labels` to the open temp file `temp` and renames it onto the
/// entry's labels: Go's `Label`.
fn put_labels(
    entry: &Path,
    temp: &Path,
    mut file: File,
    labels: &Labels,
    sync: bool,
) -> Result<()> {
    file.write_all(&labels::encode(labels))
        .map_err(ctx("write labels"))?;
    sys::sync_file(sync, &file, temp).map_err(ctx("write labels"))?;
    drop(file);
    match fs::rename(temp, entry.join(LABELS)) {
        Ok(()) => {}
        Err(e) if e.kind() == ErrorKind::NotFound => return Err(Error::NotExist),
        Err(e) => return Err(ctx("move labels to repo")(e)),
    }
    sys::sync_dir(sync, entry).map_err(ctx("sync entry"))
}

impl Store for FsStore {
    fn add<'a>(&'a self, meta: AddMeta, reader: &'a mut dyn Source) -> BoxFuture<'a, Result<Meta>> {
        Box::pin(async move {
            let algorithm = match &meta.digest {
                Some(d) => {
                    // Found before reading, so the reader is left as it is.
                    let (entry, given) = (self.entry(d), d.clone());
                    run(move || check_dup(&entry, &given)).await?;
                    d.algorithm()
                }
                None => Algorithm::CANONICAL,
            };

            let mut temp = Temp::create(self.root.clone()).await?;
            let mut hasher = algorithm.hasher();
            let mut size = 0u64;
            let mut buf = vec![0u8; CHUNK];
            let mut filled = 0;
            loop {
                let n = match read(reader, &mut buf[filled..]).await {
                    Ok(n) => n,
                    Err(e) => {
                        temp.discard().await;
                        return Err(Error::Io(e));
                    }
                };
                hasher.update(&buf[filled..filled + n]);
                filled += n;
                size += n as u64;
                if (n == 0 || filled == CHUNK) && filled > 0 {
                    buf = match temp.write(buf, filled).await {
                        Ok(buf) => buf,
                        Err(e) => {
                            temp.discard().await;
                            return Err(e);
                        }
                    };
                    filled = 0;
                }
                if n == 0 {
                    break;
                }
            }

            let d = hasher.finalize();
            let entry = self.entry(&d);
            match &meta.digest {
                Some(want) if *want != d => {
                    temp.discard().await;
                    return Err(Error::DigestMismatch);
                }
                Some(_) => {}
                None => {
                    let (entry, d) = (entry.clone(), d.clone());
                    if let Err(e) = run(move || check_dup(&entry, &d)).await {
                        temp.discard().await;
                        return Err(e);
                    }
                }
            }

            let (path, file) = temp.into_parts();
            let (root, labels, digest) = (self.root.clone(), meta.labels.clone(), d.clone());
            let sync = self.sync;
            run(move || publish(&root, &entry, &digest, &labels, path, file, sync)).await?;
            Ok(Meta {
                digest: d,
                size,
                labels: meta.labels,
            })
        })
    }

    fn stat<'a>(&'a self, digest: &'a Digest) -> BoxFuture<'a, Result<Info>> {
        Box::pin(async move {
            let entry = self.entry(digest);
            let at = entry.clone();
            let size = run(move || blob_size(&at)).await?;
            Ok(entry_info(digest.clone(), entry, Some(size)))
        })
    }

    fn open<'a>(
        &'a self,
        digest: &'a Digest,
    ) -> BoxFuture<'a, Result<(Box<dyn BlobReader>, Info)>> {
        Box::pin(async move {
            let entry = self.entry(digest);
            let path = entry.join(BLOB);
            let (file, size) = run(move || {
                let file = match File::open(&path) {
                    Ok(f) => f,
                    Err(e) if e.kind() == ErrorKind::NotFound => return Err(Error::NotExist),
                    Err(e) => return Err(ctx("open blob")(e)),
                };
                let size = file.metadata().map_err(ctx("stat blob"))?.len();
                Ok((file, size))
            })
            .await?;
            let reader = reader::FsReader::new(file, size);
            Ok((
                Box::new(reader) as Box<dyn BlobReader>,
                entry_info(digest.clone(), entry, Some(size)),
            ))
        })
    }

    fn label<'a>(&'a self, digest: &'a Digest, labels: Labels) -> BoxFuture<'a, Result<()>> {
        let (root, entry, sync) = (self.root.clone(), self.entry(digest), self.sync);
        Box::pin(run(move || {
            // Existence is the blob file's, as for stat and open. No lock:
            // the rename is atomic (Go's `Label`).
            if !sys::exists(&entry.join(BLOB)).map_err(ctx("stat"))? {
                return Err(Error::NotExist);
            }
            let stage = ensure_stage(&root)?;
            let (temp, file) =
                sys::create_temp_file(&stage, "", 0o600).map_err(ctx("create temp at stage"))?;
            let res = put_labels(&entry, &temp, file, &labels, sync);
            if res.is_err() {
                let _ = sys::remove_file(&temp);
            }
            res
        }))
    }

    fn erase<'a>(&'a self, digest: &'a Digest) -> BoxFuture<'a, Result<()>> {
        let (root, entry, d) = (self.root.clone(), self.entry(digest), digest.clone());
        Box::pin(run(move || {
            // No lock, as Go's `Erase`: see the README on the races it accepts.
            sys::remove_all(&entry).map_err(ctx("remove entry"))?;
            // Best effort: the entry is gone, so the erase succeeded.
            let _ = try_cleanup(&root, &d);
            Ok(())
        }))
    }

    fn linker(&self) -> Option<&dyn Linker> {
        Some(self)
    }
    fn pool_linker(&self) -> Option<&dyn PoolLinker> {
        Some(self)
    }
    fn walker(&self) -> Option<&dyn Walker> {
        Some(self)
    }
}

impl Linker for FsStore {
    /// Hard-links the source entry's blob into a new entry, under the
    /// digest's lock, with a copy of its labels: the bytes are neither read
    /// nor copied. The source must be a store of a pool at the same root, by
    /// absolute path.
    fn link<'a>(&'a self, digest: &'a Digest, from: &'a dyn Store) -> BoxFuture<'a, Result<Meta>> {
        Box::pin(async move {
            let source = innermost(from)
                .downcast_ref::<FsStore>()
                .ok_or(Error::IncompatibleStore)?;
            let (root, source_root) = (self.root.clone(), source.root.clone());
            let (source_entry, entry, d) =
                (source.entry(digest), self.entry(digest), digest.clone());
            let sync = self.sync;
            run(move || {
                let same = sys::abs_clean(&root).map_err(ctx("resolve destination root"))?
                    == sys::abs_clean(&source_root).map_err(ctx("resolve source root"))?;
                if !same {
                    return Err(Error::IncompatibleStore);
                }
                let _lock = lock(&root, &d)?;
                let size = blob_size(&source_entry)?;
                check_dup(&entry, &d)?;
                let labels = read_labels(&source_entry.join(LABELS))?;

                let stage_root = ensure_stage(&root)?;
                let stage = StageDir(Some(
                    sys::create_temp_dir(&stage_root, "link-").map_err(ctx("create link stage"))?,
                ));
                sys::write_new(sync, &stage.path().join(LABELS), &labels::encode(&labels))
                    .map_err(ctx("write labels"))?;
                // Pin the source inode before publishing: a concurrent erase
                // removes it first (NotExist) or leaves it alive here.
                match fs::hard_link(source_entry.join(BLOB), stage.path().join(BLOB)) {
                    Ok(()) => {}
                    Err(e) if e.kind() == ErrorKind::NotFound => return Err(Error::NotExist),
                    Err(e) => return Err(ctx("link source blob")(e)),
                }
                place(stage, &entry, sync)?;
                Ok(Meta {
                    digest: d,
                    size,
                    labels,
                })
            })
            .await
        })
    }
}

impl PoolLinker for FsStore {
    /// Hard-links the pool's link in `share/` into a new entry, under the
    /// digest's lock. `share/` holds a blob while some namespace links it,
    /// and after its last erase only when that erase could not remove it,
    /// until a reclaim does.
    fn link_pool<'a>(
        &'a self,
        digest: &'a Digest,
        size: Option<u64>,
        labels: Labels,
    ) -> BoxFuture<'a, Result<Meta>> {
        let (root, entry, d) = (self.root.clone(), self.entry(digest), digest.clone());
        let sync = self.sync;
        Box::pin(run(move || {
            let _lock = lock(&root, &d)?;
            check_dup(&entry, &d)?;
            let share = share_path(&root, &d);
            let m = match fs::symlink_metadata(&share) {
                Ok(m) => m,
                Err(e) if e.kind() == ErrorKind::NotFound => return Err(Error::NotExist),
                Err(e) => return Err(ctx("stat blob")(e)),
            };
            if !m.file_type().is_file() {
                return Err(Error::other(format!(
                    "blob {d} in the pool is not a regular file"
                )));
            }
            if size.is_some_and(|size| size != m.len()) {
                return Err(Error::DigestMismatch);
            }

            let stage_root = ensure_stage(&root)?;
            let stage = StageDir(Some(
                sys::create_temp_dir(&stage_root, "link-").map_err(ctx("create link stage"))?,
            ));
            sys::write_new(sync, &stage.path().join(LABELS), &labels::encode(&labels))
                .map_err(ctx("write labels"))?;
            match fs::hard_link(&share, stage.path().join(BLOB)) {
                Ok(()) => {}
                Err(e) if e.kind() == ErrorKind::NotFound => return Err(Error::NotExist),
                Err(e) => return Err(ctx("link pool blob")(e)),
            }
            place(stage, &entry, sync)?;
            Ok(Meta {
                digest: d,
                size: m.len(),
                labels,
            })
        }))
    }
}

/// A walk's state: the directories being read, and where entries are.
struct WalkState {
    walk: BlobWalk,
    repo: PathBuf,
}

fn walk_step(s: &mut WalkState, out: &mut Vec<Result<Info>>) -> bool {
    loop {
        match s.walk.next(BATCH) {
            None => return true,
            Some(Err(e)) => {
                out.push(Err(ctx("walk")(e)));
                return true;
            }
            // The budget ran out: hand back what there is.
            Some(Ok(None)) => return false,
            Some(Ok(Some(d))) => {
                let entry = digest_path(&s.repo, &d);
                out.push(Ok(entry_info(d, entry, None)));
                if out.len() >= BATCH {
                    return false;
                }
            }
        }
    }
}

impl Walker for FsStore {
    /// Reads directory entries only, without a stat per blob: size, added
    /// time and labels are read when asked for. Symlinks are neither followed
    /// nor taken.
    fn walk(&self) -> BoxStream<'_, Result<Info>> {
        let state = WalkState {
            walk: BlobWalk::new(self.repo.clone()),
            repo: self.repo.clone(),
        };
        Box::pin(Batched::new(state, walk_step))
    }
}

struct NamespacesState {
    repos: PathBuf,
    dir: Option<fs::ReadDir>,
    started: bool,
}

fn namespaces_step(s: &mut NamespacesState, out: &mut Vec<Result<String>>) -> bool {
    if !s.started {
        s.started = true;
        match fs::read_dir(&s.repos) {
            Ok(rd) => s.dir = Some(rd),
            Err(e) if e.kind() == ErrorKind::NotFound => return true,
            Err(e) => {
                out.push(Err(ctx("read repos")(e)));
                return true;
            }
        }
    }
    let Some(dir) = s.dir.as_mut() else {
        return true;
    };
    for _ in 0..BATCH {
        let entry = match dir.next() {
            None => return true,
            Some(Err(e)) => {
                out.push(Err(ctx("read repos")(e)));
                return true;
            }
            Some(Ok(entry)) => entry,
        };
        if !entry.file_type().is_ok_and(|t| t.is_dir()) {
            continue;
        }
        let Ok(segment) = entry.file_name().into_string() else {
            continue;
        };
        // The segment must be what the ID it names is stored under.
        let Ok(id) = crate::namespace_id(&segment) else {
            continue;
        };
        match BlobWalk::new(entry.path()).first() {
            Ok(None) => {}
            Ok(Some(_)) => {
                out.push(Ok(id));
                return false;
            }
            Err(e) => {
                out.push(Err(ctx("walk")(e)));
                return true;
            }
        }
    }
    false
}

impl Namespacer for FsStores {
    /// The directories under `repos/` whose name is the segment of an ID and
    /// that hold a blob as a walk finds one.
    fn namespaces(&self) -> BoxStream<'_, Result<String>> {
        let state = NamespacesState {
            repos: self.root.join("repos"),
            dir: None,
            started: false,
        };
        Box::pin(Batched::new(state, namespaces_step))
    }
}

/// Removes what sits in `stage/` untouched for longer than `grace`: what a
/// writer killed in the middle of an add, a link or a label left there, as
/// Go's `sweepStage` does. An entry's time is its modification time and, for a
/// directory, the newest of its own and those of what is directly in it:
/// writing a file in a directory does not touch the directory's time, and
/// Go's adopt stamps its staged directory with the adoption time, which may
/// be long past, just before it moves it.
fn sweep_stage(root: &Path, before: SystemTime) -> Result<()> {
    let rd = match fs::read_dir(root.join("stage")) {
        Ok(rd) => rd,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(ctx("read stage")(e)),
    };
    for entry in rd {
        let entry = match entry {
            Ok(entry) => entry,
            Err(e) if e.kind() == ErrorKind::NotFound => continue,
            Err(e) => return Err(ctx("read stage")(e)),
        };
        let m = match fs::symlink_metadata(entry.path()) {
            Ok(m) => m,
            Err(e) if e.kind() == ErrorKind::NotFound => continue,
            Err(e) => return Err(ctx("stat stage")(e)),
        };
        let touched = match touched(&entry.path(), &m) {
            Ok(t) => t,
            Err(e) if e.kind() == ErrorKind::NotFound => continue,
            Err(e) => return Err(ctx("stat stage")(e)),
        };
        if touched >= before {
            continue;
        }
        let res = if m.is_dir() {
            sys::remove_all(&entry.path())
        } else {
            sys::remove_file(&entry.path())
        };
        res.map_err(ctx("remove stage leftover"))?;
    }
    Ok(())
}

/// The newest modification time of `p` (whose metadata is `m`) and, when it
/// is a directory, of what is directly in it.
fn touched(p: &Path, m: &fs::Metadata) -> std::io::Result<std::time::SystemTime> {
    let mut t = m.modified()?;
    if m.is_dir() {
        for e in fs::read_dir(p)? {
            let m = match e.and_then(|e| e.metadata()) {
                Ok(m) => m,
                Err(e) if e.kind() == ErrorKind::NotFound => continue,
                Err(e) => return Err(e),
            };
            t = t.max(m.modified()?);
        }
    }
    Ok(t)
}

fn reclaim(root: &Path, grace: Duration) -> core::result::Result<usize, ReclaimError> {
    let before = SystemTime::now()
        .checked_sub(grace)
        .unwrap_or(SystemTime::UNIX_EPOCH);
    sweep_stage(root, before)?;
    let mut n = 0;
    let res = walk::share_files(root.join("share"), |d, path| {
        let modified = match fs::symlink_metadata(&path) {
            Ok(m) => m.modified().map_err(ctx("stat blob"))?,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(ctx("stat blob")(e)),
        };
        if modified >= before {
            return Ok(());
        }
        match try_cleanup(root, &d) {
            Ok(true) => n += 1,
            Ok(false) => {}
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => return Err(ctx("reclaim")(e)),
        }
        Ok(())
    });
    match res {
        Ok(()) => Ok(n),
        Err(error) => Err(ReclaimError { removed: n, error }),
    }
}

impl Reclaimer for FsStores {
    /// Removes a blob in `share/` that no namespace links any more -- what an
    /// erase interrupted before its cleanup, or an add that stopped after
    /// linking it, leaves -- once its bytes are older than `grace`, under its
    /// lock, as Go does. Before that, as Go does too, it removes what has sat in
    /// `stage/` untouched for longer than `grace`: a killed writer's files,
    /// whose link to a blob would otherwise keep the blob from ever being
    /// reclaimed.
    fn reclaim(&self, grace: Duration) -> BoxFuture<'_, Result<usize, ReclaimError>> {
        let root = self.root.clone();
        Box::pin(async move {
            if grace.is_zero() {
                return Err(ReclaimError {
                    removed: 0,
                    error: Error::NoGrace,
                });
            }
            blocking::unblock(move || reclaim(&root, grace)).await
        })
    }
}
