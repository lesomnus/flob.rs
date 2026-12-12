//! The OPFS backend: Go flob's `OpfsStores`, on the directory layout of its
//! `opfs.md`, in a browser's dedicated worker.

mod js;

use core::cell::{Cell, RefCell};
use core::future::{Future, poll_fn};
use core::pin::Pin;
use core::task::{Context, Poll, Waker};
use core::time::Duration;
use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::io::SeekFrom;
use std::rc::Rc;
use std::sync::Arc;

use futures_io::{AsyncRead, AsyncSeek};
use web_sys::FileSystemDirectoryHandle;

use crate::opfs_record::{self as record, BlobLine, RefLine};
use crate::{
    AddMeta, Algorithm, BlobReader, BoxFuture, BoxStream, Digest, Error, Hasher, Info, Labels,
    Linker, Meta, Namespacer, PoolLinker, ReclaimError, Reclaimer, Result, Source, Store, Stores,
    SystemTime, Walker, innermost, namespace_id, namespace_segment,
};
use js::{Dir, Handle, JsError, JsResult};

/// How many bytes an add reads from its source and writes at once (Go's
/// `opfsChunk`): the most of a blob it holds.
const CHUNK: usize = 1 << 20;

/// A pool in a directory of the browser's Origin Private File System (Go's
/// `OpfsStores`), for wasm32 code running in a **dedicated worker**: it
/// writes through synchronous access handles, which browsers offer only there.
/// Elsewhere (a page's main thread, a shared or service worker, Node) opening
/// it fails.
///
/// One opener holds the directory at a time, through an access handle on its
/// `LOCK` file, from opening until [`OpfsStores::close`] or until the pool and
/// everything opened from it are dropped. A second opener -- in this worker,
/// another worker or another tab of the origin, in Rust or Go -- gets
/// [`Error::InUse`]. The holder is the only writer, so erasing the last
/// reference to a blob removes its bytes at once, and [`Reclaimer::reclaim`]
/// has only what a terminated worker left to take. Opening sweeps that too.
///
/// A clone is the same pool. Its stores implement [`Linker`], [`PoolLinker`]
/// and [`Walker`]; the pool implements [`Namespacer`] and [`Reclaimer`]. It
/// does not presign: there is no URL to hand out.
#[derive(Clone)]
pub struct OpfsStores {
    pool: Rc<Pool>,
}

/// One namespace of an [`OpfsStores`] (Go's `OpfsStore`).
#[derive(Clone)]
pub struct OpfsStore {
    pool: Rc<Pool>,
    seg: String,
}

struct Pool {
    mutex: AsyncMutex,
    lock: RefCell<Option<Handle>>,
    st: RefCell<State>,
}

#[derive(Default)]
struct State {
    closed: bool,
    /// Directory handles by their path below the root, `""` the root: the
    /// store never removes a directory.
    dirs: HashMap<String, Dir>,
    /// Data files open for reading, by name, shared by their readers.
    data: HashMap<String, Rc<DataFile>>,
    /// Data files an add of this opener is writing.
    writing: HashSet<String>,
    /// Namespace segments under `refs/`.
    spaces: BTreeSet<String>,
}

/// A data file open for reading. An access handle is exclusive, so every
/// reader of the file shares this one; its reads are positional.
struct DataFile {
    h: RefCell<Option<Handle>>,
    readers: Cell<usize>,
    doomed: Cell<bool>,
}

fn closed() -> Error {
    Error::other("opfs: stores closed")
}

fn added_time(line: &RefLine) -> Option<SystemTime> {
    let (secs, nsec) = line.added_unix()?;
    if secs >= 0 {
        SystemTime::UNIX_EPOCH.checked_add(Duration::new(secs as u64, nsec))
    } else {
        SystemTime::UNIX_EPOCH
            .checked_sub(Duration::from_secs(secs.unsigned_abs()))?
            .checked_add(Duration::new(0, nsec))
    }
}

/// Now, as Go's `time.Now().UTC().Format(time.RFC3339Nano)` writes it on
/// js/wasm, whose clock is `Date.now()`'s milliseconds.
fn now() -> String {
    let ms = js::now_ms() as i64;
    record::format_rfc3339(
        ms.div_euclid(1000),
        (ms.rem_euclid(1000) * 1_000_000) as u32,
    )
}

/// The digest a file `<algo>/<name>` stands for, if it is in the form the
/// layout writes.
fn digest_of(algo: &str, name: &str) -> Option<Digest> {
    Digest::parse(&format!("{algo}:{name}")).ok()
}

fn absent<T>(r: JsResult<T>) -> JsResult<Option<T>> {
    match r {
        Ok(v) => Ok(Some(v)),
        // Not there, or a directory where a file is expected: opfs.md has a
        // reader ignore both.
        Err(e) if e.not_found() || e.name == "TypeMismatchError" => Ok(None),
        Err(e) => Err(e),
    }
}

impl OpfsStores {
    /// Opens the directory at `root`, a `/`-separated path below the origin's
    /// OPFS root (`navigator.storage.getDirectory()`; `""` is that root
    /// itself), creating it if it is missing, and takes it until
    /// [`OpfsStores::close`] (Go's `NewOpfsStores`).
    ///
    /// It sweeps what a terminated owner left (see the README). A worker that
    /// is terminated releases its hold a moment later, so an opener that
    /// follows one may see [`Error::InUse`] briefly and try again.
    pub async fn open(root: &str) -> Result<OpfsStores> {
        let mut dir = js::storage_root().await.map_err(Error::other)?;
        for name in root.split('/').filter(|n| !n.is_empty()) {
            dir = js::get_dir(&dir, name, true)
                .await
                .map_err(|e| Error::other(format!("opfs: {root:?}: {e}")))?;
        }
        OpfsStores::with_directory(dir).await
    }

    /// Opens a directory the caller already has a handle on, as
    /// [`OpfsStores::open`] does a path.
    pub async fn with_directory(dir: FileSystemDirectoryHandle) -> Result<OpfsStores> {
        js::check_worker().map_err(Error::other)?;
        let lock = async {
            let f = js::get_file(&dir, "LOCK", true).await?;
            Handle::open(&f).await
        }
        .await;
        let lock = match lock {
            Ok(h) => h,
            Err(e) if e.name == "NoModificationAllowedError" => return Err(Error::InUse),
            Err(e) => return Err(Error::other(format!("opfs: lock: {e}"))),
        };
        let mut st = State::default();
        st.dirs.insert(String::new(), dir);
        let pool = Rc::new(Pool {
            mutex: AsyncMutex::default(),
            lock: RefCell::new(Some(lock)),
            st: RefCell::new(st),
        });
        {
            let _g = pool.mutex.lock().await;
            for name in ["blob", "refs", "data"] {
                if let Err(e) = pool.dir(true, &[name]).await {
                    pool.close();
                    return Err(Error::other(e));
                }
            }
            if let Err(e) = pool.sweep().await {
                pool.close();
                return Err(e.error);
            }
        }
        Ok(OpfsStores { pool })
    }

    /// Releases the directory, and every blob still open for reading with it:
    /// those readers fail from now on, as does every operation of the pool.
    /// Dropping the pool, its stores and its readers releases it too.
    pub fn close(&self) {
        self.pool.close();
    }

    /// The store of the namespace `id`, as its own type.
    pub fn opfs_store(&self, id: &str) -> OpfsStore {
        OpfsStore {
            pool: self.pool.clone(),
            seg: namespace_segment(id).into_owned(),
        }
    }

    /// For the browser tests: `hook` is awaited at the named points of an
    /// operation, so a test can terminate the worker there.
    #[cfg(feature = "testkit")]
    #[doc(hidden)]
    pub fn set_test_hook(hook: Option<TestHook>) {
        HOOK.with(|h| *h.borrow_mut() = hook);
    }
}

/// A test hook: see `OpfsStores::set_test_hook`.
#[cfg(feature = "testkit")]
#[doc(hidden)]
pub type TestHook = Rc<dyn Fn(&'static str) -> Pin<Box<dyn Future<Output = ()>>>>;

#[cfg(feature = "testkit")]
thread_local! {
    static HOOK: RefCell<Option<TestHook>> = const { RefCell::new(None) };
}

/// The points: `data` once an add's bytes are flushed and verified, `record`
/// once its blob record is written and before its marker; `erase` once an
/// erase has removed its marker; `unrecord` once a blob record is removed and
/// before its data file; `sweep:markers` and `sweep:records` after those
/// steps of a sweep.
async fn hook(point: &'static str) {
    #[cfg(feature = "testkit")]
    {
        let h = HOOK.with(|h| h.borrow().clone());
        if let Some(h) = h {
            h(point).await;
        }
    }
    #[cfg(not(feature = "testkit"))]
    let _ = point;
}

impl Pool {
    fn close(&self) {
        let data = {
            let mut st = self.st.borrow_mut();
            if st.closed {
                return;
            }
            st.closed = true;
            core::mem::take(&mut st.data)
        };
        for d in data.values() {
            d.h.borrow_mut().take();
        }
        self.lock.borrow_mut().take();
    }

    fn is_closed(&self) -> bool {
        self.st.borrow().closed
    }

    /// Takes the pool's lock for one operation; every file but a blob's bytes
    /// is read and written under it.
    async fn lock_for(&self) -> Result<Guard<'_>> {
        let g = self.mutex.lock().await;
        if self.is_closed() {
            return Err(closed());
        }
        Ok(g)
    }

    /// The directory at `path` below the root, from the cache once known.
    async fn dir(&self, create: bool, path: &[&str]) -> JsResult<Dir> {
        let mut known = path.len();
        let mut d = loop {
            let key = path[..known].join("/");
            if let Some(d) = self.st.borrow().dirs.get(&key) {
                break d.clone();
            }
            known -= 1;
        };
        for (i, name) in path.iter().enumerate().skip(known) {
            d = js::get_dir(&d, name, create).await?;
            self.st
                .borrow_mut()
                .dirs
                .insert(path[..=i].join("/"), d.clone());
        }
        Ok(d)
    }

    async fn ref_dir(&self, seg: &str, algo: Algorithm, create: bool) -> JsResult<Dir> {
        let d = self.dir(create, &["refs", seg, &algo.to_string()]).await?;
        if create {
            self.st.borrow_mut().spaces.insert(seg.to_owned());
        }
        Ok(d)
    }

    async fn read_ref(&self, seg: &str, d: &Digest) -> JsResult<Option<RefLine>> {
        let Some(dir) = absent(self.ref_dir(seg, d.algorithm(), false).await)? else {
            return Ok(None);
        };
        let Some(content) = absent(js::read_file(&dir, d.encoded()).await)? else {
            return Ok(None);
        };
        Ok(record::last::<RefLine>(&content).1)
    }

    async fn read_blob(&self, d: &Digest) -> JsResult<Option<BlobLine>> {
        let algo = d.algorithm().to_string();
        let Some(dir) = absent(self.dir(false, &["blob", &algo]).await)? else {
            return Ok(None);
        };
        let Some(content) = absent(js::read_file(&dir, d.encoded()).await)? else {
            return Ok(None);
        };
        Ok(record::last::<BlobLine>(&content).1)
    }

    /// Writes a new reference marker, replacing an unfinished one.
    async fn write_ref(&self, seg: &str, d: &Digest, line: &RefLine) -> JsResult<()> {
        let dir = self.ref_dir(seg, d.algorithm(), true).await?;
        js::write_file(&dir, d.encoded(), &line.encode()).await
    }

    async fn write_blob(&self, d: &Digest, line: &BlobLine) -> JsResult<()> {
        let dir = self
            .dir(true, &["blob", &d.algorithm().to_string()])
            .await?;
        js::write_file(&dir, d.encoded(), &line.encode()).await
    }

    /// Removes the blob record of `d`, if any, without its bytes.
    async fn unrecord(&self, d: &Digest) {
        if let Ok(dir) = self.dir(false, &["blob", &d.algorithm().to_string()]).await {
            let _ = js::remove(&dir, d.encoded()).await;
        }
    }

    /// Whether any store has a marker for `d`, finished or not.
    async fn referenced(&self, d: &Digest) -> JsResult<bool> {
        let spaces: Vec<String> = self.st.borrow().spaces.iter().cloned().collect();
        for seg in spaces {
            let Some(dir) = absent(self.ref_dir(&seg, d.algorithm(), false).await)? else {
                continue;
            };
            if absent(js::get_file(&dir, d.encoded(), false).await)?.is_some() {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Removes `d`'s record and then its bytes: without the record, the bytes
    /// are no blob, whatever is left of them. Answers whether the record was
    /// a valid one, whose data file went with it.
    async fn drop_blob(&self, d: &Digest) -> JsResult<bool> {
        let b = self.read_blob(d).await?;
        let Some(dir) = absent(self.dir(false, &["blob", &d.algorithm().to_string()]).await)?
        else {
            return Ok(false);
        };
        js::remove(&dir, d.encoded()).await?;
        hook("unrecord").await;
        let Some(b) = b else {
            return Ok(false);
        };
        self.drop_data(&b.data).await?;
        Ok(true)
    }

    /// Removes a data file, or, while a reader has it open, has the last
    /// reader to close remove it.
    async fn drop_data(&self, name: &str) -> JsResult<()> {
        if let Some(d) = self.st.borrow().data.get(name) {
            d.doomed.set(true);
            return Ok(());
        }
        let dir = self.dir(false, &["data"]).await?;
        js::remove(&dir, name).await
    }

    async fn open_data(&self, name: &str) -> JsResult<Rc<DataFile>> {
        if let Some(d) = self.st.borrow().data.get(name) {
            d.readers.set(d.readers.get() + 1);
            return Ok(d.clone());
        }
        let dir = self.dir(false, &["data"]).await?;
        let file = js::get_file(&dir, name, false).await?;
        let h = Handle::open(&file).await?;
        let d = Rc::new(DataFile {
            h: RefCell::new(Some(h)),
            readers: Cell::new(1),
            doomed: Cell::new(false),
        });
        self.st.borrow_mut().data.insert(name.to_owned(), d.clone());
        Ok(d)
    }

    /// One reader of a data file is done; the last closes the handle, and
    /// removes the file if an erase or a sweep took its record meanwhile.
    fn close_data(self: &Rc<Pool>, name: &str, d: &Rc<DataFile>) {
        d.readers.set(d.readers.get().saturating_sub(1));
        if d.readers.get() > 0 {
            return;
        }
        {
            let mut st = self.st.borrow_mut();
            match st.data.get(name) {
                Some(cur) if Rc::ptr_eq(cur, d) => {
                    st.data.remove(name);
                }
                _ => return,
            }
        }
        d.h.borrow_mut().take();
        if d.doomed.get() && !self.is_closed() {
            let pool = self.clone();
            let name = name.to_owned();
            wasm_bindgen_futures::spawn_local(async move {
                let _g = pool.mutex.lock().await;
                if pool.is_closed() {
                    return;
                }
                if let Ok(dir) = pool.dir(false, &["data"]).await {
                    let _ = js::remove(&dir, &name).await;
                }
            });
        }
    }

    /// The digests that have a marker file in the namespace, by name.
    async fn markers(&self, seg: &str) -> JsResult<Vec<Digest>> {
        let Some(ns) = absent(self.dir(false, &["refs", seg]).await)? else {
            return Ok(Vec::new());
        };
        let mut ds = Vec::new();
        for algo in js::list(&ns).await? {
            if !algo.dir {
                continue;
            }
            let dir = self.dir(false, &["refs", seg, &algo.name]).await?;
            for f in js::list(&dir).await? {
                if f.dir {
                    continue;
                }
                if let Some(d) = digest_of(&algo.name, &f.name) {
                    ds.push(d);
                }
            }
        }
        Ok(ds)
    }

    async fn has_marker(&self, seg: &str) -> JsResult<bool> {
        for d in self.markers(seg).await? {
            if self.read_ref(seg, &d).await?.is_some() {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Removes, in this order: unfinished markers and markers whose blob has
    /// no record; records that are unfinished or that no marker references,
    /// each before its bytes; data files no record names, no add of this
    /// opener is writing and no reader has open. Answers how many data files
    /// went. Names the layout does not use are left alone. Runs under the
    /// lock.
    async fn sweep(&self) -> core::result::Result<usize, ReclaimError> {
        let mut n = 0;
        let fail = |n: usize| {
            move |e: JsError| ReclaimError {
                removed: n,
                error: Error::other(e),
            }
        };

        let mut pooled: HashMap<Digest, bool> = HashMap::new();
        let mut referenced: HashSet<Digest> = HashSet::new();
        let refs = self.dir(false, &["refs"]).await.map_err(fail(n))?;
        for seg in js::list(&refs).await.map_err(fail(n))? {
            if !seg.dir || namespace_id(&seg.name).is_err() {
                continue;
            }
            self.st.borrow_mut().spaces.insert(seg.name.clone());
            for d in self.markers(&seg.name).await.map_err(fail(n))? {
                let mut ok = self
                    .read_ref(&seg.name, &d)
                    .await
                    .map_err(fail(n))?
                    .is_some();
                if ok {
                    ok = match pooled.get(&d) {
                        Some(&ok) => ok,
                        None => {
                            let ok = self.read_blob(&d).await.map_err(fail(n))?.is_some();
                            pooled.insert(d.clone(), ok);
                            ok
                        }
                    };
                }
                if ok {
                    referenced.insert(d);
                    continue;
                }
                let dir = self
                    .ref_dir(&seg.name, d.algorithm(), false)
                    .await
                    .map_err(fail(n))?;
                js::remove(&dir, d.encoded()).await.map_err(fail(n))?;
            }
        }
        hook("sweep:markers").await;

        let mut keep: HashSet<String> = HashSet::new();
        let blobs = self.dir(false, &["blob"]).await.map_err(fail(n))?;
        for algo in js::list(&blobs).await.map_err(fail(n))? {
            if !algo.dir {
                continue;
            }
            let dir = self
                .dir(false, &["blob", &algo.name])
                .await
                .map_err(fail(n))?;
            for f in js::list(&dir).await.map_err(fail(n))? {
                let Some(d) = digest_of(&algo.name, &f.name) else {
                    continue;
                };
                if f.dir {
                    continue;
                }
                if referenced.contains(&d) {
                    if let Some(b) = self.read_blob(&d).await.map_err(fail(n))? {
                        keep.insert(b.data);
                        continue;
                    }
                }
                if self.drop_blob(&d).await.map_err(fail(n))? {
                    n += 1;
                }
            }
        }
        hook("sweep:records").await;

        let data = self.dir(false, &["data"]).await.map_err(fail(n))?;
        for f in js::list(&data).await.map_err(fail(n))? {
            if f.dir || !record::data_name(&f.name) || keep.contains(&f.name) {
                continue;
            }
            {
                let st = self.st.borrow();
                if st.writing.contains(&f.name) || st.data.contains_key(&f.name) {
                    continue;
                }
            }
            js::remove(&data, &f.name).await.map_err(fail(n))?;
            n += 1;
        }
        Ok(n)
    }
}

impl Drop for Pool {
    fn drop(&mut self) {
        self.close();
    }
}

impl Stores for OpfsStores {
    // The trait hands out `Arc`; on wasm32 nothing is `Send`, and nothing
    // needs to be.
    #[allow(clippy::arc_with_non_send_sync)]
    fn store(&self, id: &str) -> Arc<dyn Store> {
        Arc::new(self.opfs_store(id))
    }

    fn namespacer(&self) -> Option<&dyn Namespacer> {
        Some(self)
    }

    fn reclaimer(&self) -> Option<&dyn Reclaimer> {
        Some(self)
    }
}

/// What an add left on the way, for when its future is dropped: the data
/// file it is writing is forgotten, and removed unless a record may name it.
struct AddGuard {
    pool: Rc<Pool>,
    dir: Dir,
    name: String,
    phase: Phase,
}

#[derive(PartialEq, Eq)]
enum Phase {
    Writing,
    Publishing,
    Done,
}

impl AddGuard {
    /// Removes the data file, unless the pool was closed meanwhile.
    async fn discard(&mut self) {
        self.phase = Phase::Done;
        let _g = self.pool.mutex.lock().await;
        if !self.pool.is_closed() {
            let _ = js::remove(&self.dir, &self.name).await;
        }
    }
}

impl Drop for AddGuard {
    fn drop(&mut self) {
        self.pool.st.borrow_mut().writing.remove(&self.name);
        if self.phase == Phase::Writing && !self.pool.is_closed() {
            let (pool, dir, name) = (self.pool.clone(), self.dir.clone(), self.name.clone());
            wasm_bindgen_futures::spawn_local(async move {
                let _g = pool.mutex.lock().await;
                if !pool.is_closed() {
                    let _ = js::remove(&dir, &name).await;
                }
            });
        }
    }
}

/// Reads into `buf` until it is full or `r` ends.
async fn read_full(r: &mut dyn Source, buf: &mut [u8]) -> std::io::Result<usize> {
    let mut n = 0;
    while n < buf.len() {
        let m = crate::io::read(r, &mut buf[n..]).await?;
        if m == 0 {
            break;
        }
        n += m;
    }
    Ok(n)
}

/// Writes all of `r` to a new data file, chunk by chunk, hashing it, flushes
/// it, and answers its size (Go's `opfsWriteData`).
async fn write_data(dir: &Dir, name: &str, r: &mut dyn Source, h: &mut Hasher) -> Result<u64> {
    let file = js::get_file(dir, name, true).await.map_err(Error::other)?;
    let handle = Handle::open(&file).await.map_err(Error::other)?;
    let mut buf = vec![0u8; CHUNK];
    let mut off = 0u64;
    loop {
        let n = read_full(r, &mut buf).await?;
        if n > 0 {
            h.update(&buf[..n]);
            handle.write_at(&buf[..n], off).map_err(Error::other)?;
            off += n as u64;
        }
        if n < CHUNK {
            break;
        }
    }
    handle.flush().map_err(Error::other)?;
    Ok(off)
}

impl OpfsStore {
    async fn add_impl(&self, meta: AddMeta, r: &mut dyn Source) -> Result<Meta> {
        let algo = meta
            .digest
            .as_ref()
            .map_or(Algorithm::CANONICAL, Digest::algorithm);
        if let Some(d) = &meta.digest {
            let _g = self.pool.lock_for().await?;
            if self.pool.read_ref(&self.seg, d).await?.is_some() {
                return Err(Error::AlreadyExists(d.clone()));
            }
        }

        let name = js::random_name().map_err(Error::other)?;
        let dir = {
            let _g = self.pool.lock_for().await?;
            let dir = self.pool.dir(true, &["data"]).await?;
            self.pool.st.borrow_mut().writing.insert(name.clone());
            dir
        };
        let mut guard = AddGuard {
            pool: self.pool.clone(),
            dir: dir.clone(),
            name: name.clone(),
            phase: Phase::Writing,
        };

        // The bytes go to a file of their own name; until a record under the
        // digest names it, it is no blob.
        let mut hasher = algo.hasher();
        let size = match write_data(&dir, &name, r, &mut hasher).await {
            Ok(n) => n,
            Err(e) => {
                guard.discard().await;
                return Err(e);
            }
        };
        let digest = hasher.finalize();
        if meta.digest.as_ref().is_some_and(|want| *want != digest) {
            guard.discard().await;
            return Err(Error::DigestMismatch);
        }
        hook("data").await;

        let g = match self.pool.lock_for().await {
            Ok(g) => g,
            Err(e) => {
                guard.discard().await;
                return Err(e);
            }
        };
        guard.phase = Phase::Publishing;
        let res = self.publish(&digest, size, &meta.labels, &name).await;
        if !matches!(res, Ok(true)) {
            let _ = js::remove(&dir, &name).await;
        }
        guard.phase = Phase::Done;
        drop(g);
        res?;
        Ok(Meta {
            digest,
            size,
            labels: meta.labels,
        })
    }

    /// Makes the verified bytes in the data file `name` the blob `d`, unless
    /// the pool has it already, and references it from this store. Answers
    /// whether a record names the data file, which the caller removes
    /// otherwise.
    async fn publish(&self, d: &Digest, size: u64, labels: &Labels, name: &str) -> Result<bool> {
        if self.pool.read_ref(&self.seg, d).await?.is_some() {
            return Err(Error::AlreadyExists(d.clone()));
        }
        let pooled = self.pool.read_blob(d).await?.is_some();
        // On failure, the record goes before the caller removes the bytes it
        // may name; unreferenced, it would otherwise wait for a sweep.
        if !pooled {
            let line = BlobLine {
                size,
                data: name.to_owned(),
            };
            if let Err(e) = self.pool.write_blob(d, &line).await {
                self.pool.unrecord(d).await;
                return Err(Error::other(e));
            }
            hook("record").await;
        }
        let line = RefLine {
            added: now(),
            size,
            labels: labels.clone(),
        };
        if let Err(e) = self.pool.write_ref(&self.seg, d, &line).await {
            if !pooled {
                self.pool.unrecord(d).await;
            }
            return Err(Error::other(e));
        }
        Ok(!pooled)
    }

    async fn stat_impl(&self, d: &Digest) -> Result<Info> {
        let _g = self.pool.lock_for().await?;
        let r = self
            .pool
            .read_ref(&self.seg, d)
            .await?
            .ok_or(Error::NotExist)?;
        Ok(info(d, r))
    }

    async fn open_impl(&self, d: &Digest) -> Result<(Box<dyn BlobReader>, Info)> {
        let _g = self.pool.lock_for().await?;
        let r = self
            .pool
            .read_ref(&self.seg, d)
            .await?
            .ok_or(Error::NotExist)?;
        let b = self.pool.read_blob(d).await?.ok_or(Error::NotExist)?;
        let data = self.pool.open_data(&b.data).await?;
        let size = data.h.borrow().as_ref().map(Handle::size);
        let size = match size {
            Some(Ok(size)) => size,
            Some(Err(e)) => {
                self.pool.close_data(&b.data, &data);
                return Err(e.into());
            }
            None => {
                self.pool.close_data(&b.data, &data);
                return Err(closed());
            }
        };
        if size != b.size {
            self.pool.close_data(&b.data, &data);
            return Err(Error::other(format!(
                "opfs: blob {d}: {size} bytes where its record says {}",
                b.size
            )));
        }
        let reader = OpfsReader {
            pool: self.pool.clone(),
            name: b.data,
            data,
            size: b.size,
            off: 0,
        };
        let r = RefLine { size: b.size, ..r };
        Ok((Box::new(reader), info(d, r)))
    }

    async fn label_impl(&self, d: &Digest, labels: Labels) -> Result<()> {
        let _g = self.pool.lock_for().await?;
        let Some(dir) = absent(self.pool.ref_dir(&self.seg, d.algorithm(), false).await)? else {
            return Err(Error::NotExist);
        };
        let res = js::with_file(&dir, d.encoded(), false, |h| {
            let content = h.read_all()?;
            let (end, last) = record::last::<RefLine>(&content);
            let Some(prev) = last else {
                return Ok(false);
            };
            // Appended after the last complete line: cut short, it leaves
            // that line the last one.
            let line = RefLine {
                added: now(),
                size: prev.size,
                labels,
            };
            h.write_end(end as u64, &line.encode())?;
            Ok(true)
        })
        .await;
        match absent(res)? {
            Some(true) => Ok(()),
            _ => Err(Error::NotExist),
        }
    }

    async fn erase_impl(&self, d: &Digest) -> Result<()> {
        let _g = self.pool.lock_for().await?;
        let Some(dir) = absent(self.pool.ref_dir(&self.seg, d.algorithm(), false).await)? else {
            return Ok(());
        };
        if absent(js::get_file(&dir, d.encoded(), false).await)?.is_none() {
            return Ok(());
        }
        js::remove(&dir, d.encoded()).await?;
        hook("erase").await;

        // One opener writes this directory, and it holds the lock: no add can
        // reference d between the look and the removal.
        if self.pool.referenced(d).await? {
            return Ok(());
        }
        self.pool.drop_blob(d).await?;
        Ok(())
    }

    async fn link_impl(&self, d: &Digest, from: &dyn Store) -> Result<Meta> {
        let source = match innermost(from).downcast_ref::<OpfsStore>() {
            Some(s) if Rc::ptr_eq(&s.pool, &self.pool) => s,
            _ => return Err(Error::IncompatibleStore),
        };
        let _g = self.pool.lock_for().await?;
        let r = self
            .pool
            .read_ref(&source.seg, d)
            .await?
            .ok_or(Error::NotExist)?;
        if self.pool.read_ref(&self.seg, d).await?.is_some() {
            return Err(Error::AlreadyExists(d.clone()));
        }
        let line = RefLine { added: now(), ..r };
        self.pool
            .write_ref(&self.seg, d, &line)
            .await
            .map_err(Error::other)?;
        Ok(Meta {
            digest: d.clone(),
            size: line.size,
            labels: line.labels,
        })
    }

    async fn link_pool_impl(&self, d: &Digest, size: Option<u64>, labels: Labels) -> Result<Meta> {
        let _g = self.pool.lock_for().await?;
        let b = self.pool.read_blob(d).await?.ok_or(Error::NotExist)?;
        if self.pool.read_ref(&self.seg, d).await?.is_some() {
            return Err(Error::AlreadyExists(d.clone()));
        }
        if size.is_some_and(|s| s != b.size) {
            return Err(Error::DigestMismatch);
        }
        let line = RefLine {
            added: now(),
            size: b.size,
            labels,
        };
        self.pool
            .write_ref(&self.seg, d, &line)
            .await
            .map_err(Error::other)?;
        Ok(Meta {
            digest: d.clone(),
            size: line.size,
            labels: line.labels,
        })
    }
}

fn info(d: &Digest, r: RefLine) -> Info {
    let added = added_time(&r);
    Info::with_labels(d.clone(), r.size, added, r.labels)
}

impl Store for OpfsStore {
    fn add<'a>(&'a self, meta: AddMeta, reader: &'a mut dyn Source) -> BoxFuture<'a, Result<Meta>> {
        Box::pin(self.add_impl(meta, reader))
    }

    fn stat<'a>(&'a self, digest: &'a Digest) -> BoxFuture<'a, Result<Info>> {
        Box::pin(self.stat_impl(digest))
    }

    fn open<'a>(
        &'a self,
        digest: &'a Digest,
    ) -> BoxFuture<'a, Result<(Box<dyn BlobReader>, Info)>> {
        Box::pin(self.open_impl(digest))
    }

    fn label<'a>(&'a self, digest: &'a Digest, labels: Labels) -> BoxFuture<'a, Result<()>> {
        Box::pin(self.label_impl(digest, labels))
    }

    fn erase<'a>(&'a self, digest: &'a Digest) -> BoxFuture<'a, Result<()>> {
        Box::pin(self.erase_impl(digest))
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

impl Linker for OpfsStore {
    /// Writes this store's marker for a blob the source store references,
    /// with the source's labels.
    fn link<'a>(&'a self, digest: &'a Digest, from: &'a dyn Store) -> BoxFuture<'a, Result<Meta>> {
        Box::pin(self.link_impl(digest, from))
    }
}

impl PoolLinker for OpfsStore {
    /// Writes this store's marker for a blob whose record the pool holds. A
    /// pool holds a blob only while some store references it, or until the
    /// next sweep after a terminated add.
    fn link_pool<'a>(
        &'a self,
        digest: &'a Digest,
        size: Option<u64>,
        labels: Labels,
    ) -> BoxFuture<'a, Result<Meta>> {
        Box::pin(self.link_pool_impl(digest, size, labels))
    }
}

/// One step of an [`Unfold`]: the next item and the state after it, or the end.
type Step<T, S> = Pin<Box<dyn Future<Output = Option<(T, S)>>>>;

/// A stream whose next item an async step makes from its state.
struct Unfold<S, T> {
    state: Option<S>,
    step: fn(S) -> Step<T, S>,
    fut: Option<Step<T, S>>,
}

impl<S, T> Unpin for Unfold<S, T> {}

impl<S, T> futures_core::Stream for Unfold<S, T> {
    type Item = T;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
        let this = &mut *self;
        if this.fut.is_none() {
            let Some(state) = this.state.take() else {
                return Poll::Ready(None);
            };
            this.fut = Some((this.step)(state));
        }
        let fut = this.fut.as_mut().expect("a step in flight");
        match fut.as_mut().poll(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(next) => {
                this.fut = None;
                Poll::Ready(next.map(|(item, state)| {
                    this.state = Some(state);
                    item
                }))
            }
        }
    }
}

struct WalkState {
    store: OpfsStore,
    digests: Option<VecDeque<Digest>>,
}

fn walk_step(mut s: WalkState) -> Step<Result<Info>, WalkState> {
    Box::pin(async move {
        let pool = s.store.pool.clone();
        if s.digests.is_none() {
            let listed = async {
                let _g = pool.lock_for().await?;
                Ok::<_, Error>(pool.markers(&s.store.seg).await?)
            }
            .await;
            match listed {
                Ok(ds) => s.digests = Some(ds.into()),
                Err(e) => {
                    // A failure is the last item.
                    s.digests = Some(VecDeque::new());
                    return Some((Err(e), s));
                }
            }
        }
        while let Some(d) = s.digests.as_mut().and_then(VecDeque::pop_front) {
            let read = async {
                let _g = pool.lock_for().await?;
                Ok::<_, Error>(pool.read_ref(&s.store.seg, &d).await?)
            }
            .await;
            match read {
                Err(e) => {
                    s.digests = Some(VecDeque::new());
                    return Some((Err(e), s));
                }
                Ok(None) => continue,
                Ok(Some(r)) => return Some((Ok(info(&d, r)), s)),
            }
        }
        None
    })
}

impl Walker for OpfsStore {
    /// Every blob this store has a finished marker for.
    fn walk(&self) -> BoxStream<'_, Result<Info>> {
        Box::pin(Unfold {
            state: Some(WalkState {
                store: self.clone(),
                digests: None,
            }),
            step: walk_step,
            fut: None,
        })
    }
}

struct SpacesState {
    pool: Rc<Pool>,
    segs: Option<VecDeque<String>>,
}

fn spaces_step(mut s: SpacesState) -> Step<Result<String>, SpacesState> {
    Box::pin(async move {
        let pool = s.pool.clone();
        if s.segs.is_none() {
            match pool.lock_for().await {
                Ok(_g) => {
                    s.segs = Some(pool.st.borrow().spaces.iter().cloned().collect());
                }
                Err(e) => {
                    s.segs = Some(VecDeque::new());
                    return Some((Err(e), s));
                }
            }
        }
        while let Some(seg) = s.segs.as_mut().and_then(VecDeque::pop_front) {
            let Ok(id) = namespace_id(&seg) else {
                continue;
            };
            let found = async {
                let _g = pool.lock_for().await?;
                Ok::<_, Error>(pool.has_marker(&seg).await?)
            }
            .await;
            match found {
                Err(e) => {
                    s.segs = Some(VecDeque::new());
                    return Some((Err(e), s));
                }
                Ok(false) => continue,
                Ok(true) => return Some((Ok(id), s)),
            }
        }
        None
    })
}

impl Namespacer for OpfsStores {
    /// Every namespace with at least one finished marker.
    fn namespaces(&self) -> BoxStream<'_, Result<String>> {
        Box::pin(Unfold {
            state: Some(SpacesState {
                pool: self.pool.clone(),
                segs: None,
            }),
            step: spaces_step,
            fut: None,
        })
    }
}

impl Reclaimer for OpfsStores {
    /// The sweep that opening runs: erasing a blob's last reference removes
    /// its bytes at once, so what is left to take is what a worker terminated
    /// in the middle of an add or an erase left. What an add of this opener is
    /// writing is skipped, whatever `grace` is; `grace` must still be
    /// positive. The count is data files removed.
    fn reclaim(&self, grace: Duration) -> BoxFuture<'_, core::result::Result<usize, ReclaimError>> {
        Box::pin(async move {
            if grace.is_zero() {
                return Err(Error::NoGrace.into());
            }
            let _g = self.pool.lock_for().await?;
            self.pool.sweep().await
        })
    }
}

/// A reader of one blob, through the access handle its data file's readers
/// share. Reads go straight into the caller's buffer at the reader's offset;
/// seeking costs nothing.
struct OpfsReader {
    pool: Rc<Pool>,
    name: String,
    data: Rc<DataFile>,
    size: u64,
    off: u64,
}

impl OpfsReader {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.off >= self.size || buf.is_empty() {
            return Ok(0);
        }
        let n = (buf.len() as u64).min(self.size - self.off) as usize;
        let h = self.data.h.borrow();
        let Some(h) = h.as_ref() else {
            return Err(std::io::Error::other("opfs: stores closed"));
        };
        let m = h
            .read_at(&mut buf[..n], self.off)
            .map_err(std::io::Error::other)?;
        if m == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        self.off += m as u64;
        Ok(m)
    }
}

impl AsyncRead for OpfsReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<std::io::Result<usize>> {
        Poll::Ready(self.read(buf))
    }
}

impl AsyncSeek for OpfsReader {
    fn poll_seek(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        pos: SeekFrom,
    ) -> Poll<std::io::Result<u64>> {
        let to = match pos {
            SeekFrom::Start(n) => Some(n),
            SeekFrom::Current(d) => self.off.checked_add_signed(d),
            SeekFrom::End(d) => self.size.checked_add_signed(d),
        };
        Poll::Ready(match to {
            Some(n) => {
                self.off = n;
                Ok(n)
            }
            None => Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "opfs: negative position",
            )),
        })
    }
}

impl Drop for OpfsReader {
    fn drop(&mut self) {
        if !self.pool.is_closed() {
            self.pool.close_data(&self.name, &self.data);
        }
    }
}

/// A lock for one task at a time across awaits, on one thread.
#[derive(Default)]
struct AsyncMutex {
    held: Cell<bool>,
    waiters: RefCell<Vec<Waker>>,
}

struct Guard<'a>(&'a AsyncMutex);

impl AsyncMutex {
    async fn lock(&self) -> Guard<'_> {
        poll_fn(|cx| {
            if self.held.get() {
                self.waiters.borrow_mut().push(cx.waker().clone());
                Poll::Pending
            } else {
                self.held.set(true);
                Poll::Ready(())
            }
        })
        .await;
        Guard(self)
    }
}

impl Drop for Guard<'_> {
    fn drop(&mut self) {
        self.0.held.set(false);
        // Every waiter looks again; the first to run takes it.
        let waiters = core::mem::take(&mut *self.0.waiters.borrow_mut());
        for w in waiters {
            w.wake();
        }
    }
}
