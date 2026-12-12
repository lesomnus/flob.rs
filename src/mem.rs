//! The in-memory backend: Go flob's `MemStores`.

use std::collections::HashMap;
use std::io::SeekFrom;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll};

use futures_io::{AsyncRead, AsyncSeek};

use crate::io::read;
use crate::{
    AddMeta, Algorithm, BlobReader, BoxFuture, BoxStream, Digest, Error, Info, Labels, Linker,
    Meta, Namespacer, PoolLinker, Result, Source, Store, Stores, SystemTime, Walker, innermost,
    loader,
};

/// An in-memory pool (Go's `MemStores`): for tests, caches, and a host that
/// keeps nothing.
///
/// Its stores share one copy of each blob's bytes, counted by the references
/// to it, and the bytes are released with the last reference, so there is
/// nothing to reclaim. A clone is the same pool.
///
/// It implements [`Namespacer`]; its stores implement [`Linker`],
/// [`PoolLinker`] and [`Walker`].
#[derive(Clone, Default)]
pub struct MemStores {
    pool: Arc<Pool>,
}

/// One namespace of a [`MemStores`] (Go's `MemStore`).
#[derive(Clone)]
pub struct MemStore {
    pool: Arc<Pool>,
    id: String,
}

#[derive(Default)]
struct Pool {
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    /// Every blob some store references, with how many do.
    blobs: HashMap<Digest, Blob>,
    /// Each namespace's references; a namespace with none is absent.
    spaces: HashMap<String, HashMap<Digest, Arc<Entry>>>,
}

struct Blob {
    data: Arc<[u8]>,
    refs: usize,
}

/// One store's reference to a blob, with its own labels and time.
struct Entry {
    data: Arc<[u8]>,
    meta: Mutex<EntryMeta>,
}

struct EntryMeta {
    labels: Labels,
    added: SystemTime,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

impl Pool {
    fn state(&self) -> MutexGuard<'_, State> {
        lock(&self.state)
    }
}

impl State {
    fn entry(&self, id: &str, d: &Digest) -> Option<&Arc<Entry>> {
        self.spaces.get(id)?.get(d)
    }

    /// Adds a reference from `id` to the blob `d`, whose bytes are `data`
    /// unless the pool already has them, and answers the bytes it keeps.
    fn reference(
        &mut self,
        id: &str,
        d: &Digest,
        data: impl FnOnce() -> Arc<[u8]>,
        labels: Labels,
    ) -> Arc<[u8]> {
        let data = match self.blobs.get_mut(d) {
            Some(blob) => {
                blob.refs += 1;
                blob.data.clone()
            }
            None => {
                let data = data();
                self.blobs.insert(
                    d.clone(),
                    Blob {
                        data: data.clone(),
                        refs: 1,
                    },
                );
                data
            }
        };
        let entry = Entry {
            data: data.clone(),
            meta: Mutex::new(EntryMeta {
                labels,
                added: SystemTime::now(),
            }),
        };
        self.spaces
            .entry(id.to_owned())
            .or_default()
            .insert(d.clone(), Arc::new(entry));
        data
    }
}

impl MemStores {
    /// An empty pool.
    pub fn new() -> MemStores {
        MemStores::default()
    }

    /// The store of the namespace `id`, as its own type.
    pub fn mem_store(&self, id: &str) -> MemStore {
        MemStore {
            pool: self.pool.clone(),
            id: id.to_owned(),
        }
    }
}

impl Stores for MemStores {
    fn store(&self, id: &str) -> Arc<dyn Store> {
        Arc::new(self.mem_store(id))
    }
    fn namespacer(&self) -> Option<&dyn Namespacer> {
        Some(self)
    }
}

impl MemStore {
    /// The namespace ID of this store.
    pub fn id(&self) -> &str {
        &self.id
    }

    fn info(d: &Digest, entry: &Arc<Entry>) -> Info {
        let added = lock(&entry.meta).added;
        let entry = entry.clone();
        Info::new(
            d.clone(),
            entry.data.len() as u64,
            Some(added),
            // Labels are read when asked for, from the entry as it is then.
            Some(loader(move || {
                let labels = lock(&entry.meta).labels.clone();
                async move { Ok(labels) }
            })),
        )
    }

    fn lookup(&self, d: &Digest) -> Option<Arc<Entry>> {
        self.pool.state().entry(&self.id, d).cloned()
    }
}

impl Store for MemStore {
    fn add<'a>(&'a self, meta: AddMeta, reader: &'a mut dyn Source) -> BoxFuture<'a, Result<Meta>> {
        Box::pin(async move {
            let algorithm = match &meta.digest {
                Some(d) => {
                    // Found before reading, so the reader is left as it is.
                    if self.lookup(d).is_some() {
                        return Err(Error::AlreadyExists(d.clone()));
                    }
                    d.algorithm()
                }
                None => Algorithm::CANONICAL,
            };

            let mut hasher = algorithm.hasher();
            let mut data = Vec::new();
            let mut buf = vec![0u8; 32 * 1024];
            loop {
                let n = read(reader, &mut buf).await?;
                if n == 0 {
                    break;
                }
                hasher.update(&buf[..n]);
                data.extend_from_slice(&buf[..n]);
            }
            let d = hasher.finalize();
            if meta.digest.as_ref().is_some_and(|want| *want != d) {
                return Err(Error::DigestMismatch);
            }

            let mut state = self.pool.state();
            if state.entry(&self.id, &d).is_some() {
                return Err(Error::AlreadyExists(d));
            }
            let size = data.len() as u64;
            state.reference(&self.id, &d, || data.into(), meta.labels.clone());
            Ok(Meta {
                digest: d,
                size,
                labels: meta.labels,
            })
        })
    }

    fn stat<'a>(&'a self, digest: &'a Digest) -> BoxFuture<'a, Result<Info>> {
        Box::pin(async move {
            let entry = self.lookup(digest).ok_or(Error::NotExist)?;
            Ok(Self::info(digest, &entry))
        })
    }

    fn open<'a>(
        &'a self,
        digest: &'a Digest,
    ) -> BoxFuture<'a, Result<(Box<dyn BlobReader>, Info)>> {
        Box::pin(async move {
            let entry = self.lookup(digest).ok_or(Error::NotExist)?;
            let reader = MemReader {
                data: entry.data.clone(),
                pos: 0,
            };
            Ok((
                Box::new(reader) as Box<dyn BlobReader>,
                Self::info(digest, &entry),
            ))
        })
    }

    fn label<'a>(&'a self, digest: &'a Digest, labels: Labels) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            // Under the pool's lock, so an erase is either before (NotExist)
            // or after (the labels go with the entry).
            let state = self.pool.state();
            let entry = state.entry(&self.id, digest).ok_or(Error::NotExist)?;
            let mut meta = lock(&entry.meta);
            meta.labels = labels;
            meta.added = SystemTime::now();
            Ok(())
        })
    }

    fn erase<'a>(&'a self, digest: &'a Digest) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let mut state = self.pool.state();
            let Some(space) = state.spaces.get_mut(&self.id) else {
                return Ok(());
            };
            if space.remove(digest).is_none() {
                return Ok(());
            }
            if space.is_empty() {
                state.spaces.remove(&self.id);
            }
            if let Some(blob) = state.blobs.get_mut(digest) {
                blob.refs -= 1;
                if blob.refs == 0 {
                    state.blobs.remove(digest);
                }
            }
            Ok(())
        })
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

impl Linker for MemStore {
    /// Shares the source's bytes and copies its labels.
    fn link<'a>(&'a self, digest: &'a Digest, from: &'a dyn Store) -> BoxFuture<'a, Result<Meta>> {
        Box::pin(async move {
            let source = innermost(from)
                .downcast_ref::<MemStore>()
                .filter(|s| Arc::ptr_eq(&s.pool, &self.pool))
                .ok_or(Error::IncompatibleStore)?;
            let mut state = self.pool.state();
            let entry = state
                .entry(&source.id, digest)
                .ok_or(Error::NotExist)?
                .clone();
            if state.entry(&self.id, digest).is_some() {
                return Err(Error::AlreadyExists(digest.clone()));
            }
            let labels = lock(&entry.meta).labels.clone();
            state.reference(&self.id, digest, || entry.data.clone(), labels.clone());
            Ok(Meta {
                digest: digest.clone(),
                size: entry.data.len() as u64,
                labels,
            })
        })
    }
}

impl PoolLinker for MemStore {
    /// A memory pool holds a blob only while some store references it: its
    /// bytes go with the last reference.
    fn link_pool<'a>(
        &'a self,
        digest: &'a Digest,
        size: Option<u64>,
        labels: Labels,
    ) -> BoxFuture<'a, Result<Meta>> {
        Box::pin(async move {
            let mut state = self.pool.state();
            let data = state.blobs.get(digest).ok_or(Error::NotExist)?.data.clone();
            if state.entry(&self.id, digest).is_some() {
                return Err(Error::AlreadyExists(digest.clone()));
            }
            let pooled = data.len() as u64;
            if size.is_some_and(|size| size != pooled) {
                return Err(Error::DigestMismatch);
            }
            state.reference(&self.id, digest, || data, labels.clone());
            Ok(Meta {
                digest: digest.clone(),
                size: pooled,
                labels,
            })
        })
    }
}

impl Walker for MemStore {
    fn walk(&self) -> BoxStream<'_, Result<Info>> {
        let mut entries = None;
        Box::pin(Lazy(move || {
            let entries = entries.get_or_insert_with(|| {
                let state = self.pool.state();
                state
                    .spaces
                    .get(&self.id)
                    .map(|space| {
                        space
                            .iter()
                            .map(|(d, e)| (d.clone(), e.clone()))
                            .collect::<Vec<_>>()
                    })
                    .unwrap_or_default()
                    .into_iter()
            });
            entries.next().map(|(d, e)| Ok(Self::info(&d, &e)))
        }))
    }
}

impl Namespacer for MemStores {
    fn namespaces(&self) -> BoxStream<'_, Result<String>> {
        let mut ids = None;
        Box::pin(Lazy(move || {
            let ids = ids.get_or_insert_with(|| {
                let state = self.pool.state();
                state
                    .spaces
                    .iter()
                    .filter(|(_, space)| !space.is_empty())
                    .map(|(id, _)| id.clone())
                    .collect::<Vec<_>>()
                    .into_iter()
            });
            ids.next().map(Ok)
        }))
    }
}

/// A stream of what `f` answers until it answers `None`; it reads the pool
/// first when first polled, not when made.
struct Lazy<F>(F);

impl<T, F: FnMut() -> Option<T> + Unpin> futures_core::Stream for Lazy<F> {
    type Item = T;
    fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<T>> {
        Poll::Ready((self.0)())
    }
}

/// A seekable reader over a blob's bytes, which it keeps while open.
struct MemReader {
    data: Arc<[u8]>,
    pos: u64,
}

impl AsyncRead for MemReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<std::io::Result<usize>> {
        let start = usize::try_from(self.pos)
            .unwrap_or(usize::MAX)
            .min(self.data.len());
        let n = buf.len().min(self.data.len() - start);
        buf[..n].copy_from_slice(&self.data[start..start + n]);
        self.pos += n as u64;
        Poll::Ready(Ok(n))
    }
}

impl AsyncSeek for MemReader {
    fn poll_seek(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        pos: SeekFrom,
    ) -> Poll<std::io::Result<u64>> {
        let (base, offset) = match pos {
            SeekFrom::Start(n) => {
                self.pos = n;
                return Poll::Ready(Ok(n));
            }
            SeekFrom::End(n) => (self.data.len() as u64, n),
            SeekFrom::Current(n) => (self.pos, n),
        };
        Poll::Ready(match base.checked_add_signed(offset) {
            Some(n) => {
                self.pos = n;
                Ok(n)
            }
            None => Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "invalid seek to a negative or overflowing position",
            )),
        })
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use crate::io::{next, read_to_end};
    use futures_executor::block_on;

    fn add(s: &dyn Store, content: &[u8]) -> Result<Meta> {
        let mut r = content;
        block_on(s.add(AddMeta::default(), &mut r))
    }

    fn refs(stores: &MemStores, d: &Digest) -> Option<usize> {
        stores.pool.state().blobs.get(d).map(|b| b.refs)
    }

    /// Go's `TestMemStore`: concurrent adds and erases keep the count right.
    #[test]
    fn concurrent_add_and_erase() {
        let stores = MemStores::new();
        let d = Digest::from_bytes(b"Royale with Cheese");
        std::thread::scope(|scope| {
            for i in 0..24 {
                let (stores, d) = (&stores, &d);
                scope.spawn(move || {
                    let s = stores.store(&format!("s-{i}"));
                    add(&*s, b"Royale with Cheese").unwrap();
                    block_on(s.erase(d)).unwrap();
                });
            }
        });
        for i in 0..24 {
            assert!(matches!(
                block_on(stores.store(&format!("s-{i}")).stat(&d)),
                Err(Error::NotExist)
            ));
        }
        assert_eq!(refs(&stores, &d), None);
        assert_eq!(
            add(&*stores.store("fresh"), b"Royale with Cheese")
                .unwrap()
                .digest,
            d
        );
    }

    /// Go's `TestMemLinkSharesBlob`.
    #[test]
    fn link_shares_blob() {
        let stores = MemStores::new();
        let (source, target) = (stores.mem_store("source"), stores.mem_store("target"));
        let mut r: &[u8] = b"content";
        let m = block_on(source.add(
            AddMeta {
                labels: Labels::from([("Owner", ["source"])]),
                ..AddMeta::default()
            },
            &mut r,
        ))
        .unwrap();
        block_on(target.link(&m.digest, &source)).unwrap();
        assert!(Arc::ptr_eq(
            &source.lookup(&m.digest).unwrap().data,
            &target.lookup(&m.digest).unwrap().data
        ));
        assert_eq!(refs(&stores, &m.digest), Some(2));
        block_on(source.label(&m.digest, Labels::from([("Owner", ["new"])]))).unwrap();
        let mut info = block_on(target.stat(&m.digest)).unwrap();
        assert_eq!(
            block_on(info.labels()).unwrap().get("Owner"),
            Some("source")
        );
        block_on(source.erase(&m.digest)).unwrap();
        block_on(target.erase(&m.digest)).unwrap();
        assert_eq!(
            refs(&stores, &m.digest),
            None,
            "last erase retained shared blob"
        );
    }

    /// Go's `TestMemLinkConcurrentSourceErase`.
    #[test]
    fn link_races_source_erase() {
        for _ in 0..200 {
            let stores = MemStores::new();
            let (source, target) = (stores.mem_store("source"), stores.mem_store("target"));
            let d = add(&source, b"content").unwrap().digest;
            let linked = std::thread::scope(|scope| {
                let link = scope.spawn(|| block_on(target.link(&d, &source)));
                scope.spawn(|| block_on(source.erase(&d)).unwrap());
                link.join().unwrap()
            });
            match linked {
                Ok(_) => {
                    let (mut r, _) = block_on(target.open(&d)).unwrap();
                    assert_eq!(block_on(read_to_end(&mut r)).unwrap(), b"content");
                    assert_eq!(refs(&stores, &d), Some(1));
                }
                Err(Error::NotExist) => {}
                Err(e) => panic!("{e}"),
            }
            block_on(target.erase(&d)).unwrap();
            assert_eq!(refs(&stores, &d), None, "reference leak");
        }
    }

    /// Go's `TestMemLinkConcurrentDestinations`.
    #[test]
    fn concurrent_links_to_one_destination() {
        let stores = MemStores::new();
        let (source, target) = (stores.mem_store("source"), stores.mem_store("target"));
        let d = add(&source, b"content").unwrap().digest;
        let results: Vec<_> = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..32)
                .map(|_| scope.spawn(|| block_on(target.link(&d, &source))))
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });
        let ok = results.iter().filter(|r| r.is_ok()).count();
        assert_eq!(ok, 1);
        assert!(
            results
                .iter()
                .all(|r| matches!(r, Ok(_) | Err(Error::AlreadyExists(_))))
        );
        assert_eq!(refs(&stores, &d), Some(2));
        block_on(source.erase(&d)).unwrap();
        block_on(target.erase(&d)).unwrap();
        assert_eq!(refs(&stores, &d), None);
    }

    /// Go's `TestMemWalkLazyLabelsAndMutation`: a walk's labels are read when
    /// asked for.
    #[test]
    fn walk_labels_are_lazy() {
        let s = MemStores::new().mem_store("a");
        let mut r: &[u8] = b"content";
        let m = block_on(s.add(
            AddMeta {
                labels: Labels::from([("Version", ["old"])]),
                ..AddMeta::default()
            },
            &mut r,
        ))
        .unwrap();
        let mut walk = s.walk();
        let mut count = 0;
        while let Some(info) = block_on(next(&mut walk)) {
            let mut info = info.unwrap();
            count += 1;
            block_on(s.label(&m.digest, Labels::from([("Version", ["new"])]))).unwrap();
            assert_eq!(block_on(info.labels()).unwrap().get("Version"), Some("new"));
            block_on(s.erase(&m.digest)).unwrap();
        }
        assert_eq!(count, 1);
    }

    #[test]
    fn reader_seeks() {
        let s = MemStores::new().mem_store("a");
        let d = add(&s, b"0123456789").unwrap().digest;
        let (mut r, _) = block_on(s.open(&d)).unwrap();
        assert_eq!(
            block_on(crate::io::seek(&mut r, SeekFrom::End(-3))).unwrap(),
            7
        );
        assert_eq!(block_on(read_to_end(&mut r)).unwrap(), b"789");
        assert!(block_on(crate::io::seek(&mut r, SeekFrom::Current(-11))).is_err());
        assert_eq!(
            block_on(crate::io::seek(&mut r, SeekFrom::Start(20))).unwrap(),
            20
        );
        assert_eq!(block_on(read_to_end(&mut r)).unwrap(), b"");
    }
}
