//! Blob information with lazily loaded parts: Go flob's `Info`, `NewInfo` and
//! `NewLazyInfo`.

use core::fmt;
use core::future::Future;

use crate::{BoxFuture, Digest, Error, Labels, MaybeSend, MaybeSync, Meta, Result, SystemTime};

/// Loads one part of an [`Info`] when it is first asked for. Each call is a
/// fresh attempt; build one with [`loader`]. `Send + Sync` on native targets,
/// neither on `wasm32`.
#[cfg(not(target_arch = "wasm32"))]
pub type Loader<T> = Box<dyn FnMut() -> BoxFuture<'static, Result<T>> + Send + Sync>;

/// Loads one part of an [`Info`] when it is first asked for. Each call is a
/// fresh attempt; build one with [`loader`]. `Send + Sync` on native targets,
/// neither on `wasm32`.
#[cfg(target_arch = "wasm32")]
pub type Loader<T> = Box<dyn FnMut() -> BoxFuture<'static, Result<T>>>;

/// Boxes `f` as a [`Loader`].
pub fn loader<T, F, Fut>(mut f: F) -> Loader<T>
where
    F: FnMut() -> Fut + MaybeSend + MaybeSync + 'static,
    Fut: Future<Output = Result<T>> + MaybeSend + 'static,
{
    Box::new(move || Box::pin(f()))
}

/// What a store tells about one of its blobs: the digest at once; the size,
/// when it was added, and its labels through methods that may load them.
///
/// [`crate::Store::stat`] and [`crate::Store::open`] already know the size, so
/// [`Info::size`] does no I/O for theirs; a [`crate::Walker`] may load it. The
/// first successful load of each part is kept and a failed one is tried again
/// on the next call; loads are serialized by `&mut self`. The parts are not one
/// snapshot: the blob may change or go between calls. Labels are returned as
/// a copy each time.
pub struct Info {
    digest: Digest,
    size: Part<u64>,
    added: Part<Option<SystemTime>>,
    labels: Part<Labels>,
}

enum Part<T> {
    Known(T),
    Lazy(Loader<T>),
}

impl<T: Clone> Part<T> {
    async fn get(&mut self) -> Result<T> {
        if let Part::Lazy(load) = self {
            let value = load().await?;
            *self = Part::Known(value);
        }
        match self {
            Part::Known(value) => Ok(value.clone()),
            Part::Lazy(_) => unreachable!("a loaded part is known"),
        }
    }
}

impl Info {
    /// Information with a known size and addition time, for store
    /// implementations (Go's `NewInfo`). `added` of `None` is reported as
    /// [`Error::Unsupported`]. `labels` is called only when the labels are
    /// asked for; `None` is a blob with no labels.
    pub fn new(
        digest: Digest,
        size: u64,
        added: Option<SystemTime>,
        labels: Option<Loader<Labels>>,
    ) -> Info {
        Info {
            digest,
            size: Part::Known(size),
            added: Part::Known(added),
            labels: labels.map_or(Part::Known(Labels::new()), Part::Lazy),
        }
    }

    /// Information whose labels are known too, for a backend that reads them
    /// with the rest (S3's `HEAD`, OPFS's reference record).
    pub fn with_labels(
        digest: Digest,
        size: u64,
        added: Option<SystemTime>,
        labels: Labels,
    ) -> Info {
        Info {
            digest,
            size: Part::Known(size),
            added: Part::Known(added),
            labels: Part::Known(labels),
        }
    }

    /// Information whose size and addition time are loaded on demand too, for
    /// an inventory that learns only the digest (Go's `NewLazyInfo`). An
    /// `added` loader of `None`, or one that loads `None`, is
    /// [`Error::Unsupported`].
    pub fn lazy(
        digest: Digest,
        size: Loader<u64>,
        added: Option<Loader<Option<SystemTime>>>,
        labels: Option<Loader<Labels>>,
    ) -> Info {
        Info {
            digest,
            size: Part::Lazy(size),
            added: added.map_or(Part::Known(None), Part::Lazy),
            labels: labels.map_or(Part::Known(Labels::new()), Part::Lazy),
        }
    }

    /// The blob's digest.
    pub fn digest(&self) -> &Digest {
        &self.digest
    }

    /// The blob's size in bytes.
    pub async fn size(&mut self) -> Result<u64> {
        self.size.get().await
    }

    /// When this store last created or changed its entry for the digest:
    /// adding, linking, or labelling it. Adding a digest the store already
    /// holds does not change it. Precision depends on the backend.
    /// [`Error::Unsupported`] when the store does not know.
    pub async fn added(&mut self) -> Result<SystemTime> {
        self.added.get().await?.ok_or(Error::Unsupported)
    }

    /// The blob's labels in this store, as a copy.
    pub async fn labels(&mut self) -> Result<Labels> {
        self.labels.get().await
    }

    /// The digest, size and labels together.
    pub async fn meta(&mut self) -> Result<Meta> {
        Ok(Meta {
            digest: self.digest.clone(),
            size: self.size().await?,
            labels: self.labels().await?,
        })
    }
}

impl fmt::Debug for Info {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut d = f.debug_struct("Info");
        d.field("digest", &self.digest);
        if let Part::Known(size) = &self.size {
            d.field("size", size);
        }
        d.finish_non_exhaustive()
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn block_on<F: Future>(f: F) -> F::Output {
        futures_executor::block_on(f)
    }

    /// Go's `TestInfoLazyLabels`.
    #[test]
    fn lazy_labels() {
        let calls = Arc::new(AtomicUsize::new(0));
        let c = calls.clone();
        let d = Digest::from_bytes(b"hello");
        let mut info = Info::new(
            d.clone(),
            5,
            None,
            Some(loader(move || {
                c.fetch_add(1, Ordering::SeqCst);
                async { Ok(Labels::from([("Test", ["original"])])) }
            })),
        );
        assert_eq!(info.digest(), &d);
        assert_eq!(block_on(info.size()).unwrap(), 5);
        assert_eq!(
            calls.load(Ordering::SeqCst),
            0,
            "identity access loaded labels"
        );
        let mut first = block_on(info.labels()).unwrap();
        first.set("Test", "caller mutation");
        first.set("New", "added");
        let second = block_on(info.labels()).unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(second.get("Test"), Some("original"));
        assert_eq!(second.get("New"), None);
    }

    /// Go's `TestInfoRetriesFailedLoadWithCallerContext` (a failed load is
    /// tried again) and `TestLazyInfoLoadsSizeOnDemand`.
    #[test]
    fn failed_loads_are_retried() {
        let calls = Arc::new(AtomicUsize::new(0));
        let (c1, c2) = (calls.clone(), calls.clone());
        let mut info = Info::lazy(
            Digest::from_bytes(b"hello"),
            loader(move || {
                let n = c1.fetch_add(1, Ordering::SeqCst);
                async move {
                    if n == 0 {
                        Err(Error::other("unavailable"))
                    } else {
                        Ok(5)
                    }
                }
            }),
            None,
            Some(loader(move || {
                c2.fetch_add(100, Ordering::SeqCst);
                async { Ok(Labels::new()) }
            })),
        );
        assert!(block_on(info.size()).is_err());
        assert_eq!(block_on(info.size()).unwrap(), 5);
        assert_eq!(block_on(info.size()).unwrap(), 5);
        assert_eq!(
            calls.load(Ordering::SeqCst),
            2,
            "size loaded twice, labels never"
        );
        assert!(matches!(block_on(info.added()), Err(Error::Unsupported)));
    }

    /// Go's `TestInfoMemoizesNilLabels`.
    #[test]
    fn empty_labels_are_memoized() {
        let calls = Arc::new(AtomicUsize::new(0));
        let c = calls.clone();
        for labels in [
            None,
            Some(loader(move || {
                c.fetch_add(1, Ordering::SeqCst);
                async { Ok(Labels::new()) }
            })),
        ] {
            let mut info = Info::new(Digest::from_bytes(b""), 0, None, labels);
            for _ in 0..2 {
                assert!(block_on(info.labels()).unwrap().is_empty());
            }
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    /// Go's `TestInfoAdded`: a known time is reported, none is unsupported.
    #[test]
    fn added() {
        let at = SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000);
        let mut info = Info::new(Digest::from_bytes(b""), 0, Some(at), None);
        assert_eq!(block_on(info.added()).unwrap(), at);
        let mut info = Info::new(Digest::from_bytes(b""), 0, None, None);
        assert!(matches!(block_on(info.added()), Err(Error::Unsupported)));
    }
}
