//! The store traits and their optional capabilities: Go flob's `store.go`.

use core::any::Any;
use core::time::Duration;
use std::sync::Arc;

use crate::{
    BlobReader, BoxFuture, BoxStream, Digest, Info, Labels, MaybeSend, MaybeSync, ReclaimError,
    Result, Source,
};

/// A blob's digest, size and labels in one store (Go's `Meta`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Meta {
    /// The blob's digest.
    pub digest: Digest,
    /// The blob's size in bytes.
    pub size: u64,
    /// The blob's labels in this store.
    pub labels: Labels,
}

/// What [`Store::add`] is given beside the bytes (Go's `Meta` as `Add` takes it).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AddMeta {
    /// The digest the bytes must have. When set, its algorithm is the one
    /// computed; when not, [`crate::Algorithm::CANONICAL`] is, and the digest is
    /// whatever the bytes hash to.
    pub digest: Option<Digest>,
    /// The length of the bytes, when the caller knows it. A backend may use it
    /// to stream the upload (S3); one that does not need it ignores it. It is
    /// not checked against the bytes otherwise than through the digest.
    pub size: Option<u64>,
    /// The blob's labels in this store.
    pub labels: Labels,
}

/// A pool of blobs and the namespaces over it (Go's `Stores`).
pub trait Stores: Any + MaybeSend + MaybeSync {
    /// The store of the namespace `id` (Go's `Use`). Any string is an ID, kept
    /// apart by its exact bytes; on storage it is named by
    /// [`crate::namespace_segment`]. Calling this creates nothing: a namespace
    /// exists, for [`Namespacer`], while it holds a blob.
    fn store(&self, id: &str) -> Arc<dyn Store>;

    /// The pool this one decorates, so that capabilities beneath it are found
    /// through it (Go's `Unwrap() Stores`). A decorator that only observes or
    /// augments should answer it; one that does not hides the capabilities.
    fn inner(&self) -> Option<&dyn Stores> {
        None
    }

    /// This pool's [`Namespacer`], if it has one. Use [`as_namespacer`], which
    /// follows decorators.
    fn namespacer(&self) -> Option<&dyn Namespacer> {
        None
    }

    /// This pool's [`Reclaimer`], if it has one. Use [`as_reclaimer`], which
    /// follows decorators.
    fn reclaimer(&self) -> Option<&dyn Reclaimer> {
        None
    }

    /// This pool's [`PresignChecker`], if it has one. Use
    /// [`as_presign_checker`], which follows decorators.
    fn presign_checker(&self) -> Option<&dyn PresignChecker> {
        None
    }
}

/// One namespace of a pool: the blobs it references, with its own labels for
/// each (Go's `Store`).
///
/// A blob is visible to a store only while the store references it, though the
/// pool keeps one copy of the bytes for every store that does. Errors are
/// [`crate::Error`]'s; the ones each method documents are its contract, and any
/// method may also fail with [`crate::Error::Io`] or [`crate::Error::Other`].
pub trait Store: Any + MaybeSend + MaybeSync {
    /// Adds a blob, reading its bytes from `reader` and hashing them as they
    /// pass, and answers its complete [`Meta`]; the answer may carry what the
    /// store adds to it.
    ///
    /// - When `meta.digest` is set, its algorithm is used and the bytes must
    ///   hash to it, or it is [`crate::Error::DigestMismatch`] and nothing is
    ///   added.
    /// - When the store already references the digest, it is
    ///   [`crate::Error::AlreadyExists`] with the digest, and nothing changes.
    ///   When `meta.digest` is set, this is found before `reader` is read, so
    ///   the bytes are not verified against the blob that is there.
    ///
    /// Dropping the future cancels the add; what it had written is not
    /// visible.
    fn add<'a>(&'a self, meta: AddMeta, reader: &'a mut dyn Source) -> BoxFuture<'a, Result<Meta>>;

    /// The blob's [`Info`], without loading its labels.
    /// [`crate::Error::NotExist`] when this store does not reference it.
    fn stat<'a>(&'a self, digest: &'a Digest) -> BoxFuture<'a, Result<Info>>;

    /// A reader of the blob's bytes, with its [`Info`], without loading its
    /// labels. [`crate::Error::NotExist`] when this store does not reference it.
    fn open<'a>(&'a self, digest: &'a Digest)
    -> BoxFuture<'a, Result<(Box<dyn BlobReader>, Info)>>;

    /// Replaces the blob's labels in this store, and moves its
    /// [`Info::added`]. [`crate::Error::NotExist`] when this store does not
    /// reference it.
    fn label<'a>(&'a self, digest: &'a Digest, labels: Labels) -> BoxFuture<'a, Result<()>>;

    /// Removes this store's reference to the blob. Whether the bytes go with
    /// the last reference is the backend's (see [`Reclaimer`]). Erasing a blob
    /// the store does not reference is not an error.
    fn erase<'a>(&'a self, digest: &'a Digest) -> BoxFuture<'a, Result<()>>;

    /// The store this one decorates, so that capabilities beneath it are found
    /// through it, and a link sees the store beneath (Go's `Unwrap() Store`).
    /// A decorator that only observes or augments the methods above (tracing,
    /// metrics) should answer it; one that does not hides the capabilities.
    fn inner(&self) -> Option<&dyn Store> {
        None
    }

    /// This store's [`Linker`]. Use [`as_linker`], which follows decorators.
    fn linker(&self) -> Option<&dyn Linker> {
        None
    }

    /// This store's [`PoolLinker`]. Use [`as_pool_linker`].
    fn pool_linker(&self) -> Option<&dyn PoolLinker> {
        None
    }

    /// This store's [`Presigner`]. Use [`as_presigner`].
    fn presigner(&self) -> Option<&dyn Presigner> {
        None
    }

    /// This store's [`UploadPresigner`]. Use [`as_upload_presigner`].
    fn upload_presigner(&self) -> Option<&dyn UploadPresigner> {
        None
    }

    /// This store's [`NamespaceUploader`]. Use [`as_namespace_uploader`].
    fn namespace_uploader(&self) -> Option<&dyn NamespaceUploader> {
        None
    }

    /// This store's [`Walker`]. Use [`as_walker`].
    fn walker(&self) -> Option<&dyn Walker> {
        None
    }
}

impl dyn Store {
    /// The store as `T`, if it is one. A backend's [`Linker`] uses it, on the
    /// [`innermost`] store of its source, to tell a source of its own kind.
    pub fn downcast_ref<T: Store>(&self) -> Option<&T> {
        (self as &dyn Any).downcast_ref()
    }
}

/// Adds to a store a blob another store of its pool references, without
/// reading or copying the bytes (Go's `Linker`).
pub trait Linker: MaybeSend + MaybeSync {
    /// Adds `digest` to this store from `from`'s reference to it, with a copy
    /// of `from`'s labels that changes independently of them.
    ///
    /// [`crate::Error::NotExist`] when `from` does not reference the digest,
    /// even when this store does; otherwise, when this store already does,
    /// [`crate::Error::AlreadyExists`], its labels unchanged.
    /// [`crate::Error::IncompatibleStore`] when `from` is not of this pool.
    /// `from` is followed through [`Store::inner`] to the store beneath, so a
    /// decorator's own reads (a cache's origin) do not count.
    fn link<'a>(&'a self, digest: &'a Digest, from: &'a dyn Store) -> BoxFuture<'a, Result<Meta>>;
}

/// Adds to a store a blob its pool holds, without its bytes passing through
/// flob: the pool-wide sibling of [`Linker`], for a blob that reached the pool
/// without any store referencing it, such as one a client uploaded to a URL
/// from [`UploadPresigner`] (Go's `PoolLinker`).
///
/// **It is weaker than [`Store::add`]'s isolation**, which is why it is a
/// capability of its own: a store gains a reference to a blob by knowing its
/// digest, without ever having had its bytes. A host that never calls it keeps
/// the isolation it had; a host that does must decide itself who may claim a
/// digest, as it decides who may download one.
pub trait PoolLinker: MaybeSend + MaybeSync {
    /// Adds `digest` to this store with `labels`, when the pool holds that
    /// blob, and answers the complete [`Meta`], its size the pool's.
    ///
    /// [`crate::Error::NotExist`] when the pool does not hold it;
    /// [`crate::Error::AlreadyExists`] when this store already references it,
    /// its labels unchanged; [`crate::Error::DigestMismatch`] when `size` is
    /// given and is not the blob's, adding nothing. Go takes a size of zero as
    /// "any size"; here that is `None`, and `Some(0)` is checked.
    ///
    /// Whether a blob no store references any more is still in the pool
    /// depends on the backend and on when its [`Reclaimer`] last ran.
    fn link_pool<'a>(
        &'a self,
        digest: &'a Digest,
        size: Option<u64>,
        labels: Labels,
    ) -> BoxFuture<'a, Result<Meta>>;
}

/// Hands out a short-lived URL to download a blob directly from the backing
/// service, so a server can redirect a client to it (Go's `Presigner`).
pub trait Presigner: MaybeSend + MaybeSync {
    /// A URL that downloads the blob for about `ttl`, with its [`Meta`].
    /// [`crate::Error::NotExist`] when this store does not reference it. The
    /// URL is a bearer credential for its lifetime: keep `ttl` short.
    fn presign_open<'a>(
        &'a self,
        digest: &'a Digest,
        ttl: Duration,
    ) -> BoxFuture<'a, Result<(String, Meta)>>;
}

/// Hands out a short-lived URL a client uploads a blob's bytes to directly,
/// which the backing service checks against the digest. The upload adds
/// nothing to the store; [`PoolLinker::link_pool`] does once it is done (Go's
/// `UploadPresigner`).
pub trait UploadPresigner: MaybeSend + MaybeSync {
    /// How a client puts the blob `digest`, `size` bytes long, into the pool,
    /// valid for about `ttl`. `digest` must be sha256.
    ///
    /// When the pool already holds it, the answer is
    /// [`PresignedUpload::pooled`] with no URL. When this store already
    /// references it, [`crate::Error::AlreadyExists`]. When the store cannot
    /// issue an upload the service will check -- the service was not shown to
    /// check checksums, or the digest is not sha256 --
    /// [`crate::Error::PresignUnavailable`] with the cause, and the caller may
    /// add the blob through [`Store::add`] instead. A size over the limit of one
    /// upload is [`crate::Error::BlobTooLarge`]. Any other error is a request
    /// that failed.
    fn presign_add<'a>(
        &'a self,
        digest: &'a Digest,
        size: u64,
        ttl: Duration,
    ) -> BoxFuture<'a, Result<PresignedUpload>>;
}

/// Has a client upload a blob's bytes straight to the backing service, as
/// [`UploadPresigner`] does, but to a place that is this store's own rather
/// than to the pool; the store takes the upload in from there. It is the direct
/// upload for a host that must not let a store gain a blob by knowing its
/// digest, as [`PoolLinker`] lets it (Go's `NamespaceUploader`).
///
/// What a caller of this store can get from it:
///
/// - With the bytes: a URL that puts them, and only them, in this store's
///   upload place, and then the blob, deduplicated with the pool's copy as
///   [`Store::add`] deduplicates it.
/// - With only a digest: a URL it cannot use without the bytes, and from
///   [`NamespaceUploader::take_upload`] [`crate::Error::NotExist`]. Whether the
///   pool or another store holds the blob changes neither answer, nor the
///   requests made to reach it, and nothing answers as
///   [`PresignedUpload::pooled`] does.
/// - With a URL issued to another store: that store's upload place, which only
///   that store takes from. With an expired one: nothing.
///
/// Once the bytes are uploaded, taking them shows, as an add does, the timing
/// of a pool that already had them, to a caller that had them too.
pub trait NamespaceUploader: MaybeSend + MaybeSync {
    /// How a client puts the blob `digest`, `size` bytes long, in this store's
    /// upload place, valid for about `ttl`. `digest` must be sha256. Uploading
    /// the same bytes again is harmless, and so is uploading them after another
    /// store did.
    ///
    /// When this store already references the digest,
    /// [`crate::Error::AlreadyExists`]. When only the pool or another store
    /// holds it, a URL all the same: the caller has to send the bytes.
    /// [`crate::Error::PresignUnavailable`] and [`crate::Error::BlobTooLarge`]
    /// where [`UploadPresigner::presign_add`] answers them.
    fn presign_upload<'a>(
        &'a self,
        digest: &'a Digest,
        size: u64,
        ttl: Duration,
    ) -> BoxFuture<'a, Result<PresignedUpload>>;

    /// Makes this store's upload of `digest` a blob of the store, with
    /// `labels`: the pool gains the blob if it lacks it, the store its
    /// reference, and the upload goes. Answers the complete [`Meta`], its size
    /// the upload's.
    ///
    /// Without an upload of this store's, [`crate::Error::NotExist`], whatever
    /// the pool or other stores hold, and also when this store already
    /// references the digest. With one, a store that already references it is
    /// [`crate::Error::AlreadyExists`], its labels unchanged, and the upload
    /// goes. [`crate::Error::DigestMismatch`] when `size` is given and is not
    /// the upload's, changing nothing. Go takes a size of zero as "any size";
    /// here that is `None`, and `Some(0)` is checked.
    ///
    /// An upload must be taken within the grace of the pool's [`Reclaimer`],
    /// which removes one that is not; [`Store::erase`] of its digest removes it
    /// with the store's reference.
    fn take_upload<'a>(
        &'a self,
        digest: &'a Digest,
        size: Option<u64>,
        labels: Labels,
    ) -> BoxFuture<'a, Result<Meta>>;

    /// Removes every upload of this store's that was not taken.
    /// [`Walker::walk`] does not list them, so emptying a store is this and then
    /// an erase of each blob the walk yields. A URL issued before and not
    /// expired still uploads.
    fn drop_uploads(&self) -> BoxFuture<'_, Result<()>>;
}

/// Says whether the stores of a pool issue the uploads of [`UploadPresigner`]
/// and [`NamespaceUploader`], before anybody needs one (Go's `PresignChecker`).
pub trait PresignChecker: MaybeSend + MaybeSync {
    /// `Ok` when uploads are issued. When they are not,
    /// [`crate::Error::PresignUnavailable`] with the cause, for the operator to
    /// read. Any other error is that it could not be found out. A pool that is
    /// not known to issue uploads asks its service anew at each call; between
    /// calls, a cause it found is what an upload is refused with, and the
    /// service is asked again from time to time.
    fn check_presign(&self) -> BoxFuture<'_, Result<()>>;
}

/// The answer of [`UploadPresigner::presign_add`] and
/// [`NamespaceUploader::presign_upload`] (Go's `PresignedUpload`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PresignedUpload {
    /// The pool already holds the blob: there is no URL and nothing to upload.
    pub pooled: bool,
    /// The method of the request that carries the bytes as its whole body.
    pub method: String,
    /// The URL of that request.
    pub url: String,
    /// The headers the request must carry, each with exactly these values; the
    /// signature covers them.
    pub headers: Vec<(String, String)>,
}

/// Inventories the blobs a store references (Go's `Walker`).
pub trait Walker: MaybeSend + MaybeSync {
    /// Every blob this store references, once each, as [`Info`] that loads
    /// size and labels lazily where the backend must. No order and no
    /// snapshot: a blob added or erased meanwhile may be missed. A failure is
    /// yielded once and ends the stream. Dropping the stream stops it.
    fn walk(&self) -> BoxStream<'_, Result<Info>>;
}

/// Inventories the namespaces of a pool that hold at least one blob (Go's
/// `Namespacer`). Calling [`Stores::store`] does not make one, and erasing its
/// last blob unmakes it.
pub trait Namespacer: MaybeSend + MaybeSync {
    /// Every such namespace's ID, once each, with [`Walker::walk`]'s ordering,
    /// snapshot and error rules.
    fn namespaces(&self) -> BoxStream<'_, Result<String>>;
}

/// Gives back the bytes of blobs no store references any more: pool-wide
/// maintenance the host runs on a schedule; flob starts no sweeper (Go's
/// `Reclaimer`).
///
/// [`Store::erase`] removes one reference. Whether the bytes go with the last
/// one is the backend's: memory and OPFS release them at once, the file
/// system unlinks them inline except after a crash or a race, and S3 never
/// deletes inline. Reclaim is how an erasure that must mean "the content is
/// gone" gets there.
pub trait Reclaimer: MaybeSend + MaybeSync {
    /// Removes the bytes of blobs that have gone unreferenced for at least
    /// `grace`, and answers how many.
    ///
    /// `grace` is the longest an add may take, from first finding or writing a
    /// blob to writing its reference, and the longest a presigned upload may
    /// wait for its [`PoolLinker::link_pool`] or
    /// [`NamespaceUploader::take_upload`]: a shorter one can take a blob being
    /// committed, and zero is refused with [`crate::Error::NoGrace`]. An upload
    /// that was not taken is removed once older than `grace`, and not counted.
    /// Once a reclaim has run twice, at least `grace` apart, after the last
    /// reference to a blob was erased, no copy of its bytes remains in the
    /// backend. A failure may come after progress; [`ReclaimError`] counts it.
    fn reclaim(&self, grace: Duration) -> BoxFuture<'_, Result<usize, ReclaimError>>;
}

/// The store at the bottom of `store`'s decorators, following
/// [`Store::inner`]. A [`Linker`] looks at its source through this.
pub fn innermost(mut store: &dyn Store) -> &dyn Store {
    while let Some(inner) = store.inner() {
        store = inner;
    }
    store
}

macro_rules! find_in_chain {
    ($(#[$doc:meta])* $name:ident, $Base:ident, $method:ident, $Cap:ident) => {
        $(#[$doc])*
        pub fn $name(mut s: &dyn $Base) -> Option<&dyn $Cap> {
            loop {
                if let Some(c) = s.$method() {
                    return Some(c);
                }
                s = s.inner()?;
            }
        }
    };
}

find_in_chain!(
    /// The first [`Linker`] in `store`'s decorators, following [`Store::inner`]
    /// (Go's `AsLinker`). A decorator's policies on `add` do not apply to `link`.
    as_linker,
    Store,
    linker,
    Linker
);
find_in_chain!(
    /// The first [`PoolLinker`] in `store`'s decorators (Go's `AsPoolLinker`).
    as_pool_linker,
    Store,
    pool_linker,
    PoolLinker
);
find_in_chain!(
    /// The first [`Presigner`] in `store`'s decorators (Go's `AsPresigner`).
    as_presigner,
    Store,
    presigner,
    Presigner
);
find_in_chain!(
    /// The first [`UploadPresigner`] in `store`'s decorators (Go's `AsUploadPresigner`).
    as_upload_presigner,
    Store,
    upload_presigner,
    UploadPresigner
);
find_in_chain!(
    /// The first [`NamespaceUploader`] in `store`'s decorators (Go's `AsNamespaceUploader`).
    as_namespace_uploader,
    Store,
    namespace_uploader,
    NamespaceUploader
);
find_in_chain!(
    /// The first [`Walker`] in `store`'s decorators (Go's `AsWalker`).
    as_walker,
    Store,
    walker,
    Walker
);
find_in_chain!(
    /// The first [`Namespacer`] in `stores`' decorators, following
    /// [`Stores::inner`] (Go's `AsNamespacer`).
    as_namespacer,
    Stores,
    namespacer,
    Namespacer
);
find_in_chain!(
    /// The first [`Reclaimer`] in `stores`' decorators (Go's `AsReclaimer`).
    as_reclaimer,
    Stores,
    reclaimer,
    Reclaimer
);
find_in_chain!(
    /// The first [`PresignChecker`] in `stores`' decorators (Go's `AsPresignChecker`).
    as_presign_checker,
    Stores,
    presign_checker,
    PresignChecker
);

/// A store and a pool that implement nothing: every operation is
/// [`crate::Error::Unimplemented`] (Go's `UnimplementedStore` and
/// `UnimplementedStores`).
#[derive(Clone, Copy, Debug, Default)]
pub struct Unimplemented;

impl Store for Unimplemented {
    fn add<'a>(&'a self, _: AddMeta, _: &'a mut dyn Source) -> BoxFuture<'a, Result<Meta>> {
        Box::pin(async { Err(crate::Error::Unimplemented) })
    }
    fn stat<'a>(&'a self, _: &'a Digest) -> BoxFuture<'a, Result<Info>> {
        Box::pin(async { Err(crate::Error::Unimplemented) })
    }
    fn open<'a>(&'a self, _: &'a Digest) -> BoxFuture<'a, Result<(Box<dyn BlobReader>, Info)>> {
        Box::pin(async { Err(crate::Error::Unimplemented) })
    }
    fn label<'a>(&'a self, _: &'a Digest, _: Labels) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Err(crate::Error::Unimplemented) })
    }
    fn erase<'a>(&'a self, _: &'a Digest) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Err(crate::Error::Unimplemented) })
    }
}

impl Stores for Unimplemented {
    fn store(&self, _: &str) -> Arc<dyn Store> {
        Arc::new(Unimplemented)
    }
}

// A pool or store held behind a pointer is the pool or store itself: its
// capabilities and its identity as a link source are found through `inner`.

macro_rules! forward_store {
    ($ty:ty) => {
        impl Store for $ty {
            fn add<'a>(
                &'a self,
                meta: AddMeta,
                reader: &'a mut dyn Source,
            ) -> BoxFuture<'a, Result<Meta>> {
                (**self).add(meta, reader)
            }
            fn stat<'a>(&'a self, digest: &'a Digest) -> BoxFuture<'a, Result<Info>> {
                (**self).stat(digest)
            }
            fn open<'a>(
                &'a self,
                digest: &'a Digest,
            ) -> BoxFuture<'a, Result<(Box<dyn BlobReader>, Info)>> {
                (**self).open(digest)
            }
            fn label<'a>(
                &'a self,
                digest: &'a Digest,
                labels: Labels,
            ) -> BoxFuture<'a, Result<()>> {
                (**self).label(digest, labels)
            }
            fn erase<'a>(&'a self, digest: &'a Digest) -> BoxFuture<'a, Result<()>> {
                (**self).erase(digest)
            }
            fn inner(&self) -> Option<&dyn Store> {
                Some(&**self)
            }
        }
    };
}
forward_store!(Arc<dyn Store>);
forward_store!(Box<dyn Store>);

macro_rules! forward_stores {
    ($ty:ty) => {
        impl Stores for $ty {
            fn store(&self, id: &str) -> Arc<dyn Store> {
                (**self).store(id)
            }
            fn inner(&self) -> Option<&dyn Stores> {
                Some(&**self)
            }
        }
    };
}
forward_stores!(Arc<dyn Stores>);
forward_stores!(Box<dyn Stores>);
