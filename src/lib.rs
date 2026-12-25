//! A content-addressable blob store: a blob's only key is its digest, and
//! stores are namespaces over a pool they share.
//!
//! This is the Rust port of the Go library
//! [`github.com/lesomnus/flob`](https://github.com/lesomnus/flob). The two keep
//! the same on-storage layouts, so a pool one wrote the other reads, and the
//! semantics of every operation are the Go contract's: [`testkit`] (feature
//! `testkit`) is that contract, ported case by case.
//!
//! - [`Stores`] is a pool; [`Stores::store`] answers the [`Store`] of one
//!   namespace. Two stores of one pool share the bytes of a blob both hold
//!   but see only their own references, labels and erasures.
//! - Optional capabilities -- [`Linker`], [`PoolLinker`], [`Presigner`],
//!   [`UploadPresigner`], [`NamespaceUploader`], [`Walker`], [`Namespacer`],
//!   [`Reclaimer`], [`PresignChecker`] -- are found with [`as_linker`] and its
//!   siblings, which follow decorators the way Go's `As…` functions follow
//!   `Unwrap`.
//!
//! # Async, `Send`, and wasm
//!
//! Every operation returns a boxed future ([`BoxFuture`]) or stream
//! ([`BoxStream`]), so the traits are object safe: a host picks a backend at
//! run time and holds it as `Arc<dyn Stores>`. On native targets those futures
//! are `Send` and every store is `Send + Sync`, so they run on a multi-threaded
//! executor. On `wasm32` the bound is dropped ([`MaybeSend`], [`MaybeSync`]),
//! because a browser backend holds JavaScript values, which are never `Send`.
//! Nothing here depends on an executor; cancelling an operation is dropping
//! its future.
//!
//! # Example
//!
//! ```
//! # futures_executor::block_on(async {
//! use flob::{AddMeta, Error, MemStores, Store, Stores};
//!
//! let stores = MemStores::new();
//! let foo = stores.store("foo");
//! let bar = stores.store("bar");
//!
//! let mut content: &[u8] = b"hello world";
//! let meta = foo.add(AddMeta::default(), &mut content).await?;
//! assert_eq!(meta.size, 11);
//!
//! let (_reader, mut info) = foo.open(&meta.digest).await?;
//! assert_eq!(info.size().await?, 11);
//!
//! // Another store of the pool does not see it...
//! assert!(matches!(bar.stat(&meta.digest).await, Err(Error::NotExist)));
//! // ...until it adds the same content, which the pool keeps once.
//! let mut content: &[u8] = b"hello world";
//! bar.add(AddMeta::default(), &mut content).await?;
//! # Ok::<(), flob::Error>(())
//! # }).unwrap();
//! ```
#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod digest;
mod error;
#[cfg(all(feature = "fs", unix))]
mod fs;
// Labels in `http.Header.Write` form: the file system's labels files, the
// SQL backend's labels column.
#[cfg(any(
    all(feature = "fs", unix),
    all(
        any(feature = "sql-sqlite", feature = "sql-postgres"),
        not(target_arch = "wasm32")
    )
))]
mod header;
mod info;
mod io;
mod labels;
#[cfg(feature = "mem")]
mod mem;
mod namespace;
#[cfg(all(feature = "opfs", target_arch = "wasm32"))]
mod opfs;
// The record files of the OPFS layout: plain Rust, built on every target so
// its tests run natively; only the store (wasm32) uses it.
#[cfg(feature = "opfs")]
#[cfg_attr(not(target_arch = "wasm32"), allow(dead_code))]
#[path = "opfs/record.rs"]
mod opfs_record;
#[cfg(all(feature = "s3", not(target_arch = "wasm32")))]
mod s3;
#[cfg(all(
    any(feature = "sql-sqlite", feature = "sql-postgres"),
    not(target_arch = "wasm32")
))]
mod sql;
mod store;
#[cfg(feature = "testkit")]
pub mod testkit;

pub use digest::{Algorithm, Digest, DigestError, Hasher};
pub use error::{Error, ReclaimError, Result};
#[cfg(all(feature = "fs", unix))]
pub use fs::{FsStore, FsStores};
pub use info::{Info, Loader, loader};
pub use io::{BlobReader, Source};
pub use labels::{Labels, canonical_label_key};
#[cfg(feature = "mem")]
pub use mem::{MemStore, MemStores};
pub use namespace::{NamespaceError, namespace_id, namespace_segment};
#[cfg(all(feature = "opfs", feature = "testkit", target_arch = "wasm32"))]
#[doc(hidden)]
pub use opfs::TestHook as OpfsTestHook;
#[cfg(all(feature = "opfs", target_arch = "wasm32"))]
pub use opfs::{OpfsStore, OpfsStores};
#[cfg(all(feature = "s3", not(target_arch = "wasm32")))]
pub use s3::{
    Clock, Credentials, CredentialsError, CredentialsFn, CredentialsProvider, S3Config,
    S3DirectAdd, S3Store, S3Stores,
};
#[cfg(all(
    any(feature = "sql-sqlite", feature = "sql-postgres"),
    not(target_arch = "wasm32")
))]
pub use sql::{SqlConfig, SqlConnection, SqlConnector, SqlStore, SqlStores};
pub use store::{
    AddMeta, Linker, Meta, NamespaceUploader, Namespacer, PoolLinker, PresignChecker,
    PresignedUpload, Presigner, Reclaimer, Store, Stores, Unimplemented, UploadPresigner, Walker,
    as_linker, as_namespace_uploader, as_namespacer, as_pool_linker, as_presign_checker,
    as_presigner, as_reclaimer, as_upload_presigner, as_walker, innermost,
};

/// The time [`Info::added`] reports. On native targets this is
/// [`std::time::SystemTime`]; on `wasm32`, where the standard clock panics, it
/// is [`web_time`]'s, read from the JavaScript clock.
pub use web_time::SystemTime;

pub use futures_core::Stream;
pub use futures_io::{AsyncRead, AsyncSeek};

pub use send::{BoxFuture, BoxStream, MaybeSend, MaybeSync};

#[cfg(not(target_arch = "wasm32"))]
mod send {
    use core::future::Future;
    use core::pin::Pin;

    /// `Send` on native targets; nothing on `wasm32`.
    pub trait MaybeSend: Send {}
    impl<T: Send + ?Sized> MaybeSend for T {}

    /// `Sync` on native targets; nothing on `wasm32`.
    pub trait MaybeSync: Sync {}
    impl<T: Sync + ?Sized> MaybeSync for T {}

    /// The future every operation returns: `Send` on native targets, not on `wasm32`.
    pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

    /// The stream an enumeration returns: `Send` on native targets, not on `wasm32`.
    pub type BoxStream<'a, T> = Pin<Box<dyn futures_core::Stream<Item = T> + Send + 'a>>;
}

#[cfg(target_arch = "wasm32")]
mod send {
    use core::future::Future;
    use core::pin::Pin;

    /// `Send` on native targets; nothing on `wasm32`.
    pub trait MaybeSend {}
    impl<T: ?Sized> MaybeSend for T {}

    /// `Sync` on native targets; nothing on `wasm32`.
    pub trait MaybeSync {}
    impl<T: ?Sized> MaybeSync for T {}

    /// The future every operation returns: `Send` on native targets, not on `wasm32`.
    pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + 'a>>;

    /// The stream an enumeration returns: `Send` on native targets, not on `wasm32`.
    pub type BoxStream<'a, T> = Pin<Box<dyn futures_core::Stream<Item = T> + 'a>>;
}

/// The README's example, compiled as a doctest.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;
