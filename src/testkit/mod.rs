//! The contract every flob backend is held to: Go flob's `flobtest`, ported
//! case by case (feature `testkit`).
//!
//! Each function takes a [`NewStores`] -- a factory of fresh pools -- and runs
//! the cases of the Go function of the same name, panicking with the case's
//! name on the first failure. The factory is called once or more per case and
//! must answer an empty pool each time that shares nothing with the pools it
//! made before: some cases make two and expect a [`crate::Linker`] to refuse
//! one as the other's source.
//!
//! The functions are `async` and need no executor of their own, so the same
//! cases run natively (under any `block_on`) and on `wasm32` (under
//! `wasm-bindgen-test`). Only the crate's public API is used, so a backend
//! outside this crate is held to the same contract.
//!
//! ```
//! # futures_executor::block_on(async {
//! let new_stores = || async { flob::MemStores::new() };
//! flob::testkit::store(&new_stores).await;
//! flob::testkit::link(&new_stores).await;
//! # });
//! ```
//!
//! Where Go's case cannot be expressed in Rust -- a malformed digest handed
//! to an operation, a context canceled before the call -- the port checks
//! what stands in for it, and says so on the case.

use core::future::Future;
use std::sync::Arc;

use crate::io;
use crate::{
    AddMeta, BlobReader, BoxFuture, Digest, Info, Labels, Meta, Result, Source, Store, Stores,
};

mod enumerate;
mod link;
mod pool_link;
mod stat;
mod store;

pub use enumerate::{added, enumeration_cancellation, namespaces, walk};
pub use link::link;
pub use pool_link::pool_link;
pub use stat::{namespace_isolation, reclaim_refuses_no_grace, stat};
pub use store::store;

/// A factory of fresh, empty pools (Go's `flobtest.NewStores`). Any
/// `Fn() -> impl Future<Output = impl Stores>` is one, such as
/// `|| async { MemStores::new() }`.
pub trait NewStores {
    /// The pool it makes.
    type Stores: Stores;
    /// A fresh, empty pool that shares nothing with the ones before.
    fn new_stores(&self) -> impl Future<Output = Self::Stores>;
}

impl<F, Fut, S> NewStores for F
where
    F: Fn() -> Fut,
    Fut: Future<Output = S>,
    S: Stores,
{
    type Stores = S;
    fn new_stores(&self) -> impl Future<Output = S> {
        self()
    }
}

/// What a case is called in a failure, as `group/case`.
#[derive(Clone, Copy)]
struct Case(&'static str, &'static str);

impl core::fmt::Display for Case {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(f, "flob contract {}/{}", self.0, self.1)
    }
}

/// Fails the case.
macro_rules! check {
    ($case:expr, $cond:expr, $($fmt:tt)+) => {
        if !$cond {
            panic!("{}: {}", $case, format_args!($($fmt)+));
        }
    };
}
pub(crate) use check;

/// Fails the case unless `$res` is the error `$pat`.
macro_rules! check_err {
    ($case:expr, $res:expr, $pat:pat, $what:expr) => {
        match $res {
            Err($pat) => {}
            other => {
                let what: &dyn core::fmt::Display = &$what;
                match other {
                    Err(e) => panic!(
                        "{}: {}: want {}, got {:?}",
                        $case,
                        what,
                        stringify!($pat),
                        e
                    ),
                    Ok(v) => panic!(
                        "{}: {}: want {}, got Ok({:?})",
                        $case,
                        what,
                        stringify!($pat),
                        v
                    ),
                }
            }
        }
    };
}
pub(crate) use check_err;

/// Unwraps, or fails the case.
trait Must<T> {
    fn must(self, case: Case, what: &str) -> T;
}

impl<T, E: core::fmt::Debug> Must<T> for core::result::Result<T, E> {
    fn must(self, case: Case, what: &str) -> T {
        match self {
            Ok(v) => v,
            Err(e) => panic!("{case}: {what}: {e:?}"),
        }
    }
}

/// The content most cases add (Go's `x.Data()`).
const DATA: &[u8] = b"Royale with Cheese";

/// A well-formed digest of no content a case adds (Go's `digestNil`).
fn digest_nil() -> Digest {
    Digest::parse("sha256:0000000000000000000000000000000000000000000000000000000000000000")
        .expect("a valid digest")
}

/// Namespace IDs a backend must keep apart, plain and encoded (Go's `namespaceIDs`).
const NAMESPACE_IDS: &[&str] = &[
    "simple",
    "a.b-c_1",
    "",
    ".",
    "..",
    "~",
    "~YQ",
    "a/b",
    "a",
    "../escaped",
    "a/../../b",
    "/abs",
    "a\\b",
    "%2F",
    "/",
    "#?\\\x00",
    "nul",
    "CON.txt",
    "trailing.",
    "한글",
];

fn labels<const N: usize>(entries: [(&str, &str); N]) -> Labels {
    entries.into_iter().map(|(k, v)| (k, [v])).collect()
}

async fn add_with(store: &dyn Store, meta: AddMeta, content: &[u8]) -> Result<Meta> {
    let mut r: &[u8] = content;
    store.add(meta, &mut r).await
}

async fn add(store: &dyn Store, content: &[u8]) -> Result<Meta> {
    add_with(store, AddMeta::default(), content).await
}

async fn add_labeled(store: &dyn Store, l: Labels, content: &[u8]) -> Result<Meta> {
    add_with(
        store,
        AddMeta {
            labels: l,
            ..AddMeta::default()
        },
        content,
    )
    .await
}

/// Stat, with size and labels loaded (Go's `statMeta`).
async fn stat_meta(store: &dyn Store, d: &Digest) -> Result<Meta> {
    store.stat(d).await?.meta().await
}

async fn read_all(case: Case, r: &mut Box<dyn BlobReader>) -> Vec<u8> {
    io::read_to_end(r).await.must(case, "read")
}

async fn open_all(case: Case, store: &dyn Store, d: &Digest) -> Vec<u8> {
    let (mut r, _) = store.open(d).await.must(case, "open");
    read_all(case, &mut r).await
}

async fn size_of(case: Case, info: &mut Info) -> u64 {
    info.size().await.must(case, "size")
}

/// Fails unless `store` does not reference `d` (Go's `requireMissingLink`).
async fn require_missing(case: Case, store: &dyn Store, d: &Digest) {
    check_err!(
        case,
        store.stat(d).await,
        crate::Error::NotExist,
        "stat of what must be missing"
    );
}

/// A decorator that exposes the store beneath through [`Store::inner`], as Go's
/// observing decorators expose it through `Unwrap`.
struct Exposing(Arc<dyn Store>);

/// A decorator that hides the store beneath: it has no [`Store::inner`].
struct Hiding(Arc<dyn Store>);

macro_rules! decorate {
    ($ty:ident { $($extra:item)* }) => {
        impl Store for $ty {
            fn add<'a>(&'a self, m: AddMeta, r: &'a mut dyn Source) -> BoxFuture<'a, Result<Meta>> {
                self.0.add(m, r)
            }
            fn stat<'a>(&'a self, d: &'a Digest) -> BoxFuture<'a, Result<Info>> {
                self.0.stat(d)
            }
            fn open<'a>(&'a self, d: &'a Digest) -> BoxFuture<'a, Result<(Box<dyn BlobReader>, Info)>> {
                self.0.open(d)
            }
            fn label<'a>(&'a self, d: &'a Digest, l: Labels) -> BoxFuture<'a, Result<()>> {
                self.0.label(d, l)
            }
            fn erase<'a>(&'a self, d: &'a Digest) -> BoxFuture<'a, Result<()>> {
                self.0.erase(d)
            }
            $($extra)*
        }
    };
}
decorate!(Exposing {
    fn inner(&self) -> Option<&dyn Store> {
        Some(&*self.0)
    }
});
decorate!(Hiding {});
