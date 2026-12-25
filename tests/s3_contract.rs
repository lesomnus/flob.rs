//! The contract of `flob::testkit`, run against the S3 backend on the
//! in-process mock S3 (`tests/common/s3mock.rs`), which checks every request's
//! signature: every case of a pooled backend with a reclaimer, at a bucket's
//! root and under a prefix. `tests/s3_service.rs` runs the same cases on a
//! real service.

#![cfg(not(target_arch = "wasm32"))]

mod common;

use std::sync::OnceLock;
use std::sync::atomic::{AtomicUsize, Ordering};

use common::s3mock::{MockS3, block_on};
use flob::testkit;

fn mock() -> &'static MockS3 {
    static MOCK: OnceLock<MockS3> = OnceLock::new();
    MOCK.get_or_init(MockS3::start)
}

macro_rules! contract {
    ($($name:ident),* $(,)?) => {
        /// Each pool at the root of a bucket of its own.
        mod root {
            use super::*;
            $(
                #[test]
                fn $name() {
                    let new_stores = || {
                        let m: &'static MockS3 = Box::leak(Box::new(MockS3::start()));
                        let stores = m.stores("");
                        async move { stores }
                    };
                    block_on(testkit::$name(&new_stores));
                }
            )*
        }

        /// Each pool under a prefix of its own in one bucket, with a space in
        /// it to be encoded.
        mod prefixed {
            use super::*;
            $(
                #[test]
                fn $name() {
                    static N: AtomicUsize = AtomicUsize::new(0);
                    let new_stores = || {
                        let n = N.fetch_add(1, Ordering::Relaxed);
                        let stores = mock().stores(&format!("p/{} x+{n}", stringify!($name)));
                        async move { stores }
                    };
                    block_on(testkit::$name(&new_stores));
                }
            )*
        }
    };
}

contract!(
    store,
    stat,
    namespace_isolation,
    link,
    pool_link,
    walk,
    namespaces,
    enumeration_cancellation,
    added,
    reclaim_refuses_no_grace,
);

/// The capabilities the S3 backend exposes: all of them.
#[test]
fn capabilities() {
    use flob::Stores;
    let stores = mock().stores("capabilities");
    let s = stores.store("a");
    assert!(flob::as_linker(&*s).is_some());
    assert!(flob::as_pool_linker(&*s).is_some());
    assert!(flob::as_walker(&*s).is_some());
    assert!(flob::as_presigner(&*s).is_some());
    assert!(flob::as_upload_presigner(&*s).is_some());
    assert!(flob::as_namespace_uploader(&*s).is_some());
    assert!(flob::as_presign_checker(&stores).is_some());
    assert!(flob::as_namespacer(&stores).is_some());
    assert!(flob::as_reclaimer(&stores).is_some());
}
