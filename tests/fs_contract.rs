//! The contract of `flob::testkit`, run against the file system backend:
//! every case of a pooled backend with a reclaimer.
#![cfg(unix)]

mod common;

use std::sync::atomic::{AtomicUsize, Ordering};

use flob::FsStores;
use flob::testkit;

macro_rules! contract {
    ($($name:ident),* $(,)?) => {$(
        #[test]
        fn $name() {
            let tmp = common::TempRoot::new(stringify!($name));
            let n = AtomicUsize::new(0);
            let new_stores = || {
                let root = tmp.sub(&format!("pool-{}", n.fetch_add(1, Ordering::Relaxed)));
                async move { FsStores::new(root) }
            };
            futures_executor::block_on(testkit::$name(&new_stores));
        }
    )*};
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

/// The capabilities the file system exposes.
#[test]
fn capabilities() {
    use flob::Stores;
    let tmp = common::TempRoot::new("capabilities");
    let stores = FsStores::new(tmp.path());
    let s = stores.store("a");
    assert!(flob::as_linker(&*s).is_some());
    assert!(flob::as_pool_linker(&*s).is_some());
    assert!(flob::as_walker(&*s).is_some());
    assert!(flob::as_presigner(&*s).is_none());
    assert!(flob::as_upload_presigner(&*s).is_none());
    assert!(flob::as_namespace_uploader(&*s).is_none());
    assert!(flob::as_presign_checker(&stores).is_none());
    assert!(flob::as_namespacer(&stores).is_some());
    assert!(flob::as_reclaimer(&stores).is_some());
}
