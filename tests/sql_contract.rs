//! The contract of `flob::testkit`, run against the SQL backend: on SQLite,
//! on SQLite through one connection at a time, in chunks smaller than the
//! contract's blobs, and on PostgreSQL (`FLOB_TEST_POSTGRES`; see
//! `tests/common/sql.rs`), as Go's `sqltest.TestContract` runs it.

#![cfg(not(target_arch = "wasm32"))]

mod common;

use std::sync::atomic::Ordering;

use common::sql::{Backend, Db, backends};
use flob::testkit;
use futures_executor::block_on;

/// Runs the case `$name` on every backend, each pool on a database of its own
/// (SQLite) or under a prefix of its own (PostgreSQL), in chunks of
/// `$chunk` bytes when given.
macro_rules! run {
    ($name:ident, $chunk:expr) => {
        for b in backends() {
            eprintln!("{} on {}", stringify!($name), b.name());
            let dbs = std::sync::Mutex::new(Vec::<Db>::new());
            let new_stores = || {
                let db = b.db(stringify!($name));
                let s = db.uninitialised(|c| {
                    if let Some(n) = $chunk {
                        c.chunk_size = n;
                    }
                });
                dbs.lock().unwrap().push(db);
                async move {
                    s.init().await.expect("init");
                    s
                }
            };
            block_on(testkit::$name(&new_stores));
        }
    };
}

macro_rules! contract {
    ($($name:ident),* $(,)?) => {
        $(
            #[test]
            fn $name() {
                run!($name, None::<usize>);
            }
        )*
        /// Chunks smaller than the contract's blobs, so that each is read in
        /// several.
        mod small_chunks {
            use super::*;
            $(
                #[test]
                fn $name() {
                    run!($name, Some(5));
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

/// Go's "sqlite single connection": no call holds a connection while it waits
/// on its caller, so cases run one call at a time open one connection, which
/// the pool keeps and uses again.
#[test]
fn one_connection_at_a_time() {
    let b = Backend::Sqlite;
    macro_rules! once {
        ($($name:ident),*) => {$({
            let dbs = std::sync::Mutex::new(Vec::<Db>::new());
            let new_stores = || {
                let db = b.db("single");
                let s = db.uninitialised(|_| {});
                dbs.lock().unwrap().push(db);
                async move {
                    s.init().await.expect("init");
                    s
                }
            };
            block_on(testkit::$name(&new_stores));
            for db in dbs.lock().unwrap().iter() {
                let n = db.opened.load(Ordering::Relaxed);
                assert!(n <= 1, "{}: {n} connections opened", stringify!($name));
            }
        })*};
    }
    once!(store, stat, link, pool_link, walk, namespaces, added);
}

/// The capabilities the SQL backend exposes: all but the presigners.
#[test]
fn capabilities() {
    use flob::Stores;
    let db = Backend::Sqlite.db("capabilities");
    let stores = db.uninitialised(|_| {});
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
