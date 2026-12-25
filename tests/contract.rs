//! The contract of `flob::testkit`, run against the memory backend: natively
//! under `futures-executor`, and on wasm32 under `wasm-bindgen-test`.

use flob::MemStores;
use flob::testkit;

async fn new_stores() -> MemStores {
    MemStores::new()
}

macro_rules! contract {
    ($($name:ident),* $(,)?) => {$(
        #[cfg(not(target_arch = "wasm32"))]
        #[test]
        fn $name() {
            futures_executor::block_on(testkit::$name(&new_stores));
        }

        #[cfg(target_arch = "wasm32")]
        #[wasm_bindgen_test::wasm_bindgen_test]
        async fn $name() {
            testkit::$name(&new_stores).await;
        }
    )*};
}

// Every function of the kit but `reclaim_refuses_no_grace`: memory releases a
// blob's bytes with its last reference and has no Reclaimer, as in Go.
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
);

/// The capabilities memory exposes, and the ones it does not.
#[cfg_attr(not(target_arch = "wasm32"), test)]
#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test::wasm_bindgen_test)]
fn capabilities() {
    use flob::Stores;
    let stores = MemStores::new();
    let s = stores.store("a");
    assert!(flob::as_linker(&*s).is_some());
    assert!(flob::as_pool_linker(&*s).is_some());
    assert!(flob::as_walker(&*s).is_some());
    assert!(flob::as_presigner(&*s).is_none());
    assert!(flob::as_upload_presigner(&*s).is_none());
    assert!(flob::as_namespace_uploader(&*s).is_none());
    assert!(flob::as_presign_checker(&stores).is_none());
    assert!(flob::as_namespacer(&stores).is_some());
    assert!(flob::as_reclaimer(&stores).is_none());
    // Behind a pointer, through `inner`.
    let held: std::sync::Arc<dyn Stores> = std::sync::Arc::new(stores.clone());
    assert!(flob::as_namespacer(&held).is_some());
    assert!(flob::as_linker(&s).is_some());
    // Go's `TestLinkerDiscovery`: a store that implements nothing has nothing.
    assert!(flob::as_linker(&flob::Unimplemented).is_none());
    assert!(flob::as_walker(&flob::Unimplemented).is_none());
    assert!(flob::as_namespacer(&flob::Unimplemented).is_none());
}
