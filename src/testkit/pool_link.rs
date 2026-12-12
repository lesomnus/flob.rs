//! Go's `flobtest.PoolLink`.

use super::*;
use crate::{Algorithm, Error, PoolLinker, as_pool_linker};

fn require_pool_linker(case: Case, store: &dyn Store) -> &dyn PoolLinker {
    match as_pool_linker(store) {
        Some(l) => l,
        None => panic!("{case}: the store does not expose PoolLinker"),
    }
}

/// Holds a pool to [`PoolLinker`]: a store gains a reference to a blob the pool
/// holds through another store, with its own labels and the pool's size; a blob
/// the pool does not hold is [`Error::NotExist`], a reference the store has is
/// [`Error::AlreadyExists`], and a size that is not the blob's is
/// [`Error::DigestMismatch`]. None of the refusals leaves a reference behind
/// (Go's `flobtest.PoolLink`).
pub async fn pool_link(new: &impl NewStores) {
    for algorithm in [Algorithm::Sha256, Algorithm::Sha512] {
        let case = Case(
            "pool_link",
            if algorithm == Algorithm::Sha256 {
                "sha256 lifecycle"
            } else {
                "sha512 lifecycle"
            },
        );
        let stores = new.new_stores().await;
        const CONTENT: &[u8] = b"pooled content";
        let d = algorithm.digest(CONTENT);
        let holder = stores.store("holder");
        add_with(
            &*holder,
            AddMeta {
                digest: Some(d.clone()),
                labels: labels([("Owner", "holder")]),
                ..AddMeta::default()
            },
            CONTENT,
        )
        .await
        .must(case, "add");
        for id in ["claimant", "../escape", "a/b", "", "한글"] {
            let target = stores.store(id);
            let owner = format!("{id}!");
            let l = labels([("Owner", owner.as_str())]);
            let mut linked = require_pool_linker(case, &*target)
                .link_pool(&d, None, l.clone())
                .await
                .must(case, &format!("link_pool {id:?}"));
            check!(
                case,
                linked.digest == d && linked.size == CONTENT.len() as u64 && linked.labels == l,
                "link_pool {id:?} = {linked:?}"
            );
            if let Some(vs) = linked.labels.raw_mut("Owner") {
                vs[0] = "mutated result".to_owned();
            }
            let got = stat_meta(&*target, &d).await.must(case, "stat");
            check!(
                case,
                got.size == CONTENT.len() as u64 && got.labels.get("Owner") == Some(owner.as_str()),
                "{id:?} after link_pool: {got:?}"
            );
            check!(
                case,
                open_all(case, &*target, &d).await == CONTENT,
                "{id:?} bytes"
            );
        }
        let got = stat_meta(&*holder, &d).await.must(case, "stat holder");
        check!(
            case,
            got.labels.get("Owner") == Some("holder"),
            "holder labels changed: {:?}",
            got.labels
        );

        // The holder goes; the claimants keep the bytes.
        holder.erase(&d).await.must(case, "erase holder");
        check!(
            case,
            open_all(case, &*stores.store("claimant"), &d).await == CONTENT,
            "bytes after the holder erased"
        );
    }

    {
        let case = Case("pool_link", "refusals");
        let stores = new.new_stores().await;
        const CONTENT: &[u8] = b"content";
        let holder = stores.store("holder");
        let d = add(&*holder, CONTENT).await.must(case, "add").digest;

        let target = stores.store("target");
        require_pool_linker(case, &*target)
            .link_pool(&d, None, labels([("Owner", "first")]))
            .await
            .must(case, "first link_pool");
        match require_pool_linker(case, &*target)
            .link_pool(&d, None, labels([("Owner", "second")]))
            .await
        {
            Err(Error::AlreadyExists(got)) => {
                check!(case, got == d, "second link_pool names {got}")
            }
            other => panic!("{case}: second link_pool: {other:?}"),
        }
        let got = stat_meta(&*target, &d).await.must(case, "stat target");
        check!(
            case,
            got.labels.get("Owner") == Some("first"),
            "a duplicate replaced labels: {:?}",
            got.labels
        );
        check_err!(
            case,
            require_pool_linker(case, &*holder)
                .link_pool(&d, None, Labels::new())
                .await,
            Error::AlreadyExists(_),
            "holder link_pool"
        );

        let absent = Digest::from_bytes(b"never added");
        let fresh = stores.store("fresh");
        check_err!(
            case,
            require_pool_linker(case, &*fresh)
                .link_pool(&absent, None, Labels::new())
                .await,
            Error::NotExist,
            "link_pool of a blob the pool lacks"
        );
        require_missing(case, &*fresh, &absent).await;

        for size in [CONTENT.len() as u64 - 1, CONTENT.len() as u64 + 1] {
            check_err!(
                case,
                require_pool_linker(case, &*fresh)
                    .link_pool(&d, Some(size), Labels::new())
                    .await,
                Error::DigestMismatch,
                format!("link_pool with size {size}")
            );
            require_missing(case, &*fresh, &d).await;
        }
        let m = require_pool_linker(case, &*fresh)
            .link_pool(&d, Some(CONTENT.len() as u64), Labels::new())
            .await
            .must(case, "link_pool with the right size");
        check!(case, m.size == CONTENT.len() as u64, "size {}", m.size);

        // Go's malformed digests do not parse here; Go's canceled context is a
        // dropped future.
        let other = stores.store("other");
        for bad in ["", "garbage", "sha256:../invalid"] {
            check!(case, Digest::parse(bad).is_err(), "{bad:?} parsed");
        }
        drop(require_pool_linker(case, &*other).link_pool(&d, None, Labels::new()));
        require_missing(case, &*other, &d).await;

        // Another pool holds it; this one does not.
        let foreign = new.new_stores().await;
        add(&*foreign.store("holder"), b"only abroad")
            .await
            .must(case, "add abroad");
        check_err!(
            case,
            require_pool_linker(case, &*other)
                .link_pool(&Digest::from_bytes(b"only abroad"), None, Labels::new())
                .await,
            Error::NotExist,
            "link_pool of another pool's blob"
        );
    }

    {
        // Go wraps the target in its fallback decorator, which is not ported;
        // a decorator that exposes the store beneath stands in for it.
        let case = Case("pool_link", "decorators expose the primary");
        let stores = new.new_stores().await;
        let added = add(&*stores.store("holder"), b"content")
            .await
            .must(case, "add");
        let target = stores.store("target");
        let wrapped = Exposing(Box::new(target.clone()));
        require_pool_linker(case, &wrapped)
            .link_pool(&added.digest, None, Labels::new())
            .await
            .must(case, "link_pool through a decorator");
        stat_meta(&*target, &added.digest)
            .await
            .must(case, "stat target");
        require_missing(case, &*stores.store("secondary"), &added.digest).await;
        check!(
            case,
            as_pool_linker(&Hiding(Box::new(target.clone()))).is_none(),
            "found a PoolLinker hidden by a decorator without inner"
        );
    }
}
