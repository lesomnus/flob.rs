//! Go's `flobtest.Link`.

use super::*;
use crate::{Algorithm, Error, Linker, Unimplemented, as_linker};

fn require_linker(case: Case, store: &dyn Store) -> &dyn Linker {
    match as_linker(store) {
        Some(l) => l,
        None => panic!("{case}: the store does not expose Linker"),
    }
}

/// Holds a pool to [`Linker`]: a link shares the source's bytes and copies its
/// labels, a missing source wins over an existing destination, and a source
/// from another pool is [`Error::IncompatibleStore`] (Go's `flobtest.Link`).
pub async fn link(new: &impl NewStores) {
    for algorithm in [Algorithm::Sha256, Algorithm::Sha512] {
        let case = Case(
            "link",
            if algorithm == Algorithm::Sha256 {
                "sha256 lifecycle"
            } else {
                "sha512 lifecycle"
            },
        );
        let stores = new.new_stores().await;
        let source = stores.store("source");
        const CONTENT: &[u8] = b"linked content";
        let d = algorithm.digest(CONTENT);
        let mut l = labels([("Owner", "source")]);
        l.insert("Multi", vec!["one".to_owned(), "two".to_owned()]);
        add_with(
            &*source,
            AddMeta {
                digest: Some(d.clone()),
                labels: l,
                ..AddMeta::default()
            },
            CONTENT,
        )
        .await
        .must(case, "add");
        // Compare with stored metadata: backends may normalize labels on write.
        let added = stat_meta(&*source, &d).await.must(case, "stat source");
        let ids = ["destination", "../escape", "a/b", "a%2Fb", "", "한글"];
        for id in ids {
            let target = stores.store(id);
            let mut linked = require_linker(case, &*target)
                .link(&d, &*source)
                .await
                .must(case, &format!("link {id:?}"));
            check!(
                case,
                linked == added,
                "link metadata {linked:?}; want {added:?}"
            );
            if let Some(vs) = linked.labels.raw_mut("Owner") {
                vs[0] = "mutated result".to_owned();
            }
            let got = stat_meta(&*target, &d).await.must(case, "stat target");
            check!(
                case,
                got.labels.get("Owner") == Some("source"),
                "returned metadata aliases target labels: {:?}",
                got.labels
            );
        }
        stores
            .store(ids[0])
            .label(&d, labels([("Owner", "target")]))
            .await
            .must(case, "label target");
        let got = stat_meta(&*source, &d).await.must(case, "stat source");
        check!(
            case,
            got.labels.get("Owner") == Some("source"),
            "source labels changed with target: {:?}",
            got.labels
        );
        source
            .label(&d, labels([("Owner", "updated source")]))
            .await
            .must(case, "label source");
        for (i, id) in ids.iter().enumerate() {
            let want = if i == 0 { "target" } else { "source" };
            let got = stat_meta(&*stores.store(id), &d)
                .await
                .must(case, "stat target");
            check!(
                case,
                got.labels.get("Owner") == Some(want),
                "target {id:?} labels {:?}; want {want:?}",
                got.labels
            );
        }
        source.erase(&d).await.must(case, "erase source");
        require_missing(case, &*source, &d).await;
        for id in ids {
            let got = open_all(case, &*stores.store(id), &d).await;
            check!(
                case,
                got == CONTENT,
                "target {id:?} bytes after the source was erased"
            );
        }
    }

    {
        let case = Case("link", "duplicate self and missing source");
        let stores = new.new_stores().await;
        let (source, target) = (stores.store("source"), stores.store("target"));
        let added = add_labeled(&*source, labels([("Owner", "source")]), b"content")
            .await
            .must(case, "add");
        check_err!(
            case,
            require_linker(case, &*source)
                .link(&added.digest, &*source)
                .await,
            Error::AlreadyExists(_),
            "self link"
        );
        require_linker(case, &*target)
            .link(&added.digest, &*source)
            .await
            .must(case, "link");
        target
            .label(&added.digest, labels([("Owner", "target")]))
            .await
            .must(case, "label target");
        check_err!(
            case,
            require_linker(case, &*target)
                .link(&added.digest, &*source)
                .await,
            Error::AlreadyExists(_),
            "duplicate link"
        );
        let got = stat_meta(&*target, &added.digest)
            .await
            .must(case, "stat target");
        check!(
            case,
            got.labels.get("Owner") == Some("target"),
            "duplicate replaced labels: {:?}",
            got.labels
        );
        let missing = stores.store("missing");
        check_err!(
            case,
            require_linker(case, &*target)
                .link(&added.digest, &*missing)
                .await,
            Error::NotExist,
            "missing source with existing target"
        );
        let empty = stores.store("empty target");
        check_err!(
            case,
            require_linker(case, &*empty)
                .link(&added.digest, &*missing)
                .await,
            Error::NotExist,
            "globally present but source absent"
        );
        require_missing(case, &*empty, &added.digest).await;
    }

    {
        // Go hands Link malformed digests, a canceled context and a nil
        // source. Here a malformed digest does not parse, cancelling is
        // dropping the future, and there is no nil store.
        let case = Case("link", "invalid canceled incompatible");
        let stores = new.new_stores().await;
        let (source, target) = (stores.store("source"), stores.store("target"));
        let added = add(&*source, b"content").await.must(case, "add");
        let linker = require_linker(case, &*target);
        for d in ["", "garbage", "sha256:../invalid"] {
            check!(case, Digest::parse(d).is_err(), "{d:?} parsed");
        }
        drop(linker.link(&added.digest, &*source));
        require_missing(case, &*target, &added.digest).await;
        let foreign_stores = new.new_stores().await;
        let foreign = foreign_stores.store("source");
        add(&*foreign, b"content").await.must(case, "add abroad");
        check_err!(
            case,
            linker.link(&added.digest, &Unimplemented).await,
            Error::IncompatibleStore,
            "an unimplemented source"
        );
        require_missing(case, &*target, &added.digest).await;
        check_err!(
            case,
            linker.link(&added.digest, &*foreign).await,
            Error::IncompatibleStore,
            "a source of another pool"
        );
        require_missing(case, &*target, &added.digest).await;
    }

    {
        // Go wraps both sides in its cache, fallback and policy decorators,
        // which are not ported; a decorator that exposes the store beneath
        // stands in for them, and one that hides it is not a link source.
        let case = Case("link", "decorators and primary-only sources");
        let stores = new.new_stores().await;
        let (source, target) = (stores.store("source"), stores.store("target"));
        let added = add(&*source, b"content").await.must(case, "add");
        let wrapped_source = Exposing(Box::new(Exposing(Box::new(source.clone()))));
        let wrapped_target = Exposing(Box::new(target.clone()));
        require_linker(case, &wrapped_target)
            .link(&added.digest, &wrapped_source)
            .await
            .must(case, "link through decorators");
        stat_meta(&*target, &added.digest)
            .await
            .must(case, "stat target");
        check!(
            case,
            as_linker(&Hiding(Box::new(target.clone()))).is_none(),
            "found a Linker hidden by a decorator"
        );
        let fresh = stores.store("fresh");
        let hidden_source = Hiding(Box::new(source.clone()));
        check_err!(
            case,
            require_linker(case, &*fresh)
                .link(&added.digest, &hidden_source)
                .await,
            Error::IncompatibleStore,
            "a source behind a hiding decorator"
        );
        require_missing(case, &*fresh, &added.digest).await;
    }
}
