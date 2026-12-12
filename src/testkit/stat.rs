//! Go's `flobtest.Stat`, `flobtest.NamespaceIsolation` and
//! `flobtest.ReclaimRefusesNoGrace`.

use core::time::Duration;

use super::*;
use crate::{Error, as_reclaimer};

/// Holds a pool to [`Store::stat`]: a missing digest is [`Error::NotExist`],
/// and an added blob, empty or not, is seen with its size by its own store
/// only, until it is erased (Go's `flobtest.Stat`).
///
/// Go also stats `""`, `"../invalid"` and `"sha256:bad"` and wants
/// `ErrNotExist`; here those are not digests, and the case checks that they
/// do not parse.
pub async fn stat(new: &impl NewStores) {
    let case = Case("stat", "stat");
    let stores = new.new_stores().await;
    let s = stores.store("a");
    check_err!(
        case,
        s.stat(&digest_nil()).await,
        Error::NotExist,
        "stat of a digest never added"
    );
    for d in ["", "../invalid", "sha256:bad"] {
        check!(case, Digest::parse(d).is_err(), "{d:?} parsed");
    }
    for content in ["hello", ""] {
        let m = add_labeled(&*s, labels([("Test", "label")]), content.as_bytes())
            .await
            .must(case, "add");
        let mut info = s.stat(&m.digest).await.must(case, "stat");
        check!(
            case,
            info.digest() == &m.digest,
            "stat digest {}",
            info.digest()
        );
        check!(
            case,
            size_of(case, &mut info).await == content.len() as u64,
            "stat size of {content:?}"
        );
        check_err!(
            case,
            stores.store("b").stat(&m.digest).await,
            Error::NotExist,
            "cross-store stat"
        );
        s.erase(&m.digest).await.must(case, "erase");
        check_err!(
            case,
            s.stat(&m.digest).await,
            Error::NotExist,
            "stat after erase"
        );
    }
}

/// A label value that names a namespace, whatever bytes its ID holds (Go's `owner`).
fn owner(id: &str) -> String {
    let mut s = String::from("id-");
    for b in id.bytes() {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

/// Holds a pool to namespace IDs that are not plain names -- empty, dots,
/// slashes, a NUL byte, `~`, device names, non-ASCII -- each one a store of
/// its own that sees only its own blob and labels (Go's
/// `flobtest.NamespaceIsolation`).
pub async fn namespace_isolation(new: &impl NewStores) {
    let case = Case("namespace_isolation", "namespace isolation");
    let stores = new.new_stores().await;
    let d = Digest::from_bytes(b"content");
    for id in NAMESPACE_IDS {
        let s = stores.store(id);
        check_err!(
            case,
            s.stat(&d).await,
            Error::NotExist,
            format!("namespace {id:?} not isolated")
        );
        let mut l = Labels::new();
        l.set("Owner", owner(id));
        add_labeled(&*s, l, b"content")
            .await
            .must(case, &format!("add {id:?}"));
    }
    for id in NAMESPACE_IDS {
        let s = stores.store(id);
        let (mut r, mut info) = s.open(&d).await.must(case, &format!("open {id:?}"));
        check!(
            case,
            read_all(case, &mut r).await == b"content",
            "content {id:?}"
        );
        drop(r);
        let l = info.labels().await.must(case, "labels");
        check!(
            case,
            l.get("Owner") == Some(owner(id).as_str()),
            "labels {id:?}: {l:?}"
        );
        s.label(&d, labels([("Owner", "updated")]))
            .await
            .must(case, &format!("label {id:?}"));
        let mut info = s.stat(&d).await.must(case, &format!("stat {id:?}"));
        let l = info.labels().await.must(case, "labels");
        check!(
            case,
            l.get("Owner") == Some("updated"),
            "updated labels {id:?}: {l:?}"
        );
        s.erase(&d).await.must(case, &format!("erase {id:?}"));
    }
}

/// Holds a pool's [`crate::Reclaimer`] to refusing a grace of nothing, which
/// would take a blob an add is still committing (Go's
/// `flobtest.ReclaimRefusesNoGrace`). Go also tries a negative grace, which a
/// [`Duration`] cannot be.
pub async fn reclaim_refuses_no_grace(new: &impl NewStores) {
    let case = Case("reclaim_refuses_no_grace", "reclaim refuses no grace");
    let stores = new.new_stores().await;
    let Some(reclaimer) = as_reclaimer(&stores) else {
        panic!("{case}: missing Reclaimer");
    };
    match reclaimer.reclaim(Duration::ZERO).await {
        Err(e) => check!(
            case,
            e.removed == 0 && matches!(e.error, Error::NoGrace),
            "a grace of zero: {e:?}"
        ),
        Ok(n) => panic!("{case}: a grace of zero reclaimed {n}"),
    }
}
