//! Go's `flobtest.Walk`, `flobtest.Namespaces`,
//! `flobtest.EnumerationCancellation` and `flobtest.Added`.

use core::time::Duration;
use std::collections::{HashMap, HashSet};

use super::*;
use crate::io::next;
use crate::{Algorithm, Error, SystemTime, Walker, as_linker, as_namespacer, as_walker};

fn require_walker(case: Case, store: &dyn Store) -> &dyn Walker {
    match as_walker(store) {
        Some(w) => w,
        None => panic!("{case}: missing Walker"),
    }
}

/// Holds a pool to [`Walker`]: a walk yields every reference of its own
/// namespace once, with its size and labels, can be run again, and yields
/// nothing once they are erased (Go's `flobtest.Walk`).
pub async fn walk(new: &impl NewStores) {
    let case = Case("walk", "walk");
    let stores = new.new_stores().await;
    let source = stores.store("source");
    let walker = require_walker(case, &*source);
    let missing = stores.store("missing");
    if let Some(item) = next(&mut require_walker(case, &*missing).walk()).await {
        panic!("{case}: empty walk yielded {item:?}");
    }
    let mut expected = HashMap::new();
    for (i, algorithm) in Algorithm::ALL.into_iter().enumerate() {
        let content = i.to_string().repeat(5 + i);
        let meta = AddMeta {
            digest: Some(algorithm.digest(content.as_bytes())),
            labels: labels([("Owner", i.to_string().as_str())]),
            ..AddMeta::default()
        };
        let m = add_with(&*source, meta, content.as_bytes())
            .await
            .must(case, "add");
        expected.insert(m.digest.clone(), m);
    }
    add(&*stores.store("other"), b"not in source")
        .await
        .must(case, "add to other");

    // Dropping one walk early leaves the next one whole.
    {
        let mut early = walker.walk();
        match next(&mut early).await {
            Some(Ok(_)) => {}
            other => panic!("{case}: early walk: {other:?}"),
        }
    }
    for _ in 0..2 {
        let mut seen = HashSet::new();
        let mut items = walker.walk();
        while let Some(item) = next(&mut items).await {
            let mut info = item.must(case, "walk");
            let d = info.digest().clone();
            let Some(m) = expected.get(&d) else {
                panic!("{case}: unexpected digest {d}");
            };
            check!(case, seen.insert(d.clone()), "duplicate digest {d}");
            let l = info.labels().await.must(case, "labels");
            let size = size_of(case, &mut info).await;
            check!(
                case,
                size == m.size && l.get("Owner") == m.labels.get("Owner"),
                "info mismatch: {d} {size} {l:?}"
            );
        }
        check!(
            case,
            seen.len() == expected.len(),
            "walk count {}",
            seen.len()
        );
    }
    for d in expected.keys() {
        source.erase(d).await.must(case, "erase");
    }
    if let Some(item) = next(&mut walker.walk()).await {
        panic!("{case}: erased walk yielded {item:?}");
    }
}

/// Holds a pool to [`crate::Namespacer`]: it yields every namespace with at
/// least one reference, by its original ID, once, and no namespace that was only
/// used or whose references were all erased (Go's `flobtest.Namespaces`).
pub async fn namespaces(new: &impl NewStores) {
    let case = Case("namespaces", "namespaces");
    let stores = new.new_stores().await;
    let Some(ns) = as_namespacer(&stores) else {
        panic!("{case}: missing Namespacer");
    };
    let _ = stores.store("never written");
    if let Some(item) = next(&mut ns.namespaces()).await {
        panic!("{case}: empty namespaces yielded {item:?}");
    }
    let expected: HashSet<&str> = ["", "a/b", "~", "plain", "한글"].into_iter().collect();
    for id in &expected {
        add(&*stores.store(id), b"content").await.must(case, "add");
    }
    let erased = stores.store("erased");
    let m = add(&*erased, b"content").await.must(case, "add");
    erased.erase(&m.digest).await.must(case, "erase");
    {
        let mut early = ns.namespaces();
        if let Some(Err(e)) = next(&mut early).await {
            panic!("{case}: early namespaces: {e:?}");
        }
    }
    for _ in 0..2 {
        let mut seen = HashSet::new();
        let mut items = ns.namespaces();
        while let Some(item) = next(&mut items).await {
            let id = item.must(case, "namespaces");
            check!(
                case,
                expected.contains(id.as_str()) && seen.insert(id.clone()),
                "unexpected or duplicate namespace {id:?}"
            );
        }
        check!(
            case,
            seen.len() == expected.len(),
            "namespace count {}",
            seen.len()
        );
    }
}

/// Holds a pool's walk and namespaces to cancellation (Go's
/// `flobtest.EnumerationCancellation`).
///
/// Go cancels the context before the loop, or after the first entry, and wants
/// the context's error once. A Rust enumeration is cancelled by dropping its
/// stream, which yields nothing more by construction; what is left to check is
/// that dropping one -- before it is polled, or after its first entry -- leaves
/// the pool whole for the next.
pub async fn enumeration_cancellation(new: &impl NewStores) {
    let case = Case("enumeration_cancellation", "enumeration cancellation");
    let stores = new.new_stores().await;
    for id in ["a", "b", "c"] {
        for content in ["one", "two", "three"] {
            add(&*stores.store(id), content.as_bytes())
                .await
                .must(case, "add");
        }
    }
    let a = stores.store("a");
    let walker = require_walker(case, &*a);
    let Some(ns) = as_namespacer(&stores) else {
        panic!("{case}: missing Namespacer");
    };
    for before in [true, false] {
        let mut items = walker.walk();
        if !before {
            next(&mut items).await.expect("an entry").must(case, "walk");
        }
        drop(items);
        let mut count = 0;
        let mut items = walker.walk();
        while let Some(item) = next(&mut items).await {
            item.must(case, "walk after a dropped walk");
            count += 1;
        }
        check!(
            case,
            count == 3,
            "walk after a dropped walk: {count} entries"
        );

        let mut ids = ns.namespaces();
        if !before {
            next(&mut ids)
                .await
                .expect("a namespace")
                .must(case, "namespaces");
        }
        drop(ids);
        let mut count = 0;
        let mut ids = ns.namespaces();
        while let Some(item) = next(&mut ids).await {
            item.must(case, "namespaces after dropped namespaces");
            count += 1;
        }
        check!(
            case,
            count == 3,
            "namespaces after dropped namespaces: {count}"
        );
    }
}

async fn added_at(case: Case, info: &mut Info) -> SystemTime {
    info.added().await.must(case, "added")
}

async fn walked_at(case: Case, store: &dyn Store, d: &Digest) -> SystemTime {
    let mut items = require_walker(case, store).walk();
    while let Some(item) = next(&mut items).await {
        let mut info = item.must(case, "walk");
        if info.digest() == d {
            return added_at(case, &mut info).await;
        }
    }
    panic!("{case}: walk missed {d}")
}

/// `t` truncated to the whole second, as S3 reports `Last-Modified` from `HEAD`.
fn whole_second(t: SystemTime) -> SystemTime {
    let since = t.duration_since(SystemTime::UNIX_EPOCH).unwrap_or_default();
    SystemTime::UNIX_EPOCH + Duration::from_secs(since.as_secs())
}

fn within(case: Case, what: &str, at: SystemTime, before: SystemTime, after: SystemTime) {
    check!(
        case,
        at >= whole_second(before) && at <= after,
        "{what} added = {at:?}; want within [{before:?}, {after:?}]"
    );
}

/// Waits `d` by the clock, without an executor's timer: the kit runs under any.
fn spin(d: Duration) {
    let until = SystemTime::now() + d;
    while SystemTime::now() < until {
        core::hint::spin_loop();
    }
}

/// Holds a pool to [`Info::added`] as stat, open and walk report it: an add and
/// a link set it, a duplicate add keeps it, and a label moves it (Go's
/// `flobtest.Added`).
pub async fn added(new: &impl NewStores) {
    let case = Case("added", "added");
    let stores = new.new_stores().await;
    let source = stores.store("source");
    let before = SystemTime::now();
    let m = add(&*source, b"content").await.must(case, "add");
    let after = SystemTime::now();
    let mut info = source.stat(&m.digest).await.must(case, "stat");
    within(case, "stat", added_at(case, &mut info).await, before, after);
    let (reader, mut opened) = source.open(&m.digest).await.must(case, "open");
    drop(reader);
    within(
        case,
        "open",
        added_at(case, &mut opened).await,
        before,
        after,
    );
    let first = walked_at(case, &*source, &m.digest).await;
    within(case, "walk", first, before, after);

    // A duplicate add keeps the time; a label advances it. A pool may keep
    // the time in whole seconds (an S3 service may list `LastModified` so;
    // versitygw and SeaweedFS do): then the label waits for the next second,
    // or it could not be told from the add.
    spin(Duration::from_millis(20));
    if first == whole_second(first) {
        let next = first + Duration::from_secs(1);
        spin(next.duration_since(SystemTime::now()).unwrap_or_default());
    }
    check_err!(
        case,
        add(&*source, b"content").await,
        Error::AlreadyExists(_),
        "duplicate add"
    );
    let got = walked_at(case, &*source, &m.digest).await;
    check!(
        case,
        got == first,
        "a duplicate add moved added from {first:?} to {got:?}"
    );
    source
        .label(&m.digest, labels([("Version", "2")]))
        .await
        .must(case, "label");
    let got = walked_at(case, &*source, &m.digest).await;
    check!(
        case,
        got > first && got <= SystemTime::now(),
        "label added = {got:?}; previous {first:?}"
    );

    let linked = stores.store("linked");
    let Some(linker) = as_linker(&*linked) else {
        panic!("{case}: the store does not expose Linker");
    };
    let before = SystemTime::now();
    linker.link(&m.digest, &*source).await.must(case, "link");
    within(
        case,
        "link",
        walked_at(case, &*linked, &m.digest).await,
        before,
        SystemTime::now(),
    );
}
