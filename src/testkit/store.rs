//! Go's `flobtest.Store`.

use futures_io::SeekFrom;

use super::*;
use crate::{Algorithm, Error};

/// Holds a pool to the basics of [`Store`]: add, stat, open, label and erase,
/// digests of every supported algorithm, and isolation of one store's
/// references, labels and erasures from another's (Go's `flobtest.Store`).
pub async fn store(new: &impl NewStores) {
    let fresh = move || async move { new.new_stores().await.store("test") };

    {
        let case = Case("store", "add then stat");
        let s = fresh().await;
        let added = add_labeled(&*s, labels([("Foo", "bar")]), DATA)
            .await
            .must(case, "add");
        check!(
            case,
            added.digest == Digest::from_bytes(DATA),
            "digest {}",
            added.digest
        );
        check!(
            case,
            added.labels.raw("Foo") == Some(&["bar".to_owned()][..]),
            "labels {:?}",
            added.labels
        );
        let got = stat_meta(&*s, &added.digest).await.must(case, "stat");
        check!(
            case,
            got.digest == added.digest,
            "stat digest {}",
            got.digest
        );
        check!(
            case,
            got.labels.raw("Foo") == Some(&["bar".to_owned()][..]),
            "stat labels {:?}",
            got.labels
        );
    }

    for algorithm in [Algorithm::Sha384, Algorithm::Sha512] {
        let case = Case(
            "store",
            if algorithm == Algorithm::Sha384 {
                "sha384 lifecycle"
            } else {
                "sha512 lifecycle"
            },
        );
        let s = fresh().await;
        let d = algorithm.digest(DATA);
        let m = add_with(
            &*s,
            AddMeta {
                digest: Some(d.clone()),
                labels: labels([("Foo", "bar")]),
                ..AddMeta::default()
            },
            DATA,
        )
        .await
        .must(case, "add");
        check!(case, m.digest == d, "add digest {}", m.digest);
        let got = stat_meta(&*s, &d).await.must(case, "stat");
        check!(
            case,
            got.digest == d && got.size == DATA.len() as u64,
            "stat {got:?}"
        );
        check!(case, got.labels == m.labels, "stat labels {:?}", got.labels);
        let (mut r, opened) = s.open(&d).await.must(case, "open");
        check!(case, read_all(case, &mut r).await == DATA, "open bytes");
        check!(
            case,
            opened.digest() == &d,
            "open digest {}",
            opened.digest()
        );
        check_err!(
            case,
            add_with(
                &*s,
                AddMeta {
                    digest: Some(d.clone()),
                    ..AddMeta::default()
                },
                DATA
            )
            .await,
            Error::AlreadyExists(_),
            "duplicate add"
        );
        s.label(&d, labels([("Foo", "updated")]))
            .await
            .must(case, "label");
        let got = stat_meta(&*s, &d).await.must(case, "stat after label");
        check!(
            case,
            got.labels == labels([("Foo", "updated")]),
            "labels after label {:?}",
            got.labels
        );
        let canonical = add(&*s, DATA).await.must(case, "canonical add");
        check!(
            case,
            canonical.digest == Digest::from_bytes(DATA),
            "canonical digest {}",
            canonical.digest
        );
        s.erase(&d).await.must(case, "erase");
        check_err!(
            case,
            stat_meta(&*s, &d).await,
            Error::NotExist,
            "stat after erase"
        );
        stat_meta(&*s, &canonical.digest)
            .await
            .must(case, "the canonical blob survives");
    }

    for algorithm in [Algorithm::Sha384, Algorithm::Sha512] {
        let case = Case(
            "store",
            if algorithm == Algorithm::Sha384 {
                "sha384 mismatch"
            } else {
                "sha512 mismatch"
            },
        );
        let s = fresh().await;
        let d = algorithm.digest(b"different content");
        check_err!(
            case,
            add_with(
                &*s,
                AddMeta {
                    digest: Some(d.clone()),
                    ..AddMeta::default()
                },
                DATA
            )
            .await,
            Error::DigestMismatch,
            "add"
        );
        check_err!(
            case,
            stat_meta(&*s, &d).await,
            Error::NotExist,
            "stat of the claimed digest"
        );
        check_err!(
            case,
            stat_meta(&*s, &algorithm.digest(DATA)).await,
            Error::NotExist,
            "stat of the real digest"
        );
    }

    {
        // Go hands these to Add; here they are refused before any store sees them.
        let case = Case("store", "invalid digest returns an error");
        for d in ["unknown:abcd", "sha512:abcd", "malformed"] {
            check!(case, Digest::parse(d).is_err(), "{d:?} parsed");
        }
    }

    {
        let case = Case("store", "add duplicate returns digest and ErrAlreadyExists");
        let s = fresh().await;
        let m = add(&*s, DATA).await.must(case, "add");
        match add(&*s, DATA).await {
            Err(Error::AlreadyExists(d)) => check!(case, d == m.digest, "duplicate names {d}"),
            other => panic!("{case}: duplicate add: {other:?}"),
        }
    }

    {
        let case = Case("store", "stat missing returns ErrNotExist");
        let s = fresh().await;
        check_err!(
            case,
            stat_meta(&*s, &digest_nil()).await,
            Error::NotExist,
            "stat"
        );
    }

    {
        let case = Case("store", "add with matching digest succeeds");
        let s = fresh().await;
        let d = Digest::from_bytes(DATA);
        let added = add_with(
            &*s,
            AddMeta {
                digest: Some(d.clone()),
                ..AddMeta::default()
            },
            DATA,
        )
        .await
        .must(case, "add");
        check!(case, added.digest == d, "digest {}", added.digest);
        let got = stat_meta(&*s, &d).await.must(case, "stat");
        check!(case, got.digest == d, "stat digest {}", got.digest);
    }

    {
        let case = Case(
            "store",
            "add with mismatched digest returns ErrDigestMismatch",
        );
        let s = fresh().await;
        check_err!(
            case,
            add_with(
                &*s,
                AddMeta {
                    digest: Some(digest_nil()),
                    ..AddMeta::default()
                },
                DATA
            )
            .await,
            Error::DigestMismatch,
            "add"
        );
        check_err!(
            case,
            stat_meta(&*s, &Digest::from_bytes(DATA)).await,
            Error::NotExist,
            "the failed add stored nothing"
        );
    }

    {
        let case = Case(
            "store",
            "add pre-supplied digest of existing returns ErrAlreadyExists",
        );
        let s = fresh().await;
        let m = add(&*s, DATA).await.must(case, "add");
        match add_with(
            &*s,
            AddMeta {
                digest: Some(m.digest.clone()),
                ..AddMeta::default()
            },
            DATA,
        )
        .await
        {
            Err(Error::AlreadyExists(d)) => check!(case, d == m.digest, "duplicate names {d}"),
            other => panic!("{case}: duplicate add: {other:?}"),
        }
    }

    {
        // Not a case of Go's kit, but Go's Store.Add documents it: with a digest
        // given, a duplicate is found before the reader is read.
        let case = Case(
            "store",
            "add pre-supplied digest of existing leaves the reader unread",
        );
        let s = fresh().await;
        let m = add(&*s, DATA).await.must(case, "add");
        let mut r: &[u8] = DATA;
        check_err!(
            case,
            s.add(
                AddMeta {
                    digest: Some(m.digest.clone()),
                    ..AddMeta::default()
                },
                &mut r
            )
            .await,
            Error::AlreadyExists(_),
            "duplicate add"
        );
        check!(
            case,
            r.len() == DATA.len(),
            "the reader was read: {} bytes left",
            r.len()
        );
    }

    {
        let case = Case("store", "open content matches the requested digest");
        let s = fresh().await;
        let m = add(&*s, DATA).await.must(case, "add");
        let got = open_all(case, &*s, &m.digest).await;
        check!(
            case,
            Digest::from_bytes(&got) == m.digest,
            "content hashes to another digest"
        );
    }

    {
        let case = Case("store", "erase then re-add succeeds");
        let s = fresh().await;
        let m = add(&*s, DATA).await.must(case, "add");
        s.erase(&m.digest).await.must(case, "erase");
        check_err!(
            case,
            stat_meta(&*s, &m.digest).await,
            Error::NotExist,
            "stat after erase"
        );
        let m2 = add(&*s, DATA).await.must(case, "re-add");
        check!(case, m2.digest == m.digest, "re-add digest {}", m2.digest);
        let got = stat_meta(&*s, &m2.digest)
            .await
            .must(case, "stat after re-add");
        check!(case, got.digest == m.digest, "stat digest {}", got.digest);
    }

    {
        let case = Case("store", "add empty content roundtrips");
        let s = fresh().await;
        let m = add(&*s, b"").await.must(case, "add");
        check!(case, m.size == 0, "size {}", m.size);
        let (mut r, mut info) = s.open(&m.digest).await.must(case, "open");
        check!(case, size_of(case, &mut info).await == 0, "open size");
        check!(case, read_all(case, &mut r).await.is_empty(), "open bytes");
    }

    {
        let case = Case("store", "returned labels are isolated from the stored copy");
        let s = fresh().await;
        let added = add_labeled(&*s, labels([("Media-Type", "text/plain")]), DATA)
            .await
            .must(case, "add");
        let mut got = stat_meta(&*s, &added.digest).await.must(case, "stat");
        if let Some(vs) = got.labels.raw_mut("Media-Type") {
            vs[0] = "MUTATED".to_owned();
        }
        let again = stat_meta(&*s, &added.digest).await.must(case, "stat again");
        check!(
            case,
            again.labels.get("Media-Type") == Some("text/plain"),
            "labels {:?}",
            again.labels
        );
    }

    {
        let case = Case("store", "open returns same content after add");
        let s = fresh().await;
        let m = add(&*s, DATA).await.must(case, "add");
        check!(
            case,
            open_all(case, &*s, &m.digest).await == DATA,
            "open bytes"
        );
    }

    {
        // Not a case of Go's kit: what open answers seeks, so a range is served.
        let case = Case("store", "open seeks");
        let s = fresh().await;
        let m = add(&*s, DATA).await.must(case, "add");
        let (mut r, _) = s.open(&m.digest).await.must(case, "open");
        let at = io::seek(&mut r, SeekFrom::Start(7))
            .await
            .must(case, "seek");
        check!(case, at == 7, "seek to 7 answered {at}");
        let mut four = [0u8; 4];
        let mut got = 0;
        while got < four.len() {
            let n = io::read(&mut r, &mut four[got..]).await.must(case, "read");
            check!(case, n > 0, "early end");
            got += n;
        }
        check!(case, &four == b"with", "range bytes {:?}", four);
        let at = io::seek(&mut r, SeekFrom::End(-6))
            .await
            .must(case, "seek from end");
        check!(
            case,
            at == DATA.len() as u64 - 6,
            "seek from end answered {at}"
        );
        check!(
            case,
            read_all(case, &mut r).await == b"Cheese",
            "tail bytes"
        );
        let at = io::seek(&mut r, SeekFrom::Current(-6))
            .await
            .must(case, "seek back");
        check!(case, at == DATA.len() as u64 - 6, "seek back answered {at}");
        check!(
            case,
            read_all(case, &mut r).await == b"Cheese",
            "tail bytes again"
        );
        let at = io::seek(&mut r, SeekFrom::Start(0))
            .await
            .must(case, "rewind");
        check!(case, at == 0, "rewind answered {at}");
        check!(
            case,
            read_all(case, &mut r).await == DATA,
            "all bytes after rewind"
        );
    }

    {
        let case = Case("store", "label updates blob labels");
        let s = fresh().await;
        let init = labels([("Media-Type", "text/plain"), ("Version", "1")]);
        let added = add_labeled(&*s, init.clone(), DATA).await.must(case, "add");
        let got = stat_meta(&*s, &added.digest).await.must(case, "stat");
        check!(
            case,
            got.labels.get("Media-Type") == init.get("Media-Type")
                && got.labels.get("Version") == init.get("Version"),
            "labels {:?}",
            got.labels
        );
        let updated = labels([
            ("Media-Type", "application/json"),
            ("Version", "2"),
            ("Author", "test"),
        ]);
        s.label(&added.digest, updated.clone())
            .await
            .must(case, "label");
        let got = stat_meta(&*s, &added.digest)
            .await
            .must(case, "stat after label");
        for key in ["Media-Type", "Version", "Author"] {
            check!(
                case,
                got.labels.get(key) == updated.get(key),
                "{key}: {:?}",
                got.labels
            );
        }
    }

    {
        let case = Case("store", "label on missing blob returns ErrNotExist");
        let s = fresh().await;
        check_err!(
            case,
            s.label(&digest_nil(), labels([("foo", "bar")])).await,
            Error::NotExist,
            "label"
        );
    }

    {
        let case = Case("store", "erase on missing blob does not return error");
        let s = fresh().await;
        s.erase(&digest_nil()).await.must(case, "erase");
    }

    {
        let case = Case("store", "stat across stores returns ErrNotExist");
        let stores = new.new_stores().await;
        let (s1, s2) = (stores.store("a"), stores.store("b"));
        let added = add(&*s1, DATA).await.must(case, "add");
        check_err!(
            case,
            stat_meta(&*s2, &added.digest).await,
            Error::NotExist,
            "stat"
        );
    }

    {
        let case = Case("store", "open across stores returns ErrNotExist");
        let stores = new.new_stores().await;
        let (s1, s2) = (stores.store("a"), stores.store("b"));
        let added = add(&*s1, DATA).await.must(case, "add");
        check_err!(
            case,
            s2.open(&added.digest).await.map(|(_, info)| info),
            Error::NotExist,
            "open"
        );
    }

    {
        let case = Case("store", "label across stores returns ErrNotExist");
        let stores = new.new_stores().await;
        let (s1, s2) = (stores.store("a"), stores.store("b"));
        let added = add(&*s1, DATA).await.must(case, "add");
        check_err!(
            case,
            s2.label(&added.digest, labels([("foo", "bar")])).await,
            Error::NotExist,
            "label"
        );
    }

    {
        let case = Case("store", "erase does not remove blob from other store");
        let stores = new.new_stores().await;
        let (s1, s2) = (stores.store("a"), stores.store("b"));
        let added = add(&*s1, DATA).await.must(case, "add");
        s2.erase(&added.digest).await.must(case, "erase");
        stat_meta(&*s1, &added.digest)
            .await
            .must(case, "stat in the store that has it");
    }

    {
        let case = Case("store", "duplicate check is scoped to each store");
        let stores = new.new_stores().await;
        let (s1, s2) = (stores.store("a"), stores.store("b"));
        add(&*s1, DATA).await.must(case, "add to a");
        add(&*s2, DATA).await.must(case, "add to b");
        check_err!(
            case,
            add(&*s1, DATA).await,
            Error::AlreadyExists(_),
            "duplicate in a"
        );
        check_err!(
            case,
            add(&*s2, DATA).await,
            Error::AlreadyExists(_),
            "duplicate in b"
        );
    }

    {
        let case = Case("store", "same digest labels are isolated by store");
        let stores = new.new_stores().await;
        let (s1, s2) = (stores.store("a"), stores.store("b"));
        let m1 = add(&*s1, DATA).await.must(case, "add to a");
        let m2 = add(&*s2, DATA).await.must(case, "add to b");
        check!(case, m1.digest == m2.digest, "digests differ");
        let la = labels([("Media-Type", "text/plain"), ("Repo", "a")]);
        let lb = labels([("Media-Type", "application/json"), ("Repo", "b")]);
        s1.label(&m1.digest, la.clone()).await.must(case, "label a");
        s2.label(&m2.digest, lb.clone()).await.must(case, "label b");
        let got_a = stat_meta(&*s1, &m1.digest).await.must(case, "stat a");
        let got_b = stat_meta(&*s2, &m2.digest).await.must(case, "stat b");
        for key in ["Media-Type", "Repo"] {
            check!(
                case,
                got_a.labels.get(key) == la.get(key),
                "a {key}: {:?}",
                got_a.labels
            );
            check!(
                case,
                got_b.labels.get(key) == lb.get(key),
                "b {key}: {:?}",
                got_b.labels
            );
        }
    }
}
