//! A large blob through the file system backend in flat memory: a 256 MiB
//! add from a stream, reads of ranges after seeks, and a whole read, with the
//! process's peak resident memory reported (`VmHWM`). Its own test binary, so
//! the peak is this test's.
#![cfg(unix)]

mod common;

use std::io::SeekFrom;
use std::pin::Pin;
use std::task::{Context, Poll};

use flob::{AddMeta, AsyncRead, AsyncSeek, Digest, FsStores, Store};
use futures_executor::block_on;

const SIZE: u64 = 256 * 1024 * 1024;

/// Byte `i` of the blob, without holding it.
fn byte_at(i: u64) -> u8 {
    let mut z = (i / 8).wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^= z >> 31;
    z.to_le_bytes()[(i % 8) as usize]
}

/// The blob, generated as it is read.
struct Generated {
    at: u64,
}

impl AsyncRead for Generated {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<std::io::Result<usize>> {
        let n = (buf.len() as u64).min(SIZE - self.at) as usize;
        for (k, b) in buf[..n].iter_mut().enumerate() {
            *b = byte_at(self.at + k as u64);
        }
        self.at += n as u64;
        Poll::Ready(Ok(n))
    }
}

/// `VmHWM` and `VmRSS` of this process, in KiB.
fn memory() -> (u64, u64) {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let field = |name: &str| {
        status
            .lines()
            .find_map(|l| l.strip_prefix(name))
            .and_then(|v| v.trim().trim_end_matches(" kB").trim().parse().ok())
            .unwrap_or(0)
    };
    (field("VmHWM:"), field("VmRSS:"))
}

async fn read_exact<R: AsyncRead + Unpin + ?Sized>(r: &mut R, buf: &mut [u8]) {
    let mut got = 0;
    while got < buf.len() {
        let n = core::future::poll_fn(|cx| Pin::new(&mut *r).poll_read(cx, &mut buf[got..]))
            .await
            .unwrap();
        assert!(n > 0, "early end at {got}");
        got += n;
    }
}

#[test]
fn a_large_blob_in_flat_memory() {
    let tmp = common::TempRoot::new("large");
    let stores = FsStores::new(tmp.path());
    let s = stores.fs_store("large");
    let before = memory();

    let mut hasher = flob::Algorithm::Sha256.hasher();
    let mut buf = vec![0u8; 1024 * 1024];
    let mut g = Generated { at: 0 };
    while g.at < SIZE {
        let n = block_on(core::future::poll_fn(|cx| {
            Pin::new(&mut g).poll_read(cx, &mut buf)
        }))
        .unwrap();
        hasher.update(&buf[..n]);
    }
    let want: Digest = hasher.finalize();

    let started = std::time::Instant::now();
    let m = block_on(s.add(
        AddMeta {
            digest: Some(want.clone()),
            ..AddMeta::default()
        },
        &mut Generated { at: 0 },
    ))
    .unwrap();
    let added_in = started.elapsed();
    assert_eq!((m.digest.clone(), m.size), (want.clone(), SIZE));
    let after_add = memory();

    block_on(async {
        let (mut r, mut info) = s.open(&m.digest).await.unwrap();
        assert_eq!(info.size().await.unwrap(), SIZE);
        for (at, len) in [
            (0, 4096),
            (1, 1),
            (SIZE / 2 - 3, 1024 * 1024),
            (SIZE - 1000, 1000),
            (12_345_678, 300_000),
            (7, 70_000),
        ] {
            let pos =
                core::future::poll_fn(|cx| Pin::new(&mut r).poll_seek(cx, SeekFrom::Start(at)))
                    .await
                    .unwrap();
            assert_eq!(pos, at);
            let mut got = vec![0u8; len];
            read_exact(&mut r, &mut got).await;
            let want: Vec<u8> = (at..at + len as u64).map(byte_at).collect();
            assert!(got == want, "range at {at} of {len}");
        }
        let end = core::future::poll_fn(|cx| Pin::new(&mut r).poll_seek(cx, SeekFrom::End(-10)))
            .await
            .unwrap();
        assert_eq!(end, SIZE - 10);

        // The whole blob again, through a small buffer.
        core::future::poll_fn(|cx| Pin::new(&mut r).poll_seek(cx, SeekFrom::Start(0)))
            .await
            .unwrap();
        let mut hasher = flob::Algorithm::Sha256.hasher();
        let mut buf = vec![0u8; 64 * 1024];
        let mut total = 0u64;
        loop {
            let n = core::future::poll_fn(|cx| Pin::new(&mut r).poll_read(cx, &mut buf))
                .await
                .unwrap();
            if n == 0 {
                break;
            }
            hasher.update(&buf[..n]);
            total += n as u64;
        }
        assert_eq!(total, SIZE);
        assert_eq!(hasher.finalize(), want);
    });
    let after_read = memory();
    eprintln!(
        "256 MiB: added in {added_in:?}; VmHWM/VmRSS KiB before {before:?}, after add {after_add:?}, after reads {after_read:?}"
    );
    // A few buffers of a MiB at most: the blob is never held.
    assert!(
        after_read.0 < before.0 + 48 * 1024,
        "peak memory grew by {} KiB",
        after_read.0 - before.0
    );
}
