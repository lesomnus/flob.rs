//! The byte streams of `add` and `open`, on `futures-io`'s traits.

use core::future::poll_fn;
use core::pin::Pin;

use futures_io::{AsyncRead, AsyncSeek, SeekFrom};

use crate::MaybeSend;

/// What [`crate::Store::add`] reads a blob from: any `futures-io` reader, of a
/// length known or not. `&[u8]` is one.
pub trait Source: AsyncRead + Unpin + MaybeSend {}
impl<T: AsyncRead + Unpin + MaybeSend + ?Sized> Source for T {}

/// What [`crate::Store::open`] answers: a reader of the blob that seeks, so a
/// caller serves a range by seeking to its start and reading its length.
/// Closing it is dropping it.
pub trait BlobReader: AsyncRead + AsyncSeek + Unpin + MaybeSend {}
impl<T: AsyncRead + AsyncSeek + Unpin + MaybeSend + ?Sized> BlobReader for T {}

/// Reads once into `buf`, retrying an interrupted read.
pub(crate) async fn read<R: AsyncRead + Unpin + ?Sized>(
    r: &mut R,
    buf: &mut [u8],
) -> std::io::Result<usize> {
    loop {
        match poll_fn(|cx| Pin::new(&mut *r).poll_read(cx, buf)).await {
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            res => return res,
        }
    }
}

/// Reads to the end.
#[cfg_attr(not(feature = "testkit"), allow(dead_code))]
pub(crate) async fn read_to_end<R: AsyncRead + Unpin + ?Sized>(
    r: &mut R,
) -> std::io::Result<Vec<u8>> {
    let mut out = Vec::new();
    let mut buf = [0u8; 8192];
    loop {
        let n = read(r, &mut buf).await?;
        if n == 0 {
            return Ok(out);
        }
        out.extend_from_slice(&buf[..n]);
    }
}

/// Seeks.
#[cfg_attr(not(feature = "testkit"), allow(dead_code))]
pub(crate) async fn seek<R: AsyncSeek + Unpin + ?Sized>(
    r: &mut R,
    pos: SeekFrom,
) -> std::io::Result<u64> {
    poll_fn(|cx| Pin::new(&mut *r).poll_seek(cx, pos)).await
}

/// The next item of a stream.
#[cfg_attr(not(feature = "testkit"), allow(dead_code))]
pub(crate) async fn next<S: futures_core::Stream + Unpin + ?Sized>(s: &mut S) -> Option<S::Item> {
    poll_fn(|cx| Pin::new(&mut *s).poll_next(cx)).await
}
