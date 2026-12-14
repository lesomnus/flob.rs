//! The reader `open` answers: Go's `sqlReader`, a chunk at a time.

use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll};
use std::io::{self, SeekFrom};
use std::sync::Arc;

use blocking::Task;
use diesel::sql_types::{Integer, Text};
use diesel::{OptionalExtension, RunQueryDsl, sql_query};
use futures_io::{AsyncRead, AsyncSeek};

use super::{ChunkData, Inner, SqlConnection};

/// A seekable reader of a blob's chunk rows. It keeps only the chunk under its
/// offset, loads a chunk on the blocking pool with a connection it gives back
/// at once, and seeks by arithmetic.
pub(super) struct SqlReader {
    inner: Arc<Inner>,
    blob: Arc<str>,
    size: u64,
    chunk_size: u64,
    pos: u64,
    /// The chunk in `data`, if any.
    seq: Option<u64>,
    data: Vec<u8>,
    pending: Option<(u64, Task<io::Result<Vec<u8>>>)>,
}

impl SqlReader {
    pub(super) fn new(inner: Arc<Inner>, blob: String, size: u64, chunk_size: u64) -> SqlReader {
        SqlReader {
            inner,
            blob: blob.into(),
            size,
            chunk_size,
            pos: 0,
            seq: None,
            data: Vec::new(),
            pending: None,
        }
    }
}

/// Reads chunk `seq`, which holds `want` bytes. One that is gone, because the
/// reference was erased and a reclaim took the bytes, is an error rather than
/// a short read.
fn load(inner: &Inner, blob: &str, seq: u64, want: u64) -> io::Result<Vec<u8>> {
    let at = i32::try_from(seq).map_err(|_| io::Error::other("chunk number out of range"))?;
    let row = inner
        .with("read chunk", |conn, inner| {
            let row: Option<ChunkData> = on!(conn, inner, |c, q| sql_query(&q.chunk_read)
                .bind::<Text, _>(blob)
                .bind::<Integer, _>(at)
                .get_result::<ChunkData>(c)
                .optional()?);
            Ok(row)
        })
        .map_err(|e| io::Error::other(format!("chunk {seq} of blob {blob}: {e}")))?;
    let Some(row) = row else {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!("chunk {seq} of blob {blob}: not exist"),
        ));
    };
    if row.data.len() as u64 != want {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "chunk {seq} of blob {blob} holds {} bytes; want {want}",
                row.data.len()
            ),
        ));
    }
    Ok(row.data)
}

impl AsyncRead for SqlReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        let this = &mut *self;
        if this.pos >= this.size || buf.is_empty() {
            return Poll::Ready(Ok(0));
        }
        let seq = this.pos / this.chunk_size;
        if this.seq != Some(seq) {
            if this.pending.as_ref().is_some_and(|(at, _)| *at != seq) {
                // A seek moved away from what is being read.
                this.pending = None;
            }
            if this.pending.is_none() {
                let (inner, blob) = (this.inner.clone(), this.blob.clone());
                let want = this.chunk_size.min(this.size - seq * this.chunk_size);
                this.pending = Some((
                    seq,
                    blocking::unblock(move || load(&inner, &blob, seq, want)),
                ));
            }
            let (_, task) = this.pending.as_mut().expect("a chunk is being read");
            let res = match Pin::new(task).poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(res) => res,
            };
            this.pending = None;
            this.data = res?;
            this.seq = Some(seq);
        }
        let from = (this.pos - seq * this.chunk_size) as usize;
        let n = buf.len().min(this.data.len() - from);
        buf[..n].copy_from_slice(&this.data[from..from + n]);
        this.pos += n as u64;
        Poll::Ready(Ok(n))
    }
}

impl AsyncSeek for SqlReader {
    fn poll_seek(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        pos: SeekFrom,
    ) -> Poll<io::Result<u64>> {
        let (base, offset) = match pos {
            SeekFrom::Start(n) => {
                self.pos = n;
                return Poll::Ready(Ok(n));
            }
            SeekFrom::End(n) => (self.size, n),
            SeekFrom::Current(n) => (self.pos, n),
        };
        Poll::Ready(match base.checked_add_signed(offset) {
            Some(n) => {
                self.pos = n;
                Ok(n)
            }
            None => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid seek to a negative or overflowing position",
            )),
        })
    }
}
