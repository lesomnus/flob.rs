//! The reader `open` answers: positional reads of the blob's file on the
//! blocking pool, a bounded window at a time.

use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll};
use std::fs::File;
use std::io::{self, SeekFrom};
use std::os::unix::fs::FileExt;
use std::sync::Arc;

use blocking::Task;
use futures_io::{AsyncRead, AsyncSeek};

/// How much one read on the pool fetches at most, when the caller asks for
/// less: the reader's whole buffer.
const WINDOW: usize = 256 * 1024;

/// A seekable reader of a blob's file. A blob never changes once published,
/// so its size is read once, at open, and a read is a `pread` at the reader's
/// own position: seeking costs nothing and reads no further than asked.
pub(super) struct FsReader {
    file: Arc<File>,
    size: u64,
    pos: u64,
    /// Bytes read from `window_at`, not yet handed out.
    window: Vec<u8>,
    window_at: u64,
    pending: Option<(u64, Task<io::Result<Vec<u8>>>)>,
}

impl FsReader {
    pub(super) fn new(file: File, size: u64) -> FsReader {
        FsReader {
            file: Arc::new(file),
            size,
            pos: 0,
            window: Vec::new(),
            window_at: 0,
            pending: None,
        }
    }
}

fn read_at(file: &File, at: u64, len: usize) -> io::Result<Vec<u8>> {
    let mut buf = vec![0u8; len];
    let mut got = 0;
    while got < len {
        match file.read_at(&mut buf[got..], at + got as u64) {
            Ok(0) => break,
            Ok(n) => got += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    buf.truncate(got);
    Ok(buf)
}

impl AsyncRead for FsReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        let this = &mut *self;
        loop {
            if buf.is_empty() || this.pos >= this.size {
                return Poll::Ready(Ok(0));
            }
            let end = this.window_at + this.window.len() as u64;
            if this.pos >= this.window_at && this.pos < end {
                let from = (this.pos - this.window_at) as usize;
                let n = buf.len().min(this.window.len() - from);
                buf[..n].copy_from_slice(&this.window[from..from + n]);
                this.pos += n as u64;
                return Poll::Ready(Ok(n));
            }
            if this.pending.as_ref().is_some_and(|(at, _)| *at != this.pos) {
                // A seek moved away from what is being read.
                this.pending = None;
            }
            if this.pending.is_none() {
                let (file, at) = (this.file.clone(), this.pos);
                let len = buf.len().max(WINDOW).min((this.size - at) as usize);
                this.pending = Some((at, blocking::unblock(move || read_at(&file, at, len))));
            }
            let (at, task) = this.pending.as_mut().expect("a read is pending");
            let at = *at;
            let res = match Pin::new(task).poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(res) => res,
            };
            this.pending = None;
            let data = res?;
            if data.is_empty() {
                // The file is shorter than it was at open: it is not a
                // published blob any more. End here rather than spin.
                this.size = at;
                return Poll::Ready(Ok(0));
            }
            this.window = data;
            this.window_at = at;
        }
    }
}

impl AsyncSeek for FsReader {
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
