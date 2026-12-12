//! The file an add writes a blob to before it uploads it, when it cannot
//! stream it (Go's `os.CreateTemp(SpoolDir, "flob-s3-*")`).

use core::future::poll_fn;
use core::pin::Pin;
use std::fs::{File, OpenOptions};
use std::hash::{BuildHasher, RandomState};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use blocking::Unblock;
use futures_io::{AsyncRead, AsyncSeek, AsyncWrite, SeekFrom};

use super::client::fail_with;
use crate::Result;

/// A temporary file in the spool directory, removed when dropped.
pub(crate) struct Spool {
    path: PathBuf,
    file: Unblock<File>,
}

impl Spool {
    /// A new file `flob-s3-<random>` in `dir`, mode 0600 (Go's `CreateTemp`).
    pub async fn create(dir: &Path) -> Result<Spool> {
        let dir = dir.to_owned();
        let shown = dir.display().to_string();
        let (path, file) = blocking::unblock(move || create(&dir))
            .await
            .map_err(|e| fail_with(format!("create temp in {shown}"), e))?;
        Ok(Spool {
            path,
            file: Unblock::with_capacity(256 * 1024, file),
        })
    }

    pub async fn write_all(&mut self, mut buf: &[u8]) -> Result<()> {
        while !buf.is_empty() {
            let n = poll_fn(|cx| Pin::new(&mut self.file).poll_write(cx, buf))
                .await
                .map_err(|e| fail_with("buffer blob", e))?;
            if n == 0 {
                return Err(fail_with(
                    "buffer blob",
                    io::Error::from(io::ErrorKind::WriteZero),
                ));
            }
            buf = &buf[n..];
        }
        Ok(())
    }

    /// Flushes what was written and goes back to its start, to read it.
    pub async fn rewind(&mut self) -> Result<()> {
        poll_fn(|cx| Pin::new(&mut self.file).poll_flush(cx))
            .await
            .map_err(|e| fail_with("buffer blob", e))?;
        poll_fn(|cx| Pin::new(&mut self.file).poll_seek(cx, SeekFrom::Start(0)))
            .await
            .map_err(|e| fail_with("seek temp", e))?;
        Ok(())
    }

    pub async fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        poll_fn(|cx| Pin::new(&mut self.file).poll_read(cx, buf)).await
    }
}

impl Drop for Spool {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

fn create(dir: &Path) -> io::Result<(PathBuf, File)> {
    static N: AtomicU64 = AtomicU64::new(0);
    let random = RandomState::new();
    for _ in 0..10_000 {
        let n = random.hash_one(N.fetch_add(1, Ordering::Relaxed)) as u32;
        let path = dir.join(format!("flob-s3-{n}"));
        let mut o = OpenOptions::new();
        o.read(true).write(true).create_new(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut o, 0o600);
        match o.open(&path) {
            Ok(f) => return Ok((path, f)),
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e),
        }
    }
    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        "no free temporary file name",
    ))
}
