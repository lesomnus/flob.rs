//! Enumerations over directories, read on the blocking pool a batch at a
//! time: Go's `filepath.WalkDir` over a namespace or the pool, and its
//! `ReadDir` over `repos/`.

use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll};
use std::collections::VecDeque;
use std::fs::{self, ReadDir};
use std::io::{self, ErrorKind};
use std::path::PathBuf;

use blocking::Task;

use crate::Digest;

/// A stream whose items a blocking `step` produces, a batch per trip to the
/// pool. Nothing is read before the first poll; dropping it stops it.
pub(super) struct Batched<S, T> {
    state: Option<S>,
    step: fn(&mut S, &mut Vec<T>) -> bool,
    task: Option<Task<(S, Vec<T>, bool)>>,
    ready: VecDeque<T>,
    done: bool,
}

impl<S: Send + 'static, T: Send + 'static> Batched<S, T> {
    /// `step` adds items to the batch, and answers whether the stream ends
    /// after them.
    pub(super) fn new(state: S, step: fn(&mut S, &mut Vec<T>) -> bool) -> Self {
        Batched {
            state: Some(state),
            step,
            task: None,
            ready: VecDeque::new(),
            done: false,
        }
    }
}

// Nothing in it is pinned: the state and the items are moved freely.
impl<S, T> Unpin for Batched<S, T> {}

impl<S: Send + 'static, T: Send + 'static> futures_core::Stream for Batched<S, T> {
    type Item = T;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
        let this = &mut *self;
        loop {
            if let Some(item) = this.ready.pop_front() {
                return Poll::Ready(Some(item));
            }
            if this.done {
                return Poll::Ready(None);
            }
            if this.task.is_none() {
                let mut state = this.state.take().expect("a state between batches");
                let step = this.step;
                this.task = Some(blocking::unblock(move || {
                    let mut out = Vec::new();
                    let done = step(&mut state, &mut out);
                    (state, out, done)
                }));
            }
            let task = this.task.as_mut().expect("a batch is pending");
            let (state, out, done) = match Pin::new(task).poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(v) => v,
            };
            this.task = None;
            this.state = Some(state);
            this.ready.extend(out);
            this.done = done;
        }
    }
}

/// How many entries a step looks at before it hands what it found back.
pub(super) const BATCH: usize = 256;

/// The digests of the regular `blob` files of a namespace directory, laid out
/// `<algo>/<xx>/<xx>/<rest>/blob`, as Go's `OsStore.Walk` takes them:
/// symlinks are neither followed nor taken, the digest the path spells must
/// be valid and spelled canonically, and a directory that vanishes meanwhile
/// is skipped. Directory entries are read without a stat per blob.
pub(super) struct BlobWalk {
    root: Option<PathBuf>,
    stack: Vec<(ReadDir, Vec<String>)>,
}

impl BlobWalk {
    pub(super) fn new(repo: PathBuf) -> BlobWalk {
        BlobWalk {
            root: Some(repo),
            stack: Vec::new(),
        }
    }

    /// The next blob's digest, `None` at the end. An error ends the walk.
    pub(super) fn next(&mut self, mut budget: usize) -> Option<io::Result<Option<Digest>>> {
        if let Some(root) = self.root.take() {
            // WalkDir looks at its root without following it.
            match fs::symlink_metadata(&root) {
                Err(e) if e.kind() == ErrorKind::NotFound => return None,
                Err(e) => return Some(Err(e)),
                Ok(m) if !m.is_dir() => return None,
                Ok(_) => {}
            }
            match fs::read_dir(&root) {
                Err(e) if e.kind() == ErrorKind::NotFound => return None,
                Err(e) => return Some(Err(e)),
                Ok(rd) => self.stack.push((rd, Vec::new())),
            }
        }
        while let Some((rd, parts)) = self.stack.last_mut() {
            if budget == 0 {
                // Not done: hand back control, nothing found yet.
                return Some(Ok(None));
            }
            budget -= 1;
            let entry = match rd.next() {
                None => {
                    self.stack.pop();
                    continue;
                }
                Some(Err(e)) if e.kind() == ErrorKind::NotFound => continue,
                Some(Err(e)) => return Some(Err(e)),
                Some(Ok(entry)) => entry,
            };
            let Ok(name) = entry.file_name().into_string() else {
                continue;
            };
            let ft = match entry.file_type() {
                Err(e) if e.kind() == ErrorKind::NotFound => continue,
                Err(e) => return Some(Err(e)),
                Ok(ft) => ft,
            };
            let depth = parts.len() + 1;
            if ft.is_dir() {
                if depth > 4 {
                    continue;
                }
                match fs::read_dir(entry.path()) {
                    Err(e) if e.kind() == ErrorKind::NotFound => continue,
                    Err(e) => return Some(Err(e)),
                    Ok(sub) => {
                        let mut sub_parts = parts.clone();
                        sub_parts.push(name);
                        self.stack.push((sub, sub_parts));
                    }
                }
                continue;
            }
            if depth != 5 || name != "blob" || parts[1].len() != 2 || parts[2].len() != 2 {
                continue;
            }
            if !ft.is_file() {
                continue;
            }
            let spelled = format!("{}:{}{}{}", parts[0], parts[1], parts[2], parts[3]);
            match Digest::parse(&spelled) {
                Ok(d) if d.as_str() == spelled => return Some(Ok(Some(d))),
                _ => continue,
            }
        }
        None
    }

    /// The first blob's digest, or `None` if there is none.
    pub(super) fn first(mut self) -> io::Result<Option<Digest>> {
        loop {
            match self.next(usize::MAX) {
                None => return Ok(None),
                Some(Ok(None)) => continue,
                Some(res) => return res,
            }
        }
    }
}

/// Calls `visit` with each file of the pool's `share/`, laid out
/// `<algo>/<xx>/<xx>/<rest>`, as Go's `OsStores.Reclaim` takes them: regular
/// files whose path spells a canonical digest. One directory is held open at a
/// time, and nothing is collected.
pub(super) fn share_files(
    share: PathBuf,
    mut visit: impl FnMut(Digest, PathBuf) -> crate::Result<()>,
) -> crate::Result<()> {
    let mut stack: Vec<(PathBuf, Vec<String>)> = vec![(share, Vec::new())];
    while let Some((dir, parts)) = stack.pop() {
        let rd = match fs::read_dir(&dir) {
            Err(e) if e.kind() == ErrorKind::NotFound => continue,
            Err(e) => return Err(e.into()),
            Ok(rd) => rd,
        };
        for entry in rd {
            let entry = match entry {
                Err(e) if e.kind() == ErrorKind::NotFound => continue,
                Err(e) => return Err(e.into()),
                Ok(entry) => entry,
            };
            let Ok(name) = entry.file_name().into_string() else {
                continue;
            };
            let ft = match entry.file_type() {
                Err(e) if e.kind() == ErrorKind::NotFound => continue,
                Err(e) => return Err(e.into()),
                Ok(ft) => ft,
            };
            let depth = parts.len() + 1;
            if ft.is_dir() {
                if depth < 4 {
                    let mut sub = parts.clone();
                    sub.push(name);
                    stack.push((entry.path(), sub));
                }
                continue;
            }
            if depth != 4 || !ft.is_file() || parts[1].len() != 2 || parts[2].len() != 2 {
                continue;
            }
            let spelled = format!("{}:{}{}{}", parts[0], parts[1], parts[2], name);
            match Digest::parse(&spelled) {
                Ok(d) if d.as_str() == spelled => visit(d, entry.path())?,
                _ => {}
            }
        }
    }
    Ok(())
}
