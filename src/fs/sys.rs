//! Blocking file operations, each as Go's `os` does it where the layout or
//! the modes depend on it. Everything here runs on the blocking pool.

use std::fs::{self, DirBuilder, File, FileTimes, OpenOptions};
use std::hash::{BuildHasher, Hasher};
use std::io::{self, ErrorKind};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, SystemTime};

use rustix::fs::{FlockOperation, Mode, OFlags};
use rustix::io::Errno;

use crate::Error;

/// An I/O error with what was being done, keeping its kind.
pub(super) fn ctx(what: &'static str) -> impl FnOnce(io::Error) -> Error {
    move |e| Error::Io(io::Error::new(e.kind(), format!("{what}: {e}")))
}

/// Go's `os.MkdirAll(p, 0o755)`. With `sync`, the parent of each directory
/// it makes is synced, so that a name published below it is not lost with
/// it (Go's `mkdirAll`); a directory another writer made meanwhile counts as
/// made, since that writer may not have synced it yet.
pub(super) fn mkdir_all(p: &Path, sync: bool) -> io::Result<()> {
    if !sync {
        return DirBuilder::new().recursive(true).mode(0o755).create(p);
    }
    match fs::metadata(p) {
        Ok(m) if m.is_dir() => return Ok(()),
        Ok(_) => return Err(io::Error::new(ErrorKind::NotADirectory, "not a directory")),
        Err(e) if e.kind() != ErrorKind::NotFound => return Err(e),
        Err(_) => {}
    }
    let Some(parent) = p.parent().filter(|p| !p.as_os_str().is_empty()) else {
        return DirBuilder::new().mode(0o755).create(p);
    };
    mkdir_all(parent, true)?;
    match DirBuilder::new().mode(0o755).create(p) {
        Ok(()) => {}
        Err(e) if e.kind() == ErrorKind::AlreadyExists && fs::metadata(p)?.is_dir() => {}
        Err(e) => return Err(e),
    }
    sync_dir(true, parent)
}

/// For tests (feature `testkit`): called with the path of each file or
/// directory about to be synced. See `FsStores::set_test_sync_hook`.
#[cfg(feature = "testkit")]
pub(super) type SyncHook = std::sync::Arc<dyn Fn(&Path) + Send + Sync>;

#[cfg(feature = "testkit")]
pub(super) static SYNC_HOOK: std::sync::Mutex<Option<SyncHook>> = std::sync::Mutex::new(None);

fn synced(_p: &Path) {
    #[cfg(feature = "testkit")]
    {
        let hook = SYNC_HOOK.lock().unwrap_or_else(|e| e.into_inner()).clone();
        if let Some(hook) = hook {
            hook(_p);
        }
    }
}

/// Syncs the open file `f`, which is at `p`, when `sync` is set.
pub(super) fn sync_file(sync: bool, f: &File, p: &Path) -> io::Result<()> {
    if !sync {
        return Ok(());
    }
    synced(p);
    f.sync_all()
}

/// Whether `p` names something, following symlinks, as Go's `checkDup` asks
/// `os.Stat`.
pub(super) fn exists(p: &Path) -> io::Result<bool> {
    match fs::metadata(p) {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    }
}

/// The hard-link count of `p`, following symlinks (Go's `nlink`). Read on
/// every Unix, where Go reads it on Linux only.
pub(super) fn nlink(p: &Path) -> io::Result<u64> {
    Ok(fs::metadata(p)?.nlink())
}

/// A random decimal, as Go's `os.CreateTemp` and `os.MkdirTemp` put in a
/// name.
fn random() -> u32 {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let mut h = std::hash::RandomState::new().build_hasher();
    h.write_u64(COUNTER.fetch_add(1, Ordering::Relaxed));
    h.write_u32(std::process::id());
    if let Ok(t) = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH) {
        h.write_u128(t.as_nanos());
    }
    h.finish() as u32
}

const TEMP_TRIES: usize = 10_000;

/// A new file `dir/<prefix><random>`, opened to write, with `mode` (before
/// the umask): Go's `os.CreateTemp(dir, prefix + "*")`, except for the mode.
pub(super) fn create_temp_file(dir: &Path, prefix: &str, mode: u32) -> io::Result<(PathBuf, File)> {
    for _ in 0..TEMP_TRIES {
        let p = dir.join(format!("{prefix}{}", random()));
        match OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(mode)
            .open(&p)
        {
            Ok(f) => return Ok((p, f)),
            Err(e) if e.kind() == ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e),
        }
    }
    Err(io::Error::new(
        ErrorKind::AlreadyExists,
        "no free temporary name",
    ))
}

/// A new directory `dir/<prefix><random>`, mode 0700: Go's `os.MkdirTemp`.
/// It becomes the entry directory, so entries are 0700 as Go's are.
pub(super) fn create_temp_dir(dir: &Path, prefix: &str) -> io::Result<PathBuf> {
    for _ in 0..TEMP_TRIES {
        let p = dir.join(format!("{prefix}{}", random()));
        match DirBuilder::new().mode(0o700).create(&p) {
            Ok(()) => return Ok(p),
            Err(e) if e.kind() == ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e),
        }
    }
    Err(io::Error::new(
        ErrorKind::AlreadyExists,
        "no free temporary name",
    ))
}

/// Writes `data` to a new file `p` (mode 0666 before the umask, as Go's
/// `os.Create`) and, with `sync`, syncs it.
pub(super) fn write_new(sync: bool, p: &Path, data: &[u8]) -> io::Result<()> {
    use std::io::Write;
    let mut f = OpenOptions::new().write(true).create_new(true).open(p)?;
    f.write_all(data)?;
    sync_file(sync, &f, p)
}

/// Syncs the directory `p`, so the names in it are durable, when `sync` is
/// set.
pub(super) fn sync_dir(sync: bool, p: &Path) -> io::Result<()> {
    if !sync {
        return Ok(());
    }
    synced(p);
    File::open(p)?.sync_all()
}

/// Sets both times of `p` to now: Go's `stampEntry`, which is what
/// [`crate::Info::added`] reads back.
pub(super) fn stamp(p: &Path) -> io::Result<()> {
    let now = SystemTime::now();
    File::open(p)?.set_times(FileTimes::new().set_accessed(now).set_modified(now))
}

/// Removes a directory tree, nothing if it is not there.
pub(super) fn remove_all(p: &Path) -> io::Result<()> {
    match fs::remove_dir_all(p) {
        Err(e) if e.kind() != ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

/// Removes a file, nothing if it is not there.
pub(super) fn remove_file(p: &Path) -> io::Result<()> {
    match fs::remove_file(p) {
        Err(e) if e.kind() != ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

/// Go's `moveStageToRepo`: renames the staged directory onto the entry. An
/// entry directory already there has no blob (the caller holds the digest's
/// lock and found none), so it is a leftover of a crashed erase or a race,
/// and is replaced.
pub(super) fn move_stage_to_repo(stage: &Path, entry: &Path) -> io::Result<()> {
    const ATTEMPTS: usize = 5;
    let mut last = None;
    for _ in 0..ATTEMPTS {
        match fs::rename(stage, entry) {
            Ok(()) => return Ok(()),
            Err(e) => {
                if fs::metadata(entry).is_err() {
                    return Err(io::Error::new(
                        e.kind(),
                        format!("move from stage to repo: {e}"),
                    ));
                }
                fs::remove_dir_all(entry).map_err(|e| {
                    io::Error::new(e.kind(), format!("remove leftover repo dir: {e}"))
                })?;
                last = Some(e);
            }
        }
    }
    let e = last.expect("an attempt failed");
    Err(io::Error::new(
        e.kind(),
        format!("move from stage to repo after {ATTEMPTS} attempts: {e}"),
    ))
}

/// `p` made absolute and cleaned lexically, as Go's `filepath.Abs`.
pub(super) fn abs_clean(p: &Path) -> io::Result<PathBuf> {
    let abs = std::path::absolute(p)?;
    let mut out = PathBuf::new();
    for c in abs.components() {
        match c {
            Component::ParentDir => {
                if out.parent().is_some() {
                    out.pop();
                }
            }
            Component::CurDir => {}
            c => out.push(c),
        }
    }
    Ok(out)
}

/// An exclusive `flock(2)` on a lock file, as Go's gofrs/flock takes it:
/// the file is opened `O_CREAT|O_RDONLY` with mode 0600 and never removed,
/// and a held lock is tried again after 1 ms, then twice as long each time,
/// up to 100 ms (Go's `tryLockContext`). Dropping it unlocks and closes.
///
/// A Go process and this one sharing a root exclude each other on the same
/// files: the lock is per open file, so threads of one process exclude each
/// other too.
pub(super) struct Lock {
    fd: std::os::fd::OwnedFd,
}

impl Lock {
    pub(super) fn acquire(p: &Path) -> io::Result<Lock> {
        if let Some(dir) = p.parent() {
            // Lock files hold nothing a crash could lose.
            mkdir_all(dir, false)?;
        }
        let open = |flags: OFlags| {
            rustix::fs::open(
                p,
                flags | OFlags::CREATE | OFlags::CLOEXEC,
                Mode::from_raw_mode(0o600),
            )
        };
        let mut fd = open(OFlags::RDONLY)?;
        let mut reopened = false;
        let mut delay = Duration::from_millis(1);
        loop {
            match rustix::fs::flock(&fd, FlockOperation::NonBlockingLockExclusive) {
                Ok(()) => return Ok(Lock { fd }),
                Err(Errno::WOULDBLOCK) => {}
                Err(Errno::INTR) => continue,
                // gofrs/flock's reopenFDOnError: NFSv4 emulates flock with
                // fcntl, which wants the file open to write.
                Err(Errno::IO | Errno::BADF) if !reopened => {
                    reopened = true;
                    fd = open(OFlags::RDWR)?;
                    continue;
                }
                Err(e) => return Err(e.into()),
            }
            thread::sleep(delay);
            delay = (delay * 2).min(Duration::from_millis(100));
        }
    }
}

impl Drop for Lock {
    fn drop(&mut self) {
        let _ = rustix::fs::flock(&self.fd, FlockOperation::Unlock);
    }
}
