//! The File System API as the store calls it: promises awaited, exceptions
//! turned into [`JsError`], and synchronous access handles closed when they
//! are dropped.

use core::fmt;

use js_sys::{Array, Function, Promise, Reflect, Uint8Array};
use wasm_bindgen::{JsCast, JsValue};
use wasm_bindgen_futures::JsFuture;
use web_sys::{
    FileSystemDirectoryHandle, FileSystemFileHandle, FileSystemGetDirectoryOptions,
    FileSystemGetFileOptions, FileSystemReadWriteOptions, FileSystemSyncAccessHandle,
    StorageManager,
};

use crate::Error;

pub(super) type Dir = FileSystemDirectoryHandle;

/// An exception of the File System API, by its `DOMException` name (Go's
/// `opfsError`). It holds strings only, so it crosses into [`Error::Other`].
#[derive(Debug, Clone)]
pub(super) struct JsError {
    pub(super) name: String,
    pub(super) message: String,
}

impl JsError {
    pub(super) fn from_js(v: JsValue) -> JsError {
        if v.is_object() {
            let get = |k: &str| {
                Reflect::get(&v, &JsValue::from_str(k))
                    .ok()
                    .and_then(|s| s.as_string())
                    .unwrap_or_default()
            };
            JsError {
                name: get("name"),
                message: get("message"),
            }
        } else {
            JsError {
                name: "Error".into(),
                message: v.as_string().unwrap_or_else(|| format!("{v:?}")),
            }
        }
    }

    pub(super) fn new(message: impl Into<String>) -> JsError {
        JsError {
            name: "Error".into(),
            message: message.into(),
        }
    }

    pub(super) fn not_found(&self) -> bool {
        self.name == "NotFoundError"
    }
}

impl fmt::Display for JsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "opfs: {}: {}", self.name, self.message)
    }
}

impl std::error::Error for JsError {}

impl From<JsError> for Error {
    /// `NotFoundError` is [`Error::NotExist`], as Go's `opfsError` is
    /// `ErrNotExist`; anything else is [`Error::Other`].
    fn from(e: JsError) -> Error {
        if e.not_found() {
            Error::NotExist
        } else {
            Error::other(e)
        }
    }
}

pub(super) type JsResult<T> = Result<T, JsError>;

pub(super) async fn wait(p: Promise) -> JsResult<JsValue> {
    JsFuture::from(p).await.map_err(JsError::from_js)
}

fn global_get(path: &[&str]) -> Option<JsValue> {
    let mut v: JsValue = js_sys::global().into();
    for k in path {
        v = Reflect::get(&v, &JsValue::from_str(k)).ok()?;
        if v.is_undefined() || v.is_null() {
            return None;
        }
    }
    Some(v)
}

/// The origin's OPFS root, `navigator.storage.getDirectory()`. Fails unless
/// this is a dedicated worker, the only place browsers offer the synchronous
/// access handles the store writes through.
pub(super) async fn storage_root() -> JsResult<Dir> {
    check_worker()?;
    let storage: StorageManager = global_get(&["navigator", "storage"])
        .ok_or_else(|| JsError::new("navigator.storage is not available here"))?
        .unchecked_into();
    Ok(wait(storage.get_directory()).await?.unchecked_into())
}

/// Fails unless `FileSystemSyncAccessHandle` is exposed here: only in a
/// dedicated worker, not on a page's main thread or in a shared or service
/// worker (or Node).
pub(super) fn check_worker() -> JsResult<()> {
    if global_get(&["FileSystemSyncAccessHandle"]).is_none() {
        return Err(JsError::new(
            "synchronous access handles are not available here: the OPFS store runs only in a dedicated worker",
        ));
    }
    Ok(())
}

pub(super) async fn get_dir(parent: &Dir, name: &str, create: bool) -> JsResult<Dir> {
    let p = if create {
        let opts = FileSystemGetDirectoryOptions::new();
        opts.set_create(true);
        parent.get_directory_handle_with_options(name, &opts)
    } else {
        parent.get_directory_handle(name)
    };
    Ok(wait(p).await?.unchecked_into())
}

pub(super) async fn get_file(
    dir: &Dir,
    name: &str,
    create: bool,
) -> JsResult<FileSystemFileHandle> {
    let p = if create {
        let opts = FileSystemGetFileOptions::new();
        opts.set_create(true);
        dir.get_file_handle_with_options(name, &opts)
    } else {
        dir.get_file_handle(name)
    };
    Ok(wait(p).await?.unchecked_into())
}

/// Removes an entry; one that is not there is not an error (Go's `opfsRemove`).
pub(super) async fn remove(dir: &Dir, name: &str) -> JsResult<()> {
    match wait(dir.remove_entry(name)).await {
        Err(e) if e.not_found() => Ok(()),
        r => r.map(drop),
    }
}

/// An entry of a directory: its name and whether it is a directory.
pub(super) struct Entry {
    pub(super) name: String,
    pub(super) dir: bool,
}

/// The entries of a directory (Go's `opfsList`).
pub(super) async fn list(dir: &Dir) -> JsResult<Vec<Entry>> {
    let it = dir.entries();
    let mut out = Vec::new();
    loop {
        let p = it.next().map_err(JsError::from_js)?;
        let next = wait(p).await?;
        let done = Reflect::get(&next, &"done".into()).map_err(JsError::from_js)?;
        if done.is_truthy() {
            return Ok(out);
        }
        let pair: Array = Reflect::get(&next, &"value".into())
            .map_err(JsError::from_js)?
            .unchecked_into();
        let name = pair.get(0).as_string().unwrap_or_default();
        let kind = Reflect::get(&pair.get(1), &"kind".into())
            .map_err(JsError::from_js)?
            .as_string()
            .unwrap_or_default();
        out.push(Entry {
            name,
            dir: kind == "directory",
        });
    }
}

/// A synchronous access handle, closed when dropped. In the default
/// (`readwrite`) mode it is exclusive: while it is open, no other handle on
/// the file, and no removal of it, succeeds anywhere in the origin.
pub(super) struct Handle(FileSystemSyncAccessHandle);

impl Handle {
    pub(super) async fn open(file: &FileSystemFileHandle) -> JsResult<Handle> {
        Ok(Handle(
            wait(file.create_sync_access_handle())
                .await?
                .unchecked_into(),
        ))
    }

    pub(super) fn size(&self) -> JsResult<u64> {
        Ok(self.0.get_size().map_err(JsError::from_js)? as u64)
    }

    /// Reads at `at` into `buf`, straight into this module's memory; answers
    /// how many bytes were read.
    pub(super) fn read_at(&self, buf: &mut [u8], at: u64) -> JsResult<usize> {
        let opts = FileSystemReadWriteOptions::new();
        opts.set_at(at as f64);
        let n = self
            .0
            .read_with_u8_array_and_options(buf, &opts)
            .map_err(JsError::from_js)?;
        Ok(n as usize)
    }

    /// Writes all of `buf` at `at`.
    pub(super) fn write_at(&self, buf: &[u8], at: u64) -> JsResult<()> {
        let opts = FileSystemReadWriteOptions::new();
        opts.set_at(at as f64);
        let n = self
            .0
            .write_with_u8_array_and_options(buf, &opts)
            .map_err(JsError::from_js)? as usize;
        if n != buf.len() {
            return Err(JsError::new(format!("wrote {n} of {} bytes", buf.len())));
        }
        Ok(())
    }

    pub(super) fn truncate(&self, size: u64) -> JsResult<()> {
        self.0
            .truncate_with_f64(size as f64)
            .map_err(JsError::from_js)
    }

    pub(super) fn flush(&self) -> JsResult<()> {
        self.0.flush().map_err(JsError::from_js)
    }

    /// The whole file (Go's `opfsReadHandle`).
    pub(super) fn read_all(&self) -> JsResult<Vec<u8>> {
        let mut buf = vec![0u8; self.size()? as usize];
        let n = self.read_at(&mut buf, 0)?;
        buf.truncate(n);
        Ok(buf)
    }

    /// Writes `p` at `off`, cuts the file after it, and flushes (Go's
    /// `opfsWriteHandle`).
    pub(super) fn write_end(&self, off: u64, p: &[u8]) -> JsResult<()> {
        self.write_at(p, off)?;
        self.truncate(off + p.len() as u64)?;
        self.flush()
    }
}

impl Drop for Handle {
    fn drop(&mut self) {
        // `close()` is synchronous and does not throw.
        self.0.close();
    }
}

/// Runs `f` with a handle on the file, and closes it (Go's `opfsWithFile`).
pub(super) async fn with_file<T>(
    dir: &Dir,
    name: &str,
    create: bool,
    f: impl FnOnce(&Handle) -> JsResult<T>,
) -> JsResult<T> {
    let file = get_file(dir, name, create).await?;
    let h = Handle::open(&file).await?;
    f(&h)
}

pub(super) async fn read_file(dir: &Dir, name: &str) -> JsResult<Vec<u8>> {
    with_file(dir, name, false, Handle::read_all).await
}

/// Writes `p` as the whole content of the file, creating it.
pub(super) async fn write_file(dir: &Dir, name: &str, p: &[u8]) -> JsResult<()> {
    with_file(dir, name, true, |h| h.write_end(0, p)).await
}

/// 16 random bytes from `crypto.getRandomValues`, as 32 lowercase hex
/// characters: a data file's name.
pub(super) fn random_name() -> JsResult<String> {
    let crypto = global_get(&["crypto"]).ok_or_else(|| JsError::new("no crypto here"))?;
    let get: Function = Reflect::get(&crypto, &"getRandomValues".into())
        .map_err(JsError::from_js)?
        .dyn_into()
        .map_err(|_| JsError::new("no crypto.getRandomValues here"))?;
    let buf = Uint8Array::new_with_length(16);
    get.call1(&crypto, &buf).map_err(JsError::from_js)?;
    let mut name = String::with_capacity(32);
    for b in buf.to_vec() {
        name.push_str(&format!("{b:02x}"));
    }
    Ok(name)
}

/// Milliseconds since the Unix epoch, as `Date.now()` (and Go's clock on
/// js/wasm) has them.
pub(super) fn now_ms() -> f64 {
    js_sys::Date::now()
}
