//! The Rust side of the OPFS browser tests (`tests/opfs`): a library the
//! harness loads in a dedicated worker, which runs one command at a time
//! against `OpfsStores` and answers in plain JS values. `tests/go/opfs` is the
//! Go side, with the same commands; `tests/opfs/page.js` holds the tests.
//!
//! Built for wasm32 with the features `opfs` and `testkit`; on other targets
//! it is empty.
#![cfg(target_arch = "wasm32")]
#![allow(missing_docs)]

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};
use std::time::Duration;

use flob::{
    AddMeta, BlobReader, Digest, Error, Info, Labels, OpfsStores, Source, Store, Stores,
    SystemTime, testkit,
};
use futures_io::{AsyncRead, AsyncSeek, SeekFrom};
use js_sys::{Array, Function, Object, Promise, Reflect, Uint8Array};
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::JsFuture;

thread_local! {
    static SLOTS: RefCell<HashMap<String, OpfsStores>> = RefCell::new(HashMap::new());
    static READERS: RefCell<HashMap<u32, Box<dyn BlobReader>>> = RefCell::new(HashMap::new());
    static NEXT_READER: Cell<u32> = const { Cell::new(1) };
    static RELEASE: RefCell<Vec<Function>> = const { RefCell::new(Vec::new()) };
}

/// Posts a message to the page that started this worker.
fn post(msg: &JsValue) {
    let g = js_sys::global();
    if let Ok(f) = Reflect::get(&g, &"postMessage".into()).and_then(|f| f.dyn_into::<Function>()) {
        let _ = f.call1(&g, msg);
    }
}

fn obj(pairs: &[(&str, JsValue)]) -> JsValue {
    let o = Object::new();
    for (k, v) in pairs {
        let _ = Reflect::set(&o, &(*k).into(), v);
    }
    o.into()
}

#[wasm_bindgen(start)]
fn start() {
    std::panic::set_hook(Box::new(|info| {
        post(&obj(&[
            ("type", "panic".into()),
            ("message", info.to_string().into()),
        ]));
    }));
}

fn get(cmd: &JsValue, k: &str) -> JsValue {
    Reflect::get(cmd, &k.into()).unwrap_or(JsValue::UNDEFINED)
}

fn get_str(cmd: &JsValue, k: &str) -> Option<String> {
    get(cmd, k).as_string()
}

fn get_num(cmd: &JsValue, k: &str) -> Option<f64> {
    get(cmd, k).as_f64()
}

fn labels_from(v: &JsValue) -> Labels {
    let mut l = Labels::new();
    if !v.is_object() {
        return l;
    }
    let o: &Object = v.unchecked_ref();
    for k in Object::keys(o).iter() {
        let key = k.as_string().unwrap_or_default();
        let vs: Array = Reflect::get(v, &k).unwrap_or_default().unchecked_into();
        l.insert(
            key,
            vs.iter()
                .map(|x| x.as_string().unwrap_or_default())
                .collect(),
        );
    }
    l
}

fn labels_to(l: &Labels) -> JsValue {
    let o = Object::new();
    for (k, vs) in l.iter() {
        let a = Array::new();
        for v in vs {
            a.push(&v.into());
        }
        let _ = Reflect::set(&o, &k.into(), &a);
    }
    o.into()
}

fn error_code(e: &Error) -> &'static str {
    match e {
        Error::NotExist => "NotExist",
        Error::AlreadyExists(_) => "AlreadyExists",
        Error::DigestMismatch => "DigestMismatch",
        Error::IncompatibleStore => "IncompatibleStore",
        Error::InUse => "InUse",
        Error::NoGrace => "NoGrace",
        Error::InvalidDigest(_) => "InvalidDigest",
        Error::Io(_) => "Io",
        e if e.to_string() == "opfs: stores closed" => "Closed",
        _ => "Other",
    }
}

fn err(e: &Error) -> JsValue {
    obj(&[
        ("error", error_code(e).into()),
        ("message", e.to_string().into()),
    ])
}

fn added_to(t: Option<SystemTime>) -> JsValue {
    match t.and_then(|t| t.duration_since(SystemTime::UNIX_EPOCH).ok()) {
        Some(d) => obj(&[
            ("sec", (d.as_secs() as f64).into()),
            ("nsec", d.subsec_nanos().into()),
        ]),
        None => JsValue::NULL,
    }
}

async fn info_to(mut info: Info) -> Result<JsValue, Error> {
    let size = info.size().await?;
    let added = info.added().await.ok();
    let labels = info.labels().await?;
    Ok(obj(&[
        ("digest", info.digest().as_str().into()),
        ("size", (size as f64).into()),
        ("added", added_to(added)),
        ("labels", labels_to(&labels)),
    ]))
}

fn slot(cmd: &JsValue) -> Result<OpfsStores, JsValue> {
    let name = get_str(cmd, "slot").unwrap_or_else(|| "main".into());
    SLOTS
        .with(|s| s.borrow().get(&name).cloned())
        .ok_or_else(|| JsValue::from_str(&format!("no stores open as {name}")))
}

fn store(cmd: &JsValue) -> Result<std::sync::Arc<dyn Store>, JsValue> {
    let id = get_str(cmd, "store").unwrap_or_default();
    Ok(slot(cmd)?.store(&id))
}

fn digest(cmd: &JsValue) -> Result<Digest, JsValue> {
    let s = get_str(cmd, "digest").unwrap_or_default();
    Digest::parse(&s).map_err(|e| JsValue::from_str(&format!("digest {s:?}: {e}")))
}

fn sleep(ms: f64) -> JsFuture {
    let p = Promise::new(&mut |resolve, _| {
        let g = js_sys::global();
        let set: Function = Reflect::get(&g, &"setTimeout".into())
            .unwrap()
            .unchecked_into();
        let _ = set.call2(&g, &resolve, &ms.into());
    });
    JsFuture::from(p)
}

/// `size` deterministic bytes, any range of which can be made again: the
/// same bytes as the Go side's and as Go's `opfsGen`.
struct Gen {
    off: u64,
    size: u64,
    /// Posts `{type: "progress", mib}` at every MiB.
    progress: bool,
    /// From this offset on, waits `delay` ms after each read.
    slow_after: u64,
    delay: f64,
    sleeping: Option<Pin<Box<JsFuture>>>,
}

fn gen_at(p: &mut [u8], off: u64) {
    for (i, b) in p.iter_mut().enumerate() {
        let o = off + i as u64;
        let mut x = (o / 8).wrapping_add(0x9e3779b97f4a7c15);
        x = (x ^ (x >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb);
        x ^= x >> 31;
        *b = (x >> (8 * (o % 8))) as u8;
    }
}

impl AsyncRead for Gen {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<std::io::Result<usize>> {
        if let Some(s) = self.sleeping.as_mut() {
            if s.as_mut().poll(cx).is_pending() {
                return Poll::Pending;
            }
            self.sleeping = None;
        }
        if self.off >= self.size {
            return Poll::Ready(Ok(0));
        }
        let n = (buf.len() as u64).min(self.size - self.off) as usize;
        gen_at(&mut buf[..n], self.off);
        let before = self.off;
        self.off += n as u64;
        if self.progress && before >> 20 != self.off >> 20 {
            post(&obj(&[
                ("type", "progress".into()),
                ("mib", ((self.off >> 20) as f64).into()),
            ]));
        }
        if self.delay > 0.0 && self.off >= self.slow_after {
            self.sleeping = Some(Box::pin(sleep(self.delay)));
        }
        Poll::Ready(Ok(n))
    }
}

fn gen_from(v: &JsValue) -> Gen {
    Gen {
        off: 0,
        size: get_num(v, "size").unwrap_or(0.0) as u64,
        progress: get(v, "progress").is_truthy(),
        slow_after: get_num(v, "slowAfter").unwrap_or(0.0) as u64,
        delay: get_num(v, "delayMs").unwrap_or(0.0),
        sleeping: None,
    }
}

async fn read_some<R: AsyncRead + Unpin + ?Sized>(
    r: &mut R,
    buf: &mut [u8],
) -> std::io::Result<usize> {
    poll_fn(|cx| Pin::new(&mut *r).poll_read(cx, buf)).await
}

async fn read_exact<R: AsyncRead + Unpin + ?Sized>(
    r: &mut R,
    buf: &mut [u8],
) -> std::io::Result<usize> {
    let mut n = 0;
    while n < buf.len() {
        let m = read_some(r, &mut buf[n..]).await?;
        if m == 0 {
            break;
        }
        n += m;
    }
    Ok(n)
}

async fn seek<R: AsyncSeek + Unpin + ?Sized>(r: &mut R, pos: SeekFrom) -> std::io::Result<u64> {
    poll_fn(|cx| Pin::new(&mut *r).poll_seek(cx, pos)).await
}

fn wasm_memory() -> f64 {
    let mem: js_sys::WebAssembly::Memory = wasm_bindgen::memory().unchecked_into();
    let buf: js_sys::ArrayBuffer = mem.buffer().unchecked_into();
    buf.byte_length() as f64
}

/// Runs one command; a failure of the store is answered as
/// `{error, message}`, a failure of the command itself is thrown.
#[wasm_bindgen]
pub async fn op(cmd: JsValue) -> Result<JsValue, JsValue> {
    let name = get_str(&cmd, "op").unwrap_or_default();
    let r = run(&name, &cmd).await?;
    Ok(match r {
        Ok(v) => v,
        Err(e) => err(&e),
    })
}

async fn run(name: &str, cmd: &JsValue) -> Result<Result<JsValue, Error>, JsValue> {
    Ok(match name {
        "open" => {
            let dir = get_str(cmd, "dir").unwrap_or_default();
            let slot = get_str(cmd, "slot").unwrap_or_else(|| "main".into());
            match OpfsStores::open(&dir).await {
                Ok(s) => {
                    SLOTS.with(|m| m.borrow_mut().insert(slot, s));
                    Ok(JsValue::TRUE)
                }
                Err(e) => Err(e),
            }
        }
        // With `keep`, the closed stores stay under their slot, to be used.
        "close" => {
            let slot = get_str(cmd, "slot").unwrap_or_else(|| "main".into());
            let s = if get(cmd, "keep").is_truthy() {
                SLOTS.with(|m| m.borrow().get(&slot).cloned())
            } else {
                SLOTS.with(|m| m.borrow_mut().remove(&slot))
            };
            if let Some(s) = s {
                s.close();
            }
            Ok(JsValue::TRUE)
        }
        // Forgets the stores without closing them: dropping releases them.
        "drop" => {
            let slot = get_str(cmd, "slot").unwrap_or_else(|| "main".into());
            SLOTS.with(|m| m.borrow_mut().remove(&slot));
            Ok(JsValue::TRUE)
        }
        "add" => {
            let s = store(cmd)?;
            let meta = AddMeta {
                digest: match get_str(cmd, "digest") {
                    Some(_) => Some(digest(cmd)?),
                    None => None,
                },
                size: None,
                labels: labels_from(&get(cmd, "labels")),
            };
            let g = get(cmd, "gen");
            let res = if g.is_object() {
                let mut bytes = gen_from(&g);
                s.add(meta, &mut bytes as &mut dyn Source).await
            } else {
                let data = Uint8Array::new(&get(cmd, "data")).to_vec();
                let mut r: &[u8] = &data;
                s.add(meta, &mut r).await
            };
            res.map(|m| {
                obj(&[
                    ("digest", m.digest.as_str().into()),
                    ("size", (m.size as f64).into()),
                    ("labels", labels_to(&m.labels)),
                ])
            })
        }
        "stat" => {
            let s = store(cmd)?;
            match s.stat(&digest(cmd)?).await {
                Ok(info) => info_to(info).await,
                Err(e) => Err(e),
            }
        }
        "read" => {
            let s = store(cmd)?;
            match s.open(&digest(cmd)?).await {
                Ok((mut r, mut info)) => {
                    let size = info.size().await.unwrap_or(0);
                    let off = get_num(cmd, "offset").unwrap_or(0.0) as u64;
                    let len = get_num(cmd, "length").map_or(size.saturating_sub(off), |n| n as u64);
                    let mut buf = vec![0u8; len as usize];
                    let res = async {
                        seek(&mut r, SeekFrom::Start(off)).await?;
                        read_exact(&mut r, &mut buf).await
                    }
                    .await;
                    match res {
                        Ok(n) => Ok(obj(&[
                            ("data", Uint8Array::from(&buf[..n]).into()),
                            ("size", (size as f64).into()),
                        ])),
                        Err(e) => Err(Error::Io(e)),
                    }
                }
                Err(e) => Err(e),
            }
        }
        "label" => {
            let s = store(cmd)?;
            s.label(&digest(cmd)?, labels_from(&get(cmd, "labels")))
                .await
                .map(|()| JsValue::TRUE)
        }
        "erase" => {
            let s = store(cmd)?;
            s.erase(&digest(cmd)?).await.map(|()| JsValue::TRUE)
        }
        "link" => {
            let s = store(cmd)?;
            let from = slot(cmd)?.store(&get_str(cmd, "from").unwrap_or_default());
            let l = flob::as_linker(&*s).ok_or("no linker")?;
            l.link(&digest(cmd)?, &*from).await.map(|m| {
                obj(&[
                    ("digest", m.digest.as_str().into()),
                    ("size", (m.size as f64).into()),
                    ("labels", labels_to(&m.labels)),
                ])
            })
        }
        "linkPool" => {
            let s = store(cmd)?;
            let l = flob::as_pool_linker(&*s).ok_or("no pool linker")?;
            let size = get_num(cmd, "size").map(|n| n as u64);
            l.link_pool(&digest(cmd)?, size, labels_from(&get(cmd, "labels")))
                .await
                .map(|m| {
                    obj(&[
                        ("digest", m.digest.as_str().into()),
                        ("size", (m.size as f64).into()),
                        ("labels", labels_to(&m.labels)),
                    ])
                })
        }
        "walk" => {
            let s = store(cmd)?;
            let w = flob::as_walker(&*s).ok_or("no walker")?;
            let mut st = w.walk();
            let mut items = Vec::new();
            let mut failed = None;
            while let Some(item) = poll_fn(|cx| st.as_mut().poll_next(cx)).await {
                match item {
                    Ok(info) => match info_to(info).await {
                        Ok(v) => items.push((Reflect::get(&v, &"digest".into())?.as_string(), v)),
                        Err(e) => failed = Some(e),
                    },
                    Err(e) => failed = Some(e),
                }
            }
            match failed {
                Some(e) => Err(e),
                None => {
                    items.sort_by(|a, b| a.0.cmp(&b.0));
                    Ok(items.into_iter().map(|(_, v)| v).collect::<Array>().into())
                }
            }
        }
        "namespaces" => {
            let stores = slot(cmd)?;
            let n = flob::as_namespacer(&stores).ok_or("no namespacer")?;
            let mut st = n.namespaces();
            let mut ids = Vec::new();
            let mut failed = None;
            while let Some(item) = poll_fn(|cx| st.as_mut().poll_next(cx)).await {
                match item {
                    Ok(id) => ids.push(id),
                    Err(e) => failed = Some(e),
                }
            }
            match failed {
                Some(e) => Err(e),
                None => {
                    ids.sort();
                    Ok(ids.into_iter().map(JsValue::from).collect::<Array>().into())
                }
            }
        }
        "reclaim" => {
            let stores = slot(cmd)?;
            let r = flob::as_reclaimer(&stores).ok_or("no reclaimer")?;
            let grace = Duration::from_millis(get_num(cmd, "graceMs").unwrap_or(60000.0) as u64);
            match r.reclaim(grace).await {
                Ok(n) => Ok((n as f64).into()),
                Err(e) => Err(e.error),
            }
        }
        // A reader kept open across commands.
        "openReader" => {
            let s = store(cmd)?;
            match s.open(&digest(cmd)?).await {
                Ok((r, _)) => {
                    let id = NEXT_READER.with(|n| {
                        let id = n.get();
                        n.set(id + 1);
                        id
                    });
                    READERS.with(|m| m.borrow_mut().insert(id, r));
                    Ok(id.into())
                }
                Err(e) => Err(e),
            }
        }
        "readerRead" => {
            let id = get_num(cmd, "id").unwrap_or(0.0) as u32;
            let Some(mut r) = READERS.with(|m| m.borrow_mut().remove(&id)) else {
                return Err("no such reader".into());
            };
            let len = get_num(cmd, "length").unwrap_or(1_048_576.0) as usize;
            let mut buf = vec![0u8; len];
            let res = async {
                if let Some(off) = get_num(cmd, "offset") {
                    seek(&mut r, SeekFrom::Start(off as u64)).await?;
                }
                read_exact(&mut r, &mut buf).await
            }
            .await;
            READERS.with(|m| m.borrow_mut().insert(id, r));
            match res {
                Ok(n) => Ok(Uint8Array::from(&buf[..n]).into()),
                Err(e) => Err(Error::Io(e)),
            }
        }
        "readerClose" => {
            let id = get_num(cmd, "id").unwrap_or(0.0) as u32;
            READERS.with(|m| m.borrow_mut().remove(&id));
            Ok(JsValue::TRUE)
        }
        // At `point`, posts {type: "point", name} and then waits: for ever
        // ("hang", for a terminate), or until "release".
        "hook" => {
            let point = get_str(cmd, "point");
            let mode = get_str(cmd, "mode").unwrap_or_else(|| "hang".into());
            OpfsStores::set_test_hook(point.map(|point| {
                let hook: flob::OpfsTestHook = Rc::new(move |p: &'static str| {
                    let hit = p == point;
                    let hang = mode == "hang";
                    Box::pin(async move {
                        if !hit {
                            return;
                        }
                        post(&obj(&[("type", "point".into()), ("name", p.into())]));
                        if hang {
                            std::future::pending::<()>().await;
                        }
                        let p = Promise::new(&mut |resolve, _| {
                            RELEASE.with(|r| r.borrow_mut().push(resolve));
                        });
                        let _ = JsFuture::from(p).await;
                    }) as Pin<Box<dyn Future<Output = ()>>>
                });
                hook
            }));
            Ok(JsValue::TRUE)
        }
        "release" => {
            for f in RELEASE.with(|r| core::mem::take(&mut *r.borrow_mut())) {
                let _ = f.call0(&JsValue::NULL);
            }
            Ok(JsValue::TRUE)
        }
        "memory" => Ok(wasm_memory().into()),
        // Adds `size` generated bytes and reads them back in ranges and
        // whole, and reports the wasm memory before and after.
        "large" => {
            let s = store(cmd)?;
            let size = get_num(cmd, "size").unwrap_or(0.0) as u64;
            let before = wasm_memory();
            let res = large(&*s, size).await;
            let after = wasm_memory();
            res.map(|(d, ranges)| {
                obj(&[
                    ("digest", d.as_str().into()),
                    ("ranges", (ranges as f64).into()),
                    ("memBefore", before.into()),
                    ("memAfter", after.into()),
                ])
            })
        }
        "kit" => {
            let case = get_str(cmd, "name").unwrap_or_default();
            let prefix = get_str(cmd, "prefix").unwrap_or_default();
            let n = Rc::new(Cell::new(0usize));
            let new_stores = move || {
                let i = n.get();
                n.set(i + 1);
                let dir = format!("{prefix}/{i}");
                async move { OpfsStores::open(&dir).await.expect("open a pool") }
            };
            match case.as_str() {
                "store" => testkit::store(&new_stores).await,
                "stat" => testkit::stat(&new_stores).await,
                "namespace_isolation" => testkit::namespace_isolation(&new_stores).await,
                "link" => testkit::link(&new_stores).await,
                "pool_link" => testkit::pool_link(&new_stores).await,
                "walk" => testkit::walk(&new_stores).await,
                "namespaces" => testkit::namespaces(&new_stores).await,
                "enumeration_cancellation" => testkit::enumeration_cancellation(&new_stores).await,
                "added" => testkit::added(&new_stores).await,
                "reclaim_refuses_no_grace" => testkit::reclaim_refuses_no_grace(&new_stores).await,
                _ => return Err(format!("no case {case}").into()),
            }
            Ok(JsValue::TRUE)
        }
        "capabilities" => {
            let stores = slot(cmd)?;
            let s = stores.store("a");
            Ok(obj(&[
                ("linker", flob::as_linker(&*s).is_some().into()),
                ("poolLinker", flob::as_pool_linker(&*s).is_some().into()),
                ("walker", flob::as_walker(&*s).is_some().into()),
                ("presigner", flob::as_presigner(&*s).is_some().into()),
                (
                    "uploadPresigner",
                    flob::as_upload_presigner(&*s).is_some().into(),
                ),
                ("namespacer", flob::as_namespacer(&stores).is_some().into()),
                ("reclaimer", flob::as_reclaimer(&stores).is_some().into()),
            ]))
        }
        _ => return Err(format!("no op {name}").into()),
    })
}

async fn large(s: &dyn Store, size: u64) -> Result<(Digest, usize), Error> {
    let mut bytes = Gen {
        off: 0,
        size,
        progress: false,
        slow_after: 0,
        delay: 0.0,
        sleeping: None,
    };
    let m = s
        .add(AddMeta::default(), &mut bytes as &mut dyn Source)
        .await?;
    let (mut r, mut info) = s.open(&m.digest).await?;
    if info.size().await? != size {
        return Err(Error::other("size differs"));
    }
    let mut got = vec![0u8; 1 << 20];
    let mut want = vec![0u8; 1 << 20];
    let offsets = [
        0,
        size - (1 << 20),
        12_345_678,
        1 << 25,
        7,
        size - 1,
        size / 3,
    ];
    for off in offsets {
        let n = (got.len() as u64).min(size - off) as usize;
        seek(&mut r, SeekFrom::Start(off)).await?;
        if read_exact(&mut r, &mut got[..n]).await? != n {
            return Err(Error::other(format!("short read at {off}")));
        }
        gen_at(&mut want[..n], off);
        if got[..n] != want[..n] {
            return Err(Error::other(format!("range at {off} differs")));
        }
    }
    seek(&mut r, SeekFrom::Start(0)).await?;
    let mut h = flob::Algorithm::CANONICAL.hasher();
    let mut total = 0;
    loop {
        let n = read_some(&mut r, &mut got).await?;
        if n == 0 {
            break;
        }
        h.update(&got[..n]);
        total += n as u64;
    }
    if total != size || h.finalize() != m.digest {
        return Err(Error::other("the whole read differs"));
    }
    Ok((m.digest, offsets.len()))
}
