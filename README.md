# flob

A content-addressable blob store: a blob's only key is its digest, and stores
are namespaces over a pool they share. The same content added to many stores is
kept once; each store sees only its own references, labels and erasures.

This is the Rust port of the Go library
[`github.com/lesomnus/flob`](https://github.com/lesomnus/flob). It exists so a
Rust server can serve the same stored data a Go server wrote, so:

- **the on-storage layouts are Go flob's, byte for byte**, so a pool one wrote
  the other reads: the namespace encoding is here now, and each backend brings
  the paths and records of its Go counterpart;
- **the semantics of every operation are the Go contract's**: `flob::testkit`
  is Go's `flobtest`, ported case by case, and every backend here passes it.

It tracks Go flob at commit
[`3b99bae`](https://github.com/lesomnus/flob/commit/3b99bae747378eaa669354466549d3fdf653bff4).
`tests/go` runs Go flob at that commit and `tests/go_vectors.rs` checks that
both make the same of digests, namespace IDs and label keys; the `fs_*` tests
run it on the directories the file system backend writes.

## Backends

| Backend | Feature | Targets | Status |
| --- | --- | --- | --- |
| Memory (`MemStores`) | `mem` (default) | native, wasm32 | done |
| File system (`FsStores`, Go's `OsStores`) | `fs` | Unix | done |
| S3 (Go's `S3Stores`) | `s3` | native | planned |
| OPFS, the browser's Origin Private File System (Go's `OpfsStores`) | `opfs` | wasm32, in a dedicated worker | planned |

There is no HTTP backend and no HTTP handler.

## Example

```rust
use flob::{AddMeta, Error, Labels, MemStores, Store, Stores};

async fn example() -> Result<(), Error> {
    let stores = MemStores::new();
    let foo = stores.store("foo");
    let bar = stores.store("bar");

    let labels = Labels::from([("Media-Type", ["text/plain"])]);
    let mut content: &[u8] = b"hello world";
    let meta = foo.add(AddMeta { labels, ..AddMeta::default() }, &mut content).await?;

    let (_reader, mut info) = foo.open(&meta.digest).await?; // AsyncRead + AsyncSeek
    assert_eq!(info.size().await?, 11);
    assert_eq!(info.labels().await?.get("media-type"), Some("text/plain"));

    // "bar" does not see it until it adds the same content, which is kept once.
    assert!(matches!(bar.stat(&meta.digest).await, Err(Error::NotExist)));
    let mut content: &[u8] = b"hello world";
    bar.add(AddMeta::default(), &mut content).await?;

    // Or, without the bytes, from a store that has it:
    if let Some(linker) = flob::as_linker(&*stores.store("baz")) {
        linker.link(&meta.digest, &*foo).await?;
    }
    Ok(())
}
```

## The API in short

- `Stores::store(id)` answers the `Store` of a namespace. A store adds
  (streaming, hashing as it reads, verifying a digest given), stats, opens
  (a seekable reader and an `Info` whose labels load lazily), labels and erases.
- Optional capabilities, found through decorators with `as_linker`,
  `as_pool_linker`, `as_presigner`, `as_upload_presigner`, `as_walker`,
  `as_namespacer` and `as_reclaimer`, as Go's `As…` functions follow `Unwrap`.
- `Error` has a variant per Go sentinel (`NotExist`, `AlreadyExists`,
  `DigestMismatch`, `IncompatibleStore`, `PresignUnavailable`, …).
- Every operation returns a boxed future: `Send` on native targets, not on
  wasm32, where a browser backend holds JavaScript values. No executor is
  assumed; dropping a future cancels it.

## File system backend

`FsStores::new(root)` (feature `fs`, off by default) reads and writes the
directory layout of Go's `OsStores`, so a Go server and a Rust server can serve
one root, even at the same time during a migration. It builds on Unix only; on
other targets (Windows, wasm32) the feature adds nothing. Its stores implement
`Linker`, `PoolLinker` and `Walker`; the pool implements `Namespacer` and
`Reclaimer`.

```text
<root>/
├─ share/<algo>/<xx>/<yy>/<rest>               the pool's link to each blob's inode
├─ repos/<segment>/<algo>/<xx>/<yy>/<rest>/    one namespace's entry, mode 0700
│     ├─ blob                                  a hard link to that inode
│     └─ labels                                the entry's labels
├─ locks/<algo>:<hex>                          one lock file per digest, mode 0600
└─ stage/                                      temporary files and directories
```

- `<xx>`, `<yy>` and `<rest>` cut the digest's hex after two and four
  characters; `<algo>` is `sha256`, `sha384` or `sha512`; `<segment>` is
  `namespace_segment(id)`.
- **References are hard links.** A blob is one inode: the link in `share/`
  plus one `blob` link per entry, so the link count is one more than the number
  of entries. An erase removes its entry and, when the link in `share/` is the
  last one, removes that too.
- **Labels** are the bytes Go's `http.Header.Write` writes: keys in byte order,
  as given (not canonicalized), one `Key: value\r\n` line per value, no blank
  line at the end. A key that is not an HTTP token is dropped. In a value, `\r`
  and `\n` become spaces and surrounding white space is trimmed; nothing else
  is escaped. They are read as Go's `textproto.ReadMIMEHeader` reads them: keys
  canonicalized, continuation lines joined, the first blank line or the end of
  the file ending them. A value with a control byte other than tab is written
  as given and then reads in neither Go nor Rust (the labels fail to load; the
  blob is unaffected). A value Go reads that is not UTF-8 fails to load here.
  A file that ends in the middle of a continued line reads as Go 1.27 reads
  it, without that line; Go 1.26 keeps it. No writer makes such a file.
- **Added time** is the entry directory's modification time. An add, a link or
  a pool link sets it when it publishes, and a label's rename moves it.
- **An add** streams into `stage/flob-<n>` while hashing. Under the digest's
  lock it checks again for the entry, builds `stage/<n>/` (labels, and the
  blob: a link to `share/` if the pool has it, otherwise the staged file, which
  is then linked into `share/`), stamps the directory and renames it onto the
  entry. A link or a pool link does the same through `stage/link-<n>/`, and a
  label writes `stage/<n>` and renames it onto the entry's `labels`.
- **Locks** are Go's: `flock(2)`, exclusive, on `locks/<digest>` opened
  `O_CREAT|O_RDONLY` with mode 0600 and never removed, tried again after 1 ms,
  doubling up to 100 ms. An add's publish, a link, a pool link, the cleanup of
  an erase's last link and a reclaim take it; a label, a read and the removal of
  an entry do not, as in Go.
- **Modes** are Go's before the umask: blobs and an add's labels 0666, a
  label's labels 0600, entries 0700, other directories 0755.
- Blocking file I/O runs on the [`blocking`](https://crates.io/crates/blocking)
  crate's thread pool, so the futures run on any executor. An add holds at
  most 1 MiB of the blob in memory and a reader 256 KiB; a reader reads with
  `pread`, so seeking costs nothing.

### Where it differs from Go's

- **It syncs.** The bytes are synced before any name is given to them, the
  labels file before it is linked, and each directory that gains a name after
  it does. Go syncs none of these, so a power loss can leave a Go-written blob
  under its digest with fewer bytes. The layout is the same.
- **It does not copy a staged blob.** Go writes the bytes to a temporary file,
  then copies them into the staged directory; the port renames the temporary
  file there. The result is the same file, written once.
- **Its reclaim also sweeps `stage/`.** It removes what has sat in `stage/` for
  longer than `grace` before it looks at `share/`. Go never removes anything
  there, so a writer killed after linking a blob into `share/` leaves a staged
  link that keeps the count at two, and Go's reclaim never takes that blob.
  What is swept is not counted. Anything under `uploads/` (Go's staged uploads)
  is left alone.
- **Link counts are read on every Unix.** Go reads them on Linux only; on other
  systems its erase always removes the link in `share/`, and its reclaim
  answers `ErrUnimplemented`.
- **A namespace whose ID is not UTF-8**, which Go can write, is not listed,
  since IDs are `str` here.
- An add whose future is dropped while it publishes still publishes; one
  dropped while it reads leaves nothing (its temporary file is removed on the
  blocking pool).

### How it is tested

- `tests/fs_contract.rs`: every case of `flob::testkit`, `reclaim` included.
- `tests/fs.rs`: Go's `os_test.go` cases (link counts, leftover entries, links
  that share the inode, walks that skip malformed and symlinked entries, lazy
  labels) and the OS reclaim case, plus modes and paths.
- `tests/fs_go.rs`: Go and the port run the same operations on two roots and
  answer alike; each reads both roots as the other does (namespaces, walk,
  stat, open, labels, added time, link counts); the two roots are the same but
  for times, labels files byte for byte; each one's reclaim finds the orphans
  the other's erasures left; and 35 labels files are written and read alike.
- `tests/fs_process.rs`: writers of both killed at points across an add, from
  the first byte to after its end, never leave other bytes under a digest's
  name; two processes (the port twice, or the port and Go) adding the same
  blobs at once end with one inode each and every reference; and while Go's own
  locker holds a digest's lock, every port operation that takes it waits.
- `tests/fs_large.rs`: a 256 MiB blob added from a stream and read in ranges
  and whole, with the peak resident memory reported.

## Not ported

- Go's decorators: `CacheStore`/`CacheStores` (read-through cache),
  `FallbackStore`, `AllowDuplicates`, `CheckExistence`, `PrepareDigest`,
  `FixedStores`.
- Resumable staged uploads (`Stager`, `Stage`, `StageCleaner`) and fills
  (`Filler`, read while written).
- `OsStore.Adopt` (publish an existing file by hard link), `OsStore.Fill`
  (read while written), and the OS store's staged uploads (`Begin`, `Resume`,
  `PruneStages`, the `uploads/` directory). Nothing here reads or writes
  `uploads/`; a root Go keeps stages in is otherwise read as usual.
- `NewOsFileLocker` as an API: the lock is internal.
- The HTTP backend, handler, client and their authorization, the SQL backend,
  and the `flob` CLI.

## Minimum supported Rust

1.86. CI builds with the toolchain `rust-toolchain.toml` pins and checks the
crate with 1.86.

## License

Apache-2.0, as Go flob.
