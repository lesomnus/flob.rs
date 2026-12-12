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
run it on the directories the file system backend writes, and the `s3_*` tests
on the bucket the S3 backend writes and on the requests it signs.

## Backends

| Backend | Feature | Targets | Status |
| --- | --- | --- | --- |
| Memory (`MemStores`) | `mem` (default) | native, wasm32 | done |
| File system (`FsStores`, Go's `OsStores`) | `fs` | Unix | done |
| S3 (`S3Stores`, Go's `S3Stores`) | `s3` | native | done |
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

## S3 backend

`S3Stores::new(S3Config { .. })` (feature `s3`, off by default) keeps a pool in
one bucket of AWS S3 or an S3-compatible service (MinIO) on the layout of Go's
`S3Stores`, with the same requests in the same order, signed the same way, so a
Go server and a Rust server can serve one bucket. It builds on native targets;
on wasm32 the feature adds nothing. Its stores implement `Linker`,
`PoolLinker`, `Presigner`, `UploadPresigner` and `Walker`; the pool implements
`Namespacer` and `Reclaimer`. Go's [s3.md](https://github.com/lesomnus/flob/blob/3b99bae747378eaa669354466549d3fdf653bff4/s3.md)
describes the design; what follows is what the port does.

```text
<prefix>blob/<algo>/<hex>             the one shared copy of each blob
<prefix>refs/<segment>/<algo>/<hex>   one namespace's reference: an empty object,
                                      labels and size in x-amz-meta-*
<prefix>trash/<algo>/<hex>            a blob a reclaim has put aside
<prefix>probe/checksum                the checksum probe's object, for a moment
```

### Configuration

| `S3Config` field | Meaning | Empty |
| --- | --- | --- |
| `endpoint` | the service's URL; a bare `host:port` is HTTPS | `https://s3.<region>.amazonaws.com` |
| `region` | the region signatures are scoped to | `us-east-1` |
| `bucket` | the bucket (required) | — |
| `prefix` | a key prefix, so pools share a bucket; `/` is added | none |
| `path_style` | `host/bucket/key` (MinIO) rather than `bucket.host/key` | `false` |
| `public_endpoint` | the URL presigned URLs are built from | `endpoint` |
| `credentials` | `Option<Arc<dyn CredentialsProvider>>`: a fixed `Credentials`, or a `CredentialsFn` asked before every signature | empty credentials |
| `spool_dir` | where an add that cannot stream writes the blob first | `std::env::temp_dir()` |
| `direct_add` | `S3DirectAdd::Probe` (default), `Always` or `Never` (Go's `S3DirectAdd*`) | `Probe` |
| `runtime` | a tokio runtime handle, for callers on another executor (below) | none |
| `clock` | `Clock`, the time signatures are dated by and a reclaim's grace is measured on | the system's |
| `copy_limit`, `copy_part` | the largest object one `CopyObject` copies, and the part a larger one is copied in | 5 GiB, 1 GiB |

`Credentials { access_key_id, secret_access_key, session_token, expires }`:
with `expires`, signing is refused once it has passed (`s3: credentials:
expired at <time>`) and presigned URLs are cut short so they do not outlive it.
`S3Stores::s3_store(id)` answers a store as its own type, `S3Store`.

### Requests

The order is Go's, request for request, and `tests/s3_sigv4.rs` holds it to
Go's byte for byte.

| Operation | Requests |
| --- | --- |
| add, no digest | spool while hashing → `HEAD refs/…` (duplicate?) → `HEAD blob/…` → `PUT blob/…` if missing → `PUT refs/…` |
| add, a digest the pool holds | `HEAD refs/…` → `HEAD blob/…` → read the reader to verify it → `PUT refs/…` |
| add, a sha256 digest and a size above 0 | `HEAD refs/…` → `HEAD blob/…` → the probe, once per pool → `PUT blob/…` streamed (`UNSIGNED-PAYLOAD`, `x-amz-checksum-sha256`) → `PUT refs/…` |
| add, any other digest | `HEAD refs/…` → `HEAD blob/…` → spool while hashing → `HEAD blob/…` → `PUT blob/…` if missing → `PUT refs/…` |
| the probe | `PUT probe/checksum` with a wrong checksum (must be 400) → the same with the right one (must be stored) → `DELETE probe/checksum` |
| stat | `HEAD refs/…` |
| open | `HEAD refs/…` → `HEAD blob/…`, or `HEAD trash/…` when it is put aside → on reading, ranged `GET`s with `If-Match` and `Accept-Encoding: identity` |
| label | `HEAD refs/…` → `PUT refs/…` |
| erase | `DELETE refs/…` |
| link | `HEAD refs/<source>/…` → `PUT refs/…` with `If-None-Match: *` |
| link_pool | `HEAD refs/…` → `HEAD blob/…` (never `trash/`) → `PUT refs/…` with `If-None-Match: *` |
| presign_open | `HEAD refs/…` → `HEAD blob/…` or `trash/…` → a presigned `GET` |
| presign_add | (not sha256, or over 5 GiB: refused) → the probe, once → `HEAD refs/…` → `HEAD blob/…` (pooled?) → a presigned `PUT` signing `content-length`, `content-type`, `host`, `if-none-match` and `x-amz-checksum-sha256` |
| walk | `ListObjectsV2` of `refs/<segment>/`, pages of 1000; one `HEAD refs/…` per entry on its first size or labels |
| namespaces | `ListObjectsV2` of `refs/` with the delimiter `/` |
| reclaim | list `refs/`, then `trash/` (old: put back if referenced, else delete), then `blob/` (old and unreferenced: `CopyObject` to `trash/`, then `DELETE`) |

s3.md's table is shorter than this. Where they differ, this table is what Go
does (its code, checked by the vectors): an add without a digest spools before
its first request, and an add with a digest that cannot stream checks
`blob/` again after spooling. A label is written as `x-amz-meta-<key in lower
case>`, several values joined by `,`; read back, every `x-amz-meta-*` header is a
label named as Go canonicalizes the whole header name, less the prefix.

### Runtime

The HTTP client is [reqwest](https://crates.io/crates/reqwest), and reqwest runs
on tokio. A caller already on a tokio runtime (current-thread or
multi-threaded) needs nothing. A caller on another executor (smol,
`futures::executor`) keeps a multi-threaded tokio runtime and sets
`S3Config::runtime` to its handle: each request is spawned onto it, and dropping
the operation aborts the request. Without either, a request fails with
`s3: no tokio runtime`. A transport trait would have let a caller bring its own
client, at the price of an API to design and keep for one implementation;
naming a runtime is one field.

Blocking file I/O (the spool) runs on the `blocking` crate's pool, as the file
system backend's does.

### Dependencies (`s3` only)

| Crate | For |
| --- | --- |
| `reqwest` (no default features; `rustls-no-provider`, `stream`) | HTTP/1.1 with bodies streamed both ways; no automatic content decoding, no HTTP/2, no cookies; redirects and retries off |
| `rustls` (`ring`, `std`, `tls12`) and `rustls-platform-verifier` | TLS for an HTTPS endpoint, on ring (no C build system beyond a compiler), with the platform's certificate verifier |
| `tokio` (`rt`) | the runtime reqwest needs, and `S3Config::runtime` |
| `futures-channel` | a request body fed from the caller's reader as it is sent |
| `bytes` | the chunks a response arrives in |
| `httpdate` | `Last-Modified` |
| `blocking` | the spool's file I/O |

SigV4, the XML of listings and copies, and the times are written here; there is
no AWS SDK.

### Memory

A streamed add holds a few 256 KiB chunks of the blob at once; a spooled one
writes it to `spool_dir` first, so that directory has to hold the largest blob
times the adds in flight (on a tmpfs, that is memory). A reader holds what
reqwest has buffered of one response. `tests/s3_service.rs` adds a 256 MiB blob
both ways and reads it whole and in ranges with the peak resident set under
10 MiB on MinIO.

### Where it differs from Go's

- **An empty blob adds.** Go's add of a blob of no bytes fails on a real
  service: its `PUT` of nothing goes out chunked, and S3 and MinIO want a
  `Content-Length` (`411 MissingContentLength`). The port sends
  `Content-Length: 0`; Go reads the result.
- **A prefix with a `.` or `..` segment is refused**: a URL would not keep it,
  and Go's requests would go to another key than the one it lists.
- **Labels whose keys differ only in case** are one metadata header, as in Go;
  which value wins is the labels' order here, Go's map order there.
- **A size that is missing or does not parse** reads as 0 in both; a negative
  one reads as 0 here, since sizes are `u64`. A label value that is not UTF-8
  fails to load.
- **The client is built here**, so there is no `S3Config.Client`. Go's is
  `http.DefaultClient` unless one is given: it follows redirects, speaks HTTP/2
  over TLS and asks for gzip where it sets no `Accept-Encoding` itself. The
  port follows no redirect (a signature is for one host and path), retries
  nothing, speaks HTTP/1.1 and decodes nothing. Both take a proxy from
  `HTTP_PROXY`/`HTTPS_PROXY`/`NO_PROXY`. TLS key exchange is X25519 or ECDHE
  on ring; Go's offers X25519MLKEM768 too.
- **Non-ASCII label values** go out as raw UTF-8 bytes, as Go's do; MinIO
  stores them and answers them RFC 2047-encoded (`=?UTF-8?q?…?=`), which both
  read back as they are. S3 keeps only US-ASCII in metadata, and 2 KiB of it
  (`MetadataTooLarge` past that, after the blob is stored, in both).

### How it is tested

- `tests/s3_contract.rs`: every case of `flob::testkit` on the mock S3, at a
  bucket's root and under a prefix that needs encoding.
- `tests/common/s3mock.rs` is that mock, on loopback: it recomputes every
  SigV4 signature, header or presigned, from what arrived (`content-length`
  included when signed), refuses a signature 15 minutes off, an expired URL,
  an unsigned `x-amz-*` header, a body whose `x-amz-content-sha256` or
  `x-amz-checksum-sha256` is wrong, a body without a length, and honors
  `If-None-Match: *` and `If-Match`; it pages listings, copies objects and
  copies parts; a hook may answer a request or hold it.
- `tests/s3.rs`: Go's `s3_test.go`, `s3_presign_add_test.go`,
  `s3_credentials_test.go` and the S3 cases of `reclaim_test.go`, ported: the
  race of an erase with an add, and of a reclaim with an add (its reference
  `PUT` held until the sweep has put the blob aside), the direct add's table,
  presigned uploads refused for each header changed, credentials replaced and
  failing, the request sequence of every operation, a caller on
  `futures::executor` and on a current-thread runtime, nothing decoded.
- `tests/s3_sigv4.rs`: Go runs a script of every operation on a fake with a
  fixed clock and credentials, a session token, another region and a prefix to
  encode, and prints each request; the port runs it on the mock and must send
  the same method, target, signed header values and `Authorization`, and make
  the same presigned URLs.
- `tests/s3_go.rs` (with `FLOB_TEST_S3`): Go and the port run the same script
  under two prefixes of one bucket; each reads both as the other does; the two
  prefixes hold the same objects with the same metadata, key by key; each
  changes the other's; erasures by one and reclaims by the other with a short
  grace, a reference written while its blob is aside; presigned uploads of each
  refused as lesomnus/flob#61 found MinIO refuse them, linked and read by the
  other, presigned downloads of each read by plain `GET`s.
- `tests/s3_service.rs` (with `FLOB_TEST_S3`): the contract on the service
  (`pool_link` up to its non-ASCII label, above), credentials that run out,
  and a 256 MiB blob streamed, spooled and read with its peak memory reported.

`FLOB_TEST_S3` is `http://<key>:<secret>@<host:port>/<bucket>`; CI does not set
it and runs the rest.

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
- The S3 backend's staged uploads (`Begin`, `Resume`, `PruneStages`, the
  `stages/` keys and `S3Config.Stage`, `StagePartSize`), and the CLI's YAML
  configuration with its `AWS_*` environment fallbacks.
- The HTTP backend, handler, client and their authorization, the SQL backend,
  and the `flob` CLI.

## Minimum supported Rust

1.86. CI builds with the toolchain `rust-toolchain.toml` pins and checks the
crate with 1.86.

## License

Apache-2.0, as Go flob.
