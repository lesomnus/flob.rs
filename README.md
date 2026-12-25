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
[`461385e`](https://github.com/lesomnus/flob/commit/461385e34c39c0f62b1d284b95d0c18a25750e65).
`tests/go` runs Go flob at that commit and `tests/go_vectors.rs` checks that
both make the same of digests, namespace IDs and label keys; the `fs_*` tests
run it on the directories the file system backend writes, the `s3_*` tests
on the bucket the S3 backend writes and on the requests it signs,
`tests/sql_go.rs` on the tables the SQL backend writes, and `tests/opfs` in a
browser, on the OPFS directory both write.

## Backends

| Backend | Feature | Targets | Status |
| --- | --- | --- | --- |
| Memory (`MemStores`) | `mem` (default) | native, wasm32 | done |
| File system (`FsStores`, Go's `OsStores`) | `fs` | Unix | done |
| S3 (`S3Stores`, Go's `S3Stores`) | `s3` | native | done |
| SQL, PostgreSQL or SQLite (`SqlStores`, Go's `SqlStores`) | `sql-postgres`, `sql-sqlite` | native | done |
| OPFS, the browser's Origin Private File System (`OpfsStores`, Go's `OpfsStores`) | `opfs` | wasm32, in a dedicated worker | done |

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
  `as_pool_linker`, `as_presigner`, `as_upload_presigner`,
  `as_namespace_uploader`, `as_walker`, `as_namespacer`, `as_reclaimer` and
  `as_presign_checker`, as Go's `As…` functions follow `Unwrap`.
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
- **Syncs**, as Go's: the staged bytes and the labels before any name is given
  to them, the staged directory before it is moved, the directory that gains
  the entry after, and the parent of each directory made on the way; a label's
  file before its rename and the entry after. `FsStores::without_sync()` (Go's
  `OsStores.WithoutSync`) leaves them out, where a crash of the machine may
  lose what was published shortly before it; syncing is the default. The port
  also syncs `share/`'s directory after linking a new blob there, which Go
  does not need: losing that link loses deduplication, never an entry.
- **A reclaim**, as Go's, first removes what has sat in `stage/` untouched for
  longer than `grace` -- what a writer killed in the middle of an add, a link
  or a label left, among it a staged link that would keep a blob's count at
  two -- then the blobs in `share/` that no entry links and that are older than
  `grace`, under each one's lock. An entry of `stage/` is as old as the newest
  of its own time and those of what is directly in it, so a live writer's
  staged directory, which Go's adopt stamps with a past time, is never taken.
  What is swept is not counted; `uploads/` (Go's staged uploads) is left
  alone.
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

- **It does not copy a staged blob.** Go writes the bytes to a temporary file,
  then copies them into the staged directory; the port renames the temporary
  file there. The result is the same file, written once.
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
one bucket of AWS S3 or an S3-compatible service (versitygw, MinIO) on the layout of Go's
`S3Stores`, with the same requests in the same order, signed the same way, so a
Go server and a Rust server can serve one bucket. It builds on native targets;
on wasm32 the feature adds nothing. Its stores implement `Linker`,
`PoolLinker`, `Presigner`, `UploadPresigner`, `NamespaceUploader` and `Walker`;
the pool implements `Namespacer`, `Reclaimer` and `PresignChecker`. Go's [s3.md](https://github.com/lesomnus/flob/blob/461385e34c39c0f62b1d284b95d0c18a25750e65/s3.md)
describes the design; what follows is what the port does.

```text
<prefix>blob/<algo>/<hex>             the one shared copy of each blob
<prefix>refs/<segment>/<algo>/<hex>   one namespace's reference: an empty object,
                                      labels and size in x-amz-meta-*
<prefix>up/<segment>/<algo>/<hex>     a client's upload for one namespace, until it is taken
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

### Uploads straight to the bucket

A client can send a blob's bytes to the bucket without their passing through the
server, in two ways. Both sign a `PUT` over the blob's SHA-256, length and
content type, so the service refuses any other body.

- **For one namespace** (`NamespaceUploader`): `presign_upload` signs a `PUT` of
  `up/<segment>/…`, a key of that namespace's own, and `take_upload` moves what
  arrived into `blob/` and writes the reference. A namespace that knows only a
  digest gets nothing for it, and is answered the same whoever has the blob.
  `drop_uploads` removes what was not taken; so does an erase of the digest, and
  a reclaim once it is older than the grace.
- **For the pool** (`UploadPresigner`, then `PoolLinker`): `presign_add` signs a
  `PUT` of `blob/…`, or answers that the pool has it, and `link_pool` references
  it. It is one copy fewer, but a namespace gains a blob by knowing its digest:
  the host decides who may claim one.

URLs are issued only where the service was shown to check the checksum (the
probe, or `S3DirectAdd::Always`). `check_presign` on the pool asks before anybody
needs an upload: `Error::PresignUnavailable(cause)` when the service refuses the
probe or does not check, and another error when it did not answer. A refusal is
kept for a minute, except from `check_presign`, which asks anew. The credentials
need `GetObject`, `PutObject` and `DeleteObject` on `up/`, and `PutObject` on
`probe/`. An upload is one `PUT`: over 5 GiB is `Error::BlobTooLarge`. A client in
a browser needs the bucket's CORS rules to allow the `PUT` and its headers.

### Requests

The order is Go's, request for request, and `tests/s3_sigv4.rs` holds it to
Go's byte for byte.

| Operation | Requests |
| --- | --- |
| add, no digest | spool while hashing → `HEAD refs/…` (duplicate?) → `HEAD blob/…` → `PUT blob/…` if missing → `PUT refs/…` |
| add, a digest the pool holds | `HEAD refs/…` → `HEAD blob/…` → read the reader to verify it → `PUT refs/…` |
| add, a sha256 digest and a size above 0 | `HEAD refs/…` → `HEAD blob/…` → the probe, until it passes → `PUT blob/…` streamed (`UNSIGNED-PAYLOAD`, `x-amz-checksum-sha256`) → `PUT refs/…` |
| add, any other digest | `HEAD refs/…` → `HEAD blob/…` → spool while hashing → `HEAD blob/…` → `PUT blob/…` if missing → `PUT refs/…` |
| the probe | `PUT probe/checksum` with a wrong checksum (must be 400) → the same with the right one (must be stored) → `DELETE probe/checksum` |
| stat | `HEAD refs/…` |
| open | `HEAD refs/…` → `HEAD blob/…`, or `HEAD trash/…` when it is put aside → on reading, ranged `GET`s with `If-Match` and `Accept-Encoding: identity` |
| label | `HEAD refs/…` → `PUT refs/…` |
| erase | `DELETE up/<segment>/…` (an upload not taken) → `DELETE refs/…` |
| link | `HEAD refs/<source>/…` → `PUT refs/…` with `If-None-Match: *` |
| link_pool | `HEAD refs/…` → `HEAD blob/…` (never `trash/`) → `PUT refs/…` with `If-None-Match: *` |
| presign_open | `HEAD refs/…` → `HEAD blob/…` or `trash/…` → a presigned `GET` |
| presign_add | (not sha256, or over 5 GiB: refused) → the probe, until it passes → `HEAD refs/…` → `HEAD blob/…` (pooled?) → a presigned `PUT` signing `content-length`, `content-type`, `host`, `if-none-match` and `x-amz-checksum-sha256` |
| presign_upload | (as presign_add) → `HEAD refs/…` → a presigned `PUT` of `up/<segment>/…` signing the same less `if-none-match` |
| take_upload | `HEAD up/<segment>/…` with `x-amz-checksum-mode: ENABLED` → `HEAD blob/…` → `CopyObject` to `blob/…` if missing, replacing the metadata, with `If-None-Match: *` → `PUT refs/…` with `If-None-Match: *` → `DELETE up/<segment>/…` |
| drop_uploads | `ListObjectsV2` of `up/<segment>/` → `DELETE` of each |
| walk | `ListObjectsV2` of `refs/<segment>/`, pages of 1000; one `HEAD refs/…` per entry on its first size or labels |
| namespaces | `ListObjectsV2` of `refs/` with the delimiter `/` |
| reclaim | list `refs/`, then `trash/` (old: put back if referenced, else delete), then `blob/` (old and unreferenced: `CopyObject` to `trash/`, then `DELETE`), then `up/` (old: `DELETE`, not counted) |

Every `PUT` of an object carries `x-amz-checksum-sha256`, which a bucket with
Object Lock requires.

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
| `tokio` (`rt`, `sync`) | the runtime reqwest needs, and `S3Config::runtime`; the lock callers wait on while one asks the probe |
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
10 MiB on MinIO and on versitygw.

### Where it differs from Go's

- **A prefix with a `.` or `..` segment is refused**: a URL would not keep it,
  and Go's requests would go to another key than the one it lists.
- **Labels whose keys differ only in case** are one metadata header, as in Go;
  which value wins is the labels' order here, Go's map order there.
- **A size that is missing or does not parse** reads as 0 in both; a negative
  one reads as 0 here, since sizes are `u64`. A label value that is not UTF-8
  fails to load.
- **The probe is asked by one of the callers that wait for it**, not in the
  background: when that one is dropped, the next asks anew.
- **`take_upload` takes its size as an `Option`**: `None` is Go's zero, any size,
  and `Some(0)` is checked, as in `link_pool`.
- **The client is built here**, so there is no `S3Config.Client`. Go's is
  `http.DefaultClient` unless one is given: it follows redirects, speaks HTTP/2
  over TLS and asks for gzip where it sets no `Accept-Encoding` itself. The
  port follows no redirect (a signature is for one host and path), retries
  nothing, speaks HTTP/1.1 and decodes nothing. Both take a proxy from
  `HTTP_PROXY`/`HTTPS_PROXY`/`NO_PROXY`. TLS key exchange is X25519 or ECDHE
  on ring; Go's offers X25519MLKEM768 too.
- **Non-ASCII label values** go out as raw UTF-8 bytes, as Go's do. What
  comes back depends on the service: versitygw and SeaweedFS answer the raw
  bytes; MinIO (and Silo) answer them RFC 2047-encoded (`=?UTF-8?q?…?=`),
  RustFS as `=?UTF-8?B?…?=`; both read back whatever came, as it is. S3 user
  metadata is US-ASCII on the wire, and 2 KiB of it (`MetadataTooLarge` past
  that, after the blob is stored, in both; versitygw and MinIO enforce it,
  RustFS and SeaweedFS do not).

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
  `s3_namespace_upload_test.go`, `s3_check_presign_test.go`,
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
  other, presigned downloads of each read by plain `GET`s; an upload for one namespace
  through either's URL taken by the other.
- `tests/s3_service.rs` (with `FLOB_TEST_S3`): the contract on the service
  (`pool_link` whole, or up to its non-ASCII label where the service answers
  it RFC 2047-encoded, above), an upload for one namespace and what the service
  refuses of it, credentials that run out, and a 256 MiB blob
  streamed, spooled and read with its peak memory reported.

#### The service tests

`FLOB_TEST_S3` is `http://<key>:<secret>@<host:port>/<bucket>`, path-style, the
bucket already made. Without it the two service test files skip each test;
with `FLOB_REQUIRE_S3` set they fail instead. CI's `s3` job runs them on
[Versity S3 Gateway](https://github.com/versity/versitygw) (versitygw, Apache
2.0), a single Go binary serving a directory: `tests/versitygw.sh` pins its
release by version and SHA-256, checks the archive on every use, starts it on
`127.0.0.1:7070` and makes the bucket with `curl --aws-sigv4`. On Linux x86_64:

```sh
tests/versitygw.sh start /tmp/flob-s3        # prints FLOB_TEST_S3=http://…
export FLOB_TEST_S3=http://flobtestkey:flobtestsecret0123456789@127.0.0.1:7070/flob-test
cargo test --all-features --test s3_service --test s3_go
tests/versitygw.sh stop /tmp/flob-s3
```

Any service that passes them will do; before `namespace_upload` and
`namespace_uploads_across`, which have run on versitygw only, they were run on MinIO
`RELEASE.2025-10-15T17-29-55Z` (built from source), versitygw 1.12.0, Silo
(MinIO's fork) `RELEASE.2026-12-07T07-00-00Z` and RustFS 1.0.7, which pass;
SeaweedFS 4.57 fails `namespaces` (an emptied prefix stays listed as a common
prefix), Garage 2.6.0 has no conditional `PUT` (`If-None-Match: *` stores) and
s3proxy 4.3.0 refuses a signed non-ASCII metadata value and a 256 MiB `PUT`.
versitygw is the strictest of them: it refuses a signature scoped to another
region, an unsigned `x-amz-*` header on a header-signed request, and metadata
over 2 KiB, as S3 does. What CI does not cover: virtual-hosted addressing
(versitygw has it with `--virtual-domain`; the tests use path-style) and
session tokens (versitygw issues them only through its IAM service).

## SQL backend

`SqlStores::new(SqlConfig::new(connect))` (features `sql-postgres` and
`sql-sqlite`, off by default) keeps a pool in four tables of a PostgreSQL or
SQLite database, the tables and values of Go flob's `SqlStores` (see its
`sql.md`), so a database a Go process wrote is read here and the other way,
even by both at once. It runs on [diesel](https://diesel.rs): `sql-postgres`
speaks to PostgreSQL (diesel's `postgres`, libpq), `sql-sqlite` to SQLite
(diesel's `sqlite`, the system `libsqlite3` unless the application enables
`libsqlite3-sys/bundled`); with both it speaks to either. Native targets only;
on wasm32 the features add nothing. Its stores implement `Linker`,
`PoolLinker` and `Walker`; the pool implements `Namespacer` and `Reclaimer`.
There is no presigner, as in Go.

```text
flob_blob   (id, digest, size, chunk_size, touched)   one row per stored blob
flob_chunk  (blob_id, seq, data)                       its bytes, chunk_size at a time
flob_ref    (ns, digest, blob_id, size, labels, added) one row per store's reference
flob_meta   (k, v)                                     schema = 1
```

`blob.id` is 16 random bytes in lowercase hex, `blob.digest` NULL while the
blob is written; `ref.ns` is `namespace_segment` of the ID, `ref.labels` the
labels as `http.Header.Write` writes them (NULL for none, `BYTEA`/`BLOB`), and
`added`/`touched` are Unix nanoseconds. Every statement is Go's; the column
types are Go's (`TEXT`, `BIGINT`, `INTEGER`, `BYTEA` on PostgreSQL and `BLOB`
on SQLite).

### Connections

Go takes the caller's `*sql.DB`. Here the caller hands a connector,
`SqlConfig::connect`: a function that opens a `SqlConnection`
(`SqlConnection::Postgres(PgConnection)` or `SqlConnection::Sqlite(SqliteConnection)`),
and whose variant is the dialect. The pool opens connections with it when it
needs one, keeps up to 8 it is not using and uses them again, and drops one
the database failed on. It sets nothing on a connection: SQLite's busy timeout
(without one, concurrent writers fail with "database is locked" rather than
wait) and journal mode, PostgreSQL's statement timeout and `search_path`, are
the connector's to set, as Go leaves them to whoever opened the `*sql.DB`.
`SqlConfig::max_open` bounds the connections open at once, in use or idle, as
`SetMaxOpenConns` does on a `*sql.DB`: past it an operation waits for one to
come back rather than open another, a connection dropped after a database
error frees its place, and a dropped future that was waiting takes none.
Two pools are one database to `Linker` when their connectors are one `Arc` and
their prefixes are equal.

No connection is held while flob waits on its caller: an add reads the
caller's bytes between statements, a reader holds none between reads, and an
enumeration reads a page of 256 rows and gives the connection back before it
yields them. Every statement runs on the `blocking` crate's pool, so any
executor drives it.

| `SqlConfig` field | Default | Meaning |
| --- | --- | --- |
| `connect` | required | Opens a connection (above). |
| `table_prefix` | `flob_` | Before every table's name, so that pools can share a database. `a-z`, `0-9`, `_`, not beginning with a digit, 1 to 48 bytes. |
| `chunk_size` | 256 KiB | Bytes of a blob per row, 1 byte to 1 GiB. A blob keeps the one it was added with. |
| `max_blob_size` | `Some(64 MiB)` | The largest blob an add takes (`Error::BlobTooLarge`); `None` takes any. |
| `max_open` | `None` | The most connections open at once, in use or idle; past it operations wait. `None` bounds nothing, as a `*sql.DB` by default; `Some(0)` is refused. |

### Init and check

`SqlStores::init()` makes the tables if they are not there and refuses tables
of a layout it does not know; it may run any number of times, from any number
of processes, Go's among them: on PostgreSQL in one transaction under the
advisory lock Go's takes (`pg_advisory_xact_lock(hashtext('flob:' || prefix))`),
on SQLite one statement at a time. `SqlStores::check()` only reads the catalog
and the meta table, for a process that does not migrate: a missing table or an
unknown layout is `Error::SqlNotInitialized`, naming every missing table or
both layouts in Go's words; a failure of the database is another error.

### Operations

They are Go's, statement for statement. An add writes the bytes a chunk per
statement under a blob row without a digest, then one short transaction gives
it its digest, or uses the blob already there, and writes the reference; a
failed or dropped add removes what it wrote. An erase removes the reference
and touches the blob, and never removes bytes; `Reclaimer::reclaim(grace)`
does, for a blob no reference names untouched for `grace`, in a transaction
per blob that asks again that nothing references it and that its touch is the
one listed. Every transaction on SQLite begins with `BEGIN IMMEDIATE`
(diesel's `immediate_transaction`): it is the writer from its first statement,
which is what Go gets by beginning each transaction with a write, without
depending on the order of the statements. A reader reads one chunk at a time
and keeps only it; a chunk gone under it (erased and reclaimed) is an error of
kind `NotFound`, not a short read.

### Dependencies (`sql-postgres`, `sql-sqlite`)

| Crate | For |
| --- | --- |
| `diesel` (no default features; `postgres`, `sqlite`) | the connections and statements; `postgres` links libpq (`pq-sys`), `sqlite` libsqlite3 (`libsqlite3-sys`) |
| `blocking` | statements off the caller's executor |
| `getrandom` | the random blob row IDs |

### Where it differs from Go's

- **Connections come from a connector, not a pool** (above).
- **`BEGIN IMMEDIATE` on SQLite** where Go begins with a write; the same lock,
  taken by the statement that begins the transaction.
- `max_blob_size` is an `Option`: Go's negative "no limit" is `None`, and its
  zero "the default" is what `SqlConfig::new` fills in.
- **A namespace whose ID is not UTF-8**, which Go can write, is not listed.

### How it is tested

- `tests/sql_contract.rs`: every case of `flob::testkit`, on SQLite, in chunks
  of 5 bytes, and on PostgreSQL; and, on SQLite, that cases run one call at a
  time open one connection.
- `tests/sql.rs`: Go's `sqltest` cases (reads and seeks across chunk
  boundaries, `max_blob_size`, a failed add leaving no rows, concurrent adds
  sharing one blob, adds racing reclaims, staged leftovers, a reclaim after
  the last erase and the reader that had begun, `max_open` (no more
  connections live than the bound under eight threads, dropped waiters, and
  connections closed after errors giving their place back), links across pools, init twice
  and at once, prefixes kept apart, a staged blob reclaimed mid-upload, check),
  plus the `ns` column of odd IDs, paging past 256 rows, pool links and a
  dropped add.
- `tests/sql_go.rs`: Go and the port run the same operations on two pools
  (two SQLite files; two prefixes of one PostgreSQL database), each initialising
  its own, and answer alike; each checks, initialises and reads the other's
  pool as the other does (namespaces, walk, stat, open, labels, added time to
  the nanosecond), reading in chunks of another size; the rows of the two are
  the same but for times (row ID form, digests, sizes, chunk sizes and chunk
  lengths, `ns` values, labels bytes, meta, column types); and each one's erase
  is seen by the other's reclaim, within and after the grace.

PostgreSQL is `FLOB_TEST_POSTGRES` (a libpq URL, e.g.
`postgres://postgres:flob@127.0.0.1:5432/flob`); without it those cases are
skipped, unless `FLOB_REQUIRE_POSTGRES` is set, as CI sets it. Tests share the
database under fresh table prefixes and drop their tables.

## OPFS backend

`OpfsStores::open(root)` and `OpfsStores::with_directory(handle)` (feature
`opfs`, off by default) keep a pool in a directory of the browser's Origin
Private File System, on the layout of Go's `OpfsStores`, so Go compiled to
js/wasm and Rust compiled to wasm32 serve one directory -- one at a time. Go's
[opfs.md](https://github.com/lesomnus/flob/blob/461385e34c39c0f62b1d284b95d0c18a25750e65/opfs.md)
is the layout's specification; what follows is what the port does. It builds
on wasm32 only; on other targets the feature adds nothing. Its stores implement
`Linker`, `PoolLinker` and `Walker`; the pool implements `Namespacer` and
`Reclaimer`. There is no presigning: there is no URL to hand out.

```rust,ignore
// In a dedicated worker.
let stores = flob::OpfsStores::open("payday/blobs").await?; // below navigator.storage.getDirectory()
// or, with a directory handle already in hand:
let stores = flob::OpfsStores::with_directory(dir).await?; // web_sys::FileSystemDirectoryHandle
// ...
stores.close(); // releases LOCK; dropping the pool and all it opened does too
```

```text
<root>/LOCK                         empty; the opener holds an access handle on it
<root>/data/<32 hex>                the bytes of one blob, under a random name
<root>/blob/<algo>/<hex>            {"size":N,"data":"<32 hex>"}\n: which data file is the blob
<root>/refs/<segment>/<algo>/<hex>  {"added":…,"size":N,"labels":{…}}\n, one line per change
```

### Where it runs, and one opener

- **A dedicated worker only.** Every file is written and read through a
  synchronous access handle (`FileSystemFileHandle.createSyncAccessHandle()`),
  which browsers offer only there. Elsewhere -- a page's main thread, a shared
  or service worker, Node -- opening answers `Error::Other` saying so, before
  it touches anything. Only Chromium was tested (Playwright's headless shell
  of `playwright-core` 1.62.1); Firefox and Safari have the handles too.
- **`<root>/LOCK`.** Opening takes an access handle on it, in the default
  (`readwrite`) mode, which is exclusive across the origin, and keeps it until
  `close()` or until the pool, its stores and its readers are all dropped. A
  second opener -- this worker, another one, another tab, Rust or Go -- gets
  **`Error::InUse`** (Go's `ErrOpfsInUse`; a new variant of `Error`). After
  `Worker.terminate()` the browser releases the handle a moment later, so an
  opener that follows a terminated one retries `InUse` briefly. After `close()`
  every operation answers `Error::Other` (`opfs: stores closed`), and so do the
  readers it opened.
- **Every operation is serialized**, as Go's are, by one lock per pool held
  across its awaits: the record files are read and written under it. An add's
  bytes and a reader's reads are not.

### Writes and reads

- **An add** streams into `data/<random>` through one handle, 1 MiB at a time
  (one 1 MiB buffer, no JS copy: the handle writes from the module's memory),
  hashing as it goes, flushes, verifies the digest, and only then, under the
  lock, writes the blob record (unless the pool has the blob) and the marker.
  An add of bytes the pool already holds removes its data file. Erasing the
  last marker of a blob removes its record and then its data file at once.
- **A label** appends one line where the last complete line ends, truncates
  after it, and flushes; a line cut short before it is overwritten.
- **Readers share one handle per data file**, as Go's do: a `readwrite` handle
  is exclusive, so a second one on the same file would fail. Any number of
  readers of one blob, at independent offsets, use it; reads go straight into
  the caller's buffer at the reader's offset, so seeking costs nothing. The
  handle closes when the last reader is dropped. While it is open no other
  opener could touch the file anyway (only this pool holds the directory);
  an erase of the blob meanwhile removes its record at once and its data file
  a moment after the last reader is dropped, and the readers still read it
  whole. The `readwrite-unsafe` and `read-only` modes are not used: Go does
  not use them, and the shared handle makes them unnecessary.
- **Open refuses a data file whose length is not its record's size**
  (`Error::Other`, `opfs: blob <digest>: N bytes where its record says M`).
- **A sweep** runs when the pool is opened and on `reclaim`: markers that hold
  no record or whose blob has none; then records no marker references, each
  before its data file; then data files no record names, unless an add of this
  pool is writing one or a reader has it open. `reclaim` counts data files
  removed and skips what this pool is writing whatever `grace` is (which must
  still be positive).
- **Records** are written byte for byte as Go's `json.Encoder` writes them,
  and read as Go's `json.Unmarshal` reads them: member names matched without
  regard to case, the last of a repeated member winning, `null` leaving a member
  as it was, bytes that are not UTF-8 read as U+FFFD; `added` is RFC 3339 as
  Go's `time.Parse` takes it, written in UTC to the millisecond (`Date.now()`,
  Go's clock on js/wasm).

### Where it differs from Go's

- **An `added` time before 1970 reads as unknown** (`Info::added` is
  `Error::Unsupported`): on wasm32 the crate's clock, `web_time::SystemTime`,
  has no earlier time. No writer makes one.
- **A dropped future** is the port's cancellation: an add dropped while it
  writes or verifies closes its handle and removes its data file a moment
  later; dropped while it publishes it leaves what a terminated worker would,
  for the next sweep. Go sees a canceled context only between OPFS calls.
- A read is not limited to 1 MiB and needs no JS-side buffer.

### How it is tested

`tests/opfs` runs in headless Chromium: `run.mjs` serves a page that starts
dedicated workers -- the Rust store (`examples/opfs_harness.rs`, built by
`wasm-bindgen --target web`) and Go flob's store at the pinned commit
(`tests/go/opfs`, built for js/wasm with the toolchain's `wasm_exec.js`) --
which answer the same commands, while the page reads and writes the OPFS
itself through the async API, as a third implementation would.

```sh
cargo build --features opfs,testkit --target wasm32-unknown-unknown --example opfs_harness
wasm-bindgen --target web --out-dir target/opfs/pkg target/wasm32-unknown-unknown/debug/examples/opfs_harness.wasm
(cd tests/go && GOOS=js GOARCH=wasm go build -o ../../target/opfs/go.wasm ./opfs)
(cd tests/opfs && npm ci && npx playwright-core install --only-shell chromium)
node tests/opfs/run.mjs target/opfs/pkg target/opfs/go.wasm   # FLOB_OPFS_RUN=<regexp> picks tests
```

- `kit/*`: every case of `flob::testkit`, in a worker.
- Go's own OPFS tests, ported: readers sharing a handle, an erase giving the
  space back (also while a reader is open), a label cut short, a reclaim
  beside an add in flight, a second opener (in the same worker, another worker,
  and Go, both ways; `close` and dropping both release), wrong lengths.
- `layout`: Go and the port run the same 50 operations -- adds, labels, links,
  pool links, erasures, walks, reclaims, in namespaces with tricky IDs (empty,
  `.`, `..`, `a/b`, NUL, `한글`, `~`, spaces, `%2F`, `CON`, `trailing.`) and
  labels with escapes -- on two directories; the answers are alike, and so is
  every file, byte for byte, but for `added` and the random data file names
  (compared through the records that name them).
- `cross/*`: one directory, both ways: one writes and closes, the other opens
  and reads everything alike (`added` included), labels, erases (the last
  reference and not), links, pool-links, reclaims and adds; the first reads
  what it left.
- `records read alike`: 65 markers and 8 blob records written by hand (case,
  repeated members, `null`, numbers Go refuses, escapes, bytes that are not
  UTF-8, torn and garbage lines, RFC 3339 edge cases) opened by both: the same
  answers and the same files left after each one's sweep, but for the `added`
  time before 1970 above.
- `directory at a record`: a directory where a marker, and where a blob
  record a marker names, should be: both read it as absent alike, erase and
  reclaim without failing, and leave the directories.
- `kill/*`: a worker terminated in an add (while writing the bytes, after
  them, after the record), an erase (after the marker, after the record) and
  an opening sweep (after each step), and Go terminated in an add; each time
  the directory as left holds only whole, verified blobs, and reopened by the
  port and by Go, the first blob is whole, the interrupted one absent from the
  store and the pool, nothing is left over, and it can be added again.
- `large`: 64 MiB added from a stream and read back in ranges and whole with
  the wasm memory reported, and the space given back after erase and reclaim.

### Dependencies (`opfs` only)

| Crate | For |
| --- | --- |
| `web-sys` (`FileSystemDirectoryHandle`, `FileSystemFileHandle`, `FileSystemHandle`, `FileSystemSyncAccessHandle`, `FileSystemGetFileOptions`, `FileSystemGetDirectoryOptions`, `FileSystemReadWriteOptions`, `StorageManager`) | the File System API; none of these is behind `web_sys_unstable_apis` |
| `js-sys` | `navigator.storage`, `crypto.getRandomValues`, `Date.now()`, a directory's entries |
| `wasm-bindgen`, `wasm-bindgen-futures` | the bindings, and the promises awaited |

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
- The HTTP backend, handler, client and their authorization, and the `flob`
  CLI.

## Minimum supported Rust

1.86. CI builds with the toolchain `rust-toolchain.toml` pins and checks the
crate with 1.86.

## License

Apache-2.0, as Go flob.
