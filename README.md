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
both make the same of digests, namespace IDs and label keys.

## Backends

| Backend | Feature | Targets | Status |
| --- | --- | --- | --- |
| Memory (`MemStores`) | `mem` (default) | native, wasm32 | done |
| File system (Go's `OsStores`) | `fs` | native | planned |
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

## Not ported

- Go's decorators: `CacheStore`/`CacheStores` (read-through cache),
  `FallbackStore`, `AllowDuplicates`, `CheckExistence`, `PrepareDigest`,
  `FixedStores`.
- Resumable staged uploads (`Stager`, `Stage`, `StageCleaner`) and fills
  (`Filler`, read while written).
- `OsStore.Adopt` (publish an existing file by hard link).
- The HTTP backend, handler, client and their authorization, the SQL backend,
  and the `flob` CLI.

## Minimum supported Rust

1.86. CI builds with the toolchain `rust-toolchain.toml` pins and checks the
crate with 1.86.

## License

Apache-2.0, as Go flob.
