# flob

A content-addressable blob store: a blob's only key is its digest, and stores
are namespaces over a pool they share.

This is the Rust port of the Go library
[`github.com/lesomnus/flob`](https://github.com/lesomnus/flob), on the same
on-storage layouts, so a pool one wrote the other reads. It is being built: the
public API, the in-memory backend and the contract tests come first, then the
file-system, S3 and OPFS backends.

## License

Apache-2.0, as Go flob.
