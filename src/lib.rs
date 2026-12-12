//! A content-addressable blob store: a blob's only key is its digest, and
//! stores are namespaces over a pool they share. The Rust port of
//! [`github.com/lesomnus/flob`](https://github.com/lesomnus/flob); the API
//! comes next.
