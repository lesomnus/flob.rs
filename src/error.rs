//! The errors of every operation, one variant per sentinel of Go flob.

use core::fmt;

use crate::{Digest, DigestError};

/// The result of a flob operation.
pub type Result<T, E = Error> = core::result::Result<T, E>;

/// What an operation fails with. Each variant that Go flob has a sentinel for
/// carries its meaning, so a caller matches on the variant where Go uses
/// `errors.Is`. Which operation returns which is documented on the operation.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The store has no such blob (Go's `ErrNotExist`).
    NotExist,
    /// The store already references the digest (Go's `ErrAlreadyExists`). Go
    /// returns partial metadata beside the error; its one dependable field, the
    /// digest, is carried here.
    AlreadyExists(Digest),
    /// A digest string is not valid (the errors of Go's `Digest.Sanitize`).
    InvalidDigest(DigestError),
    /// The content is not the digest it was given as, or a size given with a
    /// digest is not the blob's (Go's `ErrDigestMismatch`).
    DigestMismatch,
    /// A [`crate::Linker`] was given a source of another pool or kind (Go's
    /// `ErrIncompatibleStore`).
    IncompatibleStore,
    /// [`crate::UploadPresigner::presign_add`] or
    /// [`crate::NamespaceUploader::presign_upload`] issues no upload, for the
    /// cause given; the blob can still be added through [`crate::Store::add`]
    /// (Go's `ErrPresignUnavailable`). See [`crate::PresignChecker`].
    PresignUnavailable(String),
    /// The store cannot tell this, such as when a blob was added (Go's
    /// `errors.ErrUnsupported`).
    Unsupported,
    /// The operation is not implemented by this store or on this platform (Go's
    /// `ErrUnimplemented`).
    Unimplemented,
    /// [`crate::Reclaimer::reclaim`] refuses a grace of zero, which could take a
    /// blob an add is still committing.
    NoGrace,
    /// Another opener holds the directory: in this worker, another worker or
    /// another tab of the origin, in this port or in Go (Go's `ErrOpfsInUse`).
    /// Only the constructors of `OpfsStores` answer it (feature `opfs`).
    InUse,
    /// The blob is larger than the store takes; the limit is given (Go's
    /// `ErrBlobTooLarge`). The SQL backend answers it (features `sql-sqlite`,
    /// `sql-postgres`), and the S3 backend for a presigned upload over what one
    /// PUT takes (feature `s3`).
    BlobTooLarge(u64),
    /// The SQL tables are missing or of a layout this version does not know;
    /// the message names every missing table or both layouts (Go's
    /// `ErrSqlNotInitialized`). Only `SqlStores::init` and `SqlStores::check`
    /// answer it (features `sql-sqlite`, `sql-postgres`).
    SqlNotInitialized(String),
    /// The reader given to an add, or the backend's own I/O, failed.
    Io(std::io::Error),
    /// Any other failure of a backend.
    Other(Box<dyn std::error::Error + Send + Sync>),
}

impl Error {
    /// Wraps a backend's own error.
    pub fn other(e: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Error {
        Error::Other(e.into())
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::NotExist => f.write_str("not exist"),
            Error::AlreadyExists(d) => write!(f, "already exists: {d}"),
            Error::InvalidDigest(e) => write!(f, "invalid digest: {e}"),
            Error::DigestMismatch => f.write_str("digest mismatch"),
            Error::IncompatibleStore => f.write_str("incompatible store"),
            Error::PresignUnavailable(why) => write!(f, "presigned upload unavailable: {why}"),
            Error::Unsupported => f.write_str("unsupported operation"),
            Error::Unimplemented => f.write_str("unimplemented"),
            Error::NoGrace => f.write_str(
                "reclaim: a grace of nothing reclaims a blob an Add is still committing",
            ),
            Error::InUse => f.write_str("opfs: the directory is held by another opener"),
            Error::BlobTooLarge(n) => write!(f, "blob too large: over {n} bytes"),
            Error::SqlNotInitialized(what) => write!(f, "sql tables not initialized: {what}"),
            Error::Io(e) => write!(f, "read: {e}"),
            Error::Other(e) => fmt::Display::fmt(e, f),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::InvalidDigest(e) => Some(e),
            Error::Io(e) => Some(e),
            Error::Other(e) => Some(&**e),
            _ => None,
        }
    }
}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Error {
        Error::Io(e)
    }
}

impl From<DigestError> for Error {
    fn from(e: DigestError) -> Error {
        Error::InvalidDigest(e)
    }
}

/// What a failed [`crate::Reclaimer::reclaim`] answers: the error, and how many
/// blobs it had removed before it, since a reclaim may make progress and still
/// fail (Go returns both).
#[derive(Debug)]
pub struct ReclaimError {
    /// Blobs whose bytes were removed before the failure.
    pub removed: usize,
    /// The failure.
    pub error: Error,
}

impl fmt::Display for ReclaimError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} (after removing {})", self.error, self.removed)
    }
}

impl std::error::Error for ReclaimError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.error)
    }
}

impl From<Error> for ReclaimError {
    fn from(error: Error) -> ReclaimError {
        ReclaimError { removed: 0, error }
    }
}
