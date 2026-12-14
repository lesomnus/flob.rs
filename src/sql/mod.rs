//! The SQL backend: Go flob's `SqlStores`, on the same tables, so a database
//! a Go process wrote is read here and the other way, even at once.
//!
//! ```text
//! flob_blob   (id, digest, size, chunk_size, touched)   one row per stored blob
//! flob_chunk  (blob_id, seq, data)                       its bytes, chunk_size at a time
//! flob_ref    (ns, digest, blob_id, size, labels, added) one row per store's reference
//! flob_meta   (k, v)                                     schema = 1
//! ```
//!
//! `blob.id` is 16 random bytes in lowercase hex; `blob.digest` is NULL while
//! the blob is being written. `ref.ns` is [`crate::namespace_segment`] of the
//! namespace ID, `ref.labels` the labels in `http.Header.Write` form (NULL for
//! none), and `added` and `touched` are Unix nanoseconds.

mod queries;

use core::fmt;
use core::pin::Pin;
use core::task::{Context, Poll};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use diesel::connection::Connection;
use diesel::sql_types::{BigInt, Binary, Bool, Integer, Nullable, Text};
use diesel::{OptionalExtension, QueryableByName, RunQueryDsl, sql_query};
use event_listener::Listener as _;

use crate::header as labels;
use crate::io::read;
use crate::{
    AddMeta, Algorithm, BlobReader, BoxFuture, BoxStream, Digest, Error, Info, Labels, Linker,
    Meta, Namespacer, PoolLinker, ReclaimError, Reclaimer, Result, Source, Store, Stores,
    SystemTime, Walker, innermost, loader,
};

use queries::{PAGE, Queries, SCHEMA, TABLES};

const DEFAULT_PREFIX: &str = "flob_";
const DEFAULT_CHUNK_SIZE: usize = 256 << 10;
const MAX_CHUNK_SIZE: usize = 1 << 30;
const DEFAULT_MAX_BLOB_SIZE: u64 = 64 << 20;
/// How often a publish runs before its error is returned: two publishers of
/// one digest collide on its unique index, and the one that loses finds the
/// other's blob when it runs again (Go's `sqlPublishAttempts`).
const PUBLISH_ATTEMPTS: usize = 3;
/// How many connections the pool keeps open while nothing uses them.
const MAX_IDLE: usize = 8;

/// A connection to the database a [`SqlStores`] keeps its tables in. The
/// variant is the dialect: which one there is decides every statement.
///
/// Each variant is there with its feature: `sql-postgres`, `sql-sqlite`.
#[non_exhaustive]
pub enum SqlConnection {
    /// PostgreSQL.
    #[cfg(feature = "sql-postgres")]
    Postgres(diesel::PgConnection),
    /// SQLite.
    #[cfg(feature = "sql-sqlite")]
    Sqlite(diesel::SqliteConnection),
}

#[cfg(feature = "sql-postgres")]
impl From<diesel::PgConnection> for SqlConnection {
    fn from(c: diesel::PgConnection) -> SqlConnection {
        SqlConnection::Postgres(c)
    }
}

#[cfg(feature = "sql-sqlite")]
impl From<diesel::SqliteConnection> for SqlConnection {
    fn from(c: diesel::SqliteConnection) -> SqlConnection {
        SqlConnection::Sqlite(c)
    }
}

impl fmt::Debug for SqlConnection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            #[cfg(feature = "sql-postgres")]
            SqlConnection::Postgres(_) => "SqlConnection::Postgres",
            #[cfg(feature = "sql-sqlite")]
            SqlConnection::Sqlite(_) => "SqlConnection::Sqlite",
        })
    }
}

/// Opens a connection to the database, each time it is called: the caller's
/// half of a [`SqlStores`] (Go's `*sql.DB`). It is called on the blocking
/// pool, and may block.
///
/// Everything about a connection flob does not need to decide is the
/// connector's: SQLite's busy timeout and journal mode (`PRAGMA
/// busy_timeout`, `PRAGMA journal_mode = wal`), PostgreSQL's statement timeout
/// and `search_path`. flob sets nothing on a connection. Two pools whose
/// connectors are one `Arc` (and whose table prefix is one) are one database
/// to [`Linker`].
pub type SqlConnector =
    Arc<dyn Fn() -> diesel::ConnectionResult<SqlConnection> + Send + Sync + 'static>;

/// Configures [`SqlStores::new`] (Go's `SqlConfig`). [`SqlConfig::new`] fills in
/// the defaults.
#[non_exhaustive]
pub struct SqlConfig {
    /// Opens a connection, required. See [`SqlConnector`].
    pub connect: SqlConnector,
    /// Put before the name of every table, so that several pools can share one
    /// database. `flob_` by default. It may hold only `a-z`, `0-9` and `_`, may
    /// not begin with a digit, and is 1 to 48 bytes long.
    pub table_prefix: String,
    /// How many bytes of a blob one row holds: 256 KiB by default, 1 byte to
    /// 1 GiB. A blob keeps the chunk size it was added with.
    pub chunk_size: usize,
    /// The largest blob an add takes; a larger one is [`Error::BlobTooLarge`].
    /// 64 MiB by default; `None` takes any.
    pub max_blob_size: Option<u64>,
    /// The most connections the pool has open at once, in use or idle; `None`
    /// (the default) bounds nothing, as Go's `*sql.DB` by default. An
    /// operation past the bound waits for a connection to come back rather
    /// than fail or open another. No connection is held while flob waits on
    /// its caller, so a slow upload or reader does not hold one. `Some(0)` is
    /// refused.
    pub max_open: Option<usize>,
}

impl SqlConfig {
    /// The defaults, with `connect` to open connections.
    pub fn new(
        connect: impl Fn() -> diesel::ConnectionResult<SqlConnection> + Send + Sync + 'static,
    ) -> SqlConfig {
        SqlConfig {
            connect: Arc::new(connect),
            table_prefix: DEFAULT_PREFIX.to_owned(),
            chunk_size: DEFAULT_CHUNK_SIZE,
            max_blob_size: Some(DEFAULT_MAX_BLOB_SIZE),
            max_open: None,
        }
    }
}

impl fmt::Debug for SqlConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SqlConfig")
            .field("table_prefix", &self.table_prefix)
            .field("chunk_size", &self.chunk_size)
            .field("max_blob_size", &self.max_blob_size)
            .field("max_open", &self.max_open)
            .finish_non_exhaustive()
    }
}

/// A pool kept in the tables of a SQL database, PostgreSQL or SQLite, through
/// diesel (Go's `SqlStores`): the same tables and values Go flob's SQL backend
/// reads and writes, so the two share a database.
///
/// The caller opens connections ([`SqlConfig::connect`]); the pool keeps a few
/// it opened while nothing uses them and uses them again, and holds none while
/// it waits on its caller: a reader holds none between reads, and an add none
/// while it reads the caller's bytes. Every statement runs on the
/// [`blocking`] crate's thread pool, so any executor drives it.
///
/// Its stores implement [`Linker`], [`PoolLinker`] and [`Walker`]; it
/// implements [`Namespacer`] and [`Reclaimer`]. It does not implement a
/// presigner. [`Store::erase`] never removes bytes: [`Reclaimer::reclaim`]
/// does. Making one does not touch the database: [`SqlStores::init`] makes
/// the tables, and [`SqlStores::check`] tells whether they are there. A clone
/// is the same pool.
#[derive(Clone)]
pub struct SqlStores {
    inner: Arc<Inner>,
}

/// One namespace of a [`SqlStores`] (Go's `SqlStore`).
#[derive(Clone)]
pub struct SqlStore {
    inner: Arc<Inner>,
    id: String,
    /// `id` as the `ns` column holds it.
    ns: String,
}

impl fmt::Debug for SqlStores {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SqlStores")
            .field("table_prefix", &self.inner.prefix)
            .finish_non_exhaustive()
    }
}

impl fmt::Debug for SqlStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SqlStore")
            .field("table_prefix", &self.inner.prefix)
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

struct Inner {
    connect: SqlConnector,
    slots: Mutex<Slots>,
    /// Notified when a connection comes back or a slot is given up.
    freed: event_listener::Event,
    max_open: Option<usize>,
    prefix: String,
    chunk_size: usize,
    max_blob_size: Option<u64>,
    #[cfg(feature = "sql-postgres")]
    pg: Queries,
    #[cfg(feature = "sql-sqlite")]
    lite: Queries,
}

/// What a statement fails with: the database's error, after which the
/// connection is not used again, or flob's own.
enum Fail {
    Db(diesel::result::Error),
    Flob(Error),
}

impl From<diesel::result::Error> for Fail {
    fn from(e: diesel::result::Error) -> Fail {
        Fail::Db(e)
    }
}

impl From<Error> for Fail {
    fn from(e: Error) -> Fail {
        Fail::Flob(e)
    }
}

/// A database error, with what was being done.
#[derive(Debug)]
struct SqlError {
    what: &'static str,
    source: Box<dyn std::error::Error + Send + Sync>,
}

impl fmt::Display for SqlError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "sql: {}: {}", self.what, self.source)
    }
}

impl std::error::Error for SqlError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&*self.source)
    }
}

fn sql_error(what: &'static str, e: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Error {
    Error::other(SqlError {
        what,
        source: e.into(),
    })
}

/// A staged blob a reclaim took: the add took longer than the grace (Go's
/// `errSqlStagedGone`).
#[derive(Debug)]
struct StagedGone;

impl fmt::Display for StagedGone {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(
            "staged blob was reclaimed before it was published; the reclaim's grace is shorter than this Add took",
        )
    }
}

impl std::error::Error for StagedGone {}

fn is_staged_gone(e: &Error) -> bool {
    matches!(e, Error::Other(e) if e.is::<StagedGone>())
}

/// Runs `$body` with `$c` the connection of `$conn` as its own type and `$q`
/// the statements of its dialect.
macro_rules! on {
    ($conn:expr, |$c:ident| $body:expr) => {
        match &mut *$conn {
            #[cfg(feature = "sql-postgres")]
            SqlConnection::Postgres($c) => $body,
            #[cfg(feature = "sql-sqlite")]
            SqlConnection::Sqlite($c) => $body,
        }
    };
    ($conn:expr, $inner:expr, |$c:ident, $q:ident| $body:expr) => {
        match &mut *$conn {
            #[cfg(feature = "sql-postgres")]
            SqlConnection::Postgres($c) => {
                let $q = &$inner.pg;
                $body
            }
            #[cfg(feature = "sql-sqlite")]
            SqlConnection::Sqlite($c) => {
                let $q = &$inner.lite;
                $body
            }
        }
    };
}

/// Runs `$body` as one transaction, as [`on`] does. On SQLite it begins with
/// `BEGIN IMMEDIATE`: it takes the write lock at once, so a transaction that
/// reads before it writes never fails to become the writer (Go begins each
/// with a write for the same end).
macro_rules! tx {
    ($conn:expr, $inner:expr, |$c:ident, $q:ident| $body:expr) => {
        match &mut *$conn {
            #[cfg(feature = "sql-postgres")]
            SqlConnection::Postgres(c) => {
                let $q = &$inner.pg;
                c.transaction::<_, Fail, _>(|$c| $body)
            }
            #[cfg(feature = "sql-sqlite")]
            SqlConnection::Sqlite(c) => {
                let $q = &$inner.lite;
                c.immediate_transaction::<_, Fail, _>(|$c| $body)
            }
        }
    };
}

mod reader;

#[derive(QueryableByName)]
struct One {
    #[diesel(sql_type = Integer)]
    #[allow(dead_code)]
    one: i32,
}

#[derive(QueryableByName)]
struct RefStat {
    #[diesel(sql_type = BigInt)]
    size: i64,
    #[diesel(sql_type = BigInt)]
    added: i64,
}

#[derive(QueryableByName)]
struct RefLabels {
    #[diesel(sql_type = Nullable<Binary>)]
    labels: Option<Vec<u8>>,
}

#[derive(QueryableByName)]
struct RefOpen {
    #[diesel(sql_type = BigInt)]
    size: i64,
    #[diesel(sql_type = BigInt)]
    added: i64,
    #[diesel(sql_type = Text)]
    blob_id: String,
    #[diesel(sql_type = Integer)]
    chunk_size: i32,
}

#[derive(QueryableByName)]
struct RefSource {
    #[diesel(sql_type = Text)]
    blob_id: String,
    #[diesel(sql_type = BigInt)]
    size: i64,
    #[diesel(sql_type = Nullable<Binary>)]
    labels: Option<Vec<u8>>,
}

#[derive(QueryableByName)]
struct RefRow {
    #[diesel(sql_type = Text)]
    digest: String,
    #[diesel(sql_type = BigInt)]
    size: i64,
    #[diesel(sql_type = BigInt)]
    added: i64,
}

#[derive(QueryableByName)]
struct NsRow {
    #[diesel(sql_type = Text)]
    ns: String,
}

#[derive(QueryableByName)]
struct BlobId {
    #[diesel(sql_type = Text)]
    id: String,
}

#[derive(QueryableByName)]
struct BlobSize {
    #[diesel(sql_type = Text)]
    id: String,
    #[diesel(sql_type = BigInt)]
    size: i64,
}

#[derive(QueryableByName)]
struct Candidate {
    #[diesel(sql_type = Text)]
    id: String,
    #[diesel(sql_type = BigInt)]
    touched: i64,
}

#[derive(QueryableByName)]
struct ChunkData {
    #[diesel(sql_type = Binary)]
    data: Vec<u8>,
}

#[derive(QueryableByName)]
struct SchemaRow {
    #[diesel(sql_type = Text)]
    v: String,
}

#[derive(QueryableByName)]
struct Found {
    #[diesel(sql_type = Bool)]
    found: bool,
}

/// Now, in Unix nanoseconds (Go's `time.Now().UnixNano()`).
fn now() -> i64 {
    nanos(SystemTime::now())
}

fn nanos(t: SystemTime) -> i64 {
    match t.duration_since(SystemTime::UNIX_EPOCH) {
        Ok(d) => i64::try_from(d.as_nanos()).unwrap_or(i64::MAX),
        Err(e) => i64::try_from(e.duration().as_nanos()).map_or(i64::MIN, |n| -n),
    }
}

/// The time Unix nanoseconds `n` name (Go's `time.Unix(0, n)`).
fn time(n: i64) -> SystemTime {
    let d = Duration::from_nanos(n.unsigned_abs());
    if n >= 0 {
        SystemTime::UNIX_EPOCH + d
    } else {
        SystemTime::UNIX_EPOCH - d
    }
}

/// A new blob row's ID: 16 random bytes in lowercase hex (Go's `sqlBlobID`).
fn blob_id() -> Result<String> {
    let mut b = [0u8; 16];
    getrandom::getrandom(&mut b).map_err(|e| Error::other(format!("sql: blob id: {e}")))?;
    let mut s = String::with_capacity(32);
    for x in b {
        s.push(char::from(b"0123456789abcdef"[usize::from(x >> 4)]));
        s.push(char::from(b"0123456789abcdef"[usize::from(x & 15)]));
    }
    Ok(s)
}

/// The column value of labels: NULL for none, and for labels that write
/// nothing (Go's `sqlLabels`).
fn encode_labels(l: &Labels) -> Option<Vec<u8>> {
    if l.is_empty() {
        return None;
    }
    let b = labels::encode(l);
    (!b.is_empty()).then_some(b)
}

/// The labels a column value holds (Go's `sqlReadLabels`).
fn decode_labels(b: Option<&[u8]>) -> Result<Labels> {
    match b {
        None | Some([]) => Ok(Labels::new()),
        Some(b) => labels::decode(b).map_err(|e| Error::other(format!("read labels: {e}"))),
    }
}

/// Go's `validSqlPrefix`: a plain identifier, which needs no quoting, short
/// enough that PostgreSQL does not cut the longest name made of it.
fn valid_prefix(p: &str) -> bool {
    !p.is_empty()
        && p.len() <= 48
        && !p.as_bytes()[0].is_ascii_digit()
        && p.bytes()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_')
}

fn size_of(n: i64) -> Result<u64> {
    u64::try_from(n).map_err(|_| Error::other(format!("sql: a size of {n}")))
}

/// The connections of a pool: the idle ones, and how many are open, idle or
/// in use (each counts against [`SqlConfig::max_open`]).
struct Slots {
    idle: Vec<SqlConnection>,
    open: usize,
}

/// One open slot of the pool, with its connection once it has one. Dropping
/// it puts the connection back among the idle ones, or gives the slot up.
struct Lease {
    inner: Arc<Inner>,
    conn: Option<SqlConnection>,
}

impl Lease {
    /// The connection, opened with the connector if the slot has none yet.
    fn conn(&mut self) -> Result<&mut SqlConnection> {
        if self.conn.is_none() {
            let c = (self.inner.connect)().map_err(|e| sql_error("connect", e))?;
            self.conn = Some(c);
        }
        Ok(self.conn.as_mut().expect("a connection"))
    }

    /// Closes the connection, which the database failed on.
    fn discard(&mut self) {
        self.conn = None;
    }

    /// Runs `f` on the connection, here, and keeps the connection unless the
    /// database failed.
    fn run<T>(
        mut self,
        what: &'static str,
        f: impl FnOnce(&mut SqlConnection, &Inner) -> Result<T, Fail>,
    ) -> Result<T> {
        let inner = self.inner.clone();
        let res = f(self.conn()?, &inner);
        match res {
            Ok(v) => Ok(v),
            Err(Fail::Flob(e)) => Err(e),
            Err(Fail::Db(e)) => {
                self.discard();
                Err(sql_error(what, e))
            }
        }
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        let mut slots = self.inner.slots.lock().unwrap_or_else(|e| e.into_inner());
        match self.conn.take() {
            Some(c) if slots.idle.len() < MAX_IDLE => slots.idle.push(c),
            _ => slots.open -= 1,
        }
        drop(slots);
        self.inner.freed.notify(usize::MAX);
    }
}

impl Inner {
    /// An idle connection, or a new slot if the bound allows one.
    fn try_lease(self: &Arc<Inner>) -> Option<Lease> {
        let mut slots = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        let conn = match slots.idle.pop() {
            Some(c) => Some(c),
            None if self.max_open.is_none_or(|max| slots.open < max) => {
                slots.open += 1;
                None
            }
            None => return None,
        };
        Some(Lease {
            inner: self.clone(),
            conn,
        })
    }

    /// A slot of the pool, waiting for one to come back past the bound.
    /// Dropping the future while it waits takes nothing.
    async fn lease(self: &Arc<Inner>) -> Lease {
        loop {
            if let Some(l) = self.try_lease() {
                return l;
            }
            let listener = self.freed.listen();
            if let Some(l) = self.try_lease() {
                return l;
            }
            listener.await;
        }
    }

    /// [`Inner::lease`], blocking the thread: for what runs detached on the
    /// blocking pool.
    fn lease_blocking(self: &Arc<Inner>) -> Lease {
        loop {
            if let Some(l) = self.try_lease() {
                return l;
            }
            let listener = self.freed.listen();
            if let Some(l) = self.try_lease() {
                return l;
            }
            listener.wait();
        }
    }

    /// Whether the meta table holds the schema this version knows (Go's
    /// `checkSchema`).
    fn check_schema(&self, schema: Option<SchemaRow>) -> Result<(), Fail> {
        match schema {
            None => Err(Fail::Flob(Error::SqlNotInitialized(format!(
                "{}meta holds no schema; Init writes it",
                self.prefix
            )))),
            Some(row) if row.v != SCHEMA => Err(Fail::Flob(Error::SqlNotInitialized(format!(
                "tables under {:?} are of schema {:?} and this version knows schema {SCHEMA:?}",
                self.prefix, row.v
            )))),
            Some(_) => Ok(()),
        }
    }
}

/// Runs `f` on a connection of `inner` on the blocking pool, once the pool
/// has one for it.
async fn run<T: Send + 'static>(
    inner: &Arc<Inner>,
    what: &'static str,
    f: impl FnOnce(&mut SqlConnection, &Inner) -> Result<T, Fail> + Send + 'static,
) -> Result<T> {
    let lease = inner.lease().await;
    blocking::unblock(move || lease.run(what, f)).await
}

/// Removes what an add staged and did not publish. Its chunks go with its
/// row, or, if a reclaim took the row first, on their own; a row that was
/// published after all keeps them (Go's `dropStaged`).
fn drop_staged(conn: &mut SqlConnection, inner: &Inner, id: &str) -> Result<(), Fail> {
    tx!(conn, inner, |c, q| {
        let n = sql_query(&q.blob_drop_staged)
            .bind::<Text, _>(id)
            .execute(c)?;
        if n == 0 {
            let there = sql_query(&q.blob_exists)
                .bind::<Text, _>(id)
                .get_result::<One>(c)
                .optional()?;
            if there.is_some() {
                return Ok(());
            }
        }
        sql_query(&q.chunk_delete).bind::<Text, _>(id).execute(c)?;
        Ok(())
    })
}

impl SqlStores {
    /// The pool `cfg` describes (Go's `NewSqlStores`). It does not touch the
    /// database: [`SqlStores::init`] makes the tables.
    pub fn new(cfg: SqlConfig) -> Result<SqlStores> {
        if !valid_prefix(&cfg.table_prefix) {
            return Err(Error::other(format!(
                "sql: invalid table prefix {:?}",
                cfg.table_prefix
            )));
        }
        if cfg.max_open == Some(0) {
            return Err(Error::other("sql: max_open must be at least 1"));
        }
        if cfg.chunk_size == 0 || cfg.chunk_size > MAX_CHUNK_SIZE {
            return Err(Error::other(
                "sql: chunk size must be between 1 byte and 1GiB",
            ));
        }
        let prefix = cfg.table_prefix;
        Ok(SqlStores {
            inner: Arc::new(Inner {
                connect: cfg.connect,
                slots: Mutex::new(Slots {
                    idle: Vec::new(),
                    open: 0,
                }),
                freed: event_listener::Event::new(),
                max_open: cfg.max_open,
                chunk_size: cfg.chunk_size,
                max_blob_size: cfg.max_blob_size,
                #[cfg(feature = "sql-postgres")]
                pg: Queries::new(&prefix, true),
                #[cfg(feature = "sql-sqlite")]
                lite: Queries::new(&prefix, false),
                prefix,
            }),
        })
    }

    /// The prefix of the pool's tables.
    pub fn table_prefix(&self) -> &str {
        &self.inner.prefix
    }

    /// The store of the namespace `id`, as its own type. It writes nothing: a
    /// namespace is in the tables once it holds a reference.
    pub fn sql_store(&self, id: &str) -> SqlStore {
        SqlStore {
            inner: self.inner.clone(),
            id: id.to_owned(),
            ns: crate::namespace_segment(id).into_owned(),
        }
    }

    /// Makes the tables if they are not there, and checks that tables which
    /// are there are of the layout this version knows (Go's `Init`): a
    /// layout it does not know is [`Error::SqlNotInitialized`]. It may run any
    /// number of times, from any number of processes at once, Go's among
    /// them.
    ///
    /// On PostgreSQL it runs in one transaction that holds the advisory lock
    /// Go's takes (`pg_advisory_xact_lock(hashtext('flob:' || prefix))`), and
    /// stores a fresh chunk table's bytes out of line, uncompressed (`SET
    /// STORAGE EXTERNAL`). On SQLite each statement commits on its own and
    /// none undoes another, so a process that stops halfway leaves what the
    /// next `init` finishes.
    pub async fn init(&self) -> Result<()> {
        run(&self.inner, "init", |conn, inner| {
            on!(conn, |c| c.init_tables(inner))
        })
        .await
    }

    /// Answers whether the tables are there and of the layout this version
    /// knows, without writing: no DDL, no lock, nothing a process without the
    /// right to create tables could not do (Go's `Check`). It is for a process
    /// that does not migrate, to refuse to start on a database nobody ran
    /// [`SqlStores::init`] on, rather than fail at its first add.
    ///
    /// A missing table or an unknown layout is [`Error::SqlNotInitialized`],
    /// with every missing table named or both layouts given; an error of the
    /// database is not.
    ///
    /// Tables are looked up where unqualified names resolve: on PostgreSQL
    /// through the connection's `search_path` (`to_regclass`), as `init`
    /// creates them; on SQLite in the main schema (`sqlite_master`), not in
    /// TEMP or attached ones.
    pub async fn check(&self) -> Result<()> {
        run(&self.inner, "check", |conn, inner| {
            let mut missing = Vec::new();
            for table in TABLES {
                let name = format!("{}{table}", inner.prefix);
                let found = on!(conn, |c| c.table_exists(&name)?);
                if !found {
                    missing.push(name);
                }
            }
            if !missing.is_empty() {
                let what = if missing.len() == 1 {
                    format!("table {} is", missing[0])
                } else {
                    format!("tables {} are", missing.join(", "))
                };
                return Err(Fail::Flob(Error::SqlNotInitialized(format!(
                    "{what} missing; Init makes them"
                ))));
            }
            let schema = on!(conn, inner, |c, q| sql_query(&q.schema)
                .get_result::<SchemaRow>(c)
                .optional()?);
            inner.check_schema(schema)
        })
        .await
    }
}

/// A connection of one dialect: what `init` and `check` do differently on each.
trait Dialect: Connection {
    fn init_tables(&mut self, inner: &Inner) -> Result<(), Fail>;
    fn table_exists(&mut self, name: &str) -> Result<bool, Fail>;
}

#[cfg(feature = "sql-postgres")]
impl Dialect for diesel::PgConnection {
    fn init_tables(&mut self, inner: &Inner) -> Result<(), Fail> {
        let q = &inner.pg;
        // Replicas that start together would race on the catalog with CREATE
        // ... IF NOT EXISTS, so one at a time, in one transaction, under the
        // lock Go's Init takes too.
        self.transaction::<_, Fail, _>(|c| {
            sql_query("SELECT pg_advisory_xact_lock(hashtext($1))")
                .bind::<Text, _>(format!("flob:{}", inner.prefix))
                .execute(c)?;
            let fresh = sql_query("SELECT to_regclass($1) IS NULL AS found")
                .bind::<Text, _>(&q.chunk_table)
                .get_result::<Found>(c)?
                .found;
            for t in &q.tables {
                sql_query(t).execute(c)?;
            }
            if fresh {
                sql_query(&q.chunk_storage).execute(c)?;
            }
            let schema = sql_query(&q.schema).get_result::<SchemaRow>(c).optional()?;
            inner.check_schema(schema)
        })
    }

    fn table_exists(&mut self, name: &str) -> Result<bool, Fail> {
        Ok(sql_query("SELECT to_regclass($1) IS NOT NULL AS found")
            .bind::<Text, _>(name)
            .get_result::<Found>(self)?
            .found)
    }
}

#[cfg(feature = "sql-sqlite")]
impl Dialect for diesel::SqliteConnection {
    fn init_tables(&mut self, inner: &Inner) -> Result<(), Fail> {
        let q = &inner.lite;
        for t in &q.tables {
            sql_query(t).execute(self)?;
        }
        let schema = sql_query(&q.schema)
            .get_result::<SchemaRow>(self)
            .optional()?;
        inner.check_schema(schema)
    }

    fn table_exists(&mut self, name: &str) -> Result<bool, Fail> {
        Ok(sql_query(
            "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?) AS found",
        )
        .bind::<Text, _>(name)
        .get_result::<Found>(self)?
        .found)
    }
}

impl Stores for SqlStores {
    fn store(&self, id: &str) -> Arc<dyn Store> {
        Arc::new(self.sql_store(id))
    }
    fn namespacer(&self) -> Option<&dyn Namespacer> {
        Some(self)
    }
    fn reclaimer(&self) -> Option<&dyn Reclaimer> {
        Some(self)
    }
}

/// What an add staged, removed unless it is published or handed on.
struct Staged {
    inner: Arc<Inner>,
    id: Option<String>,
}

impl Staged {
    fn id(&self) -> &str {
        self.id.as_deref().expect("a staged blob")
    }

    /// The blob was published: nothing to remove.
    fn keep(mut self) {
        self.id = None;
    }

    /// Removes it now, as Go's deferred `dropStaged` does; its failure leaves
    /// the blob to a reclaim.
    async fn discard(mut self) {
        if let Some(id) = self.id.take() {
            let _ = run(&self.inner, "drop staged blob", move |conn, inner| {
                drop_staged(conn, inner, &id)
            })
            .await;
        }
    }
}

impl Drop for Staged {
    fn drop(&mut self) {
        // The add was dropped mid-write: remove what it staged off this
        // thread.
        if let Some(id) = self.id.take() {
            let inner = self.inner.clone();
            blocking::unblock(move || {
                let lease = inner.lease_blocking();
                let _ = lease.run("drop staged blob", |conn, inner| {
                    drop_staged(conn, inner, &id)
                });
            })
            .detach();
        }
    }
}

impl SqlStore {
    /// The namespace ID of this store.
    pub fn id(&self) -> &str {
        &self.id
    }

    fn info(&self, d: Digest, size: u64, added: i64) -> Info {
        let (inner, ns, digest) = (self.inner.clone(), self.ns.clone(), d.clone());
        let labels = loader(move || {
            let (inner, ns, d) = (inner.clone(), ns.clone(), digest.clone());
            async move {
                let row = run(&inner, "read labels", move |conn, inner| {
                    on!(conn, inner, |c, q| Ok(sql_query(&q.ref_labels)
                        .bind::<Text, _>(&ns)
                        .bind::<Text, _>(d.as_str())
                        .get_result::<RefLabels>(c)
                        .optional()?))
                })
                .await?;
                match row {
                    None => Err(Error::NotExist),
                    Some(row) => decode_labels(row.labels.as_deref()),
                }
            }
        });
        Info::new(d, size, Some(time(added)), Some(labels))
    }

    /// Writes the reference to `d` in one transaction, onto the blob already
    /// there if there is one and onto the staged one if not, and answers the
    /// blob it used (Go's `publish`).
    ///
    /// Touching the blob there is in the same transaction that writes its
    /// reference is what keeps a reclaim from taking it: the reclaim's delete
    /// asks that the touch be the one it listed, and that no reference name
    /// the blob.
    async fn publish(
        &self,
        staged: &str,
        d: &Digest,
        size: u64,
        labels: Option<Vec<u8>>,
    ) -> Result<String> {
        let (ns, staged, d) = (self.ns.clone(), staged.to_owned(), d.clone());
        let size = i64::try_from(size).map_err(|_| Error::other("sql: blob too large"))?;
        run(&self.inner, "publish", move |conn, inner| {
            tx!(conn, inner, |c, q| {
                let now = now();
                let n = sql_query(&q.blob_touch_digest)
                    .bind::<BigInt, _>(now)
                    .bind::<Text, _>(d.as_str())
                    .execute(c)?;
                let blob = if n > 0 {
                    sql_query(&q.blob_by_digest)
                        .bind::<Text, _>(d.as_str())
                        .get_result::<BlobId>(c)?
                        .id
                } else {
                    let n = sql_query(&q.blob_publish)
                        .bind::<Text, _>(d.as_str())
                        .bind::<BigInt, _>(size)
                        .bind::<BigInt, _>(now)
                        .bind::<Text, _>(&staged)
                        .execute(c)?;
                    if n == 0 {
                        return Err(Fail::Flob(Error::other(StagedGone)));
                    }
                    staged.clone()
                };
                let n = sql_query(&q.ref_insert)
                    .bind::<Text, _>(&ns)
                    .bind::<Text, _>(d.as_str())
                    .bind::<Text, _>(&blob)
                    .bind::<BigInt, _>(size)
                    .bind::<Nullable<Binary>, _>(labels.as_deref())
                    .bind::<BigInt, _>(now)
                    .execute(c)?;
                if n == 0 {
                    return Err(Fail::Flob(Error::AlreadyExists(d.clone())));
                }
                Ok(blob)
            })
        })
        .await
    }

    /// Reads the bytes into chunk rows of `staged`, hashing them, and answers
    /// their digest and size.
    async fn write_chunks(
        &self,
        staged: &str,
        algorithm: Algorithm,
        reader: &mut dyn Source,
    ) -> Result<(Digest, u64)> {
        let chunk = self.inner.chunk_size;
        let mut hasher = algorithm.hasher();
        let mut buf = vec![0u8; chunk];
        let mut size = 0u64;
        for seq in 0i32.. {
            // Go's io.ReadFull: a chunk is full but for the last.
            let mut n = 0;
            while n < chunk {
                let got = read(reader, &mut buf[n..]).await.map_err(Error::Io)?;
                if got == 0 {
                    break;
                }
                n += got;
            }
            if n > 0 {
                size += n as u64;
                if let Some(max) = self.inner.max_blob_size {
                    if size > max {
                        return Err(Error::BlobTooLarge(max));
                    }
                }
                hasher.update(&buf[..n]);
                let id = staged.to_owned();
                let (back, written) = run(&self.inner, "stage chunk", move |conn, inner| {
                    let written = on!(conn, inner, |c, q| sql_query(&q.chunk_insert)
                        .bind::<Text, _>(&id)
                        .bind::<Integer, _>(seq)
                        .bind::<Binary, _>(&buf[..n])
                        .bind::<Text, _>(&id)
                        .execute(c)?);
                    Ok((buf, written))
                })
                .await?;
                buf = back;
                if written == 0 {
                    return Err(Error::other(StagedGone));
                }
            }
            if n < chunk {
                break;
            }
        }
        Ok((hasher.finalize(), size))
    }
}

impl Store for SqlStore {
    /// The bytes are written a chunk at a time, each in its own statement,
    /// under a blob row without a digest; one short transaction then gives the
    /// row its digest, or finds the bytes already there and uses those, and
    /// writes the reference (Go's `Add`). No connection is held while the
    /// reader is read. A failed or dropped add removes what it wrote.
    fn add<'a>(&'a self, meta: AddMeta, reader: &'a mut dyn Source) -> BoxFuture<'a, Result<Meta>> {
        Box::pin(async move {
            let algorithm = match &meta.digest {
                Some(d) => {
                    let (ns, given) = (self.ns.clone(), d.clone());
                    let there = run(&self.inner, "find reference", move |conn, inner| {
                        on!(conn, inner, |c, q| Ok(sql_query(&q.ref_exists)
                            .bind::<Text, _>(&ns)
                            .bind::<Text, _>(given.as_str())
                            .get_result::<One>(c)
                            .optional()?
                            .is_some()))
                    })
                    .await?;
                    if there {
                        return Err(Error::AlreadyExists(d.clone()));
                    }
                    d.algorithm()
                }
                None => Algorithm::CANONICAL,
            };

            let id = blob_id()?;
            let chunk_size = i32::try_from(self.inner.chunk_size).expect("at most 1 GiB");
            let stage_id = id.clone();
            run(&self.inner, "stage blob", move |conn, inner| {
                on!(conn, inner, |c, q| sql_query(&q.blob_stage)
                    .bind::<Text, _>(&stage_id)
                    .bind::<Integer, _>(chunk_size)
                    .bind::<BigInt, _>(now())
                    .execute(c)?);
                Ok(())
            })
            .await?;
            let staged = Staged {
                inner: self.inner.clone(),
                id: Some(id),
            };

            let (d, size) = match self.write_chunks(staged.id(), algorithm, reader).await {
                Ok(v) => v,
                Err(e) => {
                    staged.discard().await;
                    return Err(e);
                }
            };
            if meta.digest.as_ref().is_some_and(|want| *want != d) {
                staged.discard().await;
                return Err(Error::DigestMismatch);
            }

            let value = encode_labels(&meta.labels);
            let mut attempt = 1;
            loop {
                match self.publish(staged.id(), &d, size, value.clone()).await {
                    Ok(used) => {
                        if used == staged.id() {
                            staged.keep();
                        } else {
                            staged.discard().await;
                        }
                        return Ok(Meta {
                            digest: d,
                            size,
                            labels: meta.labels,
                        });
                    }
                    Err(e)
                        if matches!(e, Error::AlreadyExists(_))
                            || is_staged_gone(&e)
                            || attempt == PUBLISH_ATTEMPTS =>
                    {
                        staged.discard().await;
                        return Err(e);
                    }
                    Err(_) => attempt += 1,
                }
            }
        })
    }

    /// Size and time come from the reference; labels are read when they are
    /// asked for.
    fn stat<'a>(&'a self, digest: &'a Digest) -> BoxFuture<'a, Result<Info>> {
        Box::pin(async move {
            let (ns, d) = (self.ns.clone(), digest.clone());
            let row = run(&self.inner, "stat", move |conn, inner| {
                on!(conn, inner, |c, q| Ok(sql_query(&q.ref_stat)
                    .bind::<Text, _>(&ns)
                    .bind::<Text, _>(d.as_str())
                    .get_result::<RefStat>(c)
                    .optional()?))
            })
            .await?
            .ok_or(Error::NotExist)?;
            Ok(self.info(digest.clone(), size_of(row.size)?, row.added))
        })
    }

    /// The reader reads one chunk at a time, keeps only the chunk under its
    /// offset, seeks by arithmetic, and holds no connection between reads. A
    /// chunk that is gone while the blob is read -- the reference was erased
    /// and a reclaim took the bytes -- is an error of kind
    /// [`std::io::ErrorKind::NotFound`], not a short read.
    fn open<'a>(
        &'a self,
        digest: &'a Digest,
    ) -> BoxFuture<'a, Result<(Box<dyn BlobReader>, Info)>> {
        Box::pin(async move {
            let (ns, d) = (self.ns.clone(), digest.clone());
            let row = run(&self.inner, "open", move |conn, inner| {
                on!(conn, inner, |c, q| Ok(sql_query(&q.ref_open)
                    .bind::<Text, _>(&ns)
                    .bind::<Text, _>(d.as_str())
                    .get_result::<RefOpen>(c)
                    .optional()?))
            })
            .await?
            .ok_or(Error::NotExist)?;
            if row.chunk_size <= 0 {
                return Err(Error::other(format!(
                    "blob {} has a chunk size of {}",
                    row.blob_id, row.chunk_size
                )));
            }
            let size = size_of(row.size)?;
            let reader = reader::SqlReader::new(
                self.inner.clone(),
                row.blob_id,
                size,
                row.chunk_size as u64,
            );
            Ok((
                Box::new(reader) as Box<dyn BlobReader>,
                self.info(digest.clone(), size, row.added),
            ))
        })
    }

    /// Replaces the labels and moves the time the reference was added or
    /// changed.
    fn label<'a>(&'a self, digest: &'a Digest, labels: Labels) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let (ns, d, value) = (self.ns.clone(), digest.clone(), encode_labels(&labels));
            let n = run(&self.inner, "label", move |conn, inner| {
                on!(conn, inner, |c, q| Ok(sql_query(&q.ref_label)
                    .bind::<Nullable<Binary>, _>(value.as_deref())
                    .bind::<BigInt, _>(now())
                    .bind::<Text, _>(&ns)
                    .bind::<Text, _>(d.as_str())
                    .execute(c)?))
            })
            .await?;
            if n == 0 {
                return Err(Error::NotExist);
            }
            Ok(())
        })
    }

    /// Removes the reference and touches the blob, in one transaction. The
    /// bytes stay until [`Reclaimer::reclaim`] finds nothing references them:
    /// deleting them here would race an add that is about to reference them.
    fn erase<'a>(&'a self, digest: &'a Digest) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let (ns, d) = (self.ns.clone(), digest.clone());
            run(&self.inner, "erase", move |conn, inner| {
                tx!(conn, inner, |c, q| {
                    let n = sql_query(&q.blob_touch_ref)
                        .bind::<BigInt, _>(now())
                        .bind::<Text, _>(&ns)
                        .bind::<Text, _>(d.as_str())
                        .execute(c)?;
                    if n > 0 {
                        sql_query(&q.ref_delete)
                            .bind::<Text, _>(&ns)
                            .bind::<Text, _>(d.as_str())
                            .execute(c)?;
                    }
                    Ok(())
                })
            })
            .await
        })
    }

    fn linker(&self) -> Option<&dyn Linker> {
        Some(self)
    }
    fn pool_linker(&self) -> Option<&dyn PoolLinker> {
        Some(self)
    }
    fn walker(&self) -> Option<&dyn Walker> {
        Some(self)
    }
}

impl Linker for SqlStore {
    /// For a source of the same pool: a store of a [`SqlStores`] made with the
    /// same connector (one `Arc`) and table prefix. It touches the source's
    /// blob, then writes the reference with a copy of the source's labels, in
    /// one transaction.
    fn link<'a>(&'a self, digest: &'a Digest, from: &'a dyn Store) -> BoxFuture<'a, Result<Meta>> {
        Box::pin(async move {
            let source = innermost(from)
                .downcast_ref::<SqlStore>()
                .ok_or(Error::IncompatibleStore)?;
            if !Arc::ptr_eq(&source.inner.connect, &self.inner.connect)
                || source.inner.prefix != self.inner.prefix
            {
                return Err(Error::IncompatibleStore);
            }
            let (ns, from_ns, d) = (self.ns.clone(), source.ns.clone(), digest.clone());
            run(&self.inner, "link", move |conn, inner| {
                tx!(conn, inner, |c, q| {
                    let now = now();
                    let n = sql_query(&q.blob_touch_ref)
                        .bind::<BigInt, _>(now)
                        .bind::<Text, _>(&from_ns)
                        .bind::<Text, _>(d.as_str())
                        .execute(c)?;
                    if n == 0 {
                        return Err(Fail::Flob(Error::NotExist));
                    }
                    let src = sql_query(&q.ref_source)
                        .bind::<Text, _>(&from_ns)
                        .bind::<Text, _>(d.as_str())
                        .get_result::<RefSource>(c)
                        .optional()?
                        .ok_or(Fail::Flob(Error::NotExist))?;
                    let value = src.labels.filter(|l| !l.is_empty());
                    let n = sql_query(&q.ref_insert)
                        .bind::<Text, _>(&ns)
                        .bind::<Text, _>(d.as_str())
                        .bind::<Text, _>(&src.blob_id)
                        .bind::<BigInt, _>(src.size)
                        .bind::<Nullable<Binary>, _>(value.as_deref())
                        .bind::<BigInt, _>(now)
                        .execute(c)?;
                    if n == 0 {
                        return Err(Fail::Flob(Error::AlreadyExists(d.clone())));
                    }
                    Ok(Meta {
                        size: size_of(src.size)?,
                        labels: decode_labels(value.as_deref())?,
                        digest: d,
                    })
                })
            })
            .await
        })
    }
}

impl PoolLinker for SqlStore {
    /// In one transaction it touches the blob of `digest`, as an add does, so
    /// that a reclaim does not take it, and writes the reference to it. A blob
    /// is in the pool until a reclaim takes it, after its last reference is
    /// erased.
    fn link_pool<'a>(
        &'a self,
        digest: &'a Digest,
        size: Option<u64>,
        labels: Labels,
    ) -> BoxFuture<'a, Result<Meta>> {
        Box::pin(async move {
            let (ns, d, value) = (self.ns.clone(), digest.clone(), encode_labels(&labels));
            let size = run(&self.inner, "link pool", move |conn, inner| {
                tx!(conn, inner, |c, q| {
                    let now = now();
                    // The write first, as every transaction here begins. A
                    // store that references the blob is one whose blob is
                    // there to touch.
                    let n = sql_query(&q.blob_touch_digest)
                        .bind::<BigInt, _>(now)
                        .bind::<Text, _>(d.as_str())
                        .execute(c)?;
                    if n == 0 {
                        return Err(Fail::Flob(Error::NotExist));
                    }
                    let there = sql_query(&q.ref_exists)
                        .bind::<Text, _>(&ns)
                        .bind::<Text, _>(d.as_str())
                        .get_result::<One>(c)
                        .optional()?;
                    if there.is_some() {
                        return Err(Fail::Flob(Error::AlreadyExists(d.clone())));
                    }
                    let blob = sql_query(&q.blob_size_by_digest)
                        .bind::<Text, _>(d.as_str())
                        .get_result::<BlobSize>(c)?;
                    let blob_size = size_of(blob.size)?;
                    if size.is_some_and(|size| size != blob_size) {
                        return Err(Fail::Flob(Error::DigestMismatch));
                    }
                    let n = sql_query(&q.ref_insert)
                        .bind::<Text, _>(&ns)
                        .bind::<Text, _>(d.as_str())
                        .bind::<Text, _>(&blob.id)
                        .bind::<BigInt, _>(blob.size)
                        .bind::<Nullable<Binary>, _>(value.as_deref())
                        .bind::<BigInt, _>(now)
                        .execute(c)?;
                    if n == 0 {
                        return Err(Fail::Flob(Error::AlreadyExists(d.clone())));
                    }
                    Ok(blob_size)
                })
            })
            .await?;
            Ok(Meta {
                digest: digest.clone(),
                size,
                labels,
            })
        })
    }
}

/// Reads the page of rows after a key.
type PageLoader<R> = Arc<dyn Fn(String) -> BoxFuture<'static, Result<Vec<R>>> + Send + Sync>;

/// A stream of rows read a page of [`PAGE`] at a time on the blocking pool,
/// each page only once its rows are read, so a loop body may use the pool
/// while it runs. Nothing is read before the first poll; dropping it stops it.
struct Paged<R, T> {
    load: PageLoader<R>,
    key: fn(&R) -> &str,
    map: Box<dyn FnMut(R) -> Option<T> + Send>,
    after: String,
    ready: VecDeque<T>,
    task: Option<BoxFuture<'static, Result<Vec<R>>>>,
    done: bool,
}

impl<R, T> Unpin for Paged<R, T> {}

impl<R: Send + 'static, T> futures_core::Stream for Paged<R, T> {
    type Item = Result<T>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<T>>> {
        let this = &mut *self;
        loop {
            if let Some(item) = this.ready.pop_front() {
                return Poll::Ready(Some(Ok(item)));
            }
            if this.done {
                return Poll::Ready(None);
            }
            if this.task.is_none() {
                this.task = Some((this.load)(this.after.clone()));
            }
            let task = this.task.as_mut().expect("a page is being read");
            let page = match task.as_mut().poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(page) => page,
            };
            this.task = None;
            let rows = match page {
                Ok(rows) => rows,
                Err(e) => {
                    this.done = true;
                    return Poll::Ready(Some(Err(e)));
                }
            };
            if rows.len() < PAGE {
                this.done = true;
            } else if let Some(last) = rows.last() {
                this.after = (this.key)(last).to_owned();
            }
            for row in rows {
                if let Some(item) = (this.map)(row) {
                    this.ready.push_back(item);
                }
            }
        }
    }
}

impl Walker for SqlStore {
    /// Reads the namespace's references a page of 256 at a time, in digest
    /// order; size and time come with them, labels are read when asked for.
    fn walk(&self) -> BoxStream<'_, Result<Info>> {
        let (inner, ns) = (self.inner.clone(), self.ns.clone());
        let load = move |after: String| -> BoxFuture<'static, Result<Vec<RefRow>>> {
            let (inner, ns) = (inner.clone(), ns.clone());
            Box::pin(async move {
                run(&inner, "walk", move |conn, inner| {
                    on!(conn, inner, |c, q| Ok(sql_query(&q.ref_page)
                        .bind::<Text, _>(&ns)
                        .bind::<Text, _>(&after)
                        .load::<RefRow>(c)?))
                })
                .await
            })
        };
        let store = self.clone();
        Box::pin(Paged {
            load: Arc::new(load),
            key: |r: &RefRow| &r.digest,
            map: Box::new(move |r: RefRow| {
                // A row whose digest is not one, as Go would write it, is not
                // a blob.
                let d = Digest::parse(&r.digest)
                    .ok()
                    .filter(|d| d.as_str() == r.digest)?;
                let size = u64::try_from(r.size).ok()?;
                Some(store.info(d, size, r.added))
            }),
            after: String::new(),
            ready: VecDeque::new(),
            task: None,
            done: false,
        })
    }
}

impl Namespacer for SqlStores {
    /// The namespaces that hold a reference, read a page of 256 at a time.
    /// An `ns` value that is not the encoding of an ID is skipped, as Go
    /// skips it.
    fn namespaces(&self) -> BoxStream<'_, Result<String>> {
        let inner = self.inner.clone();
        let load = move |after: String| -> BoxFuture<'static, Result<Vec<NsRow>>> {
            let inner = inner.clone();
            Box::pin(async move {
                run(&inner, "namespaces", move |conn, inner| {
                    on!(conn, inner, |c, q| Ok(sql_query(&q.namespace_page)
                        .bind::<Text, _>(&after)
                        .load::<NsRow>(c)?))
                })
                .await
            })
        };
        Box::pin(Paged {
            load: Arc::new(load),
            key: |r: &NsRow| &r.ns,
            map: Box::new(|r: NsRow| crate::namespace_id(&r.ns).ok()),
            after: String::new(),
            ready: VecDeque::new(),
            task: None,
            done: false,
        })
    }
}

impl Reclaimer for SqlStores {
    /// Removes every blob no reference names whose last touch is older than
    /// `grace` -- what an erase left, and what an add staged and never
    /// published -- each in a transaction of its own that deletes the blob's
    /// row only if that still holds and its touch is the one listed, and its
    /// chunks only then (Go's `Reclaim`). Every removed blob is counted, staged
    /// or published.
    ///
    /// An add, a link or a pool link that uses a blob touches it in the
    /// transaction that writes its reference, so a reclaim cannot take a blob
    /// from under one. `added` and `touched` are from the clock of the process
    /// that wrote them, so the processes sharing a database should agree on
    /// the time to within a small part of `grace`.
    fn reclaim(&self, grace: Duration) -> BoxFuture<'_, Result<usize, ReclaimError>> {
        Box::pin(async move {
            if grace.is_zero() {
                return Err(Error::NoGrace.into());
            }
            let grace = i64::try_from(grace.as_nanos()).unwrap_or(i64::MAX);
            let before = now().saturating_sub(grace);
            let mut removed = 0;
            let mut after = String::new();
            loop {
                let from = after.clone();
                let page = run(&self.inner, "reclaim", move |conn, inner| {
                    on!(conn, inner, |c, q| Ok(sql_query(&q.blob_candidates)
                        .bind::<BigInt, _>(before)
                        .bind::<Text, _>(&from)
                        .load::<Candidate>(c)?))
                })
                .await
                .map_err(|error| ReclaimError { removed, error })?;
                let full = page.len() == PAGE;
                if let Some(last) = page.last() {
                    after = last.id.clone();
                }
                for cand in page {
                    let gone = run(&self.inner, "reclaim", move |conn, inner| {
                        tx!(conn, inner, |c, q| {
                            let n = sql_query(&q.blob_reclaim)
                                .bind::<Text, _>(&cand.id)
                                .bind::<BigInt, _>(before)
                                .bind::<BigInt, _>(cand.touched)
                                .bind::<Text, _>(&cand.id)
                                .execute(c)?;
                            if n == 0 {
                                return Ok(false);
                            }
                            sql_query(&q.chunk_delete)
                                .bind::<Text, _>(&cand.id)
                                .execute(c)?;
                            Ok(true)
                        })
                    })
                    .await
                    .map_err(|error| ReclaimError { removed, error })?;
                    if gone {
                        removed += 1;
                    }
                }
                if !full {
                    return Ok(removed);
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Go's `TestSqlConfig`, but for what a type already refuses.
    #[test]
    fn config() {
        let connect = || -> diesel::ConnectionResult<SqlConnection> {
            Err(diesel::ConnectionError::BadConnection("none".into()))
        };
        let with = |f: &dyn Fn(&mut SqlConfig)| {
            let mut cfg = SqlConfig::new(connect);
            f(&mut cfg);
            SqlStores::new(cfg)
        };
        for (name, f) in [
            (
                "empty prefix",
                &(|c: &mut SqlConfig| c.table_prefix = String::new()) as &dyn Fn(&mut SqlConfig),
            ),
            ("upper case prefix", &|c| c.table_prefix = "Flob_".into()),
            ("prefix with a digit", &|c| c.table_prefix = "1flob_".into()),
            ("prefix with a dot", &|c| c.table_prefix = "a.b_".into()),
            ("prefix with a quote", &|c| c.table_prefix = "a\"b".into()),
            ("long prefix", &|c| c.table_prefix = "a".repeat(49)),
            ("no chunk size", &|c| c.chunk_size = 0),
            ("huge chunk size", &|c| c.chunk_size = (1 << 30) + 1),
            ("no connections", &|c| c.max_open = Some(0)),
        ] {
            assert!(with(f).is_err(), "{name}: accepted");
        }
        let s = with(&|_| {}).unwrap();
        assert_eq!(s.inner.prefix, "flob_");
        assert_eq!(s.inner.chunk_size, 256 << 10);
        assert_eq!(s.inner.max_blob_size, Some(64 << 20));
        assert!(with(&|c| c.table_prefix = "a".repeat(48)).is_ok());
        let s = with(&|c| {
            c.table_prefix = "_a1".into();
            c.max_blob_size = None;
        })
        .unwrap();
        assert_eq!(s.table_prefix(), "_a1");
    }

    #[test]
    fn blob_ids_are_32_hex() {
        let a = blob_id().unwrap();
        assert_eq!(a.len(), 32);
        assert!(
            a.bytes()
                .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
        );
        assert_ne!(a, blob_id().unwrap());
    }

    #[test]
    fn times_are_unix_nanoseconds() {
        for n in [0, 1, 1_700_000_000_123_456_789, -1_500_000_000] {
            assert_eq!(nanos(time(n)), n);
        }
    }

    #[test]
    fn labels_column() {
        assert_eq!(encode_labels(&Labels::new()), None);
        // Only keys Go drops: nothing is written, and the column is NULL.
        let dropped: Labels = [("bad key", ["x"])].into_iter().collect();
        assert_eq!(encode_labels(&dropped), None);
        let l: Labels = [("Owner", ["a"])].into_iter().collect();
        assert_eq!(encode_labels(&l).as_deref(), Some(&b"Owner: a\r\n"[..]));
        assert_eq!(decode_labels(Some(b"Owner: a\r\n")).unwrap(), l);
        assert!(decode_labels(None).unwrap().is_empty());
        assert!(decode_labels(Some(b"")).unwrap().is_empty());
    }
}
