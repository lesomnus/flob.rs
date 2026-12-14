//! What the SQL tests share: databases to test on, SQLite in a fresh file and
//! PostgreSQL at `FLOB_TEST_POSTGRES` under a fresh table prefix, and raw SQL
//! on a pool's tables.
//!
//! Without `FLOB_TEST_POSTGRES` the PostgreSQL cases are skipped, unless
//! `FLOB_REQUIRE_POSTGRES` is set, as CI sets it.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use diesel::connection::SimpleConnection;
use diesel::sql_types::BigInt;
use diesel::{Connection, ConnectionError, PgConnection, RunQueryDsl, SqliteConnection, sql_query};
use flob::{SqlConfig, SqlConnection, SqlConnector, SqlStores};

use super::TempRoot;

pub const POSTGRES_ENV: &str = "FLOB_TEST_POSTGRES";

/// The PostgreSQL to test on, or `None` when the tests on it are skipped.
pub fn postgres_url() -> Option<String> {
    match std::env::var(POSTGRES_ENV) {
        Ok(url) if !url.is_empty() => Some(url),
        _ => {
            assert!(
                std::env::var_os("FLOB_REQUIRE_POSTGRES").is_none(),
                "FLOB_REQUIRE_POSTGRES is set and {POSTGRES_ENV} is not"
            );
            None
        }
    }
}

/// A database the stores are tested on.
#[derive(Clone, Debug)]
pub enum Backend {
    /// SQLite in a fresh file of a temp root, with a busy timeout, in WAL
    /// mode, as Go's tests open it.
    Sqlite,
    /// PostgreSQL at the URL; tests share it and are told apart by prefix.
    Postgres(String),
}

/// SQLite, and PostgreSQL when it is there.
pub fn backends() -> Vec<Backend> {
    let mut b = vec![Backend::Sqlite];
    if let Some(url) = postgres_url() {
        b.push(Backend::Postgres(url));
    } else {
        eprintln!("{POSTGRES_ENV} is not set: the PostgreSQL cases are skipped");
    }
    b
}

fn setup_error(e: diesel::result::Error) -> ConnectionError {
    ConnectionError::CouldntSetupConfiguration(e)
}

/// A connector to the SQLite file at `path`, counting the connections it
/// opens in `opened`.
pub fn sqlite_connector(path: &str, opened: Arc<AtomicUsize>) -> SqlConnector {
    let path = path.to_owned();
    Arc::new(move || {
        let mut c = SqliteConnection::establish(&path)?;
        c.batch_execute("PRAGMA busy_timeout = 10000; PRAGMA journal_mode = WAL;")
            .map_err(setup_error)?;
        opened.fetch_add(1, Ordering::Relaxed);
        Ok(SqlConnection::Sqlite(c))
    })
}

pub fn postgres_connector(url: &str, opened: Arc<AtomicUsize>) -> SqlConnector {
    let url = url.to_owned();
    Arc::new(move || {
        let c = PgConnection::establish(&url)?;
        opened.fetch_add(1, Ordering::Relaxed);
        Ok(SqlConnection::Postgres(c))
    })
}

/// A fresh table prefix.
pub fn random_prefix() -> String {
    static N: AtomicUsize = AtomicUsize::new(0);
    let t = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!(
        "t{:x}{:x}{}_",
        std::process::id(),
        t % (1 << 40),
        N.fetch_add(1, Ordering::Relaxed)
    )
}

/// One database of a backend: a SQLite file, or PostgreSQL. Pools made on it
/// share it; on PostgreSQL their tables are dropped when it is dropped.
pub struct Db {
    pub backend: Backend,
    pub connect: SqlConnector,
    pub opened: Arc<AtomicUsize>,
    prefixes: std::sync::Mutex<Vec<String>>,
    _tmp: Option<TempRoot>,
}

impl Backend {
    pub fn name(&self) -> &'static str {
        match self {
            Backend::Sqlite => "sqlite",
            Backend::Postgres(_) => "postgres",
        }
    }

    pub fn is_postgres(&self) -> bool {
        matches!(self, Backend::Postgres(_))
    }

    /// A database: a fresh file, or a fresh connector to the one PostgreSQL,
    /// which a link takes for another database.
    pub fn db(&self, tag: &str) -> Db {
        let opened = Arc::new(AtomicUsize::new(0));
        match self {
            Backend::Sqlite => {
                let tmp = TempRoot::new(&format!("sql-{tag}"));
                let path = tmp.sub("flob.db");
                Db {
                    backend: self.clone(),
                    connect: sqlite_connector(path.to_str().unwrap(), opened.clone()),
                    opened,
                    prefixes: Default::default(),
                    _tmp: Some(tmp),
                }
            }
            Backend::Postgres(url) => Db {
                backend: self.clone(),
                connect: postgres_connector(url, opened.clone()),
                opened,
                prefixes: Default::default(),
                _tmp: None,
            },
        }
    }
}

#[derive(diesel::QueryableByName)]
struct Count {
    #[diesel(sql_type = BigInt)]
    n: i64,
}

#[derive(diesel::QueryableByName)]
struct Str {
    #[diesel(sql_type = diesel::sql_types::Text)]
    v: String,
}

impl Db {
    /// The SQLite file at `path`, which the caller keeps.
    pub fn sqlite_file(path: &std::path::Path) -> Db {
        let opened = Arc::new(AtomicUsize::new(0));
        Db {
            backend: Backend::Sqlite,
            connect: sqlite_connector(path.to_str().unwrap(), opened.clone()),
            opened,
            prefixes: Default::default(),
            _tmp: None,
        }
    }

    /// The prefix a pool of this database takes when none is given: `flob_`
    /// on a file of its own, a fresh one on the shared PostgreSQL.
    pub fn default_prefix(&self) -> String {
        if self.backend.is_postgres() {
            random_prefix()
        } else {
            "flob_".to_owned()
        }
    }

    /// A pool on this database, not initialised; `f` may change its config.
    /// Its tables are dropped with the database on PostgreSQL.
    pub fn uninitialised(&self, f: impl FnOnce(&mut SqlConfig)) -> SqlStores {
        let connect = self.connect.clone();
        let mut cfg = SqlConfig::new(move || connect());
        cfg.connect = self.connect.clone();
        cfg.table_prefix = self.default_prefix();
        f(&mut cfg);
        self.prefixes.lock().unwrap().push(cfg.table_prefix.clone());
        SqlStores::new(cfg).expect("a valid config")
    }

    /// A pool on this database, initialised.
    pub fn stores(&self, f: impl FnOnce(&mut SqlConfig)) -> SqlStores {
        let s = self.uninitialised(f);
        futures_executor::block_on(s.init()).expect("init");
        s
    }

    /// A connection of its own, beside the pools'.
    pub fn conn(&self) -> SqlConnection {
        (self.connect)().expect("connect")
    }

    /// Runs `q`, with `{p}` the prefix.
    pub fn exec(&self, prefix: &str, q: &str) {
        let q = q.replace("{p}", prefix);
        match self.conn() {
            SqlConnection::Sqlite(mut c) => c.batch_execute(&q),
            SqlConnection::Postgres(mut c) => c.batch_execute(&q),
            _ => unreachable!(),
        }
        .unwrap_or_else(|e| panic!("{q}: {e}"));
    }

    /// How many rows of `{p}<table>` hold `where_`.
    pub fn count(&self, prefix: &str, table: &str, where_: &str) -> i64 {
        let mut q = format!("SELECT COUNT(*) AS n FROM {prefix}{table}");
        if !where_.is_empty() {
            q += " WHERE ";
            q += &where_.replace("{p}", prefix);
        }
        let r = match self.conn() {
            SqlConnection::Sqlite(mut c) => sql_query(&q).get_result::<Count>(&mut c),
            SqlConnection::Postgres(mut c) => sql_query(&q).get_result::<Count>(&mut c),
            _ => unreachable!(),
        };
        r.unwrap_or_else(|e| panic!("{q}: {e}")).n
    }

    /// The one text column, named `v`, of the rows `q` answers, with `{p}` the
    /// prefix.
    pub fn strings(&self, prefix: &str, q: &str) -> Vec<String> {
        let q = q.replace("{p}", prefix);
        let r = match self.conn() {
            SqlConnection::Sqlite(mut c) => sql_query(&q).load::<Str>(&mut c),
            SqlConnection::Postgres(mut c) => sql_query(&q).load::<Str>(&mut c),
            _ => unreachable!(),
        };
        r.unwrap_or_else(|e| panic!("{q}: {e}"))
            .into_iter()
            .map(|s| s.v)
            .collect()
    }

    /// `b` as a literal of the bytes type.
    pub fn bytes(&self, b: &[u8]) -> String {
        let h = super::hex(b);
        if self.backend.is_postgres() {
            format!("'\\x{h}'::bytea")
        } else {
            format!("X'{h}'")
        }
    }
}

impl Drop for Db {
    fn drop(&mut self) {
        if !self.backend.is_postgres() {
            return;
        }
        let prefixes = std::mem::take(&mut *self.prefixes.lock().unwrap());
        if prefixes.is_empty() {
            return;
        }
        let Ok(SqlConnection::Postgres(mut c)) = (self.connect)() else {
            return;
        };
        for p in prefixes {
            for t in ["blob", "chunk", "ref", "meta"] {
                let _ = c.batch_execute(&format!("DROP TABLE IF EXISTS {p}{t}"));
            }
        }
    }
}
