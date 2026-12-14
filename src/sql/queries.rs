//! The statements of the SQL backend: Go flob's `newSqlQueries` and the tables
//! of its `Init`, with the table prefix put in and, on PostgreSQL, the
//! placeholders numbered.
//!
//! Every column a statement reads is named with `AS` where it is not a plain
//! column, since diesel reads a row by column name.

/// How many rows an enumeration or a reclaim reads at once (Go's `sqlPage`).
pub(super) const PAGE: usize = 256;

/// The layout `init` makes, kept in the meta table (Go's `sqlSchema`).
pub(super) const SCHEMA: &str = "1";

/// The tables `init` makes, by the name after the prefix (Go's `sqlTables`).
pub(super) const TABLES: [&str; 4] = ["blob", "chunk", "ref", "meta"];

pub(super) struct Queries {
    pub ref_exists: String,
    pub ref_stat: String,
    pub ref_labels: String,
    pub ref_open: String,
    pub ref_source: String,
    pub ref_insert: String,
    pub ref_label: String,
    pub ref_delete: String,
    pub ref_page: String,
    pub namespace_page: String,

    pub blob_stage: String,
    pub blob_touch_digest: String,
    pub blob_by_digest: String,
    pub blob_size_by_digest: String,
    pub blob_publish: String,
    pub blob_touch_ref: String,
    pub blob_drop_staged: String,
    pub blob_exists: String,
    pub blob_candidates: String,
    pub blob_reclaim: String,

    pub chunk_insert: String,
    pub chunk_read: String,
    pub chunk_delete: String,

    pub schema: String,
    /// The statements of `init`, in order.
    pub tables: Vec<String>,
    /// PostgreSQL only: the table `init` stores the bytes in, unquoted.
    #[cfg_attr(not(feature = "sql-postgres"), allow(dead_code))]
    pub chunk_table: String,
    /// PostgreSQL only: how `init` stores the bytes of a fresh chunk table.
    #[cfg_attr(not(feature = "sql-postgres"), allow(dead_code))]
    pub chunk_storage: String,
}

/// `q` with `{p}` the prefix and, when `numbered`, each `?` a `$n`. No
/// statement here has a `?` of its own.
pub(super) fn bind(q: &str, prefix: &str, numbered: bool) -> String {
    let q = q.replace("{p}", prefix);
    if !numbered {
        return q;
    }
    let mut out = String::with_capacity(q.len() + 8);
    let mut n = 0;
    for c in q.chars() {
        if c == '?' {
            n += 1;
            out.push('$');
            out.push_str(&n.to_string());
        } else {
            out.push(c);
        }
    }
    out
}

impl Queries {
    /// The statements for tables under `prefix`, for PostgreSQL when
    /// `postgres` and for SQLite when not.
    pub(super) fn new(prefix: &str, postgres: bool) -> Queries {
        let b = |q: &str| bind(q, prefix, postgres);
        let bytes = if postgres { "BYTEA" } else { "BLOB" };
        let page = PAGE;
        Queries {
            ref_exists: b("SELECT 1 AS one FROM {p}ref WHERE ns = ? AND digest = ?"),
            ref_stat: b("SELECT size, added FROM {p}ref WHERE ns = ? AND digest = ?"),
            ref_labels: b("SELECT labels FROM {p}ref WHERE ns = ? AND digest = ?"),
            ref_open: b(
                "SELECT r.size AS size, r.added AS added, r.blob_id AS blob_id, b.chunk_size AS chunk_size \
                 FROM {p}ref r JOIN {p}blob b ON b.id = r.blob_id WHERE r.ns = ? AND r.digest = ?",
            ),
            ref_source: b("SELECT blob_id, size, labels FROM {p}ref WHERE ns = ? AND digest = ?"),
            ref_insert: b(
                "INSERT INTO {p}ref (ns, digest, blob_id, size, labels, added) VALUES (?, ?, ?, ?, ?, ?) \
                 ON CONFLICT DO NOTHING",
            ),
            ref_label: b("UPDATE {p}ref SET labels = ?, added = ? WHERE ns = ? AND digest = ?"),
            ref_delete: b("DELETE FROM {p}ref WHERE ns = ? AND digest = ?"),
            ref_page: b(&format!(
                "SELECT digest, size, added FROM {{p}}ref WHERE ns = ? AND digest > ? ORDER BY digest LIMIT {page}"
            )),
            namespace_page: b(&format!(
                "SELECT DISTINCT ns FROM {{p}}ref WHERE ns > ? ORDER BY ns LIMIT {page}"
            )),

            blob_stage: b(
                "INSERT INTO {p}blob (id, digest, size, chunk_size, touched) VALUES (?, NULL, 0, ?, ?)",
            ),
            blob_touch_digest: b("UPDATE {p}blob SET touched = ? WHERE digest = ?"),
            blob_by_digest: b("SELECT id FROM {p}blob WHERE digest = ?"),
            blob_size_by_digest: b("SELECT id, size FROM {p}blob WHERE digest = ?"),
            blob_publish: b(
                "UPDATE {p}blob SET digest = ?, size = ?, touched = ? WHERE id = ? AND digest IS NULL",
            ),
            blob_touch_ref: b(
                "UPDATE {p}blob SET touched = ? WHERE id = (SELECT blob_id FROM {p}ref WHERE ns = ? AND digest = ?)",
            ),
            blob_drop_staged: b("DELETE FROM {p}blob WHERE id = ? AND digest IS NULL"),
            blob_exists: b("SELECT 1 AS one FROM {p}blob WHERE id = ?"),
            blob_candidates: b(&format!(
                "SELECT b.id AS id, b.touched AS touched FROM {{p}}blob b WHERE b.touched < ? AND b.id > ? \
                 AND NOT EXISTS (SELECT 1 FROM {{p}}ref r WHERE r.blob_id = b.id) ORDER BY b.id LIMIT {page}"
            )),
            blob_reclaim: b(
                "DELETE FROM {p}blob WHERE id = ? AND touched < ? AND touched = ? \
                 AND NOT EXISTS (SELECT 1 FROM {p}ref WHERE blob_id = ?)",
            ),

            // Only while the blob is still staged: a reclaim that took its row
            // stops the upload at its next chunk. A parameter in a SELECT list
            // has no column to take its type from, so it is cast.
            chunk_insert: b(&format!(
                "INSERT INTO {{p}}chunk (blob_id, seq, data) SELECT CAST(? AS TEXT), CAST(? AS INTEGER), CAST(? AS {bytes}) \
                 WHERE EXISTS (SELECT 1 FROM {{p}}blob WHERE id = ? AND digest IS NULL)"
            )),
            chunk_read: b("SELECT data FROM {p}chunk WHERE blob_id = ? AND seq = ?"),
            chunk_delete: b("DELETE FROM {p}chunk WHERE blob_id = ?"),

            schema: b("SELECT v FROM {p}meta WHERE k = 'schema'"),
            tables: [
                "CREATE TABLE IF NOT EXISTS {p}blob (id TEXT PRIMARY KEY, digest TEXT UNIQUE, size BIGINT NOT NULL, chunk_size INTEGER NOT NULL, touched BIGINT NOT NULL)".to_owned(),
                format!("CREATE TABLE IF NOT EXISTS {{p}}chunk (blob_id TEXT NOT NULL, seq INTEGER NOT NULL, data {bytes} NOT NULL, PRIMARY KEY (blob_id, seq))"),
                format!("CREATE TABLE IF NOT EXISTS {{p}}ref (ns TEXT NOT NULL, digest TEXT NOT NULL, blob_id TEXT NOT NULL, size BIGINT NOT NULL, labels {bytes}, added BIGINT NOT NULL, PRIMARY KEY (ns, digest))"),
                "CREATE INDEX IF NOT EXISTS {p}ref_blob_id ON {p}ref (blob_id)".to_owned(),
                "CREATE TABLE IF NOT EXISTS {p}meta (k TEXT PRIMARY KEY, v TEXT NOT NULL)".to_owned(),
                format!("INSERT INTO {{p}}meta (k, v) VALUES ('schema', '{SCHEMA}') ON CONFLICT DO NOTHING"),
            ]
            .iter()
            .map(|q| b(q))
            .collect(),
            chunk_table: format!("{prefix}chunk"),
            // The bytes are mostly compressed already: keep them out of line,
            // without an attempt to compress them again.
            chunk_storage: b("ALTER TABLE {p}chunk ALTER COLUMN data SET STORAGE EXTERNAL"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Go's `TestSqlBind`.
    #[test]
    fn binds_prefix_and_placeholders() {
        const Q: &str = "SELECT a FROM {p}ref WHERE ns = ? AND digest > ? AND b IN (SELECT c FROM {p}blob WHERE d = ?)";
        assert_eq!(
            bind(Q, "x_", true),
            "SELECT a FROM x_ref WHERE ns = $1 AND digest > $2 AND b IN (SELECT c FROM x_blob WHERE d = $3)"
        );
        assert_eq!(
            bind(Q, "x_", false),
            "SELECT a FROM x_ref WHERE ns = ? AND digest > ? AND b IN (SELECT c FROM x_blob WHERE d = ?)"
        );
        assert_eq!(
            bind("a ? b ? c ? d ? e ? f ? g ? h ? i ? j ? k", "", true)
                .matches("$10")
                .count(),
            1
        );
    }

    /// The tables are Go's, to the byte, on both databases.
    #[test]
    fn tables_are_gos() {
        let pg = Queries::new("flob_", true);
        assert_eq!(
            pg.tables,
            [
                "CREATE TABLE IF NOT EXISTS flob_blob (id TEXT PRIMARY KEY, digest TEXT UNIQUE, size BIGINT NOT NULL, chunk_size INTEGER NOT NULL, touched BIGINT NOT NULL)",
                "CREATE TABLE IF NOT EXISTS flob_chunk (blob_id TEXT NOT NULL, seq INTEGER NOT NULL, data BYTEA NOT NULL, PRIMARY KEY (blob_id, seq))",
                "CREATE TABLE IF NOT EXISTS flob_ref (ns TEXT NOT NULL, digest TEXT NOT NULL, blob_id TEXT NOT NULL, size BIGINT NOT NULL, labels BYTEA, added BIGINT NOT NULL, PRIMARY KEY (ns, digest))",
                "CREATE INDEX IF NOT EXISTS flob_ref_blob_id ON flob_ref (blob_id)",
                "CREATE TABLE IF NOT EXISTS flob_meta (k TEXT PRIMARY KEY, v TEXT NOT NULL)",
                "INSERT INTO flob_meta (k, v) VALUES ('schema', '1') ON CONFLICT DO NOTHING",
            ]
        );
        let lite = Queries::new("flob_", false);
        assert!(lite.tables[1].contains("data BLOB NOT NULL"));
        assert!(lite.tables[2].contains("labels BLOB,"));
        assert!(lite.chunk_insert.contains("CAST(? AS BLOB)"));
        assert!(pg.chunk_insert.contains("CAST($3 AS BYTEA)"));
    }
}
