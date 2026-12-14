// The sql subcommands drive Go flob's SqlStores on a database the Rust tests
// share with the port (tests/sql_go.rs). <db> is "sqlite:<path>" or a
// PostgreSQL URL; <prefix> is the table prefix; <chunk> the chunk size.
//
//	sql apply <db> <prefix> <chunk>        Init, then run the operations of a JSON script on stdin
//	sql dump <db> <prefix> <chunk>         print what Go flob sees, and the rows of the tables
//	sql reclaim <db> <prefix> <grace-ms>   run Reclaim with that grace
//	sql check <db> <prefix>                run Check
package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/lesomnus/flob"

	_ "github.com/jackc/pgx/v5/stdlib"
	_ "github.com/ncruces/go-sqlite3/driver"
)

func runSql(args []string) {
	if len(args) < 3 {
		fail("sql: want a command, a database and a prefix")
	}
	ctx := context.Background()
	db, dialect := openSql(args[1])
	defer db.Close()
	cfg := flob.SqlConfig{DB: db, Dialect: dialect, TablePrefix: args[2]}
	if len(args) > 3 && args[0] != "reclaim" {
		n, err := strconv.Atoi(args[3])
		if err != nil {
			fail("chunk: %v", err)
		}
		cfg.ChunkSize = n
	}
	stores, err := flob.NewSqlStores(cfg)
	if err != nil {
		fail("sql: %v", err)
	}
	switch args[0] {
	case "apply":
		if err := stores.Init(ctx); err != nil {
			fail("init: %v", err)
		}
		sqlApply(ctx, stores)
	case "dump":
		emit(sqlDump(ctx, stores, db, dialect, args[2]))
	case "reclaim":
		ms, err := strconv.Atoi(args[3])
		if err != nil {
			fail("grace: %v", err)
		}
		n, err := stores.Reclaim(ctx, time.Duration(ms)*time.Millisecond)
		emit(map[string]any{"removed": n, "error": kind(err)})
	case "check":
		err := stores.Check(ctx)
		out := map[string]any{"error": kind(err), "not_initialized": errors.Is(err, flob.ErrSqlNotInitialized)}
		emit(out)
	default:
		fail("sql: unknown command %q", args[0])
	}
}

func openSql(name string) (*sql.DB, flob.SqlDialect) {
	if path, ok := strings.CutPrefix(name, "sqlite:"); ok {
		db, err := sql.Open("sqlite3", "file:"+path+"?_pragma=busy_timeout(10000)")
		if err != nil {
			fail("open %s: %v", path, err)
		}
		return db, flob.SqlSqlite
	}
	db, err := sql.Open("pgx", name)
	if err != nil {
		fail("open: %v", err)
	}
	return db, flob.SqlPostgres
}

func sqlApply(ctx context.Context, stores *flob.SqlStores) {
	var ops []op
	if err := json.NewDecoder(os.Stdin).Decode(&ops); err != nil {
		fail("script: %v", err)
	}
	var out []result
	for _, o := range ops {
		s := stores.Use(unhexString(o.NS)).(*flob.SqlStore)
		var m flob.Meta
		var err error
		switch o.Op {
		case "add":
			content, herr := hex.DecodeString(o.Content)
			if herr != nil {
				fail("content: %v", herr)
			}
			m, err = s.Add(ctx, flob.Meta{Digest: flob.Digest(o.Digest), Labels: flob.Labels(o.Labels)}, bytes.NewReader(content))
		case "link":
			m, err = s.Link(ctx, flob.Digest(o.Digest), stores.Use(unhexString(o.From)))
		case "pool":
			var size int64
			if o.Size != nil {
				size = *o.Size
			}
			m, err = s.LinkPool(ctx, flob.Meta{Digest: flob.Digest(o.Digest), Size: size, Labels: flob.Labels(o.Labels)})
		case "label":
			err = s.Label(ctx, flob.Digest(o.Digest), flob.Labels(o.Labels))
		case "erase":
			err = s.Erase(ctx, flob.Digest(o.Digest))
		default:
			fail("op %q", o.Op)
		}
		r := result{Error: kind(err)}
		if err == nil {
			r.Digest, r.Size = string(m.Digest), m.Size
		}
		out = append(out, r)
	}
	emit(out)
}

type sqlEntry struct {
	Digest      string              `json:"digest"`
	Size        int64               `json:"size"`
	StatSize    int64               `json:"stat_size"`
	AddedNanos  int64               `json:"added_ns"`
	Labels      map[string][]string `json:"labels"`
	LabelsError bool                `json:"labels_error"`
	ReadDigest  string              `json:"read_digest"`
}

type sqlBlobRow struct {
	// Digest is null while the blob is staged.
	Digest    *string `json:"digest"`
	Size      int64   `json:"size"`
	ChunkSize int64   `json:"chunk_size"`
	Touched   int64   `json:"touched"`
	// IDForm is whether the id is 32 lowercase hex digits, as Go makes it.
	IDForm bool `json:"id_form"`
	// Chunks are the lengths of the chunk rows, by seq.
	Chunks []int `json:"chunks"`
}

type sqlRefRow struct {
	NS         string  `json:"ns"`
	Digest     string  `json:"digest"`
	Size       int64   `json:"size"`
	Labels     *string `json:"labels_hex"`
	Added      int64   `json:"added"`
	BlobDigest *string `json:"blob_digest"`
}

type sqlDumpOut struct {
	Namespaces []string              `json:"namespaces"`
	Entries    map[string][]sqlEntry `json:"entries"`
	Tables     sqlTables             `json:"tables"`
}

type sqlTables struct {
	Blobs []sqlBlobRow        `json:"blobs"`
	Refs  []sqlRefRow         `json:"refs"`
	Meta  map[string]string   `json:"meta"`
	Types map[string][]string `json:"types"`
	// Orphans are chunk rows no blob row names.
	Orphans int `json:"orphan_chunks"`
}

func sqlDump(ctx context.Context, stores *flob.SqlStores, db *sql.DB, dialect flob.SqlDialect, prefix string) sqlDumpOut {
	out := sqlDumpOut{Namespaces: []string{}, Entries: map[string][]sqlEntry{}}
	for id, err := range stores.Namespaces(ctx) {
		if err != nil {
			fail("namespaces: %v", err)
		}
		out.Namespaces = append(out.Namespaces, hex.EncodeToString([]byte(id)))
	}
	sort.Strings(out.Namespaces)
	for _, h := range out.Namespaces {
		s := stores.Use(unhexString(h)).(*flob.SqlStore)
		entries := []sqlEntry{}
		for info, err := range s.Walk(ctx) {
			if err != nil {
				fail("walk: %v", err)
			}
			d := info.Digest()
			e := sqlEntry{Digest: string(d)}
			if e.Size, err = info.Size(ctx); err != nil {
				fail("size: %v", err)
			}
			added, err := info.Added(ctx)
			if err != nil {
				fail("added: %v", err)
			}
			e.AddedNanos = added.UnixNano()
			if l, err := info.Labels(ctx); err != nil {
				e.LabelsError = true
			} else {
				e.Labels = map[string][]string(l)
			}
			if e.Labels == nil {
				e.Labels = map[string][]string{}
			}
			st, err := s.Stat(ctx, d)
			if err != nil {
				fail("stat: %v", err)
			}
			if e.StatSize, err = st.Size(ctx); err != nil {
				fail("stat size: %v", err)
			}
			r, _, err := s.Open(ctx, d)
			if err != nil {
				fail("open: %v", err)
			}
			hash := d.Algorithm().Hash()
			if _, err := io.Copy(hash, r); err != nil {
				fail("read: %v", err)
			}
			r.Close()
			e.ReadDigest = fmt.Sprintf("%s:%x", d.Algorithm(), hash.Sum(nil))
			entries = append(entries, e)
		}
		sort.Slice(entries, func(i, j int) bool { return entries[i].Digest < entries[j].Digest })
		out.Entries[h] = entries
	}
	out.Tables = sqlRows(ctx, db, dialect, prefix)
	return out
}

func sqlRows(ctx context.Context, db *sql.DB, dialect flob.SqlDialect, p string) sqlTables {
	t := sqlTables{Blobs: []sqlBlobRow{}, Refs: []sqlRefRow{}, Meta: map[string]string{}, Types: map[string][]string{}}
	q := func(query string, args ...any) *sql.Rows {
		if dialect == flob.SqlPostgres {
			n := 0
			var b strings.Builder
			for _, c := range query {
				if c == '?' {
					n++
					b.WriteString("$" + strconv.Itoa(n))
				} else {
					b.WriteRune(c)
				}
			}
			query = b.String()
		}
		rows, err := db.QueryContext(ctx, query, args...)
		if err != nil {
			fail("%s: %v", query, err)
		}
		return rows
	}

	rows := q("SELECT id, digest, size, chunk_size, touched FROM " + p + "blob ORDER BY digest, size")
	var ids []string
	for rows.Next() {
		var (
			id string
			b  sqlBlobRow
			d  sql.NullString
		)
		if err := rows.Scan(&id, &d, &b.Size, &b.ChunkSize, &b.Touched); err != nil {
			fail("blob: %v", err)
		}
		if d.Valid {
			b.Digest = &d.String
		}
		raw, err := hex.DecodeString(id)
		b.IDForm = err == nil && len(raw) == 16 && hex.EncodeToString(raw) == id
		ids = append(ids, id)
		t.Blobs = append(t.Blobs, b)
	}
	rows.Close()
	for i, id := range ids {
		rows := q("SELECT seq, LENGTH(data) FROM "+p+"chunk WHERE blob_id = ? ORDER BY seq", id)
		t.Blobs[i].Chunks = []int{}
		for want := 0; rows.Next(); want++ {
			var seq, n int
			if err := rows.Scan(&seq, &n); err != nil {
				fail("chunk: %v", err)
			}
			if seq != want {
				fail("blob %s has chunk %d where %d is", id, seq, want)
			}
			t.Blobs[i].Chunks = append(t.Blobs[i].Chunks, n)
		}
		rows.Close()
	}

	rows = q("SELECT r.ns, r.digest, r.size, r.labels, r.added, b.digest FROM " + p + "ref r LEFT JOIN " + p + "blob b ON b.id = r.blob_id ORDER BY r.ns, r.digest")
	for rows.Next() {
		var (
			r      sqlRefRow
			labels []byte
			bd     sql.NullString
		)
		if err := rows.Scan(&r.NS, &r.Digest, &r.Size, &labels, &r.Added, &bd); err != nil {
			fail("ref: %v", err)
		}
		if labels != nil {
			h := hex.EncodeToString(labels)
			r.Labels = &h
		}
		if bd.Valid {
			r.BlobDigest = &bd.String
		}
		t.Refs = append(t.Refs, r)
	}
	rows.Close()

	rows = q("SELECT k, v FROM " + p + "meta")
	for rows.Next() {
		var k, v string
		if err := rows.Scan(&k, &v); err != nil {
			fail("meta: %v", err)
		}
		t.Meta[k] = v
	}
	rows.Close()

	rows = q("SELECT COUNT(*) FROM " + p + "chunk c WHERE NOT EXISTS (SELECT 1 FROM " + p + "blob b WHERE b.id = c.blob_id)")
	for rows.Next() {
		if err := rows.Scan(&t.Orphans); err != nil {
			fail("orphans: %v", err)
		}
	}
	rows.Close()

	// The declared type of every column, as the catalog tells it.
	for _, table := range []string{"blob", "chunk", "ref", "meta"} {
		var rows *sql.Rows
		if dialect == flob.SqlPostgres {
			rows = q("SELECT column_name || ' ' || data_type || ' ' || is_nullable FROM information_schema.columns WHERE table_name = ? AND table_schema = current_schema() ORDER BY ordinal_position", p+table)
		} else {
			rows = q("SELECT name || ' ' || type || ' ' || CASE WHEN \"notnull\" = 1 OR pk > 0 THEN 'NO' ELSE 'YES' END FROM pragma_table_info(?) ORDER BY cid", p+table)
		}
		for rows.Next() {
			var c string
			if err := rows.Scan(&c); err != nil {
				fail("columns: %v", err)
			}
			t.Types[table] = append(t.Types[table], c)
		}
		rows.Close()
	}
	return t
}
