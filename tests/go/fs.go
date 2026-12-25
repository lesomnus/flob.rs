// The fs subcommands drive Go flob's OsStores on a root the Rust tests share
// with the port (tests/fs_go.rs, tests/fs_process.rs):
//
//	fs apply <root>              run the operations of a JSON script on stdin
//	fs dump <root>               print what Go flob sees: namespaces, entries, share/
//	fs reclaim <root> <seconds>  run Reclaim with that grace
//	fs hammer <root> <ns> <n> <tag> [start-ms]  add n fresh blobs "<tag>-<i>", one by one
//	fs churn <root> <ns> <n> <tag> [start-ms]   add and erase one blob n times
//	fs slowadd <root> <ns> <bytes>    add a slow stream; prints "writing" once begun
//	fs hold <root> <digest> <ms>      hold the digest's lock as Go's store takes it
//	fs labelvec                  print label files as Go writes and reads them
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/lesomnus/flob"
)

func runFs(args []string) {
	if len(args) == 0 {
		fail("fs: no command")
	}
	ctx := context.Background()
	switch args[0] {
	case "apply":
		apply(ctx, args[1])
	case "dump":
		emit(dump(ctx, args[1]))
	case "reclaim":
		secs, err := strconv.Atoi(args[2])
		if err != nil {
			fail("grace: %v", err)
		}
		n, err := flob.NewOsStores(args[1]).Reclaim(ctx, time.Duration(secs)*time.Second)
		emit(map[string]any{"removed": n, "error": kind(err)})
	case "hammer":
		hammer(ctx, args[1:])
	case "churn":
		churn(ctx, args[1:])
	case "slowadd":
		slowadd(ctx, args[1:])
	case "labelvec":
		labelvec(ctx)
	case "hold":
		hold(ctx, args[1:])
	default:
		fail("fs: unknown command %q", args[0])
	}
}

func emit(v any) {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", " ")
	if err := enc.Encode(v); err != nil {
		fail("encode: %v", err)
	}
}

// kind names an error by the sentinel it is, as the Rust side names its variants.
func kind(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, flob.ErrNotExist):
		return "not_exist"
	case errors.Is(err, flob.ErrAlreadyExists):
		return "already_exists"
	case errors.Is(err, flob.ErrDigestMismatch):
		return "digest_mismatch"
	case errors.Is(err, flob.ErrIncompatibleStore):
		return "incompatible"
	case errors.Is(err, flob.ErrPresignUnavailable):
		return "presign_unavailable"
	case errors.Is(err, flob.ErrBlobTooLarge):
		return "blob_too_large"
	default:
		return "other: " + err.Error()
	}
}

func unhexString(s string) string {
	b, err := hex.DecodeString(s)
	if err != nil {
		fail("hex %q: %v", s, err)
	}
	return string(b)
}

type op struct {
	Op      string              `json:"op"`
	NS      string              `json:"ns"`
	From    string              `json:"from"`
	Content string              `json:"content"`
	Digest  string              `json:"digest"`
	Size    *int64              `json:"size"`
	Labels  map[string][]string `json:"labels"`
}

type result struct {
	Digest string `json:"digest"`
	Size   int64  `json:"size"`
	Error  string `json:"error"`
}

func apply(ctx context.Context, root string) {
	var ops []op
	if err := json.NewDecoder(os.Stdin).Decode(&ops); err != nil {
		fail("script: %v", err)
	}
	stores := flob.NewOsStores(root)
	var out []result
	for _, o := range ops {
		s := stores.Use(unhexString(o.NS)).(flob.OsStore)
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

type entryDump struct {
	Digest      string              `json:"digest"`
	Size        int64               `json:"size"`
	StatSize    int64               `json:"stat_size"`
	AddedNanos  int64               `json:"added_ns"`
	Labels      map[string][]string `json:"labels"`
	LabelsError bool                `json:"labels_error"`
	ReadDigest  string              `json:"read_digest"`
	LabelsHex   string              `json:"labels_hex"`
	Nlink       uint64              `json:"nlink"`
}

type shareDump struct {
	Digest string `json:"digest"`
	Nlink  uint64 `json:"nlink"`
}

type dumpOut struct {
	Namespaces []string               `json:"namespaces"`
	Entries    map[string][]entryDump `json:"entries"`
	Share      []shareDump            `json:"share"`
	Stage      int                    `json:"stage"`
}

func nlinkOf(p string) uint64 {
	fi, err := os.Stat(p)
	if err != nil {
		return 0
	}
	return uint64(fi.Sys().(*syscall.Stat_t).Nlink)
}

func dump(ctx context.Context, root string) dumpOut {
	stores := flob.NewOsStores(root)
	out := dumpOut{Namespaces: []string{}, Entries: map[string][]entryDump{}, Share: []shareDump{}}
	for id, err := range stores.Namespaces(ctx) {
		if err != nil {
			fail("namespaces: %v", err)
		}
		out.Namespaces = append(out.Namespaces, hex.EncodeToString([]byte(id)))
	}
	sort.Strings(out.Namespaces)
	for _, h := range out.Namespaces {
		s := stores.Use(unhexString(h)).(flob.OsStore)
		entries := []entryDump{}
		for info, err := range s.Walk(ctx) {
			if err != nil {
				fail("walk: %v", err)
			}
			d := info.Digest()
			e := entryDump{Digest: string(d)}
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
			entry := entryPath(root, unhexString(h), d)
			raw, err := os.ReadFile(filepath.Join(entry, "labels"))
			if err == nil {
				e.LabelsHex = hex.EncodeToString(raw)
			}
			e.Nlink = nlinkOf(filepath.Join(entry, "blob"))
			entries = append(entries, e)
		}
		sort.Slice(entries, func(i, j int) bool { return entries[i].Digest < entries[j].Digest })
		out.Entries[h] = entries
	}
	share := filepath.Join(root, "share")
	filepath.WalkDir(share, func(p string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return nil
		}
		rel, _ := filepath.Rel(share, p)
		parts := strings.Split(rel, string(filepath.Separator))
		if len(parts) != 4 {
			return nil
		}
		out.Share = append(out.Share, shareDump{Digest: parts[0] + ":" + parts[1] + parts[2] + parts[3], Nlink: nlinkOf(p)})
		return nil
	})
	sort.Slice(out.Share, func(i, j int) bool { return out.Share[i].Digest < out.Share[j].Digest })
	if entries, err := os.ReadDir(filepath.Join(root, "stage")); err == nil {
		out.Stage = len(entries)
	}
	return out
}

// entryPath is where Go's store keeps the entry, found from the outside: the
// segment is the directory an Add to id makes in a fresh root.
func entryPath(root, id string, d flob.Digest) string {
	v := d.Encoded()
	segment, _, err := segmentOf(id)
	if err != nil {
		fail("segment of %q: %v", id, err)
	}
	return filepath.Join(root, "repos", segment, d.Algorithm().String(), v[0:2], v[2:4], v[4:])
}

// startAt waits for the Unix time in milliseconds args[4] names, if any, so
// that two processes begin together.
func startAt(args []string) {
	if len(args) < 5 {
		return
	}
	ms, err := strconv.ParseInt(args[4], 10, 64)
	if err != nil {
		fail("start: %v", err)
	}
	time.Sleep(time.Until(time.UnixMilli(ms)))
}

func hammer(ctx context.Context, args []string) {
	root, ns, tag := args[0], args[1], args[3]
	n, err := strconv.Atoi(args[2])
	if err != nil {
		fail("n: %v", err)
	}
	s := flob.NewOsStores(root).Use(ns)
	startAt(args)
	var errs []string
	for i := range n {
		if _, err := s.Add(ctx, flob.Meta{}, strings.NewReader(fmt.Sprintf("%s-%d", tag, i))); err != nil && !errors.Is(err, flob.ErrAlreadyExists) {
			errs = append(errs, err.Error())
		}
	}
	emit(map[string]any{"errors": errs})
}

func churn(ctx context.Context, args []string) {
	root, ns, tag := args[0], args[1], args[3]
	n, err := strconv.Atoi(args[2])
	if err != nil {
		fail("n: %v", err)
	}
	s := flob.NewOsStores(root).Use(ns)
	d := flob.DigestFromBytes([]byte(tag))
	startAt(args)
	var errs []string
	for range n {
		if _, err := s.Add(ctx, flob.Meta{}, strings.NewReader(tag)); err != nil && !errors.Is(err, flob.ErrAlreadyExists) {
			errs = append(errs, err.Error())
		}
		if err := s.Erase(ctx, d); err != nil {
			errs = append(errs, err.Error())
		}
	}
	emit(map[string]any{"errors": errs})
}

// slowReader yields a deterministic stream slowly, so a test kills the
// process in the middle of an Add.
type slowReader struct {
	left int64
	i    byte
	said bool
}

func (r *slowReader) Read(p []byte) (int, error) {
	if r.left == 0 {
		return 0, io.EOF
	}
	if !r.said {
		r.said = true
		fmt.Println("writing")
		os.Stdout.Sync()
	} else {
		time.Sleep(2 * time.Millisecond)
	}
	n := int64(len(p))
	n = min(n, r.left, 64*1024)
	for k := range n {
		p[k] = r.i
		r.i++
	}
	r.left -= n
	return int(n), nil
}

func slowadd(ctx context.Context, args []string) {
	size, err := strconv.ParseInt(args[2], 10, 64)
	if err != nil {
		fail("size: %v", err)
	}
	s := flob.NewOsStores(args[0]).Use(args[1])
	m, err := s.Add(ctx, flob.Meta{}, bufio.NewReaderSize(&slowReader{left: size}, 64*1024))
	emit(map[string]any{"digest": string(m.Digest), "error": kind(err)})
}

type labelWrite struct {
	Labels map[string][]string `json:"labels"`
	// File is the labels file Go's Add wrote, as hex.
	File string `json:"file_hex"`
	// Header is what http.Header.Write writes, as hex: the same bytes.
	Header string `json:"header_hex"`
}

type labelRead struct {
	File   string              `json:"file_hex"`
	Labels map[string][]string `json:"labels"`
	Error  bool                `json:"error"`
}

var labelWrites = []map[string][]string{
	{},
	{"Media-Type": {"text/plain"}},
	{"media-type": {"raw key"}, "Media-Type": {"canonical key"}},
	{"a": {"1"}, "A": {"2"}, "b": {"3", "4"}},
	{"X-Multi": {"one", "two", " three ", ""}},
	{"Odd": {"line\nbreak", "cr\rin", "crlf\r\nin", "\ttabbed\t", "  spaced  ", "\r\nedges\n\r"}},
	{"Bad Key": {"dropped"}, "": {"dropped"}, "ü": {"dropped"}, "a:b": {"dropped"}, "Good": {"kept"}},
	{"Ctl": {"nul\x00byte"}},
	{"Del": {"del\x7fbyte"}},
	{"Utf8": {"é", "한글", "🙂"}},
	{"!#$%&'*+-.^_`|~": {"token"}, "1abc": {"digit"}, "-x": {"dash"}},
	{"Empty": {}},
}

// labelReads are labels files to read. Not among them: one that ends in the
// middle of a continued line ("k: v\r\nl: w\r\n  "), which Go 1.27 reads
// without its last line and Go 1.26 with it, as "w ". No writer makes one.
var labelReads = []string{
	"", "A: 1\r\n", "a: 1\nB:2\r\n", "a: 1\r\nA: 2\r\n", "k: v\r\n  continued\r\n", "k: v\r\n\tcontinued\r\n",
	"k: v\r\n\r\nafter: blank\r\n", "k: v", "k: v\r\n  \r\n", " leading: space\r\n", "no colon\r\n",
	": empty key\r\n", "a b: spaced key\r\n", "k\x01: ctl key\r\n", "k: nul\x00\r\n", "k: del\x7f\r\n", "k: cr\rin\r\n",
	"k: \xc3\xa9\r\n", "k: \xff\r\n", "X-Foo: bar\r\n\r\n", "foo-bar: Mixed\r\nFOO-BAR: again\r\n", "k:\r\n", "k:    \t value \t \r\n",
}

func labelvec(ctx context.Context) {
	var writes []labelWrite
	for _, l := range labelWrites {
		root, err := os.MkdirTemp("", "flob-labels-")
		if err != nil {
			fail("temp: %v", err)
		}
		s := flob.NewOsStores(root).Use("x")
		m, err := s.Add(ctx, flob.Meta{Labels: flob.Labels(l)}, strings.NewReader("content"))
		if err != nil {
			fail("add: %v", err)
		}
		raw, err := os.ReadFile(filepath.Join(entryPath(root, "x", m.Digest), "labels"))
		if err != nil {
			fail("read: %v", err)
		}
		var buf bytes.Buffer
		if err := http.Header(l).Write(&buf); err != nil {
			fail("write: %v", err)
		}
		os.RemoveAll(root)
		writes = append(writes, labelWrite{Labels: l, File: hex.EncodeToString(raw), Header: hex.EncodeToString(buf.Bytes())})
	}
	var reads []labelRead
	for _, file := range labelReads {
		root, err := os.MkdirTemp("", "flob-labels-")
		if err != nil {
			fail("temp: %v", err)
		}
		s := flob.NewOsStores(root).Use("x")
		m, err := s.Add(ctx, flob.Meta{}, strings.NewReader("content"))
		if err != nil {
			fail("add: %v", err)
		}
		if err := os.WriteFile(filepath.Join(entryPath(root, "x", m.Digest), "labels"), []byte(file), 0o644); err != nil {
			fail("write: %v", err)
		}
		info, err := s.Stat(ctx, m.Digest)
		if err != nil {
			fail("stat: %v", err)
		}
		r := labelRead{File: hex.EncodeToString([]byte(file))}
		if l, err := info.Labels(ctx); err != nil {
			r.Error = true
		} else {
			r.Labels = map[string][]string(l)
			// Values that are not UTF-8 cannot be told in JSON: the Rust
			// side refuses them, so mark them as an error here too.
			for _, vs := range l {
				for _, v := range vs {
					if !utf8.ValidString(v) {
						r.Labels, r.Error = nil, true
					}
				}
			}
		}
		os.RemoveAll(root)
		reads = append(reads, r)
	}
	emit(map[string]any{"writes": writes, "reads": reads})
}

// hold takes the digest's lock with the locker OsStores uses, says "held",
// and lets it go after the given milliseconds.
func hold(ctx context.Context, args []string) {
	ms, err := strconv.Atoi(args[2])
	if err != nil {
		fail("ms: %v", err)
	}
	lock, err := flob.NewOsFileLocker(filepath.Join(args[0], "locks")).New(args[1])
	if err != nil {
		fail("lock: %v", err)
	}
	if err := lock.Lock(ctx); err != nil {
		fail("lock: %v", err)
	}
	fmt.Println("held")
	os.Stdout.Sync()
	time.Sleep(time.Duration(ms) * time.Millisecond)
	if err := lock.Unlock(ctx); err != nil {
		fail("unlock: %v", err)
	}
	fmt.Println("released")
}
