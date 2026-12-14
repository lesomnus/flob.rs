// Command vectors prints, as JSON, what Go flob makes of inputs whose Rust
// answers must be the same: tests/go_vectors.rs runs it and compares. With
// "fs" as its first argument it drives Go flob's OsStores instead (fs.go),
// with "s3" its S3Stores (s3.go), with "sql" its SqlStores (sql.go).
//
// Only flob's exported API and the standard library are used, and in sql.go
// the two database drivers Go flob's own SQL tests use. Namespace
// segments are what the OS store names its directories, read back from the
// disk; a segment is decoded by putting it under repos/ and asking the store's
// Namespacer which ID it names.
package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/textproto"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strings"

	"github.com/lesomnus/flob"
	"github.com/opencontainers/go-digest"
)

type output struct {
	Go         string          `json:"go"`
	Flob       string          `json:"flob"`
	Digests    []digestVector  `json:"digests"`
	Contents   []contentVector `json:"contents"`
	Namespaces []idVector      `json:"namespaces"`
	Segments   []segmentVector `json:"segments"`
	LabelKeys  []labelVector   `json:"label_keys"`
}

type digestVector struct {
	Input  string `json:"input"`
	Digest string `json:"digest,omitempty"`
	Error  string `json:"error,omitempty"`
}

type contentVector struct {
	Content string            `json:"content_hex"`
	Digests map[string]string `json:"digests"`
}

type idVector struct {
	ID      string `json:"id_hex"`
	Segment string `json:"segment"`
	// Listed is the ID the store's Namespacer gives back for it.
	Listed string `json:"listed_hex"`
}

type segmentVector struct {
	Segment string `json:"segment"`
	// ID is the ID the Namespacer reads the segment as; absent when it skips it.
	ID *string `json:"id_hex"`
}

type labelVector struct {
	Key       string `json:"key"`
	Canonical string `json:"canonical"`
}

const hex64 = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

var digestInputs = []string{
	"sha256:" + hex64,
	"sha384:" + hex64 + hex64[:32],
	"sha512:" + hex64 + hex64,
	"sha256:" + strings.ToUpper(hex64),
	"SHA256:" + hex64,
	"Sha256:" + hex64,
	"sha256:abcd",
	"sha512:abcd",
	"sha384:" + hex64,
	"sha256:" + hex64 + "00",
	"sha256:" + hex64[:63] + "g",
	"sha256:" + hex64[:62] + "é",
	"sha256:" + hex64 + ":",
	"sha256:" + hex64 + "\n",
	" sha256:" + hex64,
	"sha256 :" + hex64,
	"unknown:abcd",
	"md5:d41d8cd98f00b204e9800998ecf8427e",
	"sha256+b64:abc",
	"a.b:xyz=",
	"a..b:xyz",
	"a-:xyz",
	"sha3-256:" + hex64,
	"blake3:" + hex64,
	"unknown:ab/cd",
	"unknown:",
	"malformed",
	"",
	":",
	":abc",
	"sha256:",
	"sha256:../invalid",
	"sha256::" + hex64,
}

var contents = []string{"", "Royale with Cheese", "content", "linked content", "pooled content", strings.Repeat("0123456789", 1000)}

var namespaceIDs = []string{
	// flobtest's namespaceIDs.
	"simple", "a.b-c_1", "", ".", "..", "~", "~YQ", "a/b", "a", "../escaped", "a/../../b", "/abs", `a\b`, "%2F", "/", "#?\\\x00", "nul", "CON.txt", "trailing.", "한글",
	// More of the plain rule's edges.
	"Upper123", "-", "_", "a-", ".a", ".hidden", "a..b", "COM1", "com1.txt", "LPT9", "COM0", "COM10", "LPTX", "AUX.", "aux.tar.gz", "con", "PRN.tar.gz", "CONX", "Nul.", "space id", "tab\tid", "\x7f", "emoji 🙂", "~~", "a~b", "a+b", "a:b",
	// Long: the longest of each kind a 255-byte file name holds.
	strings.Repeat("x", 255),
	"/" + strings.Repeat("x", 189),
	strings.Repeat("한", 63) + "x",
}

var segments = []string{
	"~", "~YQ", "~YR", "~YQ==", "~YQ=", "~!", "~Lh", "~Lg", "~Lw==", "~Li4", "~YS9i", "~c2ltcGxl", "~fg", "~~", "~fn4", "~_w", "~gA", "~7ZWc6riA",
	"~YS9", "~YS9iYw", "~YS9i+", "~a", "~QUJD", "~Q09O", "~bnVs",
	"simple", "a.b-c_1", "trailing.", "CON", "nul", "CON.txt", "COM1", "COM0", ".hidden", "a b", "%2F", "Upper123",
}

var labelKeys = []string{
	"foo", "Foo", "FOO", "fOO", "media-type", "MEDIA-TYPE", "Media-Type", "x-amz-meta-foo", "content-md5", "etag", "www-authenticate", "WWW-AUTHENTICATE",
	"", "a b", " foo", "foo ", "foo_bar", "foo.bar", "1abc", "-foo", "foo-", "foo--bar", "a-b-c", "ü", "Ünicode", "café", "x:y", "tab\tkey",
	"!#$%&'*+-.^_`|~", "owner", "Owner", "flob-size", "a\x00b", "a/b", "a\"b",
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == "fs" {
		runFs(os.Args[2:])
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "s3" {
		runS3(os.Args[2:])
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "sql" {
		runSql(os.Args[2:])
		return
	}
	out := output{Go: runtime.Version()}
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, dep := range info.Deps {
			if dep.Path == "github.com/lesomnus/flob" {
				out.Flob = dep.Version
			}
		}
	}
	for _, input := range digestInputs {
		v := digestVector{Input: input}
		d, err := flob.Digest(input).Sanitize()
		if err != nil {
			v.Error = digestError(err)
		} else {
			v.Digest = string(d)
		}
		out.Digests = append(out.Digests, v)
	}
	for _, c := range contents {
		v := contentVector{Content: hex.EncodeToString([]byte(c)), Digests: map[string]string{}}
		for _, a := range []digest.Algorithm{digest.SHA256, digest.SHA384, digest.SHA512} {
			v.Digests[string(a)] = string(a.FromString(c))
		}
		out.Contents = append(out.Contents, v)
	}
	for _, id := range namespaceIDs {
		segment, listed, err := segmentOf(id)
		if err != nil {
			fail("namespace %q: %v", id, err)
		}
		out.Namespaces = append(out.Namespaces, idVector{ID: hex.EncodeToString([]byte(id)), Segment: segment, Listed: hex.EncodeToString([]byte(listed))})
	}
	for _, segment := range segments {
		id, ok, err := idOf(segment)
		if err != nil {
			fail("segment %q: %v", segment, err)
		}
		v := segmentVector{Segment: segment}
		if ok {
			h := hex.EncodeToString([]byte(id))
			v.ID = &h
		}
		out.Segments = append(out.Segments, v)
	}
	for _, key := range labelKeys {
		out.LabelKeys = append(out.LabelKeys, labelVector{Key: key, Canonical: textproto.CanonicalMIMEHeaderKey(key)})
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", " ")
	if err := enc.Encode(out); err != nil {
		fail("encode: %v", err)
	}
}

func digestError(err error) string {
	switch {
	case errors.Is(err, digest.ErrDigestInvalidFormat):
		return "format"
	case errors.Is(err, digest.ErrDigestInvalidLength):
		return "length"
	case errors.Is(err, digest.ErrDigestUnsupported):
		return "unsupported"
	default:
		return "other: " + err.Error()
	}
}

// segmentOf adds a blob to the namespace id of a fresh OS store and answers
// the one directory that appears under repos/, and the ID the store lists.
func segmentOf(id string) (string, string, error) {
	root, err := os.MkdirTemp("", "flob-vectors-")
	if err != nil {
		return "", "", err
	}
	defer os.RemoveAll(root)
	stores := flob.NewOsStores(root)
	if _, err := stores.Use(id).Add(context.Background(), flob.Meta{}, strings.NewReader("content")); err != nil {
		return "", "", err
	}
	entries, err := os.ReadDir(filepath.Join(root, "repos"))
	if err != nil {
		return "", "", err
	}
	if len(entries) != 1 {
		return "", "", fmt.Errorf("%d namespace directories", len(entries))
	}
	listed, err := listed(stores)
	if err != nil {
		return "", "", err
	}
	if len(listed) != 1 {
		return "", "", fmt.Errorf("%d namespaces listed", len(listed))
	}
	return entries[0].Name(), listed[0], nil
}

// idOf makes a namespace "x" hold a blob, renames its directory to segment,
// and answers the ID the store's Namespacer lists for it, if it lists one.
func idOf(segment string) (string, bool, error) {
	root, err := os.MkdirTemp("", "flob-vectors-")
	if err != nil {
		return "", false, err
	}
	defer os.RemoveAll(root)
	stores := flob.NewOsStores(root)
	if _, err := stores.Use("x").Add(context.Background(), flob.Meta{}, strings.NewReader("content")); err != nil {
		return "", false, err
	}
	repos := filepath.Join(root, "repos")
	if err := os.Rename(filepath.Join(repos, "x"), filepath.Join(repos, segment)); err != nil {
		return "", false, err
	}
	ids, err := listed(stores)
	if err != nil || len(ids) == 0 {
		return "", false, err
	}
	if len(ids) != 1 {
		return "", false, fmt.Errorf("%d namespaces listed", len(ids))
	}
	return ids[0], true, nil
}

func listed(stores flob.Stores) ([]string, error) {
	ns, ok := flob.AsNamespacer(stores)
	if !ok {
		return nil, errors.New("no Namespacer")
	}
	var ids []string
	for id, err := range ns.Namespaces(context.Background()) {
		if err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, nil
}

func fail(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "vectors: "+format+"\n", args...)
	os.Exit(1)
}
