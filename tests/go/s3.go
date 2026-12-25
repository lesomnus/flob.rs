// The s3 subcommands drive Go flob's S3Stores for the Rust tests
// (tests/s3_sigv4.rs, tests/s3_go.rs, tests/s3_service.rs):
//
//	s3 sigvec <endpoint>     run the vector script on an in-process fake (no
//	                         network) with a fixed clock and credentials, and
//	                         print every request as it would be sent
//
// The others work on the service in FLOB_TEST_S3
// (http://<key>:<secret>@<host:port>/<bucket>), path-style:
//
//	s3 mkbucket                         make the bucket, if it is not there
//	s3 apply <prefix>                   run the operations of a JSON script on stdin
//	s3 dump <prefix>                    print what Go flob sees: namespaces, entries
//	s3 raw <prefix>                     print every key under prefix with its metadata
//	s3 reclaim <prefix> <grace-ms>      run Reclaim with that grace
//	s3 presign-add <prefix> <ns> <digest> <size>
//	s3 presign-upload <prefix> <ns> <digest> <size>
//	s3 take-upload <prefix> <ns> <digest> <size>
//	s3 presign-open <prefix> <ns> <digest>
//	s3 read <prefix> <ns> <digest>      Open the blob and print its bytes in hex
//	s3 rawput <prefix>                  PUT an empty object: {"key", "meta"} on stdin
//
// Only flob's exported API is used, but for the clocks of sigvec: S3Config's
// and StageConfig's unexported `now`, set through reflect and unsafe, since
// Go flob has no exported way to fix them.
package main

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unsafe"

	"github.com/lesomnus/flob"
)

func runS3(args []string) {
	if len(args) == 0 {
		fail("s3: no command")
	}
	ctx := context.Background()
	switch args[0] {
	case "sigvec":
		sigvec(ctx, args[1])
	case "mkbucket":
		svc := service()
		res := svc.do("PUT", "", nil, nil)
		if res.StatusCode/100 != 2 && res.StatusCode != http.StatusConflict {
			b, _ := io.ReadAll(res.Body)
			fail("mkbucket: %s %s", res.Status, b)
		}
		emit(map[string]any{"status": res.StatusCode})
	case "apply":
		s3apply(ctx, args[1])
	case "dump":
		emit(s3dump(ctx, args[1]))
	case "raw":
		emit(service().raw(args[1]))
	case "reclaim":
		ms, err := strconv.Atoi(args[2])
		if err != nil {
			fail("grace: %v", err)
		}
		n, err := serviceStores(args[1]).Reclaim(ctx, time.Duration(ms)*time.Millisecond)
		emit(map[string]any{"removed": n, "error": kind(err)})
	case "presign-add":
		size, err := strconv.ParseInt(args[4], 10, 64)
		if err != nil {
			fail("size: %v", err)
		}
		s := serviceStores(args[1]).Use(unhexString(args[2])).(flob.UploadPresigner)
		emit(uploadJSON(s.PresignAdd(ctx, flob.Digest(args[3]), size, time.Minute)))
	case "presign-upload":
		size, err := strconv.ParseInt(args[4], 10, 64)
		if err != nil {
			fail("size: %v", err)
		}
		s := serviceStores(args[1]).Use(unhexString(args[2])).(flob.NamespaceUploader)
		emit(uploadJSON(s.PresignUpload(ctx, flob.Digest(args[3]), size, time.Minute)))
	case "take-upload":
		size, err := strconv.ParseInt(args[4], 10, 64)
		if err != nil {
			fail("size: %v", err)
		}
		s := serviceStores(args[1]).Use(unhexString(args[2])).(flob.NamespaceUploader)
		m, err := s.TakeUpload(ctx, flob.Meta{Digest: flob.Digest(args[3]), Size: size, Labels: flob.Labels{"By": {"go"}}})
		emit(map[string]any{"digest": string(m.Digest), "size": m.Size, "error": kind(err)})
	case "presign-open":
		s := serviceStores(args[1]).Use(unhexString(args[2])).(flob.Presigner)
		u, m, err := s.PresignOpen(ctx, flob.Digest(args[3]), time.Minute)
		emit(map[string]any{"url": u, "size": m.Size, "error": kind(err)})
	case "rawput":
		// A reference written by hand, as a racing add would write it.
		var in struct {
			Key  string            `json:"key"`
			Meta map[string]string `json:"meta"`
		}
		if err := json.NewDecoder(os.Stdin).Decode(&in); err != nil {
			fail("rawput: %v", err)
		}
		res := service().doWith("PUT", args[1]+in.Key, nil, nil, in.Meta)
		b, _ := io.ReadAll(res.Body)
		res.Body.Close()
		emit(map[string]any{"status": res.StatusCode, "body": string(b)})
	case "read":
		r, _, err := serviceStores(args[1]).Use(unhexString(args[2])).Open(ctx, flob.Digest(args[3]))
		if err != nil {
			emit(map[string]any{"error": kind(err)})
			return
		}
		b, err := io.ReadAll(r)
		r.Close()
		emit(map[string]any{"hex": hex.EncodeToString(b), "error": kind(err)})
	default:
		fail("s3: unknown command %q", args[0])
	}
}

// uploadJSON is a presigned upload as the Rust tests read it.
func uploadJSON(up flob.PresignedUpload, err error) any {
	headers := map[string]string{}
	for name := range up.Header {
		headers[name] = up.Header.Get(name)
	}
	return map[string]any{"pooled": up.Pooled, "method": up.Method, "url": up.URL, "headers": headers, "error": kind(err)}
}

// setUnexported sets the unexported field name of the struct v points to.
func setUnexported(v any, name string, value any) {
	f := reflect.ValueOf(v).Elem().FieldByName(name)
	if !f.IsValid() {
		fail("no field %q in %T", name, v)
	}
	reflect.NewAt(f.Type(), unsafe.Pointer(f.UnsafeAddr())).Elem().Set(reflect.ValueOf(value))
}

// The service of FLOB_TEST_S3.
type svc struct {
	endpoint, host, bucket, key, secret string
}

func service() svc {
	raw := os.Getenv("FLOB_TEST_S3")
	u, err := url.Parse(raw)
	if raw == "" || err != nil || u.User == nil {
		fail("FLOB_TEST_S3: want http(s)://key:secret@host/bucket")
	}
	secret, _ := u.User.Password()
	return svc{endpoint: u.Scheme + "://" + u.Host, host: u.Host, bucket: strings.Trim(u.Path, "/"), key: u.User.Username(), secret: secret}
}

func serviceStores(prefix string) *flob.S3Stores {
	s := service()
	stores, err := flob.NewS3Stores(flob.S3Config{
		Endpoint:     s.endpoint,
		Bucket:       s.bucket,
		Prefix:       prefix,
		Credentials:  flob.Credentials{AccessKeyID: s.key, SecretAccessKey: s.secret},
		UsePathStyle: true,
		SpoolDir:     os.Getenv("TMPDIR"),
	})
	if err != nil {
		fail("s3 stores: %v", err)
	}
	return stores
}

// do sends a request for key of the bucket ("" for the bucket itself), signed
// with SigV4 as the AWS documentation spells it out.
func (s svc) do(method, key string, query url.Values, body []byte) *http.Response {
	return s.doWith(method, key, query, body, nil)
}

// doWith is do with more headers, every one of them signed.
func (s svc) doWith(method, key string, query url.Values, body []byte, extra map[string]string) *http.Response {
	path := "/" + s.bucket
	if key != "" {
		path += "/" + key
	}
	enc := awsEncode(path, false)
	q := canonicalQ(query)
	target := s.endpoint + enc
	if q != "" {
		target += "?" + q
	}
	req, err := http.NewRequest(method, target, bytes.NewReader(body))
	if err != nil {
		fail("request: %v", err)
	}
	req.URL.Opaque = enc
	req.URL.RawQuery = q
	sum := sha256.Sum256(body)
	payload := hex.EncodeToString(sum[:])
	now := time.Now().UTC()
	date := now.Format("20060102T150405Z")
	headers := map[string]string{"x-amz-date": date, "x-amz-content-sha256": payload}
	for k, v := range extra {
		headers[strings.ToLower(k)] = v
	}
	names := []string{"host"}
	for k, v := range headers {
		req.Header.Set(k, v)
		names = append(names, k)
	}
	headers["host"] = s.host
	sort.Strings(names)
	var ch strings.Builder
	for _, n := range names {
		ch.WriteString(n + ":" + strings.Join(strings.Fields(headers[n]), " ") + "\n")
	}
	signed := strings.Join(names, ";")
	canonical := method + "\n" + enc + "\n" + q + "\n" + ch.String() + "\n" + signed + "\n" + payload
	scope := now.Format("20060102") + "/us-east-1/s3/aws4_request"
	h := sha256.Sum256([]byte(canonical))
	toSign := "AWS4-HMAC-SHA256\n" + date + "\n" + scope + "\n" + hex.EncodeToString(h[:])
	k := hmacOf([]byte("AWS4"+s.secret), now.Format("20060102"))
	for _, part := range []string{"us-east-1", "s3", "aws4_request"} {
		k = hmacOf(k, part)
	}
	req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential="+s.key+"/"+scope+", SignedHeaders="+signed+", Signature="+hex.EncodeToString(hmacOf(k, toSign)))
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		fail("%s %s: %v", method, key, err)
	}
	return res
}

func hmacOf(key []byte, data string) []byte {
	m := hmac.New(sha256.New, key)
	m.Write([]byte(data))
	return m.Sum(nil)
}

func awsEncode(s string, slash bool) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'A' && c <= 'Z', c >= 'a' && c <= 'z', c >= '0' && c <= '9', c == '-', c == '_', c == '.', c == '~':
			b.WriteByte(c)
		case c == '/' && !slash:
			b.WriteByte(c)
		default:
			fmt.Fprintf(&b, "%%%02X", c)
		}
	}
	return b.String()
}

func canonicalQ(q url.Values) string {
	var pairs []string
	for k, vs := range q {
		for _, v := range vs {
			pairs = append(pairs, awsEncode(k, true)+"="+awsEncode(v, true))
		}
	}
	sort.Strings(pairs)
	return strings.Join(pairs, "&")
}

type rawObject struct {
	Key             string            `json:"key"`
	Size            int64             `json:"size"`
	ContentType     string            `json:"content_type"`
	ContentEncoding string            `json:"content_encoding"`
	ETag            string            `json:"etag"`
	Meta            map[string]string `json:"meta"`
	Body            string            `json:"body_sha256"`
}

// raw lists every key under prefix and HEADs and GETs each.
func (s svc) raw(prefix string) []rawObject {
	out := []rawObject{}
	token := ""
	for {
		q := url.Values{"list-type": {"2"}, "prefix": {prefix}}
		if token != "" {
			q.Set("continuation-token", token)
		}
		res := s.do("GET", "", q, nil)
		var page struct {
			IsTruncated           bool
			NextContinuationToken string
			Contents              []struct{ Key string }
		}
		if err := xml.NewDecoder(res.Body).Decode(&page); err != nil {
			fail("raw list: %v", err)
		}
		res.Body.Close()
		for _, c := range page.Contents {
			h := s.do("HEAD", c.Key, nil, nil)
			h.Body.Close()
			o := rawObject{Key: strings.TrimPrefix(c.Key, prefix), Size: h.ContentLength, ContentType: h.Header.Get("Content-Type"), ContentEncoding: h.Header.Get("Content-Encoding"), ETag: h.Header.Get("ETag"), Meta: map[string]string{}}
			for name, vs := range h.Header {
				if lower := strings.ToLower(name); strings.HasPrefix(lower, "x-amz-meta-") {
					o.Meta[lower] = strings.Join(vs, ",")
				}
			}
			g := s.do("GET", c.Key, nil, nil)
			b, _ := io.ReadAll(g.Body)
			g.Body.Close()
			sum := sha256.Sum256(b)
			o.Body = hex.EncodeToString(sum[:])
			out = append(out, o)
		}
		if !page.IsTruncated {
			return out
		}
		token = page.NextContinuationToken
	}
}

func s3apply(ctx context.Context, prefix string) {
	var ops []op
	if err := json.NewDecoder(os.Stdin).Decode(&ops); err != nil {
		fail("script: %v", err)
	}
	stores := serviceStores(prefix)
	out := []result{}
	for _, o := range ops {
		s := stores.Use(unhexString(o.NS)).(*flob.S3Store)
		var m flob.Meta
		var err error
		switch o.Op {
		case "add":
			content, herr := hex.DecodeString(o.Content)
			if herr != nil {
				fail("content: %v", herr)
			}
			var size int64
			if o.Size != nil {
				size = *o.Size
			}
			m, err = s.Add(ctx, flob.Meta{Digest: flob.Digest(o.Digest), Size: size, Labels: flob.Labels(o.Labels)}, bytes.NewReader(content))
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

type s3Entry struct {
	Digest      string              `json:"digest"`
	Size        int64               `json:"size"`
	StatSize    int64               `json:"stat_size"`
	WalkAddedMs int64               `json:"walk_added_ms"`
	StatAddedS  int64               `json:"stat_added_s"`
	Labels      map[string][]string `json:"labels"`
	StatLabels  map[string][]string `json:"stat_labels"`
	ReadDigest  string              `json:"read_digest"`
	OpenError   string              `json:"open_error"`
}

type s3Dump struct {
	Namespaces []string             `json:"namespaces"`
	Entries    map[string][]s3Entry `json:"entries"`
}

func s3dump(ctx context.Context, prefix string) s3Dump {
	stores := serviceStores(prefix)
	out := s3Dump{Namespaces: []string{}, Entries: map[string][]s3Entry{}}
	for id, err := range stores.Namespaces(ctx) {
		if err != nil {
			fail("namespaces: %v", err)
		}
		out.Namespaces = append(out.Namespaces, hex.EncodeToString([]byte(id)))
	}
	sort.Strings(out.Namespaces)
	for _, h := range out.Namespaces {
		s := stores.Use(unhexString(h)).(*flob.S3Store)
		entries := []s3Entry{}
		for info, err := range s.Walk(ctx) {
			if err != nil {
				fail("walk: %v", err)
			}
			d := info.Digest()
			e := s3Entry{Digest: string(d), Labels: map[string][]string{}, StatLabels: map[string][]string{}}
			if e.Size, err = info.Size(ctx); err != nil {
				fail("size: %v", err)
			}
			added, err := info.Added(ctx)
			if err != nil {
				fail("added: %v", err)
			}
			e.WalkAddedMs = added.UnixMilli()
			l, err := info.Labels(ctx)
			if err != nil {
				fail("labels: %v", err)
			}
			for k, v := range l {
				e.Labels[k] = v
			}
			st, err := s.Stat(ctx, d)
			if err != nil {
				fail("stat: %v", err)
			}
			e.StatSize, _ = st.Size(ctx)
			sa, _ := st.Added(ctx)
			e.StatAddedS = sa.Unix()
			sl, _ := st.Labels(ctx)
			for k, v := range sl {
				e.StatLabels[k] = v
			}
			r, _, err := s.Open(ctx, d)
			if err != nil {
				e.OpenError = kind(err)
			} else {
				hash := d.Algorithm().Hash()
				if _, err := io.Copy(hash, r); err != nil {
					e.OpenError = kind(err)
				}
				r.Close()
				e.ReadDigest = fmt.Sprintf("%s:%x", d.Algorithm(), hash.Sum(nil))
			}
			entries = append(entries, e)
		}
		sort.Slice(entries, func(i, j int) bool { return entries[i].Digest < entries[j].Digest })
		out.Entries[h] = entries
	}
	return out
}

// --- sigvec: the requests of a fixed script, on a fake that answers in-process.

// vectorTime is the clock both sides sign with.
var vectorTime = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

type recorded struct {
	Method        string            `json:"method"`
	Target        string            `json:"target"`
	Headers       map[string]string `json:"headers"`
	ContentLength int64             `json:"content_length"`
	Status        int               `json:"status"`
}

type fakeObject struct {
	data                  []byte
	meta                  map[string]string
	contentType, encoding string
	modified              time.Time
}

// fake is the in-process S3 of sigvec: what the Rust mock does, without its
// checks of signatures, enough to drive the same requests.
type fake struct {
	mu      sync.Mutex
	bucket  string
	objects map[string]fakeObject
	log     []recorded
	step    string
	steps   map[string][]recorded
	order   []string
}

func (f *fake) RoundTrip(req *http.Request) (*http.Response, error) {
	var body []byte
	if req.Body != nil {
		body, _ = io.ReadAll(req.Body)
		req.Body.Close()
	}
	rec := recorded{Method: req.Method, Target: req.URL.Opaque, Headers: map[string]string{}, ContentLength: req.ContentLength}
	if req.URL.RawQuery != "" {
		rec.Target += "?" + req.URL.RawQuery
	}
	for name, vs := range req.Header {
		rec.Headers[strings.ToLower(name)] = strings.Join(vs, ",")
	}
	rec.Headers["host"] = req.URL.Host
	status, h, out := f.serve(req, body)
	rec.Status = status
	f.mu.Lock()
	f.steps[f.step] = append(f.steps[f.step], rec)
	f.mu.Unlock()
	if h == nil {
		h = http.Header{}
	}
	h.Set("Content-Length", strconv.Itoa(len(out)))
	res := &http.Response{StatusCode: status, Status: fmt.Sprintf("%d X", status), Header: h, Body: io.NopCloser(bytes.NewReader(out)), ContentLength: int64(len(out)), Request: req, Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1}
	if req.Method == http.MethodHead {
		res.Body = io.NopCloser(bytes.NewReader(nil))
		if n := h.Get("X-Fake-Length"); n != "" {
			res.ContentLength, _ = strconv.ParseInt(n, 10, 64)
			h.Set("Content-Length", n)
			h.Del("X-Fake-Length")
		}
	}
	return res, nil
}

func fakeETag(b []byte) string {
	sum := sha256.Sum256(b)
	return `"` + hex.EncodeToString(sum[:]) + `"`
}

func (f *fake) serve(req *http.Request, body []byte) (int, http.Header, []byte) {
	path, _ := url.PathUnescape(req.URL.Opaque)
	key := strings.TrimPrefix(strings.TrimPrefix(path, "/"+f.bucket), "/")
	q := req.URL.Query()
	f.mu.Lock()
	defer f.mu.Unlock()
	switch {
	case req.Method == http.MethodGet && q.Get("list-type") == "2":
		prefix, delim := q.Get("prefix"), q.Get("delimiter")
		var keys []string
		seen := map[string]bool{}
		for k := range f.objects {
			if !strings.HasPrefix(k, prefix) {
				continue
			}
			if i := strings.Index(k[len(prefix):], delim); delim != "" && i >= 0 {
				k = k[:len(prefix)+i+len(delim)]
			}
			if !seen[k] {
				seen[k] = true
				keys = append(keys, k)
			}
		}
		sort.Strings(keys)
		var b strings.Builder
		b.WriteString("<ListBucketResult><EncodingType>url</EncodingType><IsTruncated>false</IsTruncated>")
		for _, k := range keys {
			if o, ok := f.objects[k]; ok {
				fmt.Fprintf(&b, "<Contents><Key>%s</Key><LastModified>%s</LastModified><Size>%d</Size></Contents>", url.PathEscape(k), o.modified.UTC().Format("2006-01-02T15:04:05.000Z"), len(o.data))
			} else {
				fmt.Fprintf(&b, "<CommonPrefixes><Prefix>%s</Prefix></CommonPrefixes>", url.PathEscape(k))
			}
		}
		b.WriteString("</ListBucketResult>")
		return 200, nil, []byte(b.String())
	case req.Method == http.MethodPut && req.Header.Get("X-Amz-Copy-Source") != "":
		src, _ := url.PathUnescape(req.Header.Get("X-Amz-Copy-Source"))
		o, ok := f.objects[strings.TrimPrefix(src, "/"+f.bucket+"/")]
		if !ok {
			return 404, nil, nil
		}
		if _, ok := f.objects[key]; ok && req.Header.Get("If-None-Match") == "*" {
			return 412, nil, nil
		}
		if req.Header.Get("X-Amz-Metadata-Directive") == "REPLACE" {
			o.meta, o.contentType, o.encoding = nil, req.Header.Get("Content-Type"), req.Header.Get("Content-Encoding")
		}
		o.modified = vectorTime
		f.objects[key] = o
		return 200, nil, []byte("<CopyObjectResult><ETag>" + fakeETag(o.data) + "</ETag></CopyObjectResult>")
	case req.Method == http.MethodPut:
		sum := sha256.Sum256(body)
		if c := req.Header.Get("X-Amz-Checksum-Sha256"); c != "" && c != base64.StdEncoding.EncodeToString(sum[:]) {
			return 400, nil, []byte("<Error><Code>BadDigest</Code></Error>")
		}
		if _, ok := f.objects[key]; ok && req.Header.Get("If-None-Match") == "*" {
			return 412, nil, nil
		}
		o := fakeObject{data: body, meta: map[string]string{}, contentType: req.Header.Get("Content-Type"), encoding: req.Header.Get("Content-Encoding"), modified: vectorTime}
		for name, vs := range req.Header {
			if lower := strings.ToLower(name); strings.HasPrefix(lower, "x-amz-meta-") {
				o.meta[lower] = strings.Join(vs, ",")
			}
		}
		f.objects[key] = o
		return 200, http.Header{"Etag": {fakeETag(body)}}, nil
	case req.Method == http.MethodDelete:
		delete(f.objects, key)
		return 204, nil, nil
	case req.Method == http.MethodHead || req.Method == http.MethodGet:
		o, ok := f.objects[key]
		if !ok {
			return 404, nil, nil
		}
		h := http.Header{}
		for name, v := range o.meta {
			// As a client's transport reads them: canonical names.
			h.Add(name, v)
		}
		h.Set("ETag", fakeETag(o.data))
		h.Set("Last-Modified", o.modified.UTC().Format(http.TimeFormat))
		if req.Method == http.MethodHead {
			h.Set("X-Fake-Length", strconv.Itoa(len(o.data)))
			return 200, h, nil
		}
		if r := strings.TrimPrefix(req.Header.Get("Range"), "bytes="); r != "" {
			a, b, _ := strings.Cut(r, "-")
			start, _ := strconv.Atoi(a)
			end, _ := strconv.Atoi(b)
			h.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(o.data)))
			return 206, h, o.data[start : end+1]
		}
		return 200, h, o.data
	}
	return 400, nil, nil
}

// sigvec runs the vector script and prints the requests of each step.
func sigvec(ctx context.Context, endpoint string) {
	f := &fake{bucket: "flob-test", objects: map[string]fakeObject{}, steps: map[string][]recorded{}}
	spool, err := os.MkdirTemp("", "flob-sigvec-")
	if err != nil {
		fail("spool: %v", err)
	}
	defer os.RemoveAll(spool)
	cfg := flob.S3Config{
		Endpoint:     endpoint,
		Region:       "eu-central-1",
		Bucket:       "flob-test",
		Prefix:       "pre fix+",
		UsePathStyle: true,
		Credentials:  flob.Credentials{AccessKeyID: "AKIDVECTOR", SecretAccessKey: "vector/secret+key", SessionToken: "tok/en+=="},
		Client:       &http.Client{Transport: f},
		SpoolDir:     spool,
	}
	now := func() time.Time { return vectorTime }
	setUnexported(&cfg, "now", now)
	setUnexported(&cfg.Stage, "now", now)
	stores, err := flob.NewS3Stores(cfg)
	if err != nil {
		fail("s3 stores: %v", err)
	}
	out := map[string]any{}
	step := func(name string, run func() any) {
		f.mu.Lock()
		f.step = name
		f.steps[name] = []recorded{}
		f.order = append(f.order, name)
		f.mu.Unlock()
		v := run()
		out[name] = map[string]any{"requests": f.steps[name], "result": v}
	}
	use := func(id string) *flob.S3Store { return stores.Use(id).(*flob.S3Store) }
	errOf := func(err error) any { return map[string]any{"error": kind(err)} }
	meta := func(m flob.Meta, err error) any {
		return map[string]any{"digest": string(m.Digest), "size": m.Size, "error": kind(err)}
	}
	hello := []byte("hello")
	streamed := []byte("streamed content")
	sha512 := []byte("sha512 content")
	d512 := flob.Digest("sha512:" + hex.EncodeToString(sum512(sha512)))

	step("add_spooled", func() any {
		return meta(use("a").Add(ctx, flob.Meta{Labels: flob.Labels{
			"Media-Type": {"text/plain"},
			"owner":      {"raw key"},
			"X-Multi":    {"a", "b", " c"},
			"Spaces":     {"a  b c　d"},
			"Flob-Size":  {"99"},
		}}, bytes.NewReader(hello)))
	})
	step("add_streamed", func() any {
		return meta(use("a").Add(ctx, flob.Meta{Digest: flob.DigestFromBytes(streamed), Size: int64(len(streamed))}, bytes.NewReader(streamed)))
	})
	step("add_sha512", func() any {
		return meta(use("b/c").Add(ctx, flob.Meta{Digest: d512, Labels: flob.Labels{"K": {"v"}}}, bytes.NewReader(sha512)))
	})
	step("add_pooled", func() any {
		return meta(use("b/c").Add(ctx, flob.Meta{Digest: flob.DigestFromBytes(hello)}, bytes.NewReader(hello)))
	})
	step("add_duplicate", func() any {
		return meta(use("a").Add(ctx, flob.Meta{Digest: flob.DigestFromBytes(hello)}, bytes.NewReader(hello)))
	})
	step("stat", func() any {
		info, err := use("a").Stat(ctx, flob.DigestFromBytes(hello))
		if err != nil {
			return errOf(err)
		}
		size, _ := info.Size(ctx)
		l, _ := info.Labels(ctx)
		return map[string]any{"size": size, "labels": l}
	})
	step("label", func() any {
		return errOf(use("a").Label(ctx, flob.DigestFromBytes(hello), flob.Labels{"Version": {"2"}}))
	})
	step("link", func() any {
		return meta(use("한글").Link(ctx, flob.DigestFromBytes(hello), use("a")))
	})
	step("link_pool", func() any {
		return meta(use("~").LinkPool(ctx, flob.Meta{Digest: flob.DigestFromBytes(streamed), Size: int64(len(streamed)), Labels: flob.Labels{"Pooled": {"yes"}}}))
	})
	step("open_read", func() any {
		r, _, err := use("a").Open(ctx, flob.DigestFromBytes(hello))
		if err != nil {
			return errOf(err)
		}
		defer r.Close()
		r.Seek(1, io.SeekStart)
		b := make([]byte, 2)
		io.ReadFull(r, b)
		r.Seek(0, io.SeekStart)
		all, _ := io.ReadAll(r)
		return map[string]any{"partial": string(b), "all": string(all)}
	})
	step("presign_open", func() any {
		u, m, err := use("a").PresignOpen(ctx, flob.DigestFromBytes(hello), 15*time.Minute)
		return map[string]any{"url": u, "size": m.Size, "error": kind(err)}
	})
	step("presign_add", func() any {
		return uploadJSON(use("e").PresignAdd(ctx, flob.DigestFromBytes([]byte("upload me")), 9, 5*time.Minute))
	})
	step("presign_add_pooled", func() any {
		up, err := use("e").PresignAdd(ctx, flob.DigestFromBytes(hello), 5, 5*time.Minute)
		return map[string]any{"pooled": up.Pooled, "error": kind(err)}
	})
	// uploaded puts what a client would through a presigned URL.
	uploaded := func(key string, b []byte) {
		f.mu.Lock()
		f.objects["pre fix+/up/"+key+"/sha256/"+flob.DigestFromBytes(b).Encoded()] = fakeObject{data: b, modified: vectorTime}
		f.mu.Unlock()
	}
	mine := []byte("upload mine")
	step("presign_upload", func() any {
		return uploadJSON(use("up").PresignUpload(ctx, flob.DigestFromBytes(mine), int64(len(mine)), 5*time.Minute))
	})
	step("presign_upload_pooled", func() any {
		return uploadJSON(use("up").PresignUpload(ctx, flob.DigestFromBytes(hello), 5, 5*time.Minute))
	})
	step("presign_upload_too_large", func() any {
		return uploadJSON(use("up").PresignUpload(ctx, flob.DigestFromBytes(mine), 5<<30+1, 5*time.Minute))
	})
	step("take_upload_absent", func() any {
		return meta(use("up").TakeUpload(ctx, flob.Meta{Digest: flob.DigestFromBytes(hello)}))
	})
	step("take_upload", func() any {
		uploaded("up", mine)
		return meta(use("up").TakeUpload(ctx, flob.Meta{Digest: flob.DigestFromBytes(mine), Size: int64(len(mine)), Labels: flob.Labels{"Taken": {"yes"}}}))
	})
	step("take_upload_pooled", func() any {
		uploaded("up", hello)
		return meta(use("up").TakeUpload(ctx, flob.Meta{Digest: flob.DigestFromBytes(hello)}))
	})
	step("take_upload_duplicate", func() any {
		uploaded("up", hello)
		return meta(use("up").TakeUpload(ctx, flob.Meta{Digest: flob.DigestFromBytes(hello)}))
	})
	step("drop_uploads", func() any {
		uploaded("up", []byte("dropped"))
		return errOf(use("up").DropUploads(ctx))
	})
	step("walk", func() any {
		var ds []string
		for info, err := range use("a").Walk(ctx) {
			if err != nil {
				return errOf(err)
			}
			ds = append(ds, string(info.Digest()))
		}
		return ds
	})
	step("namespaces", func() any {
		var ids []string
		for id, err := range stores.Namespaces(ctx) {
			if err != nil {
				return errOf(err)
			}
			ids = append(ids, hex.EncodeToString([]byte(id)))
		}
		return ids
	})
	step("erase", func() any {
		return errOf(use("b/c").Erase(ctx, d512))
	})
	step("reclaim", func() any {
		// The erased sha512 blob, as though written two hours ago: the
		// sweep puts it aside (a copy and a delete), and deletes an upload as
		// old that was not taken.
		uploaded("up", []byte("never taken"))
		f.mu.Lock()
		for k, o := range f.objects {
			if strings.Contains(k, "blob/sha512/") || strings.Contains(k, "/up/") {
				o.modified = vectorTime.Add(-2 * time.Hour)
				f.objects[k] = o
			}
		}
		f.mu.Unlock()
		n, err := stores.Reclaim(ctx, time.Hour)
		return map[string]any{"removed": n, "error": kind(err)}
	})
	out["order"] = f.order
	emit(out)
}

func sum512(b []byte) []byte {
	h := flob.Digest("sha512:" + strings.Repeat("0", 128)).Algorithm().Hash()
	h.Write(b)
	return h.Sum(nil)
}
