//go:build js && wasm

// Command opfs is the Go side of the OPFS browser tests (tests/opfs): built
// for js/wasm, it runs in a dedicated worker, drives Go flob's OpfsStores at
// the pinned commit, and answers the same commands as the Rust side
// (examples/opfs_harness.rs) in plain JS values. It sets globalThis.flobGo,
// a function from a command to a promise of its answer.
//
// Only flob's exported API is used.
package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"syscall/js"
	"time"

	"github.com/lesomnus/flob"
)

var slots = map[string]*flob.OpfsStores{}

func post(m map[string]any) {
	js.Global().Call("postMessage", m)
}

func str(cmd js.Value, k string) string {
	v := cmd.Get(k)
	if v.Type() != js.TypeString {
		return ""
	}
	return v.String()
}

func labelsFrom(v js.Value) flob.Labels {
	if v.Type() != js.TypeObject {
		return nil
	}
	keys := js.Global().Get("Object").Call("keys", v)
	l := flob.Labels{}
	for i := range keys.Length() {
		k := keys.Index(i).String()
		vs := v.Get(k)
		values := make([]string, vs.Length())
		for j := range vs.Length() {
			values[j] = vs.Index(j).String()
		}
		l[k] = values
	}
	return l
}

func labelsTo(l flob.Labels) map[string]any {
	o := map[string]any{}
	for k, vs := range l {
		a := make([]any, len(vs))
		for i, v := range vs {
			a[i] = v
		}
		o[k] = a
	}
	return o
}

func errCode(err error) string {
	switch {
	case errors.Is(err, flob.ErrNotExist):
		return "NotExist"
	case errors.Is(err, flob.ErrAlreadyExists):
		return "AlreadyExists"
	case errors.Is(err, flob.ErrDigestMismatch):
		return "DigestMismatch"
	case errors.Is(err, flob.ErrIncompatibleStore):
		return "IncompatibleStore"
	case errors.Is(err, flob.ErrOpfsInUse):
		return "InUse"
	case errors.Is(err, flob.ErrInvalidDigest):
		return "InvalidDigest"
	case strings.Contains(err.Error(), "a grace of nothing"):
		return "NoGrace"
	case err.Error() == "opfs: stores closed":
		return "Closed"
	}
	return "Other"
}

func errValue(err error) map[string]any {
	return map[string]any{"error": errCode(err), "message": err.Error()}
}

func infoTo(ctx context.Context, info flob.Info) (map[string]any, error) {
	size, err := info.Size(ctx)
	if err != nil {
		return nil, err
	}
	var added any
	if t, err := info.Added(ctx); err == nil {
		added = map[string]any{"sec": t.Unix(), "nsec": t.Nanosecond()}
	}
	labels, err := info.Labels(ctx)
	if err != nil {
		return nil, err
	}
	return map[string]any{"digest": string(info.Digest()), "size": size, "added": added, "labels": labelsTo(labels)}, nil
}

func metaTo(m flob.Meta) map[string]any {
	return map[string]any{"digest": string(m.Digest), "size": m.Size, "labels": labelsTo(m.Labels)}
}

func bytesTo(b []byte) js.Value {
	u8 := js.Global().Get("Uint8Array").New(len(b))
	js.CopyBytesToJS(u8, b)
	return u8
}

// gen is a reader of size deterministic bytes, the same as the Rust side's
// and as flob's opfsGen.
type gen struct {
	off, size int64
	progress  bool
	slowAfter int64
	delay     time.Duration
}

func genAt(p []byte, off int64) {
	for i := range p {
		o := uint64(off) + uint64(i)
		x := (o / 8) + 0x9e3779b97f4a7c15
		x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
		x = (x ^ (x >> 27)) * 0x94d049bb133111eb
		x ^= x >> 31
		p[i] = byte(x >> (8 * (o % 8)))
	}
}

func (g *gen) Read(p []byte) (int, error) {
	if g.off >= g.size {
		return 0, io.EOF
	}
	p = p[:min(int64(len(p)), g.size-g.off)]
	genAt(p, g.off)
	before := g.off
	g.off += int64(len(p))
	if g.progress && before>>20 != g.off>>20 {
		post(map[string]any{"type": "progress", "mib": g.off >> 20})
	}
	if g.delay > 0 && g.off >= g.slowAfter {
		time.Sleep(g.delay)
	}
	return len(p), nil
}

func stores(cmd js.Value) (*flob.OpfsStores, error) {
	name := str(cmd, "slot")
	if name == "" {
		name = "main"
	}
	s, ok := slots[name]
	if !ok {
		return nil, fmt.Errorf("no stores open as %s", name)
	}
	return s, nil
}

// run answers a command: a value, or a failure of the store as
// {error, message}; a failure of the command itself is an error.
func run(ctx context.Context, cmd js.Value) (any, error) {
	op := str(cmd, "op")
	slot := str(cmd, "slot")
	if slot == "" {
		slot = "main"
	}
	if op == "open" {
		s, err := flob.NewOpfsStores(ctx, str(cmd, "dir"))
		if err != nil {
			return errValue(err), nil
		}
		slots[slot] = s
		return true, nil
	}
	ss, err := stores(cmd)
	if err != nil {
		return nil, err
	}
	s := ss.Use(str(cmd, "store"))
	d := flob.Digest(str(cmd, "digest"))
	switch op {
	case "close":
		delete(slots, slot)
		ss.Close()
		return true, nil
	case "add":
		m := flob.Meta{Digest: d, Labels: labelsFrom(cmd.Get("labels"))}
		var r io.Reader
		if g := cmd.Get("gen"); g.Type() == js.TypeObject {
			gr := &gen{size: int64(g.Get("size").Int()), progress: g.Get("progress").Truthy()}
			if v := g.Get("slowAfter"); v.Type() == js.TypeNumber {
				gr.slowAfter = int64(v.Int())
			}
			if v := g.Get("delayMs"); v.Type() == js.TypeNumber {
				gr.delay = time.Duration(v.Float() * float64(time.Millisecond))
			}
			r = gr
		} else {
			data := cmd.Get("data")
			b := make([]byte, data.Length())
			js.CopyBytesToGo(b, data)
			r = bytes.NewReader(b)
		}
		m, err := s.Add(ctx, m, r)
		if err != nil {
			return errValue(err), nil
		}
		return metaTo(m), nil
	case "stat":
		info, err := s.Stat(ctx, d)
		if err == nil {
			var v map[string]any
			if v, err = infoTo(ctx, info); err == nil {
				return v, nil
			}
		}
		return errValue(err), nil
	case "read":
		r, info, err := s.Open(ctx, d)
		if err != nil {
			return errValue(err), nil
		}
		defer r.Close()
		size, _ := info.Size(ctx)
		off := int64(0)
		if v := cmd.Get("offset"); v.Type() == js.TypeNumber {
			off = int64(v.Int())
		}
		n := size - off
		if v := cmd.Get("length"); v.Type() == js.TypeNumber {
			n = int64(v.Int())
		}
		if _, err := r.Seek(off, io.SeekStart); err != nil {
			return errValue(err), nil
		}
		b := make([]byte, max(n, 0))
		got, err := io.ReadFull(r, b)
		if err != nil && !errors.Is(err, io.ErrUnexpectedEOF) && !errors.Is(err, io.EOF) {
			return errValue(err), nil
		}
		return map[string]any{"data": bytesTo(b[:got]), "size": size}, nil
	case "label":
		if err := s.Label(ctx, d, labelsFrom(cmd.Get("labels"))); err != nil {
			return errValue(err), nil
		}
		return true, nil
	case "erase":
		if err := s.Erase(ctx, d); err != nil {
			return errValue(err), nil
		}
		return true, nil
	case "link":
		l, _ := flob.AsLinker(s)
		m, err := l.Link(ctx, d, ss.Use(str(cmd, "from")))
		if err != nil {
			return errValue(err), nil
		}
		return metaTo(m), nil
	case "linkPool":
		l, _ := flob.AsPoolLinker(s)
		m := flob.Meta{Digest: d, Labels: labelsFrom(cmd.Get("labels"))}
		if v := cmd.Get("size"); v.Type() == js.TypeNumber {
			m.Size = int64(v.Int())
		}
		m, err := l.LinkPool(ctx, m)
		if err != nil {
			return errValue(err), nil
		}
		return metaTo(m), nil
	case "walk":
		w, _ := flob.AsWalker(s)
		var items []map[string]any
		for info, err := range w.Walk(ctx) {
			if err != nil {
				return errValue(err), nil
			}
			v, err := infoTo(ctx, info)
			if err != nil {
				return errValue(err), nil
			}
			items = append(items, v)
		}
		slices.SortFunc(items, func(a, b map[string]any) int {
			return strings.Compare(a["digest"].(string), b["digest"].(string))
		})
		out := make([]any, len(items))
		for i, v := range items {
			out[i] = v
		}
		return out, nil
	case "namespaces":
		n, _ := flob.AsNamespacer(ss)
		var ids []string
		for id, err := range n.Namespaces(ctx) {
			if err != nil {
				return errValue(err), nil
			}
			ids = append(ids, id)
		}
		slices.Sort(ids)
		out := make([]any, len(ids))
		for i, id := range ids {
			out[i] = id
		}
		return out, nil
	case "reclaim":
		r, _ := flob.AsReclaimer(ss)
		grace := time.Minute
		if v := cmd.Get("graceMs"); v.Type() == js.TypeNumber {
			grace = time.Duration(v.Float() * float64(time.Millisecond))
		}
		n, err := r.Reclaim(ctx, grace)
		if err != nil {
			return errValue(err), nil
		}
		return n, nil
	}
	return nil, fmt.Errorf("no op %s", op)
}

func main() {
	ctx := context.Background()
	js.Global().Set("flobGo", js.FuncOf(func(_ js.Value, args []js.Value) any {
		cmd := args[0]
		var resolve, reject js.Value
		p := js.Global().Get("Promise").New(js.FuncOf(func(_ js.Value, a []js.Value) any {
			resolve, reject = a[0], a[1]
			return nil
		}))
		// The store blocks its goroutine on promises: never in this callback.
		go func() {
			v, err := run(ctx, cmd)
			if err != nil {
				reject.Invoke(err.Error())
				return
			}
			resolve.Invoke(v)
		}()
		return p
	}))
	select {}
}
