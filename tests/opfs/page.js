// The OPFS tests. The page starts dedicated workers -- the Rust store
// (rust-worker.js) and Go flob's (go-worker.js) -- sends them commands, and
// looks at the Origin Private File System itself, through the async API of the
// main thread, as a third implementation would.
//
// window.flobRun(filter) runs the tests whose names match the regular
// expression `filter`, one at a time, and answers {passed, failed}.

const out = (s) => window.flobOut(s + "\n");
const enc = new TextEncoder();
const dec = new TextDecoder();
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// --- workers ---------------------------------------------------------------

class W {
	constructor(kind) {
		this.kind = kind;
		this.w = kind === "rust" ? new Worker("/rust-worker.js", { type: "module" }) : new Worker("/go-worker.js");
		this.pending = new Map();
		this.next = 1;
		this.events = [];
		this.watchers = [];
		this.dead = null;
		this.w.onmessage = (e) => this.message(e.data);
		this.w.onerror = (e) => this.die(`worker error: ${e.message}`);
	}
	message(m) {
		if (m.type === "result") {
			const p = this.pending.get(m.id);
			this.pending.delete(m.id);
			if (m.error !== undefined) p.reject(new Error(`${this.kind}: ${m.error}`));
			else p.resolve(m.result);
		} else if (m.type === "out") {
			out(`[${this.kind}] ${m.text.replace(/\n$/, "")}`);
		} else if (m.type === "panic") {
			this.die(`panicked: ${m.message}`);
		} else {
			this.events.push(m);
			for (const w of [...this.watchers]) w();
		}
	}
	die(why) {
		if (this.dead) return;
		this.dead = why;
		for (const p of this.pending.values()) p.reject(new Error(`${this.kind}: ${why}`));
		this.pending.clear();
		for (const w of [...this.watchers]) w();
	}
	cmd(op, args = {}) {
		if (this.dead) return Promise.reject(new Error(`${this.kind}: ${this.dead}`));
		return new Promise((resolve, reject) => {
			const id = this.next++;
			this.pending.set(id, { resolve, reject });
			this.w.postMessage({ id, cmd: { op, ...args } });
		});
	}
	// A command that must succeed.
	async ok(op, args = {}) {
		const r = await this.cmd(op, args);
		if (r && r.error) throw new Error(`${this.kind} ${op}: ${r.error}: ${r.message}`);
		return r;
	}
	// The first event (posted by the store's side) for which match is true.
	event(match, ms = 120000) {
		return new Promise((resolve, reject) => {
			const timer = setTimeout(() => done(new Error(`${this.kind}: no event in ${ms} ms`)), ms);
			const check = () => {
				const i = this.events.findIndex(match);
				if (i >= 0) return done(null, this.events.splice(i, 1)[0]);
				if (this.dead) return done(new Error(`${this.kind}: ${this.dead}`));
			};
			const done = (err, v) => {
				clearTimeout(timer);
				this.watchers = this.watchers.filter((w) => w !== check);
				err ? reject(err) : resolve(v);
			};
			this.watchers.push(check);
			check();
		});
	}
	kill() {
		this.w.terminate();
		this.die("terminated");
	}
}

// --- the test runner -------------------------------------------------------

const tests = [];
const test = (name, fn) => tests.push({ name, fn });

let ctx;
function worker(kind) {
	const w = new W(kind);
	ctx.workers.push(w);
	return w;
}
const rust = () => worker("rust");
const go = () => worker("go");

// A fresh directory below the OPFS root, removed when the test ends.
function tempDir() {
	const id = [...crypto.getRandomValues(new Uint8Array(8))].map((b) => b.toString(16).padStart(2, "0")).join("");
	const path = `flobtest/${id}`;
	ctx.dirs.push(path);
	return path;
}

function assert(cond, ...msg) {
	if (!cond) throw new Error(msg.map((m) => (typeof m === "string" ? m : JSON.stringify(m))).join(" "));
}

function eq(got, want, what) {
	const g = JSON.stringify(got),
		w = JSON.stringify(want);
	if (g === w) return;
	if (Array.isArray(got) && Array.isArray(want)) {
		for (let i = 0; i < Math.max(got.length, want.length); i++) {
			const gi = JSON.stringify(got[i]),
				wi = JSON.stringify(want[i]);
			if (gi !== wi) throw new Error(`${what}: item ${i} of ${want.length}:\n  got  ${gi}\n  want ${wi}`);
		}
	}
	throw new Error(`${what}:\n  got  ${g}\n  want ${w}`);
}

window.flobRun = async (filter) => {
	const re = new RegExp(filter || "");
	let passed = 0,
		failed = 0;
	for (const t of tests) {
		if (!re.test(t.name)) continue;
		ctx = { workers: [], dirs: [], name: t.name };
		const start = performance.now();
		out(`=== RUN   ${t.name}`);
		try {
			await Promise.race([
				t.fn(),
				sleep(600000).then(() => {
					throw new Error("timed out");
				}),
			]);
			passed++;
			out(`--- PASS: ${t.name} (${((performance.now() - start) / 1000).toFixed(2)}s)`);
		} catch (err) {
			failed++;
			out(`--- FAIL: ${t.name} (${((performance.now() - start) / 1000).toFixed(2)}s)\n    ${String(err && err.stack ? err.stack : err).replace(/\n/g, "\n    ")}`);
		}
		for (const w of ctx.workers) w.kill();
		for (const d of ctx.dirs) await rawRemove(d);
	}
	return { passed, failed };
};

// --- the OPFS as it is -----------------------------------------------------

async function rawDir(path, create = false) {
	let d = await navigator.storage.getDirectory();
	for (const n of path.split("/").filter(Boolean)) d = await d.getDirectoryHandle(n, { create });
	return d;
}

// Retries what a terminated worker's handles still hold for a moment.
async function retry(fn) {
	const deadline = performance.now() + 10000;
	for (;;) {
		try {
			return await fn();
		} catch (err) {
			if (!["NoModificationAllowedError", "InvalidStateError", "NotReadableError"].includes(err.name) || performance.now() > deadline) throw err;
			await sleep(5);
		}
	}
}

async function rawRead(path) {
	const i = path.lastIndexOf("/");
	const dir = await rawDir(path.slice(0, i));
	return retry(async () => {
		const f = await (await dir.getFileHandle(path.slice(i + 1))).getFile();
		return new Uint8Array(await f.arrayBuffer());
	});
}

async function rawWrite(path, bytes) {
	const i = path.lastIndexOf("/");
	const dir = await rawDir(path.slice(0, i), true);
	await retry(async () => {
		const w = await (await dir.getFileHandle(path.slice(i + 1), { create: true })).createWritable();
		await w.write(bytes);
		await w.close();
	});
}

async function rawRemove(path) {
	const i = path.lastIndexOf("/");
	try {
		const dir = await rawDir(path.slice(0, i));
		await retry(() => dir.removeEntry(path.slice(i + 1), { recursive: true }));
	} catch (err) {
		if (err.name !== "NotFoundError") out(`cleanup ${path}: ${err}`);
	}
}

// Every entry below path: "dir" for a directory, the bytes for a file.
async function rawTree(path) {
	const tree = new Map();
	async function walk(dir, prefix) {
		for await (const [name, h] of dir.entries()) {
			const p = prefix ? `${prefix}/${name}` : name;
			if (h.kind === "directory") {
				tree.set(p, "dir");
				await walk(h, p);
			} else {
				tree.set(p, await retry(async () => new Uint8Array(await (await h.getFile()).arrayBuffer())));
			}
		}
	}
	await walk(await rawDir(path), "");
	return tree;
}

const HEX = (b) => [...new Uint8Array(b)].map((x) => x.toString(16).padStart(2, "0")).join("");
const ALGOS = { sha256: "SHA-256", sha384: "SHA-384", sha512: "SHA-512" };
async function digestOf(bytes, algo = "sha256") {
	return `${algo}:${HEX(await crypto.subtle.digest(ALGOS[algo], bytes))}`;
}

// The record a record file holds, as opfs.md says: its last line ending in
// \n that is a valid record (here: our writers' plain JSON).
function lastRecord(bytes, valid) {
	const lines = dec.decode(bytes).split("\n");
	lines.pop(); // after the last \n
	for (let i = lines.length - 1; i >= 0; i--) {
		try {
			const v = JSON.parse(lines[i]);
			if (v && typeof v === "object" && valid(v)) return v;
		} catch {}
	}
	return null;
}
const validBlob = (v) => Number.isInteger(v.size) && v.size >= 0 && /^[0-9a-f]{32}$/.test(v.data);
const validRef = (v) => typeof v.added === "string" && !Number.isNaN(Date.parse(v.added)) && Number.isInteger(v.size ?? 0) && (v.size ?? 0) >= 0;

// Checks the layout's invariant on a directory as it is: every finished blob
// record names a data file of that digest and size, and every finished marker
// has a finished blob record. Answers the digests with records, the data
// files no record names, and the markers ({seg, digest, finished}).
async function rawBlobs(path) {
	const tree = await rawTree(path);
	const blobs = [],
		named = new Set(),
		markers = [];
	for (const [p, v] of tree) {
		const m = /^blob\/(sha256|sha384|sha512)\/([0-9a-f]+)$/.exec(p);
		if (!m || v === "dir") continue;
		const b = lastRecord(v, validBlob);
		if (!b) continue;
		named.add(b.data);
		const data = tree.get(`data/${b.data}`);
		assert(data && data !== "dir", `${p} names data/${b.data}, which is not there`);
		const d = await digestOf(data, m[1]);
		assert(d === `${m[1]}:${m[2]}` && data.length === b.size, `${p} names ${b.data}: ${data.length} bytes of ${d}, record says ${b.size}`);
		blobs.push(`${m[1]}:${m[2]}`);
	}
	for (const [p, v] of tree) {
		const m = /^refs\/([^/]+)\/(sha256|sha384|sha512)\/([0-9a-f]+)$/.exec(p);
		if (!m || v === "dir") continue;
		const finished = lastRecord(v, validRef) !== null;
		const digest = `${m[2]}:${m[3]}`;
		markers.push({ seg: m[1], digest, finished });
		if (finished) assert(blobs.includes(digest), `the marker ${p} holds a record, and the blob ${digest} has none`);
	}
	const loose = [...tree.keys()].filter((p) => p.startsWith("data/")).map((p) => p.slice(5)).filter((n) => !named.has(n));
	return { blobs: blobs.sort(), loose, markers, tree };
}

// Opens, retrying the moment a terminated holder takes to release LOCK.
async function reopen(w, dir) {
	const deadline = performance.now() + 10000;
	for (;;) {
		const r = await w.cmd("open", { dir });
		if (r === true) return;
		if (r.error !== "InUse" || performance.now() > deadline) throw new Error(`reopen ${w.kind}: ${r.error}: ${r.message}`);
		await sleep(5);
	}
}

// --- the contract ------------------------------------------------------------

for (const name of [
	"store",
	"stat",
	"namespace_isolation",
	"link",
	"pool_link",
	"walk",
	"namespaces",
	"enumeration_cancellation",
	"added",
	"reclaim_refuses_no_grace",
]) {
	test(`kit/${name}`, async () => {
		await rust().ok("kit", { name, prefix: tempDir() });
	});
}

test("capabilities", async () => {
	const r = rust();
	await r.ok("open", { dir: tempDir() });
	eq(await r.ok("capabilities"), { linker: true, poolLinker: true, walker: true, presigner: false, uploadPresigner: false, namespacer: true, reclaimer: true }, "capabilities");
});

// Outside a dedicated worker there are no synchronous access handles: the
// store says so instead of failing somewhere inside.
test("main thread refused", async () => {
	const m = await import("/rust/opfs_harness.js");
	await m.default({ module_or_path: "/rust/opfs_harness_bg.wasm" });
	const r = await m.op({ op: "open", dir: tempDir() });
	assert(r.error === "Other" && /only in a dedicated worker/.test(r.message), "open on the main thread:", r);
});

// --- Go's own OPFS tests, ported ----------------------------------------------

// Go's TestOpfsReadersShare: readers of one blob share one access handle.
test("readers share", async () => {
	const r = rust();
	await r.ok("open", { dir: tempDir() });
	const content = enc.encode("0123456789".repeat(1000));
	const m = await r.ok("add", { store: "a", data: content });
	const ids = [];
	for (let i = 0; i < 3; i++) ids.push(await r.ok("openReader", { store: "a", digest: m.digest }));
	for (let i = 0; i < 3; i++) {
		const got = await r.ok("readerRead", { id: ids[i], offset: i * 11, length: 5 });
		eq(dec.decode(got), dec.decode(content.slice(i * 11, i * 11 + 5)), `reader ${i}`);
	}
	await r.ok("readerClose", { id: ids[0] });
	await r.ok("readerClose", { id: ids[1] });
	const rest = await r.ok("readerRead", { id: ids[2], length: content.length });
	eq(rest.length, content.length - 27, "the last reader's rest");
	await r.ok("readerClose", { id: ids[2] });
	eq((await r.ok("read", { store: "a", digest: m.digest })).data.length, content.length, "reopened");
});

async function usage() {
	return (await navigator.storage.estimate()).usage;
}

// Go's TestOpfsEraseGivesSpaceBack: the last erase removes the bytes at once,
// or when the last reader closes.
test("erase gives space back", async () => {
	const size = 16 << 20;
	const dir = tempDir();
	const r = rust();
	await r.ok("open", { dir });
	const empty = await usage();
	const m = await r.ok("add", { store: "a", gen: { size } });
	await r.ok("link", { store: "b", from: "a", digest: m.digest });
	const added = await usage();
	await r.ok("erase", { store: "a", digest: m.digest });
	let s = await rawBlobs(dir);
	eq([s.blobs.length, s.loose.length], [1, 0], "with a reference left: blobs, loose");
	const id = await r.ok("openReader", { store: "b", digest: m.digest });
	await r.ok("erase", { store: "b", digest: m.digest });
	eq((await r.cmd("stat", { store: "b", digest: m.digest })).error, "NotExist", "stat after the last erase");
	let got = 0;
	for (;;) {
		const b = await r.ok("readerRead", { id, length: 1 << 20 });
		if (b.length === 0) break;
		got += b.length;
	}
	eq(got, size, "the open reader still reads the whole blob");
	s = await rawBlobs(dir);
	eq([s.blobs.length, s.loose.length], [0, 1], "while a reader is open: blobs, loose");
	await r.ok("readerClose", { id });
	// The last reader removes the file a moment after it is dropped.
	for (let i = 0; i < 200 && (await rawBlobs(dir)).loose.length; i++) await sleep(5);
	s = await rawBlobs(dir);
	eq([s.blobs.length, s.loose.length], [0, 0], "after the last erase: blobs, loose");
	const erased = await usage();
	out(`    navigator.storage.estimate usage: empty ${empty}, with a 16 MiB blob ${added}, after the last erase ${erased}`);
	assert(added - empty >= size, `usage grew ${added - empty} for a blob of ${size}`);
	assert(added - erased >= size, `usage fell ${added - erased} after erasing a blob of ${size}`);
});

// Go's TestOpfsLabelCutShort, read by both.
test("label cut short", async () => {
	const dir = tempDir();
	const r = rust();
	await r.ok("open", { dir });
	const m = await r.ok("add", { store: "a", data: enc.encode("content"), labels: { Version: ["1"] } });
	await r.ok("close");
	const path = `${dir}/refs/a/sha256/${m.digest.slice(7)}`;
	const content = await rawRead(path);
	await rawWrite(path, new Uint8Array([...content, ...enc.encode('{"added":"2026-01-02T03:04:05Z","size":7,"labels":{"Version":["2"]')]));
	await r.ok("open", { dir });
	eq((await r.ok("stat", { store: "a", digest: m.digest })).labels, { Version: ["1"] }, "labels after a cut-short label");
	await r.ok("label", { store: "a", digest: m.digest, labels: { Version: ["3"] } });
	eq((await r.ok("stat", { store: "a", digest: m.digest })).labels, { Version: ["3"] }, "labels after label");
	await r.ok("close");
	const lines = dec.decode(await rawRead(path)).replace(/\n$/, "").split("\n");
	assert(lines.length === 2 && lines[1].includes('"3"'), "marker after label:", lines);
	const g = go();
	await g.ok("open", { dir });
	eq((await g.ok("stat", { store: "a", digest: m.digest })).labels, { Version: ["3"] }, "Go's labels");
});

// A directory where a record file should be reads as absent (opfs.md), in Go
// since flob#66 as in the port: at a marker, and at a blob record a marker
// names. Each answers alike, erases without failing, sweeps the marker whose
// blob has no record, and leaves both directories where they are.
test("directory at a record", async () => {
	const answers = {};
	for (const kind of ["go", "rust"]) {
		const dir = tempDir();
		const w = worker(kind);
		await w.ok("open", { dir });
		const m = await w.ok("add", { store: "b", data: enc.encode("content") });
		const n = await w.ok("add", { store: "c", data: enc.encode("other") });
		await w.ok("add", { store: "a", data: enc.encode("a's own") });
		await w.ok("close");
		const marker = `${dir}/refs/a/sha256/${m.digest.slice(7)}`;
		await rawWrite(`${marker}/x`, enc.encode("x"));
		const record = `${dir}/blob/sha256/${n.digest.slice(7)}`;
		await rawRemove(record);
		await rawWrite(`${record}/x`, enc.encode("x"));
		await w.ok("open", { dir });
		const got = [];
		for (const [store, digest] of [["a", m.digest], ["c", n.digest]]) {
			got.push(await w.cmd("stat", { store, digest }));
			got.push(await w.cmd("read", { store, digest }));
			got.push(await w.cmd("label", { store, digest, labels: { K: ["v"] } }));
			got.push(await w.cmd("erase", { store, digest }));
		}
		got.push(await w.cmd("stat", { store: "b", digest: m.digest }));
		got.push(await w.cmd("reclaim", {}));
		await w.ok("close");
		answers[kind] = stripAdded(stripMessage(got));
		for (const p of [marker, record]) await rawDir(p);
		out(`    ${kind}: ${JSON.stringify(answers[kind])}`);
	}
	eq(answers.rust, answers.go, "the answers");
	for (const a of answers.go.slice(0, 8).filter((_, i) => i % 4 !== 3)) assert(a.error, "not absent:", a);
});

// A marker grows by one line per label, and the last line is the record.
test("label appends", async () => {
	const dir = tempDir();
	const r = rust();
	await r.ok("open", { dir });
	const m = await r.ok("add", { store: "a", data: enc.encode("content"), labels: { V: ["1"] } });
	for (const v of ["2", "3", "4"]) {
		await r.ok("label", { store: "a", digest: m.digest, labels: { V: [v] } });
		eq((await r.ok("stat", { store: "a", digest: m.digest })).labels, { V: [v] }, `labels after label ${v}`);
	}
	await r.ok("close");
	const lines = dec.decode(await rawRead(`${dir}/refs/a/sha256/${m.digest.slice(7)}`)).replace(/\n$/, "").split("\n");
	eq(lines.map((l) => JSON.parse(l).labels.V[0]), ["1", "2", "3", "4"], "the marker's lines");
});

// Go's TestOpfsReclaim: a reclaim takes what a terminated add left and skips
// what this opener's add is writing.
test("reclaim in flight", async () => {
	const dir = tempDir();
	const r = rust();
	await r.ok("open", { dir });
	await r.ok("add", { store: "a", data: enc.encode("kept") });
	await rawWrite(`${dir}/data/${"ab".repeat(16)}`, enc.encode("left by a terminated Add"));
	await r.ok("hook", { point: "data", mode: "pause" });
	const adding = r.ok("add", { store: "a", data: enc.encode("in flight") });
	await r.event((e) => e.type === "point");
	eq(await r.ok("reclaim", { graceMs: 60000 }), 1, "reclaim");
	await r.ok("release");
	await r.ok("hook", {});
	await adding;
	const s = await rawBlobs(dir);
	eq([s.blobs.length, s.loose.length], [2, 0], "blobs, loose");
	eq(await r.ok("reclaim", { graceMs: 60000 }), 0, "the second reclaim");
});

// Go's TestOpfsSecondOpener, across workers and implementations: whoever
// holds LOCK, any other opener is refused until it lets go.
test("second opener", async () => {
	const dir = tempDir();
	const a = rust(),
		b = rust(),
		g = go();
	await a.ok("open", { dir });
	const m = await a.ok("add", { store: "a", data: enc.encode("content") });
	eq((await a.cmd("open", { dir, slot: "again" })).error, "InUse", "a second opener in this worker");
	eq((await b.cmd("open", { dir })).error, "InUse", "a second opener in another worker");
	eq((await g.cmd("open", { dir })).error, "InUse", "Go, while Rust holds it");
	await a.ok("close", { keep: true });
	eq((await a.cmd("stat", { store: "a", digest: m.digest })).error, "Closed", "stat after close");
	await g.ok("open", { dir });
	eq((await a.cmd("open", { dir, slot: "again" })).error, "InUse", "Rust, while Go holds it");
	eq((await b.cmd("open", { dir })).error, "InUse", "Rust in another worker, while Go holds it");
	await g.ok("close");
	await b.ok("open", { dir });
	await b.ok("stat", { store: "a", digest: m.digest });
	// Dropping the pool, not only closing it, lets go.
	await b.ok("drop");
	await a.ok("open", { dir, slot: "again" });
});

// Closing ends the readers too.
test("closed", async () => {
	const r = rust();
	await r.ok("open", { dir: tempDir() });
	const m = await r.ok("add", { store: "a", data: enc.encode("content") });
	const id = await r.ok("openReader", { store: "a", digest: m.digest });
	eq(dec.decode(await r.ok("readerRead", { id, length: 3 })), "con", "a read before close");
	await r.ok("close", { keep: true });
	eq((await r.cmd("readerRead", { id, length: 3 })).error, "Io", "a read after close");
	eq((await r.cmd("add", { store: "a", data: enc.encode("more") })).error, "Closed", "an add after close");
	await r.ok("readerClose", { id });
});

// Open refuses a data file whose length is not the recorded size; both
// implementations, on the same directory.
test("wrong length", async () => {
	for (const change of ["longer", "shorter"]) {
		const dir = tempDir();
		const r = rust();
		await r.ok("open", { dir });
		const m = await r.ok("add", { store: "a", data: enc.encode("content"), labels: { K: ["v"] } });
		await r.ok("close");
		const rec = lastRecord(await rawRead(`${dir}/blob/sha256/${m.digest.slice(7)}`), validBlob);
		const data = enc.encode(change === "longer" ? "content!" : "conten");
		await rawWrite(`${dir}/data/${rec.data}`, data);
		for (const w of [r, go()]) {
			await w.ok("open", { dir });
			const got = await w.cmd("read", { store: "a", digest: m.digest });
			assert(got.error === "Other" && /8 bytes|6 bytes/.test(got.message) && /record says 7/.test(got.message), `${change}, ${w.kind}:`, got);
			eq((await w.ok("stat", { store: "a", digest: m.digest })).size, 7, `${change}, ${w.kind}: stat`);
			await w.ok("close");
		}
	}
});

// --- the same operations, byte for byte -------------------------------------

const TRICKY_IDS = ["", "..", "a/b", "\0", "한글", "~", "a b", " ", "%2F", ".", "simple", "trailing.", "CON", "~YQ", "/"];
const TRICKY_VALUE = 'v"\\\b\f\n\r\t\x01\x1f\x7f<>&\u2028\u2029é한😀/';

async function layoutOps() {
	const ops = [];
	const D = (s, algo) => digestOf(enc.encode(s), algo);
	for (const id of TRICKY_IDS) {
		ops.push({ op: "add", store: id, data: enc.encode(`blob of ${id}`), labels: { Name: [id], [`Tricky"Key\n${id}`]: [TRICKY_VALUE, ""], empty: [], "": ["blank key"] } });
	}
	ops.push({ op: "add", store: "simple", data: enc.encode("shared") });
	ops.push({ op: "add", store: "..", data: enc.encode("shared"), labels: { B: ["2"] } });
	ops.push({ op: "add", store: "simple", data: enc.encode("shared") });
	ops.push({ op: "add", store: "a/b", digest: await D("x384", "sha384"), data: enc.encode("x384") });
	ops.push({ op: "add", store: "a/b", digest: await D("x512", "sha512"), data: enc.encode("x512"), labels: { Z: ["z"] } });
	ops.push({ op: "add", store: "a/b", digest: await D("x512", "sha512"), data: enc.encode("x512") });
	ops.push({ op: "add", store: "a/b", digest: await D("other"), data: enc.encode("not other") });
	ops.push({ op: "add", store: "~", data: new Uint8Array(0) });
	ops.push({ op: "add", store: "big", gen: { size: 3 << 20 } });
	const shared = await D("shared");
	ops.push({ op: "label", store: "simple", digest: shared, labels: { V: ["2"] } });
	ops.push({ op: "label", store: "simple", digest: shared, labels: { V: ["3"], W: ["x", "y"] } });
	ops.push({ op: "label", store: "..", digest: shared, labels: {} });
	ops.push({ op: "label", store: "nobody", digest: shared, labels: { V: ["1"] } });
	ops.push({ op: "link", store: "한글", from: "simple", digest: shared });
	ops.push({ op: "link", store: "한글", from: "simple", digest: shared });
	ops.push({ op: "link", store: "x", from: "nobody", digest: shared });
	ops.push({ op: "linkPool", store: "\0", digest: shared, labels: { P: ["1"] } });
	ops.push({ op: "linkPool", store: "a b", digest: shared, size: 99 });
	ops.push({ op: "linkPool", store: "x", digest: await D("nothing") });
	ops.push({ op: "erase", store: "..", digest: shared });
	ops.push({ op: "erase", store: ".", digest: await D("blob of .") });
	ops.push({ op: "erase", store: "nobody", digest: shared });
	ops.push({ op: "add", store: ".", data: enc.encode("blob of ."), labels: { Again: ["yes"] } });
	ops.push({ op: "erase", store: "trailing.", digest: await D("blob of trailing.") });
	for (const id of ["simple", "한글", "\0", "a/b", "~", ".."]) ops.push({ op: "walk", store: id });
	ops.push({ op: "stat", store: "a/b", digest: await D("x512", "sha512") });
	ops.push({ op: "read", store: "big", digest: (await digestOfGen(3 << 20)), offset: 1000, length: 10 });
	ops.push({ op: "namespaces" });
	ops.push({ op: "reclaim", graceMs: 1000 });
	ops.push({ op: "reclaim", graceMs: 0 });
	return ops;
}

// The bytes of the generator both sides share, and their digest.
function genAt(n, off = 0) {
	const p = new Uint8Array(n);
	const M = (1n << 64n) - 1n;
	for (let i = 0; i < n; i++) {
		const o = BigInt(off + i);
		let x = (o / 8n + 0x9e3779b97f4a7c15n) & M;
		x = ((x ^ (x >> 30n)) * 0xbf58476d1ce4e5b9n) & M;
		x = ((x ^ (x >> 27n)) * 0x94d049bb133111ebn) & M;
		x ^= x >> 31n;
		p[i] = Number((x >> (8n * (o % 8n))) & 255n);
	}
	return p;
}
const genDigests = new Map();
async function digestOfGen(size) {
	if (!genDigests.has(size)) {
		// Hashed whole: fine for the few MiB these tests generate here.
		const chunk = 1 << 20;
		const parts = [];
		for (let off = 0; off < size; off += chunk) parts.push(genAt(Math.min(chunk, size - off), off));
		genDigests.set(size, await digestOf(await new Blob(parts).arrayBuffer()));
	}
	return genDigests.get(size);
}

// An answer with its keys in order (Go's maps have none).
function canon(v) {
	if (Array.isArray(v)) return v.map(canon);
	if (v instanceof Uint8Array) return HEX(v);
	if (v && typeof v === "object") {
		const o = {};
		for (const k of Object.keys(v).sort()) o[k] = canon(v[k]);
		return o;
	}
	return v;
}

// What an answer says, without when it was added.
function stripAdded(v) {
	if (Array.isArray(v)) return v.map(stripAdded);
	if (v instanceof Uint8Array) return HEX(v);
	if (v && typeof v === "object") {
		const o = {};
		for (const k of Object.keys(v).sort()) if (k !== "added" && k !== "message") o[k] = stripAdded(v[k]);
		return o;
	}
	return v;
}

// The tree, with each data file named by the digest whose record names it and
// each marker's added masked; the added times are checked for their form.
async function canonicalTree(dir) {
	const s = await rawBlobs(dir);
	eq(s.loose, [], `${dir}: data no record names`);
	const names = new Map();
	for (const [p, v] of s.tree) {
		const m = /^blob\/[^/]+\/[0-9a-f]+$/.exec(p);
		if (m && v !== "dir") names.set(lastRecord(v, validBlob).data, p);
	}
	const out = {};
	for (const [p, v] of s.tree) {
		if (v === "dir") {
			out[p] = "dir";
		} else if (p.startsWith("data/")) {
			out[`data/<${names.get(p.slice(5))}>`] = HEX(await crypto.subtle.digest("SHA-256", v));
		} else {
			let text = dec.decode(v);
			if (p.startsWith("blob/")) text = text.replace(/"data":"[0-9a-f]{32}"/, `"data":"<data>"`);
			if (p.startsWith("refs/")) {
				for (const [, t] of text.matchAll(/"added":"([^"]*)"/g)) {
					assert(/^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d{1,3})?Z$/.test(t) && !/\.\d*0Z$/.test(t), `${p}: added ${t}`);
				}
				text = text.replace(/"added":"[^"]*"/g, `"added":"*"`);
			}
			out[p] = text;
		}
	}
	return out;
}

test("layout", async () => {
	const ops = await layoutOps();
	const trees = {},
		answers = {};
	for (const kind of ["go", "rust"]) {
		const dir = tempDir();
		const w = worker(kind);
		await w.ok("open", { dir });
		answers[kind] = [];
		for (const op of ops) answers[kind].push(stripAdded(await w.cmd(op.op, op)));
		await w.ok("close");
		trees[kind] = await canonicalTree(dir);
	}
	for (let i = 0; i < ops.length; i++) eq(answers.rust[i], answers.go[i], `answer ${i} (${ops[i].op} ${JSON.stringify(ops[i].store)})`);
	const paths = [...new Set([...Object.keys(trees.go), ...Object.keys(trees.rust)])].sort();
	let files = 0;
	for (const p of paths) {
		eq(trees.rust[p], trees.go[p], `the file ${p}`);
		if (trees.go[p] !== "dir") files++;
	}
	out(`    ${ops.length} operations answered alike; ${paths.length} entries, ${files} files, alike`);
	// The segments of the tricky IDs, as both wrote them.
	const segs = paths.filter((p) => /^refs\/[^/]+$/.test(p)).map((p) => p.slice(5));
	out(`    segments: ${segs.map((s) => JSON.stringify(s)).join(" ")}`);
});

// --- one directory, each implementation reading and changing the other's ----

async function snapshot(w, entries) {
	const s = [];
	for (const [store, digest] of entries) {
		const st = await w.cmd("stat", { store, digest });
		const rd = await w.cmd("read", { store, digest });
		s.push(canon({ store, digest, stat: st, read: rd.error ? rd.error : await digestOf(rd.data, digest.split(":")[0]) }));
	}
	return s;
}

async function cross(writer, reader) {
	const dir = tempDir();
	const a = worker(writer),
		b = worker(reader);
	const D = (s, algo) => digestOf(enc.encode(s), algo);
	await a.ok("open", { dir });
	const entries = [];
	for (const id of TRICKY_IDS) {
		const m = await a.ok("add", { store: id, data: enc.encode(`blob of ${id}`), labels: { Name: [id], T: [TRICKY_VALUE] } });
		entries.push([id, m.digest]);
	}
	const shared = (await a.ok("add", { store: "s1", data: enc.encode("shared") })).digest;
	await a.ok("add", { store: "s2", data: enc.encode("shared"), labels: { S: ["2"] } });
	await a.ok("label", { store: "s1", digest: shared, labels: { L: ["1"] } });
	await a.ok("label", { store: "s1", digest: shared, labels: { L: ["2"] } });
	await a.ok("link", { store: "linked", from: "s1", digest: shared });
	const big = (await a.ok("add", { store: "big", gen: { size: 3 << 20 } })).digest;
	const d384 = (await a.ok("add", { store: "s1", digest: await D("x384", "sha384"), data: enc.encode("x384") })).digest;
	entries.push(["s1", shared], ["s2", shared], ["linked", shared], ["big", big], ["s1", d384]);
	const before = await snapshot(a, entries);
	await a.ok("close");

	// The reader sees what the writer saw, added times included.
	await b.ok("open", { dir });
	eq(await snapshot(b, entries), before, `${reader} reading what ${writer} wrote`);
	eq(await b.ok("namespaces"), await (async () => {
		const ids = [...new Set([...TRICKY_IDS, "s1", "s2", "linked", "big"])];
		return ids.sort((x, y) => (x < y ? -1 : x > y ? 1 : 0));
	})(), "namespaces");
	// And changes it.
	await b.ok("label", { store: "s1", digest: shared, labels: { L: ["3"] } });
	await b.ok("erase", { store: "s2", digest: shared });
	await b.ok("erase", { store: "simple", digest: entries[TRICKY_IDS.indexOf("simple")][1] });
	await b.ok("erase", { store: "big", digest: big });
	await b.ok("link", { store: "linked2", from: "linked", digest: shared });
	await b.ok("linkPool", { store: "pooled", digest: d384, labels: { P: ["1"] } });
	eq(await b.ok("reclaim", { graceMs: 1000 }), 0, `${reader}'s reclaim of ${writer}'s directory`);
	const added = (await b.ok("add", { store: "s1", data: enc.encode(`added by ${reader}`) })).digest;
	const after = await snapshot(b, [...entries, ["linked2", shared], ["pooled", d384], ["s1", added]]);
	await b.ok("close");
	let s = await rawBlobs(dir);
	eq(s.loose, [], "data no record names after the reader's changes");
	assert(!s.blobs.includes(big), "the erased big blob is gone");

	// The writer sees what the reader left.
	await a.ok("open", { dir });
	eq(await snapshot(a, [...entries, ["linked2", shared], ["pooled", d384], ["s1", added]]), after, `${writer} reading what ${reader} changed`);
	eq((await a.cmd("stat", { store: "s2", digest: shared })).error, "NotExist", "the erased reference");
	eq(canon((await a.ok("stat", { store: "s1", digest: shared })).labels), { L: ["3"] }, "the reader's labels");
	eq(await a.ok("reclaim", { graceMs: 1000 }), 0, `${writer}'s reclaim`);
	await a.ok("close");
	s = await rawBlobs(dir);
	eq(s.loose, [], "data no record names at the end");
	out(`    ${entries.length + 3} references read alike both ways`);
}

test("cross/go-writes-rust-reads", () => cross("go", "rust"));
test("cross/rust-writes-go-reads", () => cross("rust", "go"));

// Record files written by hand -- a third implementation, or damage -- read
// alike: each store opens its own copy (which sweeps it), stats and reads
// every case, and the two answer the same and leave the same files.
const A = '"added":"2026-01-02T03:04:05Z"';
const MARKERS = [
	`{${A},"size":7}\n`,
	`{${A},"size":7,"labels":{"K":["v"]}}\n`,
	`{${A},"size":7}\n{"added":"2026-01-02T03:04:06Z","size":7,"labels":{"K":["2"]}}\n`,
	`{${A},"size":7}\n{"added":"2026-01-02T03:04:06Z","size":7,"labels":{"K":["2"]}`,
	`{${A},"size":7}\ngarbage\n`,
	`{"ADDED":"2026-01-02T03:04:05Z","SIZE":7,"LABELS":{"k":["v"]}}\n`,
	`{"added":"2026-01-02T03:04:05Z","\u017fize":7}\n`,
	`{"added":"2026-01-02T03:04:05Z","s_ize":7}\n`,
	`{${A},"size":7,"size":8}\n`,
	`{${A},"size":7,"Size":null}\n`,
	`{${A},"size":7.0}\n`,
	`{${A},"size":7e0}\n`,
	`{${A},"size":-7}\n`,
	`{${A},"size":"7"}\n`,
	`{${A},"size":07}\n`,
	`{${A},"size":9223372036854775807}\n`,
	`{${A},"size":9223372036854775808}\n`,
	`{${A},"size":7,}\n`,
	` { ${A} , "size" : 7 } \n`,
	`{${A},"size":7}\r\n`,
	`{${A},"size":7,"labels":null}\n`,
	`{${A},"size":7,"labels":{"K":null}}\n`,
	`{${A},"size":7,"labels":{"K":["a",null]}}\n`,
	`{${A},"size":7,"labels":{"K":"a"}}\n`,
	`{${A},"size":7,"labels":[]}\n`,
	`{${A},"size":7,"labels":{"K":["a"],"K":["b"]}}\n`,
	`{${A},"size":7,"labels":{"K":["\\u00e9\\ud83d\\ude00\\ud800x\\/\\b"]}}\n`,
	`{${A},"size":7,"labels":{"K":["tab\there"]}}\n`,
	`{${A},"size":7,"x":{"y":[1,2.5e-3,true,false,{"z":null}]}}\n`,
	`{${A},"size":7,"x":[}\n`,
	`null\n`,
	`[]\n`,
	`{}\n`,
	`\n`,
	``,
	`{${A},"size":7}`,
	`{"added":null,"size":7}\n`,
	`{${A},"size":7}\n{"added":"bad","size":7,"labels":{"K":["leak"]}}\n`,
	`{"added":7,"size":7}\n`,
	...[
		"2026-01-02T03:04:05.123456789Z",
		"2026-01-02T03:04:05.1234567891Z",
		"2026-01-02T03:04:05.000Z",
		"2026-01-02T03:04:05,5Z",
		"2026-01-02T03:04:05.Z",
		"2026-01-02T3:04:05Z",
		"2026-01-02T03:04:05+09:00",
		"2026-01-02T03:04:05-00:30",
		"2026-01-02T03:04:05+24:00",
		"2026-01-02T03:04:05+23:60",
		"2026-01-02T03:04:05+25:00",
		"2026-01-02T03:04:05+0900",
		"2026-01-02T24:00:00Z",
		"2026-01-02T03:04:60Z",
		"2023-02-29T03:04:05Z",
		"2024-02-29T03:04:05Z",
		"2026-01-02t03:04:05Z",
		"2026-01-02T03:04:05z",
		"2026-01-02T03:04:05",
		"2026-1-02T03:04:05Z",
		"0001-01-01T00:00:00Z",
		"1970-01-01T00:00:00Z",
		"1969-12-31T23:59:59.5Z",
		"9999-12-31T23:59:59.999999999Z",
		" 2026-01-02T03:04:05Z",
	].map((t) => `{"added":"${t}","size":7}\n`),
];
// Bytes that are not UTF-8, written as such.
const RAW_MARKERS = [new Uint8Array([...enc.encode(`{${A},"size":7,"labels":{"K":["a`), 0xe2, 0x82, 0x62, 0xff, 0x63, 0xed, 0xa0, 0x80, ...enc.encode(`"]}}\n`)])];

test("records read alike", async () => {
	const content = enc.encode("content");
	const d = await digestOf(content);
	const name = "0123456789abcdef0123456789abcdef";
	const cases = [...MARKERS.map((m) => enc.encode(m)), ...RAW_MARKERS];
	// Blob records written by hand, each for a blob of its own.
	const blobCases = [
		(n) => `{"size":7,"data":"${n}"}\n`,
		(n) => `{"SIZE":7,"DATA":"${n}"}\n`,
		(n) => `{"size":7,"data":"${n.toUpperCase()}"}\n`,
		(n) => `{"size":7,"data":"${n}"}\n{"size":8,"data":"${n}"`,
		(n) => `{"size":8,"data":"${n}"}\n`,
		(n) => `{"size":7,"data":"${n.slice(1)}"}\n`,
		(n) => `{"data":"${n}"}\n`,
		(n) => `{"size":7}\n`,
	];
	const answers = {},
		trees = {};
	for (const kind of ["go", "rust"]) {
		const dir = tempDir();
		await rawWrite(`${dir}/data/${name}`, content);
		await rawWrite(`${dir}/blob/sha256/${d.slice(7)}`, enc.encode(`{"size":7,"data":"${name}"}\n`));
		for (let i = 0; i < cases.length; i++) await rawWrite(`${dir}/refs/c${i}/sha256/${d.slice(7)}`, cases[i]);
		const blobDigests = [];
		for (let i = 0; i < blobCases.length; i++) {
			const c = enc.encode(`blob-${String(i).padStart(2, "0")}`);
			const bd = await digestOf(c);
			const n = `${i.toString(16).padStart(2, "0")}`.repeat(16);
			blobDigests.push(bd);
			await rawWrite(`${dir}/data/${n}`, c);
			await rawWrite(`${dir}/blob/sha256/${bd.slice(7)}`, enc.encode(blobCases[i](n)));
			await rawWrite(`${dir}/refs/b${i}/sha256/${bd.slice(7)}`, enc.encode(`{${A},"size":7}\n`));
		}
		const w = worker(kind);
		await w.ok("open", { dir });
		answers[kind] = [];
		for (let i = 0; i < cases.length; i++) {
			const st = await w.cmd("stat", { store: `c${i}`, digest: d });
			answers[kind].push(st);
		}
		for (let i = 0; i < blobCases.length; i++) {
			const st = await w.cmd("stat", { store: `b${i}`, digest: blobDigests[i] });
			const rd = await w.cmd("read", { store: `b${i}`, digest: blobDigests[i] });
			answers[kind].push({ st, rd: rd.error ? rd.error : HEX(rd.data) });
		}
		answers[kind].push(await w.cmd("namespaces"));
		await w.ok("close");
		const tree = await rawTree(dir);
		trees[kind] = [...tree.keys()].sort().map((p) => (tree.get(p) === "dir" ? p : `${p} ${HEX(tree.get(p))}`));
	}
	const differ = [];
	for (let i = 0; i < answers.go.length; i++) {
		if (JSON.stringify(stripMessage(answers.rust[i])) !== JSON.stringify(stripMessage(answers.go[i]))) {
			differ.push(`case ${i} ${i < cases.length ? JSON.stringify(dec.decode(cases[i])) : "(blob)"}:\n      go   ${JSON.stringify(answers.go[i])}\n      rust ${JSON.stringify(answers.rust[i])}`);
		}
	}
	// Known: on wasm32 the port's clock (web-time's SystemTime) has no time
	// before 1970, so such an added time is unknown there.
	const known = (s) => s.includes("1969-12-31");
	const unexpected = differ.filter((s) => !known(s));
	for (const s of differ) out(`    ${known(s) ? "known difference" : "DIFFERS"}: ${s}`);
	assert(unexpected.length === 0, `${unexpected.length} cases differ`);
	eq(trees.rust, trees.go, "the files each left");
	out(`    ${cases.length} markers and ${blobCases.length} blob records: ${differ.length} known differences, the rest read alike`);
});

function stripMessage(v) {
	if (Array.isArray(v)) return v.map(stripMessage);
	if (v && typeof v === "object") {
		const o = {};
		for (const k of Object.keys(v).sort()) if (k !== "message") o[k] = stripMessage(v[k]);
		return o;
	}
	return v;
}

// --- terminated in the middle -----------------------------------------------

const KILL_SIZE = 64 << 20;
const FIRST = enc.encode("the first blob, added whole");

// What a reopened directory must be: the first blob whole with its labels,
// `gone` absent from the store and the pool, nothing else left, and `gone`
// addable again.
async function checkReopened(w, dir, first, gone, add) {
	await reopen(w, dir);
	const r = await w.ok("read", { store: "a", digest: first });
	eq(dec.decode(r.data), dec.decode(FIRST), "the first blob");
	eq((await w.ok("stat", { store: "a", digest: first })).labels, { Name: ["first"] }, "the first blob's labels");
	eq((await w.cmd("stat", { store: "a", digest: gone })).error, "NotExist", "the interrupted blob");
	eq((await w.cmd("linkPool", { store: "a", digest: gone })).error, "NotExist", "the interrupted blob in the pool");
	await w.ok("close");
	const s = await rawBlobs(dir);
	eq(s.blobs, [first], "records after reopening");
	eq(s.loose, [], "data no record names after reopening");
	eq(s.markers.filter((m) => !m.finished), [], "unfinished markers after reopening");
	await w.ok("open", { dir });
	await w.ok("add", { store: "a", ...add });
	await w.ok("close");
}

for (const reopener of ["rust", "go"]) {
	for (const point of ["mid", "data", "record"]) {
		test(`kill/add-${point}/reopen-${reopener}`, async () => {
			const dir = tempDir();
			const second = await digestOfGenLarge(KILL_SIZE);
			const w = rust();
			await w.ok("open", { dir });
			const first = (await w.ok("add", { store: "a", data: FIRST, labels: { Name: ["first"] } })).digest;
			let adding;
			if (point === "mid") {
				// As a cache's fill adds: the digest known before.
				adding = w.cmd("add", { store: "a", digest: second, gen: { size: KILL_SIZE, progress: true, slowAfter: 8 << 20, delayMs: 20 } });
				await w.event((e) => e.type === "progress" && e.mib >= 8);
			} else {
				await w.ok("hook", { point });
				adding = w.cmd("add", { store: "a", gen: { size: KILL_SIZE } });
				await w.event((e) => e.type === "point");
			}
			w.kill();
			adding.catch(() => {});
			const s = await rawBlobs(dir);
			out(`    left: records ${s.blobs.length}, data no record names ${s.loose.length}, markers ${JSON.stringify(s.markers.map((m) => m.finished))}`);
			const want = { mid: [1, 1], data: [1, 1], record: [2, 0] }[point];
			eq([s.blobs.length, s.loose.length], want, "records, loose data");
			assert(s.markers.every((m) => m.digest === first), "only the first blob has a marker", s.markers);
			if (point === "mid") {
				const written = (await rawRead(`${dir}/data/${s.loose[0]}`)).length;
				out(`    the interrupted add had written ${written} bytes of ${KILL_SIZE}`);
				assert(written < KILL_SIZE, `the add was not interrupted: ${written} bytes`);
			}
			await checkReopened(worker(reopener), dir, first, second, { gen: { size: KILL_SIZE } });
		});
	}
	for (const point of ["erase", "unrecord"]) {
		test(`kill/erase-${point}/reopen-${reopener}`, async () => {
			const dir = tempDir();
			const w = rust();
			await w.ok("open", { dir });
			const first = (await w.ok("add", { store: "a", data: FIRST, labels: { Name: ["first"] } })).digest;
			const second = (await w.ok("add", { store: "a", data: enc.encode("the second blob") })).digest;
			await w.ok("hook", { point });
			const erasing = w.cmd("erase", { store: "a", digest: second });
			await w.event((e) => e.type === "point");
			w.kill();
			erasing.catch(() => {});
			const s = await rawBlobs(dir);
			out(`    left: records ${s.blobs.length}, data no record names ${s.loose.length}`);
			eq([s.blobs.length, s.loose.length], point === "erase" ? [2, 0] : [1, 1], "records, loose data");
			assert(s.markers.every((m) => m.digest === first), "only the first blob has a marker", s.markers);
			await checkReopened(worker(reopener), dir, first, second, { data: enc.encode("the second blob") });
		});
	}
	for (const point of ["sweep:markers", "sweep:records"]) {
		test(`kill/${point.replace(":", "-")}/reopen-${reopener}`, async () => {
			const dir = tempDir();
			const second = await digestOfGenLarge(1 << 20);
			let w = rust();
			await w.ok("open", { dir });
			const first = (await w.ok("add", { store: "a", data: FIRST, labels: { Name: ["first"] } })).digest;
			// Leftovers: a record no marker references and its data (an add
			// terminated after its record), an unfinished marker, loose data.
			await w.ok("hook", { point: "record" });
			w.cmd("add", { store: "a", gen: { size: 1 << 20 } }).catch(() => {});
			await w.event((e) => e.type === "point");
			w.kill();
			await rawWrite(`${dir}/refs/z/sha256/${second.slice(7)}`, enc.encode(`{${A},"size":7`));
			await rawWrite(`${dir}/data/${"cd".repeat(16)}`, enc.encode("loose"));
			// The opener's sweep, terminated after one of its steps.
			w = rust();
			await w.ok("hook", { point });
			const opening = w.cmd("open", { dir });
			await w.event((e) => e.type === "point");
			w.kill();
			opening.catch(() => {});
			const s = await rawBlobs(dir);
			out(`    left: records ${s.blobs.length}, data no record names ${s.loose.length}, unfinished markers ${s.markers.filter((m) => !m.finished).length}`);
			eq(s.markers.filter((m) => !m.finished), [], "unfinished markers after the first step");
			if (point === "sweep:records") eq([s.blobs.length, s.loose.length], [1, 1], "records, loose data after the second step");
			await checkReopened(worker(reopener), dir, first, second, { gen: { size: 1 << 20 } });
		});
	}
}

// Go's store terminated in the middle of an add, and Rust opening what it left.
test("kill/go-add-mid/reopen-rust", async () => {
	const dir = tempDir();
	const second = await digestOfGenLarge(KILL_SIZE);
	const g = go();
	await g.ok("open", { dir });
	const first = (await g.ok("add", { store: "a", data: FIRST, labels: { Name: ["first"] } })).digest;
	g.cmd("add", { store: "a", digest: second, gen: { size: KILL_SIZE, progress: true, slowAfter: 8 << 20, delayMs: 20 } }).catch(() => {});
	await g.event((e) => e.type === "progress" && e.mib >= 8);
	g.kill();
	const s = await rawBlobs(dir);
	eq([s.blobs.length, s.loose.length], [1, 1], "records, loose data Go left");
	await checkReopened(rust(), dir, first, second, { gen: { size: KILL_SIZE } });
});

// The digest of generated bytes too large to hash in one piece here: the
// Rust side hashes them (adding to a scratch directory) once.
const largeDigests = new Map();
async function digestOfGenLarge(size) {
	if (!largeDigests.has(size)) {
		const w = new W("rust");
		const dir = `flobtest/scratch-${size}`;
		try {
			await w.ok("open", { dir });
			largeDigests.set(size, (await w.ok("add", { store: "a", gen: { size } })).digest);
			await w.ok("close");
		} finally {
			w.kill();
			await rawRemove(dir);
		}
	}
	return largeDigests.get(size);
}

// --- large -------------------------------------------------------------------

test("large", async () => {
	const size = 64 << 20;
	const dir = tempDir();
	const r = rust();
	await r.ok("open", { dir });
	const empty = await usage();
	const m = await r.ok("large", { store: "a", size });
	const mib = (n) => (n / (1 << 20)).toFixed(1);
	out(`    64 MiB added, ${m.ranges} ranges and the whole read back: wasm memory ${mib(m.memBefore)} -> ${mib(m.memAfter)} MiB`);
	assert(m.memAfter - m.memBefore <= 16 << 20, `wasm memory grew ${m.memAfter - m.memBefore} bytes for a blob of ${size}`);
	const added = await usage();
	await r.ok("erase", { store: "a", digest: m.digest });
	eq(await r.ok("reclaim", { graceMs: 1000 }), 0, "reclaim after the last erase");
	const erased = await usage();
	out(`    navigator.storage.estimate usage: empty ${empty}, with the blob ${added}, after erase and reclaim ${erased}`);
	assert(added - empty >= size && added - erased >= size, "the space is given back");
});
