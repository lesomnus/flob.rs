// Runs the OPFS tests of page.js in headless Chromium: the Rust store
// (examples/opfs_harness.rs, built by wasm-bindgen --target web) and Go flob's
// store (tests/go/opfs, built for js/wasm) each in dedicated workers of one
// page, on one origin's Origin Private File System. Prints what the tests
// print and exits 0 when all passed.
//
//	node tests/opfs/run.mjs <wasm-bindgen out dir> <go.wasm>
//
// FLOB_OPFS_RUN is a regular expression the test names must match.
// wasm_exec.js is the Go toolchain's own ($GOROOT, or `go env GOROOT`). The
// browser is the Chromium of the pinned playwright-core, or FLOB_CHROMIUM.
// Each run has a profile of its own on disk, removed afterwards, so the OPFS
// is a real directory and starts empty.
import { execFileSync } from "node:child_process";
import { existsSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { chromium } from "playwright-core";

const here = dirname(fileURLToPath(import.meta.url));
const [pkg, goWasm] = process.argv.slice(2);
if (!pkg || !goWasm) {
	console.error("usage: run.mjs <wasm-bindgen out dir> <go.wasm>");
	process.exit(2);
}

function wasmExec() {
	const goroot = process.env.GOROOT || execFileSync("go", ["env", "GOROOT"], { encoding: "utf8" }).trim();
	for (const dir of ["lib/wasm", "misc/wasm"]) {
		const path = join(goroot, dir, "wasm_exec.js");
		if (existsSync(path)) {
			return path;
		}
	}
	throw new Error(`no wasm_exec.js under ${goroot}`);
}

const page = `<!doctype html>
<meta charset="utf-8">
<script type="module" src="/page.js"></script>`;

const js = "text/javascript";
const files = {
	"/": ["text/html", Buffer.from(page)],
	"/page.js": [js, readFileSync(join(here, "page.js"))],
	"/rust-worker.js": [js, readFileSync(join(here, "rust-worker.js"))],
	"/go-worker.js": [js, readFileSync(join(here, "go-worker.js"))],
	"/wasm_exec.js": [js, readFileSync(wasmExec())],
	"/go.wasm": ["application/wasm", readFileSync(goWasm)],
	"/rust/opfs_harness.js": [js, readFileSync(join(pkg, "opfs_harness.js"))],
	"/rust/opfs_harness_bg.wasm": ["application/wasm", readFileSync(join(pkg, "opfs_harness_bg.wasm"))],
};
const server = createServer((req, res) => {
	const file = files[new URL(req.url, "http://localhost").pathname];
	if (!file) {
		res.writeHead(404).end();
		return;
	}
	res.writeHead(200, { "content-type": file[0], "cache-control": "no-store" }).end(file[1]);
});
await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
const origin = `http://127.0.0.1:${server.address().port}`;

const profile = mkdtempSync(join(tmpdir(), "flob-rs-opfs-"));
let context;
async function finish(code) {
	try {
		await context?.close();
	} catch {}
	server.close();
	rmSync(profile, { recursive: true, force: true });
	process.exit(code);
}

const timeout = Number(process.env.FLOB_OPFS_TIMEOUT_SECONDS || 1800);
const timer = setTimeout(() => {
	process.stderr.write(`run.mjs: no end after ${timeout}s\n`);
	finish(124);
}, timeout * 1000);

try {
	context = await chromium.launchPersistentContext(profile, {
		headless: true,
		executablePath: process.env.FLOB_CHROMIUM || undefined,
	});
	const tab = context.pages()[0] ?? (await context.newPage());
	tab.on("crash", () => {
		process.stderr.write("run.mjs: the page crashed\n");
		finish(2);
	});
	tab.on("pageerror", (err) => process.stderr.write(`page error: ${err}\n`));
	await tab.exposeFunction("flobOut", (text) => {
		process.stdout.write(text);
	});
	await tab.goto(origin + "/");
	await tab.waitForFunction(() => typeof window.flobRun === "function");
	const { passed, failed } = await tab.evaluate((filter) => window.flobRun(filter), process.env.FLOB_OPFS_RUN || "");
	process.stdout.write(`${failed === 0 ? "ok" : "FAIL"}: ${passed} passed, ${failed} failed\n`);
	clearTimeout(timer);
	await finish(failed === 0 && passed > 0 ? 0 : 1);
} catch (err) {
	process.stderr.write(`run.mjs: ${err && err.stack ? err.stack : err}\n`);
	clearTimeout(timer);
	await finish(2);
}
