// A dedicated (classic) worker that runs the Go side, tests/go/opfs built for
// js/wasm with the toolchain's own wasm_exec.js. It answers as rust-worker.js.
"use strict";

importScripts("/wasm_exec.js");

{
	const decoder = new TextDecoder("utf-8");
	globalThis.fs.writeSync = (fd, buf) => {
		const text = decoder.decode(buf, { stream: true });
		if (text !== "") {
			postMessage({ type: "out", text });
		}
		return buf.length;
	};
}

const go = new Go();
go.exit = (code) => postMessage({ type: "exit", code });
// main sets globalThis.flobGo before it blocks, so it is there once run returns.
const ready = WebAssembly.instantiateStreaming(fetch("/go.wasm"), go.importObject).then(({ instance }) => {
	go.run(instance);
});

onmessage = async (e) => {
	const { id, cmd } = e.data;
	try {
		await ready;
		const result = await globalThis.flobGo(cmd);
		postMessage({ type: "result", id, result });
	} catch (err) {
		postMessage({ type: "result", id, error: String(err && err.stack ? err.stack : err) });
	}
};
