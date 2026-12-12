// A dedicated (module) worker that runs the Rust side, examples/opfs_harness.rs
// built by wasm-bindgen --target web. Each message {id, cmd} is answered with
// {type: "result", id, result} or {type: "result", id, error}; the harness also
// posts {type: "panic"}, {type: "point"} and {type: "progress"} on its own.
import init, { op } from "/rust/opfs_harness.js";

const ready = init({ module_or_path: "/rust/opfs_harness_bg.wasm" });

self.onmessage = async (e) => {
	const { id, cmd } = e.data;
	try {
		await ready;
		const result = await op(cmd);
		self.postMessage({ type: "result", id, result });
	} catch (err) {
		self.postMessage({ type: "result", id, error: String(err && err.stack ? err.stack : err) });
	}
};
