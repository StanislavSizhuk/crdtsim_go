// bridge.js starts app.wasm (cmd/listwasm) and exposes hub.Client as the
// global crdtlist of tech.md §22.10. Go cannot throw into JavaScript and the
// CSP forbids eval, so app.wasm sets crdtlistGo, whose functions return an
// Error instead of throwing it; the wrappers here throw it.

let started = null;

/** loadBridge resolves to crdtlist once app.wasm runs; it starts it once. */
export function loadBridge() {
  if (!started) started = start();
  return started;
}

async function start() {
  if (typeof globalThis.Go !== 'function') throw new Error('wasm_exec.js is not loaded');
  const go = new globalThis.Go();
  let result;
  try {
    result = await WebAssembly.instantiateStreaming(fetch('/app.wasm'), go.importObject);
  } catch (err) {
    // A cached response that lost its application/wasm type still works
    // through the byte API.
    const resp = await fetch('/app.wasm');
    if (!resp.ok) throw new Error(`app.wasm: HTTP ${resp.status}`);
    result = await WebAssembly.instantiate(await resp.arrayBuffer(), go.importObject);
  }
  // run resolves only when the Go program exits, which it never does: its
  // main sets crdtlistGo and waits for calls.
  go.run(result.instance);
  const raw = globalThis.crdtlistGo;
  if (!raw) throw new Error('app.wasm did not start');
  const api = {};
  for (const name of Object.keys(raw)) {
    api[name] = (...args) => {
      const r = raw[name](...args);
      if (r instanceof Error) throw r;
      return r;
    };
  }
  globalThis.crdtlist = Object.freeze(api);
  return globalThis.crdtlist;
}
