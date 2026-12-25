// Cloudflare Workers entry for the Blood wasm32 module.
// Build the module first: blood build workers_poc.root --cdylib --target wasm32-unknown-unknown -o src/worker.wasm
import wasm from "./worker.wasm";

const enc = new TextEncoder();
const dec = new TextDecoder();

let ex = null;
let initPromise = null;

async function init() {
  if (ex) return ex;
  if (!initPromise) {
    initPromise = WebAssembly.instantiate(wasm, {}).then((result) => {
      ex = result instanceof WebAssembly.Instance ? result.exports : result.instance.exports;
      if (typeof ex.__wasm_call_ctors === "function") ex.__wasm_call_ctors();
      return ex;
    });
  }
  return initPromise;
}

function alloc(bytes) {
  const ptr = ex.blood_alloc(bytes.length, 16) >>> 0;
  if (!ptr) throw new Error(`blood_alloc failed (${bytes.length} bytes)`);
  new Uint8Array(ex.memory.buffer, ptr, bytes.length).set(bytes);
  return ptr;
}

function callWithBytes(fn, handle, bytes) {
  const ptr = alloc(bytes);
  try {
    return fn(handle, ptr, bytes.length) >>> 0;
  } finally {
    ex.blood_free(ptr, bytes.length);
  }
}

function readOut(handle, len) {
  if (len === 0) return new Uint8Array(0);
  const ptr = ex.blood_alloc(len, 16) >>> 0;
  if (!ptr) throw new Error(`blood_alloc failed (${len} bytes)`);
  try {
    const n = ex.wp_out(handle, ptr, len) >>> 0;
    return new Uint8Array(ex.memory.buffer, ptr, n).slice();
  } finally {
    ex.blood_free(ptr, len);
  }
}

// Runs the Blood effect loop: wp_start -> (Fetch in JS -> wp_resume)* -> Respond.
async function run(input) {
  await init();
  const handle = ex.wp_open();
  try {
    let n = callWithBytes(ex.wp_start, handle, enc.encode(input));
    let frame = readOut(handle, n);
    if (frame.length === 0) throw new Error("Blood returned an empty effect frame");
    if (frame[0] === 1) {
      const target = dec.decode(frame.slice(1));
      const resp = await fetch(target);
      const body = new Uint8Array(await resp.arrayBuffer());
      n = callWithBytes(ex.wp_resume, handle, body);
      frame = readOut(handle, n);
    }
    if (frame[0] !== 0) throw new Error(`Unexpected Blood effect tag ${frame[0]}`);
    return frame.slice(1);
  } finally {
    ex.wp_close(handle);
  }
}

export default {
  async fetch(request) {
    const url = new URL(request.url);
    let input = "";
    if (url.pathname === "/fetch") input = "fetch:" + (url.searchParams.get("url") ?? "");
    const body = await run(input);
    return new Response(body, { headers: { "content-type": "text/plain; charset=utf-8" } });
  },
};
