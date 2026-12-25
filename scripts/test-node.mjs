import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { dirname, join } from "node:path";

const here = dirname(fileURLToPath(import.meta.url));
const bytes = readFileSync(join(here, "..", "src", "worker.wasm"));
const mod = new WebAssembly.Module(bytes);
console.log("imports:", WebAssembly.Module.imports(mod));
console.log("exports:", WebAssembly.Module.exports(mod).map((e) => `${e.name}:${e.kind}`).join(", "));
const { exports: ex } = await WebAssembly.instantiate(mod, {});
if (typeof ex.__wasm_call_ctors === "function") ex.__wasm_call_ctors();

const enc = new TextEncoder();
const dec = new TextDecoder();

function alloc(b) {
  const p = ex.blood_alloc(b.length, 16) >>> 0;
  new Uint8Array(ex.memory.buffer, p, b.length).set(b);
  return p;
}
function callWithBytes(fn, h, b) {
  const p = alloc(b);
  try { return fn(h, p, b.length) >>> 0; } finally { ex.blood_free(p, b.length); }
}
function readOut(h, len) {
  const p = ex.blood_alloc(len, 16) >>> 0;
  try {
    const n = ex.wp_out(h, p, len) >>> 0;
    return new Uint8Array(ex.memory.buffer, p, n).slice();
  } finally { ex.blood_free(p, len); }
}

async function run(input) {
  const h = ex.wp_open();
  try {
    let n = callWithBytes(ex.wp_start, h, enc.encode(input));
    let frame = readOut(h, n);
    if (frame[0] === 1) {
      const url = dec.decode(frame.slice(1));
      const r = await fetch(url);
      const body = new Uint8Array(await r.arrayBuffer());
      n = callWithBytes(ex.wp_resume, h, body);
      frame = readOut(h, n);
    }
    return dec.decode(frame.slice(1));
  } finally { ex.wp_close(h); }
}

console.log("hello:", JSON.stringify(await run("")));
console.log("echo:", JSON.stringify(await run("hello blood")));
console.log("fetch:", JSON.stringify((await run("fetch:https://example.com/")).slice(0, 160)));
