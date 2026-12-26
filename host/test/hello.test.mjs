import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { dirname, join } from "node:path";
import { WorkerInstance } from "../src/instance.js";

const here = dirname(fileURLToPath(import.meta.url));
const wasmPath = join(here, "..", "..", "examples", "hello", "worker.wasm");
const module = new WebAssembly.Module(readFileSync(wasmPath));

function makeInstance(options = {}) {
  return new WorkerInstance(module, options).start();
}

test("GET / returns the greeting", async () => {
  const inst = makeInstance();
  const resp = await inst.fetch(new Request("https://example.com/"), {});
  assert.equal(resp.status, 200);
  assert.equal(resp.headers.get("content-type"), "text/plain; charset=utf-8");
  assert.equal(await resp.text(), "hello from Blood on Workers");
});

test("POST /echo echoes the request body", async () => {
  const inst = makeInstance();
  const resp = await inst.fetch(
    new Request("https://example.com/echo", { method: "POST", body: "yo blood" }),
    {},
  );
  assert.equal(await resp.text(), "echo: yo blood");
});

test("/fetch uses the host fetch and resumes through JSPI", async () => {
  const seen = [];
  const inst = makeInstance({
    fetch: async (req) => {
      seen.push(req.url);
      await new Promise((r) => setTimeout(r, 5));
      return new Response("hello world", { status: 200 });
    },
  });
  const resp = await inst.fetch(new Request("https://example.com/fetch"), {});
  assert.equal(await resp.text(), "fetched 11 bytes");
  assert.deepEqual(seen, ["https://example.com/"]);
});

test("concurrent requests do not clobber each other", async () => {
  let n = 0;
  const inst = makeInstance({
    fetch: async () => {
      const mine = ++n;
      await new Promise((r) => setTimeout(r, 10));
      return new Response("x".repeat(mine * 10));
    },
  });
  const [a, b] = await Promise.all([
    inst.fetch(new Request("https://example.com/fetch"), {}),
    inst.fetch(new Request("https://example.com/fetch"), {}),
  ]);
  const texts = [await a.text(), await b.text()].sort();
  assert.deepEqual(texts, ["fetched 10 bytes", "fetched 20 bytes"]);
});
