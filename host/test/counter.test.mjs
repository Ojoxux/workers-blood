import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { dirname, join } from "node:path";
import { durableObject, serve } from "../src/index.js";
import { FakeDOState } from "./fake-do-state.mjs";

const here = dirname(fileURLToPath(import.meta.url));
const wasmPath = join(here, "..", "..", "examples", "counter", "worker.wasm");
const module = new WebAssembly.Module(readFileSync(wasmPath));

test("Durable Object counter increments and persists", async () => {
  const Counter = durableObject(module);
  const state = new FakeDOState();
  const room = new Counter(state, {});
  let r = await room.fetch(new Request("https://do/"));
  assert.equal(await r.text(), "0");
  r = await room.fetch(new Request("https://do/", { method: "POST" }));
  assert.equal(await r.text(), "1");
  r = await room.fetch(new Request("https://do/", { method: "POST" }));
  assert.equal(await r.text(), "2");
  // A fresh instance on the same storage sees the persisted count.
  const room2 = new Counter(state, {});
  r = await room2.fetch(new Request("https://do/"));
  assert.equal(await r.text(), "2");
});

test("Durable Object alarm is armed and cleared", async () => {
  const Counter = durableObject(module);
  const state = new FakeDOState();
  const room = new Counter(state, {});
  await room.fetch(new Request("https://do/alarm"));
  assert.equal(state.alarm, 1700000000000);
  await room.alarm();
  assert.equal(state.alarm, null);
  const r = await room.fetch(new Request("https://do/"));
  assert.equal(await r.text(), "0");
});

test("worker default export serves info alongside the DO class", async () => {
  const worker = serve(module);
  const r = await worker.fetch(new Request("https://example.com/"), {}, {});
  assert.match(await r.text(), /Counter/);
});

test("a Worker can call a Durable Object through its namespace binding", async () => {
  const Counter = durableObject(module);
  const rooms = new Map();
  const namespace = {
    idFromName: (name) => name,
    get: (id) => {
      if (!rooms.has(id)) rooms.set(id, new Counter(new FakeDOState(), {}));
      return rooms.get(id);
    },
  };
  const worker = serve(module);
  const env = { COUNTER: namespace };
  let r = await worker.fetch(new Request("https://example.com/do?name=a", { method: "POST" }), env, {});
  assert.equal(await r.text(), "1");
  r = await worker.fetch(new Request("https://example.com/do?name=a", { method: "POST" }), env, {});
  assert.equal(await r.text(), "2");
  r = await worker.fetch(new Request("https://example.com/do?name=b"), env, {});
  assert.equal(await r.text(), "0");
});
