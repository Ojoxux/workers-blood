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

import { FakeKV } from "./fake-kv.mjs";

test("KV put, get, delete round-trip", async () => {
  const inst = makeInstance();
  const env = { CACHE: new FakeKV() };
  let r = await inst.fetch(new Request("https://example.com/kv?key=greeting", { method: "PUT", body: "hi kv" }), env);
  assert.equal(r.status, 201);
  r = await inst.fetch(new Request("https://example.com/kv?key=greeting"), env);
  assert.equal(r.status, 200);
  assert.equal(await r.text(), "hi kv");
  r = await inst.fetch(new Request("https://example.com/kv?key=greeting", { method: "DELETE" }), env);
  assert.equal(r.status, 204);
  r = await inst.fetch(new Request("https://example.com/kv?key=greeting"), env);
  assert.equal(r.status, 404);
});

test("KV list returns keys with prefix", async () => {
  const inst = makeInstance();
  const env = { CACHE: new FakeKV() };
  for (const key of ["a:1", "a:2", "b:1"]) {
    await inst.fetch(new Request(`https://example.com/kv?key=${key}`, { method: "PUT", body: key }), env);
  }
  const r = await inst.fetch(new Request("https://example.com/kv/list?prefix=a:"), env);
  assert.equal(await r.text(), "a:1\t0\t\na:2\t0\t\n");
});

test("KV get_with_metadata returns value and metadata", async () => {
  const inst = makeInstance();
  const kv = new FakeKV();
  const env = { CACHE: kv };
  await kv.put("m", "value", { metadata: { n: 1 } });
  const r = await inst.fetch(new Request("https://example.com/kv/meta?key=m"), env);
  assert.equal(await r.text(), "value|{\"n\":1}");
});

test("missing KV binding fails the handler with a hidden 500 and a ray id", async () => {
  const inst = makeInstance();
  const r = await inst.fetch(new Request("https://example.com/kv?key=x", { headers: { "cf-ray": "abc123-NRT" } }), {});
  assert.equal(r.status, 500);
  const text = await r.text();
  assert.match(text, /Internal Server Error/);
  assert.match(text, /ray: abc123-NRT/);
  assert.doesNotMatch(text, /CACHE/);

  const dev = new WorkerInstance(module, { exposeErrors: true }).start();
  const r2 = await dev.fetch(new Request("https://example.com/kv?key=x", { headers: { "cf-ray": "abc123-NRT" } }), {});
  assert.equal(r2.status, 500);
  const devText = await r2.text();
  assert.match(devText, /CACHE/);
  assert.match(devText, /ray: abc123-NRT/);
});

test("vars are read from env", async () => {
  const inst = makeInstance();
  let r = await inst.fetch(new Request("https://example.com/var?name=GREETING"), { GREETING: "bonjour" });
  assert.equal(await r.text(), "bonjour");
  r = await inst.fetch(new Request("https://example.com/var?name=MISSING"), {});
  assert.equal(r.status, 404);
});

import { FakeR2 } from "./fake-r2.mjs";

test("R2 put, get, head, delete round-trip", async () => {
  const inst = makeInstance();
  const env = { BUCKET: new FakeR2() };
  let r = await inst.fetch(new Request("https://example.com/r2?key=doc.txt", { method: "PUT", body: "r2 body", headers: { "content-type": "text/plain" } }), env);
  assert.equal(r.status, 201);
  const etag = await r.text();
  assert.match(etag, /etag/);
  r = await inst.fetch(new Request("https://example.com/r2?key=doc.txt"), env);
  assert.equal(r.status, 200);
  assert.equal(await r.text(), "r2 body");
  r = await inst.fetch(new Request("https://example.com/r2/head?key=doc.txt"), env);
  assert.equal(await r.text(), `7:${etag}`);
  r = await inst.fetch(new Request("https://example.com/r2?key=doc.txt", { method: "DELETE" }), env);
  assert.equal(r.status, 204);
  r = await inst.fetch(new Request("https://example.com/r2?key=doc.txt"), env);
  assert.equal(r.status, 404);
});

test("R2 list returns objects with metadata", async () => {
  const inst = makeInstance();
  const env = { BUCKET: new FakeR2() };
  await inst.fetch(new Request("https://example.com/r2?key=a/1", { method: "PUT", body: "x", headers: { "content-type": "text/plain" } }), env);
  await inst.fetch(new Request("https://example.com/r2?key=b/1", { method: "PUT", body: "yy" }), env);
  const r = await inst.fetch(new Request("https://example.com/r2/list?prefix=a/"), env);
  const text = await r.text();
  assert.match(text, /^a\/1\t1\t\{"contentType":"text\/plain"\}\n$/);
});

import { FakeD1 } from "./fake-d1.mjs";

test("D1 prepare, bind and all pass SQL and typed params", async () => {
  const inst = makeInstance();
  const db = new FakeD1();
  const r = await inst.fetch(
    new Request("https://example.com/d1/query?sql=SELECT%20*%20FROM%20users&name=ada"),
    { DB: db },
  );
  assert.equal(r.status, 200);
  const rows = JSON.parse(await r.text());
  assert.equal(rows[0].sql, "SELECT * FROM users");
  assert.deepEqual(rows[0].params, ["ada", 42]);
});

test("D1 first returns the row or 404", async () => {
  const inst = makeInstance();
  const env = { DB: new FakeD1() };
  let r = await inst.fetch(new Request("https://example.com/d1/first?sql=SELECT%201"), env);
  assert.equal(r.status, 200);
  assert.deepEqual(JSON.parse(await r.text()), { sql: "SELECT 1", params: [] });
  r = await inst.fetch(new Request("https://example.com/d1/first?sql=empty"), env);
  assert.equal(r.status, 404);
});

test("D1 raw, run, batch and exec work", async () => {
  const inst = makeInstance();
  const env = { DB: new FakeD1() };
  let r = await inst.fetch(new Request("https://example.com/d1/raw?sql=SELECT"), env);
  assert.deepEqual(JSON.parse(await r.text()), [[1, "a"], [2, "b"]]);
  r = await inst.fetch(new Request("https://example.com/d1/run?sql=UPDATE"), env);
  assert.equal(JSON.parse(await r.text()).changes, 1);
  r = await inst.fetch(new Request("https://example.com/d1/batch"), env);
  assert.equal(await r.text(), "true:[]\ntrue:[]\n");
  r = await inst.fetch(new Request("https://example.com/d1/exec", { method: "POST", body: "CREATE TABLE t(x)" }), env);
  assert.equal(await r.text(), "3:1.25");
});

import { serve } from "../src/index.js";

test("serve() exposes fetch and scheduled handlers", () => {
  const worker = serve(module);
  assert.equal(typeof worker.fetch, "function");
  assert.equal(typeof worker.scheduled, "function");
  assert.equal(typeof worker.queue, "function");
});

test("scheduled handler receives cron and scheduled time", async () => {
  const worker = serve(module);
  const kv = new FakeKV();
  await worker.scheduled({ cron: "*/5 * * * *", scheduledTime: 1700000000000 }, { CACHE: kv }, {});
  assert.equal(await kv.get("last-cron"), "*/5 * * * *@1700000000000");
});

test("scheduled handler failure rejects", async () => {
  const worker = serve(module);
  await assert.rejects(
    () => worker.scheduled({ cron: "* * * * *", scheduledTime: 1 }, {}, {}),
    /CACHE/,
  );
});

import { FakeQueue, fakeBatch } from "./fake-queue.mjs";

test("queue producer sends text and batches", async () => {
  const inst = makeInstance();
  const queue = new FakeQueue();
  let r = await inst.fetch(new Request("https://example.com/queue", { method: "POST", body: "hello q" }), { QUEUE: queue });
  assert.equal(r.status, 202);
  r = await inst.fetch(new Request("https://example.com/queue/batch"), { QUEUE: queue });
  assert.equal(await r.text(), "batched");
  assert.deepEqual(queue.sent, [
    { body: "hello q", contentType: "text", delaySeconds: 5 },
    { body: "first", contentType: "text" },
    { body: "second", contentType: "text", delaySeconds: 30 },
  ]);
});

test("queue consumer acks, retries and leaves messages", async () => {
  const worker = serve(module);
  const { batch, state } = fakeBatch("my-queue", ["ok-1", "retry-me", "ignore-me", "ok-2"]);
  await worker.queue(batch, {}, {});
  assert.deepEqual(state.acked, ["msg-0", "msg-3"]);
  assert.deepEqual(state.retried, [{ id: "msg-1", delay: 5 }]);
});

test("wait_until_fetch registers the fetch with ctx.waitUntil", async () => {
  const inst = makeInstance({ fetch: async (req) => new Response("bg:" + req.url) });
  const pending = [];
  const ctx = { waitUntil(p) { pending.push(p); } };
  const r = await inst.fetch(new Request("https://example.com/wait"), {}, ctx);
  assert.equal(r.status, 202);
  assert.equal(await r.text(), "started");
  assert.equal(pending.length, 1);
  await pending[0];
});

test("tail handler receives events as JSON", async () => {
  const worker = serve(module);
  const kv = new FakeKV();
  await worker.tail([{ event: { request: { url: "https://example.com/" } }, outcome: "ok" }, { outcome: "exception" }], { CACHE: kv }, {});
  assert.equal(await kv.get("tail"), "2");
});

import { FakeWebSocketPair } from "./fake-websocket.mjs";

test("WebSocket upgrade, message echo and close", async () => {
  const inst = new WorkerInstance(module, {
    WebSocketPair: FakeWebSocketPair,
    upgradeResponse: (webSocket) => ({ status: 101, webSocket, headers: new Headers() }),
  }).start();
  const resp = await inst.fetch(new Request("https://example.com/ws", { headers: { Upgrade: "websocket" } }), {});
  assert.equal(resp.status, 101);
  const client = resp.webSocket;
  assert.ok(client);
  assert.deepEqual(client.received, ["welcome to blood ws"]);
  client.send("ping");
  await new Promise((r) => setTimeout(r, 10));
  assert.deepEqual(client.received, ["welcome to blood ws", "echo: ping"]);
  client.send("close");
  await new Promise((r) => setTimeout(r, 10));
  assert.deepEqual(client.peer.closed, { code: 1000, reason: "bye" });
});

test("streaming response delivers chunks while the handler is still running", async () => {
  let releaseFetch;
  const gate = new Promise((r) => {
    releaseFetch = r;
  });
  const inst = makeInstance({
    fetch: async () => {
      await gate;
      return new Response("ok");
    },
  });
  const resp = await inst.fetch(new Request("https://example.com/stream"), {});
  assert.equal(resp.status, 200);
  assert.equal(resp.headers.get("content-type"), "text/event-stream");
  const reader = resp.body.getReader();
  const first = await reader.read();
  assert.equal(new TextDecoder().decode(first.value), "data: one\n\n");
  releaseFetch();
  const second = await reader.read();
  assert.equal(new TextDecoder().decode(second.value), "data: two\n\n");
  const end = await reader.read();
  assert.equal(end.done, true);
});

test("service bindings forward requests to another Worker", async () => {
  const inst = makeInstance();
  const OTHER = { fetch: async (req) => new Response(`hi from ${req.url}`, { status: 200 }) };
  const r = await inst.fetch(new Request("https://example.com/svc"), { OTHER });
  assert.equal(await r.text(), "service said: hi from https://other.internal/hello");
});

test("concurrent streaming and fetch requests do not trap", async () => {
  const inst = makeInstance({
    fetch: async () => {
      await new Promise((r) => setTimeout(r, 5));
      return new Response("ok");
    },
  });
  const results = await Promise.all([
    inst.fetch(new Request("https://example.com/stream"), {}),
    inst.fetch(new Request("https://example.com/fetch"), {}),
    inst.fetch(new Request("https://example.com/fetch"), {}),
  ]);
  assert.equal(results[0].status, 200);
  assert.equal(await results[0].text(), "data: one\n\ndata: two\n\n");
  assert.equal(await results[1].text(), "fetched 2 bytes");
  assert.equal(await results[2].text(), "fetched 2 bytes");
});

test("KV get passes cacheTtl to the binding", async () => {
  const inst = makeInstance();
  const kv = new FakeKV();
  const env = { CACHE: kv };
  await kv.put("k", "v");
  const r = await inst.fetch(new Request("https://example.com/kv?key=k&ttl=120"), env);
  assert.equal(await r.text(), "v");
  assert.equal(kv.lastGetOptions.cacheTtl, 120);
  assert.equal(kv.lastGetOptions.type, "arrayBuffer");
});

test("R2 get supports ranges, suffix and etag preconditions", async () => {
  const inst = makeInstance();
  const env = { BUCKET: new FakeR2() };
  const put = await inst.fetch(new Request("https://example.com/r2?key=doc", { method: "PUT", body: "0123456789" }), env);
  const etag = await put.text();
  let r = await inst.fetch(new Request("https://example.com/r2?key=doc&offset=2&length=3"), env);
  assert.equal(await r.text(), "234");
  r = await inst.fetch(new Request("https://example.com/r2?key=doc&suffix=2"), env);
  assert.equal(await r.text(), "89");
  r = await inst.fetch(new Request("https://example.com/r2?key=doc&etag=%22nope%22"), env);
  assert.equal(r.status, 404);
  r = await inst.fetch(new Request(`https://example.com/r2?key=doc&etag=${encodeURIComponent(etag)}`), env);
  assert.equal(await r.text(), "0123456789");
});

test("R2 conditional put and delete_many", async () => {
  const inst = makeInstance();
  const env = { BUCKET: new FakeR2() };
  let r = await inst.fetch(new Request("https://example.com/r2?key=a", { method: "PUT", body: "x" }), env);
  const etag = await r.text();
  // Matching etag succeeds.
  r = await inst.fetch(new Request(`https://example.com/r2?key=a&ifmatch=${encodeURIComponent(etag)}`, { method: "PUT", body: "y" }), env);
  assert.equal(r.status, 201);
  // Stale etag fails the precondition (500 from handler).
  r = await inst.fetch(new Request(`https://example.com/r2?key=a&ifmatch=${encodeURIComponent(etag)}`, { method: "PUT", body: "z" }), env);
  assert.equal(r.status, 500);
  await inst.fetch(new Request("https://example.com/r2?key=b", { method: "PUT", body: "x" }), env);
  r = await inst.fetch(new Request("https://example.com/r2/delete_many?keys=a,b"), env);
  assert.equal(r.status, 204);
  const list = await inst.fetch(new Request("https://example.com/r2/list"), env);
  assert.equal(await list.text(), "");
});

test("D1 first_column and raw with column names", async () => {
  const inst = makeInstance();
  const env = { DB: new FakeD1() };
  let r = await inst.fetch(new Request("https://example.com/d1/firstcol?sql=SELECT%20c&col=c"), env);
  assert.equal(await r.text(), "42");
  r = await inst.fetch(new Request("https://example.com/d1/rawcols?sql=SELECT"), env);
  assert.deepEqual(JSON.parse(await r.text()), [["id", "name"], [1, "a"], [2, "b"]]);
});

test("request bodies are buffered by default and streamed with streamRequestBody", async () => {
  // Default: buffered into Request.body.
  const buffered = makeInstance();
  let r = await buffered.fetch(new Request("https://example.com/body", { method: "POST", body: "hello body" }), {});
  assert.equal(await r.text(), "buffered:hello body");

  // Streaming: the handler reads chunks through Request.body_stream().
  const streamed = new WorkerInstance(module, { streamRequestBody: true }).start();
  const body = new ReadableStream({
    start(controller) {
      controller.enqueue(new TextEncoder().encode("part-1 "));
      controller.enqueue(new TextEncoder().encode("part-2"));
      controller.close();
    },
  });
  r = await streamed.fetch(new Request("https://example.com/body", { method: "POST", body, duplex: "half" }), {});
  assert.equal(await r.text(), "streamed:2:part-1 part-2");
});

test("specialized bindings: AI, Vectorize, Workflows, Hyperdrive, Email, Fetcher", async () => {
  const inst = makeInstance();
  const env = {
    AI: { run: async (model, inputs, opts) => ({ model, inputs, opts: opts ?? null }) },
    VECTORIZE: {
      query: async (vector, opts) => ({ vector, opts }),
      upsert: async (vs) => ({ upserted: vs.length }),
      deleteByIds: async (ids) => ({ deleted: ids }),
      getByIds: async (ids) => ids.map((id) => ({ id, values: [0.1, 0.2] })),
    },
    WORKFLOW: {
      create: async (params) => ({ id: "wf-1", params }),
      get: async (id) => ({ id, status: async () => "running" }),
    },
    HYPERDRIVE: { connectionString: "postgres://user@host/db" },
    EMAIL: { send: async (msg) => ({ messageId: "msg-1", subject: msg.subject }) },
    ASSETS: { fetch: async (req) => new Response(`index of ${req.url}`, { status: 200 }) },
  };
  let r = await inst.fetch(new Request("https://example.com/ai?prompt=hello"), env);
  assert.deepEqual(JSON.parse(await r.text()), { model: "@cf/test/model", inputs: { prompt: "hello" }, opts: null });
  r = await inst.fetch(new Request("https://example.com/vectorize/query"), env);
  assert.deepEqual(JSON.parse(await r.text()), { vector: [0.1, 0.2], opts: { topK: 2 } });
  r = await inst.fetch(new Request("https://example.com/vectorize/upsert"), env);
  assert.deepEqual(JSON.parse(await r.text()), { upserted: 1 });
  r = await inst.fetch(new Request("https://example.com/vectorize/delete"), env);
  assert.deepEqual(JSON.parse(await r.text()), { deleted: ["a"] });
  r = await inst.fetch(new Request("https://example.com/vectorize/get"), env);
  assert.deepEqual(JSON.parse(await r.text()), [{ id: "a", values: [0.1, 0.2] }]);
  r = await inst.fetch(new Request("https://example.com/workflow/create"), env);
  assert.deepEqual(JSON.parse(await r.text()), { id: "wf-1" });
  r = await inst.fetch(new Request("https://example.com/workflow/get?id=wf-1"), env);
  assert.deepEqual(JSON.parse(await r.text()), { id: "wf-1", status: "running" });
  r = await inst.fetch(new Request("https://example.com/hyperdrive"), env);
  assert.equal(await r.text(), "postgres://user@host/db");
  r = await inst.fetch(new Request("https://example.com/email"), env);
  assert.deepEqual(JSON.parse(await r.text()), { messageId: "msg-1", subject: "hi" });
  r = await inst.fetch(new Request("https://example.com/assets"), env);
  assert.equal(await r.text(), "asset:200:index of https://assets.local/index.html");
});

test("the module boots on the first event and a failed boot answers 500 then retries", async () => {
  const lazy = new WorkerInstance(module);
  assert.equal(lazy.ex, null);
  const r = await lazy.fetch(new Request("https://example.com/"), {});
  assert.equal(r.status, 200);
  assert.ok(lazy.ex);

  // An empty wasm module has no worker_open export: boot fails, the request gets a generic 500,
  // and the next request tries again.
  const empty = new WebAssembly.Module(new Uint8Array([0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00]));
  const broken = new WorkerInstance(empty);
  const errors = [];
  const origError = console.error;
  console.error = (...args) => errors.push(args.join(" "));
  try {
    const r1 = await broken.fetch(new Request("https://example.com/"), {});
    assert.equal(r1.status, 500);
    assert.match(await r1.text(), /Internal Server Error/);
    assert.equal(broken.bootPromise, null);
    const r2 = await broken.fetch(new Request("https://example.com/"), {});
    assert.equal(r2.status, 500);
    assert.ok(errors.length >= 2);
  } finally {
    console.error = origError;
  }
});

test("Rate Limiting binding allows or blocks by key", async () => {
  const inst = makeInstance();
  const env = { RATE: { limit: async ({ key }) => key !== "banned" } };
  let r = await inst.fetch(new Request("https://example.com/rate?key=ok"), env);
  assert.equal(r.status, 200);
  assert.equal(await r.text(), "allowed");
  r = await inst.fetch(new Request("https://example.com/rate?key=banned"), env);
  assert.equal(r.status, 429);
  assert.equal(await r.text(), "limited");
});

function fakeCaches() {
  const stores = new Map();
  const store = (name) => {
    if (!stores.has(name)) stores.set(name, new Map());
    const m = stores.get(name);
    return {
      async match(req) {
        const e = m.get(req.url);
        return e ? new Response(e.body, { status: e.status, headers: e.headers }) : undefined;
      },
      async put(req, resp) {
        const body = new Uint8Array(await resp.arrayBuffer());
        m.set(req.url, { status: resp.status, headers: resp.headers, body });
      },
      async delete(req) {
        return m.delete(req.url);
      },
    };
  };
  return { default: store("default"), open: async (name) => store(name) };
}

test("Cache API match, put and delete", async () => {
  globalThis.caches = fakeCaches();
  try {
    const inst = makeInstance();
    let r = await inst.fetch(new Request("https://example.com/cache"), {});
    assert.equal(await r.text(), "fresh");
    r = await inst.fetch(new Request("https://example.com/cache"), {});
    assert.equal(await r.text(), "fresh");
    r = await inst.fetch(new Request("https://example.com/cache", { method: "DELETE" }), {});
    assert.equal(r.status, 200);
    assert.equal(await r.text(), "deleted");
    r = await inst.fetch(new Request("https://example.com/cache", { method: "DELETE" }), {});
    assert.equal(r.status, 404);
  } finally {
    delete globalThis.caches;
  }
});

test("Workers Cache purge and invalidate call ctx.cache", async () => {
  const inst = makeInstance();
  const calls = [];
  const ctx = { cache: { purge: async () => calls.push("purge"), invalidate: async () => calls.push("invalidate") } };
  let r = await inst.fetch(new Request("https://example.com/workers-cache/purge"), {}, ctx);
  assert.equal(await r.text(), "purged");
  r = await inst.fetch(new Request("https://example.com/workers-cache/invalidate"), {}, ctx);
  assert.equal(await r.text(), "invalidated");
  assert.deepEqual(calls, ["purge", "invalidate"]);
});

test("aborted reflects the request signal and worker_abort runs on disconnect", async () => {
  const kv = new FakeKV();
  let release;
  const gate = new Promise((r) => {
    release = r;
  });
  const inst = makeInstance({ fetch: async () => { await gate; return new Response("late"); } });
  const controller = new AbortController();
  const pending = inst.fetch(new Request("https://example.com/fetch", { signal: controller.signal }), { CACHE: kv });
  await new Promise((r) => setTimeout(r, 5));
  controller.abort();
  await new Promise((r) => setTimeout(r, 10));
  assert.equal(await kv.get("aborted"), "1");
  release();
  await pending;
  const r = await inst.fetch(new Request("https://example.com/aborted", { signal: controller.signal }), {});
  assert.equal(await r.text(), "aborted");
  const live = await inst.fetch(new Request("https://example.com/aborted"), {});
  assert.equal(await live.text(), "live");
});
