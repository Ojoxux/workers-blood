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

import { FakeWebSocketPair } from "./fake-websocket.mjs";

test("Durable Object WebSocket hibernation echoes messages", async () => {
  const Counter = durableObject(module, {
    WebSocketPair: FakeWebSocketPair,
    upgradeResponse: (webSocket) => ({ status: 101, webSocket, headers: new Headers() }),
  });
  const state = new FakeDOState();
  const room = new Counter(state, {});
  const resp = await room.fetch(
    new Request("https://do/ws", { headers: { Upgrade: "websocket" } }),
  );
  assert.equal(resp.status, 101);
  const client = resp.webSocket;
  const server = client.peer;
  // The runtime accepted the socket through ctx.acceptWebSocket (not server.accept()).
  assert.equal(server.accepted, false);
  assert.deepEqual(state.sockets, [server]);
  await room.webSocketMessage(server, "ping");
  assert.deepEqual(client.received, ["echo: ping"]);
  await room.webSocketClose(server, 1000, "bye", true);
});

test("a Worker forwards a WebSocket upgrade to a Durable Object", async () => {
  const Counter = durableObject(module, {
    WebSocketPair: FakeWebSocketPair,
    upgradeResponse: (webSocket) => ({ status: 101, webSocket, headers: new Headers() }),
  });
  const state = new FakeDOState();
  const room = new Counter(state, {});
  const namespace = { idFromName: (n) => n, get: () => room };
  const worker = serve(module, {
    WebSocketPair: FakeWebSocketPair,
    upgradeResponse: (webSocket) => ({ status: 101, webSocket, headers: new Headers() }),
  });
  const resp = await worker.fetch(
    new Request("https://example.com/do/ws?name=a", { headers: { Upgrade: "websocket" } }),
    { COUNTER: namespace },
    {},
  );
  assert.equal(resp.status, 101);
  const client = resp.webSocket;
  await room.webSocketMessage(client.peer, "hi");
  assert.deepEqual(client.received, ["echo: hi"]);
});

import { rpcEntrypoint } from "../src/index.js";

test("WorkerEntrypoint RPC methods dispatch to worker_rpc", async () => {
  const Svc = rpcEntrypoint(module, { methods: ["echo", "version"] });
  const svc = new Svc({}, {});
  assert.deepEqual(await svc.echo(1, "two", { three: 3 }), [1, "two", { three: 3 }]);
  assert.equal(await svc.version(), "0.1.0");
  await assert.rejects(() => svc.instance.rpc("missing", [], {}, {}), /unknown rpc method/);
});

test("Durable Object RPC methods dispatch to worker_do_rpc", async () => {
  const Counter = durableObject(module, { methods: ["echo", "count"] });
  const room = new Counter(new FakeDOState(), {});
  assert.deepEqual(await room.echo("x"), ["x"]);
  assert.equal(await room.count(), 0);
  await room.fetch(new Request("https://do/", { method: "POST" }));
  assert.equal(await room.count(), 1);
});

test("Blood calls Service binding RPC methods", async () => {
  const worker = serve(module);
  const OTHER = { echo: async (...args) => args };
  const r = await worker.fetch(
    new Request("https://example.com/rpc?method=echo&args=%5B1%2C2%5D"),
    { OTHER },
    {},
  );
  // The counter Worker binds SELF_RPC; use the same fake under that name.
  assert.equal(r.status, 500); // no SELF_RPC binding in this env
  const r2 = await worker.fetch(
    new Request("https://example.com/rpc?method=echo&args=%5B1%2C2%5D"),
    { SELF_RPC: OTHER },
    {},
  );
  assert.equal(await r2.text(), "[1,2]");
});
