# workers-blood

Write Cloudflare Workers in [Blood](https://blood-lang.org): the Worker logic is a Blood wasm32
module, and a small JS host drives it through JSPI (WebAssembly JavaScript Promise Integration),
so Blood code calls `fetch`, KV, R2, D1, Queues, Durable Objects, ... as ordinary synchronous
functions.

```
Blood handler  ──▶  pkg/workers (SDK types + Host imports)  ──JSPI──▶  host/ (JS driver)
                                                                          │
                                                        Cloudflare Workers runtime (workerd)
```

## Layout

- `pkg/workers/` — Blood SDK package: `Request`, `Response`, `Headers`, `Env` (vars/secrets,
  KV, R2, D1, Queues, Durable Objects, Service bindings), `fetch`, WebSockets, streaming
  responses, and the handler helpers (`serve_fetch`, `serve_scheduled`, `serve_queue`,
  `serve_tail`, `serve_ws_message`, `serve_ws_close`, `serve_do_fetch`, `serve_do_alarm`).
- `host/` — JS host package (`workers-blood`): `serve(wasmModule)` returns the Worker default
  export; `durableObject(wasmModule)` returns a Durable Object class. Includes an in-memory test
  harness (Node, JSPI enabled by default).
- `examples/hello/` — a Worker using fetch, vars, KV, R2, D1, Queues, cron, tail, WebSockets,
  streaming and Service bindings.
- `examples/counter/` — a Durable Object counter (`storage`, `alarm`, namespace binding).
- `docs/blood-issues.md` — Blood 0.0.23 alpha issues found while building this.

## Requirements

- Blood 0.0.23 (`blood` on `PATH`; this repo uses `$HOME/.blood/bin`), Clang + `wasm-ld`
  (provided by `nix develop`), Node 24.20+ (JSPI), Wrangler 4.
- Blood has no wasm-only linker flag, so wasm builds go through `scripts/wasm-ld`
  (`BLOOD_WASM_LD`) which adds `--allow-undefined`. See `docs/blood-issues.md` #1.

## Build and test

```sh
nix develop
npm install
npm test            # Blood unit tests, build both examples, run Node host tests
npm run dev:hello   # wrangler dev for examples/hello
npm run dev:counter # wrangler dev for examples/counter
```

## Writing a Worker

`examples/hello/hello.blood`:

```blood
fn handle(req: workers.Request, env: workers.Env) -> workers.Response needs { workers.Host } fails { workers.Error } {
    let kv = env.kv("CACHE")?
    let .Some(hits) = kv.get_text("hits")? else { return workers.Response.text(200, "first hit") }
    workers.Response.text(200, "hits: $hits")
}

@export("worker_open")
pub fn wb_open() -> u64 { workers.open() }

@export("worker_close")
pub fn wb_close(handle: u64) { workers.close(handle) }

@export("worker_out")
pub fn wb_out(handle: u64, mut out: [u8]) -> u32 { workers.out(handle, mut out) }

@export("worker_fetch")
pub fn wb_fetch(state: u64, call: u32, input: [u8], mut out: [u8]) -> u32 needs { workers.Host } {
    workers.serve_fetch(state, call, input, mut out) { req, env => try handle(req, env) }
}
```

(`worker_open`/`worker_close`/`worker_out` are needed in every worker because Blood only roots
`@export`s of the built package, not of dependencies; see `docs/blood-issues.md` #2.)

Add other handlers only if you need them: `worker_scheduled` (`workers.serve_scheduled`),
`worker_queue` (`workers.serve_queue`), `worker_tail` (`workers.serve_tail`),
`worker_ws_message`/`worker_ws_close` (`workers.serve_ws_message`/`serve_ws_close`),
`worker_abort` (`workers.serve_abort`, runs when the client disconnects), `worker_rpc`
(`workers.serve_rpc`), and for a Durable Object `worker_do_fetch`/`worker_do_alarm`
(`workers.serve_do_fetch`/`serve_do_alarm`), `worker_do_rpc` (`workers.serve_do_rpc`).

## Host behaviour

- The module is instantiated on the first event, not at module scope (so boot counts as request
  time). A failed boot answers 500, logs the error and is retried on the next event.
- Unhandled handler failures return a generic `Internal Server Error` plus `ray: <id>` (from
  `cf-ray`, or a generated id); the detail goes to `console.error` with the same ray line.
  `serve(wasm, { exposeErrors: true })` (or on `durableObject` / `rpcEntrypoint`) puts the detail
  in the body for development.
- `serve(wasm, { streamRequestBody: true })` skips buffering the request body; the handler reads
  chunks with `req.body_stream()` and `Stream.read()`.

JS entry (`examples/hello/worker.js`):

```js
import wasm from "./worker.wasm";
import { serve } from "../../host/src/index.js";
export default serve(wasm);
```

For a Durable Object:

```js
import wasm from "./worker.wasm";
import { serve, durableObject } from "../../host/src/index.js";
export const Counter = durableObject(wasm);
export default serve(wasm);
```

## API overview

- `Request`: `method`, `url`, `headers`, `body`, plus `path()`, `query(name)` (percent-decoded),
  `text()`, `header(name)`, `websocket()`.
- `Response`: `new`, `empty`, `text`, `html`, `error`; `headers` and `body` are public fields.
- `workers.fetch(req)` / `fetch_url(url)` — awaitable global `fetch`.
- `workers.wait_until_fetch(req)` / `wait_until_fetch_url(url)` — `ctx.waitUntil` background fetch.
- `env.var(name)`, `env.kv(name)`, `env.r2(name)`, `env.d1(name)`, `env.queue(name)`,
  `env.durable(name)`, `env.service(name)`.
- KV: `get`, `get_text`, `get_with_options` (`KvGetOptions`: `cache_ttl`), `get_text_with_options`,
  `get_with_metadata`, `put`, `put_text`, `put_with_options`, `delete`, `list` (`KvListOptions`, `KvList`).
- R2: `get`, `get_with_options` (`R2GetOptions`: `only_if_etag`, `only_if_uploaded_after`,
  `range_offset`/`range_length`, `suffix`), `head`, `put`, `put_with_options` (`R2PutOptions`:
  http metadata, `custom_metadata`, `only_if_etag_matches`, `only_if_etag_does_not_match`,
  `only_if_uploaded_before`/`after`), `delete`, `delete_many`, `list`.
- D1: `prepare`, `bind` (typed `D1Value`), `all`, `first`, `first_column`, `raw`,
  `raw_with_options` (column names), `run`, `batch`, `exec`.
- Queues: `send`, `send_text`, `send_with_options`, `send_batch`; consumer `QueueBatch`
  with `messages`, `ack`, `retry`, `retry_with_delay`, `ack_all`, `retry_all`.
- WebSockets: `req.websocket()`, `accept`, `send`, `send_bytes`, `close`.
- Streaming responses: `env.stream(status, headers)`, `Stream.write`, `write_text`, `close`.
- Streaming request bodies (opt-in): `serve(wasm, { streamRequestBody: true })` (or the same option to
  `durableObject`) makes the host skip buffering; the handler reads chunks with
  `req.body_stream()` and `Stream.read()` / `read_text()` (while `req.body` stays empty).
- AI: `env.ai(name).run(model, inputs_json)` / `run_with_options`.
- Vectorize: `env.vectorize(name)` with `query`, `insert`, `upsert`, `delete_by_ids`, `get_by_ids`
  (JSON in and out).
- Workflows: `env.workflow(name)` with `create(params_json)` and `get(id)`.
- Hyperdrive: `env.connection_string(name)`.
- Email: `env.email(name).send(message_json)`.
- Fetcher bindings (Static Assets `ASSETS`, Browser Rendering, ...): `env.fetcher(name).fetch(req)`.
- Rate Limiting: `env.rate_limit(name).limit(key) -> bool`.
- Cache API: `Cache.default()`, `Cache.open(name)`, `match(req)`, `put(req, resp)`, `delete(req)`.
- Workers Cache: `env.cache_purge()`, `env.cache_invalidate()` (ctx.cache).
- Client disconnects: `env.aborted()` and the `worker_abort` handler.
- RPC: `rpcEntrypoint(wasm, { baseClass: WorkerEntrypoint, methods: [...] })` exposes
  `worker_rpc` as a WorkerEntrypoint; `durableObject(wasm, { methods: [...] })` exposes
  `worker_do_rpc` as DO RPC methods. Blood calls them with `service.rpc(method, args_json)` and
  `stub.rpc(method, args_json)`.
- Durable Objects: `accept_websocket(ws)` (hibernation API; messages arrive at the same
  `worker_ws_message` / `worker_ws_close` exports), `web_sockets()`, `storage()` with `get`, `put`, `get_bytes`, `put_bytes`, `delete`, `list`,
  `get_alarm`, `set_alarm`, `delete_alarm`, `delete_all`, `sql`, `sql_with_params`;
  `env.durable(name).get(id).fetch(req)`.

## Known limitations

- Blood alpha workarounds live in `docs/blood-issues.md`.
