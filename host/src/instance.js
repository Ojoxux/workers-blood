// Drives one instantiated Blood wasm32 module through JSPI.
//
// Host imports (env.wb_*) are plain JS functions; the ones that await are wrapped with
// WebAssembly.Suspending so the wasm stack suspends until the promise settles. The exported
// handler (worker_fetch, ...) is wrapped with WebAssembly.promising.

import {
  Writer,
  Reader,
  encodeRequest,
  decodeRequest,
  encodeResponse,
  decodeResponse,
  decodeHeaders,
  replyOk,
  replyNone,
  replyErr,
} from "./codec.js";

export const BINDING_KV = 1;
export const BINDING_R2 = 2;
export const BINDING_D1 = 3;
export const BINDING_QUEUE = 4;
const BINDING_DO = 5;
const BINDING_SERVICE = 6;
const BINDING_AI = 7;
const BINDING_VECTORIZE = 8;
const BINDING_WORKFLOW = 9;
const BINDING_HYPERDRIVE = 10;
const BINDING_EMAIL = 11;
const BINDING_FETCHER = 12;
const BINDING_RATELIMIT = 13;
const HANDLE_D1_STMT = 10;
const HANDLE_QUEUE_MSG = 11;
const HANDLE_WS = 12;
const HANDLE_STREAM = 13;
const HANDLE_STREAM_READ = 16;
const HANDLE_CACHE = 17;
const HANDLE_DO_STATE = 14;
const HANDLE_DO_STUB = 15;

const encoder = new TextEncoder();
const decoder = new TextDecoder();

// Imports whose JS implementation awaits something and therefore suspends the wasm stack.
const SUSPENDING = new Set([
  "wb_fetch",
  "wb_kv_get",
  "wb_kv_get_with_metadata",
  "wb_kv_put",
  "wb_kv_delete",
  "wb_kv_list",
  "wb_r2_get",
  "wb_r2_head",
  "wb_r2_put",
  "wb_r2_delete",
  "wb_r2_delete_many",
  "wb_r2_list",
  "wb_d1_prepare",
  "wb_d1_bind",
  "wb_d1_all",
  "wb_d1_run",
  "wb_d1_first",
  "wb_d1_first_column",
  "wb_d1_raw",
  "wb_d1_batch",
  "wb_d1_exec",
  "wb_queue_send",
  "wb_queue_send_batch",
  "wb_storage_get",
  "wb_storage_put",
  "wb_storage_get_bytes",
  "wb_storage_put_bytes",
  "wb_storage_delete",
  "wb_storage_list",
  "wb_storage_get_alarm",
  "wb_storage_set_alarm",
  "wb_storage_delete_alarm",
  "wb_storage_delete_all",
  "wb_do_get",
  "wb_do_fetch",
  "wb_service_fetch",
  "wb_storage_sql",
  "wb_stream_read",
  "wb_do_accept_ws",
  "wb_do_get_websockets",
  "wb_service_rpc",
  "wb_do_rpc",
  "wb_ai_run",
  "wb_vectorize_query",
  "wb_vectorize_insert",
  "wb_vectorize_upsert",
  "wb_vectorize_delete_by_ids",
  "wb_vectorize_get_by_ids",
  "wb_workflow_create",
  "wb_workflow_get",
  "wb_hyperdrive_connection",
  "wb_email_send",
  "wb_fetcher_fetch",
  "wb_rate_limit",
  "wb_cache_open",
  "wb_cache_match",
  "wb_cache_put",
  "wb_cache_delete",
  "wb_cache_purge",
  "wb_cache_invalidate",
]);

const NULL_BODY_STATUSES = new Set([204, 205, 304]);

const INITIAL_OUT = 512;

export class WorkerInstance {
  constructor(module, options = {}) {
    if (!(module instanceof WebAssembly.Module)) {
      throw new TypeError("WorkerInstance needs a WebAssembly.Module");
    }
    this.module = module;
    this.fetchImpl = options.fetch ?? ((...args) => globalThis.fetch(...args));
    this.fetchHandler = options.fetchHandler ?? "worker_fetch";
    this.alarmHandler = options.alarmHandler ?? "worker_do_alarm";
    this.doStateHandle = 0;
    this.WebSocketPair = options.WebSocketPair ?? globalThis.WebSocketPair;
    this.upgradeResponse = options.upgradeResponse ?? ((socket) => new Response(null, { status: 101, webSocket: socket }));
    this.env = {};
    this.calls = new Map();
    this.nextCall = 1;
    this.pending = [];
    // Handles that outlive one invocation (WebSockets): the high bit is set and the low 31 bits
    // index this table.
    this.persistent = [];
    this.headResolvers = new Map();
    this.streamResponses = new Map();
    this.streamRequestBody = options.streamRequestBody ?? false;
    this.exposeErrors = options.exposeErrors ?? false;
    this.bootPromise = null;
    this.doSocketHandles = new Map();
    this.callCtx = new Map();
    this.callSignals = new Map();
    this.ex = null;
    this.state = 0n;
  }

  // --- memory helpers -------------------------------------------------------

  view() {
    return new Uint8Array(this.ex.memory.buffer);
  }

  read(ptr, len) {
    return this.view().slice(ptr, ptr + len);
  }

  alloc(bytes) {
    if (bytes.length === 0) return 0;
    const ptr = this.ex.blood_alloc(bytes.length, 16) >>> 0;
    if (!ptr) throw new Error(`blood_alloc failed (${bytes.length} bytes)`);
    this.view().set(bytes, ptr);
    return ptr;
  }

  free(ptr, len) {
    if (ptr !== 0) this.ex.blood_free(ptr, len);
  }

  // Writes a reply envelope into the caller's out buffer, or stashes it for wb_drain when it
  // does not fit. Returns the whole envelope length either way.
  reply(outPtr, outCap, bytes) {
    if (bytes.length <= outCap) {
      this.view().set(bytes, outPtr);
    } else {
      this.pending.push(bytes);
    }
    return bytes.length;
  }

  // --- host imports ---------------------------------------------------------

  imports() {
    const ops = {
      wb_drain: (outPtr, outCap) => {
        const bytes = this.pending.pop();
        if (!bytes) return 0;
        const n = Math.min(outCap, bytes.length);
        this.view().set(bytes.subarray(0, n), outPtr);
        return n;
      },
      wb_fetch: async (reqPtr, reqLen, outPtr, outCap) => {
        try {
          const req = decodeRequest(this.read(reqPtr, reqLen));
          const init = { method: req.method, headers: req.headers };
          if (req.body.length > 0 && req.method !== "GET" && req.method !== "HEAD") {
            init.body = req.body;
          }
          const resp = await this.fetchImpl(new Request(req.url, init));
          const body = new Uint8Array(await resp.arrayBuffer());
          const encoded = encodeResponse({ status: resp.status, headers: resp.headers, body });
          return this.reply(outPtr, outCap, replyOk(encoded));
        } catch (e) {
          return this.reply(outPtr, outCap, replyErr(errorMessage(e)));
        }
      },
      wb_var_get: (namePtr, nameLen, outPtr, outCap) => {
        const name = decoder.decode(this.read(namePtr, nameLen));
        const value = this.env[name];
        if (typeof value !== "string") return this.reply(outPtr, outCap, replyNone());
        return this.reply(outPtr, outCap, replyOk(encoder.encode(value)));
      },
      wb_env_get: (call, kind, namePtr, nameLen) => {
        const name = decoder.decode(this.read(namePtr, nameLen));
        const value = this.env[name];
        if (value == null) return 0;
        return this.allocHandle(call, { kind, name, value });
      },
      wb_kv_get: async (handle, keyPtr, keyLen, optsPtr, optsLen, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const kv = this.binding(handle, BINDING_KV);
          const key = decoder.decode(this.read(keyPtr, keyLen));
          const opts = decodeKvGetOptions(this.read(optsPtr, optsLen));
          const value = await kv.get(key, { type: "arrayBuffer", ...opts });
          if (value == null) return replyNone();
          return replyOk(toBytes(value));
        });
      },
      wb_kv_get_with_metadata: async (handle, keyPtr, keyLen, optsPtr, optsLen, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const kv = this.binding(handle, BINDING_KV);
          const key = decoder.decode(this.read(keyPtr, keyLen));
          const opts = decodeKvGetOptions(this.read(optsPtr, optsLen));
          const { value, metadata } = await kv.getWithMetadata(key, { type: "arrayBuffer", ...opts });
          if (value == null) return replyNone();
          const w = new Writer();
          w.blob(toBytes(value));
          w.str(metadata == null ? "" : JSON.stringify(metadata));
          return replyOk(w.finish());
        });
      },
      wb_kv_put: async (handle, keyPtr, keyLen, valPtr, valLen, optsPtr, optsLen, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const kv = this.binding(handle, BINDING_KV);
          const key = decoder.decode(this.read(keyPtr, keyLen));
          const value = this.read(valPtr, valLen);
          const opts = decodeKvPutOptions(this.read(optsPtr, optsLen));
          await kv.put(key, value, opts);
          return replyOk(new Uint8Array(0));
        });
      },
      wb_kv_delete: async (handle, keyPtr, keyLen, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const kv = this.binding(handle, BINDING_KV);
          const key = decoder.decode(this.read(keyPtr, keyLen));
          await kv.delete(key);
          return replyOk(new Uint8Array(0));
        });
      },
      wb_kv_list: async (handle, optsPtr, optsLen, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const kv = this.binding(handle, BINDING_KV);
          const r = new Reader(this.read(optsPtr, optsLen));
          const prefix = r.str();
          const limit = r.u32();
          const cursor = r.str();
          const query = {};
          if (prefix) query.prefix = prefix;
          if (limit) query.limit = limit;
          if (cursor) query.cursor = cursor;
          const res = await kv.list(query);
          const w = new Writer();
          const keys = res.keys ?? [];
          w.u32(keys.length);
          for (const k of keys) {
            w.str(k.name);
            w.u64(k.expiration ?? 0);
            w.str(k.metadata == null ? "" : JSON.stringify(k.metadata));
          }
          w.u8(res.list_complete ? 1 : 0);
          w.str(res.cursor ?? "");
          return replyOk(w.finish());
        });
      },
      wb_r2_get: async (handle, keyPtr, keyLen, optsPtr, optsLen, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const bucket = this.binding(handle, BINDING_R2);
          const key = decoder.decode(this.read(keyPtr, keyLen));
          const opts = decodeR2GetOptions(this.read(optsPtr, optsLen));
          const obj = await bucket.get(key, opts);
          if (obj == null) return replyNone();
          const body = new Uint8Array(await obj.arrayBuffer());
          const w = new Writer();
          writeR2Object(w, obj);
          w.blob(body);
          return replyOk(w.finish());
        });
      },
      wb_r2_head: async (handle, keyPtr, keyLen, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const bucket = this.binding(handle, BINDING_R2);
          const key = decoder.decode(this.read(keyPtr, keyLen));
          const obj = await bucket.head(key);
          if (obj == null) return replyNone();
          const w = new Writer();
          writeR2Object(w, obj);
          return replyOk(w.finish());
        });
      },
      wb_r2_put: async (handle, keyPtr, keyLen, valPtr, valLen, optsPtr, optsLen, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const bucket = this.binding(handle, BINDING_R2);
          const key = decoder.decode(this.read(keyPtr, keyLen));
          const value = this.read(valPtr, valLen);
          const opts = decodeR2PutOptions(this.read(optsPtr, optsLen));
          const obj = await bucket.put(key, value, opts);
          const w = new Writer();
          writeR2Object(w, obj);
          return replyOk(w.finish());
        });
      },
      wb_r2_delete: async (handle, keyPtr, keyLen, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const bucket = this.binding(handle, BINDING_R2);
          const key = decoder.decode(this.read(keyPtr, keyLen));
          await bucket.delete(key);
          return replyOk(new Uint8Array(0));
        });
      },
      wb_r2_delete_many: async (handle, keysPtr, keysLen, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const bucket = this.binding(handle, BINDING_R2);
          const r = new Reader(this.read(keysPtr, keysLen));
          const count = r.u32();
          const keys = [];
          for (let i = 0; i < count; i++) keys.push(r.str());
          await bucket.delete(keys);
          return replyOk(new Uint8Array(0));
        });
      },
      wb_r2_list: async (handle, optsPtr, optsLen, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const bucket = this.binding(handle, BINDING_R2);
          const r = new Reader(this.read(optsPtr, optsLen));
          const prefix = r.str();
          const limit = r.u32();
          const cursor = r.str();
          const delimiter = r.str();
          const includeMetadata = r.u8() !== 0;
          const query = {};
          if (prefix) query.prefix = prefix;
          if (limit) query.limit = limit;
          if (cursor) query.cursor = cursor;
          if (delimiter) query.delimiter = delimiter;
          if (includeMetadata) query.include = ["httpMetadata", "customMetadata"];
          const res = await bucket.list(query);
          const w = new Writer();
          const objects = res.objects ?? [];
          w.u32(objects.length);
          for (const obj of objects) writeR2Object(w, obj);
          w.u8(res.truncated ? 1 : 0);
          w.str(res.cursor ?? "");
          const prefixes = res.delimitedPrefixes ?? [];
          w.u32(prefixes.length);
          for (const p of prefixes) w.str(p);
          return replyOk(w.finish());
        });
      },
      wb_d1_prepare: async (dbHandle, sqlPtr, sqlLen, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const db = this.binding(dbHandle, BINDING_D1);
          const sql = decoder.decode(this.read(sqlPtr, sqlLen));
          const handle = this.allocHandle(dbHandle >>> 16, { kind: HANDLE_D1_STMT, stmt: db.prepare(sql) });
          const w = new Writer();
          w.u32(handle);
          return replyOk(w.finish());
        });
      },
      wb_d1_bind: async (stmtHandle, paramsPtr, paramsLen, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const stmt = this.statement(stmtHandle);
          const values = decodeD1Params(this.read(paramsPtr, paramsLen));
          const handle = this.allocHandle(stmtHandle >>> 16, { kind: HANDLE_D1_STMT, stmt: stmt.bind(...values) });
          const w = new Writer();
          w.u32(handle);
          return replyOk(w.finish());
        });
      },
      wb_d1_all: async (stmtHandle, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const res = await this.statement(stmtHandle).all();
          return replyOk(encodeD1Result(res));
        });
      },
      wb_d1_run: async (stmtHandle, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const res = await this.statement(stmtHandle).run();
          return replyOk(encodeD1Result(res));
        });
      },
      wb_d1_first: async (stmtHandle, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const row = await this.statement(stmtHandle).first();
          if (row == null) return replyNone();
          const w = new Writer();
          w.str(JSON.stringify(row));
          return replyOk(w.finish());
        });
      },
      wb_d1_first_column: async (stmtHandle, colPtr, colLen, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const col = decoder.decode(this.read(colPtr, colLen));
          const value = await this.statement(stmtHandle).first(col);
          if (value === null || value === undefined) return replyNone();
          const w = new Writer();
          w.str(JSON.stringify(value));
          return replyOk(w.finish());
        });
      },
      wb_d1_raw: async (stmtHandle, optsPtr, optsLen, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const columnNames = new Reader(this.read(optsPtr, optsLen)).u8() !== 0;
          const rows = await this.statement(stmtHandle).raw(columnNames ? { columnNames: true } : undefined);
          const w = new Writer();
          w.str(JSON.stringify(rows));
          return replyOk(w.finish());
        });
      },
      wb_d1_batch: async (dbHandle, stmtsPtr, stmtsLen, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const db = this.binding(dbHandle, BINDING_D1);
          const r = new Reader(this.read(stmtsPtr, stmtsLen));
          const count = r.u32();
          const stmts = [];
          for (let i = 0; i < count; i++) stmts.push(this.statement(r.u32()));
          const results = await db.batch(stmts);
          const w = new Writer();
          w.u32(results.length);
          for (const res of results) w.bytes(encodeD1Result(res));
          return replyOk(w.finish());
        });
      },
      wb_d1_exec: async (dbHandle, sqlPtr, sqlLen, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const db = this.binding(dbHandle, BINDING_D1);
          const sql = decoder.decode(this.read(sqlPtr, sqlLen));
          const res = await db.exec(sql);
          const w = new Writer();
          w.u64(res.count ?? 0);
          w.f64(res.duration ?? 0);
          return replyOk(w.finish());
        });
      },
      wb_queue_send: async (handle, bodyPtr, bodyLen, optsPtr, optsLen, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const queue = this.binding(handle, BINDING_QUEUE);
          const body = this.read(bodyPtr, bodyLen);
          const r = new Reader(this.read(optsPtr, optsLen));
          const contentType = r.str();
          const delaySeconds = Number(r.u64());
          await queue.send(...queueMessageArgs(body, contentType, delaySeconds));
          return replyOk(new Uint8Array(0));
        });
      },
      wb_queue_send_batch: async (handle, itemsPtr, itemsLen, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const queue = this.binding(handle, BINDING_QUEUE);
          const r = new Reader(this.read(itemsPtr, itemsLen));
          const count = r.u32();
          const items = [];
          for (let i = 0; i < count; i++) {
            const body = r.blob();
            const contentType = r.str();
            const delaySeconds = Number(r.u64());
            const [value, opts] = queueMessageArgs(body, contentType, delaySeconds);
            items.push({ body: value, ...opts });
          }
          await queue.sendBatch(items);
          return replyOk(new Uint8Array(0));
        });
      },
      wb_queue_ack: (msgHandle, outPtr, outCap) => {
        return this.syncOp(outPtr, outCap, () => {
          this.queueMessage(msgHandle).ack();
          return replyOk(new Uint8Array(0));
        });
      },
      wb_queue_retry: (msgHandle, delay, outPtr, outCap) => {
        return this.syncOp(outPtr, outCap, () => {
          const delaySeconds = Number(delay);
          const msg = this.queueMessage(msgHandle);
          if (delaySeconds > 0) msg.retry({ delaySeconds });
          else msg.retry();
          return replyOk(new Uint8Array(0));
        });
      },
      wb_wait_until_fetch: (reqPtr, reqLen, outPtr, outCap) => {
        try {
          const req = decodeRequest(this.read(reqPtr, reqLen));
          const init = { method: req.method, headers: req.headers };
          if (req.body.length > 0 && req.method !== "GET" && req.method !== "HEAD") {
            init.body = req.body;
          }
          const promise = Promise.resolve()
            .then(() => this.fetchImpl(new Request(req.url, init)))
            .then((r) => r.arrayBuffer());
          if (this.ctx && typeof this.ctx.waitUntil === "function") {
            this.ctx.waitUntil(promise);
          } else {
            promise.catch(() => {});
          }
          return this.reply(outPtr, outCap, replyOk(new Uint8Array(0)));
        } catch (e) {
          return this.reply(outPtr, outCap, replyErr(errorMessage(e)));
        }
      },
      wb_ws_accept: (wsHandle, outPtr, outCap) => {
        return this.syncOp(outPtr, outCap, () => {
          const h = this.websocket(wsHandle);
          if (!h.accepted) {
            h.accepted = true;
            h.server.accept();
            h.server.addEventListener("message", (ev) => this.dispatchWsMessage(wsHandle, ev.data));
            h.server.addEventListener("close", (ev) => this.dispatchWsClose(wsHandle, ev));
            h.server.addEventListener("error", (ev) => {
              const err = ev?.error ?? ev;
              console.error("websocket error:", errorMessage(err));
            });
          }
          return replyOk(new Uint8Array(0));
        });
      },
      wb_ws_send: (wsHandle, kind, dataPtr, dataLen, outPtr, outCap) => {
        return this.syncOp(outPtr, outCap, () => {
          const h = this.websocket(wsHandle);
          const data = this.read(dataPtr, dataLen);
          h.server.send(kind === 0 ? decoder.decode(data) : data.buffer.slice(data.byteOffset, data.byteOffset + data.byteLength));
          return replyOk(new Uint8Array(0));
        });
      },
      wb_ws_close: (wsHandle, code, reasonPtr, reasonLen, outPtr, outCap) => {
        return this.syncOp(outPtr, outCap, () => {
          const h = this.websocket(wsHandle);
          h.server.close(Number(code), decoder.decode(this.read(reasonPtr, reasonLen)));
          return replyOk(new Uint8Array(0));
        });
      },
      wb_stream_response: (call, status, headersPtr, headersLen, outPtr, outCap) => {
        return this.syncOp(outPtr, outCap, () => {
          const r = new Reader(this.read(headersPtr, headersLen));
          const headers = decodeHeaders(r);
          let controller;
          const stream = new ReadableStream({
            start(c) {
              controller = c;
            },
          });
          const handle = this.allocHandle(call, { kind: HANDLE_STREAM, controller, closed: false });
          const response = new Response(stream, { status, headers });
          this.streamResponses.set(call, response);
          const resolve = this.headResolvers.get(call);
          if (resolve) resolve(response);
          const w = new Writer();
          w.u32(handle);
          return replyOk(w.finish());
        });
      },
      wb_stream_write: (streamHandle, dataPtr, dataLen, outPtr, outCap) => {
        return this.syncOp(outPtr, outCap, () => {
          const h = this.stream(streamHandle);
          if (!h.closed) h.controller.enqueue(this.read(dataPtr, dataLen));
          return replyOk(new Uint8Array(0));
        });
      },
      wb_stream_close: (streamHandle, outPtr, outCap) => {
        return this.syncOp(outPtr, outCap, () => {
          const h = this.stream(streamHandle);
          if (!h.closed) {
            h.closed = true;
            h.controller.close();
          }
          return replyOk(new Uint8Array(0));
        });
      },
      wb_stream_read: async (streamHandle, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const h = this.lookupHandle(streamHandle);
          if (h.kind !== HANDLE_STREAM_READ) throw new Error("not a readable stream handle");
          const { done, value } = await h.reader.read();
          if (done) return replyNone();
          return replyOk(toBytes(value));
        });
      },
      wb_storage_get: async (stateHandle, keyPtr, keyLen, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const storage = this.storage(stateHandle);
          const key = decoder.decode(this.read(keyPtr, keyLen));
          const value = await storage.get(key);
          if (value === undefined) return replyNone();
          const w = new Writer();
          w.str(JSON.stringify(value));
          return replyOk(w.finish());
        });
      },
      wb_storage_put: async (stateHandle, keyPtr, keyLen, jsonPtr, jsonLen, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const storage = this.storage(stateHandle);
          const key = decoder.decode(this.read(keyPtr, keyLen));
          const value = JSON.parse(decoder.decode(this.read(jsonPtr, jsonLen)));
          await storage.put(key, value);
          return replyOk(new Uint8Array(0));
        });
      },
      wb_storage_get_bytes: async (stateHandle, keyPtr, keyLen, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const storage = this.storage(stateHandle);
          const key = decoder.decode(this.read(keyPtr, keyLen));
          const value = await storage.get(key);
          if (value === undefined) return replyNone();
          return replyOk(toBytes(value));
        });
      },
      wb_storage_put_bytes: async (stateHandle, keyPtr, keyLen, valPtr, valLen, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const storage = this.storage(stateHandle);
          const key = decoder.decode(this.read(keyPtr, keyLen));
          const value = this.read(valPtr, valLen);
          await storage.put(key, value.buffer.slice(value.byteOffset, value.byteOffset + value.byteLength));
          return replyOk(new Uint8Array(0));
        });
      },
      wb_storage_delete: async (stateHandle, keyPtr, keyLen, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const storage = this.storage(stateHandle);
          const key = decoder.decode(this.read(keyPtr, keyLen));
          await storage.delete(key);
          return replyOk(new Uint8Array(0));
        });
      },
      wb_storage_list: async (stateHandle, optsPtr, optsLen, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const storage = this.storage(stateHandle);
          const r = new Reader(this.read(optsPtr, optsLen));
          const prefix = r.str();
          const start = r.str();
          const end = r.str();
          const reverse = r.u8() !== 0;
          const limit = r.u32();
          const query = {};
          if (prefix) query.prefix = prefix;
          if (start) query.start = start;
          if (end) query.end = end;
          if (reverse) query.reverse = true;
          if (limit) query.limit = limit;
          const listed = await storage.list(query);
          const pairs = listed instanceof Map ? [...listed.entries()] : Object.entries(listed ?? {});
          const w = new Writer();
          w.u32(pairs.length);
          for (const [key, value] of pairs) {
            w.str(String(key));
            w.str(JSON.stringify(value === undefined ? null : value));
          }
          const complete = limit ? pairs.length < limit : true;
          w.u8(complete ? 1 : 0);
          return replyOk(w.finish());
        });
      },
      wb_storage_get_alarm: async (stateHandle, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const time = await this.storage(stateHandle).getAlarm();
          if (time == null) return replyNone();
          const w = new Writer();
          w.u64(time);
          return replyOk(w.finish());
        });
      },
      wb_storage_set_alarm: async (stateHandle, timeMs, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          await this.storage(stateHandle).setAlarm(Number(timeMs));
          return replyOk(new Uint8Array(0));
        });
      },
      wb_storage_delete_alarm: async (stateHandle, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          await this.storage(stateHandle).deleteAlarm();
          return replyOk(new Uint8Array(0));
        });
      },
      wb_storage_delete_all: async (stateHandle, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          await this.storage(stateHandle).deleteAll();
          return replyOk(new Uint8Array(0));
        });
      },
      wb_storage_sql: async (stateHandle, sqlPtr, sqlLen, paramsPtr, paramsLen, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const storage = this.storage(stateHandle);
          if (!storage.sql || typeof storage.sql.exec !== "function") {
            throw new Error("this Durable Object has no SQL storage (use new_sqlite_classes)");
          }
          const sql = decoder.decode(this.read(sqlPtr, sqlLen));
          const params = decodeD1Params(this.read(paramsPtr, paramsLen));
          const cursor = storage.sql.exec(sql, ...params);
          const rows = typeof cursor.toArray === "function" ? cursor.toArray() : [...cursor];
          const w = new Writer();
          w.str(JSON.stringify(rows));
          return replyOk(w.finish());
        });
      },
      wb_do_get: async (nsHandle, namePtr, nameLen, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const ns = this.binding(nsHandle, BINDING_DO);
          const name = decoder.decode(this.read(namePtr, nameLen));
          const stub = ns.get(ns.idFromName(name));
          const handle = this.allocHandle(nsHandle >>> 16, { kind: HANDLE_DO_STUB, stub });
          const w = new Writer();
          w.u32(handle);
          return replyOk(w.finish());
        });
      },
      wb_service_rpc: async (svcHandle, methodPtr, methodLen, argsPtr, argsLen, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const svc = this.binding(svcHandle, BINDING_SERVICE);
          const method = decoder.decode(this.read(methodPtr, methodLen));
          const args = JSON.parse(decoder.decode(this.read(argsPtr, argsLen)));
          const fn = svc[method];
          if (typeof fn !== "function") throw new Error(`service has no RPC method ${method}`);
          // Workers RPC stubs are Proxies: call the method directly, never .apply().
          const result = await fn(...args);
          const w = new Writer();
          w.str(JSON.stringify(result === undefined ? null : result));
          return replyOk(w.finish());
        });
      },
      wb_do_rpc: async (stubHandle, methodPtr, methodLen, argsPtr, argsLen, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const stub = this.doStub(stubHandle);
          const method = decoder.decode(this.read(methodPtr, methodLen));
          const args = JSON.parse(decoder.decode(this.read(argsPtr, argsLen)));
          const fn = stub[method];
          if (typeof fn !== "function") throw new Error(`Durable Object has no RPC method ${method}`);
          const result = await fn(...args);
          const w = new Writer();
          w.str(JSON.stringify(result === undefined ? null : result));
          return replyOk(w.finish());
        });
      },
      wb_ai_run: async (handle, modelPtr, modelLen, inputsPtr, inputsLen, optsPtr, optsLen, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const ai = this.binding(handle, BINDING_AI);
          const model = decoder.decode(this.read(modelPtr, modelLen));
          const inputs = JSON.parse(decoder.decode(this.read(inputsPtr, inputsLen)));
          const optsText = decoder.decode(this.read(optsPtr, optsLen));
          const result = optsText === ""
            ? await ai.run(model, inputs)
            : await ai.run(model, inputs, JSON.parse(optsText));
          return jsonReply(result);
        });
      },
      wb_vectorize_query: async (handle, vecPtr, vecLen, optsPtr, optsLen, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const index = this.binding(handle, BINDING_VECTORIZE);
          const vector = JSON.parse(decoder.decode(this.read(vecPtr, vecLen)));
          const optsText = decoder.decode(this.read(optsPtr, optsLen));
          return jsonReply(await index.query(vector, optsText === "" ? {} : JSON.parse(optsText)));
        });
      },
      wb_vectorize_insert: async (handle, vecPtr, vecLen, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const index = this.binding(handle, BINDING_VECTORIZE);
          return jsonReply(await index.insert(JSON.parse(decoder.decode(this.read(vecPtr, vecLen)))));
        });
      },
      wb_vectorize_upsert: async (handle, vecPtr, vecLen, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const index = this.binding(handle, BINDING_VECTORIZE);
          return jsonReply(await index.upsert(JSON.parse(decoder.decode(this.read(vecPtr, vecLen)))));
        });
      },
      wb_vectorize_delete_by_ids: async (handle, idsPtr, idsLen, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const index = this.binding(handle, BINDING_VECTORIZE);
          return jsonReply(await index.deleteByIds(JSON.parse(decoder.decode(this.read(idsPtr, idsLen)))));
        });
      },
      wb_vectorize_get_by_ids: async (handle, idsPtr, idsLen, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const index = this.binding(handle, BINDING_VECTORIZE);
          return jsonReply(await index.getByIds(JSON.parse(decoder.decode(this.read(idsPtr, idsLen)))));
        });
      },
      wb_workflow_create: async (handle, paramsPtr, paramsLen, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const wf = this.binding(handle, BINDING_WORKFLOW);
          const text = decoder.decode(this.read(paramsPtr, paramsLen));
          const inst = text === "" ? await wf.create() : await wf.create(JSON.parse(text));
          return jsonReply({ id: inst?.id ?? null });
        });
      },
      wb_workflow_get: async (handle, idPtr, idLen, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const wf = this.binding(handle, BINDING_WORKFLOW);
          const id = decoder.decode(this.read(idPtr, idLen));
          const inst = await wf.get(id);
          const status = typeof inst?.status === "function" ? await inst.status() : null;
          return jsonReply({ id: inst?.id ?? id, status });
        });
      },
      wb_hyperdrive_connection: async (handle, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const hd = this.binding(handle, BINDING_HYPERDRIVE);
          const w = new Writer();
          w.str(String(hd.connectionString ?? ""));
          return replyOk(w.finish());
        });
      },
      wb_email_send: async (handle, msgPtr, msgLen, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const email = this.binding(handle, BINDING_EMAIL);
          const message = JSON.parse(decoder.decode(this.read(msgPtr, msgLen)));
          return jsonReply(await email.send(message));
        });
      },
      wb_fetcher_fetch: async (handle, reqPtr, reqLen, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const fetcher = this.binding(handle, BINDING_FETCHER);
          const req = decodeRequest(this.read(reqPtr, reqLen));
          const init = { method: req.method, headers: req.headers };
          if (req.body.length > 0 && req.method !== "GET" && req.method !== "HEAD") init.body = req.body;
          const resp = await fetcher.fetch(new Request(req.url, init));
          const body = new Uint8Array(await resp.arrayBuffer());
          return replyOk(encodeResponse({ status: resp.status, headers: resp.headers, body }));
        });
      },
      wb_rate_limit: async (handle, keyPtr, keyLen, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const rl = this.binding(handle, BINDING_RATELIMIT);
          const key = decoder.decode(this.read(keyPtr, keyLen));
          const allowed = await rl.limit({ key });
          return replyOk(new Uint8Array([allowed ? 1 : 0]));
        });
      },
      wb_cache_open: async (namePtr, nameLen, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const name = decoder.decode(this.read(namePtr, nameLen));
          if (typeof caches === "undefined") throw new Error("the Cache API is not available in this runtime");
          const cache = name === "" ? caches.default : await caches.open(name);
          const handle = this.allocPersistent({ kind: HANDLE_CACHE, cache });
          const w = new Writer();
          w.u32(handle);
          return replyOk(w.finish());
        });
      },
      wb_cache_match: async (handle, reqPtr, reqLen, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const cache = this.cache(handle);
          const req = decodeRequest(this.read(reqPtr, reqLen));
          const hit = await cache.match(new Request(req.url, { method: req.method, headers: req.headers }));
          if (hit == null) return replyNone();
          const body = new Uint8Array(await hit.arrayBuffer());
          return replyOk(encodeResponse({ status: hit.status, headers: hit.headers, body }));
        });
      },
      wb_cache_put: async (handle, reqPtr, reqLen, respPtr, respLen, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const cache = this.cache(handle);
          const req = decodeRequest(this.read(reqPtr, reqLen));
          const resp = decodeResponse(this.read(respPtr, respLen));
          const response = new Response(NULL_BODY_STATUSES.has(resp.status) ? null : resp.body, {
            status: resp.status,
            headers: resp.headers,
          });
          await cache.put(new Request(req.url, { method: req.method, headers: req.headers }), response);
          return replyOk(new Uint8Array(0));
        });
      },
      wb_cache_delete: async (handle, reqPtr, reqLen, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const cache = this.cache(handle);
          const req = decodeRequest(this.read(reqPtr, reqLen));
          const removed = await cache.delete(new Request(req.url, { method: req.method, headers: req.headers }));
          return replyOk(new Uint8Array([removed ? 1 : 0]));
        });
      },
      wb_cache_purge: async (call, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const ctx = this.callCtx.get(call);
          if (!ctx?.cache || typeof ctx.cache.purge !== "function") {
            throw new Error("Workers Cache is not enabled on this Worker (ctx.cache.purge)");
          }
          await ctx.cache.purge();
          return replyOk(new Uint8Array(0));
        });
      },
      wb_cache_invalidate: async (call, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const ctx = this.callCtx.get(call);
          if (!ctx?.cache || typeof ctx.cache.invalidate !== "function") {
            throw new Error("Workers Cache is not enabled on this Worker (ctx.cache.invalidate)");
          }
          await ctx.cache.invalidate();
          return replyOk(new Uint8Array(0));
        });
      },
      wb_aborted: (call, outPtr, outCap) => {
        const signal = this.callSignals.get(call);
        return this.syncOp(outPtr, outCap, () => replyOk(new Uint8Array([signal?.aborted ? 1 : 0])));
      },
      wb_service_fetch: async (svcHandle, reqPtr, reqLen, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const svc = this.binding(svcHandle, BINDING_SERVICE);
          const req = decodeRequest(this.read(reqPtr, reqLen));
          const init = { method: req.method, headers: req.headers };
          if (req.body.length > 0 && req.method !== "GET" && req.method !== "HEAD") init.body = req.body;
          const resp = await svc.fetch(new Request(req.url, init));
          const body = new Uint8Array(await resp.arrayBuffer());
          return replyOk(encodeResponse({ status: resp.status, headers: resp.headers, body }));
        });
      },
      wb_do_fetch: async (stubHandle, reqPtr, reqLen, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const stub = this.doStub(stubHandle);
          const req = decodeRequest(this.read(reqPtr, reqLen));
          const init = { method: req.method, headers: req.headers };
          if (req.body.length > 0 && req.method !== "GET" && req.method !== "HEAD") init.body = req.body;
          const resp = await stub.fetch(new Request(req.url, init));
          if (resp.status === 101 && resp.webSocket) {
            // Forward the upgraded socket: the Worker's fetch() returns it to the client.
            const handle = this.allocPersistent({ kind: HANDLE_WS, server: resp.webSocket, client: null, accepted: true });
            return replyOk(encodeResponse({ status: 101, headers: resp.headers, body: new Uint8Array(0), websocket: handle }));
          }
          const body = new Uint8Array(await resp.arrayBuffer());
          return replyOk(encodeResponse({ status: resp.status, headers: resp.headers, body }));
        });
      },
      wb_do_accept_ws: async (stateHandle, wsHandle, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const h = this.websocket(wsHandle);
          const st = this.lookupHandle(stateHandle);
          if (st.kind !== HANDLE_DO_STATE) throw new Error("not a Durable Object state handle");
          if (typeof st.state.acceptWebSocket !== "function") {
            throw new Error("this Durable Object runtime does not support acceptWebSocket");
          }
          st.state.acceptWebSocket(h.server);
          h.accepted = true;
          this.doSocketHandles.set(h.server, wsHandle);
          return replyOk(new Uint8Array(0));
        });
      },
      wb_do_get_websockets: async (stateHandle, outPtr, outCap) => {
        return this.op(outPtr, outCap, async () => {
          const st = this.lookupHandle(stateHandle);
          if (st.kind !== HANDLE_DO_STATE) throw new Error("not a Durable Object state handle");
          const sockets = typeof st.state.getWebSockets === "function" ? st.state.getWebSockets() : [];
          const w = new Writer();
          w.u32(sockets.length);
          for (const socket of sockets) {
            let handle = this.doSocketHandles.get(socket);
            if (handle === undefined) {
              handle = this.allocPersistent({ kind: HANDLE_WS, server: socket, client: null, accepted: true });
              this.doSocketHandles.set(socket, handle);
            }
            w.u32(handle);
          }
          return replyOk(w.finish());
        });
      },
    };

    const imports = { env: {} };
    for (const imp of WebAssembly.Module.imports(this.module)) {
      if (imp.module !== "env" || imp.kind !== "function") {
        throw new Error(`unsupported wasm import ${imp.module}.${imp.name}`);
      }
      const fn = ops[imp.name];
      if (!fn) {
        throw new Error(`the JS host has no implementation for wasm import ${imp.name}`);
      }
      imports.env[imp.name] = SUSPENDING.has(imp.name) ? new WebAssembly.Suspending(fn) : fn;
    }
    return imports;
  }

  // Handles are scoped to one invocation: the high 16 bits hold the call id and the low 16 bits
  // index that call's table. The table is dropped when the invocation ends.
  allocHandle(call, value) {
    let table = this.calls.get(call);
    if (!table) {
      table = [];
      this.calls.set(call, table);
    }
    const idx = table.length;
    if (idx >= 0x10000) throw new Error("too many handles in one invocation");
    table.push(value);
    return (((call & 0xffff) << 16) | idx) >>> 0;
  }

  lookupHandle(handle) {
    if ((handle & 0x80000000) !== 0) {
      const value = this.persistent[handle & 0x7fffffff];
      if (value === undefined) throw new Error(`stale or unknown host handle ${handle}`);
      return value;
    }
    const call = handle >>> 16;
    const table = this.calls.get(call);
    const value = table?.[handle & 0xffff];
    if (value === undefined) throw new Error(`stale or unknown host handle ${handle}`);
    return value;
  }

  allocPersistent(value) {
    const idx = this.persistent.length;
    if (idx >= 0x7fffffff) throw new Error("too many persistent handles");
    this.persistent.push(value);
    return (0x80000000 | idx) >>> 0;
  }

  releasePersistent(handle) {
    if ((handle & 0x80000000) !== 0) this.persistent[handle & 0x7fffffff] = undefined;
  }

  websocket(handle) {
    const h = this.lookupHandle(handle);
    if (h.kind !== HANDLE_WS) throw new Error("not a websocket handle");
    return h;
  }

  syncOp(outPtr, outCap, fn) {
    try {
      return this.reply(outPtr, outCap, fn());
    } catch (e) {
      return this.reply(outPtr, outCap, replyErr(errorMessage(e)));
    }
  }

  // Runs one host operation: an error thrown by the JS binding becomes an error reply.
  async op(outPtr, outCap, fn) {
    try {
      return this.reply(outPtr, outCap, await fn());
    } catch (e) {
      return this.reply(outPtr, outCap, replyErr(errorMessage(e)));
    }
  }

  queueMessage(handle) {
    const h = this.lookupHandle(handle);
    if (h.kind !== HANDLE_QUEUE_MSG) throw new Error("not a queue message handle");
    return h.msg;
  }

  statement(handle) {
    const h = this.lookupHandle(handle);
    if (h.kind !== HANDLE_D1_STMT) throw new Error("not a D1 statement handle");
    return h.stmt;
  }

  // Returns the binding behind `handle`, checking that it has the expected kind.
  binding(handle, kind) {
    const h = this.lookupHandle(handle);
    if (h.kind !== kind) throw new Error(`binding ${h.name} is not of kind ${kind}`);
    return h.value;
  }

  // --- lifecycle ------------------------------------------------------------

  start() {
    if (this.ex) return this;
    const ex = new WebAssembly.Instance(this.module, this.imports()).exports;
    if (typeof ex.__wasm_call_ctors === "function") ex.__wasm_call_ctors();
    for (const name of ["worker_open", "worker_close", "worker_out"]) {
      if (typeof ex[name] !== "function") {
        throw new Error(`the wasm module does not export ${name}; did you add the @export lines?`);
      }
    }
    const handlers = {};
    for (const name of ["worker_fetch", "worker_scheduled", "worker_queue", "worker_tail", "worker_ws_message", "worker_ws_close", "worker_do_fetch", "worker_do_alarm", "worker_rpc", "worker_do_rpc", "worker_abort"]) {
      if (typeof ex[name] === "function") {
        handlers[name] = WebAssembly.promising(ex[name]);
      }
    }
    if (Object.keys(handlers).length === 0) {
      throw new Error("the wasm module exports no handler (worker_fetch, worker_scheduled, ...)");
    }
    // Commit only after every check passed, so a failed boot leaves the instance unstarted.
    this.ex = ex;
    this.handlers = handlers;
    this.state = BigInt(ex.worker_open());
    return this;
  }

  hasHandler(name) {
    this.start();
    return this.handlers[name] !== undefined;
  }

  // Boots the module on first use. A failed boot is logged and retried on the next call instead
  // of wedging the isolate.
  ensureStarted() {
    if (this.ex) return Promise.resolve(this);
    if (!this.bootPromise) {
      this.bootPromise = Promise.resolve()
        .then(() => this.start())
        .catch((e) => {
          this.bootPromise = null;
          throw e;
        });
    }
    return this.bootPromise;
  }

  // Applies the error policy to a failure response from the SDK: hide the detail behind a
  // generic 500 and a ray id, log the detail, or show it when exposeErrors is set.
  errorResponse(resp, request) {
    const detail = decoder.decode(resp.body);
    const ray = request?.headers?.get("cf-ray") ?? crypto.randomUUID();
    console.error(`[workers-blood] ${detail}\nray: ${ray}`);
    if (!this.exposeErrors) {
      return new Response(`Internal Server Error\nray: ${ray}\n`, {
        status: 500,
        headers: { "content-type": "text/plain; charset=utf-8" },
      });
    }
    return new Response(`${detail}\nray: ${ray}\n`, { status: resp.status, headers: resp.headers });
  }

  bootErrorResponse(e, request) {
    const ray = request?.headers?.get("cf-ray") ?? crypto.randomUUID();
    console.error(`[workers-blood] failed to start the wasm module: ${errorMessage(e)}\nray: ${ray}`);
    const body = this.exposeErrors
      ? `Internal Server Error: ${errorMessage(e)}\nray: ${ray}\n`
      : `Internal Server Error\nray: ${ray}\n`;
    return new Response(body, {
      status: 500,
      headers: { "content-type": "text/plain; charset=utf-8" },
    });
  }

  dispose() {
    if (!this.ex) return;
    this.ex.worker_close(this.state);
    this.ex = null;
  }

  // Runs one exported handler: calls `makeInput(call)` to encode the input (handles it allocates
  // belong to this call), copies it into wasm memory, awaits the promising export, drains the
  // reply with worker_out when it did not fit, and decodes the Response frame.
  async invoke(name, env, ctx, makeInput, extraArgs = [], onCall = null) {
    await this.ensureStarted();
    const fn = this.handlers[name];
    if (!fn) throw new Error(`the wasm module does not export ${name}`);
    this.env = env;
    this.ctx = ctx;
    const call = this.nextCall;
    this.nextCall = (this.nextCall + 1) & 0xffff;
    if (this.nextCall === 0) this.nextCall = 1;
    this.callCtx.set(call, ctx);
    if (onCall) onCall(call);
    const input = makeInput(call);
    const inPtr = this.alloc(input);
    let outCap = INITIAL_OUT;
    let outPtr = this.alloc(new Uint8Array(outCap));
    try {
      let needed = Number(await fn(this.state, call, ...extraArgs, inPtr, input.length, outPtr, outCap));
      if (needed > outCap) {
        this.free(outPtr, outCap);
        outCap = needed;
        outPtr = this.alloc(new Uint8Array(outCap));
        needed = Number(this.ex.worker_out(this.state, outPtr, outCap));
      }
      const streamed = this.streamResponses.get(call);
      if (streamed) return streamed;
      return decodeResponse(this.read(outPtr, needed));
    } finally {
      this.free(inPtr, input.length);
      this.free(outPtr, outCap);
      this.finishCall(call);
    }
  }

  // Drops the call's handle table and closes any stream the handler left open.
  finishCall(call) {
    const table = this.calls.get(call);
    if (table) {
      for (const h of table) {
        if (h && h.kind === HANDLE_STREAM && !h.closed) {
          h.closed = true;
          try {
            h.controller.close();
          } catch {}
        }
      }
    }
    this.calls.delete(call);
    this.headResolvers.delete(call);
    this.streamResponses.delete(call);
    this.callCtx.delete(call);
    this.callSignals.delete(call);
  }

  cache(handle) {
    const h = this.lookupHandle(handle);
    if (h.kind !== HANDLE_CACHE) throw new Error("not a cache handle");
    return h.cache;
  }

  stream(handle) {
    const h = this.lookupHandle(handle);
    if (h.kind !== HANDLE_STREAM) throw new Error("not a stream handle");
    return h;
  }

  doStub(handle) {
    const h = this.lookupHandle(handle);
    if (h.kind !== HANDLE_DO_STUB) throw new Error("not a Durable Object stub handle");
    return h.stub;
  }

  storage(stateHandle) {
    const h = this.lookupHandle(stateHandle);
    if (h.kind !== HANDLE_DO_STATE) throw new Error("not a Durable Object state handle");
    if (!h.state || !h.state.storage) throw new Error("this Durable Object has no storage");
    return h.state.storage;
  }

  // Makes the Durable Object state available to the wasm handlers (persistent handle).
  setDurableState(ctx) {
    this.doStateHandle = this.allocPersistent({ kind: HANDLE_DO_STATE, state: ctx });
    return this;
  }

  // --- handlers -------------------------------------------------------------

  async fetch(request, env = {}, ctx = {}) {
    try {
      await this.ensureStarted();
    } catch (e) {
      return this.bootErrorResponse(e, request);
    }
    if (!this.handlers?.[this.fetchHandler]) {
      return new Response("Not Found", { status: 404 });
    }
    // By default the body is buffered into Request.body. With streamRequestBody the handler
    // reads it chunk by chunk through Request.body_stream() instead.
    let body = new Uint8Array(0);
    let bodyReader = null;
    if (this.streamRequestBody && request.body != null) {
      bodyReader = request.body.getReader();
    } else {
      body = new Uint8Array(await request.arrayBuffer());
    }
    let wsHandle = 0;
    let socket = null;
    if ((request.headers.get("upgrade") ?? "").toLowerCase() === "websocket") {
      if (!this.WebSocketPair) throw new Error("WebSocketPair is not available in this runtime");
      const pair = new this.WebSocketPair();
      const [client, server] = Object.values(pair);
      wsHandle = this.allocPersistent({ kind: HANDLE_WS, server, client, accepted: false });
      socket = client;
    }
    const base = {
      method: request.method,
      url: request.url,
      headers: request.headers,
      body,
      ws: wsHandle,
    };
    let resolveHead;
    const headPromise = new Promise((r) => {
      resolveHead = r;
    });
    const extra = this.doStateHandle !== 0 ? [this.doStateHandle] : [];
    if (this.handlers.worker_abort && request.signal && typeof request.signal.addEventListener === "function") {
      request.signal.addEventListener("abort", () => this.dispatchAbort(env, ctx), { once: true });
    }
    const run = this.invoke(
      this.fetchHandler,
      env,
      ctx,
      (call) => {
        const stream = bodyReader
          ? this.allocHandle(call, { kind: HANDLE_STREAM_READ, reader: bodyReader })
          : 0;
        return encodeRequest({ ...base, stream });
      },
      extra,
      (call) => {
        this.headResolvers.set(call, resolveHead);
        this.callSignals.set(call, request.signal);
      },
    );
    const first = await Promise.race([
      run.then((resp) => ({ resp })),
      headPromise.then((streamed) => ({ streamed })),
    ]);
    if (first.streamed) {
      // A streamed response was handed out while the handler keeps running.
      if (wsHandle !== 0) this.releasePersistent(wsHandle);
      const done = run.catch((e) => console.error("streaming handler failed:", errorMessage(e)));
      if (ctx && typeof ctx.waitUntil === "function") ctx.waitUntil(done);
      return first.streamed;
    }
    const resp = first.resp;
    if (resp.status === 101) {
      if (resp.websocket) {
        // A Durable Object stub upgraded the connection; return its socket to the client.
        if (wsHandle !== 0) this.releasePersistent(wsHandle);
        const h = this.lookupHandle(resp.websocket);
        if (h.kind !== HANDLE_WS) throw new Error("the handler returned 101 with an invalid WebSocket handle");
        return this.upgradeResponse(h.server);
      }
      if (wsHandle === 0 || !this.websocket(wsHandle).accepted) {
        throw new Error("the handler returned 101 without accepting a WebSocket");
      }
      return this.upgradeResponse(socket);
    }
    if (wsHandle !== 0) this.releasePersistent(wsHandle);
    if (resp.errorDetail) return this.errorResponse(resp, request);
    const hasBody = !NULL_BODY_STATUSES.has(resp.status);
    return new Response(hasBody ? resp.body : null, { status: resp.status, headers: resp.headers });
  }

  // Runs the worker_abort export when the client disconnects. Failures are logged only.
  async dispatchAbort(env, ctx) {
    try {
      const resp = await this.invoke("worker_abort", env, ctx, () => new Uint8Array(0));
      if (resp.errorDetail) console.error("abort handler failed:", decoder.decode(resp.body));
    } catch (e) {
      console.error("abort handler threw:", errorMessage(e));
    }
  }

  // Calls the module's worker_rpc export (WorkerEntrypoint RPC method) and returns the parsed
  // JSON result.
  async rpc(method, args, env = {}, ctx = {}) {
    const w = new Writer();
    w.str(method);
    w.str(JSON.stringify(args));
    const input = w.finish();
    const resp = await this.invoke("worker_rpc", env, ctx, () => input);
    if (resp.status >= 400) throw new Error(decoder.decode(resp.body));
    const text = decoder.decode(resp.body);
    return text === "" ? null : JSON.parse(text);
  }

  // Calls the module's worker_do_rpc export (Durable Object RPC method).
  async doRpc(method, args) {
    const extra = this.doStateHandle !== 0 ? [this.doStateHandle] : [];
    const w = new Writer();
    w.str(method);
    w.str(JSON.stringify(args));
    const input = w.finish();
    const resp = await this.invoke("worker_do_rpc", this.env, this.ctx, () => input, extra);
    if (resp.status >= 400) throw new Error(decoder.decode(resp.body));
    const text = decoder.decode(resp.body);
    return text === "" ? null : JSON.parse(text);
  }

  async alarm(env = {}, ctx = {}) {
    const extra = this.doStateHandle !== 0 ? [this.doStateHandle] : [];
    const resp = await this.invoke(this.alarmHandler, env, ctx, () => new Uint8Array(0), extra);
    if (resp.status >= 400) throw new Error(decoder.decode(resp.body));
  }

  // The handle for a socket the Durable Object runtime handed to a hibernation callback.
  doWsHandle(socket) {
    let handle = this.doSocketHandles.get(socket);
    if (handle === undefined) {
      handle = this.allocPersistent({ kind: HANDLE_WS, server: socket, client: null, accepted: true });
      this.doSocketHandles.set(socket, handle);
    }
    return handle;
  }

  async dispatchWsMessage(wsHandle, data) {
    if (!this.hasHandler("worker_ws_message")) return;
    const w = new Writer();
    if (typeof data === "string") {
      w.u8(0);
      w.str(data);
    } else {
      w.u8(1);
      w.blob(toBytes(data));
    }
    const input = w.finish();
    try {
      const resp = await this.invoke("worker_ws_message", this.env, this.ctx, () => input, [wsHandle]);
      if (resp.status >= 400) console.error("websocket message handler failed:", decoder.decode(resp.body));
    } catch (e) {
      console.error("websocket message handler threw:", errorMessage(e));
    }
  }

  async dispatchWsClose(wsHandle, ev) {
    try {
      if (this.hasHandler("worker_ws_close")) {
        const w = new Writer();
        w.u16(ev?.code ?? 1005);
        w.str(ev?.reason ?? "");
        w.u8(ev?.wasClean ? 1 : 0);
        const input = w.finish();
        const resp = await this.invoke("worker_ws_close", this.env, this.ctx, () => input, [wsHandle]);
        if (resp.status >= 400) console.error("websocket close handler failed:", decoder.decode(resp.body));
      }
    } catch (e) {
      console.error("websocket close handler threw:", errorMessage(e));
    } finally {
      this.releasePersistent(wsHandle);
    }
  }

  async scheduled(controller, env = {}, ctx = {}) {
    const w = new Writer();
    w.str(controller.cron ?? "");
    w.u64(controller.scheduledTime ?? 0);
    const input = w.finish();
    const resp = await this.invoke("worker_scheduled", env, ctx, () => input);
    if (resp.status >= 400) throw new Error(decoder.decode(resp.body));
  }

  async queue(batch, env = {}, ctx = {}) {
    const resp = await this.invoke("worker_queue", env, ctx, (call) => {
      const w = new Writer();
      w.str(batch.queue ?? "");
      const messages = batch.messages ?? [];
      w.u32(messages.length);
      for (const msg of messages) {
        const handle = this.allocHandle(call, { kind: HANDLE_QUEUE_MSG, msg });
        const ts = msg.timestamp instanceof Date ? msg.timestamp.getTime() : Number(msg.timestamp ?? 0);
        const body = typeof msg.body === "string" ? encoder.encode(msg.body) : toBytes(msg.body);
        w.str(msg.id ?? "");
        w.u64(ts);
        w.u32(msg.attempts ?? 1);
        w.blob(body);
        w.u32(handle);
      }
      return w.finish();
    });
    if (resp.status >= 400) throw new Error(decoder.decode(resp.body));
  }

  async tail(events, env = {}, ctx = {}) {
    const list = events ?? [];
    const input = (() => {
      const w = new Writer();
      w.u32(list.length);
      for (const ev of list) {
        let json;
        try {
          json = JSON.stringify(ev);
        } catch {
          json = "{}";
        }
        w.str(json);
      }
      return w.finish();
    })();
    const resp = await this.invoke("worker_tail", env, ctx, () => input);
    if (resp.status >= 400) throw new Error(decoder.decode(resp.body));
  }
}

function errorMessage(e) {
  if (e instanceof Error) return e.message;
  return String(e);
}

function toBytes(value) {
  if (value instanceof Uint8Array) return value;
  if (value instanceof ArrayBuffer) return new Uint8Array(value);
  if (typeof value === "string") return encoder.encode(value);
  return new Uint8Array(value);
}

function decodeKvPutOptions(bytes) {
  const r = new Reader(bytes);
  const expiration = Number(r.u64());
  const expirationTtl = Number(r.u64());
  const metadata = r.str();
  const opts = {};
  if (expiration > 0) opts.expiration = expiration;
  if (expirationTtl > 0) opts.expirationTtl = expirationTtl;
  if (metadata !== "") opts.metadata = JSON.parse(metadata);
  return opts;
}

function decodeKvGetOptions(bytes) {
  const r = new Reader(bytes);
  const cacheTtl = r.u32();
  const opts = {};
  if (cacheTtl > 0) opts.cacheTtl = cacheTtl;
  return opts;
}

function writeR2Object(w, obj) {
  w.str(obj.key ?? "");
  w.u64(obj.size ?? 0);
  w.str(obj.etag ?? "");
  w.u64(obj.uploaded instanceof Date ? obj.uploaded.getTime() : 0);
  w.str(obj.httpMetadata ? JSON.stringify(obj.httpMetadata) : "");
  w.str(obj.customMetadata ? JSON.stringify(obj.customMetadata) : "");
}

function decodeR2PutOptions(bytes) {
  const r = new Reader(bytes);
  const httpMetadata = {};
  const contentType = r.str();
  const cacheControl = r.str();
  const contentDisposition = r.str();
  const contentEncoding = r.str();
  const contentLanguage = r.str();
  if (contentType) httpMetadata.contentType = contentType;
  if (cacheControl) httpMetadata.cacheControl = cacheControl;
  if (contentDisposition) httpMetadata.contentDisposition = contentDisposition;
  if (contentEncoding) httpMetadata.contentEncoding = contentEncoding;
  if (contentLanguage) httpMetadata.contentLanguage = contentLanguage;
  const customMetadata = r.str();
  const etagMatches = r.str();
  const etagDoesNotMatch = r.str();
  const uploadedBefore = Number(r.u64());
  const uploadedAfter = Number(r.u64());
  const opts = {};
  if (Object.keys(httpMetadata).length > 0) opts.httpMetadata = httpMetadata;
  if (customMetadata !== "") opts.customMetadata = JSON.parse(customMetadata);
  const onlyIf = {};
  if (etagMatches) onlyIf.etagMatches = etagMatches;
  if (etagDoesNotMatch) onlyIf.etagDoesNotMatch = etagDoesNotMatch;
  if (uploadedBefore > 0) onlyIf.uploadedBefore = new Date(uploadedBefore);
  if (uploadedAfter > 0) onlyIf.uploadedAfter = new Date(uploadedAfter);
  if (Object.keys(onlyIf).length > 0) opts.onlyIf = onlyIf;
  return opts;
}

function decodeR2GetOptions(bytes) {
  const r = new Reader(bytes);
  const onlyIfEtag = r.str();
  const uploadedAfter = Number(r.u64());
  const rangeOffset = Number(r.u64());
  const rangeLength = Number(r.u64());
  const suffix = Number(r.u64());
  const opts = {};
  if (onlyIfEtag) opts.onlyIf = { etagMatches: onlyIfEtag };
  if (uploadedAfter > 0) opts.onlyIf = { ...(opts.onlyIf ?? {}), uploadedAfter: new Date(uploadedAfter) };
  if (suffix > 0) opts.range = { suffix };
  else if (rangeLength > 0) opts.range = { offset: rangeOffset, length: rangeLength };
  return opts;
}

function encodeD1Result(res) {
  const w = new Writer();
  w.u8(res.success ? 1 : 0);
  w.str(JSON.stringify(res.results ?? []));
  w.str(JSON.stringify(res.meta ?? {}));
  return w.finish();
}

function decodeD1Params(bytes) {
  const r = new Reader(bytes);
  const count = r.u32();
  const values = [];
  for (let i = 0; i < count; i++) {
    const tag = r.u8();
    if (tag === 0) values.push(null);
    else if (tag === 1) values.push(Number(BigInt.asIntN(64, r.u64())));
    else if (tag === 2) values.push(r.f64());
    else if (tag === 3) values.push(r.str());
    else if (tag === 4) values.push(r.blob());
    else throw new Error(`unknown D1 parameter tag ${tag}`);
  }
  return values;
}

// Turns an encoded queue message body into Queue.send/sendBatch arguments.
function queueMessageArgs(body, contentType, delaySeconds) {
  let value;
  let type;
  if (contentType === "text") {
    value = decoder.decode(body);
    type = "text";
  } else if (contentType === "json") {
    value = JSON.parse(decoder.decode(body));
    type = "json";
  } else {
    value = body.buffer.slice(body.byteOffset, body.byteOffset + body.byteLength);
    type = "bytes";
  }
  const opts = { contentType: type };
  if (delaySeconds > 0) opts.delaySeconds = delaySeconds;
  return [value, opts];
}

// Encodes a JSON-serializable binding result as an ok reply.
function jsonReply(result) {
  const w = new Writer();
  w.str(JSON.stringify(result === undefined ? null : result));
  return replyOk(w.finish());
}
