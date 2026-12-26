// Workers entry helpers:
//   export default serve(wasmModule);                       // Worker (fetch, scheduled, queue, tail)
//   export const Room = durableObject(wasmModule);          // Durable Object class
//   export const Api = rpcEntrypoint(wasmModule, {...});    // WorkerEntrypoint class with RPC methods

import { WorkerInstance } from "./instance.js";

// Returns a Workers default export backed by the given WebAssembly.Module. Only the handlers the
// wasm module exports are present on the returned object.
export function serve(module, options = {}) {
  const instance = new WorkerInstance(module, options);
  const worker = {};
  if (instance.hasHandler("worker_fetch")) {
    worker.fetch = (request, env, ctx) => instance.fetch(request, env, ctx);
  }
  if (instance.hasHandler("worker_scheduled")) {
    worker.scheduled = (controller, env, ctx) => instance.scheduled(controller, env, ctx);
  }
  if (instance.hasHandler("worker_queue")) {
    worker.queue = (batch, env, ctx) => instance.queue(batch, env, ctx);
  }
  if (instance.hasHandler("worker_tail")) {
    worker.tail = (events, env, ctx) => instance.tail(events, env, ctx);
  }
  return worker;
}

// Adds prototype methods that forward RPC calls to `call(self, name, args)`.
function defineRpcMethods(cls, methods, call) {
  for (const name of methods) {
    Object.defineProperty(cls.prototype, name, {
      async value(...args) {
        return call(this, name, args);
      },
      writable: true,
      configurable: true,
    });
  }
  return cls;
}

// Returns a Durable Object class backed by the module's worker_do_fetch / worker_do_alarm
// exports. Each Durable Object instance gets its own wasm instance and state handle.
// `options.methods` names RPC methods dispatched to the worker_do_rpc export.
export function durableObject(module, options = {}) {
  const methods = options.methods ?? [];
  const cls = class BloodDurableObject {
    constructor(ctx, env) {
      this.ctx = ctx;
      this.env = env;
      this.instance = new WorkerInstance(module, {
        ...options,
        fetchHandler: "worker_do_fetch",
        alarmHandler: "worker_do_alarm",
      });
      this.instance.start();
      this.instance.setDurableState(ctx);
    }

    fetch(request) {
      return this.instance.fetch(request, this.env, this.ctx);
    }

    alarm() {
      return this.instance.alarm(this.env, this.ctx);
    }

    // Durable Object WebSocket hibernation callbacks (ctx.acceptWebSocket).
    webSocketMessage(ws, message) {
      return this.instance.dispatchWsMessage(this.instance.doWsHandle(ws), message);
    }

    webSocketClose(ws, code, reason, wasClean) {
      return this.instance.dispatchWsClose(this.instance.doWsHandle(ws), { code, reason, wasClean });
    }

    webSocketError(ws, error) {
      console.error("websocket error:", error?.message ?? error);
    }
  };
  return defineRpcMethods(cls, methods, (self, name, args) => self.instance.doRpc(name, args));
}

// Returns a WorkerEntrypoint class backed by the module. `options.baseClass` is the
// WorkerEntrypoint class from "cloudflare:workers" (the module is imported lazily so Node tests
// can pass a plain class); `options.methods` names the RPC methods dispatched to the module's
// worker_rpc export. HTTP requests go to the module's worker_fetch export.
export function rpcEntrypoint(module, options = {}) {
  const Base = options.baseClass ?? class {};
  const methods = options.methods ?? [];
  const cls = class BloodEntrypoint extends Base {
    constructor(ctx, env) {
      super(ctx, env);
      this.ctx = ctx;
      this.env = env;
      this.instance = new WorkerInstance(module, options);
      this.instance.start();
    }

    fetch(request) {
      return this.instance.fetch(request, this.env, this.ctx);
    }
  };
  return defineRpcMethods(cls, methods, (self, name, args) =>
    self.instance.rpc(name, args, self.env, self.ctx),
  );
}

export { WorkerInstance };
