// Workers entry helpers:
//   export default serve(wasmModule);                       // Worker (fetch, scheduled, queue, tail)
//   export const Room = durableObject(wasmModule);          // Durable Object class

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

// Returns a Durable Object class backed by the module's worker_do_fetch / worker_do_alarm
// exports. Each Durable Object instance gets its own wasm instance and state handle.
export function durableObject(module, options = {}) {
  return class BloodDurableObject {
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
}

export { WorkerInstance };
