// Workers entry helper: `export default serve(wasmModule)`.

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

export { WorkerInstance };
