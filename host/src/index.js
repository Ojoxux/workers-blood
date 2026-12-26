// Workers entry helper: `export default serve(wasmModule)`.

import { WorkerInstance } from "./instance.js";

// Returns a Workers default export backed by the given WebAssembly.Module.
export function serve(module, options = {}) {
  const instance = new WorkerInstance(module, options);
  return {
    async fetch(request, env, ctx) {
      return instance.fetch(request, env, ctx);
    },
  };
}

export { WorkerInstance };
