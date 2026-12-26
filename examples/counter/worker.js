import { WorkerEntrypoint } from "cloudflare:workers";
import wasm from "./worker.wasm";
import { serve, durableObject, rpcEntrypoint } from "../../host/src/index.js";

export const Counter = durableObject(wasm, { methods: ["echo", "count"] });
export const CounterService = rpcEntrypoint(wasm, {
  baseClass: WorkerEntrypoint,
  methods: ["echo", "version"],
});
export default serve(wasm);
