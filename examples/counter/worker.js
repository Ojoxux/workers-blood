import wasm from "./worker.wasm";
import { serve, durableObject } from "../../host/src/index.js";

export const Counter = durableObject(wasm);
export default serve(wasm);
