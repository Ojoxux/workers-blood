import wasm from "./worker.wasm";
import { serve } from "../../host/src/index.js";

export default serve(wasm);
