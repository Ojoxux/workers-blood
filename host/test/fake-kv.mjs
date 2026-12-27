// In-memory Workers KV stand-in for Node tests. Implements the subset the host calls.
export class FakeKV {
  constructor() {
    this.map = new Map();
    this.lastGetOptions = null;
  }

  async get(key, options = "text") {
    this.lastGetOptions = options;
    const type = typeof options === "string" ? options : options.type ?? "text";
    const e = this.map.get(key);
    if (!e) return null;
    if (type === "arrayBuffer") return e.value.buffer.slice(e.value.byteOffset, e.value.byteOffset + e.value.byteLength);
    return new TextDecoder().decode(e.value);
  }

  async getWithMetadata(key, options = "text") {
    this.lastGetOptions = options;
    const type = typeof options === "string" ? options : options.type ?? "text";
    const e = this.map.get(key);
    if (!e) return { value: null, metadata: null };
    const value = type === "arrayBuffer"
      ? e.value.buffer.slice(e.value.byteOffset, e.value.byteOffset + e.value.byteLength)
      : new TextDecoder().decode(e.value);
    return { value, metadata: e.metadata ?? null };
  }

  async put(key, value, options = {}) {
    const bytes = typeof value === "string" ? new TextEncoder().encode(value) : new Uint8Array(value);
    this.map.set(key, { value: bytes.slice(), metadata: options.metadata ?? null });
  }

  async delete(key) {
    this.map.delete(key);
  }

  async list(options = {}) {
    const prefix = options.prefix ?? "";
    const limit = options.limit ?? 1000;
    const names = [...this.map.keys()].filter((k) => k.startsWith(prefix)).sort();
    const start = options.cursor ? Number(options.cursor) : 0;
    const page = names.slice(start, start + limit);
    const done = start + page.length >= names.length;
    return {
      keys: page.map((name) => ({ name, metadata: this.map.get(name).metadata })),
      list_complete: done,
      cursor: done ? undefined : String(start + page.length),
    };
  }
}
