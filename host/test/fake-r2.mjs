// In-memory Workers R2 bucket stand-in for Node tests.
export class FakeR2 {
  constructor() {
    this.map = new Map();
  }

  meta(key, e, include = false) {
    const m = {
      key,
      size: e.body.length,
      etag: e.etag,
      uploaded: e.uploaded,
    };
    if (include) {
      if (e.httpMetadata) m.httpMetadata = e.httpMetadata;
      if (e.customMetadata) m.customMetadata = e.customMetadata;
    }
    return m;
  }

  async put(key, value, options = {}) {
    const body = typeof value === "string" ? new TextEncoder().encode(value) : new Uint8Array(value).slice();
    const etag = `"etag-${this.map.size + 1}"`;
    const e = { body, etag, uploaded: new Date(), httpMetadata: options.httpMetadata, customMetadata: options.customMetadata };
    this.map.set(key, e);
    return this.meta(key, e, true);
  }

  async get(key) {
    const e = this.map.get(key);
    if (!e) return null;
    const meta = this.meta(key, e, true);
    return { ...meta, arrayBuffer: async () => e.body.buffer.slice(e.body.byteOffset, e.body.byteOffset + e.body.byteLength) };
  }

  async head(key) {
    const e = this.map.get(key);
    return e ? this.meta(key, e, true) : null;
  }

  async delete(key) {
    this.map.delete(key);
  }

  async list(options = {}) {
    const prefix = options.prefix ?? "";
    const limit = options.limit ?? 1000;
    const include = (options.include ?? []).includes("httpMetadata");
    const names = [...this.map.keys()].filter((k) => k.startsWith(prefix)).sort();
    const start = options.cursor ? Number(options.cursor) : 0;
    const page = names.slice(start, start + limit);
    const truncated = start + page.length < names.length;
    return {
      objects: page.map((k) => this.meta(k, this.map.get(k), include)),
      truncated,
      cursor: truncated ? String(start + page.length) : undefined,
      delimitedPrefixes: [],
    };
  }
}
