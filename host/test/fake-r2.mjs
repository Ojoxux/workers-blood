// In-memory Workers R2 bucket stand-in for Node tests.
export class FakeR2 {
  constructor() {
    this.map = new Map();
  }

  meta(key, e, include = false) {
    const m = { key, size: e.body.length, etag: e.etag, uploaded: e.uploaded };
    if (include) {
      if (e.httpMetadata) m.httpMetadata = e.httpMetadata;
      if (e.customMetadata) m.customMetadata = e.customMetadata;
    }
    return m;
  }

  checkOnlyIf(onlyIf, current) {
    if (!onlyIf) return;
    if (onlyIf.etagMatches !== undefined && (!current || current.etag !== onlyIf.etagMatches)) {
      throw new Error("precondition failed: etagMatches");
    }
    if (onlyIf.etagDoesNotMatch !== undefined && current && current.etag === onlyIf.etagDoesNotMatch) {
      throw new Error("precondition failed: etagDoesNotMatch");
    }
  }

  async put(key, value, options = {}) {
    this.checkOnlyIf(options.onlyIf, this.map.get(key));
    const body = typeof value === "string" ? new TextEncoder().encode(value) : new Uint8Array(value).slice();
    const etag = `"etag-${this.map.size + 1}"`;
    const e = { body, etag, uploaded: new Date(), httpMetadata: options.httpMetadata, customMetadata: options.customMetadata };
    this.map.set(key, e);
    return this.meta(key, e, true);
  }

  async get(key, options = {}) {
    const e = this.map.get(key);
    if (!e) return null;
    if (options.onlyIf?.etagMatches !== undefined && e.etag !== options.onlyIf.etagMatches) return null;
    let body = e.body;
    if (options.range) {
      if (options.range.suffix !== undefined) body = body.slice(Math.max(0, body.length - options.range.suffix));
      else body = body.slice(options.range.offset ?? 0, (options.range.offset ?? 0) + (options.range.length ?? body.length));
    }
    const meta = this.meta(key, e, true);
    return { ...meta, size: body.length, arrayBuffer: async () => body.buffer.slice(body.byteOffset, body.byteOffset + body.byteLength) };
  }

  async head(key) {
    const e = this.map.get(key);
    return e ? this.meta(key, e, true) : null;
  }

  async delete(key) {
    for (const k of Array.isArray(key) ? key : [key]) this.map.delete(k);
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
