// Wire codec shared with pkg/workers/wire.blood: little-endian integers, u32 length prefixes.

const encoder = new TextEncoder();
const decoder = new TextDecoder();

export class Writer {
  constructor() {
    this.chunks = [];
    this.length = 0;
  }

  bytes(b) {
    this.chunks.push(b);
    this.length += b.length;
  }

  u8(v) {
    this.bytes(new Uint8Array([v & 0xff]));
  }

  u16(v) {
    const b = new Uint8Array(2);
    new DataView(b.buffer).setUint16(0, v & 0xffff, true);
    this.bytes(b);
  }

  u32(v) {
    const b = new Uint8Array(4);
    new DataView(b.buffer).setUint32(0, v >>> 0, true);
    this.bytes(b);
  }

  u64(v) {
    const b = new Uint8Array(8);
    new DataView(b.buffer).setBigUint64(0, BigInt.asUintN(64, BigInt(v)), true);
    this.bytes(b);
  }

  f64(v) {
    const b = new Uint8Array(8);
    new DataView(b.buffer).setFloat64(0, v, true);
    this.bytes(b);
  }

  blob(b) {
    this.u32(b.length);
    this.bytes(b);
  }

  str(s) {
    this.blob(encoder.encode(s));
  }

  finish() {
    const out = new Uint8Array(this.length);
    let at = 0;
    for (const c of this.chunks) {
      out.set(c, at);
      at += c.length;
    }
    return out;
  }
}

export class Reader {
  constructor(bytes) {
    this.bytes = bytes;
    this.view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    this.pos = 0;
  }

  need(n) {
    if (this.pos + n > this.bytes.length) {
      throw new Error(`truncated wire data: need ${n} bytes at ${this.pos}`);
    }
  }

  u8() {
    this.need(1);
    return this.bytes[this.pos++];
  }

  u16() {
    this.need(2);
    const v = this.view.getUint16(this.pos, true);
    this.pos += 2;
    return v;
  }

  u32() {
    this.need(4);
    const v = this.view.getUint32(this.pos, true);
    this.pos += 4;
    return v;
  }

  u64() {
    this.need(8);
    const v = this.view.getBigUint64(this.pos, true);
    this.pos += 8;
    return v;
  }

  f64() {
    this.need(8);
    const v = this.view.getFloat64(this.pos, true);
    this.pos += 8;
    return v;
  }

  blob() {
    const n = this.u32();
    this.need(n);
    const out = this.bytes.slice(this.pos, this.pos + n);
    this.pos += n;
    return out;
  }

  str() {
    return decoder.decode(this.blob());
  }

  done() {
    return this.pos === this.bytes.length;
  }
}

export function encodeHeaders(w, headers) {
  const entries = [...headers];
  w.u32(entries.length);
  for (const [name, value] of entries) {
    w.str(name);
    w.str(value);
  }
}

export function decodeHeaders(r) {
  const count = r.u32();
  const headers = new Headers();
  for (let i = 0; i < count; i++) {
    const name = r.str();
    const value = r.str();
    headers.append(name, value);
  }
  return headers;
}

export function encodeRequest(req) {
  const w = new Writer();
  w.str(req.method);
  w.str(req.url);
  encodeHeaders(w, req.headers);
  w.blob(req.body);
  w.u32(req.ws ?? 0);
  w.u32(req.stream ?? 0);
  return w.finish();
}

export function decodeRequest(bytes) {
  const r = new Reader(bytes);
  const method = r.str();
  const url = r.str();
  const headers = decodeHeaders(r);
  const body = r.blob();
  return { method, url, headers, body };
}

export function encodeResponse(resp) {
  const w = new Writer();
  w.u16(resp.status);
  encodeHeaders(w, resp.headers ?? new Headers());
  w.blob(resp.body);
  w.u32(resp.websocket ?? 0);
  w.u8(resp.errorDetail ? 1 : 0);
  return w.finish();
}

export function decodeResponse(bytes) {
  const r = new Reader(bytes);
  const status = r.u16();
  const headers = decodeHeaders(r);
  const body = r.blob();
  const websocket = r.done() ? 0 : r.u32();
  const errorDetail = r.done() ? false : r.u8() !== 0;
  return { status, headers, body, websocket, errorDetail };
}

// Host reply envelopes: tag 0 = ok + payload, 1 = error + message, 2 = none.
export const REPLY_OK = 0;
export const REPLY_ERR = 1;
export const REPLY_NONE = 2;

export function replyOk(payload) {
  const w = new Writer();
  w.u8(REPLY_OK);
  w.bytes(payload);
  return w.finish();
}

export function replyNone() {
  return new Uint8Array([REPLY_NONE]);
}

export function replyErr(message) {
  const w = new Writer();
  w.u8(REPLY_ERR);
  w.str(message);
  return w.finish();
}

export function decodeReply(envelope) {
  const r = new Reader(envelope);
  const tag = r.u8();
  if (tag === REPLY_OK) return { ok: true, payload: envelope.slice(1) };
  if (tag === REPLY_NONE) return { ok: true, payload: null };
  if (tag === REPLY_ERR) return { ok: false, message: r.str() };
  throw new Error(`unknown reply tag ${tag}`);
}
