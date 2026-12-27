// Minimal WebSocketPair stand-in for Node tests. server.send() delivers to the peer's message
// listeners; client.send() delivers to the server.
class FakeSocket {
  constructor() {
    this.listeners = new Map();
    this.accepted = false;
    this.sent = [];
    this.received = [];
    this.closed = null;
  }

  accept() {
    this.accepted = true;
  }

  addEventListener(type, fn) {
    if (!this.listeners.has(type)) this.listeners.set(type, []);
    this.listeners.get(type).push(fn);
  }

  emit(type, ev) {
    if (type === "message") this.received.push(ev.data);
    for (const fn of this.listeners.get(type) ?? []) fn(ev);
  }

  send(data) {
    this.sent.push(data);
    this.peer.emit("message", { data });
  }

  close(code = 1000, reason = "") {
    this.closed = { code, reason };
    this.peer.emit("close", { code, reason, wasClean: true });
  }
}

export class FakeWebSocketPair {
  constructor() {
    const client = new FakeSocket();
    const server = new FakeSocket();
    client.peer = server;
    server.peer = client;
    return { 0: client, 1: server };
  }
}
