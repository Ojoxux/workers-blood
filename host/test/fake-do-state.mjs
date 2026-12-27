// In-memory Durable Object state stand-in for Node tests: storage with alarms.
export class FakeDOState {
  constructor() {
    this.map = new Map();
    this.alarm = null;
    this.sockets = [];
    this.storage = {
      get: async (key) => {
        const v = this.map.get(String(key));
        return v === undefined ? undefined : structuredClone(v);
      },
      put: async (key, value) => {
        this.map.set(String(key), structuredClone(value));
      },
      delete: async (key) => {
        this.map.delete(String(key));
      },
      deleteAll: async () => {
        this.map.clear();
      },
      list: async (options = {}) => {
        const prefix = options.prefix ?? "";
        let keys = [...this.map.keys()].filter((k) => k.startsWith(prefix)).sort();
        if (options.reverse) keys = keys.reverse();
        if (options.limit) keys = keys.slice(0, options.limit);
        const out = new Map();
        for (const k of keys) out.set(k, structuredClone(this.map.get(k)));
        return out;
      },
      getAlarm: async () => this.alarm,
      setAlarm: async (time) => {
        this.alarm = time;
      },
      deleteAlarm: async () => {
        this.alarm = null;
      },
    };
  }

  acceptWebSocket(socket) {
    this.sockets.push(socket);
  }

  getWebSockets() {
    return this.sockets;
  }
}
