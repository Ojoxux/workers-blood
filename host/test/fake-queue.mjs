// In-memory Queue producer stand-in and batch helper for Node tests.
export class FakeQueue {
  constructor() {
    this.sent = [];
  }

  async send(body, options = {}) {
    this.sent.push({ body, ...options });
  }

  async sendBatch(items) {
    for (const item of items) this.sent.push(item);
  }
}

export function fakeBatch(queue, bodies) {
  const state = { acked: [], retried: [] };
  const messages = bodies.map((body, i) => ({
    id: `msg-${i}`,
    timestamp: new Date(1700000000000 + i),
    attempts: 1,
    body,
    ack() {
      state.acked.push(`msg-${i}`);
    },
    retry(options) {
      state.retried.push({ id: `msg-${i}`, delay: options?.delaySeconds ?? 0 });
    },
  }));
  return { batch: { queue, messages }, state };
}
