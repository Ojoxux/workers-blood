// Canned D1 stand-in for Node tests: records each prepared statement and its bound values.
export class FakeD1 {
  constructor() {
    this.log = [];
  }

  prepare(sql) {
    const log = this.log;
    const make = (params) => ({
      async all() {
        log.push({ op: "all", sql, params });
        return { success: true, results: [{ sql, params }], meta: { changes: 0, duration: 0.5 } };
      },
      async run() {
        log.push({ op: "run", sql, params });
        return { success: true, results: [], meta: { changes: 1, last_row_id: 7 } };
      },
      async first() {
        log.push({ op: "first", sql, params });
        if (sql.includes("empty")) return null;
        return { sql, params };
      },
      async raw() {
        log.push({ op: "raw", sql, params });
        return [[1, "a"], [2, "b"]];
      },
      bind(...values) {
        return make(values);
      },
    });
    return make([]);
  }

  async batch(stmts) {
    const out = [];
    for (const s of stmts) out.push(await s.run());
    return out;
  }

  async exec(sql) {
    this.log.push({ op: "exec", sql });
    return { count: 3, duration: 1.25 };
  }
}
