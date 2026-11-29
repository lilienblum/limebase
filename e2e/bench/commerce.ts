// bun e2e/bench/commerce.ts   (COMMERCE_URL, optional COMMERCE_TOKEN or COMMERCE_TOKEN_FD)
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";

type Operation = "overhead" | "browse" | "history" | "checkout";
type Phase = Operation | "mixed";
type CacheState =
  "hot" | "hot-replica" | "fresh-connection" | "retained-restart";
type PhaseEvent = {
  state: "start" | "end";
  phase: Phase;
  concurrency: number;
  round: number;
  samples: number;
};
type Options = {
  url: string;
  token?: string;
  rounds?: 1 | 2 | 3;
  checkoutWriters?: number[];
  ordersPerWriterRound?: number;
  freshConnections?: boolean;
  readyReplica?: (catalogQuery: string) => Promise<string>;
  restartBeforeRequest?: (
    lastCommit: number,
  ) => Promise<{ url: string; readyMs: number }>;
  afterVerification?: (
    lastCommit: number,
    browseSql: string,
    tables: {
      customers: string;
      products: string;
      orders: string;
      lines: string;
    },
  ) => Promise<string | void>;
  onPhase?: (event: PhaseEvent) => void | Promise<void>;
};
type Statement = {
  sql: string;
  args: { type: "integer" | "text"; value: string }[];
};
type Result = {
  rows: { type: string; value: string }[][];
  affected_row_count: number;
  rows_read?: number;
  rows_written?: number;
  query_duration_ms?: number;
};
type SqlFailure = { code: string; message: string };
type ResponseEntry = {
  type: string;
  error?: SqlFailure;
  response?: {
    type: string;
    result?: Result & {
      step_results: (Result | null)[];
      step_errors: (SqlFailure | null)[];
    };
  };
};
type Sample = { operation: Operation; ms: number; sqlMs: number | null };
type Order = {
  id: number;
  customer: number;
  a: number;
  b: number;
  qty: number;
  total: number;
};

const defaultLimits = {
  httpRequests: 2900,
  jsonBytes: 6 * 1024 * 1024,
  rowsRead: 240000,
  rowsWritten: 24000,
};
const customers = 128,
  products = 96,
  seedOrders = 512,
  openingStock = 1000;
const freshConnectionSamples = 20;
const series = (n: number) => Array.from({ length: n }, (_, i) => i);
const price = (id: number) => 1000 + ((id * 173) % 3000);
const category = (id: number) => (id - 1) % 8;
function order(
  id: number,
  customer: number,
  a: number,
  b: number,
  qty: number,
): Order {
  assert.notEqual(a, b);
  return { id, customer, a, b, qty, total: price(a) * qty + price(b) };
}
function stmt(sql: string, ...args: (number | string)[]): Statement {
  return {
    sql,
    args: args.map((v) => ({
      type: typeof v === "number" ? "integer" : "text",
      value: String(v),
    })),
  };
}
function rows(result: Result): (string | number)[][] {
  return result.rows.map((row) =>
    row.map((cell) => {
      if (cell.type === "text") return cell.value;
      assert.equal(cell.type, "integer");
      const value = Number(cell.value);
      assert(Number.isSafeInteger(value));
      return value;
    }),
  );
}
export function isLoopback(url: URL) {
  return ["localhost", "127.0.0.1", "[::1]"].includes(url.hostname);
}
function endpoint(input: string) {
  const u = new URL(input.replace(/^(?:libsql|turso):\/\//, "https://"));
  assert(
    ["http:", "https:"].includes(u.protocol) &&
      !u.username &&
      !u.password &&
      !u.search &&
      !u.hash,
    "invalid database endpoint",
  );
  const loopback = isLoopback(u);
  assert(u.protocol === "https:" || loopback, "remote databases require HTTPS");
  if (!/\/v[12]\/pipeline$/.test(u.pathname))
    u.pathname =
      u.pathname.replace(/\/$/, "") +
      (loopback ? "/v1/pipeline" : "/v2/pipeline");
  return u;
}
class SqlError extends Error {
  constructor(
    readonly code: string,
    readonly step: number,
    readonly detail: string,
    readonly safeToRetry = false,
  ) {
    super(
      `SQL step ${step} failed (${/^[A-Z0-9_]+$/.test(code) ? code : "unknown"})`,
    );
  }
}
class Unconfirmed extends Error {}

// A failed step skips its successors, including COMMIT. On HTTP stream close
// the server also releases any transaction left open by a failed ROLLBACK.
function transaction(statements: Statement[]) {
  const steps = [stmt("BEGIN IMMEDIATE"), ...statements, stmt("COMMIT")].map(
    (s, i) =>
      i ? { stmt: s, condition: { type: "ok", step: i - 1 } } : { stmt: s },
  );
  const commit = steps.length - 1;
  return {
    type: "batch",
    batch: {
      steps: [
        ...steps,
        {
          stmt: stmt("ROLLBACK"),
          condition: {
            type: "and",
            conds: [
              { type: "ok", step: 0 },
              { type: "not", cond: { type: "ok", step: commit } },
            ],
          },
        },
      ],
    },
  };
}

function connection(
  target: () => URL,
  limits: typeof defaultLimits,
  token?: string,
) {
  // Limebase's v1 results serialize protocol defaults for these optional metrics.
  const reportsSqlMetrics = target().pathname.endsWith("/v2/pipeline");
  const usage = {
    httpRequests: 0,
    requestBytes: 0,
    responseBytes: 0,
    reportedRowsRead: 0,
    reportedRowsWritten: 0,
    rowReadReports: 0,
    rowWriteReports: 0,
    busyRetries: 0,
  };
  const headers: Record<string, string> = {
    "content-type": "application/json",
  };
  if (token) headers.authorization = "Bearer " + token;
  let cleanup = false;
  let lastCommit = 0;
  function budget(bodyBytes: number) {
    // Leave room for in-flight work and a final DROP transaction, including when stopping early.
    const reserve = cleanup ? 0 : 1;
    assert(
      usage.httpRequests + 1 <= limits.httpRequests - 8 * reserve,
      "request budget reached",
    );
    assert(
      usage.requestBytes + usage.responseBytes + bodyBytes <
        limits.jsonBytes - 256000 * reserve,
      "JSON byte budget reached",
    );
    assert(
      usage.reportedRowsRead <= limits.rowsRead - 20000 * reserve &&
        usage.reportedRowsWritten <= limits.rowsWritten - 8000 * reserve,
      "reported row budget reached",
    );
  }
  async function request(
    statements: Statement[],
    atomic = false,
    freshConnection = false,
    location = target(),
  ) {
    if (limits !== defaultLimits)
      assert(
        isLoopback(location),
        "extended workload requires a loopback endpoint",
      );
    const op = atomic
      ? transaction(statements)
      : { type: "execute", stmt: statements[0] };
    const body = JSON.stringify({ requests: [op, { type: "close" }] });
    const bytes = Buffer.byteLength(body);
    budget(bytes);
    usage.httpRequests++;
    usage.requestBytes += bytes;
    let entries: ResponseEntry[];
    let commitRevision: number | undefined;
    const unconfirmed = (detail = "") =>
      new Unconfirmed(
        `No confirmed ${atomic ? "transaction" : "query"} response${detail}; request was not replayed`,
      );
    const sent = performance.now();
    try {
      const response = await fetch(location, {
        method: "POST",
        headers,
        body,
        keepalive: !freshConnection,
        redirect: "error",
        signal: AbortSignal.timeout(45000),
      });
      const data = await response.text();
      usage.responseBytes += Buffer.byteLength(data);
      if (!response.ok) {
        const detail = response.headers.has("x-limebase-commit-revision")
          ? ", local commit receipt returned"
          : data === "cluster leader unavailable"
            ? ", cluster leader unavailable"
            : "";
        throw unconfirmed(` (HTTP ${response.status}${detail})`);
      }
      const revision = response.headers.get("x-limebase-commit-revision");
      if (revision !== null) {
        const value = Number(revision);
        assert(Number.isSafeInteger(value) && value > 0);
        commitRevision = value;
        lastCommit = Math.max(lastCommit, value);
      }
      entries = JSON.parse(data).results;
      assert(
        Array.isArray(entries) &&
          entries.length === 2 &&
          entries[1]?.response?.type === "close",
      );
    } catch (error) {
      if (error instanceof Unconfirmed) throw error;
      const reason = error instanceof Error ? error.name : "fetch failed";
      throw unconfirmed(
        ` (${reason} after ${Math.round(performance.now() - sent)} ms)`,
      );
    }
    const first = entries[0];
    if (first.type === "error")
      throw new SqlError(first.error!.code, -1, first.error!.message);
    const result = first.response?.result;
    assert(result, "missing statement result");
    const results = atomic ? result.step_results : [result];
    const completed = results.filter((r): r is Result => r !== null);
    let sqlMs: number | null = reportsSqlMetrics ? 0 : null;
    for (const r of reportsSqlMetrics ? completed : []) {
      if (typeof r.rows_read === "number") {
        usage.reportedRowsRead += r.rows_read;
        usage.rowReadReports++;
      }
      if (typeof r.rows_written === "number") {
        usage.reportedRowsWritten += r.rows_written;
        usage.rowWriteReports++;
      }
      sqlMs =
        sqlMs !== null && typeof r.query_duration_ms === "number"
          ? sqlMs + r.query_duration_ms
          : null;
    }
    if (atomic) {
      const i = result.step_errors.findIndex(Boolean);
      if (i >= 0) {
        const error = result.step_errors[i]!;
        const commit = statements.length + 1;
        // Replay only when the server proves BEGIN admitted no work, or a
        // pre-COMMIT failure skipped COMMIT and ROLLBACK finished successfully.
        const neverBegan =
          i === 0 &&
          results.every((r) => r == null) &&
          result.step_errors.slice(1).every((e) => e == null);
        const rolledBack =
          i > 0 &&
          i < commit &&
          results[0] != null &&
          results[commit] == null &&
          result.step_errors[commit] == null &&
          results[commit + 1] != null &&
          result.step_errors[commit + 1] == null;
        throw new SqlError(
          error.code,
          i,
          error.message,
          neverBegan || rolledBack,
        );
      }
      assert.equal(results.length, statements.length + 3);
      assert(
        results.slice(0, -1).every(Boolean) && results.at(-1) === null,
        "incomplete transaction",
      );
    }
    return {
      results: atomic ? completed.slice(1, -1) : completed,
      sqlMs,
      commitRevision,
    };
  }
  return {
    usage,
    lastCommit: () => lastCommit,
    request,
    startCleanup: () => {
      cleanup = true;
    },
  };
}
// Use the shopping driver's transaction shape and error classification for the
// untimed crash probes. Keep ambiguous requests in a separate result category.
export async function tryLocalTransaction(
  url: string,
  token: string,
  sql: string[],
) {
  const target = endpoint(url);
  assert(isLoopback(target));
  const db = connection(() => target, defaultLimits, token);
  try {
    const { results, commitRevision } = await db.request(
      sql.map((s) => stmt(s)),
      true,
    );
    assert(results.every((r) => r.affected_row_count === 1));
    assert(commitRevision, "missing commit receipt");
    return { outcome: "ack" as const };
  } catch (err) {
    if (
      err instanceof SqlError &&
      err.safeToRetry &&
      /^SQLITE_BUSY(?:_.*)?$/.test(err.code)
    )
      return { outcome: "rejected" as const };
    if (
      err instanceof Unconfirmed ||
      (err instanceof SqlError && err.code === "COMMIT_OUTCOME_UNKNOWN")
    )
      return { outcome: "unknown" as const };
    throw err;
  }
}
function latency(samples: number[]) {
  if (!samples.length) return null;
  const sorted = [...samples].sort((a, b) => a - b);
  const percentile = (p: number) =>
    +sorted[Math.ceil(sorted.length * p) - 1].toFixed(3);
  return {
    p50Ms: percentile(0.5),
    p95Ms: percentile(0.95),
    p99Ms: percentile(0.99),
  };
}

export async function runCommerce({
  url,
  token,
  onPhase,
  afterVerification,
  rounds = 3,
  checkoutWriters,
  ordersPerWriterRound,
  freshConnections = false,
  readyReplica,
  restartBeforeRequest,
}: Options) {
  assert([1, 2, 3].includes(rounds), "rounds must be 1, 2, or 3");
  const checkoutSamples = Number(Bun.env.COMMERCE_CHECKOUT_SAMPLES ?? 24);
  assert(
    Number.isInteger(checkoutSamples) &&
      checkoutSamples >= 1 &&
      checkoutSamples <= 128,
    "COMMERCE_CHECKOUT_SAMPLES must be between 1 and 128",
  );
  const counts: Record<Phase, number> = {
    overhead: 16,
    browse: 24,
    history: 24,
    checkout: checkoutSamples,
    mixed: 48,
  };
  let limits = defaultLimits;
  if (Bun.env.COMMERCE_READ_SAMPLES !== undefined) {
    const readSamples = Number(Bun.env.COMMERCE_READ_SAMPLES);
    assert(
      Number.isInteger(readSamples) && readSamples >= 1 && readSamples <= 4096,
      "COMMERCE_READ_SAMPLES must be between 1 and 4096",
    );
    assert(
      isLoopback(endpoint(url)),
      "extended workload requires a loopback endpoint",
    );
    // Each round runs both concurrency settings. Only browse also runs on a replica.
    const extraReads =
      2 *
      rounds *
      (Math.max(0, readSamples - counts.overhead) +
        (readyReplica ? 3 : 2) * Math.max(0, readSamples - counts.browse));
    counts.overhead = counts.history = counts.browse = readSamples;
    limits = {
      ...defaultLimits,
      httpRequests: defaultLimits.httpRequests + extraReads,
      jsonBytes: defaultLimits.jsonBytes + extraReads * 4096,
      rowsRead: defaultLimits.rowsRead + extraReads * 64,
    };
  }
  const writers = checkoutWriters ?? [1, 8];
  if (ordersPerWriterRound !== undefined) {
    assert(checkoutWriters && isLoopback(endpoint(url)));
    assert(
      Number.isInteger(ordersPerWriterRound) &&
        ordersPerWriterRound >= 1 &&
        ordersPerWriterRound <= 4096,
    );
  }
  const sweepSamples = (writers: number) =>
    Math.max(ordersPerWriterRound ?? checkoutSamples, 8 * writers);
  if (checkoutWriters) {
    assert(isLoopback(endpoint(url)), "writer sweeps require a local fixture");
    assert(writers.length && new Set(writers).size === writers.length);
    assert(writers.every((n) => [1, 8, 16, 32, 64].includes(n)));
    // Run at least eight transactions per worker, even at peak concurrency.
    const writes =
      rounds * writers.reduce((total, n) => total + sweepSamples(n), 0);
    limits = {
      ...limits,
      httpRequests: limits.httpRequests + writes * 2,
      jsonBytes: limits.jsonBytes + writes * 8192,
    };
  }
  const orderIdStride = Math.max(
    64,
    checkoutSamples,
    ...(checkoutWriters ?? []).map(sweepSamples),
  );
  const restartSamples = Number(Bun.env.COMMERCE_RESTART_SAMPLES ?? 20);
  assert(
    Number.isInteger(restartSamples) &&
      restartSamples >= 1 &&
      restartSamples <= 20,
    "COMMERCE_RESTART_SAMPLES must be between 1 and 20",
  );
  let target = endpoint(url);
  if (afterVerification)
    assert(
      target.protocol === "http:",
      "recovery requires a local HTTP fixture",
    );
  const db = connection(() => target, limits, token);
  const prefix = "shop_" + randomUUID().replaceAll("-", "");
  assert(/^shop_[a-f0-9]{32}$/.test(prefix));
  const c = prefix + "_customers",
    p = prefix + "_products",
    o = prefix + "_orders",
    l = prefix + "_lines";
  const marker = randomUUID().replaceAll("-", "");
  const schema = [
    `CREATE TABLE ${c}(id INTEGER PRIMARY KEY,name TEXT NOT NULL,points INTEGER NOT NULL, owner TEXT DEFAULT '${marker}')`,
    `CREATE TABLE ${p}(id INTEGER PRIMARY KEY,category INTEGER NOT NULL,name TEXT NOT NULL,price INTEGER NOT NULL,stock INTEGER NOT NULL CHECK(stock>=0))`,
    `CREATE TABLE ${o}(id INTEGER PRIMARY KEY,customer_id INTEGER NOT NULL REFERENCES ${c}(id),total INTEGER NOT NULL)`,
    `CREATE TABLE ${l}(order_id INTEGER NOT NULL REFERENCES ${o}(id),product_id INTEGER NOT NULL REFERENCES ${p}(id),qty INTEGER NOT NULL,unit_price INTEGER NOT NULL,PRIMARY KEY(order_id,product_id))`,
    `CREATE INDEX ${prefix}_browse ON ${p}(category,price,id)`,
    `CREATE INDEX ${prefix}_recent ON ${o}(customer_id,id DESC)`,
  ];
  const browseSql = `SELECT id,name,price FROM ${p} WHERE category=? AND price>=? ORDER BY price,id LIMIT 5`;
  const historySql = `SELECT o.id,c.name,o.total FROM ${c} c JOIN ${o} o ON o.customer_id=c.id WHERE c.id=? ORDER BY o.id DESC LIMIT 4`;
  const catalog = series(products).map((i) => i + 1);
  const stock = Array<number>(products).fill(openingStock);
  const points = Array<number>(customers).fill(0);
  const orders = series(seedOrders).map((i) =>
    order(
      i + 1,
      1 + (i % customers),
      1 + ((i * 11) % products),
      1 + ((i * 11 + 7) % products),
      1 + (i % 3),
    ),
  );
  for (const item of orders)
    points[item.customer - 1] += Math.floor(item.total / 100);
  const query = async (s: Statement) => (await db.request([s])).results[0];
  async function ownsSchema() {
    const entries = rows(
      await query(
        stmt("SELECT sql FROM sqlite_master WHERE type='table' AND name=?", c),
      ),
    );
    return entries.length === 1 && String(entries[0][0]).includes(marker);
  }
  async function verifyState() {
    assert.deepEqual(
      rows(await query(stmt(`SELECT id,stock FROM ${p} ORDER BY id`))),
      stock.map((v, i) => [i + 1, v]),
    );
    assert.deepEqual(
      rows(await query(stmt(`SELECT id,points FROM ${c} ORDER BY id`))),
      points.map((v, i) => [i + 1, v]),
    );
    assert.deepEqual(
      rows(await query(stmt(`SELECT count(*),sum(total) FROM ${o}`))),
      [[orders.length, orders.reduce((n, v) => n + v.total, 0)]],
    );
    assert.deepEqual(
      rows(await query(stmt(`SELECT count(*),sum(qty*unit_price) FROM ${l}`))),
      [[orders.length * 2, orders.reduce((n, v) => n + v.total, 0)]],
    );
    const sales = orders
      .slice(seedOrders)
      .flatMap((v) => [
        [v.id, v.customer, v.total, v.a, v.qty, price(v.a)],
        [v.id, v.customer, v.total, v.b, 1, price(v.b)],
      ])
      .sort((a, b) => a[0] - b[0] || a[3] - b[3]);
    assert.deepEqual(
      rows(
        await query(
          stmt(
            `SELECT o.id,o.customer_id,o.total,l.product_id,l.qty,l.unit_price FROM ${o} o JOIN ${l} l ON l.order_id=o.id WHERE o.id>? ORDER BY o.id,l.product_id`,
            seedOrders,
          ),
        ),
      ),
      sales,
    );
  }
  async function seed(table: string, columns: string, values: string[]) {
    for (let i = 0; i < values.length; i += 96) {
      const chunk = values.slice(i, i + 96);
      const result = await query(
        stmt(`INSERT INTO ${table}(${columns}) VALUES ${chunk.join(",")}`),
      );
      assert.equal(result.affected_row_count, chunk.length);
    }
  }
  const checkout = (v: Order) => [
    stmt(
      `UPDATE ${p} SET stock=stock-CASE WHEN id=? THEN ? ELSE 1 END WHERE id IN (?,?)`,
      v.a,
      v.qty,
      v.a,
      v.b,
    ),
    stmt(
      `UPDATE ${c} SET points=points+? WHERE id=?`,
      Math.floor(v.total / 100),
      v.customer,
    ),
    stmt(
      `INSERT INTO ${o}(id,customer_id,total) VALUES(?,?,?)`,
      v.id,
      v.customer,
      v.total,
    ),
    stmt(
      `INSERT INTO ${l}(order_id,product_id,qty,unit_price) VALUES(?,?,?,?),(?,?,1,?)`,
      v.id,
      v.a,
      v.qty,
      price(v.a),
      v.id,
      v.b,
      price(v.b),
    ),
  ];
  const resultSet = new Map<
    string,
    {
      phase: Phase;
      state: CacheState;
      concurrency: number;
      samples: Sample[];
      busyRetries: number;
      busyRejectionMs: number[];
      roundSamples: number[];
      seconds: number[];
      launchToResponseMs: number[];
    }
  >();
  let owned = false;
  let schemaUnconfirmed = false;
  let verified = false;
  let phaseName = "create";
  let runError: Error | undefined;
  const browsePlan: string[] = [],
    historyPlan: string[] = [];
  try {
    try {
      await db.request(
        schema.map((s) => stmt(s)),
        true,
      );
      owned = true;
    } catch (e) {
      schemaUnconfirmed =
        e instanceof Unconfirmed ||
        !(e instanceof SqlError) ||
        e.code === "COMMIT_OUTCOME_UNKNOWN";
      throw e;
    }
    phaseName = "seed";
    await seed(
      c,
      "id,name,points",
      points.map((v, i) => `(${i + 1},'Customer ${i + 1}',${v})`),
    );
    await seed(
      p,
      "id,category,name,price,stock",
      catalog.map(
        (id) =>
          `(${id},${category(id)},'Product ${id}',${price(id)},${openingStock})`,
      ),
    );
    await seed(
      o,
      "id,customer_id,total",
      orders.map((v) => `(${v.id},${v.customer},${v.total})`),
    );
    await seed(
      l,
      "order_id,product_id,qty,unit_price",
      orders.flatMap((v) => [
        `(${v.id},${v.a},${v.qty},${price(v.a)})`,
        `(${v.id},${v.b},1,${price(v.b)})`,
      ]),
    );
    phaseName = "verify rollback";
    const probe = orders[0];
    await assert.rejects(
      db.request(checkout(probe), true),
      (e: unknown) =>
        e instanceof SqlError &&
        e.step === 3 &&
        e.safeToRetry &&
        /constraint|unique|primary key/i.test(e.code + " " + e.detail),
    );
    assert.deepEqual(
      rows(
        await query(
          stmt(
            `SELECT stock FROM ${p} WHERE id IN (?,?) ORDER BY id`,
            probe.a,
            probe.b,
          ),
        ),
      ),
      [[openingStock], [openingStock]],
    );
    assert.deepEqual(
      rows(
        await query(stmt(`SELECT points FROM ${c} WHERE id=?`, probe.customer)),
      ),
      [[points[probe.customer - 1]]],
    );
    // Query plans are diagnostic; some engines omit EXPLAIN support or choose equivalent access paths.
    phaseName = "query plans";
    for (const [s, plan] of [
      [stmt("EXPLAIN QUERY PLAN " + browseSql, 0, 1100), browsePlan],
      [stmt("EXPLAIN QUERY PLAN " + historySql, 1), historyPlan],
    ] as const) {
      try {
        for (const row of rows(await query(s)))
          plan.push(String(row.at(-1)).replaceAll(prefix, "shop"));
      } catch (e) {
        if (!(e instanceof SqlError)) throw e;
      }
    }
    await query(stmt("SELECT 1"));
    const operations: Phase[] = [
      "overhead",
      "browse",
      "history",
      "checkout",
      "mixed",
    ];
    const schedule: {
      round: number;
      state: CacheState;
      clients: number[];
      phases: Phase[];
    }[] = series(rounds).map((i) => ({
      round: i + 1,
      state: "hot",
      clients: i % 2 ? [...writers].reverse() : writers,
      phases: checkoutWriters ? ["checkout"] : operations,
    }));
    if (readyReplica)
      schedule.push(
        ...series(rounds).map((i) => ({
          round: i + 1,
          state: "hot-replica" as const,
          clients: i % 2 ? [8, 1] : [1, 8],
          phases: ["browse" as const],
        })),
      );
    if (freshConnections)
      schedule.push({
        round: rounds + 1,
        state: "fresh-connection",
        clients: [1],
        phases: ["browse", "checkout"],
      });
    if (restartBeforeRequest)
      schedule.push({
        round: rounds + 2,
        state: "retained-restart",
        clients: [1],
        phases: ["browse", "checkout"],
      });
    let replica: URL | undefined;
    for (const { round, state, clients, phases } of schedule) {
      if (state === "hot-replica" && !replica) {
        replica = endpoint(await readyReplica!(browseSql));
      }
      const hot = state === "hot" || state === "hot-replica";
      for (const concurrency of clients) {
        for (const phase of phases) {
          phaseName = `${phase} c${concurrency} r${round}`;
          const key = state + phase + concurrency;
          const result = resultSet.get(key) ?? {
            phase,
            state,
            concurrency,
            launchToResponseMs: [],
            samples: [],
            busyRetries: 0,
            busyRejectionMs: [],
            roundSamples: [],
            seconds: [],
          };
          resultSet.set(key, result);
          const samplesInRound = {
            hot: checkoutWriters ? sweepSamples(concurrency) : counts[phase],
            "hot-replica": counts[phase],
            "fresh-connection": freshConnectionSamples,
            "retained-restart": restartSamples,
          }[state];
          const context = {
            phase,
            concurrency,
            round,
            samples: samplesInRound,
          };
          await onPhase?.({ state: "start", ...context });
          const retriesBefore = db.usage.busyRetries;
          const samplesBefore = result.samples.length;
          let stop = false;
          const start = performance.now();
          const workers = await Promise.allSettled(
            series(concurrency).map(async (worker) => {
              try {
                requests: for (
                  let i = worker;
                  i < samplesInRound && !stop;
                  i += concurrency
                ) {
                  const sequence = Math.floor(i / concurrency);
                  const mix = (sequence + worker) % 4;
                  const op: Operation =
                    phase === "mixed"
                      ? mix < 2
                        ? "browse"
                        : mix === 2
                          ? "history"
                          : "checkout"
                      : phase;
                  const salt =
                    sequence * 37 + round * 11 + operations.indexOf(phase) * 7;
                  const customer =
                    1 + ((worker + concurrency * salt) % customers);
                  const cat = (worker + salt) % 8,
                    floor = 1000 + ((salt * 13) % 450);
                  const a = 1 + ((worker + concurrency * salt) % products);
                  const b =
                    1 + ((worker + concurrency * (salt + 5)) % products);
                  const id =
                    seedOrders +
                    1 +
                    ((round * writers.length + writers.indexOf(concurrency)) *
                      operations.length +
                      operations.indexOf(phase)) *
                      orderIdStride +
                    i;
                  const sale = order(id, customer, a, b, 1 + (salt % 3));
                  let readyMs = 0;
                  if (state === "retained-restart") {
                    const next = await restartBeforeRequest!(db.lastCommit());
                    target = endpoint(next.url);
                    assert.equal(target.protocol, "http:");
                    readyMs = next.readyMs;
                  }
                  const since = performance.now();
                  let sqlMs: number | null;
                  if (op === "checkout") {
                    for (let attempt = 0; ; attempt++) {
                      try {
                        const r = await db.request(
                          checkout(sale),
                          true,
                          state !== "hot",
                        );
                        assert.deepEqual(
                          r.results.map((x) => x.affected_row_count),
                          [2, 1, 1, 2],
                        );
                        if (checkoutWriters)
                          assert(r.commitRevision, "missing write receipt");
                        sqlMs = r.sqlMs;
                        break;
                      } catch (e) {
                        if (
                          !(e instanceof SqlError) ||
                          !e.safeToRetry ||
                          !/^SQLITE_BUSY(?:_.*)?$/.test(e.code)
                        )
                          throw e;
                        if (attempt >= 24) {
                          if (!checkoutWriters) throw e;
                          // The server has confirmed that the transaction never
                          // committed. Account for the rejected order separately.
                          result.busyRejectionMs.push(
                            performance.now() - since,
                          );
                          continue requests;
                        }
                        db.usage.busyRetries++;
                        await Bun.sleep(
                          Math.min(1500, 10 * 2 ** attempt) *
                            (0.65 +
                              ((worker * 13 + i * 3 + attempt * 19) % 45) /
                                100),
                        );
                      }
                    }
                    result.samples.push({
                      operation: op,
                      ms: performance.now() - since,
                      sqlMs,
                    });
                    stock[a - 1] -= sale.qty;
                    stock[b - 1]--;
                    points[customer - 1] += Math.floor(sale.total / 100);
                    orders.push(sale);
                  } else {
                    const s =
                      op === "browse"
                        ? stmt(browseSql, cat, floor)
                        : op === "history"
                          ? stmt(historySql, customer)
                          : stmt("SELECT 1");
                    const r = await db.request(
                      [s],
                      false,
                      !hot,
                      state === "hot-replica" ? replica : undefined,
                    );
                    result.samples.push({
                      operation: op,
                      ms: performance.now() - since,
                      sqlMs: r.sqlMs,
                    });
                    const expected =
                      op === "browse"
                        ? catalog
                            .filter(
                              (id) =>
                                category(id) === cat && price(id) >= floor,
                            )
                            .sort((x, y) => price(x) - price(y) || x - y)
                            .slice(0, 5)
                            .map((id) => [id, `Product ${id}`, price(id)])
                        : op === "history"
                          ? orders
                              .filter((v) => v.customer === customer)
                              .sort((x, y) => y.id - x.id)
                              .slice(0, 4)
                              .map((v) => [
                                v.id,
                                `Customer ${customer}`,
                                v.total,
                              ])
                          : [[1]];
                    assert.deepEqual(rows(r.results[0]), expected);
                  }
                  if (state === "retained-restart")
                    result.launchToResponseMs.push(
                      readyMs + result.samples.at(-1)!.ms,
                    );
                }
              } catch (e) {
                stop = true;
                throw e;
              }
            }),
          );
          result.busyRetries += db.usage.busyRetries - retriesBefore;
          result.roundSamples.push(result.samples.length - samplesBefore);
          result.seconds.push(
            hot
              ? (performance.now() - start) / 1000
              : result.samples.reduce((s, sample) => s + sample.ms, 0) / 1000,
          );
          await onPhase?.({ state: "end", ...context });
          for (const worker of workers)
            if (worker.status === "rejected") throw worker.reason;
        }
      }
    }
    phaseName = "verify final data";
    await verifyState();
    if (afterVerification) {
      phaseName = "verify recovered data";
      const replacement = await afterVerification(db.lastCommit(), browseSql, {
        customers: c,
        products: p,
        orders: o,
        lines: l,
      });
      if (replacement) {
        const next = endpoint(replacement);
        assert(
          next.protocol === "http:",
          "recovery requires a local HTTP fixture",
        );
        target = next;
        owned = false;
        owned = await ownsSchema();
        assert(owned, "the replacement is missing the benchmark schema");
      }
      await verifyState();
    }
    verified = true;
  } catch (e) {
    runError = new Error(
      `${phaseName}: ${e instanceof Error ? e.message : "failed"}`,
    );
  }
  try {
    db.startCleanup();
    if (schemaUnconfirmed) owned = await ownsSchema();
    if (owned) {
      await db.request(
        [l, o, p, c].map((table) => stmt(`DROP TABLE ${table}`)),
        true,
      );
      assert.deepEqual(
        rows(
          await query(
            stmt(
              "SELECT count(*) FROM sqlite_master WHERE name IN (?,?,?,?,?,?)",
              l,
              o,
              p,
              c,
              prefix + "_browse",
              prefix + "_recent",
            ),
          ),
        ),
        [[0]],
      );
    }
  } catch (cleanupError) {
    if (!runError) throw cleanupError;
    throw new AggregateError(
      [runError, cleanupError],
      `${runError.message}. Schema cleanup also failed.`,
    );
  }
  if (runError) throw runError;
  const usage = db.usage;
  assert(
    usage.reportedRowsRead <= limits.rowsRead &&
      usage.reportedRowsWritten <= limits.rowsWritten &&
      usage.requestBytes + usage.responseBytes <= limits.jsonBytes &&
      usage.httpRequests <= limits.httpRequests,
    "resource cap exceeded",
  );
  const measurements = [...resultSet.values()].map((r) => {
    const seconds = r.seconds.reduce((a, b) => a + b);
    const summarize = (samples: Sample[]) => ({
      samples: samples.length,
      ...latency(samples.map((v) => v.ms)),
      serverSql: latency(
        samples.flatMap((v) => (v.sqlMs === null ? [] : [v.sqlMs])),
      ),
    });
    return {
      phase: r.phase,
      state: r.state,
      ...(r.launchToResponseMs.length > 0 && {
        launchToResponse: latency(r.launchToResponseMs),
      }),
      concurrency: r.concurrency,
      busyRetries: r.busyRetries,
      rejectedBusy: r.busyRejectionMs.length,
      rejectedBusyLatency: latency(r.busyRejectionMs),
      ...summarize(r.samples),
      elapsedSeconds: seconds,
      opsPerSecond: r.samples.length / seconds,
      roundOpsPerSecond: r.seconds.map((s, i) => r.roundSamples[i] / s),
      byOperation: Object.fromEntries(
        [...new Set(r.samples.map((v) => v.operation))].map((op) => {
          const samples = r.samples.filter((v) => v.operation === op);
          return [
            op,
            { ...summarize(samples), opsPerSecond: samples.length / seconds },
          ];
        }),
      ),
    };
  });
  return {
    schemaVersion: 1,
    workload: {
      customers,
      products,
      seedOrders,
      seedLines: seedOrders * 2,
      rounds,
      counts,
      ...(freshConnections && { freshConnectionSamples }),
      ...(restartBeforeRequest && { restartSamples }),
      concurrency: writers,
      queryPlans: { browse: browsePlan, history: historyPlan },
    },
    measurements,
    resources: {
      ...usage,
      reportedRowsRead: usage.rowReadReports ? usage.reportedRowsRead : null,
      reportedRowsWritten: usage.rowWriteReports
        ? usage.reportedRowsWritten
        : null,
      limits,
    },
    verification: {
      passed: verified,
      ...(afterVerification && { recoveredStateVerified: verified }),
      committedCheckouts: orders.length - seedOrders,
    },
    cleanup: "verified",
  };
}
if (import.meta.main) {
  try {
    const fd = Bun.env.COMMERCE_TOKEN_FD;
    if (fd !== undefined)
      assert(
        /^\d+$/.test(fd) && !Bun.env.COMMERCE_TOKEN,
        "choose one token source",
      );
    assert(Bun.env.COMMERCE_URL, "set COMMERCE_URL");
    const token =
      fd === undefined
        ? Bun.env.COMMERCE_TOKEN
        : readFileSync(Number(fd), "utf8").trim();
    console.log(
      JSON.stringify(
        await runCommerce({
          url: Bun.env.COMMERCE_URL,
          token,
          freshConnections: Bun.env.COMMERCE_FRESH_CONNECTIONS === "1",
        }),
        null,
        2,
      ),
    );
  } catch (e) {
    console.error(e instanceof Error ? e.message : "benchmark failed");
    process.exitCode = 1;
  }
}
