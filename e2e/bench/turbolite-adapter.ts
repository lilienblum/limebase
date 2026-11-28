// Private loopback adapter for the exact requests emitted by runCommerce.
import assert from "node:assert/strict";
import { pathToFileURL } from "node:url";
import { constants, Database, SQLiteError } from "bun:sqlite";

const env = process.env;
const path = env.TURBOLITE_BENCH_PATH;
const secret = env.TURBOLITE_BENCH_TOKEN;
const sqlite = env.LIMEBASE_BENCH_ENGINE === "sqlite";
assert(path && secret && (sqlite || env.TURBOLITE_BENCH_EXTENSION));
if (env.TURBOLITE_BENCH_SQLITE)
  Database.setCustomSQLite(env.TURBOLITE_BENCH_SQLITE);
// Keep the connection that owns the loaded VFS alive for the serving database.
const boot = sqlite ? undefined : new Database(":memory:");
function openDatabase(path: string) {
  if (!boot) return new Database(path, { create: true });
  boot.loadExtension(env.TURBOLITE_BENCH_EXTENSION!);
  const vfs = "turbolite-shopping";
  if (env.TURBOLITE_BENCH_PREFIX) {
    const prefix = env.TURBOLITE_BENCH_PREFIX;
    assert(/^limebase-bench\/[a-f0-9-]{36}\/$/.test(prefix));
    assert(
      env.TURBOLITE_BENCH_BUCKET && env.AWS_ENDPOINT_URL && env.AWS_REGION,
    );
    assert.deepEqual(
      boot
        .query("SELECT turbolite_register_s3_file_first_vfs(?,?,?,?,?,?)")
        .values(
          vfs,
          path,
          env.TURBOLITE_BENCH_BUCKET,
          prefix.slice(0, -1),
          env.AWS_ENDPOINT_URL,
          env.AWS_REGION,
        ),
      [[0]],
    );
  } else {
    assert.deepEqual(
      boot
        .query("SELECT turbolite_register_file_first_vfs(?,?)")
        .values(vfs, path),
      [[0]],
    );
  }
  const uri = pathToFileURL(path);
  uri.searchParams.set("vfs", vfs);
  return new Database(
    uri.href,
    constants.SQLITE_OPEN_READWRITE |
      constants.SQLITE_OPEN_CREATE |
      constants.SQLITE_OPEN_URI,
  );
}
const db = openDatabase(path);
if (!sqlite) db.exec("PRAGMA cache_size=0; PRAGMA page_size=65536");
db.exec("PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON");
if (sqlite) {
  const fullfsync = env.LIMEBASE_BENCH_FULLFSYNC === "1";
  assert(!fullfsync || process.platform === "darwin");
  db.exec("PRAGMA fullfsync=" + (fullfsync ? "ON" : "OFF"));
  assert.deepEqual(db.query("PRAGMA fullfsync").values(), [
    [Number(fullfsync)],
  ]);
}
assert.deepEqual(db.query("PRAGMA journal_mode=WAL").values(), [["wal"]]);
assert.deepEqual(db.query("PRAGMA synchronous").values(), [[2]]);
if (!sqlite) assert.deepEqual(db.query("PRAGMA page_size").values(), [[65536]]);
function checkpoint() {
  assert.deepEqual(db.query("PRAGMA wal_checkpoint(TRUNCATE)").values(), [
    [0, 0, 0],
  ]);
}

type Statement = {
  sql: string;
  args: { type: "integer" | "text"; value: string }[];
};
function execute(stmt: Statement) {
  const args = stmt.args.map((a) =>
    a.type === "integer" ? Number(a.value) : a.value,
  );
  const changes = db.query<{ count: number }, []>(
    "SELECT total_changes() AS count",
  );
  const before = changes.get()!.count;
  using raw = db.prepare(stmt.sql);
  const rows = raw.values(...args).map((row) =>
    row.map((value) => ({
      type: typeof value === "number" ? "integer" : "text",
      value: String(value),
    })),
  );
  return { rows, affected_row_count: changes.get()!.count - before };
}

// runCommerce sends BEGIN, a chain gated on the previous step, COMMIT, and a
// conditional ROLLBACK. Preserve the protocol's per-step proof of rollback.
function transaction(steps: { stmt: Statement }[]) {
  const commit = steps.length - 2;
  assert.equal(steps[0].stmt.sql, "BEGIN IMMEDIATE");
  assert.equal(steps[commit].stmt.sql, "COMMIT");
  assert.equal(steps[commit + 1].stmt.sql, "ROLLBACK");
  const step_results: (ReturnType<typeof execute> | null)[] = Array(
    steps.length,
  ).fill(null);
  const step_errors: ({ code: string; message: string } | null)[] = Array(
    steps.length,
  ).fill(null);
  for (let i = 0; i <= commit; i++) {
    try {
      step_results[i] = execute(steps[i].stmt);
    } catch (error) {
      if (!(error instanceof SQLiteError) || !error.code) throw error;
      step_errors[i] = { code: error.code, message: error.message };
      if (db.inTransaction)
        step_results[commit + 1] = execute(steps[commit + 1].stmt);
      break;
    }
  }
  if (step_results[commit] && env.TURBOLITE_BENCH_ACK === "checkpoint")
    checkpoint();
  return { step_results, step_errors };
}

const server = Bun.serve({
  hostname: "127.0.0.1",
  port: 0,
  idleTimeout: 60,
  async fetch(request) {
    if (
      request.method !== "POST" ||
      request.headers.get("authorization") !== `Bearer ${secret}`
    )
      return new Response(null, { status: 403 });
    const route = new URL(request.url).pathname;
    if (route === "/checkpoint") {
      checkpoint();
      return new Response("ok");
    }
    if (route === "/integrity") {
      assert.deepEqual(db.query("PRAGMA integrity_check").values(), [["ok"]]);
      return new Response("ok");
    }
    assert.equal(route, "/v1/pipeline");
    const {
      requests: [op, end],
    } = await request.json();
    assert.equal(end.type, "close");
    assert(op.type === "execute" || op.type === "batch");
    const result =
      op.type === "batch" ? transaction(op.batch.steps) : execute(op.stmt);
    return Response.json({
      results: [
        { type: "ok", response: { type: op.type, result } },
        { type: "ok", response: { type: "close" } },
      ],
    });
  },
});
process.send!(server.url.origin);
