import { test } from "bun:test";
import assert from "node:assert/strict";
import { join } from "node:path";
import { CreateBucketCommand } from "@aws-sdk/client-s3";
import { clusterWorkspace, nodeAddresses } from "../cluster-scenarios";
import { eventually, repo, workspace } from "../fixtures";
import { storageConnection } from "../storage";
import { withRustFS } from "./rustfs";
import { addPoints, getUser, scenario, setup } from "./scenario";
import { query, summarize, underLoad } from "./workload";

const binary =
  Bun.env.LIMEBASE_BENCH_BINARY ?? join(repo, "target/release/limebase");
const clients = 8;
const rounds = 3;
const hotWindowMs = 10_000;
const restartsPerOperation = 20;

async function persistentServer(env?: NodeJS.ProcessEnv) {
  if (!env) {
    const local = await workspace("rates", "app", Bun.env, binary);
    return () => local.start(["--data-dir", join(local.root, "store")]);
  }
  const { startNode } = await clusterWorkspace("rates", [], env, "", binary);
  const [url] = nodeAddresses(1);
  return async () => {
    const node = await startNode(url);
    await eventually(
      async () => {
        const response = await fetch(url + "/ready/primary");
        assert.equal(response.status, 204);
      },
      60_000,
      5,
    );
    return node;
  };
}

async function runRates(backend: string, env?: NodeJS.ProcessEnv) {
  const start = await persistentServer(env);
  let node = await start();
  for (const sql of setup) await query(node.url, sql);
  const counters = Array<number>(clients).fill(0);
  const receipts = new Set<string>();
  let busyRetries = 0;
  async function write(worker: number) {
    const deadline = performance.now() + 60_000;
    for (;;) {
      try {
        const result = await query(node.url, addPoints, { args: [worker + 1] });
        assert.equal(result.changed, 1);
        assert(result.revision && !receipts.has(result.revision));
        receipts.add(result.revision);
        counters[worker]++;
        return;
      } catch (error) {
        if (
          !(error instanceof Error) ||
          !error.message.startsWith("SQLITE_BUSY:") ||
          performance.now() >= deadline
        )
          throw error;
        busyRetries++;
      }
    }
  }
  let reads = 0;
  async function read() {
    const id = 1 + ((reads++ * 997) % scenario.userCount);
    const { rows } = await query(node.url, getUser, { args: [id] });
    assert.deepEqual(rows, [[id, `User ${id}`, `user${id}@example.test`]]);
  }

  // Give each binary the same durable history before measuring restarts.
  for (let n = 0; n < 8; n++)
    await Promise.all(
      Array.from({ length: clients }, (_, worker) => write(worker)),
    );
  const cold = {
    read: { ready: [] as number[], sql: [] as number[], total: [] as number[] },
    write: {
      ready: [] as number[],
      sql: [] as number[],
      total: [] as number[],
    },
  };
  for (let i = 0; i < restartsPerOperation; i++) {
    for (const op of ["read", "write"] as const) {
      await node.stop("SIGKILL");
      const launch = performance.now();
      node = await start(); // Retain the drive, bucket, and cluster identity.
      const ready = performance.now();
      if (op === "read") await read();
      else await write(i % clients);
      const end = performance.now();
      cold[op].ready.push(ready - launch);
      cold[op].sql.push(end - ready);
      cold[op].total.push(end - launch);
    }
  }

  const hot = {
    read: [] as { count: number; seconds: number }[],
    write: [] as { count: number; seconds: number }[],
  };
  for (let round = 0; round < rounds; round++) {
    const ops = ["read", "write"] as const;
    for (const op of round % 2 ? [...ops].reverse() : ops) {
      const run = op === "read" ? read : write;
      await Promise.all(
        Array.from({ length: clients }, (_, worker) => run(worker)),
      );
      let count = 0;
      const seconds = await underLoad(
        async (worker) => {
          await run(worker);
          count++;
        },
        clients,
        hotWindowMs,
      );
      hot[op].push({ count, seconds });
    }
  }

  await node.stop("SIGKILL");
  node = await start();
  const { rows } = await query(
    node.url,
    "SELECT id, loyalty_points FROM users WHERE id <= ? ORDER BY id",
    { args: [clients] },
  );
  assert.deepEqual(
    rows,
    counters.map((n, i) => [i + 1, n]),
  );
  assert.equal(
    receipts.size,
    counters.reduce((total, n) => total + n, 0),
  );
  assert.deepEqual((await query(node.url, "PRAGMA integrity_check")).rows, [
    ["ok"],
  ]);
  await node.stop("SIGKILL");

  const rate = (ms: number[]) =>
    (1000 * ms.length) / ms.reduce((a, b) => a + b, 0);
  const result = (op: "read" | "write") => ({
    coldFirstRequestPerSecond: rate(cold[op].sql),
    coldLaunchToResponsePerSecond: rate(cold[op].total),
    coldMs: summarize(cold[op]),
    hotPerSecond:
      hot[op].reduce((n, v) => n + v.count, 0) /
      hot[op].reduce((n, v) => n + v.seconds, 0),
    hotRounds: hot[op],
  });
  console.log(
    JSON.stringify(
      {
        backend,
        clients,
        restartsPerOperation,
        coldState:
          "first operation after restarting the writer on its retained disk",
        read: result("read"),
        write: result("write"),
        verifiedReceipts: receipts.size,
        busyRetries,
      },
      null,
      2,
    ),
  );
}

test(
  "retained-drive SQL throughput on local storage",
  () => runRates("local"),
  600_000,
);
test(
  "retained-drive SQL throughput on a bucket primary",
  () =>
    withRustFS(async (settings) => {
      const { client, env } = storageConnection(settings);
      try {
        await client.send(new CreateBucketCommand({ Bucket: settings.bucket }));
        await runRates(settings.backend, env);
      } finally {
        client.destroy();
      }
    }),
  600_000,
);
