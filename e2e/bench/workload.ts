import { strict as assert } from "node:assert";
import { join } from "node:path";
import { waitForArchive } from "../archive-fixture";
import {
  CreateBucketCommand,
  HeadObjectCommand,
  PutObjectCommand,
} from "@aws-sdk/client-s3";
import {
  advertisedPrimary,
  appliedRevision,
  nodeAddresses,
} from "../cluster-scenarios";
import {
  authToken,
  eventually,
  recoverWriter,
  repo,
  workspace,
} from "../fixtures";
import {
  addPoints,
  batchUpdate,
  checkTotals,
  getPoints,
  getUser,
  getUserWithOrders,
  placeOrder,
  scenario,
  setup,
  updateUser,
} from "./scenario";
import {
  storageConnection,
  storageScope,
  type StorageSettings,
} from "../storage";

export const benchmarkTimeout = 60 * 60 * 1000;
const { rounds, workers, loadWindowMs, userCount, ordersPerUser } = scenario;

type Samples = Record<string, number[]>;

function sample(samples: Samples, label: string, start: number) {
  (samples[label] ??= []).push(performance.now() - start);
}

export function summarize(samples: Samples) {
  return Object.fromEntries(
    Object.entries(samples).map(([label, times]) => {
      const ordered = [...times].sort((a, b) => a - b);
      const percentile = (p: number) =>
        +ordered[Math.ceil(p * ordered.length) - 1].toFixed(3);
      return [
        label,
        {
          n: times.length,
          p50_ms: percentile(0.5),
          p95_ms: percentile(0.95),
          p99_ms: percentile(0.99),
        },
      ];
    }),
  );
}

// Drain all in-flight requests before stopping members or removing objects on failure.
export async function underLoad(
  operation: (worker: number) => Promise<void>,
  clients = workers,
  durationMs = loadWindowMs,
) {
  const start = performance.now();
  let stop = false;
  const results = await Promise.allSettled(
    Array.from({ length: clients }, async (_, worker) => {
      try {
        while (!stop && performance.now() - start < durationMs) {
          await operation(worker);
        }
      } catch (error) {
        stop = true;
        throw error;
      }
    }),
  );
  for (const result of results) {
    if (result.status === "rejected") throw result.reason;
  }
  return (performance.now() - start) / 1000;
}

export async function query(
  url: string,
  sql: string,
  {
    args = [],
    local = false,
    minimum,
  }: {
    args?: (string | number)[];
    local?: boolean;
    minimum?: string;
  } = {},
) {
  const database = local ? url + "/replica" : url;
  const response = await fetch(database + "/v1/pipeline", {
    method: "POST",
    signal: AbortSignal.timeout(60_000),
    headers: {
      authorization: "Bearer " + authToken,
      "content-type": "application/json",
      ...(minimum && { "x-limebase-min-revision": minimum }),
    },
    body: JSON.stringify({
      requests: [
        {
          type: "execute",
          stmt: {
            sql,
            args: args.map((arg) => ({
              type: typeof arg === "number" ? "integer" : "text",
              value: String(arg),
            })),
          },
        },
        { type: "close" },
      ],
    }),
  });
  if (!response.ok)
    throw new Error(`HTTP ${response.status}: ${await response.text()}`);
  const { results } = await response.json();
  const error = results.find(
    (entry: { type: string }) => entry.type === "error",
  );
  if (error) throw new Error(error.error.code + ": " + error.error.message);
  const result = results[0].response.result;
  return {
    rows: result.rows.map((row: { type: string; value: string }[]) =>
      row.map((cell) => {
        if (cell.type === "text") return cell.value;
        assert.equal(cell.type, "integer");
        const value = Number(cell.value);
        assert(Number.isSafeInteger(value));
        return value;
      }),
    ) as (number | string)[][],
    changed: result.affected_row_count as number,
    revision: response.headers.get("x-limebase-commit-revision"),
  };
}

// Each iteration uses a different existing user, including the untimed warm-up.
async function measureUserRequests(primary: string, samples: Samples) {
  const profiles: [number, string][] = [];
  const orders: [number, number, string][] = [];
  const count = scenario.warmupRequests + scenario.requestsPerOperation;
  for (let i = 0; i < count; i++) {
    const id = 1 + ((i * 997) % userCount);
    const profile = [id, `User ${id}`, `user${id}@example.test`];
    const name = `Updated user ${id}`;
    const cents = 2500 + id;
    async function request(
      label: string,
      sql: string,
      args: (number | string)[],
    ) {
      const start = performance.now();
      const result = await query(primary, sql, { args });
      if (i >= scenario.warmupRequests) sample(samples, label, start);
      return result;
    }

    const reads = [
      { label: "getUser", sql: getUser, expected: [profile] },
      {
        label: "getUserWithOrders",
        sql: getUserWithOrders,
        expected: Array.from({ length: 5 }, (_, index) => [
          ...profile,
          id * ordersPerUser - index,
          1000 + id + ordersPerUser - index,
          "paid",
        ]),
      },
    ];
    const writes = [
      { label: "updateUser", sql: updateUser, args: [name, id] },
      { label: "placeOrder", sql: placeOrder, args: [id, cents] },
    ];
    // Balance all four read/write orderings over each group of four users.
    if (i % 2 === 1) reads.reverse();
    if (i % 4 >= 2) writes.reverse();
    for (const { label, sql, expected } of reads) {
      assert.deepEqual((await request(label, sql, [id])).rows, expected);
    }
    for (const { label, sql, args } of writes) {
      const result = await request(label, sql, args);
      assert.equal(result.changed, 1);
      assert(result.revision);
    }
    profiles.push([id, name]);
    orders.push([id, cents, "pending"]);
  }
  return { profiles: profiles.sort(([a], [b]) => a - b), orders };
}

async function runRound(
  env: NodeJS.ProcessEnv,
  prefix: string,
  samples: Samples,
  round: number,
) {
  const executable =
    Bun.env.LIMEBASE_BENCH_BINARY ?? join(repo, "target/release/limebase");
  const { start, root } = await workspace("perf", prefix, env, executable);
  const nodes: Awaited<ReturnType<typeof start>>[] = [];
  const [primary, replica] = nodeAddresses(2);
  async function member(
    url: string,
    directory = join(root, new URL(url).port),
  ) {
    const node = await start(
      [
        "--s3",
        "--node-url",
        url,
        ...(url === primary ? [] : ["--writer-url", primary]),
        "--cluster-local-dir",
        directory,
      ],
      {
        listen: new URL(url).host,
        replicationToken: "cluster-integration-test",
      },
    );
    nodes.push(node);
  }
  async function stop() {
    await Promise.all(nodes.map((node) => node.stop("SIGKILL")));
    nodes.length = 0;
  }

  try {
    await member(primary);
    await member(replica);
    await eventually(async () => {
      assert.equal(await advertisedPrimary(primary), primary);
      assert.equal(await advertisedPrimary(replica), primary);
    }, 120_000);
    for (const sql of setup) await query(primary, sql);
    const seedOrders = userCount * ordersPerUser;
    assert.deepEqual((await query(primary, checkTotals)).rows, [
      [userCount, 0, seedOrders],
    ]);
    const appWrites = await measureUserRequests(primary, samples);
    let hotValue = 0;
    const write = async (url: string) => {
      const result = await query(url, addPoints, { args: [1] });
      assert.equal(result.changed, 1);
      assert(result.revision);
      hotValue++;
      return result.revision;
    };
    async function read(url: string, local: boolean, revision?: string) {
      const result = await query(url, getPoints, {
        args: [1],
        local,
        minimum: revision,
      });
      assert.deepEqual(result.rows, [[hotValue]]);
    }
    for (let i = 0; i < scenario.warmupRequests; i++) await write(primary);
    await eventually(() => read(replica, true), 120_000);

    // Alternate ingress order so checkpoints and time trends do not always hit the same route.
    for (let i = 0; i < scenario.writesPerRoute; i++) {
      for (const direct of i % 2 ? [true, false] : [false, true]) {
        const startTime = performance.now();
        const revision = await write(direct ? primary : replica);
        sample(samples, direct ? "primaryWrite" : "forwardedWrite", startTime);
        if (!direct && i % 2 === 0) {
          const ack = performance.now();
          // A minimum-revision read can open the bucket snapshot. Wait for local application.
          await eventually(
            async () => {
              assert(
                BigInt((await appliedRevision(replica)) ?? 0) >=
                  BigInt(revision),
              );
            },
            60_000,
            10,
          );
          await read(replica, true, revision);
          sample(samples, "ackToReplicaRead", ack);
        }
      }
    }
    let lastBatchRevision: string | undefined;
    for (let i = 0; i < scenario.batchCommits; i++) {
      const time = performance.now();
      const result = await query(replica, batchUpdate);
      assert.equal(result.changed, 32);
      assert(result.revision);
      lastBatchRevision = result.revision;
      sample(samples, "forwarded32RowWrite", time);
    }
    await eventually(() => read(replica, true, lastBatchRevision), 120_000);
    for (let i = 0; i < scenario.readsPerRoute; i++) {
      for (const direct of i % 2 ? [true, false] : [false, true]) {
        const time = performance.now();
        await read(direct ? primary : replica, !direct);
        sample(samples, direct ? "primaryRead" : "localReplicaRead", time);
      }
    }
    let readOps = 0;
    const sequence = Array.from({ length: workers }, (_, i) => i);
    const readSeconds = await underLoad(async (worker) => {
      const id = 1 + ((sequence[worker] * 997) % userCount);
      sequence[worker] += workers;
      const time = performance.now();
      const result = await query(replica, getPoints, {
        args: [id],
        local: true,
      });
      assert.deepEqual(result.rows, [
        [id === 1 ? hotValue : id <= 33 ? scenario.batchCommits : 0],
      ]);
      sample(samples, "concurrentRead", time);
      readOps++;
    });
    // Keys above 33 are untouched by the hot-row and 32-row update phases.
    const independentCounts = Array<number>(workers).fill(0);
    async function measureWrites(independent: boolean) {
      let busy = 0;
      let committed = 0;
      const retryStart: (number | undefined)[] = Array(workers);
      const seconds = await underLoad(async (worker) => {
        const id = independent ? 34 + worker : 1;
        const time = performance.now();
        const started = (retryStart[worker] ??= time);
        try {
          const result = await query(replica, addPoints, { args: [id] });
          assert.equal(result.changed, 1);
          assert(result.revision);
          sample(
            samples,
            independent ? "independentWriteSuccess" : "concurrentWriteSuccess",
            time,
          );
          // One client retries the same increment until it receives an acknowledgement.
          sample(
            samples,
            independent ? "independentWriteWithRetries" : "hotWriteWithRetries",
            started,
          );
          retryStart[worker] = undefined;
          if (independent) independentCounts[worker]++;
          else hotValue++;
          committed++;
        } catch (err) {
          if (
            !(err instanceof Error) ||
            !err.message.startsWith("SQLITE_BUSY:")
          )
            throw err;
          busy++;
        }
      });
      assert(committed > 0);
      return { committed, busy, seconds };
    }
    // Alternate order between rounds so neither phase consistently measures a colder writer.
    const order = round % 2 ? [true, false] : [false, true];
    const first = await measureWrites(order[0]);
    const second = await measureWrites(order[1]);
    const [independent, hot] = order[0] ? [first, second] : [second, first];
    assert.equal(await advertisedPrimary(replica), primary);
    const expected = [
      [
        userCount,
        hotValue + independent.committed + 32 * scenario.batchCommits,
        seedOrders + appWrites.orders.length,
      ],
    ];
    assert.deepEqual((await query(primary, checkTotals)).rows, expected);
    await nodes.find((node) => node.url === primary)!.stop("SIGKILL");
    // A replica remains read-only while its configured writer is offline.
    const nextValue = hotValue + 1;
    await assert.rejects(
      query(replica, "UPDATE users SET loyalty_points = ? WHERE id = 1", {
        args: [nextValue],
      }),
      /HTTP 50[234]/,
    );
    const restart = performance.now();
    await member(primary);
    const result = await eventually(
      () =>
        query(replica, "UPDATE users SET loyalty_points = ? WHERE id = 1", {
          args: [nextValue],
        }),
      120_000,
    );
    const writerRestartWriteMs = performance.now() - restart;
    assert.equal(result.changed, 1);
    assert(result.revision);
    expected[0][1]++;
    assert.deepEqual((await query(replica, checkTotals)).rows, expected);
    await waitForArchive(primary, Number(result.revision));
    await stop();
    const boot = performance.now();
    const replacement = join(root, "replacement");
    await recoverWriter(
      primary,
      replacement,
      ["--s3", "--storage-prefix", prefix],
      env,
      executable,
    );
    await member(primary, replacement);
    const recovered = await eventually(async () => {
      assert.equal(await advertisedPrimary(primary), primary);
      return (await query(primary, checkTotals)).rows;
    }, 180_000);
    assert.deepEqual(recovered, expected);
    const coldRecoveryMs = performance.now() - boot;
    const counters = await query(
      primary,
      "SELECT loyalty_points FROM users WHERE id BETWEEN 34 AND ? ORDER BY id",
      { args: [33 + workers] },
    );
    assert.deepEqual(
      counters.rows,
      independentCounts.map((value) => [value]),
    );
    assert.deepEqual(
      (
        await query(
          primary,
          "SELECT id, display_name FROM users WHERE display_name LIKE 'Updated user %' ORDER BY id",
        )
      ).rows,
      appWrites.profiles,
    );
    assert.deepEqual(
      (
        await query(
          primary,
          "SELECT user_id, total_cents, status FROM orders WHERE id > ? ORDER BY id",
          { args: [seedOrders] },
        )
      ).rows,
      appWrites.orders,
    );
    return {
      readOps,
      readSeconds,
      committed: hot.committed,
      busy: hot.busy,
      writeSeconds: hot.seconds,
      independent,
      writerRestartWriteMs,
      coldRecoveryMs,
    };
  } finally {
    await stop();
  }
}

export async function benchmark(settings: StorageSettings) {
  const { bucket } = settings;
  const { client: s3, env } = storageConnection(settings);
  const samples: Samples = {};
  const runs: Awaited<ReturnType<typeof runRound>>[] = [];
  try {
    if (settings.createBucket)
      await s3.send(new CreateBucketCommand({ Bucket: bucket }));
    const scope = storageScope(s3, bucket, "bench", settings.listVersions);
    const { prefix } = scope;
    try {
      const probe = { Bucket: bucket, Key: prefix + "probe" };
      await s3.send(
        new PutObjectCommand({ ...probe, Body: new Uint8Array(64) }),
      );
      await s3.send(new HeadObjectCommand(probe));
      for (let round = 0; round < rounds; round++) {
        for (let i = 0; i < 32; i++) {
          const start = performance.now();
          const head = await s3.send(new HeadObjectCommand(probe));
          assert.equal(head.ContentLength, 64);
          sample(samples, "objectHead", start);
        }
        const result = await runRound(
          env,
          prefix + "round-" + round,
          samples,
          round,
        );
        runs.push(result);
        console.log("Round", round + 1, JSON.stringify(result));
      }
    } finally {
      await scope.clean();
    }
    const committed = runs.reduce((sum, run) => sum + run.committed, 0);
    const busy = runs.reduce((sum, run) => sum + run.busy, 0);
    const independentCommitted = runs.reduce(
      (sum, run) => sum + run.independent.committed,
      0,
    );
    const independentBusy = runs.reduce(
      (sum, run) => sum + run.independent.busy,
      0,
    );
    const result = {
      backend: settings.backend,
      milliseconds: summarize(samples),
      replicaReadsPerSecond:
        runs.reduce((sum, run) => sum + run.readOps, 0) /
        runs.reduce((sum, run) => sum + run.readSeconds, 0),
      forwardedCommitsPerSecond:
        committed / runs.reduce((sum, run) => sum + run.writeSeconds, 0),
      busyPercent: (100 * busy) / (committed + busy),
      independentCommitsPerSecond:
        independentCommitted /
        runs.reduce((sum, run) => sum + run.independent.seconds, 0),
      independentBusyPercent:
        (100 * independentBusy) / (independentCommitted + independentBusy),
      runs,
    };
    console.log(JSON.stringify(result, null, 2));
  } finally {
    s3.destroy();
  }
}
