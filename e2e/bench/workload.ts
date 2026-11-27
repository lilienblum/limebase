import { strict as assert } from "node:assert";
import { join } from "node:path";
import {
  CreateBucketCommand,
  HeadObjectCommand,
  PutObjectCommand,
} from "@aws-sdk/client-s3";
import { advertisedLeader, nodeAddresses } from "../cluster-scenarios";
import { authToken, eventually, repo, workspace } from "../fixtures";
import {
  storageConnection,
  storageScope,
  type StorageSettings,
} from "../storage";

export const benchmarkTimeout = 60 * 60 * 1000;
const rounds = 3;
const workers = 8;
const loadWindowMs = 10_000;
const hotRow = "SELECT v, length(payload) FROM bench WHERE id=1";
const update = "UPDATE bench SET v=v+1 WHERE id=1";
const coldCheck = "SELECT count(*), sum(v), sum(length(payload)) FROM bench";

type Samples = Record<string, number[]>;

function sample(samples: Samples, label: string, start: number) {
  (samples[label] ??= []).push(performance.now() - start);
}

function summarize(samples: Samples) {
  return Object.fromEntries(
    Object.entries(samples).map(([label, times]) => {
      const ordered = [...times].sort((a, b) => a - b);
      const percentile = (p: number) =>
        +ordered[Math.ceil(p * ordered.length) - 1].toFixed(3);
      return [
        label,
        { n: times.length, p50_ms: percentile(0.5), p95_ms: percentile(0.95) },
      ];
    }),
  );
}

// Drain all in-flight requests before stopping members or removing objects on failure.
async function underLoad(operation: (worker: number) => Promise<void>) {
  const start = performance.now();
  let stop = false;
  const results = await Promise.allSettled(
    Array.from({ length: workers }, async (_, worker) => {
      try {
        while (!stop && performance.now() - start < loadWindowMs) {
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

async function query(
  url: string,
  sql: string,
  local = false,
  minimum?: string,
) {
  const response = await fetch(url + "/v3/pipeline", {
    method: "POST",
    signal: AbortSignal.timeout(60_000),
    headers: {
      authorization: "Bearer " + authToken,
      "content-type": "application/json",
      ...(local && { "x-limebase-read": "local" }),
      ...(minimum && { "x-limebase-min-revision": minimum }),
    },
    body: JSON.stringify({
      requests: [{ type: "execute", stmt: { sql } }, { type: "close" }],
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
    rows: result.rows.map((row: { value: string }[]) =>
      row.map((cell) => Number(cell.value)),
    ) as number[][],
    changed: result.affected_row_count as number,
    revision: response.headers.get("x-limebase-commit-revision"),
  };
}

async function runRound(
  env: NodeJS.ProcessEnv,
  prefix: string,
  samples: Samples,
) {
  const { start, root } = await workspace(
    "perf",
    prefix,
    env,
    join(repo, "target/release/limebase"),
  );
  const nodes: Awaited<ReturnType<typeof start>>[] = [];
  const [a, b, cold] = nodeAddresses(3);
  async function member(url: string, peer?: string) {
    const node = await start(
      [
        "--s3",
        "--incremental",
        "--node-url",
        url,
        "--cluster-local-dir",
        join(root, new URL(url).port),
        ...(peer ? ["--peer", peer] : []),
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
    await member(a, b);
    await member(b, a);
    const leader = await eventually(async () => {
      const [first, second] = await Promise.all([a, b].map(advertisedLeader));
      assert(first && first === second && [a, b].includes(first));
      return first;
    }, 120_000);
    const replica = leader === a ? b : a;
    await query(
      leader,
      "CREATE TABLE bench(id INTEGER PRIMARY KEY, v INTEGER, payload BLOB)",
    );
    await query(
      leader,
      "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<2048) INSERT INTO bench SELECT i,0,randomblob(512) FROM n",
    );
    let hotValue = 0;
    const write = async (url: string) => {
      const result = await query(url, update);
      assert.equal(result.changed, 1);
      assert(result.revision);
      hotValue++;
      return result.revision;
    };
    async function read(url: string, local: boolean, revision?: string) {
      const result = await query(url, hotRow, local, revision);
      assert.deepEqual(result.rows, [[hotValue, 512]]);
    }
    for (let i = 0; i < 5; i++) await write(leader);
    await eventually(() => read(replica, true), 120_000);

    // Alternate ingress order so checkpoints and time trends do not always hit the same route.
    for (let i = 0; i < 24; i++) {
      for (const direct of i % 2 ? [true, false] : [false, true]) {
        const startTime = performance.now();
        const revision = await write(direct ? leader : replica);
        sample(samples, direct ? "leaderWrite" : "forwardedWrite", startTime);
        if (!direct && i % 2 === 0) {
          const ack = performance.now();
          for (;;) {
            try {
              await read(replica, true, revision);
              break;
            } catch (err) {
              if (
                !(err instanceof Error) ||
                !err.message.startsWith("HTTP 503:") ||
                performance.now() - ack >= 60_000
              )
                throw err;
              await Bun.sleep(10);
            }
          }
          sample(samples, "ackToReplicaRead", ack);
        }
      }
    }
    let lastBatchRevision: string | undefined;
    for (let i = 0; i < 16; i++) {
      const time = performance.now();
      const result = await query(
        replica,
        "UPDATE bench SET v=v+1 WHERE id BETWEEN 2 AND 33",
      );
      assert.equal(result.changed, 32);
      assert(result.revision);
      lastBatchRevision = result.revision;
      sample(samples, "forwarded32RowWrite", time);
    }
    await eventually(() => read(replica, true, lastBatchRevision), 120_000);
    for (let i = 0; i < 64; i++) {
      for (const direct of i % 2 ? [true, false] : [false, true]) {
        const time = performance.now();
        await read(direct ? leader : replica, !direct);
        sample(samples, direct ? "leaderRead" : "localReplicaRead", time);
      }
    }
    let readOps = 0;
    const sequence = Array.from({ length: workers }, (_, i) => i);
    const readSeconds = await underLoad(async (worker) => {
      const id = 1 + ((sequence[worker] * 997) % 2048);
      sequence[worker] += workers;
      const time = performance.now();
      const result = await query(
        replica,
        `SELECT v, length(payload) FROM bench WHERE id=${id}`,
        true,
      );
      assert.deepEqual(result.rows, [
        [id === 1 ? hotValue : id <= 33 ? 16 : 0, 512],
      ]);
      sample(samples, "concurrentRead", time);
      readOps++;
    });
    let busy = 0;
    const before = hotValue;
    const writeSeconds = await underLoad(async () => {
      const time = performance.now();
      try {
        await write(replica);
        sample(samples, "concurrentWriteSuccess", time);
      } catch (err) {
        if (!(err instanceof Error) || !err.message.startsWith("SQLITE_BUSY:"))
          throw err;
        busy++;
      }
    });
    const committed = hotValue - before;
    assert(committed > 0);
    assert.equal(await advertisedLeader(replica), leader);
    const expected = [[2048, hotValue + 32 * 16, 2048 * 512]];
    assert.deepEqual((await query(leader, coldCheck)).rows, expected);
    await stop();
    const boot = performance.now();
    await member(cold);
    const recovered = await eventually(async () => {
      assert.equal(await advertisedLeader(cold), cold);
      return (await query(cold, coldCheck)).rows;
    }, 180_000);
    assert.deepEqual(recovered, expected);
    return {
      readOps,
      readSeconds,
      committed,
      busy,
      writeSeconds,
      coldRecoveryMs: performance.now() - boot,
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
    const scope = storageScope(s3, bucket, "bench");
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
        const result = await runRound(env, prefix + "round-" + round, samples);
        runs.push(result);
        console.log("Round", round + 1, JSON.stringify(result));
      }
    } finally {
      await scope.clean();
    }
    const committed = runs.reduce((sum, run) => sum + run.committed, 0);
    const busy = runs.reduce((sum, run) => sum + run.busy, 0);
    const result = {
      backend: settings.backend,
      milliseconds: summarize(samples),
      replicaReadsPerSecond:
        runs.reduce((sum, run) => sum + run.readOps, 0) /
        runs.reduce((sum, run) => sum + run.readSeconds, 0),
      forwardedCommitsPerSecond:
        committed / runs.reduce((sum, run) => sum + run.writeSeconds, 0),
      busyPercent: (100 * busy) / (committed + busy),
      runs,
    };
    console.log(JSON.stringify(result, null, 2));
  } finally {
    s3.destroy();
  }
}
