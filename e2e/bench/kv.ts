// Run from the repository root after building the release server.
import { createStorage } from "unstorage";
import upstashDriver from "unstorage/drivers/upstash";
import { RedisClient } from "bun";
import { strict as assert } from "node:assert";
import { cpus } from "node:os";
import { join } from "node:path";

import { authToken, repo, workspace } from "../helpers/workspace";

const concurrency = 16;
const keys = 4096;
const operations = 8192;
const duration = 60_000;
const value = "v".repeat(1024);
const key = (i: number) => String(i).padStart(16, "0");

type Workload =
  "insert" | "overwrite" | "read90" | "write90" | "delete" | "sustained";

async function run(
  client: {
    setItem(k: string, v: string): Promise<unknown>;
    getItem(k: string): Promise<unknown>;
    removeItem(k: string): Promise<unknown>;
  },
  engine: string,
  sample?: () => Promise<object>,
) {
  let stopped = 0;
  for (const workload of [
    "insert",
    "overwrite",
    "read90",
    "write90",
    "delete",
    "sustained",
  ] as Workload[]) {
    let next = 0;
    const histogram = new Map<number, number>();
    const start = performance.now();
    const samples: object[] = [];
    async function worker() {
      for (;;) {
        if (
          workload === "sustained"
            ? performance.now() - start >= duration
            : next >= operations
        )
          break;
        const i = next++;
        const k = key(
          workload === "delete" || workload === "insert" ? i : i % keys,
        );
        const t = performance.now();
        if (workload === "delete") await client.removeItem(k);
        else if (
          (workload === "read90" && i % 10 !== 0) ||
          (workload === "write90" && i % 10 === 0)
        )
          assert.equal(await client.getItem(k), value);
        else await client.setItem(k, value);
        const micros = Math.ceil((performance.now() - t) * 1000);
        histogram.set(micros, (histogram.get(micros) ?? 0) + 1);
      }
    }
    const workers = Promise.all(Array.from({ length: concurrency }, worker));
    let timer: Timer | undefined;
    const observations: Promise<void>[] = [];
    if (workload === "sustained" && sample) {
      timer = setInterval(() => {
        const offsetMs = Math.round(performance.now() - start);
        observations.push(
          sample().then((s) => {
            samples.push({ offsetMs, ...s });
          }),
        );
      }, 5000);
    }
    try {
      await workers;
    } finally {
      clearInterval(timer);
    }
    stopped = performance.now();
    const elapsed = stopped - start;
    if (workload === "delete") {
      // Unstorage resolves deletes with void. Verify absence outside the timed interval.
      for (let i = 0; i < operations; i += concurrency) {
        await Promise.all(
          Array.from({ length: concurrency }, async (_, j) => {
            assert.equal(await client.getItem(key(i + j)), null);
          }),
        );
      }
    }
    await Promise.all(observations);
    if (sample && workload === "sustained")
      samples.push({ offsetMs: Math.round(elapsed), ...(await sample()) });
    let count = 0;
    const p99 = [...histogram.entries()]
      .sort(([a], [b]) => a - b)
      .find(([, n]) => (count += n) >= next * 0.99)![0];
    console.log(
      JSON.stringify({
        engine,
        workload,
        operations: next,
        elapsedMs: elapsed,
        opsPerSecond: Math.round((next * 1000) / elapsed),
        p99Ms: p99 / 1000,
        samples,
      }),
    );
  }
  return stopped;
}

console.log(
  JSON.stringify({
    cpu: cpus()[0].model,
    arch: process.arch,
    bun: Bun.version,
    concurrency,
    keyBytes: 16,
    valueBytes: 1024,
    keys,
    duration,
    operations,
  }),
);
if (process.env.REDIS_URL) {
  const redis = new RedisClient(process.env.REDIS_URL);
  try {
    await redis.connect();
    assert.equal(
      await redis.send("DBSIZE", []),
      0,
      "supply a dedicated empty Redis database",
    );
    console.log(
      JSON.stringify({
        redisVersion: String(await redis.send("INFO", ["server"])).match(
          /redis_version:(.+)/,
        )?.[1],
        persistence: await redis.send("CONFIG", ["GET", "save", "appendonly"]),
      }),
    );
    await run(
      {
        getItem: (k) => redis.get(k),
        setItem: (k, v) => redis.set(k, v),
        removeItem: (k) => redis.send("UNLINK", [k]),
      },
      "redis",
    );
  } finally {
    redis.close();
  }
} else {
  await using fixture = await workspace(
    "kv-bench",
    null,
    Bun.env,
    join(repo, "target/release/limebase"),
  );
  const root = join(fixture.root, "primary");
  const archive = join(fixture.root, "backup");
  const server = await fixture.start(["--dir", root, "--archive-dir", archive]);
  for (const mode of ["disk", "memory"]) {
    const client = createStorage({
      driver: upstashDriver({
        url: server.origin + "/kv/" + mode + "/bench/",
        token: authToken,
      }),
    });
    const progress = async () => {
      const response = await fetch(
        server.origin + "/kv/" + mode + "/bench/status",
        { headers: { authorization: "Bearer " + authToken } },
      );
      assert.equal(response.status, 200);
      return response.json() as Promise<{
        confirmed_sequence: number;
        sequence: number;
        compacted_bytes: number;
      }>;
    };
    const stopped = await run(client, mode, progress);
    for (;;) {
      const status = await progress();
      if (status.sequence === status.confirmed_sequence) {
        console.log(
          JSON.stringify({
            engine: mode,
            catchupMs: Math.round(performance.now() - stopped),
            ...status,
          }),
        );
        break;
      }
      assert(
        performance.now() - stopped < 180_000,
        "archive failed to catch up",
      );
      await Bun.sleep(100);
    }
  }
}
