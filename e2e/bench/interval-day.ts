// Run from the repo root. A new loopback bucket is created and destroyed per run.
// Measure the clients independently, excluding our own object inventories.
import { ListObjectsV2Command, S3Client } from "@aws-sdk/client-s3";
import { Database } from "bun:sqlite";
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { join } from "node:path";
import { existsSync, statfsSync } from "node:fs";
import { parseArgs } from "node:util";
import { pipelinePath, raftFixture, release, until } from "../helpers/ha";

const { values: flags } = parseArgs({
  args: Bun.argv.slice(2),
  options: {
    hot: { type: "boolean" },
    atomic: { type: "boolean" },
    dense: { type: "boolean" },
    realtime: { type: "boolean" },
    legacy: { type: "boolean" },
    batches: { type: "string", default: "1152" },
    restores: { type: "string", default: "3" },
    "hot-updates": { type: "string", default: "1" },
    "hot-bytes": { type: "string", default: "256" },
  },
});
const hot = flags.hot || flags.dense;
const realtime = flags.realtime || flags.dense;
const updates = Number(flags["hot-updates"]),
  size = Number(flags["hot-bytes"]),
  batches = Number(flags.batches),
  restores = Number(flags.restores);
assert(
  [updates, size, batches, restores].every(
    (n) => Number.isSafeInteger(n) && n > 0,
  ) && batches <= 1152,
);
assert(hot || (updates === 1 && size === 256), "Hot-row options require --hot");
assert(
  !flags.atomic || (hot && updates > 1),
  "--atomic requires multiple hot updates",
);
const tool = Bun.env.LITESTREAM_BIN ?? "litestream";
const query = "SELECT id,state,hex(data) FROM jobs ORDER BY id";
const digest = (rows: unknown) =>
  createHash("sha256").update(JSON.stringify(rows)).digest("hex");
function emit(event: string, data: object = {}) {
  console.log(JSON.stringify({ event, ...data }));
}
function schedule() {
  if (flags.dense) return Array.from({ length: 85200 }, (_, i) => i);
  // Sixteen active hours, with three extra batches every quarter hour.
  const times: number[] = [];
  for (let i = 0; i < 960; i++) {
    times.push(i * 60);
    if (i % 15 === 0) for (const d of [2, 4, 6]) times.push(i * 60 + d);
  }
  return times.slice(0, batches);
}
// Deterministic benchmark input shared by both engines.
let seed = 20260401;
function random() {
  seed ^= seed << 13;
  seed ^= seed >>> 17;
  seed ^= seed << 5;
  return seed >>> 0;
}
function blob(n: number) {
  const data = Buffer.alloc(Math.ceil(n / 4) * 4);
  for (let i = 0; i < n; i += 4) data.writeUInt32LE(random(), i);
  return "x'" + data.subarray(0, n).toString("hex") + "'";
}

import { withRustFS } from "../helpers/rustfs-container";

function meter(endpoint: string) {
  const counts: Record<string, number> = {};
  const add = (k: string, n = 1) => {
    counts[k] = (counts[k] ?? 0) + n;
  };
  return {
    counts,
    server: Bun.serve({
      hostname: "127.0.0.1",
      port: 0,
      async fetch(request) {
        const url = new URL(request.url);
        const op = url.searchParams.has("list-type")
          ? "LIST"
          : url.searchParams.has("delete")
            ? "BATCH_DELETE"
            : request.method;
        add(op);
        // Separate publication and maintenance costs. Avoid recording object
        // names, credentials, or full paths in the benchmark output.
        const path = url.searchParams.get("prefix") ?? url.pathname;
        const group = path.match(
          /(?:^|\/)(storage-owner|through|data|intervals|retained-since|readers|[0-9]{4})(?:\/|$)/,
        )?.[1];
        add(op + "_" + (group ?? "other"));
        const body = request.body && (await request.arrayBuffer());
        const upstream = await fetch(endpoint + url.pathname + url.search, {
          method: request.method,
          headers: request.headers,
          body,
          redirect: "manual",
          decompress: false,
        });
        if (upstream.ok && request.method === "PUT") {
          add("putBytes", body?.byteLength ?? 0);
          if (url.pathname.includes("/through/")) add("points");
          if (url.pathname.includes("/intervals/")) add("bundles");
        }
        if (!upstream.ok) add("status" + upstream.status);
        if (!upstream.body || request.method === "HEAD") return upstream;
        const data = await upstream.arrayBuffer();
        add("responseBytes", data.byteLength);
        return new Response(data, {
          status: upstream.status,
          headers: upstream.headers,
        });
      },
    }),
  };
}

await withRustFS(async (env, endpoint) => {
  const client = new S3Client({
    endpoint,
    region: "us-east-1",
    forcePathStyle: true,
    credentials: {
      accessKeyId: env.LIMEBASE_STORAGE_ACCESS_KEY_ID!,
      secretAccessKey: env.LIMEBASE_STORAGE_SECRET_ACCESS_KEY!,
    },
  });
  const lb = meter(endpoint),
    lt = meter(endpoint);
  // Inventory goes directly to the fixture, outside the metered clients.
  async function inventory() {
    const snapshot = (counts: Record<string, number>) => ({
      counts: { ...counts },
      bytes: 0,
      objects: 0,
      groups: {} as Record<string, [number, number]>,
    });
    const stats = { lb: snapshot(lb.counts), lt: snapshot(lt.counts) };
    let token: string | undefined;
    do {
      const page = await client.send(
        new ListObjectsV2Command({
          Bucket: env.LIMEBASE_STORAGE_BUCKET,
          ContinuationToken: token,
        }),
      );
      for (const item of page.Contents ?? []) {
        const key = item.Key!;
        const side = key.startsWith("lt/") ? "lt" : "lb";
        const record = stats[side];
        const group = key.split("/").at(side === "lt" ? 1 : -2)!;
        const pair = (record.groups[group] ??= [0, 0]);
        record.bytes += item.Size!;
        record.objects++;
        pair[0] += item.Size!;
        pair[1]++;
      }
      token = page.NextContinuationToken;
    } while (token);
    const flatten = ({ counts, ...rest }: typeof stats.lb) => ({
      ...counts,
      ...rest,
    });
    return { lb: flatten(stats.lb), lt: flatten(stats.lt) };
  }
  try {
    await using lab = await raftFixture(1, {
      executable: release,
      rustfs: {
        ...env,
        LIMEBASE_STORAGE_ENDPOINT: lb.server.url.origin,
        LIMEBASE_STORAGE_DISABLE_BULK_DELETE:
          Bun.env.LIMEBASE_STORAGE_DISABLE_BULK_DELETE ?? "false",
      },
    });
    const file = join(lab.root, "sqlite.db"),
      config = join(lab.root, "lt.yml"),
      socket = join(lab.root, "lt.sock");
    const bucket = env.LIMEBASE_STORAGE_BUCKET;
    assert.equal(bucket, "limebase-integration");
    await Bun.write(
      config,
      [
        "socket:",
        "  enabled: true",
        "  path: " + socket,
        "l0-retention: 24h",
        "dbs:",
        "  - path: " + file,
        "    replica:",
        "      type: s3",
        "      bucket: " + bucket,
        "      path: lt",
        "      region: us-east-1",
        "      endpoint: " + lt.server.url.origin,
        "      force-path-style: true",
        "      access-key-id: ${LIMEBASE_STORAGE_ACCESS_KEY_ID}",
        "      secret-access-key: ${LIMEBASE_STORAGE_SECRET_ACCESS_KEY}",
        "",
      ].join("\n"),
    );
    using db = new Database(file, { create: true });
    // Litestream can briefly take the writer lock when rotating its WAL.
    db.exec(
      "PRAGMA busy_timeout=5000; PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;",
    );
    const latencies: number[] = [];
    async function write(sql: string) {
      db.run(sql);
      const start = performance.now();
      const { stamp } = await lab.sql(1, sql);
      latencies.push(performance.now() - start);
      assert(stamp);
      return stamp;
    }
    // Only for workloads whose updates can legitimately share one outcome.
    // Both databases still execute every UPDATE, with a single COMMIT.
    async function transaction(statements: string[]) {
      db.transaction(() => {
        for (const sql of statements) db.run(sql);
      })();
      const sql = ["BEGIN", ...statements, "COMMIT"];
      const requests = sql.map((sql) => ({ type: "execute", stmt: { sql } }));
      const start = performance.now();
      const reply = await lab.request(1, pipelinePath, {
        requests: [...requests, { type: "close" }],
      });
      const { results } = (await reply.json()) as {
        results: { type: string }[];
      };
      latencies.push(performance.now() - start);
      assert.equal(results.length, requests.length + 1);
      for (const result of results) assert.equal(result.type, "ok");
      const stamp = Number(reply.headers.get("x-limebase-commit-micros"));
      assert(stamp);
      return stamp;
    }
    const expected = () => digest(db.query(query).values());
    const run = (args: string[], timeout: number) =>
      Bun.spawn([tool, ...args], {
        env: lab.env,
        stdout: "ignore",
        stderr: "inherit",
        timeout,
      });
    async function flush() {
      const [, exit] = await Promise.all([
        lab.flush(),
        run(["sync", "-wait", "-socket", socket, file], 60000).exited,
      ]);
      assert.equal(exit, 0, "Litestream sync failed");
    }
    async function recover(
      side: "lt" | "lb",
      name: string,
      wanted: string,
      stamp?: number,
    ) {
      const counts = side === "lt" ? lt.counts : lb.counts;
      const before = { ...counts };
      const start = performance.now();
      let actual: string, elapsed: number;
      if (side === "lt") {
        const target = join(lab.root, name);
        assert.equal(
          await run(["restore", "-config", config, "-o", target, file], 1800000)
            .exited,
          0,
        );
        elapsed = performance.now() - start;
        using restored = new Database(target, { readonly: true });
        actual = digest(restored.query(query).values());
        assert.equal(
          restored.query("PRAGMA integrity_check").values()[0][0],
          "ok",
        );
      } else {
        const target = await lab.recover(stamp);
        elapsed = performance.now() - start;
        await lab.start(lab.copy, [], target);
        const { rows } = await lab.sql(lab.copy, query);
        actual = digest(
          rows.map(([id, state, data]) => [Number(id), state, data]),
        );
        await lab.kill(lab.copy);
      }
      assert.equal(actual, wanted, name);
      const requests = Object.fromEntries(
        Object.entries(counts).map(([k, v]) => [k, v - (before[k] ?? 0)]),
      );
      emit("restore", {
        case: name,
        elapsed_s: elapsed / 1000,
        requests,
        sha256: actual,
      });
    }
    const replica = Bun.spawn(
      [tool, "replicate", "-config", config, "-log-level", "warn"],
      { env: lab.env, stdout: "ignore", stderr: "inherit" },
    );
    try {
      await lab.boot(["--full-backup-interval", "86400"]);
      await until(() => existsSync(socket));
      await write(
        "CREATE TABLE jobs(id INTEGER PRIMARY KEY, state TEXT, data BLOB)",
      );
      if (hot)
        await write("INSERT INTO jobs VALUES(0,'customer'," + blob(size) + ")");
      else
        for (let n = 0; n < 4; n++) {
          const values = Array.from(
            { length: 256 },
            (_, i) => "(" + (256 * n + i) + ",'customer'," + blob(256) + ")",
          );
          await write("INSERT INTO jobs VALUES " + values.join(","));
        }
      await flush();
      emit("seed", {
        mode: realtime ? "realtime" : "accelerated",
        workload: flags.dense ? "dense" : hot ? "hot" : "mixed",
        hot_updates: hot ? updates : null,
        atomic: flags.atomic ?? false,
        hot_bytes: hot ? size : null,
        unix_start: Date.now() / 1000,
        binary_sha256: createHash("sha256")
          .update(new Uint8Array(await Bun.file(release).arrayBuffer()))
          .digest("hex"),
        stats: await inventory(),
      });
      latencies.length = 0;
      const start = performance.now();
      const wall = () => (performance.now() - start) / 1000;
      const at = (second: number) =>
        Bun.sleep(Math.max(0, Math.round((second - wall()) * 1000)));
      const events = schedule();
      const samples = new Set([
        Math.floor(events.length / 4),
        Math.floor(events.length / 2),
        events.length - 1,
      ]);
      const saved = new Map<number, { stamp: number; hash: string }>();
      for (const [i, second] of events.entries()) {
        assert.equal(replica.exitCode, null);
        if (realtime) await at(second);
        let stamp = 0;
        if (hot) {
          const update = () =>
            "UPDATE jobs SET data=" + blob(size) + " WHERE id=0";
          if (flags.atomic)
            stamp = await transaction(Array.from({ length: updates }, update));
          else for (let j = 0; j < updates; j++) stamp = await write(update());
        } else {
          await write("UPDATE jobs SET data=" + blob(64) + " WHERE id=0");
          await write(
            "UPDATE jobs SET data=" +
              blob(256) +
              " WHERE id=" +
              (1 + (random() % 1023)),
          );
          if (i >= 2)
            await write("DELETE FROM jobs WHERE id=" + (10000 + i - 2));
          if (i >= 1)
            await write(
              "UPDATE jobs SET state='running' WHERE id=" + (10000 + i - 1),
            );
          stamp = await write(
            "INSERT INTO jobs VALUES(" +
              (10000 + i) +
              ",'queued'," +
              blob(512) +
              ")",
          );
        }
        if (!realtime || samples.has(i)) await flush();
        if (samples.has(i)) {
          const point = await lab.diagnostics(1);
          assert(
            point.archived_micros >= stamp &&
              point.archived_revision === point.applied_revision,
          );
          saved.set(i, { stamp: point.archived_micros, hash: expected() });
        }
        if (flags.dense && i % 600 === 0) {
          const disk = statfsSync(lab.root);
          assert(
            disk.bavail * disk.bsize > 2 ** 30,
            "insufficient scratch space",
          );
        }
        if ((i + 1) % (flags.dense ? 3600 : 72) === 0)
          emit("hour", {
            batches: i + 1,
            wall_s: wall(),
            stats: await inventory(),
          });
      }
      async function probe(label: string) {
        const hash = expected();
        for (let i = 0; i < restores; i++)
          for (const side of ["lb", "lt"] as const)
            await recover(side, side + "-" + label + "-" + i, hash);
      }
      if (realtime) {
        for (let i = flags.dense ? 24 : 17; i < 24; i++) {
          await at(i * 3600);
          emit("idle", { wall_s: wall(), stats: await inventory() });
        }
        await at(86400 - 120);
        emit("before_rotation", { wall_s: wall(), stats: await inventory() });
        await probe("before");
        emit("after_probes", {
          wall_s: wall(),
          stats: { lb: lb.counts, lt: lt.counts },
        });
        await at(86405);
        assert.equal(replica.exitCode, null);
        await flush();
      }
      // A bundle can become visible before the loose copies are deleted.
      const deadline = performance.now() + 150000;
      let stats = await inventory();
      while (!flags.legacy) {
        const loose = stats.lb.groups.through?.[1] ?? 0;
        if (
          loose <= 64 &&
          (lb.counts.bundles ?? 0) * 64 + loose === lb.counts.points
        )
          break;
        assert(performance.now() < deadline, "compaction did not settle");
        await Bun.sleep(1000);
        stats = await inventory();
      }
      latencies.sort((a, b) => a - b);
      emit("archive", {
        batches: events.length,
        writes: latencies.length * (flags.atomic ? updates : 1),
        commits: latencies.length,
        wall_s: wall(),
        p50_ms: latencies[Math.floor(latencies.length / 2)],
        p99_ms: latencies[Math.floor(0.99 * latencies.length)],
        stats,
      });
      await probe("latest");
      for (const [i, { stamp, hash }] of saved)
        await recover("lb", "lb-at-" + i, hash, stamp);
      emit("verified");
    } finally {
      if (replica.exitCode === null) replica.kill("SIGTERM");
      const timer = setTimeout(() => replica.kill("SIGKILL"), 10000);
      await replica.exited;
      clearTimeout(timer);
    }
  } finally {
    await Promise.all([lb.server.stop(true), lt.server.stop(true)]);
    client.destroy();
  }
});
