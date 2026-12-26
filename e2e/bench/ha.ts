// Serial smoke test by default. Pass --concurrent to measure durable majority writes.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { join, resolve } from "node:path";
import { parseArgs } from "node:util";
import { raftFixture, release, until, type RaftFixture } from "../helpers/ha";
import { relayPeers } from "../helpers/ha-relay";

function percentiles(samples: number[]) {
  samples.sort((a, b) => a - b);
  return {
    p50: samples[Math.ceil(samples.length * 0.5) - 1],
    p99: samples[Math.ceil(samples.length * 0.99) - 1],
  };
}
async function serial(mode: "local" | "pitr" | "raft") {
  await using lab = await raftFixture(mode === "raft" ? 3 : 1, {
    executable: release,
  });
  if (mode === "local") await lab.start(1, [], join(lab.root, "local"));
  else await lab.boot();
  await lab.sql(1, "CREATE TABLE jobs(id INTEGER PRIMARY KEY,data BLOB)");
  async function run(sql: string, replica = false) {
    const samples = [];
    for (let i = 0; i < 220; i++) {
      const start = performance.now();
      await lab.sql(replica ? 3 : 1, sql, replica);
      if (i >= 20) samples.push(performance.now() - start);
    }
    console.log(
      JSON.stringify({
        mode,
        sql,
        replica,
        unit: "ms",
        ...percentiles(samples),
      }),
    );
  }
  await run("INSERT INTO jobs(data) VALUES(randomblob(256))");
  if (mode !== "local") await lab.flush();
  const select = "SELECT id FROM jobs WHERE id=48";
  await run(select);
  if (mode === "raft") {
    await until(async () => (await lab.count(3, true)) === 220);
    await run(select, true);
  }
}

const { values } = parseArgs({
  args: Bun.argv.slice(2),
  options: {
    concurrent: { type: "boolean" },
    guarded: { type: "boolean" },
    "with-archive": { type: "boolean" },
    "disk-io": { type: "boolean" },
    baseline: { type: "string" },
    clients: { type: "string", default: "64" },
    trials: { type: "string", default: "3" },
    transactions: { type: "string", default: "4096" },
    "rtt-ms": { type: "string", default: "0" },
  },
});
const clients = Number(values.clients),
  trials = Number(values.trials),
  transactions = Number(values.transactions),
  rtt = Number(values["rtt-ms"]);
assert(
  [clients, trials, transactions].every(
    (n) => Number.isSafeInteger(n) && n > 0,
  ),
);
assert(
  clients <= 1024 &&
    transactions % clients === 0 &&
    Number.isFinite(rtt) &&
    rtt >= 0,
);

// Linux accounts dirty pages to the writing process. Sample all voters before
// killing the leader, outside the timed phase. Includes checkpoint activity.
function diskWrites(lab: RaftFixture) {
  let bytes = 0;
  for (const { pid } of lab.nodes.values()) {
    const io = readFileSync(`/proc/${pid}/io`, "utf8");
    const match = /^write_bytes:\s+(\d+)$/m.exec(io);
    assert(match, "Linux /proc write accounting required for --disk-io");
    bytes += Number(match[1]);
  }
  return bytes;
}

async function concurrent(lab: RaftFixture, trial: number, engine: string) {
  await lab.boot();
  await lab.sql(
    1,
    "CREATE TABLE jobs(id INTEGER PRIMARY KEY,n INTEGER,data BLOB)",
  );
  for (let i = 0; i < 1024; i += 128) {
    await lab.sql(
      1,
      "INSERT INTO jobs VALUES" +
        Array.from(
          { length: 128 },
          (_, j) => "(" + (i + j) + ",0,randomblob(256))",
        ).join(","),
    );
  }
  await until(async () => (await lab.count(3, true)) === 1024);
  const workers = Array.from({ length: clients }, (_, i) => i);
  const steps = transactions / clients;
  const payloads = workers.map(() =>
    Array.from({ length: steps + 2 }, () =>
      Buffer.from(crypto.getRandomValues(new Uint8Array(256)))
        .toString("hex")
        .toUpperCase(),
    ),
  );
  const latencies: number[] = [];
  async function phase(start: number, end: number) {
    await Promise.all(
      workers.map(async (id) => {
        for (let i = start; i < end; i++) {
          const statement =
            "UPDATE jobs SET n=n+1,data=x'" +
            payloads[id][i] +
            "' WHERE id=" +
            id;
          const begin = performance.now();
          const { stamp } = await lab.sql(1, statement);
          assert(stamp);
          if (start > 0) latencies.push(performance.now() - begin);
        }
      }),
    );
  }
  await phase(0, 2);
  const initial = values["disk-io"] ? diskWrites(lab) : undefined;
  const begin = performance.now();
  await phase(2, steps + 2);
  const seconds = (performance.now() - begin) / 1000;
  const voterWriteBytes =
    initial === undefined ? undefined : diskWrites(lab) - initial;
  // Process lifetime counters include warmup. Sample outside the timed phase.
  const voters = await Promise.all(lab.ids.map((id) => lab.status(id)));
  const expected = workers.map((id) => [
    String(id),
    String(steps + 2),
    payloads[id].at(-1)!,
  ]);
  const check = async (id: number, replica = false) => {
    const result = await lab.sql(
      id,
      "SELECT id,n,hex(data) FROM jobs WHERE id<" + clients + " ORDER BY id",
      replica,
    );
    assert.deepEqual(result.rows, expected);
  };
  await check(1);
  await until(async () => {
    await check(3, true);
    return true;
  });
  const start = performance.now();
  await lab.kill(1);
  const live = await lab.leader([2, 3]);
  const electionMs = performance.now() - start;
  await check(live);
  assert((await lab.sql(live, "INSERT INTO jobs VALUES(2000,0,NULL)")).stamp);
  assert.equal(await lab.count(live), 1025);
  if (engine === "archive") {
    const point = await lab.point(live);
    await lab.restore(point);
    await check(lab.copy);
    assert.equal(await lab.count(lab.copy), 1025);
  }
  console.log(
    JSON.stringify({
      trial,
      engine,
      clients,
      transactions,
      rtt,
      seconds,
      voterWriteBytes,
      stages: voters.map((v) => v.latency),
      routing: voters.map((v) => v.routing),
      tps: transactions / seconds,
      ...percentiles(latencies),
      stallsOver100ms: latencies.filter((ms) => ms > 100).length,
      electionMs,
      verified: true,
    }),
  );
}
if (!values.concurrent) {
  await serial("local");
  await serial("pitr");
  await serial("raft");
} else {
  const engines = [{ name: "candidate", path: release }];
  if (values.baseline)
    engines.unshift({ name: "baseline", path: resolve(values.baseline) });
  if (values["with-archive"]) engines.push({ name: "archive", path: release });
  for (let trial = 1; trial <= trials; trial++) {
    for (const engine of engines) {
      await using lab = await raftFixture(3, {
        executable: engine.path,
        guarded: values.guarded && engine.name !== "baseline",
        noArchive: engine.name !== "archive",
      });
      await using relay = rtt ? await relayPeers(lab, rtt / 2) : null;
      try {
        await concurrent(lab, trial, engine.name);
      } catch (err) {
        // Preserve the failing term and counters before the fixture goes away.
        // Never retry a write whose result might already have committed.
        const voters = await Promise.all(
          lab.ids.map((id) => lab.status(id).catch(() => null)),
        );
        console.error(
          JSON.stringify({ trial, engine: engine.name, rtt, voters }),
        );
        throw err;
      }
    }
    // Rotate the first build to reduce order effects across trials.
    engines.push(engines.shift()!);
  }
}
