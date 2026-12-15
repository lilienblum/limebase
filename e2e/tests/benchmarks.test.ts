import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { onTestFinished, test } from "bun:test";
import { localComparison } from "../bench/local-comparison";

async function directory() {
  const dir = await mkdtemp(join(tmpdir(), "limebase-bench-test-"));
  onTestFinished(() => rm(dir, { recursive: true, force: true }));
  return dir;
}

test("local medians advance only on a complete run with matching settings", async () => {
  const dir = join(await directory(), "local");
  const rows = [100, 2000, 90].map((rate, i) => ({
    engine: "Limebase",
    phase: "read",
    stage: "timed",
    clients: 64,
    count: 65536,
    trial: i + 1,
    rejected: 0,
    rows_per_sec: rate,
    p95_ms: 10,
  }));
  const options = { sync: "fsync" };
  assert.match(await localComparison(dir, options, rows), /First local run/);
  const faster = rows.map((r) => ({ ...r, rows_per_sec: 120, p95_ms: 9 }));
  assert.match(
    await localComparison(dir, { sync: "fullfsync" }, faster),
    /First local run/,
  );
  for (const invalid of [
    faster.slice(1),
    faster.map((r) => ({ ...r, rejected: 1 })),
    faster.map((r) => ({ ...r, p95_ms: Infinity })),
  ]) {
    assert.match(
      await localComparison(dir, options, invalid),
      /baseline unchanged/,
    );
  }
  assert.match(
    await localComparison(dir, options, faster),
    /rows\/s \+20.0%  p95 -10.0%/,
  );
  assert.match(
    await localComparison(dir, options, faster),
    /rows\/s \+0.0%  p95 \+0.0%/,
  );
});

test("revision checks use paired ratios, warn in the right direction and reject missing trials", async () => {
  const dir = await directory();
  const header =
    "trial,engine,stage,count,returned_rows,rows_per_sec,p95_ms,replica_catchup_ms,archive_catchup_ms";
  const reads = [header];
  const writes = [header];
  for (let i = 1; i <= 8; i++) {
    for (const arm of i % 2 ? ["base", "candidate"] : ["candidate", "base"]) {
      const rate = i <= 4 ? 100 : 200;
      const metrics =
        arm === "base" ? `${rate},10` : `${rate * (i <= 4 ? 0.8 : 1)},11`;
      for (const engine of [
        "limebase",
        "limebase-turso-all",
        "limebase-turso-batch",
      ]) {
        const count = engine === "limebase-turso-all" ? 512 : 16384;
        reads.push(
          `${i},${arm}-${engine},timed,${count},${count * 16},${metrics},,`,
        );
      }
      writes.push(
        `${i},${arm}-two-node-local,timed,4096,,${arm === "base" ? "100,10" : "120,7"},5,9`,
      );
    }
  }
  await Bun.write(
    join(dir, "revisions.txt"),
    ["a".repeat(40), "b".repeat(40)].join("\n"),
  );
  await Bun.write(join(dir, "paired.csv"), reads.join("\n"));
  const writePath = join(dir, "paired-writes.csv");
  await Bun.write(writePath, writes.join("\n"));
  const report = () =>
    Bun.$`bun ${join(import.meta.dir, "../bench/report.ts")} ${dir}`
      .env({ ...Bun.env, GITHUB_ACTIONS: "true" })
      .quiet()
      .nothrow();
  const result = await report();
  assert.equal(result.exitCode, 0, result.stderr.toString());
  assert.match(
    result.stderr.toString(),
    /::warning::limebase throughput -10.0%/,
  );
  assert.match(result.stderr.toString(), /::warning::limebase p95 \+10.0%/);
  assert.doesNotMatch(result.stderr.toString(), /two-node-local/);
  const metrics = await Bun.file(join(dir, "metrics.json")).json();
  assert.equal(metrics.limebase["throughput-ratio"], 0.9);
  assert.equal(metrics["two-node-local"]["archive-catchup-ms"], 9);
  await Bun.write(writePath, writes.slice(0, -1).join("\n"));
  assert.notEqual((await report()).exitCode, 0);
});
