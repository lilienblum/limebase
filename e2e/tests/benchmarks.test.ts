import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { onTestFinished, test } from "bun:test";
import { localComparison, summarize } from "../bench/results";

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

test("CI and local results group timed trials by workload and clients", () => {
  const result = summarize([
    ...rows,
    { ...rows[0], stage: "warmup", rows_per_sec: 1 },
    ...rows.map((row) => ({ ...row, phase: "replica_read", p95_ms: 4 })),
    ...rows.map((row) => ({ ...row, clients: 8, rows_per_sec: 60 })),
  ]);
  assert(typeof result !== "string");
  assert.deepEqual(result.results, {
    "Limebase read (64 clients)": { rate: 100, p95: 10 },
    "Limebase replica_read (64 clients)": { rate: 100, p95: 4 },
    "Limebase read (8 clients)": { rate: 60, p95: 10 },
  });
});

test("local medians advance only on a complete run with matching settings", async () => {
  const root = await mkdtemp(join(tmpdir(), "limebase-bench-test-"));
  onTestFinished(() => rm(root, { recursive: true, force: true }));
  const dir = join(root, "local");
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
