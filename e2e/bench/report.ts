// bun e2e/bench/report.ts <benchmark output directory>
import assert from "node:assert/strict";
import { join } from "node:path";

const directory = Bun.argv[2];
async function lines(file: string) {
  const text = await Bun.file(join(directory, file)).text();
  return text.trim().split("\n");
}

function median(values: number[]) {
  assert(values.length && values.every(Number.isFinite));
  const sorted = values.toSorted((a, b) => a - b);
  const mid = Math.floor(sorted.length / 2);
  return (sorted[mid] + sorted[sorted.length - 1 - mid]) / 2;
}

type Trial = {
  pair: number;
  mode: string;
  delay_ms: number;
  reopen: boolean;
  receipt: { id: string; revision: number };
  clients: number;
  startup_ns: number;
  seconds: number;
  samples_ns: number[];
  timed_gets: number;
};

function percentile(t: Trial, p: number) {
  const sorted = t.samples_ns.toSorted((a, b) => a - b);
  return sorted[Math.ceil(p * sorted.length) - 1] / 1e6;
}

function replicas(trials: Trial[]) {
  const pairs = 8;
  const groups = [
    ["Bypass", "Sparse"],
    ["Cold", "Disk", "Installed"],
  ];
  console.log("## Replica point reads\n");
  console.log(
    "Eight paired trials, eight readers. Delay is simulated per origin GET. Startup includes opening all readers and verifying one row. Other metrics cover the next 256 lookups.\n",
  );
  console.log(
    "| Path | Delay ms | Directory | Startup ms | Reads/s | p50 ms | p95 ms | p99 ms | GETs |",
  );
  console.log("|---|---:|---|---:|---:|---:|---:|---:|---:|");
  const effects: string[] = [];
  let next = 0;
  for (const modes of groups) {
    for (const delay of [0, 10]) {
      const width = modes.length * 2;
      const rows = trials.slice(next, next + pairs * width);
      next += pairs * width;
      for (let i = 0; i < pairs * width; i++) {
        const row = rows[i];
        assert.equal(row.pair, 1 + Math.floor(i / width));
        const order =
          row.pair % 2 ? modes : [modes[1], modes[0], ...modes.slice(2)];
        assert.equal(row.mode, order[Math.floor(i / 2) % modes.length]);
        assert.equal(row.reopen, i % 2 === 1);
        assert.equal(row.delay_ms, delay);
        assert.equal(row.clients, 8);
        assert(row.receipt.id && row.receipt.revision > 0);
        assert.deepEqual(row.receipt, rows[0].receipt);
        assert(row.seconds > 0 && row.startup_ns > 0);
        assert.equal(row.samples_ns.length, 256);
        assert(row.samples_ns.every((x) => x > 0));
      }

      for (const reopen of [false, true]) {
        const phase = reopen ? "reopen" : "empty";
        const arms = modes.map((mode) =>
          rows.filter((t) => t.mode === mode && t.reopen === reopen),
        );
        for (const arm of arms) {
          const values = [
            median(arm.map((t) => t.startup_ns / 1e6)).toFixed(2),
            median(arm.map((t) => t.samples_ns.length / t.seconds)).toFixed(0),
            ...[0.5, 0.95, 0.99].map((p) =>
              median(arm.map((t) => percentile(t, p))).toFixed(3),
            ),
            median(arm.map((t) => t.timed_gets)),
          ];
          console.log(
            `| ${arm[0].mode} | ${delay} | ${phase} | ${values.join(" | ")} |`,
          );
        }
        const [a, b] = arms;
        const gain = a.map(
          (t, i) => 100 * (1 - percentile(b[i], 0.95) / percentile(t, 0.95)),
        );
        const losses = gain.filter((g) => g <= -10).length;
        effects.push(
          `| ${modes[1]} vs ${modes[0]} | ${delay} | ${phase} | ${median(gain).toFixed(1)}% | ${gain.filter((g) => g > 0).length}/8 | ${losses}/8 |`,
        );
      }
    }
  }
  assert.equal(next, trials.length);
  console.log(
    "\nPaired p95 reduction. Positive values mean lower latency. Reopening retains files and resets the application caches.\n",
  );
  console.log(
    "| Comparison | Delay ms | Directory | Median gain | Wins | ≥10% slower |",
  );
  console.log("|---|---:|---|---:|---:|---:|");
  console.log(effects.join("\n"));
}

async function primary() {
  console.log("\n## Primary controls\n");
  console.log(
    "Median of three timed trials, eight clients, 16 rows per request. Protocols, encryption and background work differ. See docs/benchmarks/replica-reads.md.\n",
  );
  console.log("| Workload | Engine | Rows/s | p95 ms |");
  console.log("|---|---|---:|---:|");
  for (const [file, engines] of [
    [
      "reads",
      [
        "limebase",
        "limebase-turso-all",
        "limebase-turso-batch",
        "libsql",
        "postgres",
        "turso",
      ],
    ],
    ["cluster", ["two-node-local", "turso"]],
    ["controls", ["libsql", "postgres"]],
  ] as const) {
    // The benchmark writers emit simple unquoted numeric and identifier columns.
    const [header, ...data] = await lines(file + ".csv");
    const names = header.split(",");
    const rows = data.map((s) => s.split(","));
    for (const engine of engines) {
      const timed = rows.filter((r) => r[1] === engine && r[2] === "timed");
      assert.deepEqual(
        timed.map((r) => r[0]),
        ["1", "2", "3"],
      );
      const value = (name: string) =>
        median(
          timed.map((r) => {
            const n = Number(r[names.indexOf(name)]);
            assert(n > 0, `Invalid ${name} for ${engine}`);
            return n;
          }),
        );
      console.log(
        `| ${file === "reads" ? "Read" : "Write"} | ${engine} | ${value("rows_per_sec").toFixed(0)} | ${value("p95_ms").toFixed(3)} |`,
      );
    }
  }
}

const part = Bun.argv[3];
assert(!part || part === "--replicas" || part === "--primary");
if (part !== "--primary") {
  replicas((await lines("replicas.jsonl")).map((s) => JSON.parse(s)));
}
if (part !== "--replicas") await primary();
