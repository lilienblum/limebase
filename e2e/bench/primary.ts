import assert from "node:assert/strict";
import { join } from "node:path";
import { createClient } from "@libsql/client/http";
import { bencherMetrics } from "./bencher";
import { localComparison, summarize } from "./results";
import {
  load,
  read,
  rowsPerRequest,
  seed,
  seeded,
  tursoReaders,
  verify,
  verifyWrites,
  write,
  writeTransaction,
} from "./shopping";
import {
  appliedRevision,
  clusterWorkspace,
  nodeAddresses,
} from "../helpers/cluster-scenarios";
import { waitForArchive } from "../helpers/archive-fixture";
import { withRustFS } from "../helpers/rustfs-container";
import { withSqld } from "../helpers/sqld";
import { authToken, eventually, repo } from "../helpers/workspace";

// Keep the existing libSQL control available locally, outside the CI history.
const metricsPath = Bun.env.BENCHMARK_METRICS;
const bareMetal = Bun.argv.includes("--bencher");
const sqld =
  bareMetal || metricsPath
    ? undefined
    : (Bun.env.LIBSQL_BENCH_BINARY ?? Bun.which("sqld"));
if (!sqld && Bun.argv.includes("--libsql-fullfsync"))
  throw new Error(
    "Install sqld on PATH or set LIBSQL_BENCH_BINARY to its executable.",
  );
const stress = Bun.argv.includes("--stress");
const transactions = Bun.argv.includes("--transactions");
const fullfsync =
  Bun.argv.includes("--fullfsync") || Bun.argv.includes("--libsql-fullfsync");
if (fullfsync && process.platform !== "darwin")
  throw new Error("--fullfsync requires macOS");
const ordinaryFsync = process.platform === "darwin" && !fullfsync;
const commitSync = ordinaryFsync ? "fsync" : fullfsync ? "fullfsync" : "system";
const growingLedger = Bun.argv.includes("--growing-ledger");
const ratePrefix = "--offered-writes=";
const rateOption = Bun.argv.find((arg) => arg.startsWith(ratePrefix));
const offeredRate = rateOption
  ? Number(rateOption.slice(ratePrefix.length))
  : undefined;
if (
  offeredRate !== undefined &&
  !(Number.isFinite(offeredRate) && offeredRate > 0)
) {
  throw new Error(
    "--offered-writes requires a positive number of write requests per second",
  );
}
const readLevels = stress ? [64, 128] : [64];
const standardWriteLevels = transactions ? [1, 8] : [2, 4, 8];
const stressWriteLevels = transactions ? [16, 32, 64, 128] : [64, 128];
const writeLevels = stress
  ? stressWriteLevels
  : offeredRate
    ? [8]
    : standardWriteLevels;
// A shared fixture lets a writer sweep exercise a progressively larger index.
const writerRuns = growingLedger ? [writeLevels] : writeLevels.map((n) => [n]);
const trials = 3;
// Keep the benchmark-only fsync executable out of the release binary directory.
const targetDir = join(repo, ordinaryFsync ? "target/bench-fsync" : "target");
const fsyncFeatures = ordinaryFsync
  ? ["--features", "limebase/bench-macos-fsync"]
  : [];
const standardSuite =
  !stress && !transactions && !growingLedger && !offeredRate;
const examples = standardSuite
  ? ["-p", "limebase", "--example", "replica_reads"]
  : [];
if (!bareMetal)
  await Bun.$`cargo build --release --locked -p limebase-server --bin limebase ${examples} ${fsyncFeatures} --target-dir ${targetDir}`
    .cwd(repo)
    .env({
      ...Bun.env,
      LIMEBASE_BENCH_JOURNAL_SYNC: ordinaryFsync ? "fsync" : "default",
    });
console.error(
  `Write benchmark: platform=${process.platform} commit_sync=${commitSync}`,
);
// A seeded Poisson schedule gives both engines the same arrivals. A slow
// response cannot postpone the due time of a later request.
function arrivals(count: number, rate: number, seed: number) {
  let dueMs = 0;
  return Float64Array.from({ length: count }, () => {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
    dueMs -= (1000 / rate) * Math.log((seed + 1) / 4294967297);
    return dueMs;
  });
}

const rows: {
  engine: string;
  trial: number;
  phase: string;
  clients: number;
  count: number;
  rejected: number;
  stage: string;
  seconds: number;
  completed_rows: number;
  rows_per_request: number;
  requests_per_sec: number;
  rows_per_sec: number;
  p95_ms: number;
}[] = [];
async function measure(
  engine: string,
  trial: number,
  writers: number[],
  primary: string,
  replica: string,
  waitForReplicationAndBackup?: () => Promise<void>,
) {
  const token = engine === "Limebase" ? authToken : undefined;
  let inFlight = 0;
  let peakInFlight = 0;
  const options = {
    authToken: token,
    concurrency: Math.max(...readLevels, ...writeLevels),
    fetch: async (input: Request) => {
      inFlight++;
      peakInFlight = Math.max(peakInFlight, inFlight);
      try {
        return await fetch(input, { signal: AbortSignal.timeout(30_000) });
      } finally {
        inFlight--;
      }
    },
  };
  const db = createClient({ ...options, url: primary });
  const follower = createClient({ ...options, url: replica });
  const writeOrderRows = transactions
    ? (start: number) =>
        writeTransaction(
          db,
          engine === "Limebase" ? "BEGIN CONCURRENT" : "BEGIN IMMEDIATE",
          start,
        )
    : (start: number) => write(db, start);
  let first = seeded;
  try {
    await seed(db);
    await verify(db, seeded);
    await eventually(() => verify(follower, seeded), 120_000, 100);
    await waitForReplicationAndBackup?.();
    // All reads use the same unchanged ledger. Alternate which node runs first.
    const reads =
      trial % 2 ? ["read", "replica_read"] : ["replica_read", "read"];
    if (standardSuite && engine === "Limebase") reads.push("cursor_read");
    const phases =
      !transactions &&
      !growingLedger &&
      !offeredRate &&
      writers[0] === writeLevels[0]
        ? [...reads, "write"]
        : ["write"];
    for (const phase of phases) {
      const reader = phase === "replica_read" ? follower : db;
      const levels =
        phase === "write"
          ? writers
          : phase === "cursor_read"
            ? [8]
            : readLevels;
      for (const clients of levels) {
        await using cursors =
          phase === "cursor_read"
            ? tursoReaders(primary, authToken, clients)
            : null;
        const query = (i: number) => {
          if (phase === "write")
            return writeOrderRows(first + i * rowsPerRequest);
          if (cursors) return cursors.read(i, "all");
          return read(reader, i);
        };
        const attempts = phase === "write" || cursors ? 4_096 : 65_536;
        for (const [stage, operations] of [
          ["warmup", 512],
          ["timed", attempts],
        ] as const) {
          peakInFlight = 0;
          const { rejected, ...timing } = await load(
            operations,
            clients,
            query,
            offeredRate
              ? arrivals(
                  operations,
                  offeredRate,
                  2 * trial + Number(stage === "timed"),
                )
              : undefined,
          );
          // The Turso SDK owns its fetch calls and uses one connection per reader.
          if (!offeredRate && !cursors)
            assert(
              peakInFlight >= clients,
              `Expected ${clients} overlapping ${phase} HTTP requests, saw ${peakInFlight}`,
            );
          const result = {
            engine,
            trial,
            phase: transactions ? "transaction" : phase,
            clients,
            stage,
            count: operations,
            rows_per_request: rowsPerRequest,
            rejected: rejected.length,
            ...timing,
          };
          rows.push(result);
          console.error(JSON.stringify(result));
          if (phase === "write") {
            await verifyWrites(db, first, operations, rejected);
            await eventually(
              () => verifyWrites(follower, first, operations, rejected),
              120_000,
              100,
            );
            await waitForReplicationAndBackup?.();
            // Rejected writes leave gaps. Every later attempt must still get fresh IDs.
            first += operations * rowsPerRequest;
          }
        }
      }
    }
  } finally {
    db.close();
    follower.close();
  }
}

async function limebase(
  trial: number,
  writers: number[],
  env: NodeJS.ProcessEnv,
) {
  await using room = await clusterWorkspace(
    "primary-bench",
    ["main"],
    env,
    "",
    join(targetDir, "release/limebase"),
  );
  const [primary, replica] = nodeAddresses(2, "main");
  await room.startNode(primary);
  await room.startNode(replica, { writerUrl: primary });
  await eventually(async () =>
    assert((await fetch(primary + "/ready/primary")).ok),
  );
  await measure(
    "Limebase",
    trial,
    writers,
    primary + "/",
    replica + "-replica/",
    async () => {
      const revision = await appliedRevision(primary);
      assert(revision);
      await Promise.all([
        eventually(
          async () => assert.equal(await appliedRevision(replica), revision),
          120_000,
          100,
        ),
        waitForArchive(primary, revision),
      ]);
    },
  );
}

for (let trial = 1; trial <= trials; trial++) {
  for (const writers of writerRuns) {
    const libsql = () =>
      sqld &&
      withSqld(
        sqld,
        (primary, replica) =>
          measure(
            fullfsync ? "libSQL (fullfsync=1)" : "libSQL",
            trial,
            writers,
            primary,
            replica,
          ),
        { fullfsync },
      );
    if (trial % 2 === 1) await libsql();
    await withRustFS(
      (env) => limebase(trial, writers, env),
      bareMetal ? "/usr/bin/rustfs" : undefined,
    );
    if (trial % 2 === 0) await libsql();
  }
}
if (standardSuite) {
  const executable = join(targetDir, "release/examples/replica_reads");
  const output = await Bun.$`${executable} ${trials}`.quiet();
  for (const line of output.text().trim().split("\n")) {
    const { phase, trial, clients, count, seconds, p95_ms } = JSON.parse(line);
    rows.push({
      engine: "Limebase",
      trial,
      phase,
      clients,
      stage: "timed",
      count,
      rejected: 0,
      seconds,
      rows_per_request: 1,
      completed_rows: count,
      requests_per_sec: count / seconds,
      rows_per_sec: count / seconds,
      p95_ms,
    });
  }
}

console.log(
  "engine,trial,phase,clients,stage,attempted_requests,rejected_requests,rows_per_request,completed_rows,seconds,requests_per_sec,rows_per_sec,p95_ms,offered_requests_per_sec,platform,commit_sync",
);
for (const row of rows) {
  console.log(
    [
      row.engine,
      row.trial,
      row.phase,
      row.clients,
      row.stage,
      row.count,
      row.rejected,
      row.rows_per_request,
      row.completed_rows,
      row.seconds.toFixed(6),
      row.requests_per_sec.toFixed(3),
      row.rows_per_sec.toFixed(3),
      row.p95_ms.toFixed(3),
      offeredRate ?? "",
      process.platform,
      commitSync,
    ].join(","),
  );
}

// Keep stdout as CSV. Only a fully verified local run can advance the baseline.
if (bareMetal || metricsPath) {
  const summary = summarize(rows);
  if (typeof summary === "string") throw new Error(summary);
  if (bareMetal) {
    await Bun.write(
      "bencher.json",
      JSON.stringify(bencherMetrics(summary.results)),
    );
  } else if (metricsPath) {
    await Bun.write(metricsPath, JSON.stringify(summary.results, null, 2));
  }
} else if (!Bun.env.CI && !Bun.env.GITHUB_ACTIONS) {
  console.error(
    await localComparison(
      join(repo, "target/benchmarks/local"),
      {
        commitSync,
        growingLedger,
        offeredRate,
        transactions,
        stress,
        seeded,
        rowsPerRequest,
      },
      rows,
    ),
  );
}
