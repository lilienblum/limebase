// bun e2e/bench/write-paths.ts [--cluster|--cluster-controls|--archive=local|--archive=rustfs]
// --cluster compares two CLI nodes with direct encrypted Turso (eight persistent
// engine connections). --cluster-controls isolates standalone HTTP and backup.
// Archive runs compare HTTP alone, periodic backup, and backup plus a live reader.
// RustFS starts a disposable Docker container. No remote storage credentials are used.
import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createClient } from "@libsql/client";
import { repo } from "../helpers/workspace";
import {
  load,
  rowsPerRequest,
  seed,
  seeded,
  verify,
  verifyWrites,
  writeTransaction,
} from "./shopping";

import { clusterColumns, clusterWritePath } from "./cluster-write-path";

const args = Bun.argv.slice(2);
const option = args[0];
if (
  args.length > 1 ||
  (option &&
    ![
      "--cluster",
      "--cluster-controls",
      "--archive=local",
      "--archive=rustfs",
    ].includes(option))
) {
  throw new Error(
    "usage: bun e2e/bench/write-paths.ts [--cluster|--cluster-controls|--archive=local|--archive=rustfs]",
  );
}
const controls = option === "--cluster-controls";
const clustered = option === "--cluster" || controls;
const backend = option?.startsWith("--archive=")
  ? option.slice("--archive=".length)
  : undefined;
const target = Bun.env.CARGO_TARGET_DIR ?? join(repo, "target");
const features =
  backend === "rustfs" ? "limebase/http,limebase/s3" : "limebase/http";
const server = clustered ? ["-p", "limebase-server", "--bin", "limebase"] : [];
await Bun.$`cargo build --locked --release --no-default-features --features ${features} ${server} -p limebase --example write_paths --target-dir ${target}`
  .cwd(repo)
  .quiet();
const binary = join(target, "release/examples/write_paths");
const columns =
  "trial,engine,stage,transactions,seconds,rows_per_sec,p95_ms,mean_begin_ms,mean_sql_ms,mean_commit_ms";
const archiveColumns =
  "backup_calls,archive_advances,refresh_calls,reader_advances,archive_catchup_ms,reader_catchup_ms,objects,bytes,revision,receipt_id";
console.log(
  clustered
    ? `${columns},${clusterColumns}`
    : backend
      ? `${columns},${archiveColumns}`
      : columns,
);

if (backend === "rustfs") {
  const { withRustFS } = await import("../helpers/rustfs-container");
  await withRustFS((env, endpoint) =>
    trials({
      ...Bun.env,
      LIMEBASE_BENCH_RUSTFS_ENDPOINT: endpoint,
      LIMEBASE_BENCH_RUSTFS_BUCKET: env.LIMEBASE_STORAGE_BUCKET,
      LIMEBASE_BENCH_RUSTFS_ACCESS_KEY_ID: env.LIMEBASE_STORAGE_ACCESS_KEY_ID,
      LIMEBASE_BENCH_RUSTFS_SECRET_ACCESS_KEY:
        env.LIMEBASE_STORAGE_SECRET_ACCESS_KEY,
    }),
  );
} else {
  await trials(Bun.env);
}

async function trials(env: NodeJS.ProcessEnv) {
  const modes = controls
    ? ["standalone-cli", "archive-cli"]
    : clustered
      ? ["turso", "cluster"]
      : backend
        ? ["http", "backup", "reader"]
        : ["turso", "embedded", "http"];
  for (let trial = 0; trial < 3; trial++) {
    for (let offset = 0; offset < modes.length; offset++) {
      const mode = modes[(trial + offset) % modes.length]!;
      const dir = await mkdtemp(join(tmpdir(), "limebase-write-path-"));
      try {
        if (
          mode === "cluster" ||
          mode === "standalone-cli" ||
          mode === "archive-cli"
        ) {
          await clusterWritePath(
            trial + 1,
            join(target, "release/limebase"),
            mode === "cluster" ? "two-node-local" : mode,
          );
        } else if (backend || mode === "http") {
          await http(dir, trial + 1, mode, env);
        } else {
          const result = await Bun.$`${binary} ${mode} ${dir}`.quiet();
          for (const line of result.stdout.toString().trim().split("\n")) {
            console.log(`${trial + 1},${line}${clustered ? ",,,,," : ""}`);
          }
        }
      } finally {
        await rm(dir, { recursive: true, force: true });
      }
    }
  }
}

type Progress = {
  receipt: { revision: number; id: string };
  calls: number;
  advances: number;
  confirmed_ms: number;
};
type ArchiveCheck = {
  backup: Progress;
  reader: Progress | null;
  objects: number;
  bytes: number;
};

async function archiveCheck(url: string, rows: number): Promise<ArchiveCheck> {
  const response = await fetch(`${url}/bench/check/${rows}`, {
    signal: AbortSignal.timeout(60_000),
  });
  if (!response.ok) throw new Error(await response.text());
  return (await response.json()) as ArchiveCheck;
}

async function http(
  dir: string,
  trial: number,
  mode: string,
  env: NodeJS.ProcessEnv,
) {
  const withArchive = mode !== "http";
  const server = Bun.spawn(
    [binary, mode, dir, ...(withArchive ? [backend!] : [])],
    {
      stdout: "pipe",
      stderr: "inherit",
      env,
    },
  );
  try {
    let url = "";
    for await (const chunk of server.stdout.pipeThrough(
      new TextDecoderStream(),
    )) {
      url += chunk;
      if (url.includes("\n")) break;
    }
    url = url.trim();
    assert.match(url, /^http:\/\/127\.0\.0\.1:\d+$/);
    const db = createClient({
      url: url + "/sql/shop/",
      authToken: "shopping-test-only",
      concurrency: 8,
      fetch: (request: Request) =>
        fetch(request, { signal: AbortSignal.timeout(30_000) }),
    });
    try {
      await seed(db);
      await verify(db, seeded);
      let first = seeded;
      let previous = withArchive ? await archiveCheck(url, first) : undefined;
      for (const [stage, count] of [
        ["warmup", 512],
        ["timed", 4096],
      ] as const) {
        const write = (i: number) =>
          writeTransaction(db, "BEGIN CONCURRENT", first + i * rowsPerRequest);
        let lastAck = 0;
        const result = await load(
          count,
          8,
          withArchive
            ? async (i) => {
                await write(i);
                lastAck = Date.now();
              }
            : write,
        );
        assert.equal(result.rejected.length, 0);
        // Check as soon as all HTTP acknowledgments arrive. The workers timestamp
        // their own confirmations, independently of the ledger scans below.
        let archiveFields: (number | string)[] = [];
        if (previous) {
          const checked = await archiveCheck(
            url,
            first + count * rowsPerRequest,
          );
          const { backup, reader } = checked;
          assert.equal(
            backup.receipt.revision,
            previous.backup.receipt.revision + count,
          );
          if (reader) assert.deepEqual(reader.receipt, backup.receipt);
          archiveFields = [
            backup.calls - previous.backup.calls,
            backup.advances - previous.backup.advances,
            reader ? reader.calls - previous.reader!.calls : "",
            reader ? reader.advances - previous.reader!.advances : "",
            Math.max(0, backup.confirmed_ms - lastAck),
            reader ? Math.max(0, reader.confirmed_ms - lastAck) : "",
            checked.objects,
            checked.bytes,
            backup.receipt.revision,
            backup.receipt.id,
          ];
          previous = checked;
        } else if (backend) {
          archiveFields = Array(archiveColumns.split(",").length).fill("");
        }
        await verifyWrites(db, first, count, []);
        first += count * rowsPerRequest;
        await verify(db, first);
        console.log(
          [
            trial,
            withArchive ? `${backend}-${mode}` : "http",
            stage,
            count,
            result.seconds.toFixed(6),
            result.rows_per_sec.toFixed(3),
            result.p95_ms.toFixed(3),
            "",
            "",
            "",
            ...archiveFields,
          ].join(","),
        );
      }
    } finally {
      db.close();
    }
  } finally {
    server.kill("SIGKILL");
    await server.exited;
  }
}
