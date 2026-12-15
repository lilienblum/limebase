// bun e2e/bench/server-write-controls.ts /path/to/sqld /path/to/postgres/bin
import assert from "node:assert/strict";
import { createClient } from "@libsql/client";
import { withSqld } from "../helpers/sqld";
import { eventually } from "../helpers/workspace";
import { withPostgresStandby } from "./postgres-standby";
import {
  ledgerSql,
  load,
  rowsPerRequest,
  seed,
  seeded,
  seedStatements,
  transactionSql,
  verify,
  writeTransaction,
} from "./shopping";

const [sqld, pgBin, only] = Bun.argv.slice(2);
assert(!only || only === "libsql" || only === "postgres");
assert(sqld && pgBin, "pass the sqld executable and PostgreSQL bin directory");
const writers = 8;

async function measure(
  trial: number,
  engine: string,
  write: (first: number) => Promise<void>,
  verifyBoth: (rows: number) => Promise<void>,
) {
  let rows = seeded;
  await verifyBoth(rows);
  for (const [stage, count] of [
    ["warmup", 512],
    ["timed", 4096],
  ] as const) {
    const result = await load(count, writers, (i) =>
      write(rows + i * rowsPerRequest),
    );
    assert.equal(result.rejected.length, 0);
    rows += result.completed_rows;
    await verifyBoth(rows);
    console.log(
      [
        trial,
        engine,
        stage,
        count,
        result.seconds.toFixed(6),
        result.rows_per_sec.toFixed(3),
        result.p95_ms.toFixed(3),
        rows,
      ].join(","),
    );
  }
}

async function libsql(trial: number) {
  await withSqld(sqld, async (url, replicaUrl) => {
    const primary = createClient({ url, concurrency: writers });
    const replica = createClient({ url: replicaUrl });
    try {
      await seed(primary);
      await measure(
        trial,
        "libsql",
        (first) => writeTransaction(primary, "BEGIN IMMEDIATE", first),
        async (rows) => {
          await verify(primary, rows);
          await eventually(() => verify(replica, rows), 120_000);
        },
      );
    } finally {
      primary.close();
      replica.close();
    }
  });
}

async function postgres(trial: number) {
  await withPostgresStandby(pgBin, async (primary, replica) => {
    for (const sql of seedStatements()) await primary.unsafe(sql);
    await measure(
      trial,
      "postgres",
      async (first) => {
        const connection = await primary.reserve();
        try {
          await connection.unsafe(transactionSql("BEGIN", first)).simple();
        } finally {
          connection.release();
        }
      },
      async (rows) => {
        const expected = [rows, 0, rows - 1, 0];
        for (const db of [primary, replica]) {
          await eventually(async () => {
            const [ledger] = await db.unsafe(ledgerSql).values();
            assert.deepEqual(ledger.map(Number), expected);
          }, 120_000);
        }
      },
    );
  });
}

console.log(
  "trial,engine,stage,transactions,seconds,rows_per_sec,p95_ms,ledger_rows",
);
for (const trial of [1, 2, 3]) {
  const engines = only
    ? [only === "libsql" ? libsql : postgres]
    : trial % 2
      ? [postgres, libsql]
      : [libsql, postgres];
  for (const run of engines) {
    await run(trial);
  }
}
