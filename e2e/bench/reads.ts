// bun e2e/bench/reads.ts /path/to/sqld /path/to/postgres/bin
// bun e2e/bench/reads.ts --limebase
// bun e2e/bench/reads.ts --compare /path/to/base /path/to/candidate
import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createClient } from "@libsql/client";
import { connect } from "@tursodatabase/serverless";
import {
  appliedRevision,
  clusterWorkspace,
  nodeAddresses,
} from "../helpers/cluster-scenarios";
import { withSqld } from "../helpers/sqld";
import { authToken, eventually, repo } from "../helpers/workspace";
import { withPostgresStandby } from "./postgres-standby";
import {
  customerOrdersSql,
  ledgerSql,
  load,
  read,
  readCustomer,
  rowsPerRequest,
  seed,
  seeded,
  seedStatements,
  verify,
  verifyCustomerOrders,
} from "./shopping";

const args = Bun.argv.slice(2);
const [sqld, pgBin] = args;
const compare = args[0] === "--compare";
const shortCursor = compare || args[2] === "--short-cursor";
let arm = "";
const limebaseOnly = sqld === "--limebase" && pgBin === undefined;
const sdkOnly = sqld === "--turso-sdk" && pgBin === undefined;
assert(
  compare
    ? args.length === 3
    : limebaseOnly ||
        sdkOnly ||
        (sqld && pgBin && args.length === (shortCursor ? 3 : 2)),
  "pass --limebase, --turso-sdk, --compare <base> <candidate>, or <sqld> <PostgreSQL bin directory> [--short-cursor]",
);
const release = join(
  Bun.env.CARGO_TARGET_DIR ?? join(repo, "target"),
  "release",
);
const readers = 8;

async function measure(
  trial: number,
  engine: string,
  query: (i: number) => Promise<void>,
) {
  // Keep the comparison bounded even when each cursor stalls on a delayed ACK.
  const cursor = shortCursor && engine === "limebase-turso-all";
  for (const [stage, count] of [
    ["warmup", cursor ? 128 : 2048],
    ["timed", cursor ? 512 : compare ? 16_384 : 65_536],
  ] as const) {
    const result = await load(count, readers, query);
    assert.equal(result.rejected.length, 0);
    console.log(
      [
        trial,
        arm + engine,
        stage,
        count,
        result.completed_rows,
        result.seconds.toFixed(6),
        result.rows_per_sec.toFixed(3),
        result.p95_ms.toFixed(3),
      ].join(","),
    );
  }
}

async function tursoSdkReads(trial: number, url: string, token: string) {
  // Each Turso connection serializes its requests. Give each reader a connection.
  const clients = Array.from({ length: readers }, () =>
    connect({ url, authToken: token }),
  );
  const idle = clients.slice();
  try {
    for (const method of trial % 2 ? ["all", "batch"] : ["batch", "all"]) {
      await measure(trial, `limebase-turso-${method}`, async (i) => {
        const buyer = readCustomer(i);
        const args = [buyer, rowsPerRequest];
        const client = idle.pop()!;
        try {
          const rows: { id: number; customer: number; cents: number }[] =
            method === "all"
              ? await client.all(customerOrdersSql, args)
              : (await client.batch([{ sql: customerOrdersSql, args }]))[0]
                  .rows;
          verifyCustomerOrders(
            rows.map((r) => [r.id, r.customer, r.cents]),
            buyer,
          );
        } finally {
          idle.push(client);
        }
      });
    }
  } finally {
    await Promise.all(clients.map((client) => client.close()));
  }
}

async function httpReads(
  trial: number,
  engine: string,
  url: string,
  replicaUrl: string,
  token?: string,
) {
  const primary = createClient({ url, authToken: token, concurrency: readers });
  const replica = createClient({ url: replicaUrl, authToken: token });
  try {
    await seed(primary);
    await verify(primary, seeded);
    await eventually(() => verify(replica, seeded), 120_000);
    if (engine === "limebase") {
      const database = url.replace(/\/$/, "");
      const revision = await appliedRevision(database);
      assert(revision && revision > 0);
      await eventually(async () => {
        const response = await fetch(database + "/cluster/v1/status", {
          headers: { authorization: "Bearer " + token },
          signal: AbortSignal.timeout(3000),
        });
        assert.equal(response.status, 200);
        assert.equal((await response.json()).archived_revision, revision);
      });
    }
    if (!sdkOnly) await measure(trial, engine, (i) => read(primary, i));
    if (engine === "limebase") await tursoSdkReads(trial, url, authToken);
  } finally {
    primary.close();
    replica.close();
  }
}

async function limebase(trial: number, binary = join(release, "limebase")) {
  await using room = await clusterWorkspace(
    "read-bench",
    ["main"],
    undefined,
    "",
    binary,
  );
  const [primary, replica] = nodeAddresses(2, "main");
  const env = { PATH: Bun.env.PATH };
  await room.startNode(primary, { env });
  await room.startNode(replica, { env, writerUrl: primary });
  await eventually(async () =>
    assert.equal((await fetch(primary + "/ready/primary")).status, 204),
  );
  await httpReads(
    trial,
    "limebase",
    primary + "/",
    replica + "-replica/",
    authToken,
  );
}

async function libsql(trial: number) {
  await withSqld(sqld, (url, replica) =>
    httpReads(trial, "libsql", url, replica),
  );
}

async function postgres(trial: number) {
  await withPostgresStandby(pgBin, async (primary, replica) => {
    for (const sql of seedStatements()) await primary.unsafe(sql);
    for (const db of [primary, replica]) {
      await eventually(async () => {
        const [ledger] = await db.unsafe(ledgerSql).values();
        assert.deepEqual(ledger.map(Number), [seeded, 0, seeded - 1, 0]);
      });
    }
    await measure(trial, "postgres", async (i) => {
      const buyer = readCustomer(i);
      const rows = await primary`SELECT id,customer,cents FROM orders
          WHERE customer=${buyer} ORDER BY id DESC LIMIT ${rowsPerRequest}`.values();
      verifyCustomerOrders(rows, buyer);
    });
  });
}

async function turso(trial: number) {
  const dir = await mkdtemp(join(tmpdir(), "limebase-embedded-reads-"));
  try {
    const result =
      await Bun.$`${join(release, "examples/write_paths")} turso-read ${dir}`.quiet();
    for (const line of result.stdout.toString().trim().split("\n"))
      console.log(`${trial},${line}`);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
}

console.log(
  "trial,engine,stage,queries,returned_rows,seconds,rows_per_sec,p95_ms",
);
if (compare) {
  const [, base, candidate] = args;
  for (let pair = 1; pair <= 8; pair++) {
    for (const name of pair % 2
      ? ["base", "candidate"]
      : ["candidate", "base"]) {
      arm = name + "-";
      await limebase(pair, name === "base" ? base : candidate);
    }
  }
} else {
  const engines =
    limebaseOnly || sdkOnly ? [limebase] : [limebase, turso, libsql, postgres];
  for (let trial = 0; trial < 3; trial++) {
    for (let i = 0; i < engines.length; i++) {
      await engines[(trial + i) % engines.length](trial + 1);
    }
  }
}
