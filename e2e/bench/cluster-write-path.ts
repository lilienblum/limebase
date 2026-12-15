// CLI modes use identical libSQL requests and receipt collection. The two-node
// run places both processes on this host and shares only the archive directory.
// Catch-up is the first observed watermark after the last acknowledgment (5 ms
// polls), followed by UUID and ledger verification. Stack sampling runs separately.
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { createClient } from "@libsql/client";
import {
  appliedRevision,
  clusterWorkspace,
  nodeAddresses,
} from "../helpers/cluster-scenarios";
import { authToken, eventually } from "../helpers/workspace";
import {
  load,
  rowsPerRequest,
  seed,
  seeded,
  verify,
  verifyWrites,
  writeTransaction,
} from "./shopping";

export const clusterColumns =
  "replica_catchup_ms,archive_catchup_ms,revision,receipt_id,ledger_rows";

export type CliMode = "two-node-local" | "archive-cli" | "standalone-cli";

export async function clusterWritePath(
  trial: number,
  executable: string,
  mode: CliMode = "two-node-local",
  label: string = mode,
) {
  await using room = await clusterWorkspace(
    "native-write-bench",
    ["main"],
    undefined,
    "",
    executable,
  );
  const [primary, replica] = nodeAddresses(2, "main");
  const env = { PATH: Bun.env.PATH };
  const archive = mode !== "standalone-cli";
  if (archive) {
    await room.startNode(primary, { env });
    if (mode === "two-node-local")
      await room.startNode(replica, { writerUrl: primary, env });
    await eventually(async () =>
      assert.equal((await fetch(primary + "/ready/primary")).status, 204),
    );
  } else {
    await room.start([], { listen: new URL(primary).host, env });
  }
  let receipt = { revision: 0, id: "" };
  const db = createClient({
    url: primary + "/",
    authToken,
    concurrency: 8,
    fetch: async (input: Request) => {
      const reply = await fetch(input, { signal: AbortSignal.timeout(30_000) });
      const revision = Number(reply.headers.get("x-limebase-commit-revision"));
      if (revision > receipt.revision) {
        const id = reply.headers.get("x-limebase-commit-id");
        assert(id);
        receipt = { revision, id };
      }
      return reply;
    },
  });
  const reader =
    mode === "two-node-local"
      ? createClient({
          url: replica + "-replica/",
          authToken,
          fetch: (input: Request) =>
            fetch(input, { signal: AbortSignal.timeout(30_000) }),
        })
      : undefined;
  const status = async () => {
    const response = await fetch(primary + "/cluster/v1/status", {
      headers: { authorization: "Bearer " + authToken },
      signal: AbortSignal.timeout(3000),
    });
    assert.equal(response.status, 200);
    return response.json() as Promise<{ archived_revision?: number }>;
  };
  const wait = async (predicate: () => Promise<boolean>) => {
    await eventually(async () => assert(await predicate()), 120_000, 5);
    return performance.now();
  };
  const catchup = () =>
    Promise.all([
      reader
        ? wait(
            async () => (await appliedRevision(replica)) === receipt.revision,
          )
        : undefined,
      archive
        ? wait(
            async () => (await status()).archived_revision === receipt.revision,
          )
        : undefined,
    ]);
  try {
    await seed(db);
    assert(receipt.revision > 0);
    await catchup();
    await verify(db, seeded);
    if (reader) await verify(reader, seeded);
    let first = seeded;
    for (const [stage, count] of [
      ["warmup", 512],
      ["timed", 4096],
    ] as const) {
      const floor = receipt.revision;
      let lastAck = 0;
      const result = await load(count, 8, async (i) => {
        await writeTransaction(
          db,
          "BEGIN CONCURRENT",
          first + i * rowsPerRequest,
        );
        lastAck = performance.now();
      });
      assert.equal(result.rejected.length, 0);
      assert.equal(receipt.revision, floor + count);
      const [observed, archived] = await catchup();
      if (reader) {
        // Status reports revision. The signed receiver marker records the UUID.
        const marker = await readFile(
          join(
            room.nodeDir(replica),
            "replica",
            "sql",
            "main",
            "data",
            "current",
          ),
        );
        const manifest = JSON.parse(marker.subarray(8 + 32).toString());
        assert.deepEqual(manifest.receipt, receipt);
      }
      const rows = first + count * rowsPerRequest;
      await verifyWrites(db, first, count, []);
      await verify(db, rows);
      if (reader) await verify(reader, rows);
      console.log(
        [
          trial,
          label,
          stage,
          count,
          result.seconds.toFixed(6),
          result.rows_per_sec.toFixed(3),
          result.p95_ms.toFixed(3),
          "",
          "",
          "",
          observed === undefined ? "" : (observed - lastAck).toFixed(3),
          archived === undefined ? "" : (archived - lastAck).toFixed(3),
          receipt.revision,
          receipt.id,
          rows,
        ].join(","),
      );
      first = rows;
    }
  } finally {
    reader?.close();
    db.close();
  }
}

// bun e2e/bench/cluster-write-path.ts /path/to/base /path/to/candidate
if (import.meta.main) {
  const [base, candidate] = Bun.argv.slice(2);
  assert(base && candidate, "pass both server executables");
  console.log(
    "trial,engine,stage,transactions,seconds,rows_per_sec,p95_ms,mean_begin_ms,mean_sql_ms,mean_commit_ms," +
      clusterColumns,
  );
  for (let pair = 1; pair <= 8; pair++) {
    for (const arm of pair % 2
      ? ["base", "candidate"]
      : ["candidate", "base"]) {
      await clusterWritePath(
        pair,
        arm === "base" ? base : candidate,
        "two-node-local",
        arm + "-two-node-local",
      );
    }
  }
}
