import assert from "node:assert/strict";
import { mkdir, readdir, readFile } from "node:fs/promises";
import { join } from "node:path";
import { describe, test } from "bun:test";
import { waitForArchive } from "../helpers/archive-fixture";
import {
  appliedRevision,
  execute,
  nodeAddresses,
} from "../helpers/cluster-scenarios";
import {
  buildTestServer,
  clusterWorkspace,
  recoverWriter,
  eventually,
} from "../helpers/fixtures";
import { withRustFS } from "../helpers/rustfs-container";

async function assertEncryptedFiles(directory: string, marker: Buffer) {
  let files = 0;
  for (const entry of await readdir(directory, {
    withFileTypes: true,
    recursive: true,
  })) {
    if (!entry.isFile()) continue;
    const path = join(entry.parentPath, entry.name);
    const bytes = await readFile(path);
    assert(!bytes.includes(marker), `plaintext row data in ${path}`);
    if (bytes.length) files++;
  }
  assert(files > 0, `no files inspected in ${directory}`);
}

describe("Encrypted local storage", () => {
  buildTestServer();

  test(
    "a live writer and replica keep row contents encrypted through restart and archive recovery",
    () =>
      withRustFS(async (env) => {
        const [primary, replica, restored] = nodeAddresses(3, "main");
        const room = await clusterWorkspace("encrypted-storage", ["main"], env);
        const start = async (url: string, writerUrl?: string) => {
          // Include the engine's temporary files in the node's at-rest checks.
          const tmp = join(room.nodeDir(url), "tmp");
          await mkdir(tmp, { recursive: true });
          return room.startNode(url, {
            writerUrl,
            env: { ...env, TMPDIR: tmp },
          });
        };
        let writer = await start(primary);
        const follower = await start(replica, primary);
        const marker = "private-order-" + crypto.randomUUID();
        await eventually(() => execute(primary, "SELECT 1"));
        // The first revision is a multi-page checkpoint. Later writes alter only one row.
        const count = 144;
        await execute(
          primary,
          `CREATE TABLE orders AS WITH RECURSIVE n(i) AS (
        VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<${count}
      ) SELECT i AS id, '${marker}-' || i AS note, randomblob(32768) AS payload FROM n`,
        );
        const ledger = async (url: string, local = false) => {
          const route = local ? { read: "replica" as const } : {};
          const total = await execute(
            url,
            "SELECT count(*) FROM orders",
            route,
          );
          assert.equal(Number(total.result.rows[0][0].value), count);
          const entries: string[][] = [];
          for (let first = 1; first <= count; first += 12) {
            const reply = await execute(
              url,
              `SELECT id, note, hex(payload) FROM orders
            WHERE id BETWEEN ${first} AND ${first + 11} ORDER BY id`,
              route,
            );
            for (const row of reply.result.rows) {
              const [id, note, payload] = row.map(
                (cell: { value: string }) => cell.value,
              );
              assert.equal(Number(id), entries.length + 1);
              assert.equal(payload.length, 65536);
              entries.push([
                id,
                note,
                new Bun.CryptoHasher("sha256").update(payload).digest("hex"),
              ]);
            }
          }
          assert.equal(entries.length, count);
          return entries;
        };
        const expected = await ledger(primary);
        assert(expected.every(([id, note]) => note === marker + "-" + id));
        const update = await execute(
          primary,
          `UPDATE orders SET note='${marker}-paid' WHERE id=42`,
        );
        expected[41][1] = marker + "-paid";
        const revision = Number(update.revision);
        assert(revision > 1);
        await waitForArchive(primary, revision);
        await eventually(async () =>
          assert.equal(await appliedRevision(replica), revision),
        );
        assert.deepEqual(await ledger(replica, true), expected);

        const pending = await execute(primary, "BEGIN CONCURRENT");
        const uncommitted = await execute(
          primary,
          `UPDATE orders SET note='${marker}-pending' WHERE id=7`,
          { baton: pending.baton },
        );
        assert(uncommitted.baton);
        // Freeze both processes to inspect their live native files, including sidecars.
        writer.signal("SIGSTOP");
        follower.signal("SIGSTOP");
        try {
          for (const url of [primary, replica]) {
            await assertEncryptedFiles(room.nodeDir(url), Buffer.from(marker));
          }
        } finally {
          follower.signal("SIGCONT");
          writer.signal("SIGCONT");
        }
        await writer.stop("SIGKILL");
        await follower.stop("SIGKILL");
        writer = await start(primary);
        await eventually(() => execute(primary, "SELECT 1"));
        assert.deepEqual(await ledger(primary), expected);
        await writer.stop("SIGKILL");

        const copy = room.nodeDir(restored);
        await recoverWriter(copy, ["--storage-prefix", room.prefix], env);
        const replacement = await room.start(["--dir", copy], {
          listen: new URL(restored).host,
        });
        await eventually(() => execute(restored, "SELECT 1"));
        assert.deepEqual(await ledger(restored), expected);
        await replacement.stop("SIGKILL");
        await assertEncryptedFiles(room.nodeDir(restored), Buffer.from(marker));
      }),
    120_000,
  );
});
