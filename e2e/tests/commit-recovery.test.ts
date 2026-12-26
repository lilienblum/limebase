import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { describe, test } from "bun:test";
import { waitForArchive, withArchive } from "../helpers/archive-fixture";
import {
  appliedRevision,
  execute,
  nodeAddresses,
} from "../helpers/cluster-scenarios";
import {
  buildTestServer,
  eventually,
  clusterWorkspace,
  recoverWriter,
} from "../helpers/fixtures";

describe("Native commit recovery", () => {
  buildTestServer();

  test(
    "an acknowledged transaction survives SIGKILL and retains its revision through replica and archive recovery",
    () =>
      withArchive(async (env, archive) => {
        const room = await clusterWorkspace("receipt", ["main"], env);
        const [writerUrl, replicaUrl, restored] = nodeAddresses(3, "main");
        const pair = {
          startWriter: () => room.startNode(writerUrl),
          startReplica: () => room.startNode(replicaUrl, { writerUrl }),
        };
        let writer = await pair.startWriter();
        let replica = await pair.startReplica();
        await eventually(() => execute(writerUrl, "SELECT 1"));
        await execute(
          writerUrl,
          "CREATE TABLE ledger(id INTEGER PRIMARY KEY, cents INTEGER, note BLOB)",
        );
        const seed = await execute(
          writerUrl,
          "INSERT INTO ledger VALUES (1, 100, x'BEEF'), (2, 0, x'')",
        );
        assert(seed.revision && seed.id);
        await waitForArchive(writerUrl, Number(seed.revision));
        await eventually(async () =>
          assert.equal(
            await appliedRevision(replicaUrl),
            Number(seed.revision),
          ),
        );
        await replica.stop("SIGKILL");
        archive.access.available = false;

        // Leave a separate transaction open on the dying writer.
        const pending = await execute(writerUrl, "BEGIN CONCURRENT");
        assert(pending.baton);
        await execute(writerUrl, "INSERT INTO ledger VALUES (3, 99, x'FF')", {
          baton: pending.baton,
        });
        const payload = randomBytes(128 * 1024)
          .toString("hex")
          .toUpperCase();
        const transfer = await execute(writerUrl, "BEGIN CONCURRENT");
        assert(transfer.baton);
        const debit = await execute(
          writerUrl,
          "UPDATE ledger SET cents=cents-37 WHERE id=1",
          { baton: transfer.baton },
        );
        assert(debit.baton);
        const credit = await execute(
          writerUrl,
          `UPDATE ledger SET cents=cents+37, note=x'${payload}' WHERE id=2`,
          { baton: debit.baton },
        );
        assert(credit.baton);
        const ack = await execute(writerUrl, "COMMIT", { baton: credit.baton });
        await writer.stop("SIGKILL");

        const id = ack.id;
        assert(id && ack.revision);
        const revision = Number(ack.revision);
        assert.equal(revision, Number(seed.revision) + 1);
        const ledger = async (url: string, local = false) => {
          const { result } = await execute(
            url,
            "SELECT id, cents, hex(note) FROM ledger ORDER BY id",
            local ? { read: "replica" } : {},
          );
          assert.deepEqual(
            result.rows.map((row: { value: string }[]) =>
              row.map((v) => v.value),
            ),
            [
              ["1", "63", "BEEF"],
              ["2", "37", payload],
            ],
          );
        };
        const verifyWriter = async () => {
          await eventually(() => execute(writerUrl, "SELECT 1"));
          await ledger(writerUrl);
          assert.equal(await appliedRevision(writerUrl), revision);
        };

        // Neither off-machine copy contains the transaction at this restart.
        writer = await pair.startWriter();
        await verifyWriter();
        replica = await pair.startReplica();
        await eventually(async () =>
          assert.equal(await appliedRevision(replicaUrl), revision),
        );
        await writer.stop("SIGKILL");
        await ledger(replicaUrl, true);
        await replica.stop("SIGKILL");

        archive.access.available = true;
        writer = await pair.startWriter();
        await verifyWriter();
        await waitForArchive(writerUrl, revision);
        await writer.stop("SIGKILL");
        const directory = room.nodeDir(restored);
        await recoverWriter(directory, ["--storage-prefix", room.prefix], env);
        const recovered = await room.start(["--dir", directory], {
          listen: new URL(restored).host,
        });
        await ledger(restored);
        await recovered.stop("SIGKILL");
      }),
    120_000,
  );
});
