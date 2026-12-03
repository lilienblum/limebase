import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { describe, test } from "bun:test";
import { waitForArchive, withArchive } from "../helpers/archive-fixture";
import { appliedRevision, execute } from "../helpers/cluster-scenarios";
import {
  authToken,
  buildTestServer,
  eventually,
  fixedFixture,
} from "../helpers/fixtures";

// The primary supplies the same authenticated checkpoint or suffix to a peer.
async function checkReceipt(writer: string, revision: number, id: string) {
  const subscribe = (cursor: Buffer) =>
    fetch(writer + "/cluster/v1/stream", {
      method: "POST",
      headers: { authorization: "Bearer " + authToken },
      body: new Uint8Array(cursor),
      signal: AbortSignal.timeout(10_000),
    });
  let cursor: Buffer = Buffer.alloc(0);
  let prior = -1;
  for (;;) {
    const response = await subscribe(cursor);
    assert.equal(response.status, 200);
    const body = Buffer.from(await response.arrayBuffer());
    const length = body.readUInt16BE();
    assert(length > 40 && body.length >= 2 + length);
    cursor = body.subarray(2, 2 + length);
    const { receipt } = JSON.parse(cursor.subarray(40).toString());
    const current = receipt?.revision ?? 0;
    assert(current > prior && current <= revision);
    if (current === revision) {
      assert.equal(receipt.id, id);
      break;
    }
    prior = current;
  }
  const invalid = Buffer.from(cursor);
  invalid[8] = invalid[8]! ^ 1;
  const refused = await subscribe(invalid);
  assert(refused.status >= 400);
  await refused.body?.cancel();
}

describe("Native commit recovery", () => {
  buildTestServer();

  test(
    "an acknowledged transaction survives SIGKILL and retains its receipt through replica and archive recovery",
    () =>
      withArchive(async (env, archive) => {
        const pair = await fixedFixture(env);
        const { writerUrl, replicaUrl } = pair;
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
          await checkReceipt(writerUrl, revision, id);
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

        // The archive still ends at the seed. The manual restore needs the replica suffix.
        archive.access.available = true;
        const fromReplica = pair.writerDisk + "-from-replica";
        await pair.recover(fromReplica);
        writer = await pair.startWriter(fromReplica);
        await verifyWriter();
        await waitForArchive(writerUrl, revision);
        await writer.stop("SIGKILL");

        const fromArchive = pair.writerDisk + "-from-archive";
        await pair.recoverArchive(fromArchive);
        writer = await pair.startWriter(fromArchive);
        await verifyWriter();
        await writer.stop("SIGKILL");
      }),
    120_000,
  );
});
