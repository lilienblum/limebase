import assert from "node:assert/strict";
import { Readable } from "node:stream";
import { join } from "node:path";
import { onTestFinished, test } from "bun:test";
import { waitForArchive, withArchive } from "./archive-fixture";
import {
  appliedRevision,
  clusterWorkspace,
  execute,
  nodeAddresses,
} from "./cluster-scenarios";
import { buildTestServer, eventually, localPublications } from "./fixtures";
import { streamRelay } from "./stream-relay";

buildTestServer();

// Consume available chunks as they arrive. Asking for the full frame with
// read(size) can keep emitting "readable" for the same partial buffer.
function frameReader(body: Readable) {
  const input = body[Symbol.asyncIterator]();
  let remaining: Buffer = Buffer.alloc(0);
  return async (size: number) => {
    const result = Buffer.allocUnsafe(size);
    let offset = 0;
    while (offset < size) {
      if (remaining.length === 0) {
        const chunk = await input.next();
        assert(!chunk.done, "replication stream closed inside a frame");
        remaining = chunk.value;
      }
      const count = remaining.copy(result, offset);
      remaining = remaining.subarray(count);
      offset += count;
    }
    return result;
  };
}

test("the relay reads across fragmented frame headers and retains the next frame", async () => {
  const input = Readable.from(
    (async function* () {
      yield Buffer.from("1234567");
      await Bun.sleep(1);
      yield Buffer.from("8abc");
    })(),
  );
  const read = frameReader(input);
  assert.equal((await read(8)).toString(), "12345678");
  assert.equal((await read(3)).toString(), "abc");
  await assert.rejects(read(1), /closed inside a frame/);
});

test(
  "a replica killed during grouped replay resumes at its durable receipt",
  () =>
    withArchive(async (env, archive) => {
      const [backend, writerUrl, replicaUrl] = nodeAddresses(3);
      const room = await clusterWorkspace("group-restart", [], env);
      let hold = false;
      const relay = await streamRelay(
        backend,
        Number(new URL(writerUrl).port),
        {
          holdStream: () => hold,
        },
      );
      onTestFinished(() => relay.close());
      const writer = await room.startNode(writerUrl, {
        listen: new URL(backend).host,
      });
      const startReplica = () => room.startNode(replicaUrl, { writerUrl });
      let replica = await startReplica();
      const schema = await eventually(() =>
        execute(
          backend,
          "CREATE TABLE orders(id INTEGER PRIMARY KEY,cents INTEGER)",
        ),
      );
      await waitForArchive(backend, Number(schema.revision));
      await eventually(async () =>
        assert.equal(
          await appliedRevision(replicaUrl),
          Number(schema.revision),
        ),
      );
      await replica.stop("SIGKILL");
      await eventually(() => assert.equal(relay.streams.size, 0));
      archive.access.available = false;

      const receipts = [];
      const orders = [];
      for (let id = 1; id <= 64; id++) {
        const cents = 101 * id;
        const write = await execute(
          backend,
          `INSERT INTO orders VALUES(${id},${cents})`,
        );
        assert(write.revision && write.id);
        receipts.push({ revision: Number(write.revision), id: write.id });
        orders.push([id, cents]);
      }
      hold = true;
      replica = await startReplica();
      const [body, outgoing] = await eventually(() => {
        const entry = [...relay.streams.entries()][0];
        assert(entry);
        return entry;
      });
      const read = frameReader(body);
      const complete = 32;
      const chunks = [];
      for (let i = 0; i <= complete; i++) {
        const header = await read(8);
        const length = Number(header.readBigUInt64BE());
        assert(length > 0 && length <= 512 * 1024);
        chunks.push(header, await read(32 + (i < complete ? length : 1)));
      }
      outgoing.write(Buffer.concat(chunks));
      const prefix = receipts[complete - 1];
      await eventually(async () =>
        assert.equal(await appliedRevision(replicaUrl), prefix.revision),
      );
      await replica.stop("SIGKILL");
      const journal = await localPublications(
        join(
          room.nodeDir(replicaUrl),
          "replica",
          "data",
          room.prefix,
          "commits",
        ),
      );
      const frames = [...journal.keys()].filter(
        (start) => start > Number(schema.revision),
      );
      assert(
        frames.length > 0 && frames.length < complete,
        "expected grouped journal frames",
      );

      const reconnect = relay.cursors.length;
      hold = false;
      replica = await startReplica();
      const tip = receipts.at(-1)!;
      await eventually(async () =>
        assert.equal(await appliedRevision(replicaUrl), tip.revision),
      );
      assert.deepEqual(relay.cursors[reconnect], prefix);
      await writer.stop("SIGKILL");
      const { result } = await execute(
        replicaUrl,
        "SELECT id,cents FROM orders ORDER BY id",
        { read: "replica", minimum: String(tip.revision) },
      );
      assert.deepEqual(
        result.rows.map((row: { value: string }[]) =>
          row.map((c) => Number(c.value)),
        ),
        orders,
      );
      await replica.stop("SIGKILL");
    }),
  90_000,
);

test(
  "cleanup survives a primary crash between segments and an offline replica can catch up",
  () =>
    withArchive(async (env, archive) => {
      const [primaryUrl, replicaUrl] = nodeAddresses(2);
      const room = await clusterWorkspace("retained-history", [], env);
      let primary = await room.startNode(primaryUrl);
      const startReplica = () =>
        room.startNode(replicaUrl, { writerUrl: primaryUrl });
      let replica = await startReplica();
      const first = await eventually(() =>
        execute(
          primaryUrl,
          "CREATE TABLE orders(id INTEGER PRIMARY KEY, cents INTEGER)",
        ),
      );
      await eventually(async () =>
        assert.equal(await appliedRevision(replicaUrl), Number(first.revision)),
      );
      await replica.stop("SIGKILL");

      // Force more than one full journal segment while the follower is stopped.
      const key = (first: number) =>
        `${room.prefix}/commits/${String(first).padStart(20, "0")}`;
      const magic = (url: string, first: number) =>
        Bun.file(
          join(room.nodeDir(url), "replica", "data", key(first) + ".log"),
        )
          .slice(0, 4)
          .text();
      assert.equal(await magic(primaryUrl, 1), "LBW1");
      assert.equal(await magic(replicaUrl, 1), "LBW1");
      const orders = 768;
      const insert = (id: number) =>
        execute(primaryUrl, `INSERT INTO orders VALUES (${id}, ${17 * id})`);
      const ledger = async (
        url: string,
        count: number,
        options: Parameters<typeof execute>[2] = {},
      ) => {
        const { result, baton } = await execute(
          url,
          "SELECT id,cents FROM orders ORDER BY id",
          options,
        );
        assert.deepEqual(
          result.rows.map((row: { value: string }[]) =>
            row.map((cell) => Number(cell.value)),
          ),
          Array.from({ length: count }, (_, i) => [i + 1, 17 * (i + 1)]),
        );
        return baton;
      };
      let tip = Number((await insert(1)).revision);
      const { baton } = await execute(
        primaryUrl,
        "BEGIN TRANSACTION READONLY",
        {
          read: "replica",
          minimum: String(tip),
        },
      );
      assert(baton);
      let pinned = await ledger(primaryUrl, 1, { read: "replica", baton });
      for (let id = 2; id <= orders; id++) {
        tip = Number((await insert(id)).revision);
        if (id % 128 === 0) {
          pinned = await ledger(primaryUrl, 1, {
            read: "replica",
            baton: pinned,
          });
        }
        if (id === 580) {
          // Backup has passed this slot. Only the third segment's cleanup
          // verification will need to read it again.
          await waitForArchive(primaryUrl, tip);
          archive.access.blockedPrefix = key(513);
        }
      }
      // The initial bulk load produces a full checkpoint between periodic
      // boundaries. The database then goes idle while cleanup catches up.
      tip = Number(
        (
          await execute(
            primaryUrl,
            "CREATE TABLE catalog AS SELECT zeroblob(262144) AS imported",
          )
        ).revision,
      );
      assert(tip < 1025);
      await waitForArchive(primaryUrl, tip);
      await eventually(
        async () => {
          pinned = await ledger(primaryUrl, 1, {
            read: "replica",
            baton: pinned,
          });
          assert.equal(await magic(primaryUrl, 1), "LBW1");
          assert.equal(await magic(primaryUrl, 257), "LBR1");
          assert(archive.access.deniedPrefixRequests > 0);
          assert.equal(await magic(primaryUrl, 513), "LBW1");
        },
        60_000,
        500,
      );
      await execute(primaryUrl, "COMMIT", { read: "replica", baton: pinned });
      // Idle cache entries on the primary must also release the old segment.
      await eventually(
        async () => assert.equal(await magic(primaryUrl, 1), "LBR1"),
        60_000,
      );

      await primary.stop("SIGKILL");
      archive.access.available = false;
      archive.access.blockedPrefix = "";
      primary = await room.startNode(primaryUrl);
      await eventually(() => ledger(primaryUrl, orders));
      tip = Number((await insert(orders + 1)).revision);
      archive.access.available = true;
      await waitForArchive(primaryUrl, tip);
      await eventually(
        async () => assert.equal(await magic(primaryUrl, 513), "LBR1"),
        60_000,
      );

      replica = await startReplica();
      await eventually(
        async () => assert.equal(await appliedRevision(replicaUrl), tip),
        90_000,
      );
      await eventually(
        async () => assert.equal(await magic(replicaUrl, 1), "LBR1"),
        60_000,
      );
      // Only ordinary SQL inserts follow. The next checkpoint must be made
      // by background maintenance from a patch revision on each node.
      const finalOrders = 1_026;
      for (let id = orders + 2; id <= finalOrders; id++) {
        tip = Number((await insert(id)).revision);
      }
      await waitForArchive(primaryUrl, tip);
      await eventually(async () => {
        assert.equal(await appliedRevision(replicaUrl), tip);
        assert.equal(await magic(primaryUrl, 769), "LBR1");
        assert.equal(await magic(replicaUrl, 769), "LBR1");
      }, 60_000);
      archive.access.available = false;
      await ledger(primaryUrl, finalOrders, {
        read: "replica",
        minimum: String(tip),
      });
      await primary.stop("SIGKILL");
      // No new commit or process restart should be needed to move existing
      // replica readers to the local image after their old frames retire.
      await ledger(replicaUrl, finalOrders, {
        read: "replica",
        minimum: String(tip),
      });
      await replica.stop("SIGKILL");
      primary = await room.startNode(primaryUrl);
      await eventually(() => ledger(primaryUrl, finalOrders));
      await insert(finalOrders + 1);
      await primary.stop("SIGKILL");
      replica = await startReplica();
      await eventually(async () => {
        assert.equal(await appliedRevision(replicaUrl), tip);
        await ledger(replicaUrl, finalOrders, {
          read: "replica",
          minimum: String(tip),
        });
      });
      await replica.stop("SIGKILL");
    }),
  240_000,
);
