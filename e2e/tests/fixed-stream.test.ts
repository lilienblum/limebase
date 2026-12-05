import assert from "node:assert/strict";
import { Readable } from "node:stream";
import { join } from "node:path";
import { describe, onTestFinished, test } from "bun:test";
import { waitForArchive, withArchive } from "../helpers/archive-fixture";
import {
  appliedRevision,
  execute,
  nodeAddresses,
} from "../helpers/cluster-scenarios";
import {
  clusterWorkspace,
  buildTestServer,
  eventually,
} from "../helpers/fixtures";
import { streamRelay } from "../helpers/stream-relay";

describe("Replication streams", () => {
  buildTestServer();

  test(
    "overlapping MVCC writes survive a primary restart and replicate",
    () =>
      withArchive(async (env, archive) => {
        const room = await clusterWorkspace("concurrent-writes", ["main"], env);
        const [primary, replica] = nodeAddresses(2, "main");
        const writer = await room.startNode(primary);
        const mirror = await room.startNode(replica, { writerUrl: primary });
        await eventually(async () =>
          assert((await fetch(primary + "/ready/primary")).ok),
        );
        const schema = await execute(
          primary,
          "CREATE TABLE orders(id INTEGER PRIMARY KEY, data BLOB NOT NULL)",
        );
        await waitForArchive(primary, Number(schema.revision));
        await eventually(async () =>
          assert.equal(await appliedRevision(replica), Number(schema.revision)),
        );
        await mirror.stop("SIGKILL");
        archive.access.available = false;
        const ids = Array.from({ length: 8 }, (_, i) => i + 1);
        const bytes = (id: number) => (id === 7 ? 128 : 72) * 1024;
        // Every session must finish its INSERT before any session may commit.
        const staged = await Promise.all(
          ids.map(async (id) => {
            const begin = await execute(primary, "BEGIN CONCURRENT");
            return execute(
              primary,
              `INSERT INTO orders VALUES (${id},zeroblob(${bytes(id)}))`,
              {
                baton: begin.baton,
              },
            );
          }),
        );
        const select =
          "SELECT id, length(data), data = zeroblob(length(data)) FROM orders ORDER BY id";
        assert.deepEqual((await execute(primary, select)).result.rows, []);
        await execute(primary, "ROLLBACK", { baton: staged.pop()!.baton });
        const committed = await Promise.all(
          staged.map(({ baton }) => execute(primary, "COMMIT", { baton })),
        );
        await writer.stop("SIGKILL");
        const revisions = committed
          .map((r) => Number(r.revision))
          .sort((a, b) => a - b);
        assert.deepEqual(
          revisions,
          ids.slice(0, -1).map((id) => Number(schema.revision) + id),
        );
        await room.startNode(primary);
        const expected = ids.slice(0, -1).map((id) =>
          [id, bytes(id), 1].map((n) => ({
            type: "integer",
            value: String(n),
          })),
        );
        await eventually(async () =>
          assert.deepEqual(
            (await execute(primary, select)).result.rows,
            expected,
          ),
        );
        await room.startNode(replica, { writerUrl: primary });
        await eventually(async () =>
          assert.equal(await appliedRevision(replica), revisions.at(-1)),
        );
        assert.deepEqual(
          (await execute(replica, select, { read: "replica" })).result.rows,
          expected,
        );
      }),
    60_000,
  );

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
    "a replica killed within a native transfer resumes at its exact signed receipt",
    () =>
      withArchive(async (env, archive) => {
        const [writerUrl, replicaUrl] = nodeAddresses(2, "main");
        const room = await clusterWorkspace("group-restart", ["main"], env);
        let hold = false;
        const relay = await streamRelay(writerUrl, { holdStream: () => hold });
        onTestFinished(() => relay.close());
        const writer = await room.startNode(writerUrl);
        const startReplica = () =>
          room.startNode(replicaUrl, {
            writerUrl,
            env: { ...env, ...relay.env },
          });
        let replica = await startReplica();
        const schema = await eventually(() =>
          execute(
            writerUrl,
            "CREATE TABLE orders(id INTEGER PRIMARY KEY,cents INTEGER)",
          ),
        );
        await waitForArchive(writerUrl, Number(schema.revision));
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
            writerUrl,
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
        const header = await read(2);
        const manifestLength = header.readUInt16BE();
        const metadata = await read(manifestLength);
        const manifest = JSON.parse(metadata.subarray(40).toString());
        assert.deepEqual(manifest.receipt, receipts.at(-1));
        assert(manifest.size > 1);
        outgoing.write(Buffer.concat([header, metadata, await read(1)]));
        assert.equal(
          await appliedRevision(replicaUrl),
          Number(schema.revision),
        );
        await replica.stop("SIGKILL");
        const marker = await Bun.file(
          join(
            room.nodeDir(replicaUrl),
            "replica",
            room.prefix,
            ".limebase-databases",
            "main",
            "data",
            "current",
          ),
        ).arrayBuffer();
        const prefix = JSON.parse(
          Buffer.from(marker).subarray(40).toString(),
        ).receipt;
        assert.deepEqual(prefix, {
          revision: Number(schema.revision),
          id: schema.id,
        });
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
    "an offline replica crosses a native checkpoint after a primary crash and retains its suffix",
    () =>
      withArchive(async (env, archive) => {
        const [primaryUrl, replicaUrl] = nodeAddresses(2, "main");
        const room = await clusterWorkspace("retained-history", ["main"], env);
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
          assert.equal(
            await appliedRevision(replicaUrl),
            Number(first.revision),
          ),
        );
        await replica.stop("SIGKILL");

        const data = join(
          room.nodeDir(primaryUrl),
          "replica",
          room.prefix,
          ".limebase-databases",
          "main",
          "data",
        );
        const insert = (id: number) =>
          execute(primaryUrl, `INSERT INTO orders VALUES (${id}, ${17 * id})`);
        const ledger = async (
          url: string,
          n: number,
          options: Parameters<typeof execute>[2] = {},
        ) => {
          const { result, baton } = await execute(
            url,
            "SELECT id,cents FROM orders ORDER BY id",
            options,
          );
          assert.deepEqual(
            result.rows.map((row: { value: string }[]) =>
              row.map((v) => Number(v.value)),
            ),
            Array.from({ length: n }, (_, i) => [i + 1, 17 * (i + 1)]),
          );
          return baton;
        };
        await insert(1);
        const pinned = await execute(primaryUrl, "BEGIN TRANSACTION READONLY", {
          read: "replica",
        });
        assert(pinned.baton);
        let baton = pinned.baton;
        for (let id = 2; id <= 32; id++) await insert(id);
        baton = (await ledger(primaryUrl, 1, { read: "replica", baton }))!;
        await execute(primaryUrl, "COMMIT", { read: "replica", baton });
        // Force a new native checkpoint beyond the bounded log replay window.
        const large = await execute(
          primaryUrl,
          "CREATE TABLE heavy AS SELECT randomblob(35651584) AS body",
        );
        await waitForArchive(primaryUrl, Number(large.revision));
        assert((await Bun.file(join(data, "main.db")).size) > 32 * 1024 * 1024);
        archive.access.available = false;
        const tail = await insert(33);
        await primary.stop("SIGKILL");
        primary = await room.startNode(primaryUrl);
        await eventually(() => ledger(primaryUrl, 33));
        replica = await startReplica();
        await eventually(
          async () =>
            assert.equal(
              await appliedRevision(replicaUrl),
              Number(tail.revision),
            ),
          90000,
        );
        const suffix = await insert(34);
        await eventually(async () =>
          assert.equal(
            await appliedRevision(replicaUrl),
            Number(suffix.revision),
          ),
        );
        await primary.stop("SIGKILL");
        await ledger(replicaUrl, 34, {
          read: "replica",
          minimum: suffix.revision!,
        });
        await replica.stop("SIGKILL");
        replica = await startReplica();
        await eventually(() =>
          ledger(replicaUrl, 34, {
            read: "replica",
            minimum: suffix.revision!,
          }),
        );
        const blob = await execute(
          replicaUrl,
          "SELECT length(body) FROM heavy",
          { read: "replica" },
        );
        assert.equal(blob.result.rows[0][0].value, "35651584");
        await replica.stop("SIGKILL");
      }),
    240_000,
  );
});
