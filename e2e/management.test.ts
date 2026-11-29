import assert from "node:assert/strict";
import { join } from "node:path";
import { test } from "bun:test";
import { withArchive } from "./archive-fixture";
import { clusterWorkspace, execute, nodeAddresses } from "./cluster-scenarios";
import {
  authToken,
  binary,
  buildTestServer,
  encryptionKey,
  eventually,
  workspace,
} from "./fixtures";

buildTestServer();

const peerToken = "cluster-integration-test";

function management(url: string, token?: string, database?: string) {
  const target = ["--url", url];
  if (database) target.push("--database", database);
  return (command: "status" | "backup", ...options: string[]) =>
    Bun.$`${binary} ${command} ${target} ${options}`
      .env({
        LIMEBASE_AUTH_TOKEN: authToken,
        ...(token ? { LIMEBASE_REPLICATION_TOKEN: token } : {}),
      })
      .quiet();
}

type Member = {
  node: string;
  status: {
    write_ready: boolean;
    local_ready: boolean;
    applied_revision: number | null;
    archived_revision?: number;
  } | null;
  error: string | null;
};

test("a disk-only server reports local commits and rejects backup without an archive", async () => {
  const room = await workspace("direct-status");
  const server = await room.start(["--data-dir", join(room.root, "data")]);
  const write = await execute(
    server.url,
    "CREATE TABLE orders(id INTEGER PRIMARY KEY)",
  );
  const cli = management(server.url);
  const report = await cli("status", "--json").json();
  assert.equal(report.storage_mode, "direct");
  assert.equal(report.applied_revision, Number(write.revision));
  const summary = await cli("status").text();
  assert.match(summary, /direct storage/);
  assert.match(summary, /no separate archive/i);
  const failed = await cli("backup").nothrow();
  assert.notEqual(failed.exitCode, 0);
  assert.match(failed.stderr.toString(), /no separate backup archive/i);
  await server.stop();
}, 30_000);

test(
  "manual backup confirms a recoverable ledger across a bucket outage",
  () =>
    withArchive(async (env, { access, totals }) => {
      const room = await workspace("manual-backup", "shop", env);
      const start = (disk: string) =>
        room.start(["--s3", "--cluster-local-dir", disk]);
      const writer = await start(join(room.root, "writer"));
      const url = writer.url;
      const cli = management(url);
      const schema = await eventually(() =>
        execute(
          url,
          "CREATE TABLE ledger(id INTEGER PRIMARY KEY, cents INTEGER)",
        ),
      );
      const first = await cli("backup").json();
      assert.equal(first.target_revision, Number(schema.revision));
      assert.equal(first.archived_revision, first.target_revision);

      access.available = false;
      const payment = await execute(url, "INSERT INTO ledger VALUES (1,95)");
      const rejected = await cli("backup").nothrow();
      assert.notEqual(rejected.exitCode, 0);
      const status = await cli("status", "--json").json();
      assert.equal(status.writer, "local");
      assert.equal(status.node, "local");
      const self: Member = status.members.find(
        (m: Member) => m.node === status.node,
      );
      assert.equal(self.status?.applied_revision, Number(payment.revision));
      assert.equal(self.status?.archived_revision, first.archived_revision);
      assert.equal(status.archive.source, "writer");
      assert.equal(status.archive.revision, first.archived_revision);
      const summary = await cli("status").text();
      assert.match(
        summary,
        new RegExp(`Backup\\s+revision ${first.archived_revision}\\b`),
      );
      const refund = await execute(url, "INSERT INTO ledger VALUES (2,-95)");

      access.available = true;
      const backups = await Promise.all(
        Array.from({ length: 3 }, () => cli("backup").json()),
      );
      for (const backup of backups) {
        assert.equal(backup.target_revision, Number(refund.revision));
        assert.equal(backup.archived_revision, backup.target_revision);
      }
      const puts = totals.confirmationPuts;
      assert.deepEqual(await cli("backup").json(), backups[0]);
      assert.equal(totals.confirmationPuts, puts);

      access.available = false;
      await execute(url, "INSERT INTO ledger VALUES (3,37)");
      await writer.stop("SIGKILL");
      access.available = true;
      const freshDisk = join(room.root, "recovered");
      await Bun.$`${binary} recover --s3 --storage-prefix shop --cluster-local-dir ${freshDisk}`
        .env({ ...env, LIMEBASE_ENCRYPTION_KEY: encryptionKey })
        .quiet();
      const replacement = await start(freshDisk);
      await eventually(async () => {
        const { result } = await execute(
          replacement.url,
          "SELECT id,cents FROM ledger ORDER BY id",
        );
        assert.deepEqual(result.rows, [
          [
            { type: "integer", value: "1" },
            { type: "integer", value: "95" },
          ],
          [
            { type: "integer", value: "2" },
            { type: "integer", value: "-95" },
          ],
        ]);
      });
      await replacement.stop("SIGKILL");
    }),
  150_000,
);

test(
  "status on a named replica reports its position when the writer is offline",
  () =>
    withArchive(async (env, { access }) => {
      const [a, b] = nodeAddresses(2);
      const room = await clusterWorkspace(
        "management",
        ["orders", "catalog"],
        env,
      );
      const writer = await room.startNode(a, { peers: [b] });
      const replica = await room.startNode(b, { writerUrl: a });
      const writerCli = management(a, peerToken, "orders");
      const replicaCli = management(b, peerToken, "orders");
      const mount = "/databases/orders";
      const aOrders = a + mount + "/";
      const bOrders = b + mount + "/";
      const orders = await eventually(() =>
        execute(a + mount, "CREATE TABLE orders(id INTEGER PRIMARY KEY)"),
      );
      const flushed = await eventually(() => replicaCli("backup").json());
      assert.equal(flushed.archived_revision, Number(orders.revision));
      await eventually(async () =>
        assert.equal(
          (await management(a, peerToken, "catalog")("backup").json())
            .target_revision,
          0,
        ),
      );
      for (const command of ["status", "backup"] as const) {
        const denied = await management(
          a,
          undefined,
          "orders",
        )(command).nothrow();
        assert.notEqual(denied.exitCode, 0);
        assert.match(denied.stderr.toString(), /401|unauthorized/i);
      }
      await eventually(async () => {
        const report = await replicaCli("status", "--json").json();
        assert.equal(report.node, bOrders);
        assert.equal(report.writer, aOrders);
        assert.equal(report.members.length, 2);
        const writer: Member = report.members.find(
          (m: Member) => m.node === aOrders,
        );
        const replica: Member = report.members.find(
          (m: Member) => m.node === bOrders,
        );
        assert.equal(writer.status?.write_ready, true);
        assert.equal(writer.status?.archived_revision, Number(orders.revision));
        assert.equal(replica.status?.applied_revision, Number(orders.revision));
      });
      const fromWriter = await writerCli("status", "--json").json();
      assert.equal(fromWriter.writer, aOrders);
      const peer: Member = fromWriter.members.find(
        (m: Member) => m.node === bOrders,
      );
      assert.equal(peer.status?.applied_revision, Number(orders.revision));
      await writer.stop("SIGKILL");
      const offline = await replicaCli("status", "--json").json();
      assert.equal(offline.writer, aOrders);
      assert.equal(offline.archive.source, "archive");
      assert.equal(offline.archive.revision, Number(orders.revision));
      const missing: Member = offline.members.find(
        (m: Member) => m.node === aOrders,
      );
      const live: Member = offline.members.find(
        (m: Member) => m.node === bOrders,
      );
      assert.equal(missing.status, null);
      assert(missing.error);
      assert.equal(live.status?.write_ready, false);
      assert.equal(live.status?.applied_revision, Number(orders.revision));
      const summary = await replicaCli("status").text();
      assert(summary.includes(aOrders));
      assert(summary.includes(bOrders));
      assert.match(summary, /verified from archive/i);
      assert.match(summary, /unknown/i);
      const unavailable = await replicaCli("backup").nothrow();
      assert.notEqual(unavailable.exitCode, 0);
      access.available = false;
      const isolated = await replicaCli("status", "--json").json();
      assert.equal(isolated.archive.source, "unknown");
      assert(isolated.archive.reason);
      assert.equal(isolated.archive.revision, undefined);
      await replica.stop("SIGKILL");
    }),
  60_000,
);
