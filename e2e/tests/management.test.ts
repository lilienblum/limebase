import assert from "node:assert/strict";
import { join } from "node:path";
import { describe, test } from "bun:test";
import {
  GetObjectCommand,
  ListObjectsV2Command,
  PutObjectCommand,
} from "@aws-sdk/client-s3";
import { withArchive } from "../helpers/archive-fixture";
import { withRustFS } from "../helpers/rustfs-container";
import { execute, nodeAddresses } from "../helpers/cluster-scenarios";
import {
  clusterWorkspace,
  authToken,
  binary,
  buildTestServer,
  encryptionKey,
  eventually,
  workspace,
} from "../helpers/fixtures";

describe("Database management", () => {
  buildTestServer();

  test("bucket backup, cleanup and recovery leave unversioned SQL and KV objects alone", async () => {
    await withRustFS(async (env, _endpoint, client) => {
      const Bucket = env.LIMEBASE_STORAGE_BUCKET!;
      const legacy = [
        "sql/main/storage-owner",
        "sql/main/archive/native-v1/through/00000000000000000001",
        "kv/jobs/storage-owner",
        "limebase/v10/sql/main/storage-owner",
      ];
      for (const Key of legacy) {
        await client.send(
          new PutObjectCommand({ Bucket, Key, Body: "preserve " + Key }),
        );
      }
      const { start, root } = await workspace("bucket-layout", null, env);
      const cli = (...args: string[]) =>
        Bun.$`${binary} ${args}`
          .env({
            ...env,
            LIMEBASE_ENCRYPTION_KEY: encryptionKey,
            LIMEBASE_AUTH_TOKEN: authToken,
          })
          .quiet();
      const writer = await start(["--bucket", "--dir", join(root, "writer")]);
      await execute(writer.url, "CREATE TABLE notes AS SELECT 42 AS id");
      await cli("backup", "--url", writer.url);
      const put = await fetch(writer.origin + "/kv/jobs/work", {
        method: "PUT",
        headers: { authorization: "Bearer " + authToken },
        body: "queued",
      });
      assert.equal(put.ok, true);
      await cli("backup", "--url", writer.origin, "--kv", "jobs");
      await writer.stop();
      for (const store of [
        ["--database", "main"],
        ["--kv", "jobs"],
      ]) {
        await cli("cleanup", "--bucket", "--apply", ...store);
        await cli("recover", "--dir", join(root, store[1]), ...store);
      }
      const query = "SELECT id FROM notes";
      assert.deepEqual(
        await cli("query", query, "--bucket").json(),
        await cli("query", query, "--dir", join(root, "main")).json(),
      );
      const snapshot = join(root, "export.db");
      await cli("dump", "--bucket", snapshot);
      const local = join(root, "imported");
      await cli("import", "--dir", local, snapshot);
      assert.deepEqual(
        (await cli("query", query, "--dir", local).json()).rows,
        [[42]],
      );
      const listed = await client.send(new ListObjectsV2Command({ Bucket }));
      assert(!listed.IsTruncated);
      const keys = listed.Contents?.map(({ Key }) => Key!) ?? [];
      for (const name of ["sql/main", "kv/jobs"]) {
        assert(keys.includes("limebase/v1/" + name + "/storage-owner"));
      }
      assert.deepEqual(
        keys.filter((k) => !k.startsWith("limebase/v1/")).sort(),
        legacy.sort(),
      );
      for (const Key of legacy) {
        const original = await client.send(
          new GetObjectCommand({ Bucket, Key }),
        );
        assert.equal(
          await original.Body?.transformToString(),
          "preserve " + Key,
        );
      }
    });
  }, 120_000);

  function management(url: string, database?: string, token = authToken) {
    const target = ["--url", url];
    if (database) target.push("--database", database);
    return (command: "status" | "backup", ...options: string[]) =>
      Bun.$`${binary} ${command} ${target} ${options}`
        .env({ LIMEBASE_AUTH_TOKEN: token })
        .quiet();
  }

  test("a disk-only server reports local commits and rejects backup without an archive", async () => {
    const room = await workspace("direct-status");
    const server = await room.start(["--dir", join(room.root, "data")]);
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
    "the shared auth token supports live replication and recoverable backups",
    () =>
      withArchive(async (env, { access, totals }) => {
        const room = await clusterWorkspace("manual-backup", ["main"], env);
        const [url, reader] = nodeAddresses(2, "main");
        const writer = await room.startNode(url);
        const replica = await room.startNode(reader, { writerUrl: url });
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
        await eventually(async () => {
          const response = await fetch(replica.url + "/cluster/v1/status", {
            headers: { authorization: `Bearer ${authToken}` },
          });
          assert.equal(response.status, 200);
          assert.equal(
            (await response.json()).applied_revision,
            Number(payment.revision),
          );
        });
        const status = await cli("status", "--json").json();
        assert.equal(status.raft.role, "voter");
        assert.equal(status.raft.state, "operating");
        assert.equal(status.raft.ready, true);
        assert.equal(status.applied_revision, Number(payment.revision));
        assert.equal(status.archived_revision, null);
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
        const freshDisk = join(room.nodeDir(url), "recovered");
        await Bun.$`${binary} recover --database main --storage-prefix ${room.prefix} --dir ${freshDisk}`
          .env({ ...env, LIMEBASE_ENCRYPTION_KEY: encryptionKey })
          .quiet();
        const replacement = await room.start(["--dir", freshDisk]);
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
        const writer = await room.startNode(a);
        const replica = await room.startNode(b, { writerUrl: a });
        const writerCli = management(a, "orders");
        const replicaCli = management(b, "orders");
        const mount = "/sql/orders";

        const orders = await eventually(() =>
          execute(a + mount, "CREATE TABLE orders(id INTEGER PRIMARY KEY)"),
        );
        const flushed = await eventually(() => replicaCli("backup").json());
        assert.equal(flushed.archived_revision, Number(orders.revision));
        await eventually(async () =>
          assert.equal(
            (await management(a, "catalog")("backup").json()).target_revision,
            0,
          ),
        );
        for (const command of ["status", "backup"] as const) {
          const denied = await management(
            a,
            "orders",
            "wrong-token",
          )(command).nothrow();
          assert.notEqual(denied.exitCode, 0);
          assert.match(denied.stderr.toString(), /401|unauthorized/i);
        }
        await eventually(async () => {
          const report = await replicaCli("status", "--json").json();
          assert.equal(report.raft.address, null);
          assert.equal(report.raft.leader, new URL("/", a).href);
          assert.equal(report.applied_revision, Number(orders.revision));
        });
        const fromWriter = await writerCli("status", "--json").json();
        assert.equal(fromWriter.raft.ready, true);
        assert.equal(fromWriter.archived_revision, Number(orders.revision));
        await writer.stop("SIGKILL");
        access.available = false;
        await eventually(async () => {
          const report = await replicaCli("status", "--json").json();
          assert.equal(report.raft.leader, null);
          assert.equal(report.applied_revision, Number(orders.revision));
          assert.equal(report.archived_revision, null);
        });
        assert.match(await replicaCli("status").text(), /Read replica/);
        assert.notEqual((await replicaCli("backup").nothrow()).exitCode, 0);
        await replica.stop("SIGKILL");
      }),
    60_000,
  );
});
