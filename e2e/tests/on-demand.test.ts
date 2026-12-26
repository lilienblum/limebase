import { describe, expect, test } from "bun:test";
import { waitForArchive, withArchive } from "../helpers/archive-fixture";
import { existsSync } from "node:fs";
import { join } from "node:path";
import {
  execute,
  expectNotes,
  nodeAddresses,
} from "../helpers/cluster-scenarios";
import {
  clusterWorkspace,
  authToken,
  binary,
  buildTestServer,
  encryptionKey,
  eventually,
  recoverWriter,
  workspace,
} from "../helpers/fixtures";

describe("On-demand named databases", () => {
  buildTestServer();

  test("concurrent first use is isolated, persistent and accessible to offline tools", async () => {
    const { root, start } = await workspace("named-on-demand", null);
    const dir = join(root, "store");
    const flags = ["--dir", dir];
    const server = await start(flags);
    const base = server.origin + "/sql/";
    const headers = { authorization: "Bearer " + authToken };
    for (const [path, init, status] of [
      ["absent/v1/pipeline", { method: "POST" }, 401],
      ["absent-replica/v1/pipeline", { method: "POST" }, 401],
      ["absent/replica/v1/pipeline", { method: "POST", headers }, 404],
      ["absent/ready", {}, 404],
      ["absent/cluster/v1/diagnostics", { headers }, 404],
      ["absent/unknown", { method: "POST", headers }, 404],
      ["absent/v1/pipeline", { headers }, 404],
      ["absent/cluster/v1/status", { headers }, 404],
      ["databases/absent/v1/pipeline", { method: "POST", headers }, 404],
      ["v1/pipeline", { method: "POST", headers }, 404],
      ["bad%2Fname/v1/pipeline", { method: "POST", headers }, 400],
    ] as const) {
      expect((await fetch(base + path, init)).status).toBe(status);
    }
    expect(existsSync(join(dir, "sql"))).toBe(false);

    const tenant = base + "org_27-x";
    const replies = await Promise.all(
      Array.from({ length: 10 }, () => execute(tenant, "SELECT 1")),
    );
    for (const { result } of replies) {
      expect(result.rows).toEqual([[{ type: "integer", value: "1" }]]);
    }
    for (const [url, value] of [
      [tenant, "tenant"],
      [server.url, "main"],
      [base + "replica", "another named database"],
      [base + "commits", "another tenant"],
    ]) {
      await execute(url, `CREATE TABLE notes AS SELECT '${value}' AS body`);
      await expectNotes(url, [value]);
      await expectNotes(url + "-replica", [value]);
    }
    await expect(
      execute(tenant, "DELETE FROM notes", { read: "replica" }),
    ).rejects.toThrow(/read replica/i);
    const read = await execute(tenant, "SELECT body FROM notes", {
      read: "replica",
    });
    expect(read.result.rows).toEqual([[{ type: "text", value: "tenant" }]]);
    expect(existsSync(join(dir, "sql", "org_27-x-replica"))).toBe(false);
    expect(
      (
        await fetch(server.origin + "/org_27-x-replica/v1/pipeline", {
          method: "POST",
          headers,
        })
      ).status,
    ).toBe(404);
    await server.stop("SIGKILL");

    const result =
      await Bun.$`${binary} query --dir ${dir} --database org_27-x "SELECT body FROM notes"`
        .env({ ...Bun.env, LIMEBASE_ENCRYPTION_KEY: encryptionKey })
        .json();
    expect(result.rows).toEqual([["tenant"]]);
    const restricted = await start([...flags, "--database", "org_27-x"]);
    await expectNotes(restricted.origin + "/sql/org_27-x", ["tenant"]);
    expect(
      (
        await fetch(restricted.origin + "/sql/other/v1/pipeline", {
          method: "POST",
          headers,
        })
      ).status,
    ).toBe(404);
    await restricted.stop();
    const reopened = await start(flags);
    const status = await fetch(
      reopened.origin + "/sql/org_27-x/cluster/v1/diagnostics",
      { headers },
    );
    expect(await status.json()).toMatchObject({ applied_revision: 1 });
    await expectNotes(reopened.url, ["main"]);
    await expectNotes(reopened.origin + "/sql/commits", ["another tenant"]);
  }, 30_000);

  test("a first write through a replica reaches the primary and streaming resumes after restart", async () => {
    const { startNode } = await clusterWorkspace("dynamic-replication", []);
    const [primary, replica] = nodeAddresses(2);
    const writer = await startNode(primary);
    let follower = await startNode(replica, { writerUrl: primary });
    const path = "/sql/checkpoint-index";
    await execute(
      replica + path,
      "CREATE TABLE notes AS SELECT 'first' AS body",
    );
    await expectNotes(primary + path, ["first"]);
    await eventually(() => expectNotes(replica + path, ["first"], true));
    const untouched = "/sql/primary-only";
    await execute(
      primary + untouched,
      "CREATE TABLE notes AS SELECT 'replicated' AS body",
    );
    // GET /ready/local cannot open a new name on the replica.
    await eventually(() =>
      expectNotes(replica + untouched, ["replicated"], true),
    );
    expect(
      (
        await fetch(primary + "/cluster/v1/sql", {
          headers: { authorization: "Bearer wrong-token" },
        })
      ).status,
    ).toBe(401);
    await follower.stop("SIGKILL");
    await execute(primary + path, "INSERT INTO notes VALUES ('second')");
    // Put the last database beyond the discovery protocol's 32-name page.
    for (let start = 0; start < 32; start += 8) {
      await Promise.all(
        Array.from({ length: 8 }, (_, i) =>
          execute(primary + "/sql/shop-" + (start + i), "SELECT 1"),
        ),
      );
    }
    await execute(
      primary + "/sql/offline",
      "CREATE TABLE notes AS SELECT 'missed' AS body",
    );
    follower = await startNode(replica, { writerUrl: primary });
    await eventually(() =>
      expectNotes(replica + "/sql/offline", ["missed"], true),
    );
    // A readiness probe cannot create the mount. The restarted node must reopen it.
    await eventually(() =>
      expectNotes(replica + path, ["first", "second"], true),
    );
    await writer.stop("SIGKILL");
    await expectNotes(replica + untouched, ["replicated"], true);
    await startNode(primary);
    const replacement = "/sql/after-restart";
    await execute(
      primary + replacement,
      "CREATE TABLE notes AS SELECT 'new catalog' AS body",
    );
    await eventually(() =>
      expectNotes(replica + replacement, ["new catalog"], true),
    );
    await follower.stop();
  }, 60_000);
  test(
    "a retained named writer finishes its interrupted backup and recovers onto a fresh disk",
    () =>
      withArchive(async (env, { access }) => {
        const room = await clusterWorkspace("named-recovery", [], env);
        const [primary, replacement] = nodeAddresses(2);
        const name = "receipts";
        const path = "/sql/" + name;
        let writer = await room.startNode(primary);
        const first = await execute(
          primary + path,
          "CREATE TABLE notes AS SELECT 'archived' AS body",
        );
        await waitForArchive(primary + path, Number(first.revision));
        access.blockedPrefix = room.prefix + "/limebase/v1/sql/" + name + "/";
        const last = await execute(
          primary + path,
          "INSERT INTO notes VALUES ('local')",
        );
        await eventually(() =>
          expect(access.deniedPrefixRequests).toBeGreaterThan(0),
        );
        await writer.stop("SIGKILL");
        access.blockedPrefix = "";
        writer = await room.startNode(primary);
        // This probe cannot mount a database. The retained worker must resume itself.
        await eventually(async () =>
          expect((await fetch(primary + path + "/ready/primary")).status).toBe(
            204,
          ),
        );
        await waitForArchive(primary + path, Number(last.revision));
        await writer.stop("SIGKILL");
        await recoverWriter(
          join(room.nodeDir(replacement), "replica"),
          ["--storage-prefix", room.prefix, "--database", name],
          env,
        );
        await room.startNode(replacement);
        await eventually(() =>
          expectNotes(replacement + path, ["archived", "local"]),
        );
      }),
    120_000,
  );
});
