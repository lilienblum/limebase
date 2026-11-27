import { describe, expect, onTestFinished, test } from "bun:test";
import { createClient } from "@libsql/client";
import { connect as connectTurso } from "@tursodatabase/serverless";
import { connect, createServer, type Socket } from "node:net";
import { join } from "node:path";
import {
  clusterWorkspace,
  execute,
  expectNotes,
  leaderOf,
  nodeAddresses,
  testCluster,
} from "./cluster-scenarios";
import { authToken, buildTestServer, eventually, workspace } from "./fixtures";

describe.serial("Filesystem cluster", () => {
  buildTestServer();
  testCluster(clusterWorkspace);

  test("concurrent writers commit different rows and an empty node recovers both", async () => {
    const { startNode } = await clusterWorkspace("mvcc-recovery");
    const [leader, replacement] = nodeAddresses(2);
    const original = await startNode(leader);
    await leaderOf([leader]);
    await execute(
      leader,
      "CREATE TABLE accounts(id INTEGER PRIMARY KEY, balance INTEGER)",
    );
    await execute(leader, "INSERT INTO accounts VALUES (1, 10), (2, 20)");

    const begin = () => execute(leader, "BEGIN CONCURRENT");
    const [first, second, stale] = await Promise.all([
      begin(),
      begin(),
      begin(),
    ]);
    const balances = "SELECT balance FROM accounts ORDER BY id";
    const originalRows = [
      [{ type: "integer", value: "10" }],
      [{ type: "integer", value: "20" }],
    ];
    const observer = await execute(leader, balances, stale);
    expect(observer.result.rows).toEqual(originalRows);
    const [updatedFirst, updatedSecond] = await Promise.all([
      execute(leader, "UPDATE accounts SET balance = 11 WHERE id = 1", first),
      execute(leader, "UPDATE accounts SET balance = 22 WHERE id = 2", second),
    ]);
    const commits = await Promise.all([
      execute(leader, "COMMIT", updatedFirst),
      execute(leader, "COMMIT", updatedSecond),
    ]);
    expect(commits.every((commit) => commit.revision !== null)).toBe(true);
    expect(new Set(commits.map((commit) => commit.revision)).size).toBe(2);

    const pinned = await execute(leader, balances, observer);
    expect(pinned.result.rows).toEqual(originalRows);
    await expect(
      execute(leader, "UPDATE accounts SET balance = 0 WHERE id = 1", pinned),
    ).rejects.toThrow(/SQLITE_BUSY/);
    await original.stop("SIGKILL");

    await startNode(replacement);
    await eventually(async () => {
      expect((await execute(replacement, balances)).result.rows).toEqual([
        [{ type: "integer", value: "11" }],
        [{ type: "integer", value: "22" }],
      ]);
    }, 30_000);
  }, 60_000);

  test("SDK connection URLs select read-only routing under a named database mount", async () => {
    const { startNode } = await clusterWorkspace("read-url", ["orders"]);
    const [origin] = nodeAddresses(1);
    const member = origin + "/foobar";
    await startNode(member);
    const database = member + "/databases/orders";
    await leaderOf([database]);
    const write = createClient({ url: database + "/", authToken });
    const replica = createClient({
      url: database + "/replica/",
      authToken,
    });
    const turso = connectTurso({ url: database + "/replica/", authToken });
    onTestFinished(async () => {
      write.close();
      replica.close();
      await turso.close();
    });
    await write.execute("CREATE TABLE items AS SELECT 7 AS id");
    const select = "SELECT id FROM items";
    await eventually(async () => expect((await turso.get(select)).id).toBe(7));
    const tx = await replica.transaction("read");
    expect((await tx.execute(select)).rows[0].id).toBe(7);
    await tx.commit();

    const insert = "INSERT INTO items VALUES (8)";
    const readOnly = /readonly|read.only|read replica/i;
    await expect(replica.execute(insert)).rejects.toThrow(readOnly);
    await expect(turso.run(insert)).rejects.toThrow(readOnly);

    const pending = await execute(database, "BEGIN IMMEDIATE");
    await expect(
      execute(database, insert, { read: "replica", baton: pending.baton }),
    ).rejects.toThrow(/^HTTP 400: .*baton/);
    await execute(database, "ROLLBACK", { baton: pending.baton });

    for (const suffix of ["/local/", "/read/local/", "/read/replica/"]) {
      const obsolete = createClient({ url: database + suffix, authToken });
      try {
        await expect(obsolete.execute(insert)).rejects.toThrow(/404/);
      } finally {
        obsolete.close();
      }
    }
    for (const [path, token, mode, status] of [
      ["/replica", "invalid", "replica", 401],
      ["/replica", authToken, "leader", 400],
      ["", authToken, "local", 400],
    ] as const) {
      const response = await fetch(database + path + "/v3/pipeline", {
        method: "POST",
        headers: {
          authorization: "Bearer " + token,
          "content-type": "application/json",
          "x-limebase-read": mode,
        },
        body: JSON.stringify({
          requests: [{ type: "execute", stmt: { sql: insert } }],
        }),
      });
      expect(response.status).toBe(status);
    }
    expect((await write.execute(select)).rows.map((row) => row.id)).toEqual([
      7,
    ]);
  }, 60_000);

  test("a named replica cannot use its authoritative directory for its local copy", async () => {
    const { root, start } = await workspace("overlapping-replica");
    await expect(
      start(
        [
          "--database",
          "orders",
          "--cluster-local-dir",
          root,
          "--data-dir",
          join(root, "orders"),
          "--node-url",
          "http://127.0.0.1:8080",
        ],
        { replicationToken: "peers" },
      ),
    ).rejects.toThrow(/overlaps shared storage/);
  });

  test("a lost writer response reports an unknown outcome and the write is applied once", async () => {
    const { startNode } = await clusterWorkspace("lost-writer-response");
    const [backend, followerUrl, replacementUrl, relayUrl] = nodeAddresses(4);
    const connections = new Set<Socket>();
    let holdReplies = false;
    const link = createServer((peer) => {
      const writer = connect(Number(new URL(backend).port), "127.0.0.1");
      connections.add(peer);
      peer.on("close", () => {
        connections.delete(peer);
        writer.destroy();
      });
      peer.on("error", () => writer.destroy());
      writer.on("error", () => peer.destroy());
      peer.pipe(writer);
      writer.on("data", (bytes) => {
        if (!holdReplies) peer.write(bytes);
      });
      writer.on("end", () => {
        if (!holdReplies) peer.end();
      });
    });
    await new Promise<void>((resolve, reject) =>
      link
        .once("error", reject)
        .listen(Number(new URL(relayUrl).port), "127.0.0.1", resolve),
    );
    onTestFinished(
      () =>
        new Promise<void>((resolve) => {
          link.close(() => resolve());
          for (const peer of connections) peer.destroy();
        }),
    );
    const writerUrl = relayUrl + "/west";
    const members = [writerUrl, followerUrl];
    const writer = await startNode(writerUrl, {
      listen: new URL(backend).host,
    });
    await leaderOf([writerUrl]);
    const follower = await startNode(followerUrl);
    expect(await leaderOf(members)).toBe(writerUrl);
    await execute(followerUrl, "CREATE TABLE notes (body TEXT)");
    holdReplies = true;
    const outcome = execute(
      followerUrl,
      "INSERT INTO notes VALUES ('once')",
    ).then(
      () => null,
      (err: Error) => err,
    );
    // Observe publication directly on the writer before breaking the peer's
    // connection. New connections can succeed immediately, including an unsafe retry.
    await eventually(() => expectNotes(backend + "/west", ["once"]));
    for (const peer of connections) peer.destroy();
    holdReplies = false;
    expect((await outcome)?.message).toMatch(/^HTTP 502: .*unknown/i);
    await expectNotes(followerUrl, ["once"]);
    await Promise.all([writer.stop("SIGKILL"), follower.stop("SIGKILL")]);
    await startNode(replacementUrl);
    await leaderOf([replacementUrl]);
    await expectNotes(replacementUrl, ["once"]);
  }, 60_000);
});
