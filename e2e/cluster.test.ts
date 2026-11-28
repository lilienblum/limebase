import { describe, expect, onTestFinished, test } from "bun:test";
import { connect, createServer, type Socket } from "node:net";
import { join } from "node:path";
import {
  clusterWorkspace,
  execute,
  expectNotes,
  leaderOf,
  nodeAddresses,
  testCluster,
  waitForMembers,
} from "./cluster-scenarios";
import { buildTestServer, eventually, workspace } from "./fixtures";

describe.serial("Filesystem cluster", () => {
  buildTestServer();
  testCluster(clusterWorkspace);

  test("preferred leaders win in order and a returning member keeps the healthy leader", async () => {
    const { startNode } = await clusterWorkspace("preferred-leaders");
    const members = nodeAddresses(3).map((origin) => origin + "/storage");
    const [primary, secondary, fallback] = members;
    const options = { preferredLeaders: [primary + "/", secondary] };
    const [first, second] = await Promise.all(
      members.map((url) => startNode(url, options)),
    );
    expect(await leaderOf(members)).toBe(primary);
    await waitForMembers(primary, members, true);
    await execute(fallback, "CREATE TABLE notes(body TEXT)", {
      durability: "bucket",
    });

    await first.stop("SIGKILL");
    expect(await leaderOf([secondary, fallback])).toBe(secondary);
    await eventually(() => expectNotes(fallback, []));
    await execute(fallback, "INSERT INTO notes VALUES ('second')", {
      durability: "bucket",
    });
    await second.stop("SIGKILL");
    expect(await leaderOf([fallback])).toBe(fallback);
    await eventually(() => expectNotes(fallback, ["second"]));

    await startNode(primary, options);
    await eventually(() => expectNotes(primary, ["second"], true));
    expect(await leaderOf([primary, fallback])).toBe(fallback);
    await execute(primary, "INSERT INTO notes VALUES ('returned')");
    await expectNotes(fallback, ["second", "returned"]);
  }, 120_000);

  test("conflicting preferred leaders still converge on a writable cluster", async () => {
    const { startNode } = await clusterWorkspace("conflicting-leaders");
    const [a, b] = nodeAddresses(2);
    await Promise.all([
      startNode(a, { preferredLeaders: [b] }),
      startNode(b, { preferredLeaders: [a] }),
    ]);
    const leader = await leaderOf([a, b]);
    const follower = leader === a ? b : a;
    await eventually(() => execute(follower, "SELECT 1"));
    await execute(follower, "CREATE TABLE notes(body TEXT)");
    await execute(follower, "INSERT INTO notes VALUES ('forwarded')");
    await expectNotes(leader, ["forwarded"]);
  }, 30_000);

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

  test("replica URLs select read-only routing under a named database mount", async () => {
    const { startNode } = await clusterWorkspace("read-url", ["orders"]);
    const [origin] = nodeAddresses(1);
    const member = origin + "/foobar";
    await startNode(member);
    const database = member + "/databases/orders";
    await leaderOf([database]);
    await execute(database, "CREATE TABLE items AS SELECT 7 AS id");
    const replica = database + "/replica";
    const select = "SELECT id FROM items";
    const rows = [[{ type: "integer", value: "7" }]];
    await eventually(async () =>
      expect((await execute(replica, select)).result.rows).toEqual(rows),
    );
    const tx = await execute(replica, "BEGIN");
    await expect(
      execute(database, select, { baton: tx.baton }),
    ).rejects.toThrow(/^HTTP 400: .*baton/);
    const read = await execute(replica, select, { baton: tx.baton });
    expect(read.result.rows).toEqual(rows);
    await execute(replica, "COMMIT", { baton: read.baton });

    const insert = "INSERT INTO items VALUES (8)";
    const readOnly = /readonly|read.only|read replica/i;
    await expect(execute(replica, insert)).rejects.toThrow(readOnly);

    const pending = await execute(database, "BEGIN IMMEDIATE");
    await expect(
      execute(database, insert, { read: "replica", baton: pending.baton }),
    ).rejects.toThrow(/^HTTP 400: .*baton/);
    await expect(
      execute(database + "/durable", insert, { baton: pending.baton }),
    ).rejects.toThrow(/^HTTP 400: .*baton/);
    await execute(database, "ROLLBACK", { baton: pending.baton });
    await expect(
      execute(database + "/durable", insert, { durability: "local" }),
    ).rejects.toThrow(/^HTTP 400:/);

    for (const suffix of ["/local", "/read/local", "/read/replica"]) {
      await expect(execute(database + suffix, insert)).rejects.toThrow(
        /^HTTP 404:/,
      );
    }
    const unauthorized = await fetch(replica + "/v1/pipeline", {
      method: "POST",
      headers: {
        authorization: "Bearer invalid",
        "content-type": "application/json",
      },
      body: JSON.stringify({
        requests: [{ type: "execute", stmt: { sql: select } }],
      }),
    });
    expect(unauthorized.status).toBe(401);
    expect((await execute(database, select)).result.rows).toEqual(rows);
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

  test("a lost writer response reports an unknown outcome and an order retry survives failover", async () => {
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
    async function loseReply(
      sql: string,
      verifyPublished: () => Promise<void>,
    ) {
      holdReplies = true;
      const outcome = execute(followerUrl, sql).then(
        () => null,
        (err: Error) => err,
      );
      // The writer committed before the forwarding peer lost its response.
      await eventually(verifyPublished);
      for (const peer of connections) peer.destroy();
      holdReplies = false;
      expect((await outcome)?.message).toMatch(/^HTTP 502: .*unknown/i);
    }

    await execute(followerUrl, "CREATE TABLE notes (body TEXT)");
    await loseReply("INSERT INTO notes VALUES ('once')", () =>
      expectNotes(backend + "/west", ["once"]),
    );
    await expectNotes(followerUrl, ["once"]);

    await execute(
      followerUrl,
      `CREATE TABLE orders(
      id INTEGER PRIMARY KEY, request_id TEXT NOT NULL UNIQUE, quantity INTEGER NOT NULL
    )`,
    );
    const insertOrder = (
      quantity: number,
    ) => `INSERT INTO orders(request_id, quantity)
      VALUES ('checkout-123', ${quantity}) ON CONFLICT(request_id) DO NOTHING`;
    const findOrder = (quantity: number) => `SELECT id FROM orders
      WHERE request_id = 'checkout-123' AND quantity = ${quantity}`;
    const originalOrder = [[{ type: "integer", value: "1" }]];
    await loseReply(insertOrder(2), async () => {
      expect(
        (await execute(backend + "/west", findOrder(2))).result.rows,
      ).toEqual(originalOrder);
    });
    await Promise.all([writer.stop("SIGKILL"), follower.stop("SIGKILL")]);
    await startNode(replacementUrl);
    await leaderOf([replacementUrl]);
    await expectNotes(replacementUrl, ["once"]);

    await execute(replacementUrl, insertOrder(2));
    expect((await execute(replacementUrl, findOrder(2))).result.rows).toEqual(
      originalOrder,
    );
    await execute(replacementUrl, insertOrder(9));
    expect((await execute(replacementUrl, findOrder(9))).result.rows).toEqual(
      [],
    );
    expect(
      (await execute(replacementUrl, "SELECT id, quantity FROM orders")).result
        .rows,
    ).toEqual([
      [
        { type: "integer", value: "1" },
        { type: "integer", value: "2" },
      ],
    ]);
  }, 60_000);
});
