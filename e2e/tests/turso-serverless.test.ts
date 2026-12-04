import { createClient } from "@libsql/client";
import { connect, type Transaction } from "@tursodatabase/serverless";
import { describe, expect, onTestFinished, test } from "bun:test";
import {
  appliedRevision,
  nodeAddresses,
  primaryOf,
} from "../helpers/cluster-scenarios";
import {
  authToken,
  buildTestServer,
  clusterWorkspace,
  eventually,
  workspace,
} from "../helpers/fixtures";

describe("Turso serverless SDK", () => {
  buildTestServer();

  function client(url: string, token = authToken) {
    const db = connect({ url, authToken: token });
    onTestFinished(() => db.close());
    return db;
  }

  test("prepared statements, cursors and sequences work on a new named database", async () => {
    const { start } = await workspace("serverless-named", null);
    const { origin, url } = await start([]);
    const name = origin + "/sql/notes/";
    await expect(client(name, "wrong-token").get("SELECT 1")).rejects.toThrow();
    const db = client(name);
    await db.exec(
      "CREATE TABLE notes(id INTEGER PRIMARY KEY, body TEXT); CREATE INDEX by_body ON notes(body)",
    );
    const insert = await db.prepare("INSERT INTO notes(body) VALUES (:body)");
    expect(await insert.run({ body: "hello" })).toMatchObject({
      changes: 1,
      lastInsertRowid: 1,
    });
    const read = await db.prepare("SELECT body FROM notes WHERE id = ?");
    expect(await read.get([1])).toMatchObject({ body: "hello" });
    const types = (
      await db.prepare("SELECT ? AS id, ? AS payload, ? AS optional")
    )
      .safeIntegers()
      .raw();
    const [id, bytes, optional] = await types.get([
      9007199254740993n,
      new Uint8Array([0, 255]),
      null,
    ]);
    expect(id).toBe(9007199254740993n);
    expect(Array.from(new Uint8Array(bytes))).toEqual([0, 255]);
    expect(optional).toBeNull();
    await db.run("INSERT INTO notes(body) VALUES (?)", "again");
    const streamed = [];
    for await (const row of db.iterate("SELECT body FROM notes ORDER BY id"))
      streamed.push(row.body);
    expect(streamed).toEqual(["hello", "again"]);
    expect(
      (await db.all("SELECT body FROM notes ORDER BY id")).map(
        (row) => row.body,
      ),
    ).toEqual(streamed);
    await expect(client(url).get("SELECT * FROM notes")).rejects.toThrow();
    const replica = client(name.replace(/\/$/, "/replica/"));
    expect(await replica.get("SELECT count(*) AS n FROM notes")).toMatchObject({
      n: 2,
    });
    await expect(replica.run("DELETE FROM notes")).rejects.toThrow(
      "database is a read replica",
    );
  });

  test("libSQL sees exactly the completed statements from a serverless batch without a mode", async () => {
    const { start } = await workspace("serverless-interop");
    const { url } = await start([]);
    const db = client(url);
    const libsql = createClient({ url: url + "/", authToken });
    onTestFinished(() => libsql.close());
    await libsql.execute("CREATE TABLE entries(id INTEGER PRIMARY KEY)");
    await expect(
      db.batch([
        "INSERT INTO entries VALUES (1)",
        "INSERT INTO entries VALUES (1)",
        "INSERT INTO entries VALUES (2)",
      ]),
    ).rejects.toMatchObject({ batchIndex: 1 });
    expect(
      (await libsql.execute("SELECT id FROM entries")).rows.map(
        (row) => row.id,
      ),
    ).toEqual([1]);
  });

  test("atomic batches and interactive transactions preserve rollback and isolation", async () => {
    const { start } = await workspace("serverless-tx");
    const { url } = await start([]);
    const db = client(url);
    const observer = client(url);
    await db.run(
      "CREATE TABLE notes(id INTEGER PRIMARY KEY, body TEXT NOT NULL)",
    );
    const batch = await db.batch(
      [
        { sql: "INSERT INTO notes VALUES (1, ?)", args: ["first"] },
        "SELECT body FROM notes",
      ],
      "immediate",
    );
    expect(batch[0].rowsAffected).toBe(1);
    expect(batch[1].rows[0].body).toBe("first");
    await expect(
      db.batch(
        [
          "INSERT INTO notes VALUES (2, 'pending')",
          "INSERT INTO notes VALUES (1, 'duplicate')",
        ],
        "immediate",
      ),
    ).rejects.toThrow();
    expect(await db.get("SELECT count(*) AS n FROM notes")).toMatchObject({
      n: 1,
    });
    await db
      .transactionAsync(async (tx: Transaction) => {
        await tx.run("INSERT INTO notes VALUES (2, 'second')");
        expect(await tx.get("SELECT count(*) AS n FROM notes")).toMatchObject({
          n: 2,
        });
        expect(
          await observer.get("SELECT count(*) AS n FROM notes"),
        ).toMatchObject({ n: 1 });
      })
      .immediate();
    await expect(
      db
        .transaction(async () => {
          await db.run("DELETE FROM notes");
          throw new Error("cancel transaction");
        })
        .immediate(),
    ).rejects.toThrow("cancel transaction");
    expect(await observer.get("SELECT count(*) AS n FROM notes")).toMatchObject(
      { n: 2 },
    );
    await db.run("BEGIN IMMEDIATE");
    expect(db.inTransaction).toBe(true);
    await expect(
      db.run("INSERT OR ROLLBACK INTO notes VALUES (1, 'duplicate')"),
    ).rejects.toThrow();
    expect(db.inTransaction).toBe(false);
    await db.run("INSERT INTO notes VALUES (3, 'autocommit')");
    expect(await observer.get("SELECT count(*) AS n FROM notes")).toMatchObject(
      { n: 3 },
    );
  });

  test("writes through a follower reach the primary and its replica stays readable offline", async () => {
    const { startNode } = await clusterWorkspace("serverless-peers");
    const [primary, follower] = nodeAddresses(2, "main");
    const writer = await startNode(primary);
    await startNode(follower, { writerUrl: primary });
    await primaryOf([primary, follower]);
    const db = client(follower);
    await db
      .transactionAsync(async (tx: Transaction) => {
        await tx.run("CREATE TABLE notes(body TEXT)");
        await tx.run("INSERT INTO notes VALUES (?)", "forwarded");
      })
      .immediate();
    expect(await client(primary).get("SELECT body FROM notes")).toMatchObject({
      body: "forwarded",
    });
    const tip = await appliedRevision(primary);
    expect(tip).toBeGreaterThan(0);
    await eventually(async () =>
      expect(await appliedRevision(follower)).toBe(tip),
    );
    const replica = client(follower + "/replica/");
    await writer.stop();
    expect(await replica.get("SELECT body FROM notes")).toMatchObject({
      body: "forwarded",
    });
    await expect(replica.batch(["DELETE FROM notes"])).rejects.toThrow(
      "database is a read replica",
    );
  }, 60_000);
});
