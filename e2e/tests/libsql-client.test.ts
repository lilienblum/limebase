import { createClient, type Client, type Transaction } from "@libsql/client";
import { describe, expect, onTestFinished, test } from "bun:test";
import {
  advertisedPrimary,
  appliedRevision,
  execute,
  nodeAddresses,
} from "../helpers/cluster-scenarios";
import {
  clusterWorkspace,
  authToken,
  buildTestServer,
  eventually,
  workspace,
} from "../helpers/fixtures";
import { streamRelay } from "../helpers/stream-relay";

describe("libSQL client", () => {
  buildTestServer();

  function connect(url: string) {
    const client = createClient({
      url: url.endsWith("/") ? url : url + "/",
      authToken,
    });
    onTestFinished(() => client.close());
    return client;
  }

  function insert(id: number, body: string) {
    return {
      sql: "INSERT INTO notes (id, body) VALUES (?, ?)",
      args: [id, body],
    };
  }

  async function bodies(connection: Client | Transaction) {
    const result = await connection.execute(
      "SELECT body FROM notes ORDER BY id",
    );
    return result.rows.map((row) => row.body);
  }

  const createNotes = "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)";

  test("libSQL client executes parameterized CRUD over HTTP", async () => {
    const { start } = await workspace("libsql-crud");
    const client = connect((await start([])).url);
    await client.execute(createNotes);

    const text = "What's in ?1 and :body";
    const created = await client.execute(insert(7, text));
    expect(created.rowsAffected).toBe(1);
    expect(created.lastInsertRowid).toBe(7n);
    const find = {
      sql: "SELECT body FROM notes WHERE id = :id",
      args: { id: 7 },
    };
    const found = await client.execute(find);
    expect(found.columns).toEqual(["body"]);
    expect(found.rows[0].body).toBe(text);

    const updated = await client.execute({
      sql: "UPDATE notes SET body = :body WHERE id = :id",
      args: { id: 7, body: "revised" },
    });
    expect(updated.rowsAffected).toBe(1);
    expect((await client.execute(find)).rows[0].body).toBe("revised");
    const deleted = await client.execute("DELETE FROM notes WHERE id = ?", [7]);
    expect(deleted.rowsAffected).toBe(1);
    expect((await client.execute(find)).rows).toEqual([]);
  });

  test("libSQL client binds shared bare names and honors an explicit prefix", async () => {
    const { start } = await workspace("libsql-named-bindings");
    const client = connect((await start([])).url);
    const sql = "SELECT :id, @id, $id, :id";
    const shared = await client.execute(sql, { id: 7 });
    expect(Array.from(shared.rows[0])).toEqual([7, 7, 7, 7]);
    const override = await client.execute(sql, { "@id": 9, id: 7 });
    expect(Array.from(override.rows[0])).toEqual([7, 9, 7, 7]);
    await expect(client.execute(sql, { id: 7, typo: 9 })).rejects.toThrow(
      /unknown named argument/,
    );
  });

  test("libSQL client can inspect a parameterized query plan without argument values", async () => {
    const { start } = await workspace("libsql-explain-bindings");
    const client = connect((await start([])).url);
    await client.execute(createNotes);
    const sql = "SELECT body FROM notes WHERE id = ? AND body = ?";
    const withoutArgs = await client.execute("EXPLAIN QUERY PLAN " + sql);
    const withArgs = await client.execute("EXPLAIN QUERY PLAN " + sql, [
      7,
      "text",
    ]);
    expect(withoutArgs.rows.length).toBeGreaterThan(0);
    expect(withoutArgs.rows.map((r) => r.detail)).toEqual(
      withArgs.rows.map((r) => r.detail),
    );
    await expect(client.execute(sql, [7])).rejects.toThrow(/bound arguments/);
  });

  test("libSQL client commits a batch and rolls back a failed batch", async () => {
    const { start } = await workspace("libsql-batch");
    const client = connect((await start([])).url);
    await client.execute(createNotes);

    const result = await client.batch([insert(1, "one"), insert(2, "two")]);
    expect(result.map((entry) => entry.rowsAffected)).toEqual([1, 1]);
    expect(await bodies(client)).toEqual(["one", "two"]);

    await expect(
      client.batch([
        insert(3, "undo"),
        insert(1, "duplicate"),
        insert(4, "skip"),
      ]),
    ).rejects.toMatchObject({
      statementIndex: 1,
      message: expect.stringMatching(/UNIQUE constraint failed/i),
    });
    expect(await bodies(client)).toEqual(["one", "two"]);
  });

  test("libSQL client receives insert rowids even when the value repeats", async () => {
    const { start } = await workspace("libsql-rowids");
    const client = connect((await start([])).url);
    await client.batch([
      createNotes,
      "CREATE TABLE tags (id INTEGER PRIMARY KEY)",
    ]);
    const tx = await client.transaction("write");
    const [zero, first, repeated, returning, skipped] = await tx.batch([
      insert(0, "zero"),
      insert(1, "one"),
      "INSERT INTO tags DEFAULT VALUES",
      "INSERT OR REPLACE INTO tags VALUES (1) RETURNING id",
      "INSERT OR IGNORE INTO tags VALUES (1)",
    ]);
    await tx.commit();
    expect(
      [zero, first, repeated, returning].map((r) => r.lastInsertRowid),
    ).toEqual([0n, 1n, 1n, 1n]);
    expect(returning.rows[0].id).toBe(1);
    expect(skipped.rowsAffected).toBe(0);
    expect(skipped.lastInsertRowid).toBeUndefined();
  });

  async function migrationDatabase() {
    const { start } = await workspace("libsql-migrate");
    const { url } = await start([]);
    await connect(url).batch([
      "CREATE TABLE authors (id INTEGER PRIMARY KEY, name TEXT NOT NULL)",
      "CREATE INDEX by_name ON authors(name)",
      "CREATE TABLE books (id INTEGER PRIMARY KEY, author_id INTEGER REFERENCES authors(id))",
      "INSERT INTO authors VALUES (1, 'Ada'), (2, 'Grace')",
      "INSERT INTO books VALUES (10, 1), (20, 2)",
    ]);
    return url;
  }

  const rebuildAuthors = [
    "CREATE TABLE new_authors (id INTEGER PRIMARY KEY, name TEXT NOT NULL, active INTEGER NOT NULL)",
    "INSERT INTO new_authors SELECT id, upper(name), 1 FROM authors",
    // Dropping the referenced table would violate books.author_id with FKs enabled.
    "DROP TABLE authors",
    "ALTER TABLE new_authors RENAME TO authors",
    "CREATE INDEX by_name ON authors(name)",
  ];

  async function checkFreshWriterDefaults(url: string) {
    const tx = await connect(url).transaction("write");
    try {
      expect(
        (await tx.execute("INSERT INTO books VALUES (30, 999)")).rowsAffected,
      ).toBe(1);
    } finally {
      await tx.rollback();
    }
  }

  test("libSQL client migrates a referenced table and Node exits cleanly", async () => {
    const url = await migrationDatabase();
    await checkFreshWriterDefaults(url);
    // The published client leaves the two PRAGMA promises outside the migrate() promise.
    await Bun.$`node --unhandled-rejections=strict ../helpers/node/libsql-migrate.ts ${url + "/"} ${authToken} ${rebuildAuthors}`
      .cwd(import.meta.dir)
      .quiet();

    const reader = connect(url);
    const [authors, books] = await reader.batch(
      [
        "SELECT id, name, active FROM authors ORDER BY id",
        "SELECT id, author_id FROM books ORDER BY id",
      ],
      "read",
    );
    expect(authors.rows.map((row) => Array.from(row))).toEqual([
      [1, "ADA", 1],
      [2, "GRACE", 1],
    ]);
    expect(books.rows.map((row) => Array.from(row))).toEqual([
      [10, 1],
      [20, 2],
    ]);
    await checkFreshWriterDefaults(url);
  });

  async function migrationState(url: string) {
    const results = await connect(url).batch(
      [
        "SELECT type, name, tbl_name, sql FROM sqlite_schema ORDER BY type, name",
        "SELECT * FROM authors ORDER BY id",
        "SELECT * FROM books ORDER BY id",
        "PRAGMA user_version",
      ],
      "read",
    );
    return results.map(({ rows }) => rows.map((row) => Array.from(row)));
  }

  test("libSQL client rolls back a failed DDL and DML migration", async () => {
    const url = await migrationDatabase();
    const before = await migrationState(url);
    await checkFreshWriterDefaults(url);
    await expect(
      connect(url).migrate([
        ...rebuildAuthors,
        "PRAGMA user_version = 9",
        "INSERT INTO authors VALUES (1, 'duplicate', 0)",
        "DELETE FROM books",
      ]),
    ).rejects.toMatchObject({
      statementIndex: rebuildAuthors.length + 1,
      code: "SQLITE_CONSTRAINT",
      message: expect.stringMatching(/UNIQUE constraint failed/i),
    });
    expect(await migrationState(url)).toEqual(before);
    await checkFreshWriterDefaults(url);
  });

  test("libSQL client read transactions keep their snapshot and reject writes", async () => {
    const { start } = await workspace("libsql-read");
    const writer = connect((await start([])).url);
    await writer.execute(createNotes);
    await writer.execute(insert(1, "before"));

    const reader = await writer.transaction("read");
    expect(await bodies(reader)).toEqual(["before"]);
    await expect(reader.execute(insert(2, "forbidden"))).rejects.toMatchObject({
      code: "SQLITE_READONLY",
    });
    await writer.execute(insert(3, "after"));
    expect(await bodies(reader)).toEqual(["before"]);
    await reader.commit();

    const deferred = await writer.transaction("deferred");
    await deferred.execute(insert(4, "deferred"));
    await deferred.commit();
    const [count] = await writer.batch(
      ["SELECT COUNT(*) AS n FROM notes"],
      "read",
    );
    expect(count.rows[0].n).toBe(3);
    await expect(
      writer.batch([insert(5, "forbidden")], "read"),
    ).rejects.toMatchObject({
      code: "SQLITE_READONLY",
      statementIndex: 0,
    });
    expect(await bodies(writer)).toEqual(["before", "after", "deferred"]);
  });

  test("libSQL client cannot write through an automatically rolled back transaction", async () => {
    const { start } = await workspace("libsql-auto-rollback");
    const writer = connect((await start([])).url);
    await writer.execute(createNotes);
    await writer.execute(insert(1, "original"));

    const aborted = await writer.transaction("write");
    await aborted.execute(insert(2, "rolled back"));
    await expect(
      aborted.execute({
        sql: "INSERT OR ROLLBACK INTO notes (id, body) VALUES (?, ?)",
        args: [1, "duplicate"],
      }),
    ).rejects.toThrow(/UNIQUE constraint failed/i);
    await expect(aborted.execute(insert(3, "forbidden"))).rejects.toMatchObject(
      {
        code: "TRANSACTION_CLOSED",
      },
    );
    expect(await bodies(writer)).toEqual(["original"]);
    await aborted.rollback();

    const active = await writer.transaction("write");
    await active.execute(insert(4, "before conflict"));
    await expect(
      active.execute("INSERT INTO notes VALUES (1, 'duplicate') RETURNING id"),
    ).rejects.toMatchObject({
      code: "SQLITE_CONSTRAINT",
      message: expect.stringMatching(/UNIQUE constraint failed/i),
    });
    await active.execute(insert(5, "after conflict"));
    await active.commit();
    expect(await bodies(writer)).toEqual([
      "original",
      "before conflict",
      "after conflict",
    ]);
  });

  test("the primary serves the named read-only endpoint locally", async () => {
    const { startNode } = await clusterWorkspace("primary-replica-reads");
    const requests: string[] = [];
    const [direct] = nodeAddresses(1, "main");
    const relay = await streamRelay(direct, {
      beforeForward(path) {
        requests.push(path);
        throw new Error("the primary should read locally");
      },
    });
    onTestFinished(() => relay.close());
    await startNode(direct, {
      env: { ...Bun.env, ...relay.env },
    });
    await eventually(async () =>
      expect((await fetch(direct + "/ready/primary")).status).toBe(204),
    );

    const primary = connect(direct);
    const reader = connect(direct + "-replica/");
    await primary.batch([createNotes, insert(1, "first")]);
    const tx = await reader.transaction("read");
    expect(await bodies(tx)).toEqual(["first"]);
    const { revision } = await execute(
      direct,
      "INSERT INTO notes VALUES (2, 'second')",
    );
    expect(await bodies(tx)).toEqual(["first"]);
    await tx.commit();
    expect(await bodies(reader)).toEqual(["first", "second"]);
    expect(revision).toBeTruthy();
    const read = (minimum: string) =>
      execute(direct, "SELECT count(*) FROM notes", {
        read: "replica",
        minimum,
      });
    expect((await read(revision!)).result.rows).toEqual([
      [{ type: "integer", value: "2" }],
    ]);
    await expect(read(String(Number(revision) + 1))).rejects.toThrow(
      /HTTP 503/,
    );
    await expect(reader.execute(insert(3, "forbidden"))).rejects.toMatchObject({
      code: "SQLITE_READONLY",
    });
    expect(await bodies(primary)).toEqual(["first", "second"]);
    expect(requests).toEqual([]);
  }, 30_000);

  test("a follower serves its installed empty checkpoint while the primary is offline", async () => {
    const { startNode } = await clusterWorkspace("empty-installed-replica");
    const [primary, follower] = nodeAddresses(2, "main");
    const writer = await startNode(primary);
    await startNode(follower, { writerUrl: primary });
    await eventually(async () => {
      const response = await fetch(follower + "/cluster/v1/status", {
        headers: { authorization: "Bearer " + authToken },
      });
      expect((await response.json()).seed_download_complete).toBe(true);
    });
    await writer.stop();
    expect((await fetch(follower + "/ready/local")).status).toBe(204);
    const reader = connect(follower + "-replica/");
    expect((await reader.execute("SELECT 1 AS n")).rows[0].n).toBe(1);
    await expect(
      execute(follower, "SELECT 1", { read: "replica", minimum: "1" }),
    ).rejects.toThrow(/HTTP 503/);
  }, 30_000);

  test("libSQL client forwards transactions and reads committed data on the replica", async () => {
    const { startNode } = await clusterWorkspace("libsql-replica");
    const [writerUrl, followerUrl] = nodeAddresses(2, "main");
    const primary = await startNode(writerUrl);
    await eventually(async () =>
      expect((await fetch(writerUrl + "/ready/primary")).status).toBe(204),
    );
    await startNode(followerUrl, { writerUrl });
    expect(await advertisedPrimary(followerUrl)).toBe(writerUrl);

    const writer = connect(writerUrl);
    const follower = connect(followerUrl);
    const replica = connect(followerUrl + "-replica/");
    await writer.execute(createNotes);
    await eventually(async () => expect(await bodies(replica)).toEqual([]));
    const schemaRevision = await eventually(async () => {
      const tip = await appliedRevision(writerUrl);
      expect(tip).not.toBeNull();
      return Number(tip);
    });

    const tx = await follower.transaction("write");
    await tx.execute(insert(1, "committed"));
    expect(await bodies(tx)).toEqual(["committed"]);
    expect(await bodies(writer)).toEqual([]);
    expect(await bodies(replica)).toEqual([]);
    await tx.commit();
    expect(await bodies(writer)).toEqual(["committed"]);
    await eventually(async () =>
      expect(await bodies(replica)).toEqual(["committed"]),
    );

    const rolledBack = await follower.transaction("write");
    await rolledBack.execute(insert(2, "discarded"));
    expect(await bodies(rolledBack)).toEqual(["committed", "discarded"]);
    expect(await bodies(writer)).toEqual(["committed"]);
    await rolledBack.rollback();
    expect(await bodies(writer)).toEqual(["committed"]);

    await expect(replica.execute(insert(3, "forbidden"))).rejects.toMatchObject(
      {
        code: "SQLITE_READONLY",
      },
    );
    expect(await bodies(writer)).toEqual(["committed"]);
    // Check that the replica has installed the writer's final receipt.
    await eventually(async () => {
      const tip = await appliedRevision(writerUrl);
      expect(Number(tip)).toBeGreaterThan(schemaRevision);
      expect(await appliedRevision(followerUrl)).toBe(tip);
    });
    await primary.stop();
    expect(await bodies(replica)).toEqual(["committed"]);
  }, 60_000);
});
