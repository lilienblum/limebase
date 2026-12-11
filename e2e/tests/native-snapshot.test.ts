import { describe, expect, test } from "bun:test";
import { Database as SQLite } from "bun:sqlite";
import { chmod, readdir, rm } from "node:fs/promises";
import { join } from "node:path";
import { execute } from "../helpers/cluster-scenarios";
import {
  binary,
  buildTestServer,
  encryptionKey,
  eventually,
  workspace,
} from "../helpers/fixtures";
import { tursodbBinary } from "../helpers/tursodb";

const env = { ...Bun.env, LIMEBASE_ENCRYPTION_KEY: encryptionKey };

describe("database transfer", () => {
  buildTestServer();

  test("dump and import clone a point-in-time native database", async () => {
    const { root, start } = await workspace("native-snapshot", null);
    const prod = join(root, "prod");
    const dev = join(root, "dev");
    const server = await start(["--dir", prod]);
    await execute(server.url, "CREATE TABLE notes(body TEXT)");
    await execute(server.url, "INSERT INTO notes VALUES ('one')");
    await server.stop();

    const snapshot = join(root, "snapshot");
    const cli = (...args: string[]) =>
      Bun.$`${binary} ${args}`.env(env).quiet();
    await cli("dump", "--database", "main", "--dir", prod, snapshot);
    const occupied = await Bun.$`${binary} dump --dir ${prod} ${snapshot}`
      .env({ ...env, LIMEBASE_ENCRYPTION_KEY: "invalid" })
      .quiet()
      .nothrow();
    expect(occupied.exitCode).not.toBe(0);
    expect(occupied.stderr.toString()).toContain("destination already exists");

    // A write after the dump must not reach the snapshot.
    const writer = await start(["--dir", prod]);
    await execute(writer.url, "INSERT INTO notes VALUES ('after snapshot')");
    await writer.stop();

    const tursodb = await tursodbBinary();
    const hexkey = Buffer.from(encryptionKey, "base64").toString("hex");
    const opened =
      await Bun.$`${tursodb} --experimental-encryption "file:${snapshot}/main.db?cipher=aes256gcm&hexkey=${hexkey}" "SELECT body FROM notes ORDER BY rowid"`.quiet();
    expect(opened.text()).toContain("one");
    expect(opened.text()).not.toContain("after snapshot");

    const wrongKey = Buffer.from(
      crypto.getRandomValues(new Uint8Array(32)),
    ).toString("base64");
    const denied =
      await Bun.$`${binary} import --database main --dir ${dev} ${snapshot}`
        .env({ ...env, LIMEBASE_ENCRYPTION_KEY: wrongKey })
        .quiet()
        .nothrow();
    expect(denied.exitCode).not.toBe(0);
    for (const file of await readdir(snapshot)) {
      await chmod(join(snapshot, file), 0o444);
    }
    await cli("import", "--database", "main", "--dir", dev, snapshot);
    const retry =
      await Bun.$`${binary} import --database main --dir ${dev} ${snapshot}`
        .env(env)
        .quiet()
        .nothrow();
    expect(retry.exitCode).not.toBe(0);
    expect(retry.stderr.toString()).toContain("empty destination database");

    const { url } = await start(["--dir", dev]);
    expect(
      (await execute(url, "SELECT body FROM notes ORDER BY rowid")).result.rows,
    ).toEqual([[{ type: "text", value: "one" }]]);

    // The clone is writable and independent of the source.
    await execute(url, "INSERT INTO notes VALUES ('dev only')");
    expect(
      (await execute(url, "SELECT body FROM notes ORDER BY rowid")).result.rows,
    ).toEqual([
      [{ type: "text", value: "one" }],
      [{ type: "text", value: "dev only" }],
    ]);
  }, 60_000);

  test("local snapshot import refuses a configured writer with missing data", async () => {
    const { root, start } = await workspace("native-import-configured", null);
    const node = join(root, "node");
    const archive = join(root, "archive");
    const snapshot = join(root, "snapshot");
    const data = join(node, "sql", "main", "data");
    const writer = await start(["--dir", node, "--archive-dir", archive]);
    await eventually(() =>
      execute(writer.url, "CREATE TABLE notes(body TEXT)"),
    );
    await writer.stop();
    await Bun.$`${binary} dump ${snapshot} --dir ${node}`.env(env).quiet();
    await rm(data, { recursive: true });

    const result = await Bun.$`${binary} import ${snapshot} --dir ${node}`
      .env(env)
      .quiet()
      .nothrow();
    expect(result.exitCode).not.toBe(0);
    expect(result.stderr.toString()).toContain("configured node");
    expect(await Bun.file(join(data, "main.db")).exists()).toBe(false);
  });

  test("import copies a SQLite database file", async () => {
    const { root, start } = await workspace("sqlite-import", null);
    const source = join(root, "source.sqlite");
    const db = new SQLite(source, { create: true });
    try {
      db.exec(`
        PRAGMA journal_mode=WAL;
        CREATE TABLE ids(id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT);
        CREATE TABLE plain(a TEXT);
        INSERT INTO ids(v) VALUES ('one'), ('two'), ('removed');
        DELETE FROM ids WHERE id=3;
        CREATE TABLE stale(id INTEGER PRIMARY KEY AUTOINCREMENT);
        INSERT INTO stale VALUES (100);
        UPDATE sqlite_sequence SET seq=2 WHERE name='stale';
        CREATE TABLE "wasn't deleted"(id INTEGER PRIMARY KEY AUTOINCREMENT);
        INSERT INTO "wasn't deleted" VALUES (200);
        CREATE TABLE "table's pk"(id INTEGER PRIMARY KEY DESC);
        INSERT INTO "table's pk"(rowid, id) VALUES (30, 1);
        INSERT INTO plain VALUES ('x');
        CREATE INDEX by_v ON ids(v);
        CREATE VIEW labels AS SELECT id, v FROM ids;
        CREATE TRIGGER log_plain AFTER INSERT ON plain
          BEGIN INSERT INTO ids(v) VALUES(new.a); END;
      `);
    } finally {
      db.close();
    }

    const node = join(root, "node");
    await Bun.$`${binary} import ${source} --dir ${node}`.env(env).quiet();

    const { url } = await start(["--dir", node]);
    expect(
      (await execute(url, "SELECT id, v FROM ids ORDER BY id")).result.rows,
    ).toEqual([
      [
        { type: "integer", value: "1" },
        { type: "text", value: "one" },
      ],
      [
        { type: "integer", value: "2" },
        { type: "text", value: "two" },
      ],
    ]);
    expect(
      (await execute(url, "SELECT * FROM labels ORDER BY id")).result.rows,
    ).toEqual([
      [
        { type: "integer", value: "1" },
        { type: "text", value: "one" },
      ],
      [
        { type: "integer", value: "2" },
        { type: "text", value: "two" },
      ],
    ]);
    expect(
      (await execute(url, "SELECT name FROM sqlite_schema WHERE name='by_v'"))
        .result.rows,
    ).toEqual([[{ type: "text", value: "by_v" }]]);

    // The deleted row leaves the sequence at 3, so the next id is 4.
    expect(
      (await execute(url, "INSERT INTO ids(v) VALUES('three') RETURNING id"))
        .result.rows,
    ).toEqual([[{ type: "integer", value: "4" }]]);
    // The trigger was installed after the copy and now fires.
    await execute(url, "INSERT INTO plain VALUES('triggered')");
    expect((await execute(url, "SELECT max(id) FROM ids")).result.rows).toEqual(
      [[{ type: "integer", value: "5" }]],
    );
    expect(
      (await execute(url, "INSERT INTO stale DEFAULT VALUES RETURNING id"))
        .result.rows,
    ).toEqual([[{ type: "integer", value: "101" }]]);
    expect(
      (
        await execute(
          url,
          `INSERT INTO "wasn't deleted" DEFAULT VALUES RETURNING id`,
        )
      ).result.rows,
    ).toEqual([[{ type: "integer", value: "201" }]]);
    expect(
      (await execute(url, `SELECT rowid, id FROM "table's pk"`)).result.rows,
    ).toEqual([
      [
        { type: "integer", value: "30" },
        { type: "integer", value: "1" },
      ],
    ]);
    // Writes after the import stick.
    await execute(url, "UPDATE ids SET v='updated' WHERE id=1");
    expect(
      (await execute(url, "SELECT v FROM ids WHERE id=1")).result.rows,
    ).toEqual([[{ type: "text", value: "updated" }]]);
  }, 60_000);

  test.each([
    ["has.dot", "", "unsupported AUTOINCREMENT table name has.dot"],
    [
      "wasn't kept",
      `INSERT INTO "wasn't kept" VALUES (200); DELETE FROM "wasn't kept";`,
      "cannot restore the AUTOINCREMENT watermark for wasn't kept",
    ],
  ])(
    "import rejects unsupported AUTOINCREMENT table %s",
    async (name, rows, error) => {
      const { root, start } = await workspace("sqlite-sequence-name", null);
      const source = join(root, "source.sqlite");
      const node = join(root, "node");
      {
        using db = new SQLite(source, { create: true });
        db.exec(
          `CREATE TABLE "${name}"(id INTEGER PRIMARY KEY AUTOINCREMENT); ${rows}`,
        );
      }
      const result = await Bun.$`${binary} import ${source} --dir ${node}`
        .env(env)
        .quiet()
        .nothrow();
      expect(result.exitCode).not.toBe(0);
      expect(result.stderr.toString()).toContain(error);

      const { url } = await start(["--dir", node]);
      expect(
        (
          await execute(
            url,
            "SELECT name FROM sqlite_schema WHERE type='table' AND name NOT GLOB '__turso_internal_*'",
          )
        ).result.rows,
      ).toEqual([]);
    },
  );

  test("import rejects stock SQLite tables with internal Turso names", async () => {
    const { root } = await workspace("sqlite-internal-name", null);
    const source = join(root, "source.sqlite");
    {
      using db = new SQLite(source, { create: true });
      db.exec(
        "CREATE TABLE __turso_internal_custom(v); INSERT INTO __turso_internal_custom VALUES (91)",
      );
    }
    const result =
      await Bun.$`${binary} import ${source} --dir ${join(root, "node")}`
        .env(env)
        .quiet()
        .nothrow();
    expect(result.exitCode).not.toBe(0);
    expect(result.stderr.toString()).toContain(
      "unsupported internal schema object __turso_internal_custom",
    );
  });
});
