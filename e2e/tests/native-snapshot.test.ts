import { describe, expect, test } from "bun:test";
import { chmod, rm, stat } from "node:fs/promises";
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
const cli = (...args: string[]) => Bun.$`${binary} ${args}`.env(env).quiet();

describe("database transfer", () => {
  buildTestServer();

  test("dump writes an unencrypted Turso file and import replaces a local database", async () => {
    const { root, start } = await workspace("native-snapshot", null);
    const prod = join(root, "prod");
    const dev = join(root, "dev");
    const server = await start(["--dir", prod]);
    await execute(server.url, "CREATE TABLE notes(body TEXT)");
    await execute(server.url, "INSERT INTO notes VALUES ('one')");
    await server.stop();

    const snapshot = join(root, "snapshot.db");
    await cli("dump", "--database", "main", "--dir", prod, snapshot);
    expect((await stat(snapshot)).isFile()).toBe(true);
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
    const opened =
      await Bun.$`${tursodb} ${snapshot} "SELECT body FROM notes ORDER BY rowid"`.quiet();
    expect(opened.text()).toContain("one");
    expect(opened.text()).not.toContain("after snapshot");

    await chmod(snapshot, 0o444);
    await cli("query", "CREATE TABLE obsolete(x)", "--dir", dev);
    await cli("import", "--database", "main", "--dir", dev, snapshot);
    const { url } = await start(["--dir", dev]);
    expect(
      (
        await execute(
          url,
          "SELECT name FROM sqlite_schema WHERE name='obsolete'",
        )
      ).result.rows,
    ).toEqual([]);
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

  test("standalone tools refuse a voter disk even when its journal is missing", async () => {
    const { root, start } = await workspace("native-import-configured", null);
    const node = join(root, "node");
    const archive = join(root, "archive");
    const snapshot = join(root, "snapshot.db");
    const data = join(node, "sql", "main", "data");
    const writer = await start(["--dir", node, "--archive-dir", archive]);
    await eventually(() =>
      execute(writer.url, "CREATE TABLE notes(body TEXT)"),
    );
    await writer.stop();
    await expect(start(["--dir", node])).rejects.toThrow("Raft journal");
    expect(
      (await cli("dump", snapshot, "--dir", node).nothrow()).exitCode,
    ).not.toBe(0);
    const source = join(root, "source");
    await cli("query", "CREATE TABLE note(n)", "--dir", source);
    await cli("dump", snapshot, "--dir", source);
    await rm(join(node, "raft.sqlite"));
    const result = await Bun.$`${binary} import ${snapshot} --dir ${node}`
      .env(env)
      .quiet()
      .nothrow();
    expect(result.exitCode).not.toBe(0);
    expect(result.stderr.toString()).toContain("Raft journal");
    expect(await Bun.file(join(data, "main.db")).exists()).toBe(false);
  });

  test("import accepts stopped encrypted directories with the same key or a source key", async () => {
    const { root } = await workspace("directory-import", null);
    const prod = join(root, "prod");
    const dev = join(root, "dev");
    const source = join(prod, "sql", "main", "data");
    await cli("query", "CREATE TABLE notes AS SELECT 42 AS n", "--dir", prod);
    await cli("import", source, "--dir", dev);
    const key = crypto.getRandomValues(new Uint8Array(32)).toBase64();
    const other = join(root, "other");
    const settings = { ...env, LIMEBASE_ENCRYPTION_KEY: key };
    const denied = await Bun.$`${binary} import ${source} --dir ${other}`
      .env(settings)
      .quiet()
      .nothrow();
    expect(denied.exitCode).not.toBe(0);
    await Bun.$`${binary} import ${source} --dir ${other}`
      .env({ ...settings, LIMEBASE_SOURCE_KEY: encryptionKey })
      .quiet();
    for (const [dir, config] of [
      [dev, env],
      [other, settings],
    ] as const) {
      const result =
        await Bun.$`${binary} query "SELECT n FROM notes" --dir ${dir}`
          .env(config)
          .quiet();
      expect(result.json().rows).toEqual([[42]]);
    }
  }, 60_000);

  test("a failed encrypted file import leaves the destination intact", async () => {
    const { root } = await workspace("encrypted-file", null);
    const tursodb = await tursodbBinary();
    const source = join(root, "encrypted.db");
    const node = join(root, "node");
    const key = crypto.getRandomValues(new Uint8Array(32));
    const hex = Buffer.from(key).toString("hex");
    const uri = `file:${source}?cipher=aes256gcm&hexkey=${hex}`;
    await Bun.$`${tursodb} --experimental-encryption ${uri} "CREATE TABLE notes AS SELECT 42 AS n"`.quiet();
    await cli("query", "CREATE TABLE notes AS SELECT 7 AS n", "--dir", node);
    const read = () => cli("query", "SELECT n FROM notes", "--dir", node);
    const denied = await cli("import", source, "--dir", node).nothrow();
    expect(denied.exitCode).not.toBe(0);
    expect((await read()).json().rows).toEqual([[7]]);
    await Bun.$`${binary} import ${source} --dir ${node}`
      .env({ ...env, LIMEBASE_SOURCE_KEY: key.toBase64() })
      .quiet();
    expect((await read()).json().rows).toEqual([[42]]);
  }, 60_000);

  test("Turso transfers preserve schema objects, rowids and sequences", async () => {
    const { root, start } = await workspace("turso-import", null);
    const source = join(root, "source.db");
    const prod = join(root, "prod");
    for (const sql of [
      "CREATE TABLE ids(id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT)",
      "CREATE TABLE plain(a TEXT)",
      "INSERT INTO ids(v) VALUES ('one'), ('two'), ('removed')",
      "DELETE FROM ids WHERE id=3",
      "INSERT INTO plain(rowid, a) VALUES (30, 'x')",
      "CREATE INDEX by_v ON ids(v)",
      "CREATE VIEW labels AS SELECT id, v FROM ids",
      "CREATE TRIGGER log_plain AFTER INSERT ON plain BEGIN INSERT INTO ids(v) VALUES(new.a); END",
    ]) {
      await cli("query", sql, "--dir", prod);
    }
    await cli("dump", source, "--dir", prod);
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
      (await execute(url, "SELECT rowid FROM plain WHERE a='x'")).result.rows,
    ).toEqual([[{ type: "integer", value: "30" }]]);
    // Writes after the import stick.
    await execute(url, "UPDATE ids SET v='updated' WHERE id=1");
    expect(
      (await execute(url, "SELECT v FROM ids WHERE id=1")).result.rows,
    ).toEqual([[{ type: "text", value: "updated" }]]);
  }, 60_000);
});
