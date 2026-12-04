import { describe, expect, test } from "bun:test";
import { Database as SQLite } from "bun:sqlite";
import { mkdir } from "node:fs/promises";
import { join } from "node:path";
import { execute } from "../helpers/cluster-scenarios";
import {
  binary,
  buildTestServer,
  encryptionKey,
  workspace,
} from "../helpers/fixtures";

describe("SQLite import and export", () => {
  buildTestServer();

  test("SQL reads an imported SQLite database with 8 KiB pages", async () => {
    const { root, start } = await workspace("sqlite-page-size", null);
    const path = join(root, "large-pages.sqlite");
    const dir = join(root, "data");
    const source = new SQLite(path, { create: true });
    try {
      source.exec(
        "PRAGMA page_size=8192; CREATE TABLE notes AS SELECT 'readable' AS body",
      );
    } finally {
      source.close();
    }
    await Bun.$`${binary} import --database main --dir ${dir} ${path}`
      .env({ ...Bun.env, LIMEBASE_ENCRYPTION_KEY: encryptionKey })
      .quiet();
    const { url } = await start(["--dir", dir]);
    expect((await execute(url, "SELECT body FROM notes")).result.rows).toEqual([
      [{ type: "text", value: "readable" }],
    ]);
  });

  test("dump restores the committed native database into a standalone SQLite file", async () => {
    const { root, start } = await workspace("patch-dump", null);
    const dir = join(root, "objects");
    const server = await start(["--dir", dir]);
    let { baton } = await execute(server.url, "BEGIN IMMEDIATE");
    for (const sql of [
      "CREATE TABLE padding AS SELECT zeroblob(524288) AS body",
      "CREATE TABLE notes(body TEXT)",
      "INSERT INTO notes VALUES ('initial')",
      "COMMIT",
    ]) {
      ({ baton } = await execute(server.url, sql, { baton }));
    }
    await execute(server.url, "UPDATE notes SET body = 'changed'");
    await execute(server.url, "INSERT INTO notes VALUES ('second')");
    await execute(server.url, "UPDATE padding SET body = randomblob(524288)");
    await server.stop();
    const data = join(dir, "sql", "main", "data");
    expect(await Bun.file(join(data, "main.db")).exists()).toBe(true);
    expect(await Bun.file(join(data, "main.db-log")).exists()).toBe(true);

    const file = join(root, "dump.sqlite");
    await Bun.$`${binary} dump --database main --dir ${dir} ${file}`
      .env({ ...Bun.env, LIMEBASE_ENCRYPTION_KEY: encryptionKey })
      .quiet();
    const db = new SQLite(file, { readonly: true });
    try {
      expect(
        db.query("SELECT body FROM notes ORDER BY rowid").values(),
      ).toEqual([["changed"], ["second"]]);
      expect(db.query("PRAGMA integrity_check").values()).toEqual([["ok"]]);
    } finally {
      db.close();
    }
  }, 30_000);

  test("competing imports preserve the winning first revision across retries", async () => {
    const { root } = await workspace("competing-import");
    const store = join(root, "bucket");
    const prefix = "new";
    const paths = ["alpha", "beta"].map((name) => join(root, name + ".sqlite"));
    for (const [index, path] of paths.entries()) {
      const db = new SQLite(path, { create: true });
      db.exec("CREATE TABLE notes(value)");
      db.query("INSERT INTO notes VALUES(?)").run(index);
      db.close();
    }
    const cli = (...args: string[]) =>
      Bun.$`${binary} ${args} --dir ${store} --storage-prefix ${prefix}`
        .env({ ...Bun.env, LIMEBASE_ENCRYPTION_KEY: encryptionKey })
        .quiet()
        .nothrow();
    const results = await Promise.all(paths.map((path) => cli("import", path)));
    expect(results.filter((result) => result.exitCode === 0)).toHaveLength(1);
    const winner = results.findIndex((result) => result.exitCode === 0);
    const read = async () =>
      JSON.parse((await cli("query", "SELECT value FROM notes")).text()).rows;
    expect(await read()).toEqual([[winner]]);
    const retry = await cli("import", paths[1 - winner]);
    expect(retry.exitCode).not.toBe(0);
    expect(retry.stderr.toString()).toContain("empty destination database");
    expect(await read()).toEqual([[winner]]);
  }, 30_000);

  test("a foreign object, invalid source or late corrupt page cannot replace a database file", async () => {
    const { root } = await workspace("refuse-import");
    const store = join(root, "store");
    const prefix = join(store, "used", "sql", "main", "data");
    await mkdir(prefix, { recursive: true });
    await Bun.write(join(prefix, "keep"), "untouched");
    const cli = (...args: string[]) =>
      Bun.$`${binary} ${args} --dir ${store}`
        .env({ ...Bun.env, LIMEBASE_ENCRYPTION_KEY: encryptionKey })
        .quiet()
        .nothrow();
    const source = join(root, "source.db");
    const db = new SQLite(source, { create: true });
    db.exec(
      "CREATE TABLE docs(payload); INSERT INTO docs VALUES (randomblob(262144))",
    );
    db.close();
    expect(
      (await cli("import", source, "--storage-prefix", "used")).exitCode,
    ).not.toBe(0);
    expect(await Bun.file(join(prefix, "keep")).text()).toBe("untouched");
    const invalid = join(root, "bad.db");
    await Bun.write(invalid, "invalid database");
    expect(
      (await cli("import", invalid, "--storage-prefix", "new")).exitCode,
    ).not.toBe(0);
    // A failed source read cannot occupy the destination's first native receipt.
    expect(
      (await cli("import", source, "--storage-prefix", "new")).exitCode,
    ).toBe(0);
    const out = join(root, "local.db");
    await Bun.write(out + "-wal", "prior");
    expect(
      (await cli("dump", out, "--storage-prefix", "new")).stderr.toString(),
    ).toContain("already exists");
    expect(await Bun.file(out + "-wal").text()).toBe("prior");

    const image = join(store, "new", "sql", "main", "data", "main.db");
    const bytes = await Bun.file(image).bytes();
    bytes[bytes.length - 100] ^= 1;
    await Bun.write(image, bytes);
    const damaged = join(root, "damaged.sqlite");
    expect(
      (await cli("dump", damaged, "--storage-prefix", "new")).exitCode,
    ).not.toBe(0);
    expect(await Bun.file(damaged).exists()).toBe(false);
  }, 30_000);

  test("an empty SQLite source can be imported, dumped and queried", async () => {
    const { root } = await workspace("empty-import");
    const file = join(root, "empty.sqlite"),
      output = join(root, "read.sqlite");
    await Bun.write(file, new Uint8Array());
    const cli = (...args: string[]) =>
      Bun.$`${binary} ${args} --dir ${join(root, "store")}`
        .env({ ...Bun.env, LIMEBASE_ENCRYPTION_KEY: encryptionKey })
        .quiet();
    await cli("import", file);
    await cli("dump", output);
    const db = new SQLite(output, { readonly: true });
    try {
      expect(db.query("SELECT count(*) FROM sqlite_schema").values()).toEqual([
        [0],
      ]);
    } finally {
      db.close();
    }
    const result = await cli("query", "CREATE TABLE data(x)");
    expect(JSON.parse(result.text()).affected_rows).toBe(0);
  });
});
