import { describe, expect, onTestFinished, test } from "bun:test";
import { cp, readdir } from "node:fs/promises";
import { join } from "node:path";
import { createClient } from "@libsql/client";
import { connect } from "@tursodatabase/serverless";
import {
  authToken,
  binary,
  encryptionKey,
  decodeCommit,
  workspace,
  buildTestServer,
} from "./fixtures";

buildTestServer();

const fixture = join(import.meta.dir, "../limebase/tests/fixtures/format-1");

test("the default command serves and exposes only deployment settings", async () => {
  const help = await Bun.$`${binary} --help`.text();
  for (const flag of [
    "--database",
    "--listen",
    "--node-url",
    "--prefix",
    "--s3",
    "--data-dir",
    "--cluster-local-dir",
  ]) {
    expect(help).toContain(flag);
  }
  for (const retired of [
    "--bucket",
    "--region",
    "--endpoint",
    "--seed",
    "--replica-of",
    "--paged-checkpoints",
    "--incremental",
    "--track-uploads",
    "--promote-from",
    "--primary-epoch",
    "--checkpoint-index",
    "--read-cache-bytes",
    "--handoff-on-shutdown",
  ]) {
    expect(help).not.toContain(retired);
    const result = await Bun.$`${binary} ${retired}`.quiet().nothrow();
    expect(result.exitCode).toBe(2);
  }
});

test("CLI requires a 32-byte key in standard padded Base64", async () => {
  const { root } = await workspace("encryption-key");
  const check = (value: string) =>
    Bun.$`${binary} cleanup --data-dir ${root}`
      .env({ ...Bun.env, LIMEBASE_ENCRYPTION_KEY: value })
      .quiet()
      .nothrow();
  const bytes = new Uint8Array(32).fill(0xfb);
  const valid = bytes.toBase64();
  const result = await check(valid);
  expect(result.exitCode).toBe(0);
  expect(result.text()).toContain("applied=false");
  for (const invalid of [
    bytes.toHex(),
    valid.slice(0, -1),
    bytes.toBase64({ alphabet: "base64url" }),
    new Uint8Array(31).toBase64(),
    new Uint8Array(33).toBase64(),
  ]) {
    const result = await check(invalid);
    expect(result.exitCode).not.toBe(0);
    expect(result.stderr.toString()).toContain(
      "LIMEBASE_ENCRYPTION_KEY must encode 32 bytes in standard padded Base64",
    );
  }
});

test("S3 is opt-in and takes its deployment settings from the environment", async () => {
  const { root } = await workspace("bucket-selection");
  const env = Object.fromEntries(
    Object.entries(Bun.env).filter(
      ([name]) => !name.startsWith("LIMEBASE_STORAGE_"),
    ),
  );
  const run = (args: string[], storage: Record<string, string> = {}) =>
    Bun.$`${binary} ${args}`
      .cwd(root)
      .env({ ...env, ...storage, LIMEBASE_ENCRYPTION_KEY: encryptionKey })
      .quiet()
      .nothrow();
  const query = ["query", "--s3", "SELECT 1"];
  const missing = await run(query);
  expect(missing.exitCode).toBe(1);
  expect(missing.stderr.toString()).toContain("set LIMEBASE_STORAGE_BUCKET");
  for (const bucket of ["", "a/b", ".", ".."]) {
    const invalid = await run(query, { LIMEBASE_STORAGE_BUCKET: bucket });
    expect(invalid.exitCode).toBe(1);
    expect(invalid.stderr.toString()).toContain(
      "LIMEBASE_STORAGE_BUCKET must be a bucket name",
    );
  }
  for (const endpoint of [
    "file:///tmp/store",
    "https://user:pass@example.com",
  ]) {
    const invalid = await run(query, {
      LIMEBASE_STORAGE_BUCKET: "demo",
      LIMEBASE_STORAGE_ENDPOINT: endpoint,
    });
    expect(invalid.exitCode).toBe(1);
    expect(invalid.stderr.toString()).toContain("expected an HTTP(S) endpoint");
  }
  const incompleteCredentials: Record<string, string>[] = [
    { LIMEBASE_STORAGE_ACCESS_KEY_ID: "key" },
    { LIMEBASE_STORAGE_SECRET_ACCESS_KEY: "secret" },
    { LIMEBASE_STORAGE_SESSION_TOKEN: "token" },
    {
      LIMEBASE_STORAGE_ACCESS_KEY_ID: "",
      LIMEBASE_STORAGE_SECRET_ACCESS_KEY: "secret",
    },
    {
      LIMEBASE_STORAGE_ACCESS_KEY_ID: "key",
      LIMEBASE_STORAGE_SECRET_ACCESS_KEY: "",
    },
  ];
  for (const credentials of incompleteCredentials) {
    const invalid = await run(query, {
      LIMEBASE_STORAGE_BUCKET: "demo",
      ...credentials,
    });
    expect(invalid.exitCode).toBe(1);
    expect(invalid.stderr.toString()).toContain(
      "set both LIMEBASE_STORAGE_ACCESS_KEY_ID and LIMEBASE_STORAGE_SECRET_ACCESS_KEY",
    );
  }
  const emptyToken = await run(query, {
    LIMEBASE_STORAGE_BUCKET: "demo",
    LIMEBASE_STORAGE_ACCESS_KEY_ID: "key",
    LIMEBASE_STORAGE_SECRET_ACCESS_KEY: "secret",
    LIMEBASE_STORAGE_SESSION_TOKEN: "",
  });
  expect(emptyToken.exitCode).toBe(1);
  expect(emptyToken.stderr.toString()).toContain(
    "LIMEBASE_STORAGE_SESSION_TOKEN must be nonempty",
  );
  for (const args of [
    [...query, "--data-dir", root],
    [...query, "--url", "http://localhost"],
  ]) {
    expect((await run(args)).exitCode).toBe(2);
  }
  const created = await run(["query", "CREATE TABLE notes(body TEXT)"], {
    LIMEBASE_STORAGE_BUCKET: "ambient-bucket",
    LIMEBASE_STORAGE_ENDPOINT: "file:///unused",
  });
  expect(created.exitCode).toBe(0);
  expect(await readdir(join(root, "limebase-data", "commits"))).toEqual([
    "00000000000000000001",
  ]);
});

describe.serial("Hrana over HTTP", () => {
  test("declared databases reopen existing data and isolate transactions", async () => {
    const { root, start } = await workspace("named-databases", null);
    const singleFlags = ["--prefix", "main"];
    const single = await start(singleFlags);
    const original = createClient({ url: single.url, authToken });
    await original.execute("CREATE TABLE notes AS SELECT 'original' AS body");
    original.close();
    await single.stop();

    const names = ["--database", "main", "--database", "reports"];
    const server = await start(names);
    const open = (url: string, name: string) => {
      const client = createClient({
        url: url + "/databases/" + name + "/",
        authToken,
      });
      onTestFinished(() => client.close());
      return client;
    };
    const main = open(server.url, "main");
    const reports = open(server.url, "reports");
    const tx = await main.transaction("write");
    await tx.execute("INSERT INTO notes VALUES ('rollback')");
    await reports.execute("CREATE TABLE notes AS SELECT 'report' AS body");
    await tx.rollback();
    const rows = async (client: ReturnType<typeof open>) =>
      (await client.execute("SELECT body FROM notes ORDER BY rowid")).rows.map(
        (row) => row.body,
      );
    expect(await rows(main)).toEqual(["original"]);
    expect(await rows(reports)).toEqual(["report"]);
    expect(
      await readdir(join(root, "limebase-data", "reports", "commits")),
    ).toHaveLength(1);
    for (const path of ["/v3/pipeline", "/databases/missing/v3/pipeline"]) {
      expect((await fetch(server.url + path, { method: "POST" })).status).toBe(
        404,
      );
    }

    await server.stop();
    const subset = await start(["--database", "reports"]);
    expect(await rows(open(subset.url, "reports"))).toEqual(["report"]);
    expect(
      (
        await fetch(subset.url + "/databases/main/v3/pipeline", {
          method: "POST",
        })
      ).status,
    ).toBe(404);
    await subset.stop();
    const reopened = await start(singleFlags);
    const reopenedClient = createClient({ url: reopened.url, authToken });
    onTestFinished(() => reopenedClient.close());
    expect(await rows(reopenedClient)).toEqual(["original"]);
    for (const flags of [
      ["--database", "main", "--database", "main"],
      ["--database", "../main"],
    ]) {
      await expect(start(flags)).rejects.toThrow(/name|invalid value/i);
    }
  }, 30_000);

  test("named databases use the configured parent prefix", async () => {
    const { root, start } = await workspace("named-prefix", null);
    const dir = join(root, "objects");
    await cp(fixture, join(dir, "databases"), { recursive: true });
    const server = await start([
      "--data-dir",
      dir,
      "--database",
      "notes",
      "--prefix",
      "databases",
    ]);
    const client = createClient({
      url: server.url + "/databases/notes/",
      authToken,
    });
    onTestFinished(() => client.close());
    expect((await client.execute("SELECT body FROM notes")).rows[0].body).toBe(
      "written by v0",
    );
  });

  test("real SDKs can read v0, commit, roll back and recover after restart", async () => {
    const { root, start } = await workspace("sdk");
    const dir = join(root, "limebase-data");
    const index = join(root, "limebase-checkpoint-index");
    await cp(fixture, dir, { recursive: true });
    const { url, stop } = await start([]);
    for (const path of ["/v2/pipeline", "/v3/pipeline", "/v3/cursor"]) {
      for (const authorization of ["", "Bearer incorrect"]) {
        const response = await fetch(url + path, {
          method: "POST",
          headers: { authorization },
          body: "invalid",
        });
        expect(response.status).toBe(401);
      }
    }
    const client = createClient({ url, authToken });
    const turso = connect({ url, authToken });
    expect((await client.execute("SELECT body FROM notes")).rows[0].body).toBe(
      "written by v0",
    );
    expect((await turso.get("SELECT body FROM notes")).body).toBe(
      "written by v0",
    );
    expect((await readdir(join(dir, "notes", "commits"))).length).toBe(1);

    await client.executeMultiple(
      "CREATE TABLE things (id INTEGER PRIMARY KEY, data BLOB); CREATE INDEX by_data ON things(data);",
    );
    const bytes = Uint8Array.from([0, 17, 255]);
    const inserted = await client.execute({
      sql: "INSERT INTO things(data) VALUES (:v)",
      args: { v: bytes },
    });
    expect(inserted.rowsAffected).toBe(1);
    const row = await turso.get(
      "SELECT data FROM things WHERE id=?",
      inserted.lastInsertRowid,
    );
    expect(new Uint8Array(row.data)).toEqual(bytes);

    const tx = await client.transaction("write");
    await tx.execute("INSERT INTO notes VALUES ('rolled back')");
    expect((await turso.get("SELECT count(*) AS n FROM notes")).n).toBe(1);
    await tx.rollback();

    await client.batch(
      [
        "INSERT INTO notes VALUES ('first')",
        "INSERT INTO notes VALUES ('second')",
      ],
      "write",
    );
    await expect(
      client.batch(
        ["INSERT INTO notes VALUES ('oops')", "INSERT INTO absent VALUES (1)"],
        "write",
      ),
    ).rejects.toThrow();
    await turso.run("INSERT INTO notes VALUES (?)", "from Turso SDK");
    client.close();
    await turso.close();
    expect((await readdir(join(dir, "notes", "wal"))).length > 0).toBeTruthy();
    await stop();

    expect((await readdir(index)).length).toBe(1);
    const restarted = await start([]);
    const reader = createClient({ url: restarted.url, authToken });
    const result = await reader.execute(
      "SELECT body FROM notes ORDER BY rowid",
    );
    expect(result.rows.map((r) => r.body)).toEqual([
      "written by v0",
      "first",
      "second",
      "from Turso SDK",
    ]);
    reader.close();

    for (const folder of ["commits", "images"]) {
      for (const file of await readdir(join(fixture, "notes", folder))) {
        const path = join("notes", folder, file);
        expect(await Bun.file(join(dir, path)).bytes()).toEqual(
          await Bun.file(join(fixture, path)).bytes(),
        );
      }
    }
    await restarted.stop();
  }, 30000);
});

describe.serial("Filesystem object-store recovery", () => {
  test("a paged checkpoint and its changed ranges reopen after the writer is killed", async () => {
    const { root, start } = await workspace("paged-recovery");
    const dir = join(root, "objects");
    const flags = ["--data-dir", dir];
    const writer = await start(flags);
    const client = createClient({ url: writer.url, authToken });
    const seed = await client.transaction("write");
    await seed.execute("CREATE TABLE padding (body BLOB)");
    await seed.execute("INSERT INTO padding VALUES (zeroblob(1048576))");
    await seed.execute("CREATE TABLE counter (value INTEGER)");
    await seed.execute("INSERT INTO counter VALUES (0)");
    await seed.commit();
    await client.execute("UPDATE counter SET value = 1");
    client.close();

    const first = decodeCommit(
      await Bun.file(
        join(dir, "notes", "commits", "00000000000000000001"),
      ).bytes(),
    );
    const second = decodeCommit(
      await Bun.file(
        join(dir, "notes", "commits", "00000000000000000002"),
      ).bytes(),
    );
    expect(first.sha256).toBeInstanceOf(Uint8Array);
    expect(first.sha256).toHaveLength(32);
    expect(first.checkpoint!.index!.inline_hashes).toBeInstanceOf(Uint8Array);
    expect(first.checkpoint!.index!.mac).toHaveLength(32);
    expect(first.checkpoint!.index!.len).toBeGreaterThan(1_048_576);
    expect(second.patch).toMatchObject({
      parent: first.receipt,
    });
    expect(second.patch!.indices.length).toBeGreaterThan(0);
    expect(second.patch!.indices.length * 65_536).toBeLessThan(
      first.checkpoint!.index!.len,
    );
    await writer.stop("SIGKILL");

    const replacement = await start(flags);
    const reader = createClient({ url: replacement.url, authToken });
    expect(
      (await reader.execute("SELECT value FROM counter")).rows[0].value,
    ).toBe(1);
    const row = (
      await reader.execute(
        "SELECT length(body) AS bytes, hex(substr(body, -1)) AS tail FROM padding",
      )
    ).rows[0];
    expect(row).toMatchObject({ bytes: 1_048_576, tail: "00" });
    reader.close();
    await replacement.stop();
  }, 30000);

  test("cleanup previews and removes only the payload of a losing publication", async () => {
    const { root, start } = await workspace("cleanup", null);
    const dir = join(root, "objects");
    const flags = ["--data-dir", dir];
    const first = await start(flags);
    const second = await start(flags);
    const firstClient = createClient({ url: first.url, authToken });
    const secondClient = createClient({ url: second.url, authToken });
    await firstClient.execute("CREATE TABLE notes (body TEXT)");
    const winner = await firstClient.transaction("write");
    const loser = await secondClient.transaction("write");
    await winner.execute("INSERT INTO notes VALUES ('winner')");
    await loser.execute("INSERT INTO notes VALUES ('loser')");
    await winner.commit();
    await expect(loser.commit()).rejects.toThrow(
      /SQLITE_BUSY|committed revision/,
    );
    firstClient.close();
    secondClient.close();
    await first.stop();
    await second.stop();

    const payloads = async () =>
      (await readdir(join(dir, "images"))).concat(
        await readdir(join(dir, "wal")).catch((err: NodeJS.ErrnoException) => {
          if (err.code === "ENOENT") return [];
          throw err;
        }),
      );
    const snapshot = join(dir, "commits", "00000000000000000002");
    const published = await Bun.file(snapshot).bytes();
    expect(await payloads()).toHaveLength(3);
    const cleanup = (args: string[] = []) =>
      Bun.$`${binary} cleanup --data-dir ${dir} ${args}`
        .env({ ...Bun.env, LIMEBASE_ENCRYPTION_KEY: encryptionKey })
        .text();
    expect((await cleanup()).trim()).toBe(
      "published=2 unreachable=1 unresolved=0 applied=false",
    );
    expect(await payloads()).toHaveLength(3);
    expect((await cleanup(["--apply"])).trim()).toBe(
      "published=2 unreachable=1 unresolved=0 applied=true",
    );
    expect(await payloads()).toHaveLength(2);
    expect(await Bun.file(snapshot).bytes()).toEqual(published);
    expect((await cleanup()).trim()).toBe(
      "published=0 unreachable=0 unresolved=0 applied=false",
    );

    const replacement = await start(["--data-dir", dir]);
    const reader = createClient({ url: replacement.url, authToken });
    const recovered = await reader.execute("SELECT body FROM notes");
    expect(recovered.rows.map((row) => row.body)).toEqual(["winner"]);
    reader.close();
    await replacement.stop();
  }, 30000);
});
