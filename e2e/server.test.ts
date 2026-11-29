import { describe, expect, test } from "bun:test";
import { readdir } from "node:fs/promises";
import { join } from "node:path";
import { execute } from "./cluster-scenarios";
import {
  authToken,
  binary,
  encryptionKey,
  decodeCommit,
  localPublications,
  workspace,
  buildTestServer,
} from "./fixtures";

buildTestServer();

async function pipeline(url: string, requests: unknown[]) {
  const response = await fetch(url + "/v1/pipeline", {
    method: "POST",
    headers: {
      authorization: `Bearer ${authToken}`,
      "content-type": "application/json",
    },
    body: JSON.stringify({ requests }),
  });
  expect(response.status).toBe(200);
  return response.json();
}

async function statements(url: string, ...sql: string[]) {
  const { results } = await pipeline(
    url,
    sql.map((sql) => ({ type: "execute", stmt: { sql } })),
  );
  expect(results).toMatchObject(sql.map(() => ({ type: "ok" })));
}

async function notes(url: string): Promise<string[]> {
  const { result } = await execute(
    url,
    "SELECT body FROM notes ORDER BY rowid",
  );
  return result.rows.map(([cell]: [{ value: string }]) => cell.value);
}

test("the default command serves and exposes only deployment settings", async () => {
  const help = await Bun.$`${binary} --help`.text();
  for (const flag of [
    "--database",
    "--listen",
    "--node-url",
    "--writer-url",
    "--storage-prefix",
    "--s3",
    "--data-dir",
    "--cluster-local-dir",
  ]) {
    expect(help).toContain(flag);
  }
  for (const retired of [
    "--prefix",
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

test("a standalone writer rejects a misplaced persistent directory flag", async () => {
  const { root, start } = await workspace("standalone-disk");
  await expect(
    start(["--cluster-local-dir", join(root, "retained")]),
  ).rejects.toThrow(/use --data-dir/);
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
    [
      "query",
      "SELECT 1",
      "--url",
      "http://localhost",
      "--storage-prefix",
      "tenant",
    ],
  ]) {
    expect((await run(args)).exitCode).toBe(2);
  }
  const created = await run(["query", "CREATE TABLE notes(body TEXT)"], {
    LIMEBASE_STORAGE_BUCKET: "ambient-bucket",
    LIMEBASE_STORAGE_ENDPOINT: "file:///unused",
  });
  expect(created.exitCode).toBe(0);
  expect(await readdir(join(root, "limebase-data", "commits"))).toEqual([
    "00000000000000000001.log",
  ]);
});

describe.serial("SQL over HTTP", () => {
  test("standalone replica pipelines and cursors enforce minimum revisions", async () => {
    for (const named of [false, true]) {
      const { start } = await workspace("standalone-minimum");
      const server = await start(named ? ["--database", "notes"] : []);
      const url = server.url + (named ? "/databases/notes" : "");
      const first = await execute(url, "CREATE TABLE marker AS SELECT 1 AS n");
      const open = await execute(url, "BEGIN", {
        read: "replica",
        minimum: first.revision!,
      });
      expect(open.baton).toBeString();
      const second = await execute(url, "UPDATE marker SET n=2");
      const read = "SELECT n FROM marker";
      const request = (path: string, minimum: string, baton?: string) =>
        fetch(url + path, {
          method: "POST",
          headers: {
            authorization: "Bearer " + authToken,
            "content-type": "application/json",
            "x-limebase-min-revision": minimum,
          },
          body: JSON.stringify(
            path.endsWith("cursor")
              ? { baton, batch: { steps: [{ stmt: { sql: read } }] } }
              : { baton, requests: [{ type: "execute", stmt: { sql: read } }] },
          ),
        });
      for (const endpoint of ["/v1/cursor", "/v1/pipeline", "/v2/pipeline"]) {
        expect(
          (await request("/replica" + endpoint, second.revision!, open.baton))
            .status,
        ).toBe(409);
        expect(
          (
            await request(
              "/replica" + endpoint,
              String(Number(second.revision) + 1),
            )
          ).status,
        ).toBe(503);
        expect((await request("/replica" + endpoint, "bad")).status).toBe(400);
        expect((await request(endpoint, first.revision!)).status).toBe(400);
      }
      const pinned = await execute(url, read, {
        read: "replica",
        minimum: first.revision!,
        baton: open.baton,
      });
      expect(pinned.result.rows[0][0].value).toBe("1");
      await execute(url, "COMMIT", { read: "replica", baton: pinned.baton });
      const fresh = await request("/replica/v1/cursor", second.revision!);
      expect(fresh.status).toBe(200);
      const entries = (await fresh.text())
        .trim()
        .split("\n")
        .map((line) => JSON.parse(line));
      expect(entries.find((e) => e.type === "row").row[0].value).toBe("2");
      await expect(
        execute(url, "DELETE FROM marker", {
          read: "replica",
          minimum: second.revision!,
        }),
      ).rejects.toThrow(/SQLITE_READONLY/);
      await server.stop();
    }
  });

  test("declared databases reopen existing data and isolate transactions", async () => {
    const { root, start } = await workspace("named-databases", null);
    const singleFlags = ["--storage-prefix", "main"];
    const single = await start(singleFlags);
    await execute(
      single.url,
      "CREATE TABLE notes AS SELECT 'original' AS body",
    );
    await single.stop();

    const names = ["--database", "main", "--database", "reports"];
    const server = await start(names);
    const main = server.url + "/databases/main";
    const reports = server.url + "/databases/reports";
    let { baton } = await execute(main, "BEGIN IMMEDIATE");
    ({ baton } = await execute(main, "INSERT INTO notes VALUES ('rollback')", {
      baton,
    }));
    await execute(reports, "CREATE TABLE notes AS SELECT 'report' AS body");
    await execute(main, "ROLLBACK", { baton });
    expect(await notes(main)).toEqual(["original"]);
    expect(await notes(reports)).toEqual(["report"]);
    expect(
      await readdir(join(root, "limebase-data", "reports", "commits")),
    ).toHaveLength(1);
    for (const path of ["/v1/pipeline", "/databases/missing/v1/pipeline"]) {
      expect((await fetch(server.url + path, { method: "POST" })).status).toBe(
        404,
      );
    }

    await server.stop();
    const subset = await start(["--database", "reports"]);
    expect(await notes(subset.url + "/databases/reports")).toEqual(["report"]);
    expect(
      (
        await fetch(subset.url + "/databases/main/v1/pipeline", {
          method: "POST",
        })
      ).status,
    ).toBe(404);
    await subset.stop();
    const reopened = await start(singleFlags);
    expect(await notes(reopened.url)).toEqual(["original"]);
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
    const server = await start([
      "--data-dir",
      dir,
      "--database",
      "notes",
      "--storage-prefix",
      "databases",
    ]);
    const url = server.url + "/databases/notes";
    await execute(url, "CREATE TABLE notes (body TEXT)");
    await execute(url, "INSERT INTO notes VALUES ('stored under databases')");
    expect(
      (await localPublications(join(dir, "databases", "notes", "commits")))
        .size,
    ).toBe(2);
    expect(await notes(url)).toEqual(["stored under databases"]);
  });

  test("v1 can commit, roll back, and recover after restart", async () => {
    const { root, start } = await workspace("http-recovery");
    const dir = join(root, "limebase-data");
    const index = join(root, "limebase-checkpoint-index");
    const { url, stop } = await start([]);
    for (const path of ["/v1/pipeline", "/v2/pipeline"]) {
      for (const authorization of ["", "Bearer incorrect"]) {
        const response = await fetch(url + path, {
          method: "POST",
          headers: { authorization },
          body: "invalid",
        });
        expect(response.status).toBe(401);
      }
    }
    for (const path of ["/v2/cursor", "/v3/pipeline", "/v3/cursor"]) {
      const response = await fetch(url + path, {
        method: "POST",
        headers: { authorization: `Bearer ${authToken}` },
      });
      expect(response.status).toBe(404);
    }
    await statements(
      url,
      "BEGIN IMMEDIATE",
      "CREATE TABLE notes (body TEXT)",
      "INSERT INTO notes VALUES ('initial note')",
      "COMMIT",
    );
    const commits = join(dir, "notes", "commits");
    const initial = (await localPublications(commits)).get(1);
    expect(await notes(url)).toEqual(["initial note"]);
    expect((await readdir(join(dir, "notes", "commits"))).length).toBe(1);

    await statements(
      url,
      // Publish a second checkpoint so the next snapshot refreshes its local hint.
      "CREATE TABLE padding AS SELECT zeroblob(131072) AS body",
      "CREATE TABLE things (id INTEGER PRIMARY KEY, data BLOB)",
      "CREATE INDEX by_data ON things(data)",
    );
    const blob = { type: "blob", base64: Uint8Array.of(0, 17, 255).toBase64() };
    const {
      results: [inserted],
    } = await pipeline(url, [
      {
        type: "execute",
        stmt: {
          sql: "INSERT INTO things(data) VALUES (:v)",
          named_args: [{ name: "v", value: blob }],
        },
      },
    ]);
    expect(inserted).toMatchObject({
      type: "ok",
      response: { result: { affected_row_count: 1, last_insert_rowid: "1" } },
    });
    const {
      results: [selected],
    } = await pipeline(url, [
      {
        type: "execute",
        stmt: {
          sql: "SELECT data FROM things WHERE id=?",
          args: [
            {
              type: "integer",
              value: inserted.response.result.last_insert_rowid,
            },
          ],
        },
      },
    ]);
    expect(selected.response.result.rows).toEqual([[blob]]);

    let { baton } = await execute(url, "BEGIN IMMEDIATE");
    ({ baton } = await execute(
      url,
      "INSERT INTO notes VALUES ('rolled back')",
      {
        baton,
      },
    ));
    expect(await notes(url)).toEqual(["initial note"]);
    await execute(url, "ROLLBACK", { baton });

    const batch = async (sql: [string, string]) => {
      const {
        results: [entry],
      } = await pipeline(url, [
        {
          type: "batch",
          batch: {
            steps: [
              { stmt: { sql: "BEGIN IMMEDIATE" } },
              ...sql.map((sql, step) => ({
                condition: { type: "ok", step },
                stmt: { sql },
              })),
              { condition: { type: "ok", step: 2 }, stmt: { sql: "COMMIT" } },
              {
                condition: { type: "error", step: 2 },
                stmt: { sql: "ROLLBACK" },
              },
            ],
          },
        },
      ]);
      expect(entry.type).toBe("ok");
      return entry.response.result.step_errors;
    };
    expect(
      await batch([
        "INSERT INTO notes VALUES ('first')",
        "INSERT INTO notes VALUES ('second')",
      ]),
    ).toEqual([null, null, null, null, null]);
    const errors = await batch([
      "INSERT INTO notes VALUES ('oops')",
      "INSERT INTO absent VALUES (1)",
    ]);
    expect(errors[2].message).toContain("absent");
    expect(errors[4]).toBeNull();
    await execute(url, "INSERT INTO notes VALUES ('after rollback')");
    await stop();

    expect((await readdir(index)).length).toBe(1);
    const restarted = await start([]);
    expect(await notes(restarted.url)).toEqual([
      "initial note",
      "first",
      "second",
      "after rollback",
    ]);

    expect((await localPublications(commits)).get(1)).toEqual(initial);
    await restarted.stop();
  }, 30000);
});

describe.serial("Filesystem object-store recovery", () => {
  test("a paged checkpoint and its changed ranges reopen after the writer is killed", async () => {
    const { root, start } = await workspace("paged-recovery");
    const dir = join(root, "objects");
    const flags = ["--data-dir", dir];
    const writer = await start(flags);
    await statements(
      writer.url,
      "BEGIN IMMEDIATE",
      "CREATE TABLE padding (body BLOB)",
      "INSERT INTO padding VALUES (zeroblob(1048576))",
      "CREATE TABLE counter (value INTEGER)",
      "INSERT INTO counter VALUES (0)",
      "COMMIT",
    );
    await execute(writer.url, "UPDATE counter SET value = 1");

    const published = await localPublications(join(dir, "notes", "commits"));
    const first = decodeCommit(published.get(1)!);
    const second = decodeCommit(published.get(2)!);
    expect(first.sha256).toBeInstanceOf(Uint8Array);
    expect(first.sha256).toHaveLength(32);
    expect(first.checkpoint!.index!.inline_hashes).toBeInstanceOf(Uint8Array);
    expect(first.checkpoint!.index!.mac).toHaveLength(32);
    expect(first.checkpoint!.index!.len).toBeGreaterThan(1_048_576);
    expect(second.patch).toMatchObject({
      parent: first.receipt,
    });
    expect(second.patch!.indices.length).toBeGreaterThan(0);
    expect(second.patch!.indices.length * 4_096).toBeLessThan(65_536);
    await writer.stop("SIGKILL");

    const replacement = await start(flags);
    const { result } = await execute(
      replacement.url,
      "SELECT value FROM counter",
    );
    expect(result.rows).toEqual([[{ type: "integer", value: "1" }]]);
    const row = (
      await execute(
        replacement.url,
        "SELECT length(body) AS bytes, hex(substr(body, -1)) AS tail FROM padding",
      )
    ).result.rows[0];
    expect(row).toEqual([
      { type: "integer", value: "1048576" },
      { type: "text", value: "00" },
    ]);
    await replacement.stop();
  }, 30000);

  test("cleanup previews and removes only the payload of a losing publication", async () => {
    const { root, start } = await workspace("cleanup", null);
    const dir = join(root, "objects");
    const flags = ["--data-dir", dir];
    const first = await start(flags);
    const second = await start(flags);
    await execute(first.url, "CREATE TABLE notes (body TEXT, padding BLOB)");
    let { baton: winner } = await execute(first.url, "BEGIN IMMEDIATE");
    let { baton: loser } = await execute(second.url, "BEGIN IMMEDIATE");
    // External payloads are uploaded before the two commits compete for their slot.
    ({ baton: winner } = await execute(
      first.url,
      "INSERT INTO notes VALUES ('winner', zeroblob(131072))",
      { baton: winner },
    ));
    ({ baton: loser } = await execute(
      second.url,
      "INSERT INTO notes VALUES ('loser', zeroblob(131072))",
      { baton: loser },
    ));
    await execute(first.url, "COMMIT", { baton: winner });
    await expect(
      execute(second.url, "COMMIT", { baton: loser }),
    ).rejects.toThrow(/SQLITE_BUSY|committed revision/);
    await first.stop();
    await second.stop();

    const payloads = () => readdir(join(dir, "images"));
    const snapshot = join(dir, "commits", "00000000000000000001.log");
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
    expect(await notes(replacement.url)).toEqual(["winner"]);
    await replacement.stop();
  }, 30000);
});
