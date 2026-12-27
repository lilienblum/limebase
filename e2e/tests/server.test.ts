import { describe, expect, test } from "bun:test";
import { mkdir, symlink } from "node:fs/promises";
import { join } from "node:path";
import { execute, nodeAddresses } from "../helpers/cluster-scenarios";
import {
  authToken,
  binary,
  encryptionKey,
  eventually,
  workspace,
  buildTestServer,
} from "../helpers/fixtures";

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

describe("Server configuration", () => {
  test("the default command serves and exposes only deployment settings", async () => {
    const help = await Bun.$`${binary} --help`.text();
    for (const flag of [
      "--database",
      "--listen",
      "--read-replica",
      "--voter",
      "--address",
      "--join",
      "--init-voter",
      "--voter-route",
      "--cluster-id",
      "--preferred-leader",
      "--storage-prefix",
      "--bucket",
      "--archive-dir",
      "--dir",
    ]) {
      expect(help).toContain(flag);
    }
    for (const retired of [
      "--node-id",
      "--primary-url",
      "--peer-http1",
      "--preferred-primary",
      "--pitr",
      "--data-dir",
      "--url",
      "--replica",
      "--peers",
      "--node-url",
      "--writer-url",
      "--cluster-local-dir",
      "--object-storage",
      "--s3",
      "--prefix",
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

  test("recurring SELECTs share the server cache budget across databases", async () => {
    const { start } = await workspace("statement-cache", null);
    const limit = 256 * 1024;
    const { origin, url } = await start([
      "--statement-cache-bytes",
      String(limit),
    ]);
    const endpoint = origin + "/v1/statement-cache";
    expect((await fetch(endpoint)).status).toBe(401);
    const stats = async () => {
      const response = await fetch(endpoint, {
        headers: { authorization: `Bearer ${authToken}` },
      });
      expect(response.status).toBe(200);
      return response.json();
    };

    // The old admission window could never warm a rotation of 17 queries.
    const rotate = async () => {
      for (let i = 0; i < 32; i++) {
        const { result } = await execute(url, `SELECT ${i} AS item`);
        expect(result.rows[0][0].value).toBe(String(i));
      }
    };
    await rotate();
    await rotate();
    const warm = await stats();
    expect(warm.retained_bytes).toBeGreaterThan(0);
    expect(warm.compile_nanos).toBeGreaterThan(0);
    await rotate();
    const hot = await stats();
    expect(hot.misses).toBe(warm.misses);
    expect(hot.hits - warm.hits).toBeGreaterThanOrEqual(32);

    const reports = origin + "/sql/reports";
    const cols = Array.from({ length: 64 }, (_, i) => `1 AS col_${i}`).join(
      ",",
    );
    for (let i = 0; i < 12; i++) {
      const sql = `SELECT ${cols}, ${i}`;
      await execute(reports, sql);
      await execute(reports, sql);
    }
    const full = await stats();
    expect(full.max_bytes).toBe(limit);
    expect(full.retained_bytes).toBeLessThanOrEqual(limit);
    expect(full.evictions).toBeGreaterThan(0);
  });

  test("zero statement budget compiles reads without retaining programs", async () => {
    const { start } = await workspace("no-statement-cache", null);
    const { origin, url } = await start(["--statement-cache-bytes", "0"]);
    for (let i = 0; i < 3; i++) await execute(url, "SELECT 42");
    const response = await fetch(origin + "/v1/statement-cache", {
      headers: { authorization: `Bearer ${authToken}` },
    });
    const stats = await response.json();
    expect(stats).toMatchObject({ max_bytes: 0, retained_bytes: 0, hits: 0 });
    expect(stats.misses).toBeGreaterThanOrEqual(3);
  });

  test("standalone SQL requires an archive for archive options", async () => {
    const { root, start } = await workspace("standalone-disk", null);
    const dir = join(root, "retained");
    await expect(
      start(["--dir", dir, "--storage-prefix", "first"]),
    ).rejects.toThrow("require --archive-dir or --bucket");
    const first = await start(["--dir", dir]);
    await execute(first.url, "CREATE TABLE notes(body TEXT)");
    await execute(first.url, "INSERT INTO notes VALUES ('retained')");
    await first.stop();

    const replacement = await start(["--dir", dir]);
    expect(await notes(replacement.url)).toEqual(["retained"]);
    await replacement.stop();
    expect(
      await Bun.file(join(dir, "sql", "main", "data", "main.db")).exists(),
    ).toBe(true);
  });

  test("a symlinked voter directory cannot alias its prefixed archive", async () => {
    const { root, start } = await workspace("storage-overlap", "tenant");
    const disk = join(root, "primary");
    const archive = join(root, "archive");

    const archivedSql = join(archive, "tenant", "sql");
    await mkdir(archivedSql, { recursive: true });
    await symlink(archivedSql, disk, "dir");
    await expect(
      start(["--dir", disk, "--archive-dir", archive]),
    ).rejects.toThrow("node directory overlaps shared storage");
  });

  test("multiple listeners serve the same database", async () => {
    const { start } = await workspace("multiple-listeners");
    const [first, second] = nodeAddresses(2, "main");
    await start(["--listen", new URL(second).host], {
      listen: new URL(first).host,
    });
    await execute(first, "CREATE TABLE notes AS SELECT 'shared' AS body");
    expect(await notes(second)).toEqual(["shared"]);
  });

  test("CLI requires a 32-byte key in standard padded Base64", async () => {
    const { root } = await workspace("encryption-key");
    const check = (value: string) =>
      Bun.$`${binary} cleanup --archive-dir ${root}`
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

  test("server rejects a hex-encoded auth token", async () => {
    const { root } = await workspace("auth-token-format");
    const result = await Bun.$`${binary} --listen 127.0.0.1:0 --dir ${root}`
      .env({
        ...Bun.env,
        LIMEBASE_AUTH_TOKEN: new Uint8Array(32).fill(0xfb).toHex(),
        LIMEBASE_ENCRYPTION_KEY: encryptionKey,
      })
      .quiet()
      .nothrow();
    expect(result.exitCode).not.toBe(0);
    expect(result.stderr.toString()).toContain(
      "LIMEBASE_AUTH_TOKEN must encode 32 bytes in standard padded Base64",
    );
  });

  test("object storage is opt-in and takes its settings from the environment", async () => {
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
    const query = ["query", "--bucket", "SELECT 1"];
    const missing = await run(query);
    expect(missing.exitCode).toBe(1);
    expect(missing.stderr.toString()).toContain(
      "set LIMEBASE_STORAGE_BUCKET to the object storage bucket name",
    );
    const recover = ["recover", "--dir", join(root, "recovered")];
    const noBucket = await run(recover);
    expect(noBucket.exitCode).toBe(1);
    expect(noBucket.stderr.toString()).toContain("set LIMEBASE_STORAGE_BUCKET");
    for (const flags of [["--bucket"], ["--offline"]]) {
      expect((await run([...recover, ...flags])).exitCode).toBe(2);
    }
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
      expect(invalid.stderr.toString()).toContain(
        "expected an HTTP(S) endpoint",
      );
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
      [...query, "--dir", root],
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
    expect(
      await Bun.file(
        join(root, "limebase-data", "sql", "main", "data", "main.db"),
      ).exists(),
    ).toBe(true);
  });
});

describe.serial("SQL over HTTP", () => {
  test("standalone replica pipelines and cursors enforce minimum revisions", async () => {
    for (const restricted of [false, true]) {
      const { start } = await workspace("standalone-minimum");
      const server = await start(restricted ? ["--database", "main"] : []);
      const url = server.url;
      const replica = "-replica";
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
          (await request(replica + endpoint, second.revision!, open.baton))
            .status,
        ).toBe(409);
        expect(
          (
            await request(
              replica + endpoint,
              String(Number(second.revision) + 1),
            )
          ).status,
        ).toBe(503);
        expect((await request(replica + endpoint, "bad")).status).toBe(400);
        expect((await request(endpoint, first.revision!)).status).toBe(400);
      }
      const pinned = await execute(url, read, {
        read: "replica",
        minimum: first.revision!,
        baton: open.baton,
      });
      expect(pinned.result.rows[0][0].value).toBe("1");
      await execute(url, "COMMIT", { read: "replica", baton: pinned.baton });
      const fresh = await request(replica + "/v1/cursor", second.revision!);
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
    const single = await start([]);
    await execute(
      single.url,
      "CREATE TABLE notes AS SELECT 'original' AS body",
    );
    await single.stop();

    const names = ["--database", "main", "--database", "reports"];
    const server = await start(names);
    const main = server.url;
    const reports = server.origin + "/sql/reports";
    let { baton } = await execute(main, "BEGIN IMMEDIATE");
    ({ baton } = await execute(main, "INSERT INTO notes VALUES ('rollback')", {
      baton,
    }));
    await execute(reports, "CREATE TABLE notes AS SELECT 'report' AS body");
    await execute(main, "ROLLBACK", { baton });
    expect(await notes(main)).toEqual(["original"]);
    expect(await notes(reports)).toEqual(["report"]);
    expect(
      await Bun.file(
        join(root, "limebase-data", "sql", "reports", "data", "main.db"),
      ).exists(),
    ).toBe(true);
    for (const path of [
      "/v1/pipeline",
      "/sql/missing/v1/pipeline",
      "/main/v1/pipeline",
      "/main-replica/v1/pipeline",
      "/sql/main/replica/v1/pipeline",
    ]) {
      expect(
        (await fetch(server.origin + path, { method: "POST" })).status,
      ).toBe(404);
    }

    await server.stop();
    const subset = await start(["--database", "reports"]);
    expect(await notes(subset.origin + "/sql/reports")).toEqual(["report"]);
    expect(
      (
        await fetch(subset.url + "/v1/pipeline", {
          method: "POST",
        })
      ).status,
    ).toBe(404);
    await subset.stop();
    const reopened = await start([]);
    expect(await notes(reopened.url)).toEqual(["original"]);
    for (const flags of [
      ["--database", "main", "--database", "main"],
      ["--database", "../main"],
    ]) {
      await expect(start(flags)).rejects.toThrow(/name|invalid value/i);
    }
  }, 30_000);

  test("named SQL uses the deployment prefix only in its archive", async () => {
    const { root, start } = await workspace("named-prefix", null);
    const dir = join(root, "primary");
    const archive = join(root, "archive");
    const server = await start([
      "--dir",
      dir,
      "--archive-dir",
      archive,
      "--database",
      "notes",
      "--storage-prefix",
      "databases",
    ]);
    const url = server.origin + "/sql/notes";
    await execute(url, "CREATE TABLE notes AS SELECT 'archived' AS body");
    expect(await notes(url)).toEqual(["archived"]);
    expect(await Bun.file(join(dir, "raft.sqlite")).exists()).toBe(true);
    const confirmation = join(
      archive,
      "databases",
      "sql",
      "notes",
      "archive",
      "v1",
      "through",
      "00000000000000000001",
    );
    await eventually(async () =>
      expect(await Bun.file(confirmation).exists()).toBe(true),
    );
  }, 30_000);

  test("v1 can commit, roll back, and recover after restart", async () => {
    const { root, start } = await workspace("http-recovery");
    const dir = join(root, "limebase-data");
    const { url, stop } = await start([]);
    for (const path of [
      "/v1/pipeline",
      "/v1/cursor",
      "/v2/pipeline",
      "/v3/pipeline",
      "/v3/cursor",
    ]) {
      for (const authorization of ["", "Bearer incorrect"]) {
        const response = await fetch(url + path, {
          method: "POST",
          headers: { authorization },
          body: "invalid",
        });
        expect(response.status).toBe(401);
      }
    }
    const unsupported = await fetch(url + "/v2/cursor", {
      method: "POST",
      headers: { authorization: `Bearer ${authToken}` },
    });
    expect(unsupported.status).toBe(404);
    await statements(
      url,
      "BEGIN IMMEDIATE",
      "CREATE TABLE notes (body TEXT)",
      "INSERT INTO notes VALUES ('initial note')",
      "COMMIT",
    );
    expect(await notes(url)).toEqual(["initial note"]);
    expect(
      await Bun.file(join(dir, "sql", "main", "data", "main.db-log")).exists(),
    ).toBe(true);

    await statements(
      url,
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

    const restarted = await start([]);
    expect(await notes(restarted.url)).toEqual([
      "initial note",
      "first",
      "second",
      "after rollback",
    ]);

    await restarted.stop();
  }, 30000);
});

describe.serial("Standalone database recovery", () => {
  test("a native database and its durable log reopen after the writer is killed", async () => {
    const { root, start } = await workspace("paged-recovery");
    const dir = join(root, "objects");
    const flags = ["--dir", dir];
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

    const data = join(dir, "sql", "main", "data");
    expect(await Bun.file(join(data, "main.db-log")).size).toBeGreaterThan(0);
    expect(await Bun.file(join(data, "main.db")).exists()).toBe(true);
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

  test("one archived voter resumes exports after restart without any tenant requests", async () => {
    const room = await workspace("native-local-archive", null);
    const disk = join(room.root, "primary");
    const archive = join(room.root, "archive");
    const name = "quiet-tenant";
    const standalone = await room.start([
      "--dir",
      disk,
      "--archive-dir",
      archive,
    ]);
    await execute(
      standalone.origin + "/sql/" + name,
      "CREATE TABLE ledger AS SELECT 175 AS cents",
    );
    await standalone.stop("SIGKILL");

    const writer = await room.start(["--dir", disk, "--archive-dir", archive]);
    // Observe storage directly. Touching the tenant API could mount the database.
    // Confirmation 1 is the empty seed. The next point includes the DDL.
    const committed = join(
      archive,
      "sql",
      name,
      "archive",
      "v1",
      "through",
      "00000000000000000002",
    );
    await eventually(async () =>
      expect(await Bun.file(committed).exists()).toBe(true),
    );
    await writer.stop("SIGKILL");
    const recovered = join(room.root, "restored");
    const env = { ...Bun.env, LIMEBASE_ENCRYPTION_KEY: encryptionKey };
    await Bun.$`${binary} recover --archive-dir ${archive} --database ${name} --dir ${recovered}`
      .env(env)
      .quiet();
    const output =
      await Bun.$`${binary} query --dir ${recovered} --database ${name} "SELECT cents FROM ledger"`
        .env(env)
        .json();
    expect(output.rows).toEqual([[175]]);
  });

  test("a second process cannot become writer of the same native disk", async () => {
    const { root, start } = await workspace("exclusive-writer", null);
    const flags = ["--dir", join(root, "data"), "--database", "main"];
    const writer = await start(flags);
    await execute(
      writer.url,
      "CREATE TABLE notes AS SELECT 'survives' AS body",
    );
    await expect(start(flags)).rejects.toThrow();
    expect(await notes(writer.url)).toEqual(["survives"]);
    await writer.stop("SIGKILL");
    const replacement = await start(flags);
    expect(await notes(replacement.url)).toEqual(["survives"]);
  });
});
