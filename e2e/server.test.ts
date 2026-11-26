import { describe, expect, onTestFinished, test } from "bun:test";
import { cp, mkdtemp, readdir, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createClient } from "@libsql/client";
import { connect } from "@tursodatabase/serverless";

const fixture = join(import.meta.dir, "../limebase/tests/fixtures/format-1");
const binary = join(import.meta.dir, "../target/debug/limebase");
const key = new Uint8Array(32).fill(0x42);
const authToken = "local-integration-test";

async function workspace(name: string) {
  const root = await mkdtemp(join(tmpdir(), `limebase-${name}-`));
  const cleanup: (() => Promise<void>)[] = [];
  onTestFinished(async () => {
    await Promise.all(cleanup.map((stop) => stop()));
    await rm(root, { recursive: true, force: true });
  });

  async function start(
    flags: string[],
    {
      legacy = false,
      replicationToken,
    }: { legacy?: boolean; replicationToken?: string } = {},
  ) {
    const child = Bun.spawn(
      [binary, "serve", "--listen", "127.0.0.1:0", "--prefix", "notes", ...flags],
      {
        cwd: root,
        env: {
          ...Bun.env,
          LIMEBASE_REPLICATION_TOKEN: replicationToken,
          LIMEBASE_AUTH_TOKEN: legacy ? undefined : authToken,
          LIMEBASE_ENCRYPTION_KEY: legacy ? undefined : key.toBase64(),
          CLIONEDB_AUTH_TOKEN: legacy ? authToken : "old-token",
          CLIONEDB_ENCRYPTION_KEY: legacy ? key.toHex() : "old-key",
        },
        stdin: "ignore",
        stdout: "ignore",
        stderr: "pipe",
      },
    );
    const stop = async (signal: NodeJS.Signals = "SIGTERM") => {
      if (child.exitCode === null && child.signalCode === null) child.kill(signal);
      await child.exited;
    };
    cleanup.push(() => stop("SIGKILL"));

    const ready = Promise.withResolvers<string>();
    async function readStderr() {
      let listening = false;
      let startupLog = "";
      for await (const chunk of child.stderr.pipeThrough(new TextDecoderStream())) {
        // Keep consuming stderr after startup so later server logs cannot block it.
        if (listening) continue;
        startupLog = (startupLog + chunk).slice(-8192);
        const url = startupLog.match(
          /^Serving limebase on (http:\/\/127\.0\.0\.1:\d+)\r?\n/m,
        )?.[1];
        if (url) {
          listening = true;
          ready.resolve(url);
        }
      }
      if (!listening) {
        const status = child.signalCode ?? (await child.exited);
        ready.reject(
          new Error(`Limebase exited before listening (${status})\n${startupLog.trim()}`),
        );
      }
    }
    void readStderr().catch(ready.reject);
    return { url: await ready.promise, stop };
  }

  return { root, start };
}

describe.serial("Hrana over HTTP", () => {
  test("real SDKs can read v0, commit, roll back and recover after restart", async () => {
    const { root, start } = await workspace("sdk");
    const dir = join(root, "clionedb-data");
    const index = join(root, "checkpoint-index");
    await cp(fixture, dir, { recursive: true });
    const { url, stop } = await start([
      "--data-dir",
      dir,
      "--incremental",
      "--checkpoint-index",
      index,
    ]);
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
    expect(
      (await client.execute("SELECT body FROM notes")).rows[0].body,
    ).toBe("written by v0");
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
        [
          "INSERT INTO notes VALUES ('oops')",
          "INSERT INTO absent VALUES (1)",
        ],
        "write",
      ),
    ).rejects.toThrow();
    await turso.run("INSERT INTO notes VALUES (?)", "from Turso SDK");
    client.close();
    await turso.close();
    expect(
      (await readdir(join(dir, "notes", "wal"))).length > 0,
    ).toBeTruthy();
    await stop();

    expect((await readdir(index)).length).toBe(1);
    const restarted = await start(["--checkpoint-index", index], {
      legacy: true,
    });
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

  test("malformed Hrana requests preserve the active transaction", async () => {
    const { start } = await workspace("hrana");
    const { url, stop } = await start([]);
    const stmt = (sql: string) => ({ sql });
    const execute = (sql: string) => ({ type: "execute", stmt: stmt(sql) });
    const post = (path: string, body: unknown) =>
      fetch(url + path, {
        method: "POST",
        headers: {
          authorization: "Bearer " + authToken,
          "content-type": "application/json",
        },
        body: JSON.stringify(body),
      });
    const pipeline = (baton: string | null, requests: unknown[]) =>
      post("/v3/pipeline", { baton, requests });
    const begin = await pipeline(null, [
      execute("CREATE TABLE notes(body TEXT)"),
      execute("BEGIN"),
      execute("INSERT INTO notes VALUES ('kept')"),
    ]);
    const { baton, results } = await begin.json();
    expect(baton).toBeTruthy();
    expect(results.map((result: { type: string }) => result.type)).toEqual([
      "ok",
      "ok",
      "ok",
    ]);

    const misplacedClose = await pipeline(baton, [
      { type: "close" },
      execute("ROLLBACK"),
    ]);
    expect(misplacedClose.status).toBe(400);

    const batch = {
      steps: [
        { stmt: stmt("INSERT INTO notes VALUES ('discarded')") },
        {
          condition: { type: "not", cond: { type: "ok", step: 1 } },
          stmt: stmt("SELECT 1"),
        },
      ],
    };
    const cursor = await post("/v3/cursor", { baton, batch });
    expect(cursor.status).toBe(400);

    const badBatch = await pipeline(baton, [{ type: "batch", batch }]);
    expect(badBatch.status).toBe(200);
    const retry = await badBatch.json();
    expect(retry.results[0].type).toBe("error");
    const commit = await pipeline(retry.baton, [
      execute("COMMIT"),
      execute("SELECT body FROM notes"),
    ]);
    expect(commit.status).toBe(200);
    const finished = await commit.json();
    expect(
      finished.results.map((result: { type: string }) => result.type),
    ).toEqual(["ok", "ok"]);
    expect(finished.results[1].response.result.rows).toEqual([
      [{ type: "text", value: "kept" }],
    ]);
    await stop();
  }, 30000);
});

describe.serial("Primary and replica recovery", () => {
  test("a replica follows committed changes, reads offline and resumes after restart", async () => {
    const { root, start } = await workspace("replication");
    const primaryDir = join(root, "primary");
    const replicaDir = join(root, "replica");
    const token = "replication-integration-test";
    const primary = await start(["--data-dir", primaryDir, "--incremental"], {
      replicationToken: token,
    });
    const primaryClient = createClient({ url: primary.url, authToken });
    const startReplica = async (url: string) =>
      start(["--data-dir", replicaDir, "--replica-of", url], {
        replicationToken: token,
      });

    await primaryClient.execute("CREATE TABLE notes(body TEXT)");
    await primaryClient.execute("INSERT INTO notes VALUES ('first')");
    const wrongAuth = await fetch(primary.url + "/replication/v1/next", {
      method: "POST",
      headers: {
        authorization: "Bearer " + authToken,
        "content-type": "application/json",
      },
      body: "null",
    });
    expect(wrongAuth.status).toBe(401);

    async function waitForRows(
      client: ReturnType<typeof createClient>,
      count: number,
    ) {
      for (let i = 0; i < 100; i++) {
        try {
          const result = await client.execute(
            "SELECT count(*) AS n FROM notes",
          );
          if (Number(result.rows[0].n) === count) return;
        } catch (err) {
          if (!/no such table|does not exist/i.test(String(err))) throw err;
        }
        await Bun.sleep(100);
      }
      throw new Error("replica did not catch up");
    }

    const replica = await startReplica(primary.url);
    const reader = createClient({ url: replica.url, authToken });
    await waitForRows(reader, 1);
    await expect(
      reader.execute("INSERT INTO notes VALUES ('local')"),
    ).rejects.toThrow(/SQLITE_READONLY|read replica/);
    const snapshot = await reader.transaction("read");
    expect(
      Number(
        (await snapshot.execute("SELECT count(*) AS n FROM notes")).rows[0].n,
      ),
    ).toBe(1);
    await primaryClient.execute("INSERT INTO notes VALUES ('second')");
    await waitForRows(reader, 2);
    expect(
      Number(
        (await snapshot.execute("SELECT count(*) AS n FROM notes")).rows[0].n,
      ),
    ).toBe(1);
    await snapshot.commit();
    reader.close();
    await replica.stop();
    await primaryClient.execute("INSERT INTO notes VALUES ('third')");
    const resumed = await startReplica(primary.url);
    const resumedReader = createClient({ url: resumed.url, authToken });
    await waitForRows(resumedReader, 3);
    primaryClient.close();
    await primary.stop();
    expect(
      (
        await resumedReader.execute("SELECT body FROM notes ORDER BY rowid")
      ).rows.map((r) => r.body),
    ).toEqual(["first", "second", "third"]);
    resumedReader.close();
    await resumed.stop();

    // Replace every serving process. Only the authoritative objects and key survive.
    const retainedSlot = join("notes", "commits", "00000000000000000004");
    const receipt = (await Bun.file(join(primaryDir, retainedSlot)).json())
      .receipt;
    await rm(replicaDir, { recursive: true });
    const replacement = await start(["--data-dir", primaryDir], {
      replicationToken: token,
    });
    const rebuilt = await startReplica(replacement.url);
    const rebuiltReader = createClient({ url: rebuilt.url, authToken });
    await waitForRows(rebuiltReader, 3);
    expect(
      (
        await rebuiltReader.execute("SELECT body FROM notes ORDER BY rowid")
      ).rows.map((r) => r.body),
    ).toEqual(["first", "second", "third"]);
    expect(
      (await Bun.file(join(replicaDir, retainedSlot)).json()).receipt,
    ).toEqual(receipt);
    rebuiltReader.close();
    await rebuilt.stop();
    await replacement.stop();
  }, 45000);

  test("handoff drains an interactive transaction and a crashed successor can be replaced", async () => {
    const { root: dir, start } = await workspace("ownership");
    const args = ["--data-dir", dir];
    const epoch = async () => {
      const result = await Bun.$`${binary} epoch --prefix notes ${args}`
        .env({ ...Bun.env, LIMEBASE_ENCRYPTION_KEY: key.toHex() })
        .text();
      return result.trim();
    };
    expect(await epoch()).toBe("unowned");
    const owner = await start([
      ...args,
      "--promote-from",
      "unowned",
      "--handoff-on-shutdown",
    ]);
    const original = await epoch();
    const client = createClient({ url: owner.url, authToken });
    await client.execute("CREATE TABLE notes(id INTEGER PRIMARY KEY)");
    const tx = await client.transaction("write");
    await tx.execute("INSERT INTO notes VALUES(1)");
    const draining = owner.stop();
    await tx.commit();
    client.close();
    await draining;
    const successorEpoch = await epoch();
    expect(successorEpoch).not.toBe(original);
    const successor = await start([
      ...args,
      "--primary-epoch",
      successorEpoch,
    ]);
    const writer = createClient({ url: successor.url, authToken });
    await writer.execute("INSERT INTO notes VALUES(2)");
    writer.close();
    await successor.stop("SIGKILL");
    const replacement = await start([
      ...args,
      "--promote-from",
      await epoch(),
    ]);
    expect(await epoch()).not.toBe(successorEpoch);
    const recovered = createClient({ url: replacement.url, authToken });
    expect(
      (await recovered.execute("SELECT id FROM notes ORDER BY id")).rows.map(
        (r) => r.id,
      ),
    ).toEqual([1, 2]);
    recovered.close();
    await replacement.stop();
  }, 30000);
});
