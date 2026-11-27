import { describe, expect, onTestFinished, test } from "bun:test";
import { cp, readdir, rm } from "node:fs/promises";
import { join } from "node:path";
import { createClient } from "@libsql/client";
import { connect } from "@tursodatabase/serverless";
import { authToken, binary, key, workspace } from "./fixtures";

const fixture = join(import.meta.dir, "../limebase/tests/fixtures/format-1");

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
    const divergent = await fetch(primary.url + "/replication/v1/next", {
      method: "POST",
      headers: {
        authorization: `Bearer ${token}`,
        "content-type": "application/json",
      },
      body: JSON.stringify({ revision: 1, id: crypto.randomUUID() }),
    });
    expect(divergent.status).toBe(409);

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
    const mountedPrimary = Bun.serve({
      hostname: "127.0.0.1",
      port: 0,
      fetch(request) {
        if (new URL(request.url).pathname !== "/apps/db/replication/v1/next") {
          return new Response(null, { status: 404 });
        }
        return fetch(
          new Request(primary.url + "/replication/v1/next", request),
        );
      },
    });
    onTestFinished(() => mountedPrimary.stop(true));
    const resumed = await startReplica(mountedPrimary.url.origin + "/apps/db");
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
    await expect(start([...args, "--primary-epoch", original])).rejects.toThrow(
      /primary epoch is no longer current/,
    );
    const successor = await start([...args, "--primary-epoch", successorEpoch]);
    const writer = createClient({ url: successor.url, authToken });
    await writer.execute("INSERT INTO notes VALUES(2)");
    writer.close();
    await successor.stop("SIGKILL");
    const replacement = await start([...args, "--promote-from", await epoch()]);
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

describe.serial("Filesystem object-store recovery", () => {
  test("a paged checkpoint and its WAL reopen after the writer is killed", async () => {
    const { root, start } = await workspace("paged-recovery");
    const dir = join(root, "objects");
    const flags = ["--data-dir", dir, "--paged-checkpoints"];
    const writer = await start([...flags, "--incremental"]);
    const client = createClient({ url: writer.url, authToken });
    const seed = await client.transaction("write");
    await seed.execute("CREATE TABLE padding (body BLOB)");
    await seed.execute("INSERT INTO padding VALUES (zeroblob(1048576))");
    await seed.execute("CREATE TABLE counter (value INTEGER)");
    await seed.execute("INSERT INTO counter VALUES (0)");
    await seed.commit();
    await client.execute("UPDATE counter SET value = 1");
    client.close();

    const first = await Bun.file(
      join(dir, "notes", "commits", "00000000000000000001"),
    ).json();
    const second = await Bun.file(
      join(dir, "notes", "commits", "00000000000000000002"),
    ).json();
    expect(first.ranges_v1.len).toBeGreaterThan(1_048_576);
    expect(second.payload).toMatchObject({
      kind: "wal",
      parent: first.receipt,
    });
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
    const { root, start } = await workspace("cleanup");
    const dir = join(root, "objects");
    const flags = ["--data-dir", dir, "--track-uploads"];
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

    const images = join(dir, "notes", "images");
    const snapshot = join(dir, "notes", "commits", "00000000000000000002");
    const published = await Bun.file(snapshot).text();
    expect(await readdir(images)).toHaveLength(3);
    const cleanup = (args: string[] = []) =>
      Bun.$`${binary} cleanup --data-dir ${dir} --prefix notes ${args}`
        .env({ ...Bun.env, LIMEBASE_ENCRYPTION_KEY: key.toHex() })
        .text();
    expect((await cleanup()).trim()).toBe(
      "published=2 unreachable=1 unresolved=0 applied=false",
    );
    expect(await readdir(images)).toHaveLength(3);
    expect((await cleanup(["--apply"])).trim()).toBe(
      "published=2 unreachable=1 unresolved=0 applied=true",
    );
    expect(await readdir(images)).toHaveLength(2);
    expect(await Bun.file(snapshot).text()).toBe(published);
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
