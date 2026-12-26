import { expect, test } from "bun:test";
import { createClient } from "@libsql/client";
import { join } from "node:path";
import { readdir, stat } from "node:fs/promises";
import { createStorage } from "unstorage";
import httpDriver from "unstorage/drivers/http";
import { withArchive } from "../helpers/archive-fixture";
import { kvRevisions } from "../helpers/cluster-scenarios";
import {
  authToken,
  binary,
  buildTestServer,
  encryptionKey,
  eventually,
  workspace,
} from "../helpers/fixtures";

buildTestServer();

const headers = { authorization: "Bearer " + authToken };

function storage(url: string) {
  return createStorage({ driver: httpDriver({ base: url, headers }) });
}

async function recover(
  dir: string,
  name: string,
  flags: string[],
  env = Bun.env,
) {
  await Bun.$`${binary} recover --kv ${name} --dir ${dir} ${flags}`
    .env({ ...env, LIMEBASE_ENCRYPTION_KEY: encryptionKey })
    .quiet();
}

async function waitForBackup(origin: string, name: string) {
  const applied_revision = await eventually(async () => {
    const status = await kvRevisions(origin, name);
    expect(status.applied_revision).toBeGreaterThan(0);
    return status.applied_revision;
  });
  await eventually(async () => {
    const { archived_revision } = await kvRevisions(origin, name);
    expect(archived_revision).toBeGreaterThanOrEqual(applied_revision);
  }, 60_000);
  return applied_revision;
}

test("pooled KV reads reuse the lookup program across keys", async () => {
  const { start } = await workspace("kv-cache", null);
  const { origin } = await start([]);
  const kv = storage(origin + "/kv/sessions/");
  const stats = async () =>
    (await fetch(origin + "/v1/statement-cache", { headers })).json();
  await kv.setItem("a", "first");
  await kv.setItem("b", "second");
  expect(await kv.getItem("a")).toBe("first");
  expect(await kv.getItem("a")).toBe("first");
  const warm = await stats();
  expect(await kv.getItem("b")).toBe("second");
  const hot = await stats();
  // BEGIN, snapshot pin, the KV lookup and ROLLBACK.
  expect(hot.hits - warm.hits).toBeGreaterThanOrEqual(4);
  expect(hot.misses).toBe(warm.misses);
});

test("stock HTTP clients share KV items and isolate named stores from SQL", async () => {
  const { start, root } = await workspace("kv");
  const flags = ["--dir", join(root, "disk")];
  let primary = await start(flags);
  for (const [path, method] of [
    ["/kv/unmounted-replica/item", "PUT"],
    ["/kv/unmounted/:", "DELETE"],
  ]) {
    expect((await fetch(primary.origin + path, { method })).status).toBe(401);
    expect(
      (await fetch(primary.origin + path, { method, headers })).status,
    ).toBe(405);
  }
  await expect(
    stat(join(root, "disk", "kv", "unmounted")),
  ).rejects.toMatchObject({ code: "ENOENT" });
  const client = (name = "sessions") =>
    storage(primary.origin + "/kv/" + name + "/");
  const kv = client();
  const value = { message: "日本語" };
  await Promise.all([
    kv.setItem("a", value),
    client().setItem("b", "plain text"),
  ]);
  expect(await Promise.all([kv.getItem("a"), kv.getItem("b")])).toEqual([
    value,
    "plain text",
  ]);
  expect(await client().getItem("a")).toEqual(value);
  expect(await client("other").getItem("a")).toBeNull();

  const sql = createClient({
    url: primary.origin + "/sql/sessions/",
    authToken,
  });
  try {
    await sql.execute("CREATE TABLE a AS SELECT 'sql' AS body");
    expect((await sql.execute("SELECT body FROM a")).rows[0].body).toBe("sql");
    expect(await kv.getItem("a")).toEqual(value);
  } finally {
    sql.close();
  }
  for (const path of [
    "/kv/disk/sessions/pipeline",
    "/kv/memory/sessions/pipeline",
    "/kv/sessions/pipeline",
    "/kv/sessions/v1/pipeline",
  ]) {
    expect([404, 405]).toContain(
      (
        await fetch(primary.origin + path, {
          method: "POST",
          headers,
          body: '[["SET","a","replaced"]]',
        })
      ).status,
    );
  }
  expect(await kv.getItem("a")).toEqual(value);
  for (const name of ["sessions", "sessions-replica"]) {
    for (const method of ["GET", "HEAD", "PUT", "DELETE"]) {
      expect(
        (await fetch(primary.origin + "/kv/" + name + "/a", { method })).status,
      ).toBe(401);
    }
  }
  // Control endpoints have their own namespace. Former protocol paths are valid item keys.
  for (const key of ["cluster:v1:status", "ready:local", "pipeline"]) {
    await kv.setItem(key, "item data");
    expect(await kv.getItem(key)).toBe("item data");
  }
  await kv.removeItem("a");
  await kv.removeItem("a");
  await primary.stop("SIGKILL");
  primary = await start(flags);
  expect(await client().getItem("a")).toBeNull();
  expect(await client().getItem("b")).toBe("plain text");
}, 60_000);

test("Unstorage HTTP round-trips raw and nested items, expiry and overwrite", async () => {
  const { start, root } = await workspace("kv-unstorage");
  const server = await start(["--dir", root, "--database", "sessions"]);
  const base = server.origin + "/kv/sessions/";
  for (const name of ["denied", "denied-replica"]) {
    expect(
      (
        await fetch(server.origin + "/kv/" + name + "/a", {
          method: "PUT",
          headers,
          body: "denied",
        })
      ).status,
    ).toBe(404);
  }
  const kv = storage(base);
  const key = "profiles:日本語 #100%";
  const url = base + "profiles/" + encodeURIComponent("日本語 #100%");
  const bytes = new Uint8Array([0, 13, 10, 34, 127, 192, 255]);
  await kv.setItemRaw(key, bytes);
  expect(new Uint8Array((await kv.getItemRaw<ArrayBuffer>(key))!)).toEqual(
    bytes,
  );
  const raw = await fetch(url, { headers });
  expect(raw.headers.get("cache-control")).toBe("no-store");
  expect(new Uint8Array(await raw.arrayBuffer())).toEqual(bytes);
  expect(await kv.hasItem(key)).toBe(true);
  const head = await fetch(url, { method: "HEAD", headers });
  expect(head.status).toBe(200);
  expect(head.headers.get("cache-control")).toBe("no-store");
  expect(head.headers.get("content-length")).toBe(String(bytes.length));
  expect((await head.arrayBuffer()).byteLength).toBe(0);
  await kv.removeItem(key);
  for (const method of ["GET", "HEAD"]) {
    const missing = await fetch(url, { method, headers });
    expect(missing.status).toBe(404);
    expect(missing.headers.get("cache-control")).toBe("no-store");
  }
  expect(await kv.hasItem(key)).toBe(false);

  const escaped = "literal%2Fslash";
  await kv.setItem(escaped, "one segment");
  expect(await kv.getItem("literal/slash")).toBeNull();
  expect(await kv.getItem(escaped)).toBe("one segment");
  await kv.setItem("keep", "old", { ttl: 1 });
  await kv.setItem("keep", "forever");
  await kv.setItem("short", { user: "alice" }, { ttl: 1 });
  expect(await kv.getItem("short")).toEqual({ user: "alice" });
  await eventually(async () => expect(await kv.hasItem("short")).toBe(false));
  expect(await kv.getItem("short")).toBeNull();
  expect(await kv.getItem("keep")).toBe("forever");

  for (const ttl of ["0", "-1", "1.25", "999999999999999999999999"]) {
    expect(
      (
        await fetch(base + "keep", {
          method: "PUT",
          headers: { ...headers, "x-ttl": ttl },
          body: "bad ttl",
        })
      ).status,
    ).toBe(400);
  }
  expect(await kv.getItem("keep")).toBe("forever");
  await kv.setItem("protected:subkey", "preserve");
  for (const prefix of ["", "protected"]) {
    await expect(kv.getKeys(prefix)).rejects.toThrow();
    const listUrl = base + (prefix ? prefix + "/" : "") + ":";
    expect((await fetch(listUrl, { method: "DELETE", headers })).status).toBe(
      405,
    );
  }
  await expect(kv.clear()).rejects.toThrow();
  expect(await kv.getItem("protected:subkey")).toBe("preserve");
});

test("a follower forwards Unstorage writes and serves read-only installed data after primary loss", async () => {
  const { start, root } = await workspace("kv-replica", null);
  const archive = ["--archive-dir", join(root, "archive")];
  const writer = await start(["--dir", join(root, "writer"), ...archive]);
  const follower = await start([
    "--dir",
    join(root, "follower"),
    ...archive,
    "--primary-url",
    writer.origin,
  ]);
  const writerUrl = writer.origin + "/kv/sessions";
  const primary = storage(writerUrl + "/");
  const forwarded = storage(follower.origin + "/kv/sessions/");
  const installed = storage(follower.origin + "/kv/sessions-replica/");
  // The KV store appears on demand after both servers have started.
  await primary.setItem("session", "seed");
  await eventually(async () =>
    expect(await installed.getItem("session")).toBe("seed"),
  );
  const forwardedGet = await fetch(follower.origin + "/kv/sessions/session", {
    headers,
  });
  expect(forwardedGet.headers.get("cache-control")).toBe("no-store");
  expect(await forwardedGet.text()).toBe("seed");
  const forwardedHead = await fetch(follower.origin + "/kv/sessions/session", {
    method: "HEAD",
    headers,
  });
  expect(forwardedHead.status).toBe(200);
  expect(forwardedHead.headers.get("content-length")).toBe("4");
  expect((await forwardedHead.arrayBuffer()).byteLength).toBe(0);
  await forwarded.setItem("session", "forwarded");
  expect(await primary.getItem("session")).toBe("forwarded");
  await eventually(async () =>
    expect(await installed.getItem("session")).toBe("forwarded"),
  );
  for (const origin of [writer.origin, follower.origin]) {
    const url = origin + "/kv/sessions-replica/session";
    expect(
      (await fetch(url, { method: "PUT", headers, body: "changed" })).status,
    ).toBe(405);
    expect((await fetch(url, { method: "DELETE", headers })).status).toBe(405);
  }
  const { applied_revision: tip } = await kvRevisions(
    writer.origin,
    "sessions",
  );
  expect(tip).toBeGreaterThan(0);
  await writer.stop("SIGKILL");
  const afterTip = await fetch(
    follower.origin + "/kv/sessions-replica/session",
    {
      headers: { ...headers, "x-limebase-min-revision": String(tip! + 1) },
    },
  );
  expect(afterTip.status).toBe(503);
  expect(
    await Promise.all([
      installed.getItem("session"),
      installed.hasItem("session"),
    ]),
  ).toEqual(["forwarded", true]);
  await expect(installed.removeItem("session")).rejects.toThrow();
  await expect(forwarded.setItem("session", "offline")).rejects.toThrow();
  expect(await installed.getItem("session")).toBe("forwarded");
}, 90_000);

test("a prefixed archive backs up an intact standalone KV disk", async () => {
  const { start, root } = await workspace("kv-attach-archive", null);
  const disk = join(root, "disk");
  const archiveRoot = join(root, "archive");
  const archive = [
    "--archive-dir",
    archiveRoot,
    "--storage-prefix",
    "team/prod",
  ];
  let server = await start(["--dir", disk, "--storage-prefix", "unused"]);
  const url = () => server.origin + "/kv/sessions";
  await storage(url()).setItem("session", "before backup");
  await server.stop();
  expect((await stat(join(disk, "kv", "sessions"))).isDirectory()).toBe(true);
  server = await start(["--dir", disk, ...archive]);
  // Check the archive directly: no client command should be required to start backup.
  await eventually(async () =>
    expect(
      (
        await stat(
          join(
            archiveRoot,
            "team",
            "prod",
            "kv",
            "sessions",
            "archive",
            "v1",
            "through",
          ),
        )
      ).isDirectory(),
    ).toBe(true),
  );
  const tip = await waitForBackup(server.origin, "sessions");
  const auth = { LIMEBASE_AUTH_TOKEN: authToken };
  const status =
    await Bun.$`${binary} status --kv sessions --url ${server.origin} --json`
      .env(auth)
      .quiet()
      .json();
  expect(status.members[0].status.applied_revision).toBe(tip);
  const backup = await Bun.$`${binary} backup --url ${url() + "/"}`
    .env(auth)
    .quiet()
    .json();
  expect(backup.target_revision).toBe(tip);
  expect(backup.archived_revision).toBe(tip);
  await server.stop();
  const replacement = join(root, "replacement");
  await recover(replacement, "sessions", archive);
  server = await start(["--dir", replacement, ...archive]);
  expect(await storage(url()).getItem("session")).toBe("before backup");
}, 90_000);

test("KV pruning retains two full images and maintenance leaves the store idle", async () => {
  const { start, root } = await workspace("kv-prune", null);
  const bucket = join(root, "archive");
  const archive = ["--archive-dir", bucket];
  const server = await start([
    "--dir",
    join(root, "primary"),
    ...archive,
    "--full-backup-interval",
    "1",
    "--prune-backups",
  ]);
  const kv = storage(server.origin + "/kv/jobs");
  for (const value of ["one", "two", "three", "four"]) {
    await kv.setItem("job", value);
    const result =
      await Bun.$`${binary} backup --kv jobs --url ${server.origin}`
        .env({ LIMEBASE_AUTH_TOKEN: authToken })
        .quiet()
        .json();
    expect(result.archived_revision).toBeGreaterThanOrEqual(
      result.target_revision,
    );
  }
  const prefix = join(bucket, "kv", "jobs", "archive", "v1");
  const generations = async () => {
    const parts = await readdir(join(prefix, "data"));
    return [...new Set(parts.map((name) => name.split("-")[0]))].sort();
  };
  await eventually(async () => {
    const images = await generations();
    const markers = (await readdir(join(prefix, "through"))).sort();
    expect(images).toHaveLength(2);
    // The extra confirmation signs the predecessor of the older checkpoint.
    expect(markers).toHaveLength(3);
    expect(markers.slice(1)).toEqual(images);
  });
  const retained = await generations();
  await Bun.sleep(2200);
  expect(await generations()).toEqual(retained);
  await server.stop("SIGKILL");
  const replacement = join(root, "replacement");
  await recover(replacement, "jobs", archive);
  const restored = await start(["--dir", replacement, ...archive]);
  expect(await storage(restored.origin + "/kv/jobs").getItem("job")).toBe(
    "four",
  );
}, 60_000);

test("RustFS restores the confirmed prefix with absolute expiry across a bucket outage", async () => {
  await withArchive(async (env, bucket) => {
    const { start, root } = await workspace("kv-rustfs", null, env);
    const dir = join(root, "primary");
    const flags = ["--dir", dir, "--bucket", "--full-backup-interval", "1"];
    let server = await start(flags);
    const url = () => server.origin + "/kv/tenant";
    const kv = () => storage(url());
    await kv().setItem("confirmed", "initial");
    await waitForBackup(server.origin, "tenant");
    await kv().setItem("confirmed", "later commit");
    await kv().setItem("expired", "old", { ttl: 1 });
    const expiredBy = Date.now() + 1000;
    await kv().setItem("cleared", "old", { ttl: 1 });
    await kv().setItem("cleared", "current");
    const backedUp = await waitForBackup(server.origin, "tenant");
    bucket.access.available = false;
    await kv().setItem("offline", "disk only");
    expect(
      (await kvRevisions(server.origin, "tenant")).applied_revision,
    ).toBeGreaterThan(backedUp);
    await server.stop("SIGKILL");
    server = await start(flags);
    expect(await kv().getItem("offline")).toBe("disk only");
    await server.stop("SIGKILL");
    bucket.access.available = true;
    const replacement = join(root, "replacement");
    await recover(replacement, "tenant", [], env);
    await Bun.sleep(Math.max(0, expiredBy - Date.now()));
    server = await start(["--dir", replacement, "--bucket"]);
    const restored = kv();
    expect(await restored.getItem("confirmed")).toBe("later commit");
    expect(await restored.getItem("cleared")).toBe("current");
    expect(await restored.getItem("offline")).toBeNull();
    expect(await restored.getItem("expired")).toBeNull();
    expect(await restored.hasItem("expired")).toBe(false);
  });
}, 120_000);

test("HTTP PUT enforces its body limit before replacing the value", async () => {
  const { start, root } = await workspace("kv-request-limits");
  const server = await start(["--dir", root]);
  const url = server.origin + "/kv/limits/body";
  const body = "v".repeat(2 * 1024 * 1024);
  expect((await fetch(url, { method: "PUT", headers, body })).ok).toBe(true);
  expect(
    (await fetch(url, { method: "PUT", headers, body: body + " " })).status,
  ).toBe(413);
  const response = await fetch(url, { headers });
  expect(response.status).toBe(200);
  expect(await response.text()).toBe(body);
});
