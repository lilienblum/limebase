import { withArchive } from "../helpers/archive-fixture";
import { eventually } from "../helpers/workspace";
import { expect, test } from "bun:test";
import { createClient } from "@libsql/client";
import { createStorage } from "unstorage";
import upstashDriver from "unstorage/drivers/upstash";
import { Redis } from "@upstash/redis";
import { join } from "node:path";
import { authToken, buildTestServer, workspace } from "../helpers/fixtures";

buildTestServer();

test("default Upstash pipelines share a named store and respect expiry and durability", async () => {
  const { start, root } = await workspace("kv");
  const flags = ["--dir", join(root, "disk")];
  let primary = await start(flags);
  const client = (mode: string, name = "sessions") =>
    new Redis({
      url: primary.origin + "/kv/" + mode + "/" + name + "/",
      token: authToken,
    });
  const disk = client("disk");
  const memory = client("memory");
  const value = { message: "日本語" };
  expect(
    await Promise.all([disk.set("a", value), disk.set("b", "OK")]),
  ).toEqual(["OK", "OK"]);
  expect(Reflect.get(disk, "pipelineCounter")).toBe(1);
  expect(await Promise.all([disk.get("a"), disk.get("b")])).toEqual([
    value,
    "OK",
  ]);
  const sql = createClient({
    url: primary.origin + "/sql/sessions/",
    authToken,
  });
  try {
    await sql.execute("CREATE TABLE a AS SELECT 'sql' AS body");
    expect((await sql.execute("SELECT body FROM a")).rows[0].body).toBe("sql");
    expect(await disk.get("a")).toEqual(value);
  } finally {
    sql.close();
  }
  expect(await memory.get("a")).toBeNull();
  await memory.set("a", "one");
  expect(await client("memory").get("a")).toBe("one");
  expect(await client("memory", "other").get("a")).toBeNull();
  expect(
    await disk
      .pipeline()
      .set("short", "v", { px: 5 })
      .set("short", "forever")
      .exec(),
  ).toEqual(["OK", "OK"]);
  await disk.set("expired", "v", { px: 5 });
  await Bun.sleep(20);
  expect(await disk.get("expired")).toBeNull();
  expect(await disk.unlink("expired", "absent", "b", "b")).toBe(1);
  expect(await disk.exists("absent")).toBe(0);
  expect(await disk.unlink("a")).toBe(1);
  expect(await disk.get("a")).toBeNull();
  await expect(disk.incr("count")).rejects.toThrow();
  await expect(disk.set("x", "a", { nx: true })).rejects.toThrow();
  expect(
    (
      await fetch(primary.origin + "/kv/disk/sessions/pipeline", {
        method: "POST",
        body: "[]",
      })
    ).status,
  ).toBe(401);
  await primary.stop("SIGKILL");
  primary = await start(flags);
  expect(await client("disk").get("short")).toBe("forever");
  expect(await client("memory").get("a")).toBeNull();
}, 60_000);

test("Unstorage can set, read, expire and remove named KV items", async () => {
  const { start, root } = await workspace("kv-unstorage");
  const server = await start(["--dir", root, "--database", "sessions-replica"]);
  expect((await fetch(server.origin + "/ready")).status).toBe(204);
  expect(
    (
      await fetch(server.origin + "/sql/sessions-replica/v1/pipeline", {
        method: "POST",
      })
    ).status,
  ).toBe(404);
  for (const mode of ["disk", "memory"]) {
    const storage = createStorage({
      driver: upstashDriver({
        url: server.origin + "/kv/" + mode + "/sessions-replica/",
        token: authToken,
      }),
    });
    expect(await storage.hasItem("session:42")).toBe(false);
    expect(await storage.getItem("session:42")).toBeNull();
    const value = { user: "alice" };
    await storage.setItem("session:42", value, { ttl: 1 });
    expect(await storage.getItem("session:42")).toEqual(value);
    expect(await storage.hasItem("session:42")).toBe(true);
    await eventually(async () =>
      expect(await storage.hasItem("session:42")).toBe(false),
    );
    expect(await storage.getItem("session:42")).toBeNull();
    await storage.setItem("session:42", value);
    await expect(storage.getItems(["session:42"])).rejects.toThrow(
      "unsupported command",
    );
    await expect(storage.getKeys()).rejects.toThrow("unsupported command");
    await expect(storage.clear()).rejects.toThrow("unsupported command");
    expect(await storage.getItem("session:42")).toEqual(value);
    await storage.removeItem("session:42");
    await storage.removeItem("session:42");
    expect(await storage.getItem("session:42")).toBeNull();
    await storage.dispose();
  }
});

test("adding a prefixed archive backs up the existing local KV disk", async () => {
  const { start, root } = await workspace("kv-attach-archive", null);
  const disk = join(root, "disk");
  const archive = [
    "--archive-dir",
    join(root, "archive"),
    "--storage-prefix",
    "team/prod",
  ];
  let server = await start(["--dir", disk, "--storage-prefix", "unused"]);
  const url = () => server.origin + "/kv/disk/sessions";
  const client = () => new Redis({ url: url(), token: authToken });
  await client().set("session", "local value");
  await server.stop();
  expect(
    await Bun.file(join(disk, "kv", "disk", "sessions", "CURRENT")).exists(),
  ).toBe(true);

  server = await start(["--dir", disk, ...archive]);
  // The startup scan backs up the intact store before a client opens it.
  await eventually(async () => {
    const reply = await fetch(url() + "/status", {
      headers: { authorization: "Bearer " + authToken },
    });
    expect(reply.status).toBe(200);
    const { confirmed_sequence, sequence } = await reply.json();
    expect(confirmed_sequence).toBeGreaterThan(0);
    expect(confirmed_sequence).toBe(sequence);
  });
  expect(await client().get("session")).toBe("local value");
  await server.stop();

  server = await start(["--dir", join(root, "replacement"), ...archive]);
  expect(await client().get("session")).toBe("local value");
}, 60_000);

test("RustFS recovery follows the confirmed position across a bucket outage", async () => {
  await withArchive(async (env, bucket) => {
    const { start, root } = await workspace("kv-rustfs", null, env);
    const dir = join(root, "primary");
    let server = await start(["--dir", dir]);
    const at = (mode: string) => server.origin + "/kv/" + mode + "/tenant";
    const redis = (mode: string) =>
      new Redis({ url: at(mode), token: authToken });
    const progress = async (mode: string) => {
      const reply = await fetch(at(mode) + "/status", {
        headers: { authorization: "Bearer " + authToken },
      });
      expect(reply.status).toBe(200);
      return reply.json() as Promise<{
        sequence: number;
        confirmed_sequence: number;
      }>;
    };
    const wait = async (mode: string) =>
      eventually(async () => {
        const { sequence, confirmed_sequence } = await progress(mode);
        expect(confirmed_sequence).toBeGreaterThan(0);
        expect(confirmed_sequence).toBe(sequence);
      });
    await redis("disk").set("local", "before backup");
    await server.stop();
    bucket.access.available = false;
    server = await start(["--dir", dir, "--bucket"]);
    expect(await redis("disk").get("local")).toBe("before backup");
    expect(await redis("disk").set("offline", "accepted")).toBe("OK");
    bucket.access.available = true;
    for (const mode of ["disk", "memory"]) {
      await redis(mode).set("confirmed", "checkpoint");
      await wait(mode);
      await redis(mode).set("confirmed", "subsequent WAL");
      await wait(mode);
    }
    bucket.access.available = false;
    for (const mode of ["disk", "memory"]) {
      expect(await redis(mode).set("later", "acknowledged")).toBe("OK");
      const { sequence, confirmed_sequence } = await progress(mode);
      expect(sequence).toBeGreaterThan(confirmed_sequence);
    }
    await server.stop("SIGKILL");
    server = await start(["--dir", dir, "--bucket"]);
    expect(await redis("disk").get("later")).toBe("acknowledged");
    const read = {
      method: "POST",
      headers: {
        authorization: "Bearer " + authToken,
        "content-type": "application/json",
      },
      body: JSON.stringify(["GET", "confirmed"]),
    };
    expect((await fetch(at("memory"), read)).status).toBe(503);
    bucket.access.available = true;

    // Disconnect while the first HTTP request is waiting for the cold memory archive.
    // The shared recovery must finish even if no other client issues a command.
    let recoveryStarted = false;
    const release = Promise.withResolvers<void>();
    bucket.access.beforeRequest = async (key) => {
      if (key.startsWith("kv/memory/tenant/manifests")) {
        recoveryStarted = true;
        await release.promise;
      }
    };
    const controller = new AbortController();
    const coldRead = fetch(at("memory"), {
      ...read,
      signal: controller.signal,
    });
    try {
      await eventually(async () => expect(recoveryStarted).toBe(true), 5000);
      controller.abort();
      await expect(coldRead).rejects.toThrow();
    } finally {
      release.resolve();
      bucket.access.beforeRequest = undefined;
    }
    await wait("memory");
    expect(await redis("memory").get("confirmed")).toBe("subsequent WAL");
    expect(await redis("memory").get("later")).toBeNull();
    await wait("disk");
    await server.stop("SIGKILL");
    server = await start(["--dir", join(root, "replacement"), "--bucket"]);
    expect(await redis("disk").get("local")).toBe("before backup");
    expect(await redis("disk").get("offline")).toBe("accepted");
    expect(await redis("disk").get("later")).toBe("acknowledged");
  });
}, 120_000);

test("KV rejects oversized requests before executing any command", async () => {
  const { start, root } = await workspace("kv-request-limits");
  const server = await start(["--dir", root]);
  const url = server.origin + "/kv/memory/limits";
  const headers = {
    authorization: "Bearer " + authToken,
    "content-type": "application/json",
  };
  const post = (url: string, body: string) =>
    fetch(url, { method: "POST", headers, body });
  const empty = JSON.stringify(["SET", "large", ""]);
  const large = "v".repeat(2 * 1024 * 1024 - empty.length);
  const body = JSON.stringify(["SET", "large", large]);
  expect(await (await post(url, body)).json()).toEqual({ result: "OK" });
  expect((await post(url, body + " ")).status).toBe(413);
  const commands = Array.from({ length: 1024 }, () => ["GET", "missing"]);
  const pipeline = url + "/pipeline";
  expect(await (await post(pipeline, JSON.stringify(commands))).json()).toEqual(
    Array.from({ length: 1024 }, () => ({ result: null })),
  );
  commands.unshift(["SET", "rejected", "v"]);
  expect((await post(pipeline, JSON.stringify(commands))).status).toBe(400);
  const oversized = JSON.stringify([
    ["SET", "rejected", "v"],
    ["SET", "other", large],
  ]);
  expect((await post(pipeline, oversized)).status).toBe(413);
  expect(await (await post(url, '["EXISTS","rejected"]')).json()).toEqual({
    result: 0,
  });
});

test("an oversized HTTP pipeline reply preserves later commands", async () => {
  const { start, root } = await workspace("kv-pipeline-limit");
  const server = await start(["--dir", join(root, "db")]);
  const url = server.origin + "/kv/memory/limits";
  const headers = {
    authorization: "Bearer " + authToken,
    "content-type": "application/json",
  };
  const client = new Redis({ url, token: authToken });
  const value = "v".repeat(1024 * 1024);
  await client.set("large", value);
  // Choose the last GET to fill the entire reply buffer before the SET and closing bracket.
  const replySize = JSON.stringify({ result: value }).length;
  const tailLength =
    32 * 1024 * 1024 -
    31 * (replySize + 1) -
    JSON.stringify({ result: "" }).length -
    1;
  await client.set("tail", value.slice(0, tailLength));
  const commands = Array.from({ length: 31 }, () => ["GET", "large"]);
  commands.push(["GET", "tail"]);
  commands.push(["SET", "after", "written"]);
  const response = await fetch(url + "/pipeline", {
    method: "POST",
    headers,
    body: JSON.stringify(commands),
  });
  expect(response.status).toBe(200);
  const bytes = await response.bytes();
  expect(bytes.length).toBeLessThanOrEqual(32 * 1024 * 1024);
  const replies = JSON.parse(new TextDecoder().decode(bytes));
  expect(replies).toHaveLength(33);
  expect(replies[31].error).toContain("reply budget");
  expect(replies[32].result).toBe("OK");
  expect(await client.get("after")).toBe("written");
});
