import { withArchive } from "../helpers/archive-fixture";
import { eventually } from "../helpers/workspace";
import { expect, test } from "bun:test";
import { createClient } from "@libsql/client";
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
  expect(await disk.del("expired", "absent", "b", "b")).toBe(1);
  expect(await disk.expire("absent", 1)).toBe(0);
  expect(await disk.expire("a", 0)).toBe(1);
  expect(await disk.get("a")).toBeNull();
  expect(await disk.incr("count")).toBe(1);
  expect(await disk.set("x", "a", { nx: true })).toBe("OK");
  expect(await disk.set("x", "b", { nx: true })).toBeNull();
  await expect(disk.randomkey()).rejects.toThrow();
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

test("RustFS recovery follows the confirmed position across a bucket outage", async () => {
  await withArchive(async (env, bucket) => {
    const { start, root } = await workspace("kv-rustfs", null, env);
    const dir = join(root, "primary");
    let server = await start(["--dir", dir, "--bucket"]);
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
    bucket.access.available = true;
    expect(await redis("memory").get("confirmed")).toBe("subsequent WAL");
    expect(await redis("memory").get("later")).toBeNull();
    await wait("disk");
    await server.stop("SIGKILL");
    server = await start(["--dir", join(root, "replacement"), "--bucket"]);
    expect(await redis("disk").get("later")).toBe("acknowledged");
  });
}, 120_000);

test("HTTP clients schedule, reserve and acknowledge jobs and subscribe to transient notifications", async () => {
  const { start, root } = await workspace("kv-workflows");
  const server = await start(["--dir", join(root, "db")]);
  const redis = new Redis({
    url: server.origin + "/kv/disk/jobs",
    token: authToken,
  });
  const worker = new Redis({
    url: server.origin + "/kv/disk/jobs",
    token: authToken,
  });
  await redis.hset("job:1", { task: "render", status: "queued" });
  await redis.zadd(
    "scheduled",
    { score: 100, member: "job:1" },
    { score: 300, member: "job:2" },
  );
  expect(await redis.zrange("scheduled", 0, 200, { byScore: true })).toEqual([
    "job:1",
  ]);
  expect(await redis.zpopmin("scheduled", 1)).toEqual(["job:1", 100]);
  const claimed = fetch(server.origin + "/kv/disk/jobs", {
    method: "POST",
    headers: {
      "content-type": "application/json",
      authorization: "Bearer " + authToken,
    },
    body: JSON.stringify(["BLMOVE", "ready", "processing", "RIGHT", "LEFT", 3]),
  }).then(async (r) => (await r.json()).result);
  await Bun.sleep(25);
  await redis.lpush("ready", "job:1");
  expect(await claimed).toBe("job:1");
  expect(await redis.hgetall("job:1")).toEqual({
    task: "render",
    status: "queued",
  });
  expect(await redis.lrem("processing", 1, "job:1")).toBe(1);
  await redis.sadd("completed", "job:1");
  expect(await redis.smembers("completed")).toEqual(["job:1"]);
  const subscribed = Promise.withResolvers<void>();
  const delivered = Promise.withResolvers<unknown>();
  const channel = redis.subscribe("activity");
  try {
    channel.on("subscribe", () => subscribed.resolve());
    channel.on("message", (e) => delivered.resolve(e.message));
    await subscribed.promise;
    expect(await worker.publish("activity", { job: 1 })).toBe(1);
    expect(await delivered.promise).toEqual({ job: 1 });
  } finally {
    await channel.unsubscribe();
  }
}, 15_000);

test("a blocking move from an empty list expires without a producer", async () => {
  const { start, root } = await workspace("kv-empty-move");
  const server = await start(["--dir", join(root, "db")]);
  const started = performance.now();
  const reply = await fetch(server.origin + "/kv/memory/jobs/", {
    method: "POST",
    headers: {
      "content-type": "application/json",
      authorization: "Bearer " + authToken,
    },
    body: JSON.stringify([
      "BLMOVE",
      "ready",
      "processing",
      "RIGHT",
      "LEFT",
      0.1,
    ]),
    signal: AbortSignal.timeout(5000),
  });
  expect(reply.status).toBe(200);
  expect(await reply.json()).toEqual({ result: null });
  expect(performance.now() - started).toBeGreaterThanOrEqual(90);
}, 10_000);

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
  const commands = Array.from({ length: 32 }, () => ["GET", "large"]);
  commands.push(["SET", "after", "written"]);
  const response = await fetch(url + "/pipeline", {
    method: "POST",
    headers,
    body: JSON.stringify(commands),
  });
  expect(response.status).toBe(200);
  const replies = await response.json();
  expect(replies).toHaveLength(33);
  expect(replies[31].error).toContain("reply budget");
  expect(replies[32].result).toBe("OK");
  expect(await client.get("after")).toBe("written");
});
