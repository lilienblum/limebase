import { once } from "node:events";
import { expect, test } from "bun:test";
import IORedis from "ioredis";
import { Redis as HttpRedis } from "@upstash/redis";
import { nodeAddresses } from "../helpers/cluster-scenarios";
import { authToken, buildTestServer, workspace } from "../helpers/fixtures";

buildTestServer();

async function redisServer() {
  const { start } = await workspace("resp");
  const address = new URL(nodeAddresses(1)[0]);
  const node = await start(["--redis-listen", address.host]);
  const clients: IORedis[] = [];
  function redis(username: string) {
    const client = new IORedis({
      host: address.hostname,
      port: Number(address.port),
      username,
      password: authToken,
      retryStrategy: () => null,
    });
    clients.push(client);
    return client;
  }
  return {
    redis,
    http: new HttpRedis({
      url: node.origin + "/kv/disk/sessions/",
      token: authToken,
    }),
    [Symbol.dispose]() {
      for (const client of clients) client.disconnect();
    },
  };
}

test("stock ioredis pipelines share binary-safe named stores with Upstash HTTP", async () => {
  using server = await redisServer();
  const disk = server.redis("disk/sessions");
  const memory = server.redis("memory/sessions");
  await server.http.set("ttl", "from-http", { ex: 60 });
  expect(await disk.get("ttl")).toBe("from-http");
  expect(await memory.get("ttl")).toBeNull();
  const binary = Buffer.from([255, 0, 13, 10, 128]);
  const results = await disk
    .pipeline()
    .set(binary, binary, "EX", 30)
    .getBuffer(binary)
    .set("ttl", "from-resp")
    .del(binary, binary)
    .exec();
  expect(results).toEqual([
    [null, "OK"],
    [null, binary],
    [null, "OK"],
    [null, 1],
  ]);
  expect(await server.http.get("ttl")).toBe("from-resp");
  await expect(disk.select(1)).rejects.toThrow("database index");
  await expect(disk.auth("disk/sessions", "wrong")).rejects.toThrow();
  await expect(disk.get("ttl")).rejects.toThrow("NOAUTH");
}, 30_000);

test("WATCH detects concurrent changes and expiry and clears on transaction completion", async () => {
  using server = await redisServer();
  const client = server.redis("memory/watch");
  const other = server.redis("memory/watch");
  await other.set("status", "open");
  await client.watch("status");
  await expect(client.call("EXEC")).rejects.toThrow("without MULTI");
  await expect(client.call("DISCARD")).rejects.toThrow("without MULTI");
  // An ABA change still invalidates the watch.
  await other.set("status", "closed");
  await other.set("status", "open");
  expect(await client.multi().set("out", "stale").exec()).toBeNull();
  expect(await other.get("out")).toBeNull();
  expect(await client.multi().set("out", "fresh").exec()).toEqual([
    [null, "OK"],
  ]);
  await client.watch("status");
  await other.set("status", "closed");
  await client.unwatch();
  expect(await client.multi().get("status").exec()).toEqual([[null, "closed"]]);
  await other.set("short-lived", "yes", "PX", 200);
  await client.watch("short-lived");
  await Bun.sleep(240);
  expect(await client.multi().del("out").exec()).toBeNull();
  expect(await other.get("out")).toBe("fresh");
}, 30_000);

test("RESP channel subscriptions, list moves and blocking pops stay in the selected store", async () => {
  using server = await redisServer();
  const producer = server.redis("memory/jobs");
  const worker = server.redis("memory/jobs");
  const subscriber = server.redis("memory/jobs");
  const outside = server.redis("disk/jobs");
  expect(await subscriber.subscribe("updates", "control")).toBe(2);
  expect(await subscriber.psubscribe("queue:*")).toBe(3);
  const patterned = once(subscriber, "pmessage");
  expect(await producer.publish("queue:jobs", "event")).toBe(1);
  expect(await patterned).toEqual(["queue:*", "queue:jobs", "event"]);
  expect(await subscriber.punsubscribe()).toBe(2);
  expect(await outside.publish("updates", "other")).toBe(0);
  const message = once(subscriber, "message");
  expect(await producer.publish("updates", "queued")).toBe(1);
  expect(await message).toEqual(["updates", "queued"]);
  expect(await subscriber.unsubscribe("updates")).toBe(1);
  expect(await producer.publish("updates", "gone")).toBe(0);
  expect(await subscriber.unsubscribe()).toBe(0);
  await producer.lpush("waiting", "a", "b");
  expect(await worker.blmove("waiting", "working", "RIGHT", "LEFT", 1)).toBe(
    "a",
  );
  expect(await worker.blpop("waiting", 1)).toEqual(["waiting", "b"]);
  expect(await worker.brpop("empty", 0.02)).toBeNull();
  const blocked = worker.blpop("new", 0).catch(() => null);
  await Bun.sleep(50);
  worker.disconnect();
  await blocked;
  await producer.rpush("new", "survives disconnect");
  expect(await producer.lpop("new")).toBe("survives disconnect");
}, 30_000);

test("RESP transactions commit in order and abort on queue errors", async () => {
  using server = await redisServer();
  const writer = server.redis("disk/jobs");
  const reader = server.redis("disk/jobs");
  await writer.set("state", "old");
  await writer.call("MULTI");
  expect(await writer.call("SET", "state", "new")).toBe("QUEUED");
  expect(await writer.call("GET", "state")).toBe("QUEUED");
  expect(await reader.get("state")).toBe("old");
  expect(await writer.call("EXEC")).toEqual(["OK", "new"]);
  await writer.call("MULTI");
  await writer.call("SET", "state", "not committed");
  await expect(writer.call("GET", "state", "extra")).rejects.toThrow();
  await expect(writer.call("EXEC")).rejects.toThrow("EXECABORT");
  expect(await reader.get("state")).toBe("new");
  await writer.call("MULTI");
  await writer.call("SETEX", "state", 60, "not committed");
  await expect(writer.call("EXEC", "extra")).rejects.toThrow("wrong number");
  await expect(writer.call("EXEC")).rejects.toThrow("EXECABORT");
  expect(await reader.get("state")).toBe("new");
  await writer.call("MULTI");
  await writer.call("DEL", "state");
  expect(await writer.call("DISCARD")).toBe("OK");
  expect(await reader.get("state")).toBe("new");
}, 30_000);
