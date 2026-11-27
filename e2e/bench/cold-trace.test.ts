import { expect, test } from "bun:test";
import { once } from "node:events";
import { createServer, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import { sequentialRounds, traceStorage } from "./cold-trace";

test("S3 round counts preserve a sequential path even when a long independent request overlaps it", () => {
  const chain = [
    { start: 1, end: 3 },
    { start: 3, end: 5 },
    { start: 6, end: 7 },
  ];
  expect(sequentialRounds([])).toBe(0);
  expect(
    sequentialRounds([
      { start: 0, end: 9 },
      { start: 1, end: 7 },
      { start: 2, end: 5 },
    ]),
  ).toBe(1);
  expect(sequentialRounds([{ start: 0, end: 10 }, ...chain.toReversed()])).toBe(
    3,
  );
});

test("the cutoff counts partially received background leaves and validates outstanding requests", async () => {
  const pack = { key: "index-blocks/fixture", size: 4104 };
  const range = "bytes=4099-4103";
  for (const scenario of [
    "background",
    "query",
    "bad request",
    "bad response",
  ]) {
    const reached = Promise.withResolvers<ServerResponse>();
    const upstream = createServer((_, res) => reached.resolve(res));
    upstream.listen(0, "127.0.0.1");
    await once(upstream, "listening");
    const port = (upstream.address() as AddressInfo).port;
    const trace = await traceStorage(`http://127.0.0.1:${port}`, "/db/", pack);
    try {
      const headers = new Headers({
        range: scenario === "bad request" ? "bytes=0-4103" : range,
      });
      if (scenario === "query") headers.set("x-limebase-bench-query", "1");
      const fetched = fetch(trace.endpoint + "/db/" + pack.key, { headers });
      const res = await reached.promise;
      if (scenario === "bad request" || scenario === "query") {
        expect(() => trace.snapshot()).toThrow("invalid checkpoint index read");
      } else {
        expect(trace.snapshot()).toMatchObject({
          indexBlockGetsInFlight: 1,
          indexBytes: 0,
        });
      }
      res.writeHead(206, {
        "content-length": "5",
        "content-range":
          scenario === "bad response"
            ? "bytes 0-4/4104"
            : "bytes 4099-4103/4104",
      });
      res.write("ab");
      const reader = (await fetched).body!.getReader();
      expect((await reader.read()).value?.byteLength).toBe(2);
      if (scenario === "background") {
        expect(trace.snapshot()).toMatchObject({
          indexBlockGets: 1,
          indexBlockGetsInFlight: 1,
          indexBlocksRead: 0,
          responseBytes: 2,
          indexBytes: 2,
          allRounds: 0,
        });
      } else {
        expect(() => trace.snapshot()).toThrow("invalid checkpoint index read");
      }
      res.end("cde");
      expect((await reader.read()).value?.byteLength).toBe(3);
      expect((await reader.read()).done).toBe(true);
      if (scenario === "background" || scenario === "query") {
        expect(trace.snapshot()).toMatchObject({
          indexBlockGetsInFlight: 0,
          indexBlocksRead: 1,
          indexBytes: 5,
          allRounds: 1,
        });
      }
    } finally {
      await trace.stop();
      const closed = once(upstream, "close");
      upstream.close();
      upstream.closeAllConnections();
      await closed;
    }
  }
});

test("the S3 meter preserves lengths and accepts only exact checkpoint-leaf responses", async () => {
  const pack = { key: "index-blocks/fixture", size: 4104 };
  const path = "/bucket/catalog/";
  const upstream = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    fetch(req) {
      if (req.method === "HEAD")
        return new Response(null, {
          headers: { "content-length": String(pack.size) },
        });
      const range = req.headers.get("range")?.match(/^bytes=(\d+)-(\d+)$/);
      if (!range || req.headers.has("x-ignore-range")) {
        return new Response(new Uint8Array(pack.size));
      }
      const [start, end] = range.slice(1).map(Number);
      const size = end - start + 1 - Number(req.headers.has("x-short-body"));
      return new Response(new Uint8Array(size), {
        status: 206,
        headers: {
          "content-range": req.headers.has("x-wrong-range")
            ? "bytes 2-3/9"
            : `bytes ${start}-${end}/${pack.size}`,
        },
      });
    },
  });
  try {
    const trace = await traceStorage(upstream.url.origin, path, pack);
    try {
      const url = trace.endpoint + path + pack.key;
      const head = await fetch(url, { method: "HEAD" });
      expect(head.headers.get("content-length")).toBe(String(pack.size));
      const get = await fetch(url, {
        headers: { range: "bytes=4099-4103", "x-limebase-bench-query": "1" },
      });
      expect((await get.arrayBuffer()).byteLength).toBe(5);
      expect(trace.snapshot()).toMatchObject({
        responseBytes: 5,
        indexBlockGets: 1,
        indexBytes: 5,
        indexBlocksRead: 1,
        allRounds: 2,
        queryRounds: 1,
        queryRequests: 1,
        queryBytes: 5,
      });
    } finally {
      await trace.stop();
    }
    const invalid: HeadersInit[] = [
      {},
      { range: "bytes=0-4103" },
      { range: "bytes=1-4098" },
      { range: "bytes=0-4098", "x-ignore-range": "1" },
      { range: "bytes=0-4098", "x-wrong-range": "1" },
      { range: "bytes=0-4098", "x-short-body": "1" },
    ];
    for (const headers of invalid) {
      const trace = await traceStorage(upstream.url.origin, path, pack);
      try {
        await (
          await fetch(trace.endpoint + path + pack.key, { headers })
        ).arrayBuffer();
        expect(() => trace.snapshot()).toThrow("invalid checkpoint index read");
      } finally {
        await trace.stop();
      }
    }
  } finally {
    await upstream.stop(true);
  }
});
