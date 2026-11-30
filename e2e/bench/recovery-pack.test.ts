import assert from "node:assert/strict";
import { test } from "bun:test";
import { prepareRecoveryPack } from "./recovery-pack";

test("a cold recovery pack preserves exact slots, reads the live tail, and falls back after damage", async () => {
  const prefix = "limebase-bench/recovery";
  const base = "/test/" + prefix + "/";
  const item = (key: string, revision: number) =>
    base + key + "/" + String(revision).padStart(20, "0");
  const owner = base + "storage-owner";
  const slot = item("commits", 1);
  const marker = item("archive/through", 1);
  const late = item("commits", 2);
  const pack = base + "archive/experimental-recovery.pack";
  const objects = new Map<string, Buffer>([
    [owner, Buffer.alloc(48, 1)],
    [slot, Buffer.from([0, 255, 1, 2])],
    [marker, Buffer.from("signed marker")],
  ]);
  const reads: string[] = [];
  const upstream = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    async fetch(req) {
      const url = new URL(req.url);
      if (url.searchParams.get("list-type") === "2") {
        const prefix = "/test/" + url.searchParams.get("prefix");
        const entries = [...objects.entries()].filter(([path]) =>
          path.startsWith(prefix),
        );
        return new Response(
          "<ListBucketResult>" +
            entries
              .map(
                ([path, body]) =>
                  "<Contents><Key>" +
                  path.slice("/test/".length) +
                  "</Key><Size>" +
                  body.length +
                  "</Size></Contents>",
              )
              .join("") +
            "</ListBucketResult>",
          { headers: { "content-type": "application/xml" } },
        );
      }
      if (req.method === "PUT") {
        assert.equal(req.headers.get("if-none-match"), "*");
        if (objects.has(url.pathname))
          return new Response(null, { status: 412 });
        objects.set(url.pathname, Buffer.from(await req.arrayBuffer()));
        return new Response(null);
      }
      reads.push(url.pathname);
      const body = objects.get(url.pathname);
      if (!body) return new Response(null, { status: 404 });
      const headers = {
        "content-length": String(body.length),
        etag: '"test"',
        "last-modified": "Sun, 29 Nov 2026 12:00:00 GMT",
      };
      if (req.method === "HEAD") return new Response(null, { headers });
      if (req.headers.get("range") === "bytes=1-2") {
        return new Response(new Uint8Array(body.subarray(1, 3)), {
          status: 206,
          headers: {
            ...headers,
            "content-length": "2",
            "content-range": "bytes 1-2/" + body.length,
          },
        });
      }
      if (req.headers.get("if-none-match") === headers.etag) {
        return new Response(null, {
          status: 304,
          headers: { etag: headers.etag },
        });
      }
      return new Response(new Uint8Array(body), { headers });
    },
  });
  try {
    const fresh = await prepareRecoveryPack(
      {
        LIMEBASE_STORAGE_ENDPOINT: upstream.url.origin,
        LIMEBASE_STORAGE_BUCKET: "test",
      },
      prefix,
    );
    const original = objects.get(pack)!;
    objects.set(late, Buffer.from("later publication"));
    for (const damage of [
      "intact",
      "truncated",
      "corrupt",
      "stale owner",
      "missing",
    ]) {
      const bytes = Buffer.from(original);
      objects.set(pack, original);
      if (damage === "stale owner") objects.set(owner, Buffer.alloc(48, 2));
      if (damage === "truncated")
        objects.set(pack, bytes.subarray(0, bytes.length - 1));
      if (damage === "corrupt") {
        bytes[bytes.length - 1] ^= 1;
        objects.set(pack, bytes);
      }
      if (damage === "missing") objects.delete(pack);
      reads.length = 0;
      const overlay = await fresh();
      try {
        const get = async (path: string) => {
          const response = await fetch(
            overlay.env.LIMEBASE_STORAGE_ENDPOINT + path,
          );
          assert.equal(response.status, 200);
          assert.equal(
            response.headers.get("content-length"),
            String(objects.get(path)!.length),
          );
          return Buffer.from(await response.arrayBuffer());
        };
        const [a, b] = await Promise.all([get(slot), get(marker)]);
        assert.deepEqual(a, objects.get(slot));
        assert.deepEqual(b, objects.get(marker));
        assert.deepEqual(await get(late), objects.get(late));
        assert.deepEqual(
          reads.sort(),
          (damage === "intact"
            ? [owner, pack, late]
            : damage === "missing"
              ? [pack, slot, marker, late]
              : [owner, pack, slot, marker, late]
          ).sort(),
        );
        if (damage === "intact") {
          const host = overlay.env.LIMEBASE_STORAGE_ENDPOINT;
          for (const path of [slot, late]) {
            const n = objects.get(path)!.length;
            const head = await fetch(host + path, { method: "HEAD" });
            assert.equal(head.status, 200);
            assert.equal(head.headers.get("content-length"), String(n));
            assert.equal((await head.arrayBuffer()).byteLength, 0);
            const range = await fetch(host + path, {
              headers: { range: "bytes=1-2" },
            });
            assert.equal(range.status, 206);
            assert.equal(range.headers.get("content-range"), "bytes 1-2/" + n);
            assert.equal(range.headers.get("content-length"), "2");
            assert.deepEqual(
              Buffer.from(await range.arrayBuffer()),
              objects.get(path)!.subarray(1, 3),
            );
            const conditional = await fetch(host + path, {
              headers: { "if-none-match": '"test"' },
            });
            assert.equal(conditional.status, 304);
          }
        }
      } finally {
        await overlay.stop();
      }
    }
  } finally {
    await upstream.stop(true);
  }
});
