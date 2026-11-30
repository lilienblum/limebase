import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer, request } from "node:http";
import type { AddressInfo } from "node:net";
import { createHmac, timingSafeEqual } from "node:crypto";
import { ListObjectsV2Command, S3Client } from "@aws-sdk/client-s3";
import { encryptionKey } from "../fixtures";

// Benchmark-only read-through overlay. The canonical archive remains intact.
const packKey = "archive/experimental-recovery.pack";
const maxBytes = 8 * 1024 * 1024;
const maxIndex = 64 * 1024;
const maxPerDirectory = 64;
const recordKey = /^(?:commits|archive\/through)\/\d{20}$/;

type Entry = { key: string; len: number; etag: string; modified: string };
type Objects = Map<string, { entry: Entry; data: Buffer }>;

function mac(path: string, owner: Buffer, body: Buffer) {
  return createHmac("sha256", Buffer.from(encryptionKey, "base64"))
    .update("limebase/experimental-recovery-pack\0")
    .update(path)
    .update("\0")
    .update(owner)
    .update(body)
    .digest();
}

function encode(path: string, owner: Buffer, objects: Objects) {
  const values = [...objects.values()];
  const index = Buffer.from(JSON.stringify(values.map(({ entry }) => entry)));
  assert(index.length <= maxIndex);
  const size = Buffer.alloc(4);
  size.writeUInt32BE(index.length);
  const body = Buffer.concat([size, index, ...values.map(({ data }) => data)]);
  assert(body.length + 32 <= maxBytes);
  return Buffer.concat([mac(path, owner, body), body]);
}

function decode(path: string, owner: Buffer, bytes: Buffer): Objects {
  assert(bytes.length >= 36 && bytes.length <= maxBytes);
  const body = bytes.subarray(32);
  assert(timingSafeEqual(mac(path, owner, body), bytes.subarray(0, 32)));
  const indexSize = body.readUInt32BE();
  let offset = 4 + indexSize;
  assert(indexSize <= maxIndex && offset <= body.length);
  const index: unknown = JSON.parse(body.subarray(4, offset).toString());
  assert(Array.isArray(index) && index.length <= 2 * maxPerDirectory);
  const objects: Objects = new Map();
  for (const e of index as Entry[]) {
    assert(
      typeof e.key === "string" && recordKey.test(e.key) && !objects.has(e.key),
    );
    assert(
      Number.isSafeInteger(e.len) && e.len > 0 && offset + e.len <= body.length,
    );
    assert(typeof e.etag === "string" && typeof e.modified === "string");
    objects.set(e.key, {
      entry: e,
      data: body.subarray(offset, offset + e.len),
    });
    offset += e.len;
  }
  assert.equal(offset, body.length);
  return objects;
}

async function boundedBody(response: Response, limit: number) {
  assert.equal(response.status, 200);
  const length = Number(response.headers.get("content-length"));
  assert(Number.isSafeInteger(length) && length > 0 && length <= limit);
  const target = Buffer.alloc(length);
  const reader = response.body!.getReader();
  let at = 0;
  try {
    for (;;) {
      const item = await reader.read();
      if (item.done) break;
      assert(at + item.value.length <= length);
      target.set(item.value, at);
      at += item.value.length;
    }
  } finally {
    await reader.cancel();
  }
  assert.equal(at, length);
  return target;
}

function store(env: NodeJS.ProcessEnv, prefix: string) {
  const endpoint = new URL(env.LIMEBASE_STORAGE_ENDPOINT!);
  assert(endpoint.hostname === "127.0.0.1" && endpoint.protocol === "http:");
  const bucket = env.LIMEBASE_STORAGE_BUCKET!;
  assert(bucket && /^[a-z0-9.-]+$/.test(bucket));
  assert(
    prefix.split("/").every((component) => /^[a-zA-Z0-9_-]+$/.test(component)),
  );
  return { endpoint, bucket, root: "/" + bucket + "/" + prefix + "/" };
}

async function readOwner(endpoint: URL, root: string) {
  const owner = await boundedBody(
    await fetch(new URL(root + "storage-owner", endpoint)),
    48,
  );
  assert.equal(owner.length, 48);
  return owner;
}

async function openOverlay(env: NodeJS.ProcessEnv, prefix: string) {
  const { endpoint, root } = store(env, prefix);
  const path = root + packKey;
  // Each empty disk pays for both discovery and download. Only simultaneous
  // lookups in this one recovery share the fetch.
  let loading: Promise<Objects> | undefined;
  const server = createServer(async (req, res) => {
    try {
      const url = new URL(req.url!, endpoint);
      assert.equal(url.origin, endpoint.origin);
      const key = url.pathname.startsWith(root)
        ? url.pathname.slice(root.length)
        : "";
      if (
        req.method === "GET" &&
        !url.search &&
        recordKey.test(key) &&
        !Object.keys(req.headers).some(
          (h) => h === "range" || h.startsWith("if-"),
        )
      ) {
        loading ??= (async () => {
          const response = await fetch(new URL(path, endpoint));
          if (!response.ok) {
            await response.body?.cancel();
            return new Map();
          }
          const [owner, bytes] = await Promise.all([
            readOwner(endpoint, root),
            boundedBody(response, maxBytes),
          ]);
          return decode(path, owner, bytes);
        })().catch(() => new Map());
        const hit = (await loading).get(key);
        if (hit) {
          res.writeHead(200, {
            "content-length": String(hit.entry.len),
            etag: hit.entry.etag,
            "last-modified": hit.entry.modified,
          });
          res.end(hit.data);
          return;
        }
      }
      // Relay the bounded gateway's wire headers and raw body together. R2
      // HEAD and ranged responses need their original lengths even with zero
      // downstream body bytes; converting a fetch Response can drop them.
      const remote = request(
        url,
        {
          method: req.method,
          headers: { ...req.headers, host: endpoint.host },
        },
        (response) => {
          res.writeHead(response.statusCode!, response.headers);
          response.on("error", (err) => res.destroy(err));
          response.pipe(res);
        },
      );
      remote.on("error", (err) => res.destroy(err));
      res.on("close", () => remote.destroy());
      req.pipe(remote);
    } catch (err) {
      res.destroy(err instanceof Error ? err : new Error(String(err)));
    }
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const port = (server.address() as AddressInfo).port;
  return {
    env: { ...env, LIMEBASE_STORAGE_ENDPOINT: "http://127.0.0.1:" + port },
    async stop() {
      const finished = once(server, "close");
      server.close();
      server.closeAllConnections();
      await finished;
    },
  };
}

export async function prepareRecoveryPack(
  env: NodeJS.ProcessEnv,
  prefix: string,
) {
  const { endpoint, bucket, root } = store(env, prefix);
  // Every list, GET and PUT is charged by the existing scoped gateway.
  const client = new S3Client({
    endpoint: endpoint.origin,
    region: "auto",
    forcePathStyle: true,
    maxAttempts: 1,
    credentials: {
      accessKeyId: "fixture-gateway",
      secretAccessKey: "fixture-gateway",
    },
  });
  const objects: Objects = new Map();
  let remaining = maxBytes - maxIndex - 36;
  let lastConfirmed = "";
  try {
    for (const dir of ["archive/through/", "commits/"]) {
      const listing = await client.send(
        new ListObjectsV2Command({
          Bucket: bucket,
          Prefix: prefix + "/" + dir,
          MaxKeys: maxPerDirectory,
        }),
      );
      const entries = listing.Contents ?? [];
      assert(entries.length <= maxPerDirectory);
      for (const object of entries) {
        assert(object.Key?.startsWith(prefix + "/" + dir));
        const key = object.Key!.slice(prefix.length + 1);
        assert(recordKey.test(key));
        const revision = key.slice(-20);
        if (dir === "commits/" && revision > lastConfirmed) break;
        if (dir === "archive/through/" && revision > lastConfirmed)
          lastConfirmed = revision;
        assert(object.Size !== undefined && object.Size > 0);
        if (object.Size > remaining) break;
        const response = await fetch(new URL(root + key, endpoint));
        const data = await boundedBody(response, object.Size);
        assert.equal(data.length, object.Size);
        const etag = response.headers.get("etag");
        const modified = response.headers.get("last-modified");
        assert(etag && modified);
        objects.set(key, {
          entry: { key, len: data.length, etag, modified },
          data,
        });
        remaining -= data.length;
      }
    }
    assert([...objects.keys()].some((k) => k.startsWith("commits/")));
    const path = root + packKey;
    const packed = encode(path, await readOwner(endpoint, root), objects);
    const written = await fetch(new URL(path, endpoint), {
      method: "PUT",
      headers: { "if-none-match": "*" },
      body: packed,
    });
    assert(
      written.ok,
      "could not create immutable recovery experiment pack (HTTP " +
        written.status +
        ")",
    );
    await written.body?.cancel();
  } finally {
    client.destroy();
  }
  return () => openOverlay(env, prefix);
}
