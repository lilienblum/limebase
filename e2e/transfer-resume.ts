import { expect, test } from "bun:test";
import { Database as SQLite } from "bun:sqlite";
import {
  AbortMultipartUploadCommand,
  ListMultipartUploadsCommand,
  ListObjectsV2Command,
  ListPartsCommand,
  type S3Client,
} from "@aws-sdk/client-s3";
import { link, readdir, rename, unlink } from "node:fs/promises";
import { once } from "node:events";
import { createServer, request } from "node:http";
import { join } from "node:path";
import { binary, encryptionKey, workspace } from "./fixtures";

type RequestInfo = {
  path: string;
  method: string;
  part: string | null;
  upload: string | null;
  range: string | null;
};

// Hold either a request before RustFS receives it, or a successful reply before
// the CLI receives it. Both windows are deterministic even on a fast machine.
async function transferProxy(endpoint: string) {
  const seen: RequestInfo[] = [];
  let pause:
    ((event: RequestInfo, after: boolean) => Promise<boolean>) | undefined;
  const proxy = createServer(async (req, res) => {
    const url = new URL(req.url!, endpoint);
    const event = {
      method: req.method!,
      path: url.pathname,
      part: url.searchParams.get("partNumber"),
      upload: url.searchParams.get("uploadId"),
      range: req.headers.range ?? null,
    };
    seen.push(event);
    if (await pause?.(event, false)) {
      res.writeHead(503).end();
      return;
    }
    const upstream = request(
      url,
      { method: req.method, headers: req.headers },
      async (reply) => {
        const status = reply.statusCode!;
        if (status >= 200 && status < 300 && (await pause?.(event, true))) {
          reply.resume();
          res.writeHead(503).end();
          return;
        }
        res.writeHead(status, reply.headers);
        reply.pipe(res);
      },
    );
    upstream.on("error", () => res.destroy());
    req.pipe(upstream);
  });
  proxy.listen(0, "127.0.0.1");
  await once(proxy, "listening");
  const address = proxy.address();
  if (typeof address !== "object" || !address)
    throw Error("missing proxy address");
  return {
    url: "http://127.0.0.1:" + address.port,
    seen,
    close: () => {
      const closed = once(proxy, "close");
      proxy.close();
      proxy.closeAllConnections();
      return closed;
    },
    block(matches: (event: RequestInfo) => boolean, after = false) {
      const reached = Promise.withResolvers<RequestInfo>();
      const release = Promise.withResolvers<void>();
      pause = async (event, forwarded) => {
        if (forwarded !== after || !matches(event)) return false;
        reached.resolve(event);
        await release.promise;
        return true;
      };
      return {
        reached: reached.promise,
        release() {
          pause = undefined;
          release.resolve();
        },
      };
    },
  };
}

export function testTransferResume(
  fixture: () => {
    s3: S3Client;
    env: NodeJS.ProcessEnv;
    bucket: string;
    parentPrefix: string;
  },
) {
  test("SIGKILL resumes multipart import and ranged dump at their pinned snapshots", async () => {
    const { bucket, s3, env, parentPrefix } = fixture();
    const { root } = await workspace("transfer-resume");
    const source = join(root, "source.db"),
      out = join(root, "debug.sqlite");
    const prefix = parentPrefix + "transfer-resume";
    const proxy = await transferProxy(env.LIMEBASE_STORAGE_ENDPOINT!);
    const cliEnv = {
      ...env,
      LIMEBASE_STORAGE_ENDPOINT: proxy.url,
      LIMEBASE_ENCRYPTION_KEY: encryptionKey,
    };
    const storage = ["--s3", "--storage-prefix", prefix];
    const run = async (...args: string[]) =>
      Bun.$`${binary} ${args} ${storage}`.env(cliEnv).quiet();
    const interrupt = async (
      gate: ReturnType<typeof proxy.block>,
      args: string[],
      checkLock = false,
    ) => {
      const child = Bun.spawn([binary, ...args, ...storage], {
        env: cliEnv,
        stdout: "ignore",
        stderr: "pipe",
        timeout: 60_000,
        killSignal: "SIGKILL",
      });
      const log = new Response(child.stderr).text();
      try {
        const held = await Promise.race([
          gate.reached,
          child.exited.then(async (status) => {
            throw Error(`CLI exited before fault (${status}): ${await log}`);
          }),
        ]);
        if (checkLock) {
          const other = Bun.spawn([binary, ...args, ...storage], {
            env: cliEnv,
            stdout: "ignore",
            stderr: "pipe",
            timeout: 10_000,
            killSignal: "SIGKILL",
          });
          const message = await new Response(other.stderr).text();
          expect(await other.exited).toBe(1);
          expect(message).toMatch(
            /in use|locked|progress|running|busy|active/i,
          );
        }
        return held;
      } finally {
        if (child.exitCode === null && child.signalCode === null)
          child.kill("SIGKILL");
        await child.exited;
        gate.release();
      }
    };

    function digest(db: SQLite) {
      const row = db
        .query<{ data: Uint8Array }, []>("SELECT data FROM archive")
        .get()!;
      return new Bun.CryptoHasher("sha256").update(row.data).digest("hex");
    }

    try {
      const input = new SQLite(source, { create: true });
      let expected: string;
      try {
        input.exec(
          "CREATE TABLE notes(label TEXT); INSERT INTO notes VALUES ('at import'); CREATE TABLE archive(data BLOB); INSERT INTO archive VALUES(randomblob(26214400))",
        );
        expected = digest(input);
      } finally {
        input.close();
      }

      const importing = ["import", source];
      const expired = await interrupt(
        proxy.block((r) => r.part === "1"),
        importing,
      );
      expect(expired.upload).toBeTruthy();
      await s3.send(
        new AbortMultipartUploadCommand({
          Bucket: bucket,
          Key: expired.path.slice(bucket.length + 2),
          UploadId: expired.upload!,
        }),
      );
      const part = await interrupt(
        proxy.block((r) => r.part === "2"),
        importing,
        true,
      );
      expect(part.upload).toBeTruthy();
      expect(part.upload).not.toBe(expired.upload);
      expect(
        proxy.seen.some((r) => r.part === "1" && r.upload === part.upload),
      ).toBe(true);
      const pending = await s3.send(
        new ListPartsCommand({
          Bucket: bucket,
          Key: part.path.slice(bucket.length + 2),
          UploadId: part.upload!,
        }),
      );
      expect(pending.Parts?.map((p) => p.PartNumber)).toEqual([1]);
      const slots = await s3.send(
        new ListObjectsV2Command({
          Bucket: bucket,
          Prefix: prefix + "/commits/",
        }),
      );
      expect(slots.KeyCount).toBe(0);

      const changed = new SQLite(source);
      changed.exec("UPDATE notes SET label = 'edited source'");
      changed.close();
      const moved = join(root, "moved.db");
      await rename(source, moved);
      const movedDb = new SQLite(moved, { readonly: true });
      try {
        expect(movedDb.query("SELECT label FROM notes").values()).toEqual([
          ["edited source"],
        ]);
      } finally {
        movedDb.close();
      }
      proxy.seen.length = 0;
      await interrupt(
        proxy.block(
          (r) => r.method === "POST" && r.upload === part.upload,
          true,
        ),
        importing,
      );
      const sent = proxy.seen.filter((r) => r.part !== null);
      expect(sent.some((r) => r.part === "2")).toBe(true);
      expect(
        sent.every((r) => r.part !== "1" && r.upload === part.upload),
      ).toBe(true);

      // Completion consumed the upload ID. Resume must discover the existing
      // encrypted image before trying to transfer it a second time.
      proxy.seen.length = 0;
      const slot =
        "/" + bucket + "/" + prefix + "/commits/00000000000000000001";
      await interrupt(
        proxy.block((r) => r.method === "PUT" && r.path === slot, true),
        importing,
      );
      expect(proxy.seen.some((r) => r.part !== null)).toBe(false);

      // The first slot is already durable, although the importing CLI never saw the reply.
      proxy.seen.length = 0;
      await run(...importing);
      expect(proxy.seen.some((r) => r.method === "PUT")).toBe(false);
      const uploads = await s3.send(
        new ListMultipartUploadsCommand({
          Bucket: bucket,
          Prefix: prefix + "/",
        }),
      );
      expect(uploads.Uploads ?? []).toHaveLength(0);
      expect(
        JSON.parse((await run("query", "SELECT label FROM notes")).text()).rows,
      ).toEqual([["at import"]]);

      const dumping = ["dump", out];
      const readsImage = (r: RequestInfo) =>
        r.method === "GET" && r.path.includes("/images/");
      const rangeStart = (r: RequestInfo) =>
        Number(r.range?.match(/^bytes=(\d+)-/)?.[1] ?? 0);
      const saved = 8 * 1024 * 1024;
      await interrupt(
        proxy.block((r) => readsImage(r) && rangeStart(r) >= saved),
        dumping,
        true,
      );
      expect(await Bun.file(out).exists()).toBe(false);

      await run("query", "UPDATE notes SET label = 'new revision'");
      await Bun.write(out, "keep my file");
      await expect(run(...dumping)).rejects.toThrow();
      expect(await Bun.file(out).text()).toBe("keep my file");
      await unlink(out);
      await link(join(out + ".limebase-dump", "dump.sqlite"), out);
      await expect(run(...dumping)).rejects.toThrow();
      await unlink(out);
      proxy.seen.length = 0;
      await run(...dumping);
      const ranges = proxy.seen.filter(readsImage);
      expect(ranges.some((r) => rangeStart(r) >= saved)).toBe(true);
      // Opening the pinned snapshot can reread its header. None of the saved
      // bulk bytes in the second 4 MiB chunk should cross the network again.
      for (const r of ranges) {
        const bounds = r.range?.match(/^bytes=(\d+)-(\d+)$/);
        expect(bounds).toBeTruthy();
        expect(
          Number(bounds![2]) < saved / 2 || Number(bounds![1]) >= saved,
        ).toBe(true);
      }
      const local = new SQLite(out, { readonly: true });
      try {
        expect(local.query("PRAGMA integrity_check").values()).toEqual([
          ["ok"],
        ]);
        expect(local.query("SELECT label FROM notes").values()).toEqual([
          ["at import"],
        ]);
        expect(digest(local)).toBe(expected);
      } finally {
        local.close();
      }
      expect(
        JSON.parse((await run("query", "SELECT label FROM notes")).text()).rows,
      ).toEqual([["new revision"]]);
      expect((await readdir(root)).sort()).toEqual([
        "debug.sqlite",
        "moved.db",
      ]);
    } finally {
      await proxy.close();
    }
  }, 180_000);
}
