import { expect } from "bun:test";
import { Database as SQLite } from "bun:sqlite";
import { ListObjectsV2Command, type S3Client } from "@aws-sdk/client-s3";
import { readdir, rename, unlink } from "node:fs/promises";
import { once } from "node:events";
import { createServer, request } from "node:http";
import { join } from "node:path";
import { execute } from "./cluster-scenarios";
import { binary, encryptionKey, eventually, workspace } from "./fixtures";

type RequestInfo = {
  path: string;
  method: string;
};

// Hold either a request before RustFS receives it, or a successful reply before
// the CLI receives it. Both windows are deterministic even on a fast machine.
async function transferProxy(endpoint: string) {
  const destination = new URL(endpoint);
  if (destination.protocol !== "http:")
    throw new Error("expected an HTTP transfer destination");
  const seen: RequestInfo[] = [];
  let pause:
    ((event: RequestInfo, after: boolean) => Promise<boolean>) | undefined;
  const proxy = createServer(async (req, res) => {
    const url = URL.parse(req.url ?? "", destination);
    if (!url || url.origin !== destination.origin) {
      res.writeHead(403).end();
      return;
    }
    const event = {
      method: req.method!,
      path: url.pathname,
    };
    seen.push(event);
    if (await pause?.(event, false)) {
      res.writeHead(503).end();
      return;
    }
    const upstream = request(
      {
        hostname: destination.hostname,
        port: destination.port,
        path: url.pathname + url.search,
        method: req.method,
        headers: req.headers,
      },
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

export async function verifyTransferResume(fixture: {
  s3: S3Client;
  env: NodeJS.ProcessEnv;
  bucket: string;
  parentPrefix: string;
}) {
  const { bucket, s3, env, parentPrefix } = fixture;
  const { root, start } = await workspace("transfer-resume", null);
  const source = join(root, "source.db"),
    out = join(root, "debug.sqlite");
  const prefix = parentPrefix + "transfer-resume";
  const proxy = await transferProxy(env.LIMEBASE_STORAGE_ENDPOINT!);
  const cliEnv = {
    ...env,
    LIMEBASE_STORAGE_ENDPOINT: proxy.url,
    LIMEBASE_ENCRYPTION_KEY: encryptionKey,
  };
  const disk = join(root, "primary");
  const storage = [
    "--bucket",
    "--storage-prefix",
    prefix,
    "--database",
    "main",
  ];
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
          /in use|locked|progress|running|busy|active|temporarily unavailable|would block/i,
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
        "CREATE TABLE notes(label TEXT); INSERT INTO notes VALUES ('at import'); CREATE TABLE archive(data BLOB); INSERT INTO archive VALUES(randomblob(10000000))",
      );
      expected = digest(input);
    } finally {
      input.close();
    }

    const importing = ["import", "--dir", disk, source];
    const ledger = prefix + "/sql/main/archive/native-v1/";
    const confirmations = async () =>
      (
        await s3.send(
          new ListObjectsV2Command({
            Bucket: bucket,
            Prefix: ledger + "through/",
          }),
        )
      ).Contents?.map((entry) => entry.Key) ?? [];
    const part = (r: RequestInfo, method: string) =>
      r.method === method && r.path.includes(ledger + "data/");
    const secondPart = (r: RequestInfo, method: string) =>
      part(r, method) && r.path.endsWith("-00000000000000000001");

    // The first checkpoint part reached storage. The confirmation has not.
    await interrupt(
      proxy.block((r) => secondPart(r, "PUT")),
      importing,
      true,
    );
    expect(await readdir(disk)).toEqual(["sql"]);
    expect(
      await Bun.file(join(disk, "sql", "main", "data", "main.db")).exists(),
    ).toBe(true);
    expect(await confirmations()).toHaveLength(0);
    const otherPrefix = prefix + "-other";
    const other =
      await Bun.$`${binary} ${importing} --bucket --storage-prefix ${otherPrefix} --database main`
        .env(cliEnv)
        .quiet()
        .nothrow();
    expect(other.exitCode).not.toBe(0);
    const untouched = await s3.send(
      new ListObjectsV2Command({ Bucket: bucket, Prefix: otherPrefix + "/" }),
    );
    expect(untouched.Contents ?? []).toHaveLength(0);
    expect(
      proxy.seen.some(
        (r) => part(r, "PUT") && r.path.endsWith("-00000000000000000000"),
      ),
    ).toBe(true);
    const changed = new SQLite(source);
    changed.exec("UPDATE notes SET label='edited source'");
    changed.close();
    const moved = join(root, "moved.db");
    await rename(source, moved);

    // Lose the response to the immutable first confirmation. The CLI retry
    // must use the same local receipt, even though the input has moved away.
    const first = ledger + "through/00000000000000000001";
    await interrupt(
      proxy.block((r) => r.method === "PUT" && r.path.endsWith(first), true),
      importing,
    );
    expect(await confirmations()).toEqual([first]);
    const localFlags = ["--dir", disk, "--database", "main"];
    // The writer accepts further SQL while the import receipt is waiting for
    // confirmation. The retry must recognize its receipt in the longer backup.
    const writer = await start([...storage, "--dir", disk], { env: cliEnv });
    await eventually(async () =>
      expect((await fetch(writer.url + "/ready/primary")).status).toBe(204),
    );
    await execute(writer.url, "INSERT INTO notes VALUES ('before retry')");
    await writer.stop();
    proxy.seen.length = 0;
    await run(...importing);
    expect(await confirmations()).toEqual([
      first,
      ledger + "through/00000000000000000002",
    ]);
    expect(
      proxy.seen.some(
        (r) => part(r, "PUT") && r.path.includes("/data/00000000000000000001-"),
      ),
    ).toBe(false);
    const read = async (sql: string) =>
      JSON.parse((await run("query", sql)).text()).rows;
    expect(await read("SELECT label FROM notes ORDER BY rowid")).toEqual([
      ["at import"],
      ["before retry"],
    ]);

    // Killing a remote dump before the restore completes must leave its final
    // pathname vacant. A local write after that interruption is still usable.
    const dumping = ["dump", out];
    await interrupt(
      proxy.block((r) => secondPart(r, "GET")),
      dumping,
    );
    expect(await Bun.file(out).exists()).toBe(false);
    await Bun.$`${binary} query ${localFlags} ${"UPDATE notes SET label='new local revision' WHERE rowid=1"}`
      .env(cliEnv)
      .quiet();
    await Bun.write(out, "keep my file");
    await expect(run(...dumping)).rejects.toThrow();
    expect(await Bun.file(out).text()).toBe("keep my file");
    await unlink(out);
    await run(...dumping);
    const local = new SQLite(out, { readonly: true });
    try {
      expect(local.query("PRAGMA integrity_check").values()).toEqual([["ok"]]);
      expect(
        local.query("SELECT label FROM notes ORDER BY rowid").values(),
      ).toEqual([["at import"], ["before retry"]]);
      expect(digest(local)).toBe(expected);
    } finally {
      local.close();
    }
    const current =
      await Bun.$`${binary} query ${localFlags} ${"SELECT label FROM notes ORDER BY rowid"}`
        .env(cliEnv)
        .quiet();
    expect(JSON.parse(current.text()).rows).toEqual([
      ["new local revision"],
      ["before retry"],
    ]);
    expect((await readdir(root)).sort()).toEqual([
      "debug.sqlite",
      "moved.db",
      "primary",
    ]);
  } finally {
    await proxy.close();
  }
}
