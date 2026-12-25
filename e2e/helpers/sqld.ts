import assert from "node:assert/strict";
import { mkdir, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createClient } from "@libsql/client/http";
import { nodeAddresses } from "./cluster-scenarios";
import { eventually } from "./workspace";

async function fullfsyncExtension(dir: string) {
  assert.equal(process.platform, "darwin", "--libsql-fullfsync requires macOS");
  const extensions = join(dir, "extensions");
  await mkdir(extensions);
  const name = "fullfsync.dylib";
  const library = join(extensions, name);
  const source = join(import.meta.dir, "sqld-fullfsync.c");
  await Bun.$`cc -dynamiclib -Os ${source} -o ${library}`.quiet();
  const digest = new Bun.CryptoHasher("sha256")
    .update(await Bun.file(library).bytes())
    .digest("hex");
  await Bun.write(join(extensions, "trusted.lst"), `${digest}  ${name}\n`);
  return ["--extensions-path", extensions];
}

export async function withSqld(
  binary: string,
  run: (primary: string, replica: string) => Promise<void>,
  { fullfsync = false } = {},
) {
  const [primary, admin, grpc, replica, replicaAdmin] = nodeAddresses(5);
  const dir = await mkdtemp(join(tmpdir(), "limebase-sqld-"));
  const nodes: Bun.Subprocess[] = [];
  function start(
    name: string,
    httpUrl: string,
    adminUrl: string,
    args: string[],
  ) {
    const child = Bun.spawn(
      [
        resolve(binary),
        "--db-path",
        join(dir, name),
        "--http-listen-addr",
        new URL(httpUrl).host,
        "--admin-listen-addr",
        new URL(adminUrl).host,
        "--no-welcome",
        ...args,
      ],
      {
        cwd: dir,
        stdout: "ignore",
        stderr: "inherit",
        env: {
          HOME: dir,
          PATH: Bun.env.PATH,
          SQLD_DISABLE_NAMESPACES: "true",
          RUST_LOG: "error",
        },
      },
    );
    nodes.push(child);
  }
  const client = createClient({ url: primary });
  try {
    const extensionArgs = fullfsync ? await fullfsyncExtension(dir) : [];
    start("primary", primary, admin, [
      "--grpc-listen-addr",
      new URL(grpc).host,
      ...extensionArgs,
    ]);
    await eventually(() => client.execute("SELECT 1"));
    const config = admin + "/v1/namespaces/default/config";
    const current = await fetch(config);
    assert(current.ok);
    const updated = await fetch(config, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        ...(await current.json()),
        durability_mode: "strong",
      }),
    });
    assert(updated.ok);
    assert.equal(
      (await client.execute("PRAGMA journal_mode")).rows[0][0],
      "wal",
    );
    const tx = await client.transaction("write");
    try {
      const settings = await tx.execute(
        "SELECT synchronous, fullfsync FROM pragma_synchronous, pragma_fullfsync",
      );
      assert.deepEqual(Array.from(settings.rows[0]), [2, Number(fullfsync)]);
      await tx.rollback();
    } finally {
      tx.close();
    }
    console.error(`sqld WAL, synchronous=FULL, fullfsync=${Number(fullfsync)}`);
    start("replica", replica, replicaAdmin, [
      "--primary-grpc-url",
      grpc,
      ...extensionArgs,
    ]);
    await run(primary, replica);
    // Read the final ledger from the replica while the primary is stopped.
    const sql = "SELECT count(*), min(id), max(id), sum(cents) FROM orders";
    const expected = await client.execute(sql);
    const local = createClient({
      url: replica,
      fetch: (input: Request) =>
        fetch(input, { signal: AbortSignal.timeout(5000) }),
    });
    nodes[0].kill("SIGSTOP");
    try {
      const actual = await local.execute(sql);
      assert.deepEqual(
        Array.from(actual.rows[0]),
        Array.from(expected.rows[0]),
      );
    } finally {
      nodes[0].kill("SIGCONT");
      local.close();
    }
  } finally {
    client.close();
    for (const node of nodes.reverse()) {
      node.kill();
      const timeout = setTimeout(() => node.kill("SIGKILL"), 5000);
      try {
        await node.exited;
      } finally {
        clearTimeout(timeout);
      }
    }
    await rm(dir, { recursive: true, force: true });
  }
}
