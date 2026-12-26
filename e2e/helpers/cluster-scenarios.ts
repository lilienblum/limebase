import assert from "node:assert/strict";
import { mkdir } from "node:fs/promises";
import { join } from "node:path";
import {
  authToken,
  binary,
  eventually,
  recoverWriter,
  testDatabase,
  workspace,
} from "./workspace";

export const selectNotes = "SELECT body FROM notes ORDER BY rowid";

// Reserve all addresses together so replacement nodes always get new origins.
export function nodeAddresses(count: number, database?: string) {
  const sockets = Array.from({ length: count }, () =>
    Bun.listen({ hostname: "127.0.0.1", port: 0, socket: { data() {} } }),
  );
  const addresses = sockets.map(
    (socket) =>
      `http://127.0.0.1:${socket.port}${database ? `/sql/${database}` : ""}`,
  );
  for (const socket of sockets) socket.stop(true);
  return addresses;
}

export async function clusterWorkspace(
  name: string,
  databases: string[] = [testDatabase],
  s3Env?: NodeJS.ProcessEnv,
  parentPrefix = "",
  executable = binary,
) {
  const prefix = parentPrefix + name + "-" + crypto.randomUUID();
  const env = s3Env ?? Bun.env;
  const room = await workspace(name, prefix, env, executable);
  const { root, start } = room;
  const store = s3Env
    ? ["--bucket"]
    : ["--archive-dir", join(root, "authoritative")];
  const nodeDir = (url: string) => join(root, new URL(url).port);
  const startNode = async (
    url: string,
    options: {
      env?: NodeJS.ProcessEnv;
      cwd?: string;
      writerUrl?: string;
    } = {},
  ) => {
    const cwd = options.cwd ?? nodeDir(url);
    await mkdir(cwd, { recursive: true });
    const node = await start(
      [
        ...store,
        ...databases.flatMap((name) => ["--database", name]),
        ...(options.writerUrl
          ? [
              "--primary-url",
              new URL(options.writerUrl).origin,
              ...(options.env?.HTTP_PROXY ? ["--peer-http1"] : []),
            ]
          : []),
      ],
      {
        cwd,
        listen: new URL(url).host,
        env: options.env ?? env,
      },
    );
    return { ...node, url };
  };
  const recover = async (cwd: string) => {
    for (const db of databases.length ? databases : [testDatabase]) {
      const flags = ["--storage-prefix", prefix, "--database", db];
      await recoverWriter(join(cwd, "replica"), flags, env, executable);
    }
  };
  return {
    [Symbol.asyncDispose]: room[Symbol.asyncDispose],
    start,
    startNode,
    recover,
    prefix,
    nodeDir,
    env,
  };
}

async function peerGet(url: string, route: string) {
  const response = await fetch(url + "/cluster/v1/" + route, {
    headers: { authorization: "Bearer " + authToken },
    signal: AbortSignal.timeout(2000),
  });
  assert.equal(response.status, 200);
  return response.json();
}

export async function advertisedPrimary(url: string): Promise<string | null> {
  const status = await peerGet(url, "status");
  if (status.write_ready) return url;
  return status.primary && status.primary.replace(/\/$/, "");
}

export async function appliedRevision(url: string): Promise<number | null> {
  const status = await peerGet(url, "status");
  return status.applied_revision;
}

export async function kvRevisions(origin: string, name: string) {
  const response = await fetch(`${origin}/cluster/v1/kv/${name}/status`, {
    headers: { authorization: "Bearer " + authToken },
    signal: AbortSignal.timeout(5000),
  });
  assert.equal(response.status, 200);
  const { applied_revision = null, archived_revision = null } =
    await response.json();
  assert(applied_revision === null || Number.isSafeInteger(applied_revision));
  assert(archived_revision === null || Number.isSafeInteger(archived_revision));
  return {
    applied_revision: Number(applied_revision),
    archived_revision: Number(archived_revision),
  };
}

export async function primaryOf(urls: string[]) {
  return eventually(async () => {
    const primaries = await Promise.all(urls.map(advertisedPrimary));
    const first = primaries[0];
    if (first === null) throw new Error("no cluster primary");
    assert(urls.includes(first));
    assert.equal((await fetch(first + "/ready/primary")).status, 204);
    assert.equal(new Set(primaries).size, 1);
    return first;
  }, 60_000);
}

export async function execute(
  url: string,
  sql: string,
  options: {
    read?: "replica";
    minimum?: string;
    baton?: string;
    timeoutMs?: number;
  } = {},
) {
  const base = url.replace(/\/$/, "");
  const database = options.read ? base + "-replica" : base;
  const response = await fetch(database + "/v1/pipeline", {
    method: "POST",
    redirect: "error",
    headers: {
      authorization: "Bearer " + authToken,
      "content-type": "application/json",
      ...(options.minimum && { "x-limebase-min-revision": options.minimum }),
    },
    body: JSON.stringify({
      baton: options.baton,
      requests: [{ type: "execute", stmt: { sql } }],
    }),
    signal: AbortSignal.timeout(options.timeoutMs ?? 30_000),
  });
  if (!response.ok)
    throw new Error(`HTTP ${response.status}: ${await response.text()}`);
  const {
    results: [entry],
    baton,
  } = await response.json();
  if (entry.type === "error")
    throw new Error(entry.error.code + ": " + entry.error.message);
  return {
    result: entry.response.result,
    baton,
    revision: response.headers.get("x-limebase-commit-revision"),
    id: response.headers.get("x-limebase-commit-id"),
  };
}

export async function expectNotes(
  url: string,
  expected: string[],
  local = false,
) {
  if (local) {
    const ready = await fetch(url + "/ready/local");
    if (ready.status !== 204)
      throw new Error(`HTTP ${ready.status}: local replica unavailable`);
  }
  const { result } = await execute(url, selectNotes, {
    read: local ? "replica" : undefined,
  });
  assert.deepEqual(
    result.rows,
    expected.map((value) => [{ type: "text", value }]),
  );
}
