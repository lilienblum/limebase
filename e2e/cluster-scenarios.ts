import { expect } from "bun:test";
import { mkdir } from "node:fs/promises";
import { join } from "node:path";
import {
  authToken,
  binary,
  eventually,
  recoverWriter,
  workspace,
} from "./fixtures";

const replicationToken = "cluster-integration-test";
export const selectNotes = "SELECT body FROM notes ORDER BY rowid";

// Reserve all addresses together so replacement nodes always get new origins.
export function nodeAddresses(count: number) {
  const sockets = Array.from({ length: count }, () =>
    Bun.listen({ hostname: "127.0.0.1", port: 0, socket: { data() {} } }),
  );
  const addresses = sockets.map((socket) => `http://127.0.0.1:${socket.port}`);
  for (const socket of sockets) socket.stop(true);
  return addresses;
}

export async function clusterWorkspace(
  name: string,
  databases: string[] = [],
  s3Env?: NodeJS.ProcessEnv,
  parentPrefix = "",
  executable = binary,
) {
  const prefix = parentPrefix + name + "-" + crypto.randomUUID();
  const env = s3Env ?? Bun.env;
  const { root, start } = await workspace(name, prefix, env, executable);
  const store = s3Env ? ["--s3"] : ["--data-dir", join(root, "authoritative")];
  const nodeDir = (url: string) => join(root, new URL(url).port);
  const startNode = async (
    url: string,
    options: {
      listen?: string;
      env?: NodeJS.ProcessEnv;
      cwd?: string;
      writerUrl?: string;
      peers?: string[];
    } = {},
  ) => {
    const cwd = options.cwd ?? nodeDir(url);
    await mkdir(cwd, { recursive: true });
    const node = await start(
      [
        ...store,
        ...databases.flatMap((name) => ["--database", name]),
        "--node-url",
        url,
        ...(options.peers ?? []).flatMap((peer) => ["--peer", peer]),
        ...(options.writerUrl ? ["--writer-url", options.writerUrl] : []),
      ],
      {
        cwd,
        listen: options.listen ?? new URL(url).host,
        replicationToken,
        env: options.env ?? env,
      },
    );
    return { ...node, url };
  };
  const recover = async (url: string, cwd: string) => {
    for (const db of databases.length ? databases : [null]) {
      const flags = [
        ...store,
        "--storage-prefix",
        prefix,
        ...(db ? ["--database", db] : []),
      ];
      await recoverWriter(url, join(cwd, "replica"), flags, env, executable);
    }
  };
  return { start, startNode, recover, store, prefix, nodeDir, env };
}

async function peerGet(url: string, route: string) {
  const response = await fetch(url + "/cluster/v1/" + route, {
    headers: { authorization: "Bearer " + replicationToken },
    signal: AbortSignal.timeout(2000),
  });
  expect(response.status).toBe(200);
  return response.json();
}

export async function advertisedPrimary(url: string): Promise<string | null> {
  const status = await peerGet(url, "status");
  expect(status.node).toBe(url + "/");
  return status.primary && status.primary.replace(/\/$/, "");
}

export async function appliedRevision(
  url: string,
  advertisedUrl = url,
): Promise<number | null> {
  const status = await peerGet(url, "status");
  expect(status.node).toBe(advertisedUrl + "/");
  return status.applied_revision;
}

export async function primaryOf(urls: string[]) {
  return eventually(async () => {
    const primaries = await Promise.all(urls.map(advertisedPrimary));
    const first = primaries[0];
    if (first === null) throw new Error("no cluster primary");
    expect(urls).toContain(first);
    expect((await fetch(first + "/ready/primary")).status).toBe(204);
    expect(new Set(primaries).size).toBe(1);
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
  const database = options.read ? `${url}/${options.read}` : url;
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
  expect(result.rows).toEqual(
    expected.map((value) => [{ type: "text", value }]),
  );
}
