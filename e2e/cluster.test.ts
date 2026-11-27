import { expect, onTestFinished, test } from "bun:test";
import { createClient } from "@libsql/client";
import { mkdir, rm } from "node:fs/promises";
import { join } from "node:path";
import { authToken, binary, key, workspace } from "./fixtures";

const replicationToken = "cluster-integration-test";
const selectNotes = "SELECT body FROM notes ORDER BY rowid";
const rustfs = Bun.env.LIMEBASE_TEST_CLUSTER_RUSTFS === "1";
const backend = rustfs ? "RustFS" : "filesystem";

// Reserve all addresses together so replacement nodes always get new origins.
function nodeAddresses(count: number) {
  const sockets = Array.from({ length: count }, () =>
    Bun.listen({ hostname: "127.0.0.1", port: 0, socket: { data() {} } }),
  );
  const addresses = sockets.map((socket) => `http://127.0.0.1:${socket.port}`);
  for (const socket of sockets) socket.stop(true);
  return addresses;
}

async function clusterWorkspace(name: string) {
  const prefix = name + "-" + crypto.randomUUID();
  const { root, start } = await workspace(name, prefix);
  if (rustfs) expect(new URL(Bun.env.AWS_ENDPOINT!).hostname).toBe("127.0.0.1");
  const store = rustfs ? ["--s3"] : ["--data-dir", join(root, "authoritative")];
  const nodeDir = (url: string) => join(root, new URL(url).port);
  const startNode = async (url: string, peers: string[] = []) => {
    const cwd = nodeDir(url);
    await mkdir(cwd, { recursive: true });
    const node = await start(
      [
        ...store,
        "--cluster-local-dir",
        join(cwd, "replica"),
        "--node-url",
        url,
        ...peers
          .filter((peer) => peer !== url)
          .flatMap((peer) => ["--peer", peer]),
      ],
      { cwd, listen: new URL(url).host, replicationToken },
    );
    return { ...node, url };
  };
  return { start, startNode, store, prefix, nodeDir };
}

async function eventually<T>(
  observe: () => Promise<T>,
  timeout = 20_000,
): Promise<T> {
  const deadline = performance.now() + timeout;
  for (;;) {
    try {
      return await observe();
    } catch (err) {
      if (performance.now() >= deadline) throw err;
      await Bun.sleep(100);
    }
  }
}

async function advertisedLeader(url: string): Promise<string | null> {
  const response = await fetch(url + "/cluster/v1/status", {
    headers: { authorization: "Bearer " + replicationToken },
    signal: AbortSignal.timeout(2000),
  });
  expect(response.status).toBe(200);
  const status = await response.json();
  expect(status.node).toBe(url + "/");
  return status.leader && status.leader.replace(/\/$/, "");
}

async function leaderOf(urls: string[]) {
  return eventually(async () => {
    const leaders = await Promise.all(urls.map(advertisedLeader));
    const first = leaders[0];
    if (first === null) throw new Error("no cluster leader");
    expect(urls).toContain(first);
    expect(new Set(leaders).size).toBe(1);
    return first;
  });
}

async function execute(
  url: string,
  sql: string,
  options: {
    read?: "local" | "replica";
    minimum?: string;
    baton?: string;
  } = {},
) {
  const response = await fetch(url + "/v3/pipeline", {
    method: "POST",
    headers: {
      authorization: "Bearer " + authToken,
      "content-type": "application/json",
      ...(options.read && { "x-limebase-read": options.read }),
      ...(options.minimum && { "x-limebase-min-revision": options.minimum }),
    },
    body: JSON.stringify({
      baton: options.baton,
      requests: [{ type: "execute", stmt: { sql } }],
    }),
    signal: AbortSignal.timeout(3000),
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
  };
}

async function expectNotes(url: string, expected: string[], local = false) {
  const { result } = await execute(url, selectNotes, {
    read: local ? "local" : undefined,
  });
  expect(result.rows).toEqual(
    expected.map((value) => [{ type: "text", value }]),
  );
}

test(`any node accepts SQL, serves replica reads, and survives loss of the writer (${backend})`, async () => {
  const { startNode } = await clusterWorkspace("cluster");
  const paths = ["/apps/lax/db", "/foobar", ""];
  const urls = nodeAddresses(3).map((origin, i) => origin + paths[i]);
  const nodes = await Promise.all(urls.map((url) => startNode(url, urls)));
  const leader = await leaderOf(urls);
  const writer = nodes.find((node) => node.url === leader)!;
  const followers = nodes.filter((node) => node.url !== leader);
  const [ingress, other] = followers;
  const client = createClient({ url: ingress.url + "/", authToken });
  onTestFinished(() => client.close());

  const unauthorized = await fetch(ingress.url + "/cluster/v1/status", {
    headers: { authorization: "Bearer " + authToken },
  });
  expect(unauthorized.status).toBe(401);
  const postQuery = (url: string, headers: Record<string, string>) =>
    fetch(url + "/v3/pipeline", {
      method: "POST",
      headers: { "content-type": "application/json", ...headers },
      body: JSON.stringify({
        requests: [{ type: "execute", stmt: { sql: "SELECT 1" } }],
      }),
    });
  expect(
    (
      await postQuery(ingress.url, {
        authorization: "Bearer " + replicationToken,
      })
    ).status,
  ).toBe(401);
  expect(
    (
      await postQuery(ingress.url, {
        authorization: "Bearer " + authToken,
        "x-limebase-forwarded": "1",
      })
    ).status,
  ).toBe(503);

  await client.execute("CREATE TABLE notes (body TEXT)");
  // A non-sticky load balancer can land each step of a transaction on a different node.
  const begin = await execute(ingress.url, "BEGIN IMMEDIATE");
  expect(begin.baton).toBeTruthy();
  const insert = await execute(
    other.url,
    "INSERT INTO notes VALUES ('replicated')",
    { baton: begin.baton },
  );
  expect(insert.baton).toBeTruthy();
  await execute(leader, "COMMIT", { baton: insert.baton });
  for (const url of urls) {
    await expectNotes(url, ["replicated"]);
    await eventually(() => expectNotes(url, ["replicated"], true));
    await expect(
      execute(url, "INSERT INTO notes VALUES ('illegal')", { read: "local" }),
    ).rejects.toThrow(/readonly|read.only|read replica/i);
  }

  // A local read transaction keeps its node and mode even when the next
  // request reaches another region without a read preference.
  const localTx = await execute(ingress.url, "BEGIN", { read: "local" });
  const read = await execute(other.url, selectNotes, { baton: localTx.baton });
  expect(read.result.rows).toEqual([[{ type: "text", value: "replicated" }]]);
  await expect(
    execute(leader, "INSERT INTO notes VALUES ('illegal')", {
      baton: read.baton,
    }),
  ).rejects.toThrow(/readonly|read.only|read replica/i);
  const oldStream = await execute(leader, "BEGIN");

  // Prevent either replica from applying the next commit. The replacement must recover it from the bucket.
  for (const follower of followers) follower.signal("SIGSTOP");
  try {
    await execute(leader, "INSERT INTO notes VALUES ('acknowledged')");
    await writer.stop("SIGKILL");
  } finally {
    for (const follower of followers) follower.signal("SIGCONT");
  }

  const nextLeader = await leaderOf(followers.map((node) => node.url));
  await expectNotes(ingress.url, ["replicated", "acknowledged"]);
  await client.execute("INSERT INTO notes VALUES ('after failover')");
  const finalRows = ["replicated", "acknowledged", "after failover"];
  expect(
    (await client.execute(selectNotes)).rows.map((row) => row.body),
  ).toEqual(finalRows);
  await eventually(() => expectNotes(other.url, finalRows, true));

  // The old writer rejoins from its own saved replica directory under its original address.
  await startNode(leader, urls);
  expect(await leaderOf(urls)).toBe(nextLeader);
  await expect(
    execute(ingress.url, "COMMIT", { baton: oldStream.baton }),
  ).rejects.toThrow(/baton/);
  await eventually(() => expectNotes(leader, finalRows, true));
  await expectNotes(leader, finalRows);
}, 90_000);

test(`peerless replacements recover one history after losing every server and its local disk (${backend})`, async () => {
  const { startNode, nodeDir, start, store, prefix } =
    await clusterWorkspace("cold-cluster");
  const urls = nodeAddresses(5);
  const originalUrls = urls.slice(0, 2);
  const replacementUrl = urls[2];
  const contenderUrls = urls.slice(3);
  const original = await Promise.all(
    originalUrls.map((url) => startNode(url, originalUrls)),
  );
  const leader = await leaderOf(originalUrls);
  const follower = original.find((node) => node.url !== leader)!;
  await execute(follower.url, "CREATE TABLE notes (body TEXT)");
  await execute(leader, "INSERT INTO notes VALUES ('before loss')");
  await eventually(() => expectNotes(follower.url, ["before loss"], true));
  const oldEpoch = (
    await Bun.$`${binary} epoch --prefix ${prefix} ${store}`
      .env({ ...Bun.env, LIMEBASE_ENCRYPTION_KEY: key.toHex() })
      .text()
  ).trim();

  // The last acknowledged write reaches the bucket while its only follower is paused.
  follower.signal("SIGSTOP");
  await execute(leader, "INSERT INTO notes VALUES ('acknowledged at crash')");
  await Promise.all(original.map((node) => node.stop("SIGKILL")));
  await Promise.all(
    originalUrls.map((url) => rm(nodeDir(url), { recursive: true })),
  );

  // A lone node has no live peer or local SQL state to recover from.
  const acknowledged = ["before loss", "acknowledged at crash"];
  const replacement = await startNode(replacementUrl);
  try {
    await expectNotes(replacement.url, acknowledged, true);
  } catch (err) {
    if (!(err instanceof Error && /^HTTP 503/.test(err.message))) throw err;
  }
  expect(await leaderOf([replacement.url])).toBe(replacement.url);
  await expectNotes(replacement.url, acknowledged);
  await execute(replacement.url, "INSERT INTO notes VALUES ('after recovery')");
  const recovered = [...acknowledged, "after recovery"];
  await eventually(() => expectNotes(replacement.url, recovered, true));
  await expect(start([...store, "--primary-epoch", oldEpoch])).rejects.toThrow(
    /epoch is no longer current/,
  );
  await replacement.stop("SIGKILL");
  await rm(nodeDir(replacement.url), { recursive: true });

  // Two peerless nodes now race to replace it, both starting from the same bucket.
  const cold = await Promise.all(contenderUrls.map((url) => startNode(url)));
  const winner = await eventually(async () => {
    const leaders = await Promise.all(
      cold.map((node) => advertisedLeader(node.url)),
    );
    const elected = cold.filter((node, i) => node.url === leaders[i]);
    expect(elected).toHaveLength(1);
    return elected[0];
  });
  const contender = cold.find((node) => node !== winner)!;
  await expectNotes(winner.url, recovered);
  await Promise.all(
    cold.map((node) =>
      eventually(() => expectNotes(node.url, recovered, true)),
    ),
  );
  await expect(
    execute(contender.url, "INSERT INTO notes VALUES ('fork')"),
  ).rejects.toThrow(/^HTTP 503/);
  await execute(winner.url, "INSERT INTO notes VALUES ('after takeover')");
  await expectNotes(winner.url, [...recovered, "after takeover"]);
}, 90_000);

test.skipIf(!rustfs)(
  "one load-balanced SQL endpoint serves replica reads while RustFS is stopped",
  async () => {
    const { getContainerRuntimeClient } = await import("testcontainers");
    const docker = (await getContainerRuntimeClient()).container;
    const containerId = Bun.env.LIMEBASE_TEST_RUSTFS_CONTAINER!;
    expect(containerId).toMatch(/^[a-f0-9]{64}$/);
    const rustfsContainer = docker.getById(containerId);
    const info = await docker.inspect(rustfsContainer);
    expect(Bun.env.AWS_ACCESS_KEY_ID).toMatch(/^[a-f0-9]{20}$/);
    expect(info.Config.Labels["limebase.test.rustfs"]).toBe(
      Bun.env.AWS_ACCESS_KEY_ID!,
    );
    const endpoint = new URL(Bun.env.AWS_ENDPOINT!);
    expect(info.NetworkSettings.Ports["9000/tcp"]).toContainEqual({
      HostIp: endpoint.hostname,
      HostPort: endpoint.port,
    });

    const { startNode } = await clusterWorkspace("cluster-bucket-outage");
    const urls = nodeAddresses(2).map(
      (origin, i) => origin + `/members/${i}/db`,
    );
    await Promise.all(urls.map((url) => startNode(url, urls)));
    await leaderOf(urls);

    // One pool checks one path for every request. It forwards the client's
    // headers and never examines the SQL or retries a failed mutation.
    let cursor = 0;
    const routed = new Set<string>();
    const ingress = Bun.serve({
      hostname: "127.0.0.1",
      port: 0,
      async fetch(request) {
        const healthy = (
          await Promise.all(
            urls.map(async (url) => {
              try {
                const health = await fetch(url + "/ready", {
                  signal: AbortSignal.timeout(2000),
                });
                return health.status === 204 ? url : null;
              } catch {
                return null;
              }
            }),
          )
        ).filter((url) => url !== null);
        if (healthy.length === 0)
          return new Response("no healthy upstream", { status: 502 });
        const backend = healthy[cursor++ % healthy.length];
        routed.add(backend);
        return fetch(
          new Request(backend + new URL(request.url).pathname, request),
        );
      },
    });
    onTestFinished(() => ingress.stop(true));
    const url = ingress.url.origin;
    await execute(url, "CREATE TABLE notes (body TEXT)");
    const { revision } = await execute(
      url,
      "INSERT INTO notes VALUES ('durable')",
    );
    expect(revision).toMatch(/^[1-9][0-9]*$/);
    await Promise.all(
      urls.map((node) =>
        eventually(() => expectNotes(node, ["durable"], true)),
      ),
    );

    await docker.stop(rustfsContainer, { timeout: 1000 });
    try {
      expect((await docker.inspect(rustfsContainer)).State.Running).toBe(false);
      await eventually(async () => {
        for (const node of urls) {
          expect(await advertisedLeader(node)).toBeNull();
          const leader = await fetch(node + "/ready/leader", {
            signal: AbortSignal.timeout(3000),
          });
          expect(leader.status).toBe(503);
        }
      }, 30_000);

      routed.clear();
      for (let i = 0; i < urls.length; i++) {
        const { result } = await execute(url, selectNotes, {
          read: "replica",
          minimum: revision!,
        });
        expect(result.rows).toEqual([[{ type: "text", value: "durable" }]]);
      }
      expect(routed).toEqual(new Set(urls));
      await expect(
        execute(url, "INSERT INTO notes VALUES ('offline')"),
      ).rejects.toThrow(/^HTTP 503:/);
      await expect(execute(url, selectNotes)).rejects.toThrow(/^HTTP 503:/);
      await expect(
        execute(url, selectNotes, {
          read: "replica",
          minimum: "18446744073709551615",
        }),
      ).rejects.toThrow(/^HTTP 503:/);
    } finally {
      await docker.start(rustfsContainer);
    }

    await eventually(() => expectNotes(url, ["durable"]), 30_000);
    await execute(url, "INSERT INTO notes VALUES ('recovered')");
    await expectNotes(url, ["durable", "recovered"]);
  },
  90_000,
);
