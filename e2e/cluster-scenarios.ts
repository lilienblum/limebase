import { expect, onTestFinished, test } from "bun:test";
import { createClient } from "@libsql/client";
import { mkdir, rm } from "node:fs/promises";
import { join } from "node:path";
import { authToken, binary, eventually, key, workspace } from "./fixtures";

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
) {
  const prefix = parentPrefix + name + "-" + crypto.randomUUID();
  const env = s3Env ?? Bun.env;
  const { root, start } = await workspace(name, prefix, env);
  const store = s3Env ? ["--s3"] : ["--data-dir", join(root, "authoritative")];
  const nodeDir = (url: string) => join(root, new URL(url).port);
  const startNode = async (
    url: string,
    peers: string[] = [],
    listen = new URL(url).host,
  ) => {
    const cwd = nodeDir(url);
    await mkdir(cwd, { recursive: true });
    const node = await start(
      [
        ...store,
        ...databases.flatMap((name) => ["--database", name]),
        "--cluster-local-dir",
        join(cwd, "replica"),
        "--node-url",
        url,
        ...peers
          .filter((peer) => peer !== url)
          .flatMap((peer) => ["--peer", peer]),
      ],
      { cwd, listen, replicationToken },
    );
    return { ...node, url };
  };
  return { start, startNode, store, prefix, nodeDir, env };
}

export async function advertisedLeader(url: string): Promise<string | null> {
  const response = await fetch(url + "/cluster/v1/status", {
    headers: { authorization: "Bearer " + replicationToken },
    signal: AbortSignal.timeout(2000),
  });
  expect(response.status).toBe(200);
  const status = await response.json();
  expect(status.node).toBe(url + "/");
  return status.leader && status.leader.replace(/\/$/, "");
}

export async function leaderOf(urls: string[]) {
  return eventually(async () => {
    const leaders = await Promise.all(urls.map(advertisedLeader));
    const first = leaders[0];
    if (first === null) throw new Error("no cluster leader");
    expect(urls).toContain(first);
    expect(new Set(leaders).size).toBe(1);
    return first;
  }, 60_000);
}

export async function execute(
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
    signal: AbortSignal.timeout(30_000),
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

export async function expectNotes(
  url: string,
  expected: string[],
  local = false,
) {
  const { result } = await execute(url, selectNotes, {
    read: local ? "local" : undefined,
  });
  expect(result.rows).toEqual(
    expected.map((value) => [{ type: "text", value }]),
  );
}

export function testCluster(
  createCluster: (
    name: string,
    databases?: string[],
  ) => ReturnType<typeof clusterWorkspace>,
) {
  test(`any node accepts SQL, serves replica reads, and survives loss of the writer`, async () => {
    const { startNode } = await createCluster("cluster");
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
        execute(url, "INSERT INTO notes VALUES ('illegal')", {
          read: "local",
        }),
      ).rejects.toThrow(/readonly|read.only|read replica/i);
    }

    // A local read transaction keeps its node and mode even when the next
    // request reaches another region without a read preference.
    const localTx = await execute(ingress.url, "BEGIN", { read: "local" });
    const read = await execute(other.url, selectNotes, {
      baton: localTx.baton,
    });
    expect(read.result.rows).toEqual([[{ type: "text", value: "replicated" }]]);
    await expect(
      execute(leader, "INSERT INTO notes VALUES ('illegal')", {
        baton: read.baton,
      }),
    ).rejects.toThrow(/readonly|read.only|read replica/i);
    let oldBaton: string;

    // Prevent either replica from applying the next commit. The replacement must recover it from the bucket.
    for (const follower of followers) follower.signal("SIGSTOP");
    try {
      await execute(leader, "INSERT INTO notes VALUES ('acknowledged')");
      const pending = await execute(leader, "BEGIN IMMEDIATE");
      const uncommitted = await execute(
        leader,
        "INSERT INTO notes VALUES ('uncommitted at crash')",
        { baton: pending.baton },
      );
      oldBaton = uncommitted.baton;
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
      execute(ingress.url, "COMMIT", { baton: oldBaton }),
    ).rejects.toThrow(/baton/);
    await eventually(() => expectNotes(leader, finalRows, true));
    await expectNotes(leader, finalRows);
  }, 300_000);

  test(`peerless replacements recover one history after losing every server and its local disk`, async () => {
    const { startNode, nodeDir, start, store, prefix, env } =
      await createCluster("cold-cluster");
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
        .env({ ...env, LIMEBASE_ENCRYPTION_KEY: key.toHex() })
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
    await execute(
      replacement.url,
      "INSERT INTO notes VALUES ('after recovery')",
    );
    const recovered = [...acknowledged, "after recovery"];
    await eventually(() => expectNotes(replacement.url, recovered, true));
    await expect(
      start([...store, "--primary-epoch", oldEpoch]),
    ).rejects.toThrow(/epoch is no longer current/);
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
  }, 300_000);

  test("named databases keep concurrent transactions isolated across failover", async () => {
    const names = ["orders", "reports"];
    const { startNode } = await createCluster("named-recovery", names);
    const [west, east, fresh] = nodeAddresses(3).map(
      (base, i) => base + `/apps/${i}/db`,
    );
    const peers = [west, east];
    const nodes = await Promise.all(peers.map((url) => startNode(url, peers)));
    const db = (member: string, name: string) => member + "/databases/" + name;
    for (const name of names) {
      const urls = peers.map((member) => db(member, name));
      const leader = await leaderOf(urls);
      const other = urls.find((url) => url !== leader)!;
      await execute(other, "CREATE TABLE notes (body TEXT)");
      await execute(other, `INSERT INTO notes VALUES ('${name}')`);
      await eventually(() => expectNotes(other, [name], true));
    }
    const orders = db(west, "orders");
    const remoteOrders = db(east, "orders");
    const tx = await execute(orders, "BEGIN IMMEDIATE");
    const staged = await execute(
      remoteOrders,
      "INSERT INTO notes VALUES ('placed')",
      { baton: tx.baton },
    );
    await expect(
      execute(db(east, "reports"), "COMMIT", { baton: staged.baton }),
    ).rejects.toThrow(/baton/i);
    await expect(
      execute(orders, "INSERT INTO notes VALUES ('blocked')"),
    ).rejects.toThrow(/busy/i);
    await execute(
      db(east, "reports"),
      "INSERT INTO notes VALUES ('independent')",
    );

    // Two ingress nodes race to consume the same one-use transaction handle.
    const commits = await Promise.allSettled(
      [orders, remoteOrders].map((url) =>
        execute(url, "COMMIT", { baton: staged.baton }),
      ),
    );
    expect(commits.filter((c) => c.status === "fulfilled")).toHaveLength(1);
    const rejected = commits.find((c) => c.status === "rejected");
    expect(rejected?.reason.message).toMatch(/^HTTP 400: .*baton/i);

    await eventually(() => expectNotes(orders, ["orders", "placed"], true));
    const pinned = await execute(orders, "BEGIN", { read: "local" });
    const later = await execute(
      remoteOrders,
      "INSERT INTO notes VALUES ('later')",
    );
    expect(later.revision).toMatch(/^[1-9][0-9]*$/);
    await eventually(() =>
      execute(orders, selectNotes, {
        read: "local",
        minimum: later.revision!,
      }),
    );
    await expect(
      execute(remoteOrders, selectNotes, {
        baton: pinned.baton,
        minimum: later.revision!,
      }),
    ).rejects.toThrow(/^HTTP 409:/);
    const snapshot = await execute(remoteOrders, selectNotes, {
      baton: pinned.baton,
    });
    expect(snapshot.result.rows).toEqual(
      ["orders", "placed"].map((value) => [{ type: "text", value }]),
    );
    await execute(orders, "ROLLBACK", { baton: snapshot.baton });

    await Promise.all(nodes.map((node) => node.stop("SIGKILL")));
    await startNode(fresh);
    for (const name of names) {
      const url = db(fresh, name);
      const durable =
        name === "orders"
          ? ["orders", "placed", "later"]
          : ["reports", "independent"];
      await leaderOf([url]);
      await expectNotes(url, durable);
      await execute(url, "INSERT INTO notes VALUES ('recovered')");
      await eventually(() => expectNotes(url, [...durable, "recovered"], true));
    }
  }, 300_000);
}
