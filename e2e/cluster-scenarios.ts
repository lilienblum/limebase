import { expect, test } from "bun:test";
import { mkdir, rm } from "node:fs/promises";
import { join } from "node:path";
import { authToken, binary, eventually, workspace } from "./fixtures";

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
      preferredLeaders?: string[];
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
        ...(options.preferredLeaders ?? []).flatMap((leader) => [
          "--preferred-leader",
          leader,
        ]),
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
  return { start, startNode, store, prefix, nodeDir, env };
}

async function peerGet(url: string, route: string) {
  const response = await fetch(url + "/cluster/v1/" + route, {
    headers: { authorization: "Bearer " + replicationToken },
    signal: AbortSignal.timeout(2000),
  });
  expect(response.status).toBe(200);
  return response.json();
}

export async function advertisedLeader(url: string): Promise<string | null> {
  const status = await peerGet(url, "status");
  expect(status.node).toBe(url + "/");
  return status.leader && status.leader.replace(/\/$/, "");
}

export async function appliedRevision(url: string): Promise<number | null> {
  const status = await peerGet(url, "status?brief=true");
  expect(status.node).toBe(url + "/");
  return status.applied_revision;
}

export async function waitForBucketSync(url: string, revision: number) {
  expect(revision).toBeGreaterThan(0);
  await eventually(
    async () => {
      const status = await peerGet(url, "status?brief=true");
      expect(status.bucket_synced_revision).toBeGreaterThanOrEqual(revision);
    },
    300_000,
    250,
  );
}

export async function directoryAt(url: string): Promise<{
  version: { revision: number; id: string };
  members: Record<string, { address: string | null; voter: boolean }>;
}> {
  return peerGet(url, "directory");
}

export async function waitForMembers(
  url: string,
  active: string[],
  allVoters = false,
) {
  const expected = active.map((member) => member + "/").sort();
  return eventually(async () => {
    const directory = await directoryAt(url);
    const addresses = Object.values(directory.members)
      .map((member) => member.address)
      .filter((address) => address !== null)
      .sort();
    expect(addresses).toEqual(expected);
    if (allVoters) {
      const voters = Object.values(directory.members)
        .filter((member) => member.voter)
        .map((member) => member.address)
        .sort();
      expect(voters).toEqual(expected);
    }
    return directory;
  }, 90_000);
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
    read?: "replica";
    minimum?: string;
    durability?: "bucket" | "local";
    baton?: string;
  } = {},
) {
  const database = options.read ? `${url}/${options.read}` : url;
  const response = await fetch(database + "/v1/pipeline", {
    method: "POST",
    headers: {
      authorization: "Bearer " + authToken,
      "content-type": "application/json",
      ...(options.durability && {
        "x-limebase-durability": options.durability,
      }),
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

export function testCluster(
  createCluster: (
    name: string,
    databases?: string[],
  ) => ReturnType<typeof clusterWorkspace>,
) {
  test("a saved member can change its address while other nodes keep routing existing batons", async () => {
    const { startNode, nodeDir } = await createCluster("moving-member");
    const [joiner, moved, original, writer] = nodeAddresses(4).sort();
    await startNode(writer);
    await leaderOf([writer]);
    const replica = await startNode(original);
    const before = await waitForMembers(writer, [writer, original]);
    const originalId = Object.keys(before.members).find(
      (id) => before.members[id].address === original + "/",
    )!;
    expect(originalId).toMatch(/^[0-9a-f-]{36}$/);
    await execute(writer, "CREATE TABLE notes (body TEXT)");
    await eventually(() => expectNotes(original, [], true));

    // The writer's position in a URL-sorted membership changes during this
    // transaction. The new ingress must still route the baton to its owner.
    const tx = await execute(original, "BEGIN IMMEDIATE");
    await startNode(joiner);
    await waitForMembers(joiner, [writer, original, joiner]);
    const inserted = await execute(
      joiner,
      "INSERT INTO notes VALUES ('held')",
      {
        baton: tx.baton,
      },
    );
    const lost = await execute(original, "BEGIN", { read: "replica" });
    await replica.stop("SIGKILL");
    await startNode(moved, { cwd: nodeDir(original) });
    const after = await waitForMembers(joiner, [writer, moved, joiner]);
    expect(after.members[originalId].address).toBe(moved + "/");
    expect(after.version.revision).toBeGreaterThan(before.version.revision);
    await waitForMembers(moved, [writer, moved, joiner]);
    await execute(moved, "COMMIT", { baton: inserted.baton });
    await eventually(() => expectNotes(moved, ["held"], true));
    await expect(
      execute(joiner, selectNotes, { read: "replica", baton: lost.baton }),
    ).rejects.toThrow(/baton/i);
    await expectNotes(writer, ["held"]);
  }, 240_000);

  test(`any node accepts SQL, serves replica reads, and survives loss of the writer`, async () => {
    const { startNode } = await createCluster("cluster");
    const paths = ["/apps/lax/db", "/foobar", ""];
    const urls = nodeAddresses(3).map((origin, i) => origin + paths[i]);
    const nodes = await Promise.all(urls.map((url) => startNode(url)));
    const leader = await leaderOf(urls);
    const writer = nodes.find((node) => node.url === leader)!;
    const followers = nodes.filter((node) => node.url !== leader);
    const [ingress, other] = followers;
    const unauthorized = await fetch(ingress.url + "/cluster/v1/status", {
      headers: { authorization: "Bearer " + authToken },
    });
    expect(unauthorized.status).toBe(401);
    const postQuery = (url: string, headers: Record<string, string>) =>
      fetch(url + "/v1/pipeline", {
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

    await execute(ingress.url, "CREATE TABLE notes (body TEXT PRIMARY KEY)");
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
          read: "replica",
        }),
      ).rejects.toThrow(/readonly|read.only|read replica/i);
    }

    // The replica path can continue a read transaction on its original node
    // when a different member receives the next request.
    const localTx = await execute(ingress.url, "BEGIN", { read: "replica" });
    const read = await execute(other.url, selectNotes, {
      read: "replica",
      baton: localTx.baton,
    });
    expect(read.result.rows).toEqual([[{ type: "text", value: "replicated" }]]);
    await expect(
      execute(leader, "INSERT INTO notes VALUES ('illegal')", {
        read: "replica",
        baton: read.baton,
      }),
    ).rejects.toThrow(/readonly|read.only|read replica/i);
    let oldBaton: string;

    // Prevent either replica from applying the next commit. The replacement must recover it from the bucket.
    for (const follower of followers) follower.signal("SIGSTOP");
    try {
      await execute(leader, "INSERT INTO notes VALUES ('acknowledged')", {
        durability: "bucket",
      });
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

    // Begin at the same client endpoint immediately, including time before an
    // election is visible. Repeating this mutation cannot duplicate a row.
    await eventually(
      () =>
        execute(
          ingress.url,
          "INSERT OR IGNORE INTO notes VALUES ('after failover')",
        ),
      60_000,
    );
    const nextLeader = await leaderOf(followers.map((node) => node.url));
    const finalRows = ["replicated", "acknowledged", "after failover"];
    await expectNotes(ingress.url, finalRows);
    await eventually(() => expectNotes(other.url, finalRows, true));

    // The old writer rejoins from its own saved replica directory under its original address.
    await startNode(leader);
    expect(await leaderOf(urls)).toBe(nextLeader);
    await expect(
      execute(ingress.url, "COMMIT", { baton: oldBaton }),
    ).rejects.toThrow(/baton/);
    await eventually(() => expectNotes(leader, finalRows, true));
    await expectNotes(leader, finalRows);
  }, 300_000);

  test(`peerless replacements recover one history after losing every server and its local disk`, async () => {
    const { startNode, nodeDir } = await createCluster("cold-cluster");
    const urls = nodeAddresses(4);
    const originalUrls = urls.slice(0, 2);
    const contenderUrls = urls.slice(2);
    const original = await Promise.all(
      originalUrls.map((url) => startNode(url)),
    );
    const leader = await leaderOf(originalUrls);
    const before = await waitForMembers(leader, originalUrls, true);
    const originalId = (await peerGet(leader, "status")).id;
    expect(before.members[originalId]).toEqual({
      address: leader + "/",
      voter: true,
    });
    const follower = original.find((node) => node.url !== leader)!;
    await execute(follower.url, "CREATE TABLE notes (body TEXT)");
    await execute(leader, "INSERT INTO notes VALUES ('before loss')");
    await eventually(() => expectNotes(follower.url, ["before loss"], true));
    // The last acknowledged write reaches the bucket while its only follower is paused.
    follower.signal("SIGSTOP");
    await execute(
      leader,
      "INSERT INTO notes VALUES ('acknowledged at crash')",
      { durability: "bucket" },
    );
    await Promise.all(original.map((node) => node.stop("SIGKILL")));
    await Promise.all(
      originalUrls.map((url) => rm(nodeDir(url), { recursive: true })),
    );

    // The replacement retains the advertised URL but has neither a surviving
    // peer nor any local state, including the former writer's identity.
    const acknowledged = ["before loss", "acknowledged at crash"];
    const replacement = await startNode(leader);
    try {
      await expectNotes(replacement.url, acknowledged, true);
    } catch (err) {
      if (!(err instanceof Error && /^HTTP 503/.test(err.message))) throw err;
    }
    const newId = (await peerGet(leader, "status")).id;
    expect(newId).not.toBe(originalId);
    await eventually(async () => {
      const after = await directoryAt(leader);
      expect(after.members[originalId]).toEqual({ address: null, voter: true });
      expect(after.members[newId]).toEqual({
        address: leader + "/",
        voter: false,
      });
    }, 60_000);
    expect(await leaderOf([replacement.url])).toBe(replacement.url);
    await expectNotes(replacement.url, acknowledged);
    await execute(
      replacement.url,
      "INSERT INTO notes VALUES ('after recovery')",
    );
    const recovered = [...acknowledged, "after recovery"];
    await eventually(() => expectNotes(replacement.url, recovered, true));
    await replacement.stop("SIGKILL");
    await rm(nodeDir(replacement.url), { recursive: true });

    // Two peerless nodes now race to replace it, both starting from the same bucket.
    const cold = await Promise.all(contenderUrls.map((url) => startNode(url)));
    const winner = await leaderOf(contenderUrls);
    const contender = cold.find((node) => node.url !== winner)!;
    await expectNotes(winner, recovered);
    await Promise.all(
      cold.map((node) =>
        eventually(() => expectNotes(node.url, recovered, true)),
      ),
    );
    // The losing candidate discovers the winner from the same bucket and
    // forwards to it using membership recovered from storage.
    await execute(contender.url, "INSERT INTO notes VALUES ('after takeover')");
    await expectNotes(winner, [...recovered, "after takeover"]);
  }, 300_000);

  test("named databases keep concurrent transactions isolated across failover", async () => {
    const names = ["orders", "reports"];
    const { startNode } = await createCluster("named-recovery", names);
    const [west, east, fresh] = nodeAddresses(3).map(
      (base, i) => base + `/apps/${i}/db`,
    );
    const peers = [west, east];
    const nodes = await Promise.all([startNode(west), startNode(east)]);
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
      { durability: "bucket" },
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
    const pinned = await execute(orders, "BEGIN", { read: "replica" });
    const later = await execute(
      remoteOrders,
      "INSERT INTO notes VALUES ('later')",
    );
    expect(later.revision).toMatch(/^[1-9][0-9]*$/);
    await eventually(() =>
      execute(orders, selectNotes, {
        read: "replica",
        minimum: later.revision!,
      }),
    );
    await expect(
      execute(remoteOrders, selectNotes, {
        read: "replica",
        baton: pinned.baton,
        minimum: later.revision!,
      }),
    ).rejects.toThrow(/^HTTP 409:/);
    const snapshot = await execute(remoteOrders, selectNotes, {
      read: "replica",
      baton: pinned.baton,
    });
    expect(snapshot.result.rows).toEqual(
      ["orders", "placed"].map((value) => [{ type: "text", value }]),
    );
    await execute(orders, "ROLLBACK", {
      read: "replica",
      baton: snapshot.baton,
    });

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
