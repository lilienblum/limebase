import assert from "node:assert/strict";
import { onTestFinished } from "bun:test";
import { mkdir } from "node:fs/promises";
import { join } from "node:path";
import { CreateBucketCommand } from "@aws-sdk/client-s3";
import { withRustFS } from "./bench/rustfs";
import { meteredBucket } from "./cold-recovery";
import { advertisedLeader, execute, nodeAddresses } from "./cluster-scenarios";
import { binary, eventually, workspace } from "./fixtures";
import { storageConnection } from "./storage";

const token = "cluster-integration-test";

// Model a load balancer that knows which processes are up. It has no SQL
// role information, session affinity, redirects, or request retries.
export function balancedSqlUrl(live: ReadonlySet<string>): string {
  let next = 0;
  const proxy = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    // Bucket-confirmed commits can outlast Bun's idle window. Let the SQL
    // client's 45-second deadline determine whether it received a reply.
    idleTimeout: 60,
    async fetch(request) {
      const nodes = [...live];
      if (!nodes.length) return new Response(null, { status: 503 });
      const node = nodes[next++ % nodes.length];
      const url = new URL(request.url);
      const upstream = new Request(node + url.pathname + url.search, request);
      upstream.headers.delete("host");
      try {
        return await fetch(upstream, { redirect: "manual", decompress: false });
      } catch {
        // An upstream may die with a write in flight. Return the gateway error
        // to the client and let it reconcile the outcome without replaying it.
        return new Response(null, { status: 502 });
      }
    },
  });
  onTestFinished(() => proxy.stop(true));
  return proxy.url.origin;
}

type Node = Awaited<ReturnType<Awaited<ReturnType<typeof workspace>>["start"]>>;

export async function quorumFixture(
  env: NodeJS.ProcessEnv,
  executable = binary,
  prefix = "quorum",
  preferred: readonly number[] = [],
) {
  const voters = nodeAddresses(3);
  const ws = await workspace("quorum", prefix, env, executable);
  // Each voter has its own directory on the test host's disk.
  const nodes = new Map<string, Node>();
  const diskNames = new Map<string, string>();
  async function start(url: string, replaceVoter?: number) {
    assert(voters.includes(url) && !nodes.has(url));
    const cwd = join(ws.root, diskNames.get(url) ?? new URL(url).port);
    await mkdir(cwd, { recursive: true });
    const node = await ws.start(
      [
        "--s3",
        "--node-url",
        url,
        "--cluster-local-dir",
        join(cwd, "replica"),
        ...voters.flatMap((voter) => ["--voter", voter]),
        ...(replaceVoter === undefined
          ? []
          : ["--replace-voter", String(replaceVoter)]),
        ...preferred.flatMap((index) => ["--preferred-leader", voters[index]]),
      ],
      { cwd, listen: new URL(url).host, replicationToken: token },
    );
    nodes.set(url, node);
  }

  function selectDisk(url: string, name: string) {
    assert(voters.includes(url) && !nodes.has(url));
    diskNames.set(url, name);
  }

  async function kill(url: string) {
    const node = nodes.get(url);
    assert(node);
    await node.stop("SIGKILL");
    nodes.delete(url);
  }

  function signal(url: string, value: "SIGSTOP" | "SIGCONT") {
    const node = nodes.get(url);
    assert(node);
    node.signal(value);
  }

  // Check both roles at the public SQL entry point. The surviving voter with the
  // complete history must be eligible to serve it even when R2 is unavailable.
  async function readyLeader(live = [...nodes.keys()]) {
    return eventually(async () => {
      const statuses = await Promise.all(
        live.map(async (url) => {
          const status = await quorumStatus(url);
          return { url, node: status.node_id, leader: status.leader_id };
        }),
      );
      const first = statuses[0];
      const leader = statuses.find((status) => status.node === first.leader);
      assert(
        leader && statuses.every((status) => status.leader === leader.node),
      );
      const routed = await advertisedLeader(leader.url);
      assert.equal(routed, leader.url);
      await execute(leader.url, "SELECT 1");
      return leader.url;
    }, 60_000);
  }

  await Promise.all(voters.map((url) => start(url)));
  return { voters, start, selectDisk, kill, signal, readyLeader };
}

export async function quorumStatus(url: string): Promise<{
  node_id: number;
  leader_id: number | null;
  voters: number[][];
}> {
  const response = await fetch(url + "/cluster/quorum/status", {
    headers: { authorization: "Bearer " + token },
    signal: AbortSignal.timeout(2000),
  });
  assert.equal(response.status, 200);
  return response.json();
}

export async function leaderTerm(url: string): Promise<number> {
  const res = await fetch(url + "/cluster/quorum/status", {
    headers: { authorization: "Bearer " + token },
    signal: AbortSignal.timeout(2000),
  });
  assert.equal(res.status, 200);
  const { local_leader_term: term } = await res.json();
  assert(Number.isSafeInteger(term) && term > 0);
  return term;
}

export async function waitForArchive(leader: string, revision: number) {
  assert(Number.isSafeInteger(revision) && revision > 0);
  await eventually(async () => {
    const reply = await fetch(leader + "/cluster/v1/status?brief=true", {
      headers: { authorization: "Bearer " + token },
      signal: AbortSignal.timeout(2000),
    });
    assert.equal(reply.status, 200);
    assert((await reply.json()).archived_revision >= revision);
  }, 120_000);
}

export function withQuorumArchive(
  run: (
    env: NodeJS.ProcessEnv,
    archive: ReturnType<typeof meteredBucket>,
  ) => Promise<void>,
) {
  return withRustFS(async (settings) => {
    const { env, client } = storageConnection(settings);
    try {
      await client.send(new CreateBucketCommand({ Bucket: settings.bucket }));
      const archive = meteredBucket(settings.endpoint);
      env.LIMEBASE_STORAGE_ENDPOINT = archive.endpoint;
      await run(env, archive);
    } finally {
      client.destroy();
    }
  });
}
