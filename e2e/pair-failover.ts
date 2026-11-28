import assert from "node:assert/strict";
import { rm } from "node:fs/promises";
import { onTestFinished } from "bun:test";
import {
  appliedRevision,
  clusterWorkspace,
  execute,
  leaderOf,
  nodeAddresses,
  waitForMembers,
} from "./cluster-scenarios";
import { eventually } from "./fixtures";
import { streamRelay } from "./stream-relay";

// Hold the successful bucket response after the takeover's lease CAS. At this
// boundary the lease is durable, but the candidate hasn't adopted a SQL writer.
function holdTakeover(endpoint: string) {
  let armed = false;
  let stored = false;
  const release = Promise.withResolvers<void>();
  const gate = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    async fetch(req) {
      const url = new URL(req.url);
      const res = await fetch(endpoint + url.pathname + url.search, {
        method: req.method,
        headers: req.headers,
        body: req.body && (await req.arrayBuffer()),
        redirect: "manual",
        decompress: false,
      });
      if (
        armed &&
        res.ok &&
        req.method === "PUT" &&
        url.pathname.endsWith("/cluster/v1/lease")
      ) {
        armed = false;
        stored = true;
        await release.promise;
      }
      return res;
    },
  });
  onTestFinished(() => {
    release.resolve();
    gate.stop(true);
  });
  return {
    endpoint: gate.url.origin,
    arm() {
      armed = true;
    },
    waitForStoredLease: () =>
      eventually(
        () => assert.ok(stored, "candidate has not acquired the bucket lease"),
        30_000,
      ),
    release: release.resolve,
  };
}

const ledger = "SELECT id, amount FROM payments ORDER BY id";
const insert = (id: number) => `INSERT INTO payments VALUES (${id}, ${id * 7})`;
async function verify(node: string, ids: number[], replica = false) {
  const { result } = await execute(
    node,
    ledger,
    replica ? { read: "replica" } : {},
  );
  assert.deepEqual(
    result.rows,
    ids.map((id) => [
      { type: "integer", value: String(id) },
      { type: "integer", value: String(id * 7) },
    ]),
  );
}

// Both sides get unique client writes. Forwarding also traverses the failed
// peer link. A confirmed write therefore identifies the actual serving side.
async function onlyWriter(writer: string, other: string, id: number) {
  const [ok, rejected] = await Promise.allSettled([
    execute(writer, insert(id)),
    execute(other, insert(100 + id)),
  ]);
  if (ok.status === "rejected") throw ok.reason;
  assert.ok(ok.value.revision);
  assert.equal(rejected.status, "rejected");
  assert.match(String(rejected.reason), /HTTP (502|503)/);
}

export async function verifyPairFailover(
  env: NodeJS.ProcessEnv,
  bucket: { endpoint: string; access: { available: boolean } },
  parentPrefix = "",
) {
  const { startNode, nodeDir } = await clusterWorkspace(
    "pair-ledger",
    [],
    env,
    parentPrefix && parentPrefix + "/",
  );
  const [a, b, aPeer, bPeer] = nodeAddresses(4);
  const peers = [aPeer, bPeer];
  const gate = holdTakeover(bucket.endpoint);
  const processes = new Set<Awaited<ReturnType<typeof startNode>>>();
  const start = async (
    peer: string,
    backend: string,
    storageEnv: NodeJS.ProcessEnv = env,
  ) => {
    const process = await startNode(peer, {
      listen: new URL(backend).host,
      env: storageEnv,
    });
    processes.add(process);
    return process;
  };
  const startB = () =>
    start(bPeer, b, { ...env, LIMEBASE_STORAGE_ENDPOINT: gate.endpoint });
  const relays = new Set<Awaited<ReturnType<typeof streamRelay>>>();
  async function connectPeers() {
    for (const [backend, peer] of [
      [a, aPeer],
      [b, bPeer],
    ]) {
      relays.add(await streamRelay(backend, Number(new URL(peer).port)));
    }
  }
  async function partition() {
    for (const link of relays) await link.close();
    relays.clear();
  }
  onTestFinished(partition);
  await connectPeers();

  try {
    const original = await start(aPeer, a);
    await leaderOf([aPeer]);
    let next = await startB();
    await waitForMembers(aPeer, peers, true);
    await execute(
      a,
      "CREATE TABLE payments(id INTEGER PRIMARY KEY, amount INTEGER NOT NULL)",
    );
    await execute(b, insert(1));
    await eventually(() => verify(b, [1], true));

    await partition();
    await onlyWriter(a, b, 0);
    // Cross the six-second failure detection window with both machines live
    // and both bucket paths healthy. Time alone must never grant a second writer.
    await Bun.sleep(8_000);
    await onlyWriter(a, b, 2);
    const staleTx = await execute(a, "BEGIN IMMEDIATE");
    const unwritten = await execute(a, insert(99), { baton: staleTx.baton });

    const takeoverStarted = performance.now();
    gate.arm();
    original.signal("SIGSTOP");
    try {
      await gate.waitForStoredLease();
      await next.stop("SIGKILL");
      gate.release();
      next = await startB();
      await eventually(() => verify(b, [0, 1, 2]), 60_000);
    } finally {
      original.signal("SIGCONT");
      gate.release();
    }

    // The old leader is live with its old disk and an open SQL transaction.
    // It cannot commit after the new writer has adopted the database.
    await assert.rejects(
      execute(a, "COMMIT", { baton: unwritten.baton }),
      /HTTP (400|502|503)|baton|epoch/i,
    );
    await onlyWriter(b, a, 3);
    const interruptedTakeoverMs = performance.now() - takeoverStarted;
    const paid = await execute(b, insert(4));
    await next.stop("SIGKILL");
    assert.ok(paid.revision);
    await rm(nodeDir(bPeer), { recursive: true });
    await original.stop("SIGKILL");

    // No process with a retained disk can supply the replacement's history.
    const expected = [0, 1, 2, 3, 4];
    const replacingDisk = performance.now();
    await startB();
    await eventually(() => verify(b, expected), 60_000);
    const diskRecoveryMs = performance.now() - replacingDisk;
    await eventually(() => verify(b, expected, true));
    const returned = await start(aPeer, a);
    await connectPeers();
    // A successful replica query can also read directly from a reachable bucket.
    // Wait for both local mirrors to hold the acknowledged revision before
    // testing the retained snapshots with all bucket traffic denied.
    await eventually(async () => {
      for (const peer of peers) {
        assert(((await appliedRevision(peer)) ?? 0) >= Number(paid.revision));
        await verify(peer, expected, true);
      }
    }, 60_000);

    bucket.access.available = false;
    await Promise.all(
      [a, b].map((url) =>
        assert.rejects(
          execute(url, insert(5)),
          /HTTP (502|503)|forbidden|storage|403/i,
        ),
      ),
    );
    await Promise.all([a, b].map((url) => verify(url, expected, true)));
    await returned.stop("SIGKILL");
    await assert.rejects(
      execute(b, insert(6)),
      /HTTP (502|503)|forbidden|storage|403/i,
    );
    await verify(b, expected, true);
    bucket.access.available = true;
    await eventually(() => verify(b, expected), 60_000);
    console.log("Pair recovery timings (ms)", {
      pausedWriterThroughInterruptedTakeoverAndBothWriteResponses: Math.round(
        interruptedTakeoverMs,
      ),
      emptyReplacementThroughLedgerVerification: Math.round(diskRecoveryMs),
    });
  } finally {
    await Promise.all(Array.from(processes, (node) => node.stop("SIGKILL")));
  }
}
