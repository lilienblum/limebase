// LIMEBASE_DOCKER_BINARY=/path/to/linux/limebase COMMERCE_CHECKOUT_SAMPLES=32 bun test ./e2e/bench/commerce-writers.ts
import assert from "node:assert/strict";
import { test } from "bun:test";
import { execute } from "../cluster-scenarios";
import { withDockerQuorum } from "../docker-quorum";
import { authToken, eventually } from "../fixtures";
import { leaderTerm, quorumStatus, waitForArchive } from "../quorum-fixture";
import { runCommerce, tryLocalTransaction } from "./commerce";

// Each caller uses one immutable key. A lost response can be reconciled on
// the next attempt without inserting a second row.
async function recordAfterKill(
  url: string,
  id: number,
  timeoutMs: number,
  start: number,
) {
  let attempts = 0;
  const errors: string[] = [];
  await eventually(
    async () => {
      attempts++;
      try {
        const write = await execute(
          url,
          `INSERT INTO probe(id) VALUES (${id}) ON CONFLICT DO NOTHING`,
          { timeoutMs },
        );
        if (write.result.affected_row_count === 1) {
          assert(write.revision);
        } else {
          const reply = await execute(
            url,
            `SELECT id FROM probe WHERE id=${id}`,
            { timeoutMs },
          );
          assert.deepEqual(reply.result.rows, [
            [{ type: "integer", value: String(id) }],
          ]);
        }
      } catch (cause) {
        errors.push(cause instanceof Error ? cause.name : "failed");
        throw cause;
      }
    },
    90_000,
    50,
  );
  return {
    timeoutMs,
    elapsedMs: Math.round(performance.now() - start),
    attempts,
    errors,
  };
}

// Compare every returned receipt to the survivor. Requests whose reply was lost
// may have committed, but both rows of each transaction must have the same fate.
async function verifyInFlight(
  url: string,
  settled: PromiseSettledResult<
    Awaited<ReturnType<typeof tryLocalTransaction>> & { id: number }
  >[],
  outstandingAtKill: number,
) {
  const reply = await execute(url, "SELECT id FROM probe WHERE abs(id)>=100");
  const ids = new Set<number>(
    reply.result.rows.map((row: { value: string }[]) => Number(row[0].value)),
  );
  const counts = {
    outstandingAtKill,
    acked: 0,
    rejected: 0,
    unknown: 0,
    unknownCommitted: 0,
  };
  for (const item of settled) {
    if (item.status === "rejected") throw item.reason;
    const { id, outcome } = item.value;
    const persisted = ids.delete(id);
    assert.equal(
      ids.delete(-id),
      persisted,
      `partial transaction for probe ${id}`,
    );
    if (outcome === "ack") {
      assert(persisted, `missing acknowledged probe ${id}`);
      counts.acked++;
    } else if (outcome === "rejected") {
      assert(!persisted, `rejected probe ${id} was applied`);
      counts.rejected++;
    } else {
      counts.unknown++;
      if (persisted) counts.unknownCommitted++;
    }
  }
  assert(counts.acked > 0);
  assert.equal(ids.size, 0, "unexpected probe IDs");
  return counts;
}

async function measureRelayDelay(directUrl: string, relayUrl: string) {
  const delays = [];
  for (let i = 0; i < 9; i++) {
    const start = performance.now();
    await quorumStatus(directUrl);
    const direct = performance.now() - start;
    const relayed = performance.now();
    await quorumStatus(relayUrl);
    delays.push(performance.now() - relayed - direct);
  }
  return +delays.sort((a, b) => a - b)[4].toFixed(1);
}

for (const rttMs of [undefined, 0, 40, 80, 120]) {
  const network =
    rttMs === undefined
      ? "without a peer relay"
      : `with ${rttMs} ms added per peer round trip`;
  for (const route of ["direct", "forwarded"] as const) {
    test(
      `concurrent shopping writes ${network} (${route})`,
      async () => {
        const binary = Bun.env.LIMEBASE_DOCKER_BINARY;
        assert(binary);
        await withDockerQuorum(
          binary,
          async (cluster) => {
            const writer = await cluster.writer();
            const follower = cluster.nodes.find((n) => n !== writer)!;
            await eventually(async () => {
              for (const n of cluster.nodes) await execute(n.url, "SELECT 1");
            }, 60_000);
            const initial = await execute(
              writer.url,
              "CREATE TABLE probe(id INTEGER PRIMARY KEY)",
            );
            await waitForArchive(writer.url, Number(initial.revision));
            await cluster.blockArchive();
            const term = await leaderTerm(writer.url);
            let measuredRttMs: number | undefined;
            if (rttMs === undefined) {
              for (const node of cluster.nodes) {
                assert.equal(node.relayUrl, undefined);
                assert.equal(node.peer, `http://${node.alias}:8080`);
              }
            } else {
              assert(writer.relayUrl);
              measuredRttMs = await measureRelayDelay(
                writer.url,
                writer.relayUrl,
              );
              assert(
                measuredRttMs >= rttMs - 5,
                "expected delay on advertised peer address",
              );
            }
            async function traffic(reset = false) {
              const total = {
                raft: { requests: 0, sockets: 0 },
                sql: { requests: 0, sockets: 0 },
              };
              for (const node of cluster.nodes) {
                const res = await fetch(node.relayUrl + "/_bench/traffic", {
                  method: reset ? "DELETE" : "GET",
                });
                assert(res.ok);
                const json = (await res.json()) as Partial<typeof total>;
                for (const kind of ["raft", "sql"] as const) {
                  total[kind].requests += json[kind]?.requests ?? 0;
                  total[kind].sockets += json[kind]?.sockets ?? 0;
                }
              }
              return total;
            }
            const ingress = route === "direct" ? writer : follower;
            const windows: (Partial<Awaited<ReturnType<typeof traffic>>> & {
              concurrency: number;
              round: number;
              offered: number;
            })[] = [];
            let failover:
              | {
                  electionMs: number;
                  overlap: Awaited<ReturnType<typeof verifyInFlight>>;
                  firstSurvivorWriteMs: number;
                  clients: Awaited<ReturnType<typeof recordAfterKill>>[];
                }
              | undefined;
            const writerCounts =
              route === "direct" ? [1, 8, 16, 32, 64] : [1, 16];
            const onlyCount = Bun.env.COMMERCE_WRITER_COUNT;
            const checkoutWriters =
              onlyCount === undefined
                ? writerCounts
                : writerCounts.filter((count) => String(count) === onlyCount);
            assert(
              checkoutWriters.length,
              "selected writer count is unavailable for this route",
            );
            const results = await runCommerce({
              url: ingress.url,
              token: authToken,
              rounds: 2,
              checkoutWriters,
              async onPhase(event) {
                if (event.state === "start") {
                  if (rttMs !== undefined) await traffic(true);
                  return;
                }
                const counts =
                  rttMs === undefined ? undefined : await traffic();
                windows.push({
                  concurrency: event.concurrency,
                  round: event.round,
                  offered: event.samples,
                  ...counts,
                });
                if (counts) {
                  assert(counts.raft.requests > 0);
                  if (route === "forwarded")
                    assert(counts.sql.requests >= event.samples);
                  else assert.equal(counts.sql.requests, 0);
                  if (event.concurrency === 1) {
                    assert(counts.raft.requests > counts.raft.sockets);
                    if (route === "forwarded")
                      assert(counts.sql.requests > counts.sql.sockets);
                  }
                }
                assert.equal(await leaderTerm(writer.url), term);
              },
              async afterVerification() {
                // An extra burst is outside every timed window. Kill on its first
                // receipt, while other batches can still be awaiting publication.
                const ids = Array.from({ length: 24 }, (_, i) => 100 + i);
                let completed = 0;
                const writes = ids.map(async (id) => {
                  const result = await tryLocalTransaction(
                    ingress.url,
                    authToken,
                    [
                      `INSERT INTO probe VALUES (${id})`,
                      `INSERT INTO probe VALUES (${-id})`,
                    ],
                  );
                  completed++;
                  return { id, ...result };
                });
                // Observe all rejections even if the first receipt never arrives.
                const outcomes = Promise.allSettled(writes);
                await Promise.any(
                  writes.map(async (w) => {
                    const receipt = await w;
                    assert.equal(receipt.outcome, "ack");
                  }),
                );
                const outstanding = ids.length - completed;
                const start = performance.now();
                await cluster.kill(writer);
                assert(
                  outstanding > 0,
                  "expected pending batches at leader kill",
                );
                const [electionMs, short, long, settled] = await Promise.all([
                  cluster
                    .writer()
                    .then(() => Math.round(performance.now() - start)),
                  recordAfterKill(follower.url, 1, 2500, start),
                  recordAfterKill(follower.url, 2, 30_000, start),
                  outcomes,
                  cluster.destroyDisk(writer),
                ]);
                const overlap = await verifyInFlight(
                  follower.url,
                  settled,
                  outstanding,
                );
                failover = {
                  electionMs,
                  firstSurvivorWriteMs: Math.min(
                    short.elapsedMs,
                    long.elapsedMs,
                  ),
                  clients: [short, long],
                  overlap,
                };
                return follower.url;
              },
            });
            assert(results.verification.recoveredStateVerified);
            for (const measurement of results.measurements) {
              const offered = windows
                .filter((w) => w.concurrency === measurement.concurrency)
                .reduce((n, w) => n + w.offered, 0);
              assert.equal(
                measurement.samples + measurement.rejectedBusy,
                offered,
              );
            }
            assert.equal(
              results.verification.committedCheckouts,
              results.measurements.reduce((n, m) => n + m.samples, 0),
            );

            console.log(
              JSON.stringify({
                peerRelay: rttMs !== undefined,
                rttMs: rttMs ?? null,
                measuredRttMs,
                failover,
                route,
                windows,
                busyRetries: results.resources.busyRetries,
                ...results.verification,
                measurements: results.measurements.map(
                  ({
                    concurrency,
                    samples,
                    opsPerSecond,
                    p95Ms,
                    p99Ms,
                    busyRetries,
                    rejectedBusy,
                    rejectedBusyLatency,
                  }) => ({
                    busyRetries,
                    rejectedBusy,
                    rejectedBusyLatency,
                    concurrency,
                    samples,
                    opsPerSecond,
                    p95Ms,
                    p99Ms,
                  }),
                ),
              }),
            );
          },
          rttMs === undefined ? undefined : { rttMs },
        );
      },
      15 * 60_000,
    );
  }
}

// Separate the Raft election from an HTTP request already waiting on the old
// route. Both clients use a unique key, so a lost reply can be reconciled.
test("measure a forwarded write across an election with a slow peer", async () => {
  const binary = Bun.env.LIMEBASE_DOCKER_BINARY;
  assert(binary);
  await withDockerQuorum(
    binary,
    async (cluster) => {
      const writer = await cluster.writer();
      const ingress = cluster.nodes.find((n) => n !== writer)!;
      await eventually(async () =>
        assert((await execute(ingress.url, "SELECT 1")).result.rows.length),
      );
      const seed = await execute(
        ingress.url,
        "CREATE TABLE probe(id INTEGER PRIMARY KEY, hits INTEGER DEFAULT 1)",
      );
      await waitForArchive(writer.url, Number(seed.revision));
      await cluster.blockArchive();
      const gate = writer.relayUrl + "/_bench/hold-reply";
      assert((await fetch(gate, { method: "POST" })).ok);
      const pending = execute(
        ingress.url,
        "INSERT INTO probe(id) VALUES (3) ON CONFLICT(id) DO UPDATE SET hits=hits+1",
        { timeoutMs: 45_000 },
      ).then(
        () => ({ message: "unexpected success", at: performance.now() }),
        (err: Error) => ({ message: err.message, at: performance.now() }),
      );
      await eventually(async () =>
        assert.equal(await (await fetch(gate)).json(), "holding"),
      );
      const before = await execute(
        writer.url,
        "SELECT hits FROM probe WHERE id=3",
      );
      assert.deepEqual(before.result.rows, [[{ type: "integer", value: "1" }]]);
      const started = performance.now();
      await cluster.kill(writer);
      const elapsed = () => Math.round(performance.now() - started);
      const [elected, shortClient, longClient, lostReply] = await Promise.all([
        cluster.writer().then((n) => ({ node: n, elapsedMs: elapsed() })),
        recordAfterKill(ingress.url, 1, 2500, started),
        recordAfterKill(ingress.url, 2, 30_000, started),
        pending,
      ]);
      assert.notEqual(elected.node, writer);
      assert.match(lostReply.message, /HTTP 502: .*outcome may be unknown/);
      const handoffMs = Math.round(lostReply.at - started);
      assert(
        handoffMs > 0 && handoffMs < 25_000,
        "proxy must release a superseded route before the held reply",
      );
      const confirmed = await execute(
        elected.node.url,
        "SELECT id,hits FROM probe ORDER BY id",
      );
      assert.deepEqual(
        confirmed.result.rows,
        ["1", "2", "3"].map((value) => [
          { type: "integer", value },
          { type: "integer", value: "1" },
        ]),
      );
      console.log(
        JSON.stringify({
          diagnostic: "two pending forwarded writes",
          rttMs: 120,
          handoffMs,
          electionMs: elected.elapsedMs,
          shortClient,
          longClient,
        }),
      );
    },
    { rttMs: 120 },
  );
}, 240_000);
