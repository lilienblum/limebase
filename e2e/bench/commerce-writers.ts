// LIMEBASE_DOCKER_BINARY=/path/to/linux/limebase COMMERCE_CHECKOUT_SAMPLES=32 bun test ./e2e/bench/commerce-writers.ts
import assert from "node:assert/strict";
import { test } from "bun:test";
import { execute } from "../cluster-scenarios";
import { withDockerQuorum } from "../docker-quorum";
import { authToken, eventually } from "../fixtures";
import { leaderTerm, quorumStatus, waitForArchive } from "../quorum-fixture";
import { runCommerce } from "./commerce";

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

for (const rttMs of [0, 40, 120]) {
  test(
    `concurrent shopping writes with ${rttMs} ms added per peer round trip`,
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
          const delays = [];
          for (let i = 0; i < 9; i++) {
            const start = performance.now();
            await quorumStatus(writer.url);
            const direct = performance.now() - start;
            const relayed = performance.now();
            await quorumStatus(writer.relayUrl!);
            delays.push(performance.now() - relayed - direct);
          }
          const measuredRttMs = +delays.sort((a, b) => a - b)[4].toFixed(1);
          assert(
            measuredRttMs >= rttMs - 5,
            "expected delay on advertised peer address",
          );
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
          for (const ingress of [writer, follower]) {
            const route = ingress === writer ? "direct" : "forwarded";
            const windows: (Awaited<ReturnType<typeof traffic>> & {
              concurrency: number;
              round: number;
              offered: number;
            })[] = [];
            let failover:
              | {
                  electionMs: number;
                  firstSurvivorWriteMs: number;
                  clients: Awaited<ReturnType<typeof recordAfterKill>>[];
                }
              | undefined;
            const results = await runCommerce({
              url: ingress.url,
              token: authToken,
              rounds: 2,
              checkoutWriters:
                ingress === writer ? [1, 8, 16, 32, 64] : [1, 16],
              async onPhase(event) {
                if (event.state === "start") {
                  await traffic(true);
                } else {
                  const counts = await traffic();
                  windows.push({
                    concurrency: event.concurrency,
                    round: event.round,
                    offered: event.samples,
                    ...counts,
                  });
                  assert(counts.raft.requests > 0);
                  if (route === "forwarded")
                    assert(counts.sql.requests >= event.samples);
                  else assert.equal(counts.sql.requests, 0);
                  if (event.concurrency === 1) {
                    assert(counts.raft.requests > counts.raft.sockets);
                    if (route === "forwarded")
                      assert(counts.sql.requests > counts.sql.sockets);
                  }
                  assert.equal(await leaderTerm(writer.url), term);
                }
              },
              afterVerification:
                route === "direct"
                  ? undefined
                  : async () => {
                      const start = performance.now();
                      await cluster.kill(writer);
                      const [electionMs, short, long] = await Promise.all([
                        cluster
                          .writer()
                          .then(() => Math.round(performance.now() - start)),
                        recordAfterKill(follower.url, 1, 2500, start),
                        recordAfterKill(follower.url, 2, 30_000, start),
                      ]);
                      failover = {
                        electionMs,
                        firstSurvivorWriteMs: Math.min(
                          short.elapsedMs,
                          long.elapsedMs,
                        ),
                        clients: [short, long],
                      };
                      return follower.url;
                    },
            });
            assert(results.verification.passed);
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
                rttMs,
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
          }
        },
        { rttMs },
      );
    },
    15 * 60_000,
  );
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
