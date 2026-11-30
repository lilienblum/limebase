// mise run bench replica-freshness
// LIMEBASE_FRESHNESS_SECONDS=60 runs one longer round on the local fixture.
import assert from "node:assert/strict";
import { test } from "bun:test";
import { waitForArchive, withArchive } from "../archive-fixture";
import { appliedRevision } from "../cluster-scenarios";
import { fixedFixture } from "../fixed-fixture";
import { authToken, eventually } from "../fixtures";
import { meteredBucket } from "../storage-gateway";
import { type ReplicaShop, runCommerce } from "./commerce";
import { binary, timeout } from "./commerce-node";
import { summarize } from "./workload";

const now = () => performance.now();
const ordersPerSecond = 250;
const readsPerSecond = 750;
async function waitUntil(due: number) {
  while (now() < due) await Bun.sleep(Math.max(1, due - now()));
}

async function pace(
  rate: number,
  seconds: number,
  start: number,
  run: (i: number) => Promise<void>,
) {
  const count = rate * seconds;
  let next = 0,
    stopped = false;
  const latencies: number[] = [];
  const workers = await Promise.allSettled(
    Array.from({ length: 32 }, async () => {
      try {
        while (!stopped && next < count) {
          const i = next++;
          const due = start + (1000 * i) / rate;
          await waitUntil(due);
          await run(i);
          // Include time spent waiting for a worker if the server falls behind the offered rate.
          latencies.push(now() - due);
        }
      } catch (err) {
        stopped = true;
        throw err;
      }
    }),
  );
  for (const worker of workers)
    if (worker.status === "rejected") throw worker.reason;
  assert.equal(latencies.length, count);
  return {
    perSecond: (count * 1000) / (now() - start),
    ...summarize({ latency: latencies }).latency,
  };
}

async function visibleAfter(ackedAt: number, visible: () => Promise<boolean>) {
  for (;;) {
    if (await visible()) return now() - ackedAt;
    assert(
      now() - ackedAt < 30_000,
      "acknowledged write absent from follower SQL for 30s",
    );
    await Bun.sleep(1);
  }
}

async function measureRound(
  shop: ReplicaShop,
  seconds: number,
  firstOrder: number,
  startRevision: number,
  applied: () => Promise<number>,
) {
  let target = startRevision,
    inFlight = 0;
  const checks: Promise<void>[] = [];
  const visibility: number[] = [];
  let probeError: unknown;
  let finished = false,
    peakBacklog = 0;
  const polling = (async () => {
    while (!finished) {
      const acknowledged = target;
      const local = await applied();
      peakBacklog = Math.max(peakBacklog, acknowledged - local);
      await Bun.sleep(25);
    }
  })().catch((err) => {
    probeError = err;
  });
  const start = now() + 30;
  const reads = pace(readsPerSecond, seconds, start, shop.read);
  const writes = pace(ordersPerSecond, seconds, start, async (i) => {
    const id = firstOrder + i;
    const revision = await shop.checkout(id);
    const ackedAt = now();
    target = Math.max(target, revision);
    if (i % 25 !== 0 && i !== ordersPerSecond * seconds - 1) return;
    assert(++inFlight <= 64, "over 64 concurrent visibility probes");
    checks.push(
      visibleAfter(ackedAt, () => shop.visible(id))
        .then((ms) => {
          visibility.push(ms);
        })
        .catch((err) => {
          probeError = err;
        })
        .finally(() => {
          inFlight--;
        }),
    );
  }).then(async (latency) => {
    const local = await applied();
    return { latency, backlog: Math.max(0, target - local) };
  });
  const results = await Promise.allSettled([reads, writes] as const);
  finished = true;
  await polling;
  await Promise.all(checks);
  const [r, w] = results;
  if (r.status === "rejected") throw r.reason;
  if (w.status === "rejected") throw w.reason;
  if (probeError) throw probeError;
  return {
    target,
    visibility,
    metrics: {
      seconds,
      reads: r.value,
      writes: w.value.latency,
      replicaRevisionsBehindAtLastAck: w.value.backlog,
      peakSampledReplicaRevisionsBehind: peakBacklog,
      ackToLocalSql: summarize({ visibility }).visibility,
    },
  };
}

test(
  "shopping checkout acknowledgment to visibility on the local replica",
  () =>
    withArchive(async (env) => {
      const override = Bun.env.LIMEBASE_FRESHNESS_SECONDS;
      const seconds = Number(override ?? 12);
      assert(
        Number.isInteger(seconds) && seconds >= 1 && seconds <= 60,
        "LIMEBASE_FRESHNESS_SECONDS must be 1..60",
      );
      const pair = await fixedFixture(env, binary);
      const writer = await pair.startWriter();
      // The primary keeps its working bucket. The follower's independent gate closes after seeding.
      const replicaBucket = meteredBucket(env.LIMEBASE_STORAGE_ENDPOINT!);
      env.LIMEBASE_STORAGE_ENDPOINT = replicaBucket.endpoint;
      const replica = await pair.startReplica();
      const applied = async () => (await appliedRevision(replica.url)) ?? 0;
      const waitApplied = (target: number) =>
        eventually(
          async () => assert((await applied()) >= target),
          120_000,
          25,
        );
      const idle: number[] = [],
        mixed: number[] = [];
      const rounds: (Awaited<ReturnType<typeof measureRound>>["metrics"] & {
        round: number;
      })[] = [];
      let floor = 0;
      try {
        await eventually(async () =>
          assert((await fetch(writer.url + "/ready/primary")).ok),
        );
        const { verification } = await runCommerce({
          url: writer.url + "/v2/pipeline",
          token: authToken,
          mixedLocal: {
            requireWriteReceipts: true,
            replicaUrl: replica.url + "/replica/v2/pipeline",
            replicaWorkload: {
              minimumRevision: () => floor,
              async run(shop) {
                await Promise.all([
                  waitApplied(shop.seedRevision),
                  waitForArchive(writer.url, shop.seedRevision),
                ]);
                replicaBucket.access.available = false;
                // The floor exceeds the follower's last readable archive. Every SQL read uses
                // this minimum and the no-forwarding header, including final ledger verification.
                let nextOrder = 0;
                floor = await shop.checkout(nextOrder++);
                assert(floor > shop.seedRevision);
                const tip = await shop.checkout(nextOrder++);
                assert(tip > floor);
                await waitApplied(tip);
                for (let i = 0; i < 96; i++) await shop.read(i);
                await waitApplied(await shop.prepareIdle());
                try {
                  await Bun.sleep(1000);
                  const start = now();
                  for (let i = 0; i < 100; i++) {
                    const due = start + i * 100;
                    await waitUntil(due);
                    await shop.idleInsert(i);
                    idle.push(
                      await visibleAfter(now(), () => shop.idleVisible(i)),
                    );
                  }
                } finally {
                  await waitApplied(await shop.finishIdle());
                }
                for (
                  let round = 0;
                  round < (override === undefined ? 2 : 1);
                  round++
                ) {
                  const startRevision = await applied();
                  await waitForArchive(writer.url, startRevision);
                  const result = await measureRound(
                    shop,
                    seconds,
                    nextOrder,
                    startRevision,
                    applied,
                  );
                  nextOrder += seconds * ordersPerSecond;
                  await Promise.all([
                    waitApplied(result.target),
                    waitForArchive(writer.url, result.target),
                  ]);
                  mixed.push(...result.visibility);
                  rounds.push({ round: round + 1, ...result.metrics });
                }
              },
            },
          },
        });
        assert(verification.replicaStateVerified);
        assert.equal(
          verification.committedCheckouts,
          2 + ordersPerSecond * seconds * rounds.length,
        );
        console.log(
          JSON.stringify({
            offeredOrdersPerSecond: ordersPerSecond,
            offeredReplicaReadsPerSecond: readsPerSecond,
            ...summarize({
              idleAckToLocalSql: idle,
              mixedAckToLocalSql: mixed,
            }),
            rounds,
            verification,
          }),
        );
      } finally {
        await Promise.all([writer.stop("SIGKILL"), replica.stop("SIGKILL")]);
      }
    }),
  timeout,
);
