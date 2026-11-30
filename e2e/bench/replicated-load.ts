import assert from "node:assert/strict";
import { type ReplicaShop, runCommerce } from "./commerce";
import { authToken } from "../fixtures";
import { summarize } from "./workload";

type Samples = { read: number[]; order: number[]; visibility: number[] };
const operations = 4096;

export async function runReplicatedShopping(
  backend: string,
  writerUrl: string,
  replicaUrl: string,
  waitApplied: (revision: number) => Promise<void>,
  limebase?: {
    afterSeed: (revision: number) => Promise<void>;
    afterOrders?: (revision: number, lastAckMs: number) => Promise<void>;
  },
  fixedClients?: number,
) {
  if (fixedClients !== undefined)
    assert(
      Number.isSafeInteger(fixedClients) &&
        fixedClients > 0 &&
        operations % fixedClients === 0,
    );
  let floor = 0;
  const phases = new Map<
    number,
    { seconds: number; samples: Samples; drain: number[] }
  >();
  async function measure(shop: ReplicaShop) {
    await waitApplied(shop.seedRevision);
    await limebase?.afterSeed(shop.seedRevision);
    let nextOrder = 0;
    floor = await shop.checkout(nextOrder++);
    await waitApplied(floor);
    for (let i = 0; i < 96; i++) await shop.read(i);
    let lastOrder = floor;
    let lastAckMs = performance.now();
    for (const round of [0, 1, 2]) {
      const schedule = round === 1 ? [64, 16, 1] : [1, 16, 64];
      for (const level of schedule) {
        const clients = fixedClients ?? level;
        const phase = phases.get(clients) ?? {
          seconds: 0,
          samples: { read: [], order: [], visibility: [] } as Samples,
          drain: [] as number[],
        };
        phases.set(clients, phase);
        const probes: Promise<void>[] = [];
        let failure: unknown;
        let target = 0;
        const start = performance.now();
        const workers = await Promise.allSettled(
          Array.from({ length: clients }, async (_, worker) => {
            for (let i = 0; i < operations / clients; i++) {
              const sequence = round * operations + i * clients + worker;
              const since = performance.now();
              if ((i + worker) % 4 !== 3) {
                await shop.read(sequence);
                phase.samples.read.push(performance.now() - since);
                continue;
              }
              const id = nextOrder++;
              const rev = await shop.checkout(id);
              const ack = performance.now();
              lastAckMs = ack;
              phase.samples.order.push(ack - since);
              target = Math.max(rev, target);
              if (id % 32 === 0) {
                probes.push(
                  (async () => {
                    while (!(await shop.visible(id))) {
                      assert(
                        performance.now() - ack < 30_000,
                        "replica visibility timed out",
                      );
                      await Bun.sleep(1);
                    }
                    phase.samples.visibility.push(performance.now() - ack);
                  })().catch((err) => {
                    failure = err;
                  }),
                );
              }
            }
          }),
        );
        const end = performance.now();
        await Promise.all(probes);
        for (const worker of workers)
          if (worker.status === "rejected") throw worker.reason;
        if (failure) throw failure;
        await waitApplied(target);
        lastOrder = target;
        phase.seconds += (end - start) / 1000;
        phase.drain.push(performance.now() - end);
      }
    }
    await limebase?.afterOrders?.(lastOrder, lastAckMs);
  }
  const { verification, resources, cleanupRevision } = await runCommerce({
    url: writerUrl + "/v2/pipeline",
    token: limebase ? authToken : undefined,
    mixedLocal: {
      requireWriteReceipts: !!limebase,
      replicaUrl:
        replicaUrl + (limebase ? "/replica/v2/pipeline" : "/v2/pipeline"),
      replicaWorkload: {
        minimumRevision: limebase ? () => floor : undefined,
        run: measure,
      },
    },
  });
  assert(verification.replicaStateVerified);
  assert.equal(verification.committedCheckouts, 1 + (9 * operations) / 4);
  const measurements = [...phases].map(
    ([clients, { seconds, samples, drain }]) => ({
      clients,
      seconds,
      readsPerSecond: samples.read.length / seconds,
      ordersPerSecond: samples.order.length / seconds,
      ...summarize(samples),
      drain,
    }),
  );
  console.log(
    JSON.stringify({
      backend,
      measurements,
      verification,
      busyRetries: resources.busyRetries,
    }),
  );
  return cleanupRevision;
}
