import assert from "node:assert/strict";
import { join } from "node:path";
import { test } from "bun:test";
import { waitForArchive } from "../archive-fixture";
import { appliedRevision, execute, nodeAddresses } from "../cluster-scenarios";
import { eventually, recoverWriter, repo, workspace } from "../fixtures";
import { type R2Call, withR2FaultGateway } from "../r2-fault-gateway";
import { sequentialRounds } from "./cold-trace";
import { prepareRecoveryPack } from "./recovery-pack";

const productCount = 128;
const orderCount = 96;
const latest =
  "SELECT o.id,o.customer,p.id,p.price,o.qty,o.cents FROM orders o JOIN product p ON o.sku=p.id WHERE o.id=96";
const catalog = "SELECT id,price,stock,hex(body) FROM product ORDER BY id";
const orders = "SELECT id,customer,sku,qty,cents FROM orders ORDER BY id";
const token = "cluster-integration-test";
const ms = (n: number) => Math.round(n * 100) / 100;

function unionMs(intervals: { start: number; end: number }[]) {
  let end = -Infinity;
  let sum = 0;
  for (const x of intervals.toSorted((a, b) => a.start - b.start)) {
    sum += Math.max(0, x.end - Math.max(end, x.start));
    end = Math.max(end, x.end);
  }
  return sum;
}

function traffic(calls: R2Call[], start: number, end = performance.now()) {
  const started = calls.filter((c) => c.start >= start && c.start <= end);
  const completed = started.flatMap((c) =>
    c.end !== undefined && c.end <= end ? [{ ...c, end: c.end }] : [],
  );
  const historyGet = (call: R2Call) =>
    call.method === "GET" && /^(commits|archive\/through)\//.test(call.key);
  const small = (call: R2Call) =>
    historyGet(call) && call.status === 200 && call.bytes <= 65536;
  const groups = new Map<
    string,
    { requests: number; bytes: number; keys: Set<string> }
  >();
  for (const call of completed) {
    const kind = call.key.startsWith("archive/through/")
      ? "confirmations"
      : call.key === "archive/experimental-recovery.pack"
        ? "pack"
        : call.key.split("/")[0] || "root";
    const label = [call.method, kind, call.status].join(" ");
    const group = groups.get(label) ?? {
      requests: 0,
      bytes: 0,
      keys: new Set<string>(),
    };
    group.requests++;
    group.bytes += call.bytes;
    group.keys.add(call.key);
    groups.set(label, group);
  }
  // At the cutoff, outstanding calls still occupy network time. A call with
  // unknown final length cannot be credited as a completed small GET.
  const intervals = started.map((c) => ({
    start: c.start,
    end: Math.min(c.end ?? end, end),
    small: c.end !== undefined && c.end <= end && small(c),
    history: historyGet(c),
  }));
  const active = unionMs(intervals);
  return {
    ms: ms(end - start),
    requests: started.length,
    pending: started.length - completed.length,
    receivedBytes: completed.reduce((s, c) => s + c.bytes, 0),
    sentBytes: completed.reduce((s, c) => s + c.sentBytes, 0),
    smallGets: completed.filter(small).length,
    smallGetOnlyMs: ms(active - unionMs(intervals.filter((c) => !c.small))),
    historyGetOnlyMs: ms(active - unionMs(intervals.filter((c) => !c.history))),
    remoteActiveMs: ms(active),
    serialRounds: sequentialRounds(completed),
    byKind: Object.fromEntries(
      [...groups].map(([label, g]) => [
        label,
        { requests: g.requests, bytes: g.bytes, distinct: g.keys.size },
      ]),
    ),
  };
}

type Source = { env: NodeJS.ProcessEnv; stop(): Promise<void> };
type SourceFactory = () => Promise<Source>;

test("first cold SQL and complete disk recovery from a confirmed R2 archive", async () => {
  const binary =
    Bun.env.LIMEBASE_BENCH_BINARY ?? join(repo, "target/release/limebase");
  assert(
    await Bun.file(binary).exists(),
    "build a release limebase server first",
  );
  await withR2FaultGateway("recovery", 2200, async (env, r2, prefix) => {
    const room = await workspace("archive-recovery", prefix, env, binary);
    const [primary, replica] = nodeAddresses(2);
    const startNode = (
      url: string,
      disk: string,
      upstream: NodeJS.ProcessEnv = env,
    ) =>
      room.start(
        [
          "--s3",
          "--node-url",
          url,
          "--cluster-local-dir",
          join(room.root, disk),
          ...(url === primary ? [] : ["--writer-url", primary]),
        ],
        { listen: new URL(url).host, replicationToken: token, env: upstream },
      );
    const writer = await startNode(primary, "original");
    let tip = 0;
    const expectedOrders: number[][] = [];
    const stock: number[] = Array(productCount).fill(100);
    const point: number[] = [];
    try {
      await eventually(() => execute(primary, "SELECT 1"), 60_000);
      await execute(
        primary,
        "CREATE TABLE product(id INTEGER PRIMARY KEY,price INTEGER NOT NULL,stock INTEGER NOT NULL,body BLOB NOT NULL)",
      );
      await execute(
        primary,
        "CREATE TABLE orders(id INTEGER PRIMARY KEY,customer INTEGER NOT NULL,sku INTEGER NOT NULL,qty INTEGER NOT NULL,cents INTEGER NOT NULL)",
      );
      await execute(
        primary,
        "CREATE TRIGGER purchase AFTER INSERT ON orders BEGIN UPDATE product SET stock=stock-NEW.qty WHERE id=NEW.sku; END",
      );
      await execute(
        primary,
        `WITH RECURSIVE ids(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM ids WHERE i<${productCount}) INSERT INTO product SELECT i,200+17*i,100,CAST(printf('%01024d',i) AS BLOB) FROM ids`,
      );
      for (let id = 1; id <= orderCount; id++) {
        const sku = 1 + ((id * 37) % productCount),
          customer = 1 + ((id * 13) % 31),
          qty = 1 + (id % 3),
          price = 200 + sku * 17;
        const row = [id, customer, sku, qty, qty * price];
        const reply = await execute(
          primary,
          `INSERT INTO orders SELECT ${id},${customer},id,${qty},${qty}*price FROM product WHERE id=${sku}`,
        );
        assert.equal(reply.result.affected_row_count, 1);
        assert(reply.revision && Number(reply.revision) > tip);
        tip = Number(reply.revision);
        stock[sku - 1] -= qty;
        expectedOrders.push(row);
        if (id === orderCount)
          point.push(id, customer, sku, price, qty, qty * price);
        if (id % 16 === 0) await waitForArchive(primary, tip);
      }
    } finally {
      await writer.stop("SIGKILL");
    }
    const expectedProducts = stock.map((n, i) => [
      String(i + 1),
      String(200 + 17 * (i + 1)),
      String(n),
      Buffer.from(String(i + 1).padStart(1024, "0"))
        .toString("hex")
        .toUpperCase(),
    ]);
    async function read(url: string, sql: string) {
      const reply = await execute(
        url,
        sql,
        url === replica ? { read: "replica", minimum: String(tip) } : {},
      );
      return reply.result.rows.map((row: { value: string }[]) =>
        row.map((cell) => cell.value),
      );
    }
    async function verifyDisk(
      variant: string,
      url: string,
      disk: string,
      since: number,
    ) {
      // A fresh process and a direct, blocked gateway exclude warm page caches.
      const start = performance.now();
      const remote = r2.totals.remote;
      r2.access.available = false;
      const node = await startNode(url, disk);
      try {
        assert.deepEqual(await eventually(() => read(url, latest), 120_000), [
          point.map(String),
        ]);
        assert.deepEqual(await read(url, catalog), expectedProducts);
        assert.deepEqual(
          await read(url, orders),
          expectedOrders.map((row) => row.map(String)),
        );
        assert.equal(r2.totals.remote, remote, "offline proof contacted R2");
        console.log(
          JSON.stringify({
            variant,
            role: url === primary ? "primary" : "replica",
            phase: "offlineVerified",
            fromStartMs: ms(performance.now() - since),
            offlineVerifyMs: ms(performance.now() - start),
          }),
        );
      } finally {
        await node.stop("SIGKILL");
        r2.access.available = true;
      }
    }
    const report = (
      variant: string,
      role: string,
      phase: string,
      since: number,
      end: number,
    ) =>
      console.log(
        JSON.stringify({
          variant,
          role,
          phase,
          tip,
          ...traffic(r2.calls, since, end),
        }),
      );
    async function measure(variant: string, open: SourceFactory) {
      {
        const since = performance.now();
        const source = await open();
        const disk = variant + "-replica";
        try {
          const node = await startNode(replica, disk, source.env);
          try {
            await Promise.all([
              eventually(() => read(replica, latest), 180_000, 50).then(
                (rows) => {
                  assert.deepEqual(rows, [point.map(String)]);
                  report(
                    variant,
                    "replica",
                    "firstLookup",
                    since,
                    performance.now(),
                  );
                },
              ),
              eventually(
                async () => assert.equal(await appliedRevision(replica), tip),
                180_000,
                50,
              ).then(() =>
                report(variant, "replica", "applied", since, performance.now()),
              ),
            ]);
          } finally {
            await node.stop("SIGKILL");
          }
        } finally {
          await source.stop();
        }
        await verifyDisk(variant, replica, disk, since);
      }
      {
        const since = performance.now();
        const source = await open();
        const disk = variant + "-primary";
        try {
          await recoverWriter(
            primary,
            join(room.root, disk),
            ["--s3", "--storage-prefix", prefix],
            source.env,
            binary,
          );
          report(variant, "primary", "recoverCLI", since, performance.now());
          const node = await startNode(primary, disk, source.env);
          try {
            assert.deepEqual(
              await eventually(() => read(primary, latest), 120_000, 50),
              [point.map(String)],
            );
            report(variant, "primary", "firstLookup", since, performance.now());
          } finally {
            await node.stop("SIGKILL");
          }
        } finally {
          await source.stop();
        }
        await verifyDisk(variant, primary, disk, since);
      }
      console.log(
        JSON.stringify({
          variant,
          offlineRestartVerified: true,
          products: expectedProducts.length,
          orders: expectedOrders.length,
        }),
      );
    }
    const direct = async () => ({ env, stop: async () => {} });
    await measure("baseline1", direct);
    const prepareStart = performance.now();
    const openPack = await prepareRecoveryPack(env, prefix);
    report("pack", "preparation", "build", prepareStart, performance.now());
    await measure("pack1", openPack);
    await measure("pack2", openPack);
    await measure("baseline2", direct);
  });
}, 1_500_000);
