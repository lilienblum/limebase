import assert from "node:assert/strict";
import { onTestFinished, test } from "bun:test";
import { clusterWorkspace, nodeAddresses } from "../cluster-scenarios";
import { eventually } from "../fixtures";
import { cloudSettings, storageConnection, storageScope } from "../storage";
import { binary, timeout } from "./commerce-node";
import { query, summarize } from "./workload";

test(
  "occasional durable payments alongside locally acknowledged cart edits on R2",
  async () => {
    const settings = cloudSettings("Cloudflare R2");
    const { client, env } = storageConnection(settings);
    const scope = storageScope(client, settings.bucket, "bench");
    onTestFinished(async () => {
      try {
        await scope.clean();
      } finally {
        client.destroy();
      }
    }, 120_000);
    const cluster = await clusterWorkspace(
      "payments",
      [],
      env,
      scope.prefix,
      binary,
    );
    const [first, replacement] = nodeAddresses(2);
    const ready = (url: string) =>
      eventually(async () => {
        assert.equal((await fetch(url + "/ready/leader")).status, 204);
      }, 120_000);
    const writer = await cluster.startNode(first);
    const durable = first + "/durable";
    const rounds = 24;
    const cartsPerPayment = 19;
    const samples: Record<string, number[]> = { cart: [], payment: [] };
    let cartEdits = 0;
    async function editCarts(count: number) {
      for (let n = 0; n < count; n++) {
        const edit = cartEdits++;
        const start = performance.now();
        await query(
          first,
          "INSERT INTO carts VALUES (?, ?, 1) ON CONFLICT(customer, sku) DO UPDATE SET qty=qty+1",
          { args: [edit % 17, (edit * 11) % 23] },
        );
        samples.cart.push(performance.now() - start);
        await Bun.sleep(50);
      }
    }
    async function pay(id: number) {
      const start = performance.now();
      const result = await query(
        durable,
        "INSERT INTO payments VALUES (?, ?, ?)",
        { args: [id, id % 17, 1000 + id] },
      );
      assert.equal(result.changed, 1);
      samples.payment.push(performance.now() - start);
    }
    try {
      await ready(first);
      for (const sql of [
        "CREATE TABLE carts(customer INTEGER, sku INTEGER, qty INTEGER NOT NULL, PRIMARY KEY(customer,sku))",
        "CREATE TABLE payments(id INTEGER PRIMARY KEY, customer INTEGER NOT NULL, cents INTEGER NOT NULL)",
        "CREATE TABLE ledger(payment_id INTEGER NOT NULL, account TEXT NOT NULL, cents INTEGER NOT NULL, PRIMARY KEY(payment_id,account))",
        "CREATE TRIGGER post_payment AFTER INSERT ON payments BEGIN INSERT INTO ledger VALUES(new.id,'buyer',-new.cents),(new.id,'merchant',new.cents); END",
      ])
        await query(durable, sql);
      for (let id = 1; id <= rounds; id++) {
        const before = id === rounds ? cartsPerPayment : 9;
        await editCarts(before);
        const results = await Promise.allSettled([
          pay(id),
          editCarts(cartsPerPayment - before),
        ]);
        for (const result of results)
          if (result.status === "rejected") throw result.reason;
      }
    } finally {
      await writer.stop("SIGKILL");
    }
    const cold = await cluster.startNode(replacement);
    try {
      await ready(replacement);
      const paid = Array.from({ length: rounds }, (_, i) => [
        i + 1,
        (i + 1) % 17,
        1001 + i,
      ]);
      assert.deepEqual(
        (await query(replacement, "SELECT * FROM payments ORDER BY id")).rows,
        paid,
      );
      const postings = paid.flatMap(([id, , cents]) => [
        [id, "buyer", -cents],
        [id, "merchant", cents],
      ]);
      assert.deepEqual(
        (
          await query(
            replacement,
            "SELECT * FROM ledger ORDER BY payment_id, account",
          )
        ).rows,
        postings,
      );
      assert.deepEqual(
        (await query(replacement, "SELECT sum(qty) FROM carts")).rows,
        [[rounds * cartsPerPayment]],
      );
      console.log(
        JSON.stringify({
          cartEdits,
          recoveredPayments: paid.length,
          recoveredPostings: postings.length,
          latency: summarize(samples),
        }),
      );
    } finally {
      await cold.stop("SIGKILL");
    }
  },
  timeout,
);
