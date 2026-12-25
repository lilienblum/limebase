import assert from "node:assert/strict";
import { connect } from "@tursodatabase/serverless";
import { LibsqlError, type Client } from "@libsql/client/http";

export const rowsPerRequest = 16;
const customers = 1_024;
export const seeded = customers * rowsPerRequest;
const insertOrders =
  "INSERT INTO orders(id,customer,cents) VALUES " +
  Array<string>(rowsPerRequest).fill("(?,?,?)").join(",");
const customer = (id: number) => id % customers;
const cents = (id: number) => 100 + ((id * 17) % 20_000);

function orderValues(first: number, count: number) {
  return Array.from({ length: count }, (_, i) => {
    const id = first + i;
    return "(" + [id, customer(id), cents(id)].join(",") + ")";
  }).join(",");
}

export function* seedStatements() {
  yield "CREATE TABLE orders(id INTEGER PRIMARY KEY, customer INTEGER NOT NULL, cents INTEGER NOT NULL)";
  yield "CREATE INDEX orders_by_customer ON orders(customer, id DESC)";
  for (let first = 0; first < seeded; first += 128) {
    yield "INSERT INTO orders VALUES " + orderValues(first, 128);
  }
}

export async function seed(db: Client) {
  for (const sql of seedStatements()) await db.execute(sql);
}

export const ledgerSql =
  "SELECT count(*), min(id), max(id), count(CASE WHEN customer != id % 1024 OR cents != 100 + id * 17 % 20000 THEN 1 END) FROM orders";

export async function verify(db: Client, count: number) {
  const result = await db.execute(ledgerSql);
  assert.deepEqual(Array.from(result.rows[0]), [count, 0, count - 1, 0]);
}

export async function verifyWrites(
  db: Client,
  first: number,
  attempts: number,
  rejected: number[],
) {
  const skipped = new Set(rejected);
  // Bound the response size even when a large load has just one rejected batch.
  const batchesPerPage = 32;
  for (let batch = 0; batch < attempts; batch += batchesPerPage) {
    const end = Math.min(batch + batchesPerPage, attempts);
    const expected: number[][] = [];
    for (let i = batch; i < end; i++) {
      if (skipped.has(i)) continue;
      const start = first + i * rowsPerRequest;
      for (let id = start; id < start + rowsPerRequest; id++) {
        expected.push([id, customer(id), cents(id)]);
      }
    }
    const result = await db.execute({
      sql: "SELECT id,customer,cents FROM orders WHERE id >= ? AND id < ? ORDER BY id",
      args: [first + batch * rowsPerRequest, first + end * rowsPerRequest],
    });
    assert.deepEqual(
      result.rows.map((row) => Array.from(row)),
      expected,
    );
  }
}

export const readCustomer = (n: number) => customer(n * 101 + 113);
export const customerOrdersSql =
  "SELECT id,customer,cents FROM orders WHERE customer=? ORDER BY id DESC LIMIT ?";

export function verifyCustomerOrders(
  rows: readonly ArrayLike<unknown>[],
  buyer: number,
) {
  assert.equal(rows.length, rowsPerRequest);
  for (const [i, row] of rows.entries()) {
    const id = seeded - customers + buyer - i * customers;
    assert.equal(row[0], id);
    assert.equal(row[1], buyer);
    assert.equal(row[2], cents(id));
  }
}

export async function read(db: Client, n: number) {
  const buyer = readCustomer(n);
  const result = await db.execute({
    sql: customerOrdersSql,
    args: [buyer, rowsPerRequest],
  });
  verifyCustomerOrders(result.rows, buyer);
}

export function tursoReaders(url: string, token: string, readers: number) {
  // Each Turso connection serializes its requests. Give each reader a connection.
  const clients = Array.from({ length: readers }, () =>
    connect({ url, authToken: token }),
  );
  const idle = clients.slice();
  return {
    async read(i: number, method: "all" | "batch") {
      const buyer = readCustomer(i);
      const args = [buyer, rowsPerRequest];
      const client = idle.pop()!;
      try {
        const rows: { id: number; customer: number; cents: number }[] =
          method === "all"
            ? await client.all(customerOrdersSql, args)
            : (await client.batch([{ sql: customerOrdersSql, args }]))[0].rows;
        verifyCustomerOrders(
          rows.map((r) => [r.id, r.customer, r.cents]),
          buyer,
        );
      } finally {
        idle.push(client);
      }
    },
    async [Symbol.asyncDispose]() {
      await Promise.all(clients.map((client) => client.close()));
    },
  };
}

export async function write(db: Client, first: number) {
  const args: number[] = [];
  for (let id = first; id < first + rowsPerRequest; id++) {
    args.push(id, customer(id), cents(id));
  }
  const result = await db.execute({ sql: insertOrders, args });
  assert.equal(result.rowsAffected, rowsPerRequest);
}

export function transactionSql(begin: string, first: number) {
  // Two inserts are atomic together. Each client owns a disjoint range of IDs.
  const half = rowsPerRequest / 2;
  const statements = [begin];
  for (const start of [first, first + half]) {
    statements.push(
      "INSERT INTO orders(id,customer,cents) VALUES " +
        orderValues(start, half),
    );
  }
  statements.push("COMMIT");
  return statements.join(";");
}

export async function writeTransaction(
  db: Client,
  begin: string,
  first: number,
) {
  await db.executeMultiple(transactionSql(begin, first));
}

export async function load(
  count: number,
  clients: number,
  operation: (i: number) => Promise<void>,
  schedule?: Float64Array,
) {
  const latency = new Float64Array(count);
  const rejected: number[] = [];
  let next = 0;
  let failed = false;
  const start = performance.now();
  const workers = await Promise.allSettled(
    Array.from({ length: clients }, async () => {
      while (!failed && next < count) {
        const i = next++;
        const due = schedule ? start + schedule[i] : performance.now();
        if (schedule) {
          let remaining = due - performance.now();
          while (remaining > 0) {
            await Bun.sleep(Math.ceil(remaining));
            remaining = due - performance.now();
          }
        }
        try {
          await operation(i);
          latency[i] = performance.now() - due;
        } catch (error) {
          if (
            !(error instanceof LibsqlError) ||
            !(
              (error.cause as { status?: number } | undefined)?.status ===
                429 || error.code === "SQLITE_BUSY"
            )
          ) {
            failed = true;
            throw error;
          }
          rejected.push(i);
          latency[i] = Infinity;
        }
      }
    }),
  );
  const seconds = (performance.now() - start) / 1000;
  for (const worker of workers)
    if (worker.status === "rejected") throw worker.reason;
  latency.sort();
  const completed = count - rejected.length;
  return {
    seconds,
    rejected,
    completed_rows: completed * rowsPerRequest,
    requests_per_sec: completed / seconds,
    rows_per_sec: (completed * rowsPerRequest) / seconds,
    p95_ms: completed ? latency[Math.ceil(completed * 0.95) - 1] : Infinity,
  };
}
