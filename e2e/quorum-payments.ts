import { expect } from "bun:test";
import { join } from "node:path";
import { execute } from "./cluster-scenarios";
import { binary, encryptionKey, eventually, workspace } from "./fixtures";
import { quorumFixture, waitForArchive } from "./quorum-fixture";

export async function verifyPaymentFailover(
  env: NodeJS.ProcessEnv,
  archive: { access: { available: boolean }; totals: { requests: number } },
  prefix = "quorum",
) {
  const cluster = await quorumFixture(env, binary, prefix);
  const a = await cluster.readyLeader();
  const [b, c] = cluster.voters.filter((voter) => voter !== a);
  await execute(
    a,
    "CREATE TABLE payments(id INTEGER PRIMARY KEY, cents INTEGER NOT NULL)",
  );
  const insert = (url: string, id: number, cents: number) =>
    execute(
      url,
      `INSERT INTO payments VALUES (${id}, ${cents}) ON CONFLICT(id) DO NOTHING`,
    );
  async function checkPayments(
    url: string,
    expected: number[][],
    replica = false,
  ) {
    const { result } = await execute(
      url,
      "SELECT id, cents FROM payments ORDER BY id",
      {
        read: replica ? "replica" : undefined,
      },
    );
    expect(result.rows).toEqual(
      expected.map((row) =>
        row.map((n) => ({ type: "integer", value: String(n) })),
      ),
    );
  }
  await Promise.all(
    [b, c].map((url) => eventually(() => checkPayments(url, [], true), 60_000)),
  );
  archive.access.available = false;
  const requestsBeforeOutage = archive.totals.requests;

  // At acceptance of each write exactly two voter processes are alive. The
  // second follower starts from a disk which never saw the first payment.
  await cluster.kill(c);
  const first = await insert(a, 101, 1900);
  expect(first.revision).toMatch(/^\d+$/);
  await cluster.kill(b);
  await cluster.start(c);
  expect(await cluster.readyLeader()).toBe(a);
  const second = await insert(a, 102, 2700);
  // Kill before any further query, watermark poll, or graceful shutdown.
  await cluster.kill(a);
  expect(Number(second.revision)).toBe(Number(first.revision) + 1);

  await cluster.start(b);
  const elected = await cluster.readyLeader();
  expect(elected).toBe(c);
  const firstPayments = [
    [101, 1900],
    [102, 2700],
  ];
  await checkPayments(c, firstPayments);
  await eventually(() => checkPayments(b, firstPayments, true));
  await insert(c, 103, 3900);
  expect(archive.totals.requests).toBeGreaterThan(requestsBeforeOutage);

  // Fail a second voter. A timed-out operation can still be committed later.
  // Retry by the same payment ID after restarting both surviving disks.
  await cluster.kill(b);
  await Promise.all([
    expect(insert(c, 104, 4100)).rejects.toThrow(),
    expect(
      execute(c, "SELECT cents FROM payments WHERE id=101"),
    ).rejects.toThrow(),
  ]);
  await cluster.kill(c);
  await Promise.all([cluster.start(b), cluster.start(c)]);
  const recovered = await cluster.readyLeader();
  await insert(recovered, 104, 4100);
  // The retry can be a no-op if the original attempt committed in recovery.
  // A fresh payment supplies an unambiguous final receipt for the archive.
  const last = await insert(recovered, 105, 5000);
  const expected = [...firstPayments, [103, 3900], [104, 4100], [105, 5000]];
  await checkPayments(recovered, expected);
  await cluster.start(a);
  await eventually(() => checkPayments(a, expected, true), 60_000);
  await expect(
    execute(a, "DELETE FROM payments", { read: "replica" }),
  ).rejects.toThrow(/read.only|readonly|replica/i);
  await checkPayments(recovered, expected);
  archive.access.available = true;
  await waitForArchive(recovered, Number(last.revision));
  await Promise.all(cluster.voters.map(cluster.kill));
  const { root } = await workspace("quorum-payment-archive");
  const file = join(root, "payments.sqlite");
  await Bun.$`${binary} dump ${file} --s3 --storage-prefix ${prefix}`
    .cwd(root)
    .env({ ...env, LIMEBASE_ENCRYPTION_KEY: encryptionKey })
    .quiet();
  const ledger =
    await Bun.$`sqlite3 -readonly ${file} "SELECT id, cents FROM payments ORDER BY id; PRAGMA integrity_check"`.text();
  expect(ledger.trim().split("\n")).toEqual([
    ...expected.map((row) => row.join("|")),
    "ok",
  ]);
}
