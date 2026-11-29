import { expect, test } from "bun:test";
import { join } from "node:path";
import { execute } from "./cluster-scenarios";
import {
  binary,
  buildTestServer,
  encryptionKey,
  eventually,
  workspace,
} from "./fixtures";
import {
  balancedSqlUrl,
  leaderTerm,
  quorumFixture,
  quorumStatus,
  waitForArchive,
  withQuorumArchive,
} from "./quorum-fixture";
import { verifyPaymentFailover } from "./quorum-payments";

buildTestServer();

test(
  "an empty voter restores redundancy with R2 offline and fences its old disk",
  () =>
    withQuorumArchive(async (env, archive) => {
      const cluster = await quorumFixture(env);
      const writer = await cluster.readyLeader();
      const others = cluster.voters.filter((url) => url !== writer);
      const retired = (await quorumStatus(writer)).node_id;
      await execute(
        writer,
        "CREATE TABLE ledger(id INTEGER PRIMARY KEY, cents INTEGER NOT NULL)",
      );
      archive.access.available = false;
      const pay = (url: string, id: number) =>
        execute(
          url,
          `INSERT INTO ledger VALUES (${id}, ${id * 109}) ON CONFLICT(id) DO NOTHING`,
          { timeoutMs: 2000 },
        );
      const verify = async (url: string, ids: number[], replica = false) => {
        const { result } = await execute(
          url,
          "SELECT id, cents FROM ledger ORDER BY id",
          {
            read: replica ? "replica" : undefined,
          },
        );
        expect(result.rows).toEqual(
          ids.map((id) =>
            [id, id * 109].map((n) => ({ type: "integer", value: String(n) })),
          ),
        );
      };
      await pay(writer, 1);
      const lostAt = performance.now();
      await cluster.kill(writer);
      // The request can time out with an unknown outcome. Retry by payment ID.
      await eventually(() => pay(others[0], 2), 60_000);
      const interruptionMs = performance.now() - lostAt;
      const replacementStarted = performance.now();
      cluster.selectDisk(writer, "replacement");
      await cluster.start(writer, retired);
      await eventually(async () => {
        const states = await Promise.all(cluster.voters.map(quorumStatus));
        const ids = states.map((s) => s.node_id).sort((a, b) => a - b);
        expect(new Set(ids).size).toBe(3);
        expect(ids).not.toContain(retired);
        for (const state of states) expect(state.voters).toEqual([ids]);
        await verify(writer, [1, 2], true);
      }, 90_000);
      const redundancyMs = performance.now() - replacementStarted;
      await pay(writer, 3);
      const nextLoss = others[0];
      const survivor = others[1];
      await cluster.kill(nextLoss);
      await eventually(() => pay(writer, 4), 60_000);
      await verify(survivor, [1, 2, 3, 4]);

      // Only the original disk and one current voter are online. Even with its
      // old address and election state, the retired writer cannot supply a vote.
      await cluster.kill(writer);
      cluster.selectDisk(writer, new URL(writer).port);
      await cluster.start(writer);
      await Promise.all(
        [writer, survivor].map((url) => expect(pay(url, 5)).rejects.toThrow()),
      );
      await cluster.kill(writer);
      cluster.selectDisk(writer, "replacement");
      await cluster.start(writer);
      await eventually(() => pay(survivor, 5), 60_000);
      await verify(writer, [1, 2, 3, 4, 5]);
      console.log(
        JSON.stringify({
          scenario: "replace voter with archive blocked",
          interruptionMs,
          redundancyMs,
        }),
      );
    }),
  240_000,
);

test(
  "one application URL routes transactions, replica reads and writes after leader loss",
  () =>
    withQuorumArchive(async (env, archive) => {
      const cluster = await quorumFixture(env);
      const leaderToKill = await cluster.readyLeader();
      const live = new Set(cluster.voters);
      const app = balancedSqlUrl(live);
      await eventually(async () => {
        for (let i = 0; i < live.size; i++) await execute(app, "SELECT 1");
      });
      archive.access.available = false;
      await execute(app, "CREATE TABLE orders (id INTEGER PRIMARY KEY)");
      // Round robin sends BEGIN, INSERT and COMMIT to different ingress nodes.
      const write = await execute(app, "BEGIN IMMEDIATE");
      const changed = await execute(app, "INSERT INTO orders VALUES (1)", {
        baton: write.baton,
      });
      const { revision } = await execute(app, "COMMIT", {
        baton: changed.baton,
      });
      if (!revision) throw new Error("missing forwarded commit revision");
      const count = "SELECT count(*) FROM orders";
      const read = await execute(app, "BEGIN", {
        read: "replica",
        minimum: revision,
      });
      const pinned = await execute(app, count, {
        read: "replica",
        baton: read.baton,
      });
      expect(pinned.result.rows).toEqual([[{ type: "integer", value: "1" }]]);
      await execute(app, "INSERT INTO orders VALUES (2)");
      const again = await execute(app, count, {
        read: "replica",
        baton: pinned.baton,
      });
      expect(again.result.rows).toEqual(pinned.result.rows);
      await execute(app, "COMMIT", { read: "replica", baton: again.baton });
      await expect(
        execute(app, "DELETE FROM orders", { read: "replica" }),
      ).rejects.toThrow(/read.only|readonly|replica/i);

      await cluster.kill(leaderToKill);
      live.delete(leaderToKill);
      await eventually(
        () => execute(app, "INSERT OR IGNORE INTO orders VALUES (3)"),
        60_000,
      );
      for (let i = 0; i < live.size; i++) {
        expect((await execute(app, count)).result.rows).toEqual([
          [{ type: "integer", value: "3" }],
        ]);
      }
      for (let i = 0; i < live.size; i++) {
        expect((await fetch(app + "/ready/leader")).status).toBe(204);
      }
    }),
  120_000,
);

test(
  "different followers persist consecutive commits and elect the complete history with the archive offline",
  () => withQuorumArchive(verifyPaymentFailover),
  300_000,
);

test(
  "a reachable but lagging archive cannot give a lone voter write authority",
  () =>
    withQuorumArchive(async (env, archive) => {
      const cluster = await quorumFixture(env);
      const writer = await cluster.readyLeader();
      const [survivor, offline] = cluster.voters.filter((v) => v !== writer);
      await execute(writer, "CREATE TABLE payments(id INTEGER PRIMARY KEY)");
      const seed = await execute(writer, "INSERT INTO payments VALUES (1)");
      await waitForArchive(writer, Number(seed.revision));
      archive.access.available = false;
      await cluster.kill(offline);
      const ack = await execute(writer, "INSERT INTO payments VALUES (2)");
      expect(Number(ack.revision)).toBeGreaterThan(Number(seed.revision));
      const ledger = "SELECT id FROM payments ORDER BY id";
      const rows = (...ids: number[]) =>
        ids.map((id) => [{ type: "integer", value: String(id) }]);
      await eventually(async () => {
        expect(
          (
            await execute(survivor, ledger, {
              read: "replica",
              minimum: ack.revision!,
            })
          ).result.rows,
        ).toEqual(rows(1, 2));
      });
      await cluster.kill(writer);
      archive.access.available = true;
      // The live replica has row 2, and the independent archive export has only row 1.
      const { root } = await workspace("behind-archive");
      const file = join(root, "backup.sqlite");
      await Bun.$`${binary} dump ${file} --s3 --storage-prefix quorum`
        .cwd(root)
        .env({ ...env, LIMEBASE_ENCRYPTION_KEY: encryptionKey })
        .quiet();
      expect(
        (await Bun.$`sqlite3 -readonly ${file} ${ledger}`.text()).trim(),
      ).toBe("1");
      // Let this survivor campaign well past its election timeout while R2 is reachable.
      await Bun.sleep(6500);
      await expect(
        execute(survivor, "INSERT INTO payments VALUES (3)"),
      ).rejects.toThrow();
      expect(
        (await execute(survivor, ledger, { read: "replica" })).result.rows,
      ).toEqual(rows(1, 2));
      await cluster.start(offline);
      const elected = await cluster.readyLeader();
      expect((await execute(elected, ledger)).result.rows).toEqual(rows(1, 2));
      await waitForArchive(elected, Number(ack.revision));
      await Promise.all([cluster.kill(offline), cluster.kill(survivor)]);
    }),
  180_000,
);

test(
  "a stale preferred voter elects the complete survivor and rejoins without preempting",
  () =>
    withQuorumArchive(async (env) => {
      const cluster = await quorumFixture(env, binary, "quorum", [0, 1]);
      await cluster.readyLeader();
      const [preferred] = cluster.voters;
      await cluster.kill(preferred);
      const owner = await cluster.readyLeader();
      const survivor = cluster.voters.find(
        (url) => url !== preferred && url !== owner,
      )!;
      await execute(owner, "CREATE TABLE orders(id INTEGER PRIMARY KEY)");
      const order = await execute(owner, "INSERT INTO orders VALUES (71)");
      const revision = order.revision;
      if (!revision) throw new Error("missing commit revision for order 71");
      await cluster.kill(owner);
      // The first choice missed the order. The only majority now includes
      // that stale voter and the survivor that persisted the acknowledgment.
      await cluster.start(preferred);
      expect(await cluster.readyLeader()).toBe(survivor);
      await eventually(async () => {
        const { result } = await execute(preferred, "SELECT id FROM orders", {
          read: "replica",
          minimum: revision,
        });
        expect(result.rows).toEqual([[{ type: "integer", value: "71" }]]);
      });
      await cluster.start(owner);
      // Give both returning voters more than the longest 3.2 s campaign window.
      await Bun.sleep(3500);
      expect(await cluster.readyLeader()).toBe(survivor);
    }),
  120_000,
);

test(
  "a paused writer returning after election cannot commit its abandoned transaction",
  () =>
    withQuorumArchive(async (env, archive) => {
      const cluster = await quorumFixture(env);
      const original = await cluster.readyLeader();
      const survivors = cluster.voters.filter((url) => url !== original);
      await execute(
        original,
        "CREATE TABLE accounts(id INTEGER PRIMARY KEY, balance INTEGER)",
      );
      await execute(original, "INSERT INTO accounts VALUES (1, 10)");
      const oldTx = await execute(original, "BEGIN IMMEDIATE");
      const held = await execute(
        original,
        "UPDATE accounts SET balance = 999 WHERE id=1",
        oldTx,
      );
      archive.access.available = false;
      cluster.signal(original, "SIGSTOP");
      try {
        const successor = await cluster.readyLeader(survivors);
        await execute(
          successor,
          "UPDATE accounts SET balance = balance + 5 WHERE id=1",
        );
      } finally {
        cluster.signal(original, "SIGCONT");
      }
      await expect(execute(original, "COMMIT", held)).rejects.toThrow();
      const leader = await cluster.readyLeader();
      expect(leader).not.toBe(original);
      const verify = async (node: string, replica: boolean) => {
        const { result } = await execute(
          node,
          "SELECT balance FROM accounts WHERE id=1",
          {
            read: replica ? "replica" : undefined,
          },
        );
        expect(result.rows).toEqual([[{ type: "integer", value: "15" }]]);
      };
      await verify(leader, false);
      await eventually(() => verify(original, true));
    }),
  180_000,
);

test(
  "a checkpoint over 32 MiB survives leader loss and exports from the archive alone",
  () =>
    withQuorumArchive(async (env, archive) => {
      const cluster = await quorumFixture(env);
      const leader = await cluster.readyLeader();
      await execute(
        leader,
        "CREATE TABLE assets(id INTEGER PRIMARY KEY, data BLOB)",
      );
      archive.access.available = false;
      // Every byte is reproducible, including bytes spanning the staged object boundaries.
      const data =
        "CAST(replace(hex(zeroblob(17*1024*1024)), '00', 'q!') AS BLOB)";
      const write = await execute(
        leader,
        `INSERT INTO assets VALUES (1, ${data})`,
        { timeoutMs: 120_000 },
      );
      expect(Number(write.revision)).toBeGreaterThan(0);
      await cluster.kill(leader);
      const successor = await cluster.readyLeader();
      const term = await leaderTerm(successor);
      const verify = `SELECT length(data), data = ${data} FROM assets WHERE id = 1`;
      const result = await execute(successor, verify, { timeoutMs: 120_000 });
      expect(await leaderTerm(successor)).toBe(term);
      expect(result.result.rows).toEqual([
        [
          { type: "integer", value: String(34 * 1024 * 1024) },
          { type: "integer", value: "1" },
        ],
      ]);
      archive.access.available = true;
      await waitForArchive(successor, Number(write.revision));
      const { root } = await workspace("quorum-archive-restore");
      const archiveEnv = { ...env, LIMEBASE_ENCRYPTION_KEY: encryptionKey };
      const direct =
        await Bun.$`${binary} query "CREATE TABLE archive_divergence(id INTEGER)" --s3 --storage-prefix quorum`
          .cwd(root)
          .env(archiveEnv)
          .nothrow()
          .quiet();
      expect(direct.exitCode).not.toBe(0);
      expect(direct.stderr.toString()).toMatch(
        /writer fenced|owned by a voter cluster/,
      );
      const cleanup =
        await Bun.$`${binary} cleanup --s3 --storage-prefix quorum --apply`
          .cwd(root)
          .env(archiveEnv)
          .nothrow()
          .quiet();
      expect(cleanup.exitCode).not.toBe(0);
      expect(cleanup.stderr.toString()).toContain("owned by a voter cluster");
      const next = await execute(
        successor,
        "INSERT INTO assets VALUES (2, x'42')",
      );
      await waitForArchive(successor, Number(next.revision));
      await Promise.all(
        cluster.voters.filter((url) => url !== leader).map(cluster.kill),
      );
      const file = join(root, "restore.sqlite");
      await Bun.$`${binary} dump ${file} --s3 --storage-prefix quorum`
        .cwd(root)
        .env(archiveEnv)
        .quiet();
      const restored =
        await Bun.$`sqlite3 -readonly ${file} ${verify + ";SELECT hex(data) FROM assets WHERE id=2;SELECT count(*) FROM sqlite_master WHERE name='archive_divergence';PRAGMA integrity_check"}`.text();
      expect(restored.trim().split("\n")).toEqual([
        `${34 * 1024 * 1024}|1`,
        "42",
        "0",
        "ok",
      ]);
    }),
  300_000,
);
