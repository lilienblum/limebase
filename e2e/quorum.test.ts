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
  leaderTerm,
  quorumFixture,
  waitForArchive,
  withQuorumArchive,
} from "./quorum-fixture";
import { verifyPaymentFailover } from "./quorum-payments";

buildTestServer();

test(
  "different followers persist consecutive commits and elect the complete history with the archive offline",
  () => withQuorumArchive(verifyPaymentFailover),
  300_000,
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
        await Bun.$`${binary} query "CREATE TABLE archive_divergence(id INTEGER)" --s3 --prefix quorum`
          .cwd(root)
          .env(archiveEnv)
          .nothrow()
          .quiet();
      expect(direct.exitCode).not.toBe(0);
      expect(direct.stderr.toString()).toMatch(
        /writer fenced|owned by a voter cluster/,
      );
      const cleanup =
        await Bun.$`${binary} cleanup --s3 --prefix quorum --apply`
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
      await Bun.$`${binary} dump ${file} --s3 --prefix quorum`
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
