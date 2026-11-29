import assert from "node:assert/strict";
import { test } from "bun:test";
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
  quorumFixture,
  waitForArchive,
  withQuorumArchive,
} from "./quorum-fixture";

buildTestServer();

test(
  "the archive drains a blocked backlog in order while new writes continue",
  () =>
    withQuorumArchive(async (env, archive) => {
      const prefix = "archive-drain";
      const cluster = await quorumFixture(env, binary, prefix);
      const leader = await cluster.readyLeader();
      const status = async (): Promise<{
        archived_revision: number;
        oldest_unarchived_observed_ms?: number;
      }> => {
        const reply = await fetch(leader + "/cluster/v1/status?brief=true", {
          headers: { authorization: "Bearer cluster-integration-test" },
          signal: AbortSignal.timeout(2000),
        });
        assert.equal(reply.status, 200);
        return reply.json();
      };
      const table = await execute(
        leader,
        "CREATE TABLE ledger(id INTEGER PRIMARY KEY, cents INTEGER NOT NULL)",
      );
      const base = Number(table.revision);
      await waitForArchive(leader, base);
      archive.access.available = false;
      let count = 0;
      let last = base;
      const pay = async () => {
        const id = ++count;
        const { revision } = await execute(
          leader,
          `INSERT INTO ledger VALUES (${id}, ${id * 109})`,
        );
        assert.equal(Number(revision), last + 1);
        last = Number(revision);
      };
      for (let i = 0; i < 64; ++i) await pay();
      const lag = await eventually(async () => {
        const snapshot = await status();
        assert.equal(snapshot.archived_revision, base);
        assert((snapshot.oldest_unarchived_observed_ms ?? 0) > 0);
        return snapshot.oldest_unarchived_observed_ms;
      });

      const resumed = performance.now();
      let seen = base;
      let firstAdvance: { at: number; revision: number } | undefined;
      archive.access.available = true;
      do {
        await pay();
        await Bun.sleep(100);
        const next = (await status()).archived_revision;
        assert(next >= seen && next <= last);
        seen = next;
        if (!firstAdvance && seen > base)
          firstAdvance = { at: performance.now(), revision: seen };
        assert(
          performance.now() - resumed < 90_000,
          "archive did not catch up under live writes",
        );
      } while (seen !== last || count < 66);
      const elapsed = performance.now() - resumed;
      assert(firstAdvance);
      const afterFirstProgress = elapsed - (firstAdvance.at - resumed);
      console.log(
        JSON.stringify({
          scenario: "archive drain",
          backlog: 64,
          newWrites: count - 64,
          observedAgeMs: lag,
          resumeToCaughtUpMs: elapsed,
          firstObservedProgressMs: firstAdvance.at - resumed,
          revisionsPerSecondIncludingRetry: ((last - base) * 1000) / elapsed,
          foregroundWritesPerSecond: ((count - 64) * 1000) / elapsed,
          sampledArchiveRevisionsPerSecond:
            last > firstAdvance.revision
              ? ((last - firstAdvance.revision) * 1000) / afterFirstProgress
              : undefined,
        }),
      );
      await eventually(async () =>
        assert.equal((await status()).oldest_unarchived_observed_ms, 0),
      );
      await Promise.all(cluster.voters.map(cluster.kill));
      const { root } = await workspace("archive-drain-export");
      const file = join(root, "ledger.sqlite");
      await Bun.$`${binary} dump ${file} --s3 --storage-prefix ${prefix}`
        .cwd(root)
        .env({ ...env, LIMEBASE_ENCRYPTION_KEY: encryptionKey })
        .quiet();
      const rows =
        await Bun.$`sqlite3 -readonly ${file} "SELECT id, cents FROM ledger ORDER BY id; PRAGMA integrity_check"`.text();
      assert.deepEqual(rows.trim().split("\n"), [
        ...Array.from({ length: count }, (_, i) => `${i + 1}|${(i + 1) * 109}`),
        "ok",
      ]);
    }),
  240_000,
);
