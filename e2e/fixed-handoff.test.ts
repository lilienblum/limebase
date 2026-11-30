import assert from "node:assert/strict";
import { onTestFinished, test } from "bun:test";
import { waitForArchive, withArchive } from "./archive-fixture";
import {
  advertisedPrimary,
  appliedRevision,
  clusterWorkspace,
  execute,
  nodeAddresses,
} from "./cluster-scenarios";
import { authToken, buildTestServer, eventually } from "./fixtures";
import { streamRelay } from "./stream-relay";

buildTestServer();

const peerToken = "cluster-integration-test";

function handoff(candidate: string, token = peerToken) {
  return fetch(candidate + "/cluster/v1/handoff", {
    method: "POST",
    headers: { authorization: "Bearer " + token },
    signal: AbortSignal.timeout(30_000),
  });
}

async function takeOver(candidate: string) {
  const response = await handoff(candidate);
  assert.equal(response.status, 200, await response.text());
}

async function expectLedger(database: string, ids: number[], local = false) {
  const { result } = await execute(
    database,
    "SELECT id FROM ledger ORDER BY id",
    {
      read: local ? "replica" : undefined,
    },
  );
  assert.deepEqual(
    result.rows,
    ids.map((id) => [{ type: "integer", value: String(id) }]),
  );
}

test(
  "an offline handoff moves one database, survives both restarts, and can move back",
  () =>
    withArchive(async (env, archive) => {
      const [a, b] = nodeAddresses(2);
      const room = await clusterWorkspace(
        "handoff",
        ["orders", "catalog"],
        env,
      );
      const startA = () => room.startNode(a);
      const startB = () => room.startNode(b, { writerUrl: a });
      let first = await startA();
      let second = await startB();
      const aOrders = a + "/databases/orders";
      const bOrders = b + "/databases/orders";
      const aCatalog = a + "/databases/catalog";
      const bCatalog = b + "/databases/catalog";

      const orders = await eventually(() =>
        execute(aOrders, "CREATE TABLE ledger(id INTEGER PRIMARY KEY)"),
      );
      await eventually(() =>
        execute(aCatalog, "CREATE TABLE catalog(id INTEGER PRIMARY KEY)"),
      );
      await waitForArchive(aOrders, Number(orders.revision));
      await eventually(async () =>
        assert.equal(await appliedRevision(bOrders), Number(orders.revision)),
      );
      assert.equal((await handoff(bOrders, authToken)).status, 401);
      assert.equal(await advertisedPrimary(bOrders), aOrders);
      archive.access.available = false;

      const firstOrder = await execute(
        aOrders,
        "INSERT INTO ledger VALUES (1)",
      );
      await eventually(async () =>
        assert.equal(
          await appliedRevision(bOrders),
          Number(firstOrder.revision),
        ),
      );
      const snapshot = await execute(bOrders, "BEGIN", { read: "replica" });
      assert(snapshot.baton);

      const begin = await execute(aOrders, "BEGIN");
      assert(begin.baton);
      const pending = await execute(aOrders, "INSERT INTO ledger VALUES (99)", {
        baton: begin.baton,
      });
      assert(pending.baton);

      await takeOver(bOrders);
      await assert.rejects(
        execute(aOrders, "COMMIT", { baton: pending.baton }),
      );
      assert.equal(await advertisedPrimary(aOrders), bOrders);
      assert.equal(await advertisedPrimary(bOrders), bOrders);
      assert.equal(await advertisedPrimary(bCatalog), aCatalog);
      await execute(bCatalog, "INSERT INTO catalog VALUES (1)");
      await execute(aOrders, "INSERT INTO ledger VALUES (2)");
      await expectLedger(bOrders, [1, 2]);

      // The session opened on B before the move. A must still recognize its
      // signed baton and forward it to the original pinned snapshot on B.
      const pinned = await execute(
        aOrders,
        "SELECT id FROM ledger ORDER BY id",
        {
          read: "replica",
          baton: snapshot.baton,
        },
      );
      assert.deepEqual(pinned.result.rows, [[{ type: "integer", value: "1" }]]);
      assert(pinned.baton);
      await execute(aOrders, "COMMIT", {
        read: "replica",
        baton: pinned.baton,
      });

      // Both processes restart with their original command lines and the bucket still offline.
      await Promise.all([first.stop("SIGKILL"), second.stop("SIGKILL")]);
      first = await startA();
      assert.equal(await advertisedPrimary(aOrders), bOrders);
      await assert.rejects(execute(aOrders, "INSERT INTO ledger VALUES (98)"));
      await eventually(() => execute(aCatalog, "SELECT id FROM catalog"));
      await execute(aCatalog, "INSERT INTO catalog VALUES (2)");
      await first.stop("SIGKILL");
      second = await startB();
      await eventually(() => expectLedger(bOrders, [1, 2]));
      // The owner's previous response may have been lost. A completed retry
      // works even with the former writer and object storage both unavailable.
      await takeOver(bOrders);
      const third = await execute(bOrders, "INSERT INTO ledger VALUES (3)");
      first = await startA();
      await eventually(async () =>
        assert.equal(await appliedRevision(aOrders), Number(third.revision)),
      );
      await expectLedger(aOrders, [1, 2, 3], true);

      await takeOver(aOrders);
      await second.stop("SIGKILL");
      await execute(aOrders, "INSERT INTO ledger VALUES (4)");
      await expectLedger(aOrders, [1, 2, 3, 4]);
      archive.access.available = true;
      const final = await execute(aOrders, "INSERT INTO ledger VALUES (5)");
      await waitForArchive(aOrders, Number(final.revision));
      await first.stop("SIGKILL");
    }),
  150_000,
);

test(
  "only the named recipient can finish a handoff after the grant response is lost",
  () =>
    withArchive(async (env, archive) => {
      const [backend, a, b, c] = nodeAddresses(4);
      const room = await clusterWorkspace("handoff-grant", [], env);
      let blockGrant = true;
      let dropped = 0;
      let writeBeforeGrant = false;
      let requestedCatchUp = 0;
      const relay = await streamRelay(backend, Number(new URL(a).port), {
        async beforeForward(path) {
          if (writeBeforeGrant && path.endsWith("/handoff/grant")) {
            writeBeforeGrant = false;
            // This commit lands after B chose its receipt but before A freezes.
            await execute(backend, "INSERT INTO ledger VALUES (1)");
          }
        },
        dropResponse(path, status) {
          if (status === 202 && path.endsWith("/handoff/grant")) {
            requestedCatchUp++;
          }
          if (blockGrant && status === 200 && path.endsWith("/handoff/grant")) {
            dropped++;
            return true;
          }
          return false;
        },
      });
      onTestFinished(() => relay.close());
      const startA = () => room.startNode(a, { listen: new URL(backend).host });
      const startB = () => room.startNode(b, { writerUrl: a });
      let source = await startA();
      let candidate = await startB();
      const other = await room.startNode(c, { writerUrl: a });
      const table = await eventually(() =>
        execute(a, "CREATE TABLE ledger(id INTEGER PRIMARY KEY)"),
      );
      await waitForArchive(a, Number(table.revision));
      await eventually(async () =>
        assert.equal(await appliedRevision(b), Number(table.revision)),
      );
      await eventually(async () =>
        assert.equal(await appliedRevision(c), Number(table.revision)),
      );
      archive.access.available = false;
      await source.stop("SIGKILL");
      assert.equal((await handoff(b)).ok, false);
      await assert.rejects(execute(b, "INSERT INTO ledger VALUES (97)"));
      source = await startA();
      await eventually(() => expectLedger(a, []));
      writeBeforeGrant = true;
      const attempt = handoff(b).then(
        (r) => r.ok,
        () => false,
      );
      await eventually(() => assert(dropped > 0));
      assert(requestedCatchUp > 0);
      await Promise.all([source.stop("SIGKILL"), candidate.stop("SIGKILL")]);
      assert.equal(await attempt, false);

      source = await startA();
      assert.equal((await handoff(c)).ok, false);
      await assert.rejects(execute(a, "INSERT INTO ledger VALUES (98)"));
      await assert.rejects(execute(c, "INSERT INTO ledger VALUES (99)"));
      candidate = await startB();
      blockGrant = false;
      await eventually(() => takeOver(b));
      const newWrite = await execute(b, "INSERT INTO ledger VALUES (2)");
      await eventually(async () =>
        assert.equal(await appliedRevision(c), Number(newWrite.revision)),
      );
      await expectLedger(c, [1, 2], true);
      const checkpoint = await execute(c, "INSERT INTO ledger VALUES (3)");
      await source.stop("SIGKILL");
      await expectLedger(b, [1, 2, 3]);
      archive.access.available = true;
      await waitForArchive(b, Number(checkpoint.revision));
      await Promise.all([candidate.stop("SIGKILL"), other.stop("SIGKILL")]);
      const cwd = room.nodeDir(b) + "-empty";
      await room.recover(b, cwd);
      archive.access.available = false;
      const restored = await room.startNode(b, { cwd });
      await eventually(() => expectLedger(restored.url, [1, 2, 3]));
      await restored.stop("SIGKILL");
    }),
  150_000,
);

test(
  "a stale launch of the original writer cannot win and a replica can miss two handoffs",
  () =>
    withArchive(async (env, archive) => {
      const [a, b, c] = nodeAddresses(3);
      const room = await clusterWorkspace("handoff-missed", [], env);
      const startA = () => room.startNode(a);
      const startB = () => room.startNode(b, { writerUrl: a });
      const startC = () => room.startNode(c, { writerUrl: a });
      let first = await startA();
      let second = await startB();
      let third = await startC();
      const table = await eventually(() =>
        execute(a, "CREATE TABLE ledger(id INTEGER PRIMARY KEY)"),
      );
      await eventually(async () =>
        assert.equal(await appliedRevision(b), Number(table.revision)),
      );
      await waitForArchive(a, Number(table.revision));
      await takeOver(b);
      const seed = await execute(b, "INSERT INTO ledger VALUES (1)");
      await eventually(async () =>
        assert.equal(await appliedRevision(c), Number(seed.revision)),
      );
      assert.equal(await advertisedPrimary(c), b);
      await third.stop("SIGKILL");
      await eventually(async () =>
        assert.equal(await appliedRevision(a), Number(seed.revision)),
      );
      await takeOver(a);
      const next = await execute(a, "INSERT INTO ledger VALUES (2)");
      await eventually(async () =>
        assert.equal(await appliedRevision(b), Number(next.revision)),
      );
      await takeOver(b);
      const last = await execute(b, "INSERT INTO ledger VALUES (3)");
      await waitForArchive(b, Number(last.revision));
      await Promise.all([first.stop("SIGKILL"), second.stop("SIGKILL")]);

      // An empty machine starts with A's original writer command and the bucket online.
      // Once its archive read actually succeeds, the same server must still refuse SQL writes.
      const staleLaunch = await room.startNode(a, {
        cwd: room.nodeDir(a) + "-empty",
      });
      await eventually(() => expectLedger(a, [1, 2, 3], true));
      await assert.rejects(
        execute(a, "INSERT INTO ledger VALUES (99)"),
        /HTTP 503/,
      );
      await assert.rejects(execute(a, "SELECT id FROM ledger"), /HTTP 503/);
      await staleLaunch.stop("SIGKILL");

      archive.access.available = false;
      first = await startA();
      second = await startB();
      third = await startC();
      await eventually(async () =>
        assert.equal(await appliedRevision(c), Number(last.revision)),
      );
      await takeOver(c);
      await Promise.all([first.stop("SIGKILL"), second.stop("SIGKILL")]);
      await execute(c, "INSERT INTO ledger VALUES (4)");
      await expectLedger(c, [1, 2, 3, 4]);
      await third.stop("SIGKILL");
    }),
  120_000,
);

test(
  "a recipient that disappears before accepting the proposal cannot strand the writer",
  () =>
    withArchive(async (env, archive) => {
      const [backend, a, b] = nodeAddresses(3);
      const room = await clusterWorkspace("handoff-expire", [], env);
      let proposals = 0;
      let grants = 0;
      const relay = await streamRelay(backend, Number(new URL(a).port), {
        dropResponse(path, status) {
          if (!path.endsWith("/handoff/grant")) return false;
          if (status === 200) grants++;
          if (status === 202) proposals++;
          return status === 202;
        },
      });
      onTestFinished(() => relay.close());
      const source = await room.startNode(a, { listen: new URL(backend).host });
      const startB = () => room.startNode(b, { writerUrl: a });
      let candidate = await startB();
      const table = await eventually(() =>
        execute(a, "CREATE TABLE ledger(id INTEGER PRIMARY KEY)"),
      );
      await eventually(async () =>
        assert.equal(await appliedRevision(b), Number(table.revision)),
      );
      archive.access.available = false;
      assert.equal((await handoff(b)).ok, false);
      assert.equal(proposals, 1);
      await candidate.stop("SIGKILL");
      const start = performance.now();
      await eventually(
        () =>
          execute(a, "INSERT OR IGNORE INTO ledger VALUES (1)", {
            timeoutMs: 20_000,
          }),
        22_000,
        250,
      );
      assert(
        performance.now() - start < 23_000,
        "the 15-second proposal expired too late",
      );
      assert.equal(grants, 0);
      await expectLedger(a, [1]);
      await source.stop("SIGKILL");

      candidate = await startB();
      assert.equal(await advertisedPrimary(b), a);
      await assert.rejects(execute(b, "INSERT INTO ledger VALUES (2)"));
      await candidate.stop("SIGKILL");
    }),
  60_000,
);

test(
  "a fresh replica follows a retired primary's learned location without bucket access or peers",
  () =>
    withArchive(async (env, archive) => {
      const [a, b, c, fresh] = nodeAddresses(4);
      const room = await clusterWorkspace("retired-bootstrap", [], env);
      const original = await room.startNode(a);
      const successor = await room.startNode(b, { writerUrl: a });
      const initial = await eventually(() =>
        execute(a, "CREATE TABLE ledger(id INTEGER PRIMARY KEY)"),
      );
      await eventually(async () =>
        assert.equal(await appliedRevision(b), Number(initial.revision)),
      );
      await takeOver(b);
      const one = await execute(b, "INSERT INTO ledger VALUES (1)");
      await waitForArchive(b, Number(one.revision));
      await successor.stop("SIGKILL");

      // A relinquished to B. It learns the fenced replacement C from the
      // bucket and has no B-to-C handoff grant to give a new subscriber.
      await room.recover(c, room.nodeDir(c));
      const replacement = await room.startNode(c);
      await eventually(async () => assert.equal(await advertisedPrimary(a), c));
      await eventually(() => expectLedger(a, [1], true));
      archive.access.available = false;
      const subscriber = await room.startNode(fresh, { writerUrl: a });
      await eventually(async () =>
        assert.equal(await advertisedPrimary(fresh), c),
      );
      await eventually(() => expectLedger(fresh, [1], true));
      await execute(fresh, "INSERT INTO ledger VALUES (2)");
      await expectLedger(c, [1, 2]);
      await eventually(() => expectLedger(fresh, [1, 2], true));
      await Promise.all(
        [original, replacement, subscriber].map((node) => node.stop("SIGKILL")),
      );
    }),
  120_000,
);

test(
  "a fenced recovery hides an unarchived replica suffix while its replacement is offline",
  () =>
    withArchive(async (env, archive) => {
      const [a, b, c, d] = nodeAddresses(4);
      const room = await clusterWorkspace("discard-unarchived", [], env);
      const primary = await room.startNode(a);
      const follow = (url: string) => room.startNode(url, { writerUrl: a });
      let ahead = await follow(b);
      let matching = await follow(c);
      await eventually(() =>
        execute(a, "CREATE TABLE ledger(id INTEGER PRIMARY KEY)"),
      );
      const saved = await execute(a, "INSERT INTO ledger VALUES (1)");
      await waitForArchive(a, Number(saved.revision));
      for (const node of [b, c]) {
        await eventually(async () =>
          assert.equal(await appliedRevision(node), Number(saved.revision)),
        );
      }
      await matching.stop("SIGKILL");
      archive.access.available = false;
      const lost = await execute(a, "INSERT INTO ledger VALUES (99)");
      await eventually(async () =>
        assert.equal(await appliedRevision(b), Number(lost.revision)),
      );
      await expectLedger(b, [1, 99], true);
      const pinned = await execute(b, "BEGIN", { read: "replica" });
      assert(pinned.baton);
      await primary.stop("SIGKILL");

      archive.access.available = true;
      await room.recover(d, room.nodeDir(d));
      matching = await follow(c);
      for (const node of [b, c]) {
        await eventually(async () =>
          assert.equal(await advertisedPrimary(node), d),
        );
        await eventually(() => expectLedger(node, [1], true));
      }
      assert.equal(await appliedRevision(b), null);
      // The old transaction may still see its own snapshot. Once it ends, a
      // second query in the same HTTP request must use a verified source.
      const pipeline = await fetch(b + "/replica/v1/pipeline", {
        method: "POST",
        headers: {
          authorization: "Bearer " + authToken,
          "content-type": "application/json",
        },
        body: JSON.stringify({
          baton: pinned.baton,
          requests: [
            "SELECT count(*) FROM ledger",
            "COMMIT",
            "SELECT count(*) FROM ledger",
          ].map((sql) => ({ type: "execute", stmt: { sql } })),
        }),
      });
      assert.equal(pipeline.status, 200);
      const { results } = await pipeline.json();
      assert.deepEqual(
        results.map((entry: { type: string }) => entry.type),
        ["ok", "ok", "ok"],
      );
      assert.equal(results[0].response.result.rows[0][0].value, "2");
      assert.equal(results[2].response.result.rows[0][0].value, "1");
      await eventually(async () =>
        assert.equal(await appliedRevision(c), Number(saved.revision)),
      );
      await Promise.all([ahead.stop("SIGKILL"), matching.stop("SIGKILL")]);

      archive.access.available = false;
      ahead = await follow(b);
      matching = await follow(c);
      assert.equal(await advertisedPrimary(b), d);
      await eventually(() => expectLedger(c, [1], true));
      assert.equal(await appliedRevision(b), null);
      // A cached verified archive snapshot is fine. A new read can never expose 99.
      try {
        await expectLedger(b, [1], true);
      } catch (error) {
        assert.match(String(error), /HTTP 503/);
      }
      await Promise.all([ahead.stop("SIGKILL"), matching.stop("SIGKILL")]);
    }),
  120_000,
);

test(
  "replicas rediscover a fenced replacement at a new URL and remember it offline",
  () =>
    withArchive(async (env, archive) => {
      const [a, b, c, fresh] = nodeAddresses(4) as [
        string,
        string,
        string,
        string,
      ];
      const room = await clusterWorkspace(
        "discover-replacement",
        ["orders"],
        env,
      );
      const db = (node: string) => node + "/databases/orders";
      const original = await room.startNode(a);
      const following = () => room.startNode(c, { writerUrl: a });
      let replica = await following();
      await eventually(() =>
        execute(db(a), "CREATE TABLE ledger(id INTEGER PRIMARY KEY)"),
      );
      const one = await execute(db(a), "INSERT INTO ledger VALUES (1)");
      await waitForArchive(db(a), Number(one.revision));
      await eventually(() => expectLedger(db(c), [1], true));
      await original.stop("SIGKILL");
      await room.recover(b, room.nodeDir(b));
      const replacement = await room.startNode(b);
      await eventually(() => expectLedger(db(b), [1]));
      await eventually(async () =>
        assert.equal(await advertisedPrimary(db(c)), db(b)),
      );
      const two = await execute(db(c), "INSERT INTO ledger VALUES (2)");
      await waitForArchive(db(b), Number(two.revision));
      await eventually(() => expectLedger(db(c), [1, 2], true));
      // A blank replica still configured with the fenced primary finds the
      // selected URL from the bucket even while both primaries are unreachable.
      await replacement.stop("SIGKILL");
      const cold = await room.startNode(fresh, { writerUrl: a });
      await eventually(async () =>
        assert.equal(await advertisedPrimary(db(fresh)), db(b)),
      );
      await eventually(() => expectLedger(db(fresh), [1, 2], true));
      await cold.stop("SIGKILL");
      await replica.stop("SIGKILL");
      archive.access.available = false;
      const restarted = await room.startNode(b);
      replica = await following();
      await eventually(() => expectLedger(db(b), [1, 2]));
      await eventually(async () =>
        assert.equal(await advertisedPrimary(db(c)), db(b)),
      );
      await execute(db(c), "INSERT INTO ledger VALUES (3)");
      await eventually(() => expectLedger(db(c), [1, 2, 3], true));
      await Promise.all([restarted.stop("SIGKILL"), replica.stop("SIGKILL")]);
    }),
  120_000,
);

test(
  "an offline replica learns a handoff from a configured peer when the old primary and bucket are down",
  () =>
    withArchive(async (env, archive) => {
      const [a, b, c] = nodeAddresses(3) as [string, string, string];
      const room = await clusterWorkspace("discover-peer", [], env);
      const first = await room.startNode(a);
      const second = await room.startNode(b, { writerUrl: a });
      const follow = () => room.startNode(c, { writerUrl: a, peers: [a, b] });
      let third = await follow();
      const init = await eventually(() =>
        execute(a, "CREATE TABLE ledger(id INTEGER PRIMARY KEY)"),
      );
      await eventually(async () =>
        assert.equal(await appliedRevision(c), Number(init.revision)),
      );
      await eventually(async () =>
        assert.equal(await appliedRevision(b), Number(init.revision)),
      );
      await third.stop("SIGKILL");
      archive.access.available = false;
      await takeOver(b);
      await first.stop("SIGKILL");
      third = await follow();
      await eventually(async () => assert.equal(await advertisedPrimary(c), b));
      await execute(c, "INSERT INTO ledger VALUES (1)");
      await eventually(() => expectLedger(c, [1], true));
      await Promise.all([second.stop("SIGKILL"), third.stop("SIGKILL")]);
    }),
  120_000,
);

test(
  "a replica that followed a replacement rejects forwarded writes if the former disk returns at the same URL",
  () =>
    withArchive(async (env, archive) => {
      const [a, c] = nodeAddresses(2) as [string, string];
      const room = await clusterWorkspace("restored-disk-pin", [], env);
      const first = await room.startNode(a);
      const following = await room.startNode(c, { writerUrl: a });
      const setup = await eventually(() =>
        execute(a, "CREATE TABLE ledger(id INTEGER PRIMARY KEY)"),
      );
      await waitForArchive(a, Number(setup.revision));
      await eventually(async () =>
        assert.equal(await appliedRevision(c), Number(setup.revision)),
      );
      await first.stop("SIGKILL");

      const restoredDir = room.nodeDir(a) + "-restored";
      await room.recover(a, restoredDir);
      const startRestored = () => room.startNode(a, { cwd: restoredDir });
      const replacement = await startRestored();
      await eventually(() => expectLedger(a, []));
      await eventually(async () => {
        const status = await fetch(c + "/cluster/v1/status", {
          headers: { authorization: "Bearer " + peerToken },
        });
        assert(Number((await status.json()).writer_generation) > 0);
      });
      const one = await execute(c, "INSERT INTO ledger VALUES (1)");
      await eventually(async () =>
        assert.equal(await appliedRevision(c), Number(one.revision)),
      );
      await replacement.stop("SIGKILL");

      // Simulate an old disk inadvertently exposed on the selected primary URL.
      // Isolate its backup access too, so neither the canonical archive nor the
      // test outcome depends on competing background uploads.
      archive.access.available = false;
      const stale = await room.startNode(a);
      await eventually(() => expectLedger(a, []));
      await assert.rejects(
        execute(c, "INSERT INTO ledger VALUES (99)"),
        /selected primary disk differs/,
      );
      await expectLedger(a, []);
      await stale.stop("SIGKILL");
      const back = await startRestored();
      await eventually(() => expectLedger(a, [1]));
      await execute(c, "INSERT INTO ledger VALUES (2)");
      await eventually(() => expectLedger(c, [1, 2], true));
      await Promise.all([back.stop("SIGKILL"), following.stop("SIGKILL")]);
    }),
  120_000,
);
