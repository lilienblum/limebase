import assert from "node:assert/strict";
import { onTestFinished, test } from "bun:test";
import { waitForArchive, withArchive } from "./archive-fixture";
import {
  advertisedLeader,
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
      assert.equal(await advertisedLeader(bOrders), aOrders);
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
      assert.equal(await advertisedLeader(aOrders), bOrders);
      assert.equal(await advertisedLeader(bOrders), bOrders);
      assert.equal(await advertisedLeader(bCatalog), aCatalog);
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
      assert.equal(await advertisedLeader(aOrders), bOrders);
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
      assert.equal(await advertisedLeader(c), b);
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
      assert.equal(await advertisedLeader(b), a);
      await assert.rejects(execute(b, "INSERT INTO ledger VALUES (2)"));
      await candidate.stop("SIGKILL");
    }),
  60_000,
);
