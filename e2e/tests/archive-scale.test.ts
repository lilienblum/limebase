import assert from "node:assert/strict";
import { describe, test } from "bun:test";
import { waitForArchive, withArchive } from "../helpers/archive-fixture";
import { execute, nodeAddresses } from "../helpers/cluster-scenarios";
import {
  authToken,
  clusterWorkspace,
  buildTestServer,
  eventually,
} from "../helpers/fixtures";

describe("Archiving multiple databases", () => {
  buildTestServer();

  test(
    "100 named databases stay idle without bucket polling and archive their backlogs independently",
    () =>
      withArchive(async (env, { totals, access }) => {
        const names = Array.from({ length: 100 }, (_, i) => "tenant-" + i);
        const hosts = await clusterWorkspace("archive-scale", names, env);
        const [url] = nodeAddresses(1);
        const service = await hosts.startNode(url);
        try {
          const mounts = names.map((name) => url + "/sql/" + name);
          await Promise.all(
            mounts.map((mount) =>
              eventually(async () => {
                const reply = await fetch(mount + "/cluster/v1/status", {
                  headers: { authorization: "Bearer " + authToken },
                });
                assert(reply.ok);
                const status = await reply.json();
                assert(
                  status.raft.ready &&
                    status.applied_revision === 0 &&
                    status.archived_revision === null,
                );
              }, 120_000),
            ),
          );
          // An initialized database can still have its final startup GET in flight.
          await eventually(async () => {
            const before = totals.requests;
            await Bun.sleep(300);
            assert.equal(totals.requests, before);
          });
          const startupRequests = totals.requests;
          const observationMs = 11_000; // more than two ordinary 5 s maintenance ticks
          await Bun.sleep(observationMs);
          const idleRequests = totals.requests - startupRequests;
          assert.equal(idleRequests, 0);

          const [delayed, healthy] = mounts;
          await Promise.all(
            [delayed, healthy].map(async (mount) => {
              const schema = await execute(
                mount,
                "CREATE TABLE ledger(id INTEGER PRIMARY KEY)",
              );
              await waitForArchive(mount, Number(schema.revision));
            }),
          );
          access.blockedPrefix =
            hosts.prefix + "/limebase/v1/sql/" + names[0] + "/";
          for (let id = 1; id <= 48; id++) {
            await execute(delayed, "INSERT INTO ledger VALUES (" + id + ")");
          }
          await eventually(async () => assert(access.deniedPrefixRequests > 0));
          const saved = await execute(
            healthy,
            "INSERT INTO ledger VALUES (100)",
          );
          await waitForArchive(healthy, Number(saved.revision));
          const before = { ...totals };
          access.blockedPrefix = "";
          await waitForArchive(delayed, 49);
          const partPuts = totals.partPuts - before.partPuts;
          const confirmationPuts =
            totals.confirmationPuts - before.confirmationPuts;
          // Coalesce the pending inserts into a single interval.
          assert.equal(confirmationPuts, 1);
          assert.equal(partPuts, 0);
          console.log(
            JSON.stringify({
              databases: mounts.length,
              startupRequests,
              observationMs,
              idleRequests,
              backlogWrites: 48,
              partPuts,
              confirmationPuts,
            }),
          );
        } finally {
          await service.stop("SIGKILL");
        }
      }),
    240_000,
  );
});
