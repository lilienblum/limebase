import assert from "node:assert/strict";
import { test } from "bun:test";
import { waitForArchive, withArchive } from "./archive-fixture";
import { clusterWorkspace, execute, nodeAddresses } from "./cluster-scenarios";
import { buildTestServer, eventually } from "./fixtures";

const binary = Bun.env.LIMEBASE_BENCH_BINARY;
if (!binary) buildTestServer();

test(
  "100 named writers idle without bucket polling and archive their backlogs independently",
  () =>
    withArchive(async (env, { totals, access }) => {
      const names = Array.from({ length: 100 }, (_, i) => "tenant-" + i);
      const hosts = await clusterWorkspace(
        "archive-scale",
        names,
        env,
        "",
        binary,
      );
      const [url] = nodeAddresses(1);
      const service = await hosts.startNode(url);
      try {
        const mounts = names.map((name) => url + "/databases/" + name);
        await Promise.all(
          mounts.map((mount) =>
            eventually(async () => {
              const reply = await fetch(
                mount + "/cluster/v1/status?brief=true",
                {
                  headers: { authorization: "Bearer cluster-integration-test" },
                },
              );
              assert(reply.ok);
              const status = await reply.json();
              assert(status.write_ready && status.archived_revision === 0);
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
        // The healthy local S3 fixture uses twelve requests per fresh mount.
        // Allow an extra request per mount while guarding repeated bootstrap scans.
        assert(
          startupRequests <= 13 * mounts.length,
          "unexpected archive initialization traffic",
        );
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
        access.blockedPrefix = hosts.prefix + "/" + names[0] + "/";
        for (let id = 1; id <= 48; id++) {
          await execute(delayed, "INSERT INTO ledger VALUES (" + id + ")");
        }
        await eventually(async () => assert(access.deniedPrefixRequests > 0));
        const saved = await execute(healthy, "INSERT INTO ledger VALUES (100)");
        await waitForArchive(healthy, Number(saved.revision));
        const before = { ...totals };
        access.blockedPrefix = "";
        await waitForArchive(delayed, 49);
        const commitPuts = totals.commitPuts - before.commitPuts;
        const confirmationPuts =
          totals.confirmationPuts - before.confirmationPuts;
        // The format permits up to 16 slots per aligned window. Revisions
        // 2..49 cross four windows and can therefore be stored in four groups.
        assert.equal(commitPuts, 4);
        assert.equal(confirmationPuts, commitPuts);
        console.log(
          JSON.stringify({
            databases: mounts.length,
            startupRequests,
            observationMs,
            idleRequests,
            backlogWrites: 48,
            commitPuts,
            confirmationPuts,
          }),
        );
      } finally {
        await service.stop("SIGKILL");
      }
    }),
  240_000,
);
