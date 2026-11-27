import { expect, onTestFinished, test } from "bun:test";
import {
  DeleteObjectCommand,
  GetObjectCommand,
  ListObjectsV2Command,
  PutObjectCommand,
  type S3Client,
} from "@aws-sdk/client-s3";
import {
  clusterWorkspace,
  directoryAt,
  execute,
  expectNotes,
  leaderOf,
  nodeAddresses,
  waitForMembers,
} from "./cluster-scenarios";
import {
  decodeCommit,
  decodeLease,
  decodeDirectory,
  eventually,
  httpReceipt,
} from "./fixtures";

const db = (member: string, name: string) => member + "/databases/" + name;

async function waitForWriter(url: string) {
  await eventually(async () =>
    expect((await fetch(url + "/ready/leader")).status).toBe(204),
  );
}

// Give each server its own endpoint so peer-triggered bucket calls are
// attributed to the process that actually made them. Preserve the signed Host.
function observeRustFS(endpoint: string) {
  const requests: {
    method: string;
    path: string;
    at: number;
    condition: string | null;
    status: number;
  }[] = [];
  const proxy = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    async fetch(request) {
      const url = new URL(request.url);
      const path = url.pathname + url.search;
      const entry = {
        path,
        method: request.method,
        at: performance.now(),
        condition: request.headers.get("if-match"),
        status: 0,
      };
      requests.push(entry);
      const response = await fetch(endpoint + path, {
        method: request.method,
        headers: request.headers,
        body: request.body,
        redirect: "manual",
      });
      entry.status = response.status;
      return response;
    },
  });
  onTestFinished(() => proxy.stop(true));
  return { requests, endpoint: proxy.url.origin };
}

export function testClusterCoordination(
  fixture: () => {
    s3: S3Client;
    bucket: string;
    env: NodeJS.ProcessEnv;
    parentPrefix: string;
  },
) {
  test("idle bucket traffic on each member stays constant as named databases are added", async () => {
    const { s3, bucket, env, parentPrefix } = fixture();
    for (const count of [1, 8]) {
      const names = Array.from({ length: count }, (_, i) => "db" + i);
      const { startNode, prefix } = await clusterWorkspace(
        "idle",
        names,
        env,
        parentPrefix,
      );
      const members = nodeAddresses(2);
      const observers = members.map(() =>
        observeRustFS(env.LIMEBASE_STORAGE_ENDPOINT!),
      );
      const nodes = await Promise.all(
        members.map((url, i) =>
          startNode(url, {
            env: { ...env, LIMEBASE_STORAGE_ENDPOINT: observers[i].endpoint },
          }),
        ),
      );
      const first = await leaderOf(members.map((url) => db(url, names[0])));
      const writer = members.find((url) => db(url, names[0]) === first)!;
      // Measure steady state only once the admissions (including votes) are
      // durable and visible to every member, independently of SQL readiness.
      await Promise.all(
        members.map((url) => waitForMembers(url, members, true)),
      );
      for (const name of names) {
        expect(await leaderOf(members.map((url) => db(url, name)))).toBe(
          db(writer, name),
        );
        await waitForWriter(db(writer, name));
        await execute(
          db(writer, name),
          "CREATE TABLE notes AS SELECT 'ready' AS body",
        );
        await Promise.all(
          members.map((url) =>
            eventually(() => expectNotes(db(url, name), ["ready"], true)),
          ),
        );
      }
      for (const { requests } of observers) requests.length = 0;

      const lease = "/" + bucket + "/" + prefix + "/cluster/v1/lease";
      const ticks = 8; // Cover the five-second idle stream interval as well.
      await Promise.all(
        observers.map(async ({ requests }, i) => {
          const method = members[i] === writer ? "PUT" : "GET";
          const beats = await eventually(() => {
            const beats = requests.filter(
              (r) =>
                r.method === method && r.path === lease && r.status === 200,
            );
            expect(beats.length).toBeGreaterThan(ticks);
            return beats;
          });
          // Delimit complete intervals on this member's own clock. Include
          // every request in the window, including other keys, methods and errors.
          const window = requests.slice(
            requests.indexOf(beats[0]),
            requests.indexOf(beats[ticks]),
          );
          expect(window.map((r) => [r.method, r.path, r.status])).toEqual(
            Array.from({ length: ticks }, () => [method, lease, 200]),
          );
          const elapsed = beats[ticks].at - beats[0].at;
          expect(elapsed).toBeGreaterThan((ticks - 1) * 1000);
          expect(elapsed).toBeLessThan((ticks + 3) * 1000);
          if (method === "PUT")
            expect(window.every((r) => r.condition)).toBe(true);
          console.log(
            `${count} named database(s), ${method === "PUT" ? "leader" : "follower"}: ${window.length} RustFS ${method}s in ${ticks} idle ticks`,
          );
        }),
      );
      await Promise.all(nodes.map((node) => node.stop("SIGKILL")));
      const objects = await s3.send(
        new ListObjectsV2Command({ Bucket: bucket, Prefix: prefix + "/" }),
      );
      expect(objects.IsTruncated).toBe(false);
      const leases = objects
        .Contents!.map(({ Key }) => Key!)
        .filter(
          (key) =>
            key.includes("/cluster/v") &&
            !key.startsWith(prefix + "/cluster/v1/directories/"),
        );
      expect(leases).toEqual([prefix + "/cluster/v1/lease"]);
      const leaseObject = await s3.send(
        new GetObjectCommand({ Bucket: bucket, Key: leases[0] }),
      );
      const leaseRecord = decodeLease(
        await leaseObject.Body!.transformToByteArray(),
      );
      expect(leaseRecord.schema).toBe(1);
      const directory = leaseRecord.directory!;
      const snapshot = await s3.send(
        new GetObjectCommand({
          Bucket: bucket,
          Key: prefix + "/cluster/v1/directories/" + httpReceipt(directory).id,
        }),
      );
      const published = decodeDirectory(
        await snapshot.Body!.transformToByteArray(),
      );
      expect(published.schema).toBe(1);
      expect(published.version).toEqual(directory);
      expect(published.members).toHaveLength(members.length);
    }
  }, 180_000);

  test("one witness retains an unavailable voter, two witnesses can retire it", async () => {
    const { env, parentPrefix } = fixture();
    const { startNode } = await clusterWorkspace(
      "pruning",
      [],
      env,
      parentPrefix,
    );
    const [writer, replica, witness] = nodeAddresses(3);
    await startNode(writer);
    await leaderOf([writer]);
    let replicaNode = await startNode(replica);
    const pair = [writer, replica];
    const before = await waitForMembers(writer, pair, true);
    await execute(
      writer,
      "CREATE TABLE notes AS SELECT 'before partition' AS body",
    );
    await eventually(() => expectNotes(replica, ["before partition"], true));
    await replicaNode.stop("SIGKILL");
    // Keep the two-member cluster partitioned beyond the 15s pruning timeout.
    // The bucket remains healthy, but the incumbent is the sole witness.
    await Bun.sleep(20_000);
    expect(await directoryAt(writer)).toEqual(before);
    await execute(writer, "INSERT INTO notes VALUES ('during partition')");
    replicaNode = await startNode(replica);
    await eventually(() =>
      expectNotes(replica, ["before partition", "during partition"], true),
    );
    const witnessNode = await startNode(witness);
    const all = [writer, replica, witness];
    await Promise.all(all.map((url) => waitForMembers(url, all, true)));
    await replicaNode.stop("SIGKILL");
    const survivors = [writer, witness];
    await Promise.all(
      survivors.map((url) => waitForMembers(url, survivors, true)),
    );
    expect(await leaderOf(survivors)).toBe(writer);
    await expectNotes(witness, ["before partition", "during partition"]);
    // Both voters can verify this explicit departure while the leaving
    // process still serves HTTP. A crash in the same pair required retention.
    await witnessNode.stop("SIGTERM");
    const final = await directoryAt(writer);
    expect(Object.values(final.members)).toEqual([
      { address: writer + "/", voter: true },
    ]);
  }, 180_000);

  test("a learner can corroborate dead addresses while the old voting majority is offline", async () => {
    const { env, parentPrefix } = fixture();
    const { startNode } = await clusterWorkspace(
      "learner-witness",
      [],
      env,
      parentPrefix,
    );
    const [writer, east, west, fresh] = nodeAddresses(4);
    await startNode(writer);
    await leaderOf([writer]);
    const voters = [writer, east, west];
    const replicas = await Promise.all([startNode(east), startNode(west)]);
    const before = await waitForMembers(writer, voters, true);
    const oldIds = Object.entries(before.members)
      .filter(([, member]) => member.address !== writer + "/")
      .map(([id]) => id);
    await Promise.all(replicas.map((node) => node.stop("SIGKILL")));
    await startNode(fresh);
    const joined = await waitForMembers(writer, [...voters, fresh]);
    const learner = Object.keys(joined.members).find(
      (id) => joined.members[id].address === fresh + "/",
    )!;
    expect(joined.members[learner].voter).toBe(false);
    await execute(fresh, "CREATE TABLE notes AS SELECT 'served' AS body");
    const pruned = await waitForMembers(writer, [writer, fresh]);
    for (const id of oldIds)
      expect(pruned.members[id]).toEqual({ address: null, voter: true });
    expect(pruned.members[learner].voter).toBe(false);
    await expectNotes(fresh, ["served"]);

    // Restoring one original voter re-establishes a majority of the original
    // three. Now the cluster can promote the learner and retire the dead voter.
    await startNode(east);
    await waitForMembers(writer, [writer, fresh, east], true);
    await eventually(() => expectNotes(east, ["served"], true));
  }, 180_000);

  test("shared failover keeps healthy databases writable while a damaged database cannot acquire ownership", async () => {
    const { s3, bucket, env, parentPrefix } = fixture();
    // Sort the damaged database first so a serial, fail-fast takeover stalls
    // before it can even start acquiring either of the healthy databases.
    const names = ["damaged", "orders", "reports"];
    const { startNode, prefix } = await clusterWorkspace(
      "shared-failover",
      names,
      env,
      parentPrefix,
    );
    const members = nodeAddresses(3).map((url, i) => url + "/region/" + i);
    const nodes = await Promise.all(members.map((url) => startNode(url)));
    const first = await leaderOf(members.map((url) => db(url, "orders")));
    const incumbent = nodes.find((node) => db(node.url, "orders") === first)!;
    const survivors = members.filter((url) => url !== incumbent.url);
    const readObject = async (path: string) => {
      const object = await s3.send(
        new GetObjectCommand({ Bucket: bucket, Key: prefix + "/" + path }),
      );
      return object.Body!;
    };
    const original = decodeLease(
      await (await readObject("cluster/v1/lease")).transformToByteArray(),
    );
    expect(original.node).toBe(incumbent.url + "/");
    const nextSlot = new Map<string, string>();
    for (const name of names) {
      const url = db(incumbent.url, name);
      expect(await leaderOf(members.map((member) => db(member, name)))).toBe(
        url,
      );
      await waitForWriter(url);
      const { revision } = await execute(
        url,
        `CREATE TABLE notes AS SELECT '${name}' AS body`,
      );
      expect(revision).toMatch(/^[1-9][0-9]*$/);
      const slot = String(BigInt(revision!) + 1n).padStart(20, "0");
      nextSlot.set(name, name + "/commits/" + slot);
      await Promise.all(
        survivors.map((member) =>
          eventually(() => expectNotes(db(member, name), [name], true)),
        ),
      );
    }
    // A malformed next commit cannot be hidden by an already verified
    // checkpoint in a warm candidate's cache. Promotion must examine this slot.
    const key = {
      Bucket: bucket,
      Key: prefix + "/" + nextSlot.get("damaged")!,
    };
    await s3.send(
      new PutObjectCommand({ ...key, IfNoneMatch: "*", Body: "damaged slot" }),
    );
    await incumbent.stop("SIGKILL");

    const leader = await leaderOf(survivors.map((url) => db(url, "orders")));
    const successor = survivors.find((url) => db(url, "orders") === leader)!;
    const ingress = survivors.find((url) => url !== successor)!;
    const replacement = decodeLease(
      await (await readObject("cluster/v1/lease")).transformToByteArray(),
    );
    expect(replacement.node).toBe(successor + "/");
    expect(replacement.epoch.revision).toBeGreaterThan(original.epoch.revision);
    for (const name of names) {
      expect(await leaderOf(survivors.map((url) => db(url, name)))).toBe(
        db(successor, name),
      );
    }
    for (const name of ["orders", "reports"]) {
      const url = db(ingress, name);
      await waitForWriter(url);
      const transfer = decodeCommit(
        await (await readObject(nextSlot.get(name)!)).transformToByteArray(),
      );
      expect(transfer.epoch).toEqual(transfer.receipt);
      expect(transfer.cluster_epoch).toEqual(replacement.epoch);
      await execute(url, "INSERT INTO notes VALUES ('after failover')");
      await Promise.all(
        survivors.map((member) =>
          eventually(() =>
            expectNotes(db(member, name), [name, "after failover"], true),
          ),
        ),
      );
    }
    for (const member of survivors) {
      const url = db(member, "damaged");
      expect((await fetch(url + "/ready/leader")).status).toBe(503);
      await expect(
        execute(url, "INSERT INTO notes VALUES ('unverified')"),
      ).rejects.toThrow(/^HTTP 503:/);
    }
    const damaged = await s3.send(new GetObjectCommand(key));
    expect(await damaged.Body!.transformToString()).toBe("damaged slot");

    await s3.send(new DeleteObjectCommand(key));
    await waitForWriter(db(ingress, "damaged"));
    await execute(
      db(ingress, "damaged"),
      "INSERT INTO notes VALUES ('repaired')",
    );
    await expectNotes(db(successor, "damaged"), ["damaged", "repaired"]);
  }, 180_000);
}
