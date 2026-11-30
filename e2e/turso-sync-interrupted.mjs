import assert from "node:assert/strict";
import { join } from "node:path";
import { createClient } from "@libsql/client";
import { connect } from "@tursodatabase/sync";

const [url, authToken, root] = process.argv.slice(2);
const remote = createClient({ url, authToken });
let fault;
let bootstrapRequests = 0;
let bootstrapping = true;
const opts = {
  path: join(root, "reader.db"),
  url,
  authToken,
  pullBytesThreshold: 4096,
  // Exercise the released SDK's transport interface with bytes from the live server.
  async fetch(url, init) {
    const response = await fetch(url, init);
    if (new URL(url).pathname !== "/pull-updates") return response;
    if (bootstrapping && ++bootstrapRequests === 1) {
      // The subsequent page requests must keep the first response's revision.
      await remote.execute(
        "UPDATE item SET payload=zeroblob(24000) WHERE id=1",
      );
    }
    if (!fault) return response;
    assert.equal(response.status, 200);
    const bytes = new Uint8Array(await response.arrayBuffer());
    assert(bytes.length > 8192, "fault must interrupt a multi-page update");
    if (fault === "truncated") return new Response(bytes.subarray(0, -1));
    let sent = false;
    return new Response(
      new ReadableStream({
        pull(controller) {
          if (sent)
            return controller.error(new Error("interrupted page transfer"));
          // The prefix contains the revision header and at least one complete page.
          controller.enqueue(bytes.subarray(0, 8192));
          sent = true;
        },
      }),
    );
  },
};

let client;
try {
  await remote.execute(
    "CREATE TABLE item(id INTEGER PRIMARY KEY, payload BLOB)",
  );
  await remote.execute("INSERT INTO item VALUES (1, zeroblob(25000))");
  client = await connect(opts);
  bootstrapping = false;
  assert(bootstrapRequests > 1);
  const before = (await client.stats()).revision;
  assert(before);
  await remote.execute("INSERT INTO item VALUES (2, zeroblob(25000))");
  const rows = () =>
    client.all("SELECT id, length(payload) AS n FROM item ORDER BY id");
  assert.deepEqual(await rows(), [{ id: 1, n: 25000 }]);
  for (const mode of ["disconnect", "truncated"]) {
    fault = mode;
    await assert.rejects(
      client.pull(),
      /interrupted page transfer|unexpected end of protobuf message/,
    );
    assert.equal((await client.stats()).revision, before);
    assert.deepEqual(await rows(), [{ id: 1, n: 25000 }]);
  }
  await client.close();
  client = undefined;
  fault = undefined;
  client = await connect(opts);
  assert.equal((await client.stats()).revision, before);
  await client.pull();
  assert.notEqual((await client.stats()).revision, before);
  assert.deepEqual(await rows(), [
    { id: 1, n: 24000 },
    { id: 2, n: 25000 },
  ]);
} finally {
  await client?.close();
  remote.close();
}
