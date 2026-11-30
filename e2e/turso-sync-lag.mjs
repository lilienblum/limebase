import { createClient } from "@libsql/client";
import { connect } from "@tursodatabase/sync";
import assert from "node:assert/strict";
import { join } from "node:path";

const [phase, url, authToken, root] = process.argv.slice(2);
const remote = createClient({ url, authToken });
const insert = "INSERT INTO notes(id, body) VALUES (?, ?)";
const select = "SELECT id, body FROM notes ORDER BY id";
// Exceed the server's 256-revision manifest walk to force pinned image comparison.
const records = Array.from({ length: 264 }, (_, i) => [
  i + 1,
  `entry-${i + 1}`,
]);
const pending = [1000, "Unpublished draft"];
let client;
try {
  if (phase === "lag") {
    await remote.execute(
      "CREATE TABLE notes(id INTEGER PRIMARY KEY, body TEXT)",
    );
  }
  client = await connect({ path: join(root, "offline.db"), url, authToken });
  if (phase === "lag") {
    await client.run(insert, ...pending);
    for (let i = 0; i < records.length; i += 8) {
      await Promise.all(
        records
          .slice(i, i + 8)
          .map((args) => remote.execute({ sql: insert, args })),
      );
    }
  } else {
    assert.equal(phase, "pull");
    await client.pull();
    const local = (await client.all(select)).map(({ id, body }) => [id, body]);
    assert.deepEqual(local, [...records, pending]);
    const { rows } = await remote.execute(select);
    assert.deepEqual(
      rows.map(({ id, body }) => [id, body]),
      records,
    );
  }
} finally {
  await client?.close();
  remote.close();
}
