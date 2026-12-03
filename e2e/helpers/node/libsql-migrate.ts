import { createClient } from "@libsql/client";
import assert from "node:assert/strict";

const [url, authToken, ...statements] = process.argv.slice(2);
const client = createClient({ url, authToken });
try {
  const results = await client.migrate(statements);
  assert.equal(results.length, statements.length);
} finally {
  client.close();
}
