import assert from 'node:assert/strict';
import { execFileSync, spawn } from 'node:child_process';
import { once } from 'node:events';
import { cp, mkdtemp, readFile, readdir, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createInterface } from 'node:readline';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { createClient } from '@libsql/client';
import { connect } from '@tursodatabase/serverless';

const fixture = fileURLToPath(new URL('../../../limebase/tests/fixtures/format-1', import.meta.url));
const binary = fileURLToPath(new URL('../../../target/debug/limebase', import.meta.url));
const authToken = 'local-integration-test';

async function start(cwd, t, flags, legacy = false, replicationToken) {
  const key = Buffer.alloc(32, 0x42);
  const child = spawn(binary, ['serve', '--listen', '127.0.0.1:0', '--prefix', 'notes', ...flags], {
    cwd,
    env: {
      ...process.env,
      LIMEBASE_REPLICATION_TOKEN: replicationToken,
      LIMEBASE_AUTH_TOKEN: legacy ? undefined : authToken,
      LIMEBASE_ENCRYPTION_KEY: legacy ? undefined : key.toString('base64'),
      CLIONEDB_AUTH_TOKEN: legacy ? authToken : 'old-token',
      CLIONEDB_ENCRYPTION_KEY: legacy ? key.toString('hex') : 'old-key',
    },
    stdio: ['ignore', 'ignore', 'pipe'],
  });
  const exited = once(child, 'exit');
  const stop = async (signal = 'SIGTERM') => { child.kill(signal); await exited; };
  t.after(() => stop());
  const lines = createInterface({ input: child.stderr });
  for await (const line of lines) {
    const url = line.match(/^Serving limebase on (http:\/\/127\.0\.0\.1:\d+)/)?.[1];
    if (url) return { url, stop };
  }
  throw new Error('server exited before listening');
}

test('real SDKs can read v0, commit, roll back and recover after restart', { timeout: 30000 }, async t => {
  const root = await mkdtemp(join(tmpdir(), 'limebase-sdk-'));
  const dir = join(root, 'clionedb-data');
  const index = join(root, 'checkpoint-index');
  try {
    await cp(fixture, dir, { recursive: true });
    const { url, stop } = await start(root, t, ['--data-dir', dir, '--incremental', '--checkpoint-index', index]);
    for (const path of ['/v2/pipeline', '/v3/pipeline', '/v3/cursor']) {
      for (const authorization of ['', 'Bearer incorrect']) {
        const response = await fetch(url + path, { method: 'POST', headers: { authorization }, body: 'invalid' });
        assert.equal(response.status, 401);
      }
    }
    const client = createClient({ url, authToken });
    const turso = connect({ url, authToken });
    assert.equal((await client.execute('SELECT body FROM notes')).rows[0].body, 'written by v0');
    assert.equal((await turso.get('SELECT body FROM notes')).body, 'written by v0');
    assert.equal((await readdir(join(dir, 'notes', 'commits'))).length, 1);

    await client.executeMultiple('CREATE TABLE things (id INTEGER PRIMARY KEY, data BLOB); CREATE INDEX by_data ON things(data);');
    const bytes = Uint8Array.from([0, 17, 255]);
    const inserted = await client.execute({ sql: 'INSERT INTO things(data) VALUES (:v)', args: { v: bytes } });
    assert.equal(inserted.rowsAffected, 1);
    const row = await turso.get('SELECT data FROM things WHERE id=?', inserted.lastInsertRowid);
    assert.deepEqual(new Uint8Array(row.data), bytes);

    const tx = await client.transaction('write');
    await tx.execute("INSERT INTO notes VALUES ('rolled back')");
    assert.equal((await turso.get('SELECT count(*) AS n FROM notes')).n, 1);
    await tx.rollback();

    await client.batch(["INSERT INTO notes VALUES ('first')", "INSERT INTO notes VALUES ('second')"], 'write');
    await assert.rejects(client.batch(["INSERT INTO notes VALUES ('oops')", 'INSERT INTO absent VALUES (1)'], 'write'));
    await turso.run('INSERT INTO notes VALUES (?)', 'from Turso SDK');
    client.close();
    await turso.close();
    assert.ok((await readdir(join(dir, 'notes', 'wal'))).length > 0);
    await stop();

    assert.equal((await readdir(index)).length, 1);
    const restarted = await start(root, t, ['--checkpoint-index', index], true);
    const reader = createClient({ url: restarted.url, authToken });
    const result = await reader.execute('SELECT body FROM notes ORDER BY rowid');
    assert.deepEqual(result.rows.map(r => r.body), ['written by v0', 'first', 'second', 'from Turso SDK']);
    reader.close();

    for (const folder of ['commits', 'images']) {
      for (const file of await readdir(join(fixture, 'notes', folder))) {
        const path = join('notes', folder, file);
        assert.deepEqual(await readFile(join(dir, path)), await readFile(join(fixture, path)));
      }
    }
    await restarted.stop();
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test('a replica follows committed changes, reads offline and resumes after restart', { timeout: 45000 }, async t => {
  const root = await mkdtemp(join(tmpdir(), 'limebase-replication-'));
  const primaryDir = join(root, 'primary');
  const replicaDir = join(root, 'replica');
  const token = 'replication-integration-test';
  t.after(() => rm(root, { recursive: true, force: true }));
  const primary = await start(root, t, ['--data-dir', primaryDir, '--incremental'], false, token);
  const primaryClient = createClient({ url: primary.url, authToken });
  const startReplica = async (url) => start(root, t, ['--data-dir', replicaDir, '--replica-of', url], false, token);

  await primaryClient.execute('CREATE TABLE notes(body TEXT)');
  await primaryClient.execute("INSERT INTO notes VALUES ('first')");
  const wrongAuth = await fetch(primary.url + '/replication/v1/next', {
    method: 'POST', headers: { authorization: 'Bearer ' + authToken, 'content-type': 'application/json' }, body: 'null'
  });
  assert.equal(wrongAuth.status, 401);

  async function waitForRows(client, count) {
    for (let i = 0; i < 100; i++) {
      try {
        const result = await client.execute('SELECT count(*) AS n FROM notes');
        if (Number(result.rows[0].n) === count) return;
      } catch (err) {
        if (!/no such table|does not exist/i.test(String(err))) throw err;
      }
      await new Promise(resolve => setTimeout(resolve, 100));
    }
    assert.fail('replica did not catch up');
  }

  const replica = await startReplica(primary.url);
  const reader = createClient({ url: replica.url, authToken });
  await waitForRows(reader, 1);
  await assert.rejects(reader.execute("INSERT INTO notes VALUES ('local')"), /SQLITE_READONLY|read replica/);
  const snapshot = await reader.transaction('read');
  assert.equal(Number((await snapshot.execute('SELECT count(*) AS n FROM notes')).rows[0].n), 1);
  await primaryClient.execute("INSERT INTO notes VALUES ('second')");
  await waitForRows(reader, 2);
  assert.equal(Number((await snapshot.execute('SELECT count(*) AS n FROM notes')).rows[0].n), 1);
  await snapshot.commit();
  reader.close();
  await replica.stop();
  await primaryClient.execute("INSERT INTO notes VALUES ('third')");
  const resumed = await startReplica(primary.url);
  const resumedReader = createClient({ url: resumed.url, authToken });
  await waitForRows(resumedReader, 3);
  primaryClient.close();
  await primary.stop();
  assert.deepEqual((await resumedReader.execute('SELECT body FROM notes ORDER BY rowid')).rows.map(r => r.body), ['first', 'second', 'third']);
  resumedReader.close();
  await resumed.stop();

  // Replace every serving process. Only the authoritative objects and key survive.
  const retainedSlot = join('notes', 'commits', '00000000000000000004');
  const receipt = JSON.parse(await readFile(join(primaryDir, retainedSlot))).receipt;
  await rm(replicaDir, { recursive: true });
  const replacement = await start(root, t, ['--data-dir', primaryDir], false, token);
  const rebuilt = await startReplica(replacement.url);
  const rebuiltReader = createClient({ url: rebuilt.url, authToken });
  await waitForRows(rebuiltReader, 3);
  assert.deepEqual((await rebuiltReader.execute('SELECT body FROM notes ORDER BY rowid')).rows.map(r => r.body), ['first', 'second', 'third']);
  assert.deepEqual(JSON.parse(await readFile(join(replicaDir, retainedSlot))).receipt, receipt);
  rebuiltReader.close();
  await rebuilt.stop();
  await replacement.stop();
});

test('handoff drains an interactive transaction and a crashed successor can be replaced', { timeout: 30000 }, async t => {
  const dir = await mkdtemp(join(tmpdir(), 'limebase-ownership-'));
  const args = ['--data-dir', dir];
  const epoch = () => execFileSync(binary, ['epoch', '--prefix', 'notes', ...args], {
    env: { ...process.env, LIMEBASE_ENCRYPTION_KEY: Buffer.alloc(32, 0x42).toString('hex') },
    encoding: 'utf8',
  }).trim();
  try {
    assert.equal(epoch(), 'unowned');
    const owner = await start(dir, t, [...args, '--promote-from', 'unowned', '--handoff-on-shutdown']);
    const original = epoch();
    const client = createClient({ url: owner.url, authToken });
    await client.execute('CREATE TABLE notes(id INTEGER PRIMARY KEY)');
    const tx = await client.transaction('write');
    await tx.execute('INSERT INTO notes VALUES(1)');
    const draining = owner.stop();
    await tx.commit();
    client.close();
    await draining;
    const successorEpoch = epoch();
    assert.notEqual(successorEpoch, original);
    const successor = await start(dir, t, [...args, '--primary-epoch', successorEpoch]);
    const writer = createClient({ url: successor.url, authToken });
    await writer.execute('INSERT INTO notes VALUES(2)');
    writer.close();
    await successor.stop('SIGKILL');
    const replacement = await start(dir, t, [...args, '--promote-from', epoch()]);
    assert.notEqual(epoch(), successorEpoch);
    const recovered = createClient({ url: replacement.url, authToken });
    assert.deepEqual((await recovered.execute('SELECT id FROM notes ORDER BY id')).rows.map(r => r.id), [1, 2]);
    recovered.close();
    await replacement.stop();
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});
