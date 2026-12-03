import assert from "node:assert/strict";
import { appendFile, cp, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { SQL } from "bun";
import { nodeAddresses } from "../helpers/cluster-scenarios";
import { eventually } from "../helpers/workspace";

// Use native binaries so the primary and replica flush to the same host
// filesystem as the other engines. Each trial owns its data and ports.
export async function withPostgresStandby(
  bin: string,
  run: (primary: SQL, replica: SQL) => Promise<void>,
) {
  const root = await mkdtemp(join(tmpdir(), "limebase-pg-"));
  const dirs = ["primary", "replica"].map((name) => join(root, name));
  const ports = nodeAddresses(2).map((url) => new URL(url).port);
  const password = crypto.randomUUID();
  const init = join(bin, "initdb");
  const ctl = join(bin, "pg_ctl");
  const clients: SQL[] = [];
  const started: string[] = [];
  try {
    const pwfile = join(root, "password");
    await writeFile(pwfile, password + "\n", { mode: 0o600 });
    await Bun.$`${init} -D ${dirs[0]} -U bench --pwfile=${pwfile} --auth=scram-sha-256 --locale=C`.quiet();

    // A clean, stopped primary is a consistent base for a physical standby.
    await cp(dirs[0], dirs[1], { recursive: true });
    await writeFile(join(dirs[1], "standby.signal"), "");
    const upstream = `host=127.0.0.1 port=${ports[0]} user=bench password=${password} application_name=bench_replica`;
    const mac = process.platform === "darwin";
    for (const [i, dir] of dirs.entries()) {
      const config = [
        "listen_addresses='127.0.0.1'",
        "unix_socket_directories=''",
        `port=${ports[i]}`,
        "fsync=on",
        "synchronous_commit=on",
        "full_page_writes=on",
        "synchronous_standby_names=''",
        "wal_keep_size='128MB'",
      ];
      if (mac) config.push("wal_sync_method=fsync_writethrough");
      if (i === 1) config.push(`primary_conninfo='${upstream}'`);
      await appendFile(
        join(dir, "postgresql.conf"),
        "\n" + config.join("\n") + "\n",
      );
      await Bun.$`${ctl} -D ${dir} -l ${join(root, `pg-${i}.log`)} -w start`.quiet();
      started.push(dir);
      clients.push(
        new SQL({
          url: `postgres://bench:${password}@127.0.0.1:${ports[i]}/postgres`,
          max: 8,
          idleTimeout: 0,
        }),
      );
    }
    const [primary, replica] = clients;
    const settings = await primary`SELECT current_setting('fsync') AS fsync,
      current_setting('synchronous_commit') AS sync, current_setting('full_page_writes') AS fpw,
      current_setting('wal_sync_method') AS method, current_setting('server_version') AS version`;
    assert.deepEqual(
      [settings[0].fsync, settings[0].sync, settings[0].fpw],
      ["on", "on", "on"],
    );
    if (mac) assert.equal(settings[0].method, "fsync_writethrough");
    console.error(
      `PostgreSQL ${settings[0].version}, WAL ${settings[0].method}`,
    );
    assert.equal(
      (await replica`SELECT pg_is_in_recovery() AS standby`)[0].standby,
      true,
    );
    const streaming = async () => {
      const rows =
        await primary`SELECT state, sync_state FROM pg_stat_replication
        WHERE application_name='bench_replica'`;
      assert.equal(rows.length, 1);
      assert.equal(rows[0].state, "streaming");
      assert.equal(rows[0].sync_state, "async");
    };
    await eventually(streaming);
    await run(primary, replica);
    await streaming();
  } finally {
    await Promise.all(clients.map((client) => client.close()));
    for (const dir of started.reverse()) {
      await Bun.$`${ctl} -D ${dir} -w -m fast stop`.quiet();
    }
    await rm(root, { recursive: true, force: true });
  }
}
