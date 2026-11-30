import { test } from "bun:test";
import { join } from "node:path";
import { authToken, buildTestServer, workspace } from "./fixtures";

buildTestServer();

test("Turso SDK syncs offline writes between clients across server and client restarts", async () => {
  const { root, start } = await workspace("turso-sync");
  const flags = ["--data-dir", join(root, "server")];
  let server = await start(flags);
  const { url } = server;
  const listen = new URL(url).host;

  // Restart Node in each phase to exercise the SDK's on-disk sync state.
  async function phase(name: string) {
    await Bun.$`node --unhandled-rejections=strict ./turso-sync.mjs ${name} ${url} ${authToken} ${root}`
      .cwd(import.meta.dir)
      .quiet();
  }

  await phase("bootstrap");
  await server.stop("SIGKILL");
  await phase("offline");
  server = await start(flags, { listen });
  await phase("publish");
  await server.stop("SIGKILL");
  await start(flags, { listen });
  await phase("reopen");
}, 90_000);

test("Turso SDK retries interrupted pulls from its last complete revision", async () => {
  const { root, start } = await workspace("turso-sync-interrupted");
  const { url } = await start(["--data-dir", join(root, "server")]);
  await Bun.$`node --unhandled-rejections=strict ./turso-sync-interrupted.mjs ${url} ${authToken} ${root}`
    .cwd(import.meta.dir)
    .quiet();
}, 30_000);

test("Turso SDK retries a rejected push and a lost acknowledgment across reopens", async () => {
  const { root, start } = await workspace("turso-sync-push");
  const { url } = await start(["--data-dir", join(root, "server")]);
  await Bun.$`node --unhandled-rejections=strict ./turso-sync-push.mjs ${url} ${authToken} ${root}`
    .cwd(import.meta.dir)
    .quiet();
}, 30_000);

test("a long-offline Turso client keeps its pending edit when pulling across a writer restart", async () => {
  const { root, start } = await workspace("turso-sync-lag");
  const flags = ["--data-dir", join(root, "server")];
  const server = await start(flags);
  const { url } = server;
  const phase = (name: string) =>
    Bun.$`node ./turso-sync-lag.mjs ${name} ${url} ${authToken} ${root}`
      .cwd(import.meta.dir)
      .quiet();
  await phase("lag");
  await server.stop("SIGKILL");
  await start(flags, { listen: new URL(url).host });
  await phase("pull");
}, 60_000);
