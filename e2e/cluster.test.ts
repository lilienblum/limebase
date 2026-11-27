import { describe, expect, onTestFinished, test } from "bun:test";
import { connect, createServer, type Socket } from "node:net";
import { join } from "node:path";
import {
  clusterWorkspace,
  execute,
  expectNotes,
  leaderOf,
  nodeAddresses,
  testCluster,
} from "./cluster-scenarios";
import { buildTestServer, eventually, workspace } from "./fixtures";

describe.serial("Filesystem cluster", () => {
  buildTestServer();
  testCluster(clusterWorkspace);

  test("a named replica cannot use its authoritative directory for its local copy", async () => {
    const { root, start } = await workspace("overlapping-replica");
    await expect(
      start(
        [
          "--database",
          "orders",
          "--cluster-local-dir",
          root,
          "--data-dir",
          join(root, "orders"),
          "--node-url",
          "http://127.0.0.1:8080",
        ],
        { replicationToken: "peers" },
      ),
    ).rejects.toThrow(/overlaps shared storage/);
  });

  test("a lost writer response reports an unknown outcome and the write is applied once", async () => {
    const { startNode } = await clusterWorkspace("lost-writer-response");
    const [backend, followerUrl, replacementUrl, relayUrl] = nodeAddresses(4);
    const connections = new Set<Socket>();
    let holdReplies = false;
    const link = createServer((peer) => {
      const writer = connect(Number(new URL(backend).port), "127.0.0.1");
      connections.add(peer);
      peer.on("close", () => {
        connections.delete(peer);
        writer.destroy();
      });
      peer.on("error", () => writer.destroy());
      writer.on("error", () => peer.destroy());
      peer.pipe(writer);
      writer.on("data", (bytes) => {
        if (!holdReplies) peer.write(bytes);
      });
      writer.on("end", () => {
        if (!holdReplies) peer.end();
      });
    });
    await new Promise<void>((resolve, reject) =>
      link
        .once("error", reject)
        .listen(Number(new URL(relayUrl).port), "127.0.0.1", resolve),
    );
    onTestFinished(
      () =>
        new Promise<void>((resolve) => {
          link.close(() => resolve());
          for (const peer of connections) peer.destroy();
        }),
    );
    const writerUrl = relayUrl + "/west";
    const members = [writerUrl, followerUrl];
    const writer = await startNode(writerUrl, members, new URL(backend).host);
    await leaderOf([writerUrl]);
    const follower = await startNode(followerUrl, members);
    expect(await leaderOf(members)).toBe(writerUrl);
    await execute(followerUrl, "CREATE TABLE notes (body TEXT)");
    holdReplies = true;
    const outcome = execute(
      followerUrl,
      "INSERT INTO notes VALUES ('once')",
    ).then(
      () => null,
      (err: Error) => err,
    );
    // Observe publication directly on the writer before breaking the peer's
    // connection. New connections can succeed immediately, including an unsafe retry.
    await eventually(() => expectNotes(backend + "/west", ["once"]));
    for (const peer of connections) peer.destroy();
    holdReplies = false;
    expect((await outcome)?.message).toMatch(/^HTTP 502: .*unknown/i);
    await expectNotes(followerUrl, ["once"]);
    await Promise.all([writer.stop("SIGKILL"), follower.stop("SIGKILL")]);
    await startNode(replacementUrl);
    await leaderOf([replacementUrl]);
    await expectNotes(replacementUrl, ["once"]);
  }, 60_000);
});
