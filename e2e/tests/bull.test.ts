import Queue from "bull";
import { expect, test } from "bun:test";
import { join } from "node:path";
import { nodeAddresses } from "../helpers/cluster-scenarios";
import { authToken, buildTestServer, workspace } from "../helpers/fixtures";

buildTestServer();

test("stock Bull runs a persistent job through delay, retry and global completion", async () => {
  const room = await workspace("bull");
  const endpoint = new URL(nodeAddresses(1)[0]);
  const args = [
    "--dir",
    join(room.root, "data"),
    "--redis-listen",
    endpoint.host,
  ];
  let server = await room.start(args);
  const redis = {
    host: endpoint.hostname,
    port: Number(endpoint.port),
    username: "disk/queues",
    password: authToken,
  };
  const producer = new Queue("mail", { redis });
  let id;
  try {
    id = (
      await producer.add(
        { text: "hello" },
        { delay: 200, attempts: 2, backoff: 50 },
      )
    ).id;
  } finally {
    await producer.close();
  }
  await server.stop("SIGKILL");
  server = await room.start(args);
  const worker = new Queue("mail", { redis });
  const observer = new Queue("mail", { redis });
  const errors = Promise.withResolvers<never>();
  worker.on("error", errors.reject);
  observer.on("error", errors.reject);
  try {
    const job = await observer.getJob(id);
    expect(job?.data).toEqual({ text: "hello" });
    const completed = job!.finished();
    void worker
      .process(async (job) => {
        if (job.attemptsMade === 0) throw new Error("retry me");
        return job.data.text + " delivered";
      })
      .catch(errors.reject);
    expect(await Promise.race([completed, errors.promise])).toBe(
      "hello delivered",
    );
    expect(await job!.getState()).toBe("completed");
  } finally {
    await Promise.all([worker.close(true), observer.close(true)]);
    await server.stop();
  }
}, 60_000);
