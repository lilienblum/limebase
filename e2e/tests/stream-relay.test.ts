import { expect, test } from "bun:test";
import { streamRelay } from "../helpers/stream-relay";

test("the stream relay only forwards to its configured destinations", async () => {
  const serve = (name: string) =>
    Bun.serve({
      hostname: "127.0.0.1",
      port: 0,
      fetch: (request) => {
        const { pathname, search } = new URL(request.url);
        return new Response(name + pathname + search);
      },
    });
  using writer = serve("writer");
  using storage = serve("storage");
  using other = serve("other");
  const relay = await streamRelay(writer.url.origin, {
    storageEndpoint: storage.url.origin,
  });
  const proxy = relay.env.HTTP_PROXY;
  try {
    const writerResponse = await fetch(writer.url.origin + "/sql?test=1", {
      proxy,
    });
    expect(await writerResponse.text()).toBe("writer/sql?test=1");
    const storageResponse = await fetch(storage.url.origin + "/bucket?test=2", {
      proxy,
    });
    expect(await storageResponse.text()).toBe("storage/bucket?test=2");
    expect((await fetch(other.url, { proxy })).status).toBe(403);
  } finally {
    await relay.close();
  }
});
