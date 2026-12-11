import { expect, test } from "bun:test";
import { get, type IncomingMessage } from "node:http";
import { text } from "node:stream/consumers";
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
  const proxy = new URL(relay.env.HTTP_PROXY);
  // Connect directly to the relay so NO_PROXY cannot bypass it.
  const request = (target: URL) =>
    new Promise<IncomingMessage>((resolve, reject) => {
      get(
        {
          hostname: proxy.hostname,
          port: proxy.port,
          path: target.href,
          headers: { host: target.host },
          agent: false,
        },
        resolve,
      ).on("error", reject);
    });
  try {
    const writerResponse = await request(new URL("/sql?test=1", writer.url));
    expect(await text(writerResponse)).toBe("writer/sql?test=1");
    const storageResponse = await request(
      new URL("/bucket?test=2", storage.url),
    );
    expect(await text(storageResponse)).toBe("storage/bucket?test=2");
    const otherResponse = await request(other.url);
    expect(otherResponse.statusCode).toBe(403);
    await text(otherResponse);
  } finally {
    await relay.close();
  }
});
