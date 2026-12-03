import {
  Agent,
  createServer,
  request,
  type IncomingHttpHeaders,
  type IncomingMessage,
  type ServerResponse,
} from "node:http";
import { once } from "node:events";

export type Receipt = { revision: number; id: string };

// A forward proxy lets tests intercept one writer without changing its identity.
export async function streamRelay(
  origin: string,
  hooks: {
    beforeForward?: (
      path: string,
      headers: IncomingHttpHeaders,
    ) => void | Promise<void>;
    dropResponse?: (path: string, status: number) => boolean;
    holdStream?: () => boolean;
  } = {},
) {
  const writerOrigin = new URL(origin).origin;
  const agent = new Agent({ keepAlive: true, maxSockets: 512 });
  const streams = new Map<IncomingMessage, ServerResponse>();
  const cursors: (Receipt | null)[] = [];
  const proxy = createServer(async (incoming, outgoing) => {
    const target = new URL(incoming.url!, writerOrigin);
    const writer = target.origin === writerOrigin;
    const path = target.pathname;
    try {
      if (writer) await hooks.beforeForward?.(path, incoming.headers);
    } catch (err) {
      outgoing.writeHead(502).end(String(err));
      return;
    }
    let cursor: Receipt | null = null;
    const upstream = request(target, {
      method: incoming.method,
      headers: incoming.headers,
      agent,
    });
    outgoing.on("close", () => upstream.destroy());
    upstream.on("error", () => {
      if (outgoing.headersSent) outgoing.destroy();
      else outgoing.writeHead(502).end();
    });
    upstream.on("response", (body) => {
      if (writer && hooks.dropResponse?.(path, body.statusCode!)) {
        body.resume();
        outgoing.writeHead(502).end();
        return;
      }
      outgoing.writeHead(body.statusCode!, body.headers);
      outgoing.flushHeaders();
      const stream =
        writer &&
        incoming.method === "POST" &&
        path.endsWith("/cluster/v1/stream") &&
        body.statusCode === 200;
      if (stream) {
        cursors.push(cursor);
        streams.set(body, outgoing);
        outgoing.on("close", () => streams.delete(body));
      }
      body.on("error", () => outgoing.destroy());
      if (!stream || !hooks.holdStream?.()) body.pipe(outgoing);
    });
    if (writer && path.endsWith("/cluster/v1/stream")) {
      const chunks: Buffer[] = [];
      for await (const chunk of incoming) chunks.push(Buffer.from(chunk));
      const body = Buffer.concat(chunks);
      // A native cursor contains an eight-byte sequence, HMAC, and signed JSON.
      cursor = body.length
        ? JSON.parse(body.subarray(40).toString()).receipt
        : null;
      upstream.end(body);
    } else {
      incoming.pipe(upstream);
    }
  });
  proxy.listen(0, "127.0.0.1");
  await once(proxy, "listening");
  const address = proxy.address();
  if (!address || typeof address === "string")
    throw new Error("expected a TCP proxy address");
  const proxyUrl = `http://127.0.0.1:${address.port}`;
  return {
    env: {
      HTTP_PROXY: proxyUrl,
      http_proxy: proxyUrl,
      NO_PROXY: "",
      no_proxy: "",
    },
    streams,
    cursors,
    async close() {
      const closed = once(proxy, "close");
      proxy.close();
      proxy.closeAllConnections();
      agent.destroy();
      await closed;
    },
  };
}
