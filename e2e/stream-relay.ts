import {
  Agent,
  createServer,
  request,
  type IncomingMessage,
  type ServerResponse,
} from "node:http";
import { once } from "node:events";

export type Receipt = { revision: number; id: string };

// Only the configured writer is behind this relay. Its advertised mount,
// credentials, SQL and stream framing all use the production routes.
export async function streamRelay(
  origin: string,
  port: number,
  hooks: {
    beforeForward?: (path: string) => Promise<void>;
    dropResponse?: (path: string, status: number) => boolean;
    holdStream?: () => boolean;
  } = {},
) {
  const agent = new Agent({ keepAlive: true, maxSockets: 512 });
  const streams = new Map<IncomingMessage, ServerResponse>();
  const cursors: (Receipt | null)[] = [];
  const proxy = createServer(async (incoming, outgoing) => {
    try {
      await hooks.beforeForward?.(incoming.url!);
    } catch (err) {
      outgoing.writeHead(502).end(String(err));
      return;
    }
    let cursor: Receipt | null = null;
    const upstream = request(new URL(incoming.url!, origin), {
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
      if (hooks.dropResponse?.(incoming.url!, body.statusCode!)) {
        body.resume();
        outgoing.writeHead(502).end();
        return;
      }
      outgoing.writeHead(body.statusCode!, body.headers);
      outgoing.flushHeaders();
      const stream =
        incoming.method === "POST" &&
        incoming.url?.endsWith("/cluster/v1/stream") &&
        body.statusCode === 200;
      if (stream) {
        cursors.push(cursor);
        streams.set(body, outgoing);
        outgoing.on("close", () => streams.delete(body));
      }
      body.on("error", () => outgoing.destroy());
      if (!stream || !hooks.holdStream?.()) body.pipe(outgoing);
    });
    if (incoming.url?.endsWith("/cluster/v1/stream")) {
      const chunks: Buffer[] = [];
      for await (const chunk of incoming) chunks.push(Buffer.from(chunk));
      const body = Buffer.concat(chunks);
      cursor = JSON.parse(body.toString());
      upstream.end(body);
    } else {
      incoming.pipe(upstream);
    }
  });
  proxy.listen(port, "127.0.0.1");
  await once(proxy, "listening");
  return {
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
