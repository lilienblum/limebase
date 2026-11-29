// Docker-only HTTP relay. Delay each request and its response headers while
// preserving streaming bodies. Count distinct incoming sockets per traffic class.
import assert from "node:assert/strict";

const [origin, delay] = Bun.argv.slice(2);
const halfRtt = Number(delay) / 2;
assert(origin && Number.isFinite(halfRtt) && halfRtt >= 0);
const traffic = new Map<string, { requests: number; sockets: Set<string> }>();

let hold: "idle" | "armed" | "holding" = "idle";

Bun.serve({
  port: 9090,
  idleTimeout: 0,
  async fetch(request, server) {
    const { pathname, search } = new URL(request.url);
    if (pathname === "/_bench/hold-reply") {
      if (request.method === "POST") hold = "armed";
      return Response.json(hold);
    }
    if (pathname === "/_bench/traffic") {
      const result = Object.fromEntries(
        [...traffic].map(([key, value]) => [
          key,
          { requests: value.requests, sockets: value.sockets.size },
        ]),
      );
      if (request.method === "DELETE") traffic.clear();
      return Response.json(result);
    }
    const kind =
      pathname === "/cluster/quorum/message"
        ? "raft"
        : pathname.endsWith("/pipeline") &&
            !request.headers.has("x-limebase-writer-probe")
          ? "sql"
          : "other";
    const counter = traffic.get(kind) ?? {
      requests: 0,
      sockets: new Set<string>(),
    };
    const source = server.requestIP(request);
    assert(source);
    counter.requests++;
    counter.sockets.add(source.address + ":" + source.port);
    traffic.set(kind, counter);
    if (halfRtt) await Bun.sleep(halfRtt);
    const upstream = new Request(origin + pathname + search, request);
    upstream.headers.delete("host");
    try {
      const res = await fetch(upstream, {
        redirect: "manual",
        decompress: false,
      });
      if (kind === "sql" && hold === "armed" && res.ok) {
        hold = "holding";
        // The writer has answered but its reply is stuck at an intermediary.
        await Bun.sleep(30_000);
        hold = "idle";
      }
      if (halfRtt) await Bun.sleep(halfRtt);
      return res;
    } catch {
      return new Response(null, { status: 502 });
    }
  },
});
