import { once } from "node:events";
import { Agent, createServer, request as forward } from "node:http";
import type { AddressInfo } from "node:net";

type Interval = { start: number; end: number };
type Call = {
  start: number;
  end?: number;
  kind: "database" | "cluster" | "bulk";
  bytes: number;
  query: boolean;
  image: boolean;
  block?: {
    request: string;
    status?: number;
    contentRange?: string;
    contentLength?: number;
    failed?: boolean;
  };
};

// Maximum number of completed requests ordered strictly end-to-start.
// Earliest-finish selection leaves the most room for every subsequent request.
// Independent requests may run sequentially, so this measures observed
// serialization without inferring causal edges from HTTP traffic.
export function sequentialRounds(intervals: Interval[]): number {
  let lastEnd = -Infinity;
  let rounds = 0;
  for (const { start, end } of intervals.toSorted((a, b) => a.end - b.end)) {
    if (start >= lastEnd) {
      rounds++;
      lastEnd = end;
    }
  }
  return rounds;
}

// Each proxy is dedicated to one freshly started node. Observe bytes while
// streaming, including bytes of an in-flight response when the row arrives.
export async function traceStorage(
  endpoint: string,
  databasePath: string,
  pack: { key: string; size: number },
) {
  const calls: Call[] = [];
  // A full Protobuf leaf contains 128 SHA-256s, a field tag and a two-byte length.
  const fullLeafBytes = 4099;
  const leaves = new Map<string, { contentRange: string; length: number }>();
  for (let start = 0; start < pack.size; start += fullLeafBytes) {
    const end = Math.min(start + fullLeafBytes, pack.size) - 1;
    leaves.set(`${pack.key} bytes=${start}-${end}`, {
      contentRange: `bytes ${start}-${end}/${pack.size}`,
      length: end - start + 1,
    });
  }
  const agent = new Agent({ keepAlive: true });
  const proxy = createServer((request, response) => {
    const url = new URL(request.url!, endpoint);
    const key = url.pathname.startsWith(databasePath)
      ? url.pathname.slice(databasePath.length)
      : "";
    const range = request.headers.range;
    const bounds = range?.match(/^bytes=(\d+)-(\d+)$/);
    const bulk =
      request.method === "GET" &&
      /^(images|patches)\//.test(key) &&
      (!bounds || Number(bounds[2]) - Number(bounds[1]) + 1 > 65536);
    const call: Call = {
      start: performance.now(),
      kind:
        !key || key.startsWith("cluster/")
          ? "cluster"
          : bulk
            ? "bulk"
            : "database",
      bytes: 0,
      query: request.headers["x-limebase-bench-query"] === "1",
      image: key.startsWith("images/") && request.method === "GET",
      block:
        key.startsWith("index-blocks/") && request.method === "GET"
          ? { request: key + " " + range }
          : undefined,
    };
    calls.push(call);
    // AWS signs the incoming Host header. Preserve it on the upstream request
    // and RustFS's Content-Length on response headers, including HEAD requests.
    const upstream = forward(
      url,
      { method: request.method, headers: request.headers, agent },
      (incoming) => {
        if (call.block) {
          call.block.status = incoming.statusCode;
          call.block.contentRange = incoming.headers["content-range"];
          call.block.contentLength = Number(incoming.headers["content-length"]);
        }
        response.writeHead(incoming.statusCode!, incoming.headers);
        incoming.on("data", (chunk: Buffer) => {
          call.bytes += chunk.byteLength;
        });
        incoming.once("end", () => {
          call.end = performance.now();
        });
        incoming.on("error", (err) => {
          if (call.block) call.block.failed = true;
          response.destroy(err);
        });
        incoming.pipe(response);
      },
    );
    upstream.on("error", (err) => {
      if (call.block) call.block.failed = true;
      response.destroy(err);
    });
    response.on("close", () => {
      if (!response.writableFinished) upstream.destroy();
    });
    request.pipe(upstream);
  });
  proxy.listen(0, "127.0.0.1");
  await once(proxy, "listening");
  return {
    endpoint: `http://127.0.0.1:${(proxy.address() as AddressInfo).port}`,
    async stop() {
      const closed = once(proxy, "close");
      proxy.close();
      proxy.closeAllConnections();
      agent.destroy();
      await closed;
    },
    snapshot() {
      const blockGets = calls.filter((c) => c.block);
      for (const c of blockGets) {
        const b = c.block!;
        const leaf = leaves.get(b.request);
        if (
          !leaf ||
          b.failed ||
          (b.status !== undefined &&
            (b.status !== 206 ||
              b.contentRange !== leaf.contentRange ||
              b.contentLength !== leaf.length)) ||
          c.bytes > leaf.length ||
          (c.end !== undefined && c.bytes !== leaf.length) ||
          (c.query && c.end === undefined)
        ) {
          throw new Error(
            `invalid checkpoint index read: ${b.request}, HTTP ${b.status}, Content-Range ${b.contentRange}, ${c.bytes} bytes`,
          );
        }
      }
      const done = calls.filter(
        (c): c is Call & Interval => c.end !== undefined,
      );
      const completedBlocks = blockGets.filter((c) => c.end !== undefined);
      const bytes = (list: Call[]) => list.reduce((n, c) => n + c.bytes, 0);
      return {
        responseBytes: bytes(calls),
        databaseBytes: bytes(calls.filter((c) => c.kind === "database")),
        bulkBytes: bytes(calls.filter((c) => c.kind === "bulk")),
        requestsStarted: calls.length,
        inFlight: calls.length - done.length,
        allRounds: sequentialRounds(done),
        queryRounds: sequentialRounds(done.filter((c) => c.query)),
        queryRequests: calls.filter((c) => c.query).length,
        queryBytes: bytes(calls.filter((c) => c.query)),
        queryBulkBytes: bytes(
          calls.filter((c) => c.query && c.kind === "bulk"),
        ),
        queryIndexBlocksRead: new Set(
          completedBlocks.filter((c) => c.query).map((c) => c.block!.request),
        ).size,
        queryIndexGets: blockGets.filter((c) => c.query).length,
        queryImageGets: done.filter((c) => c.query && c.image).length,
        databaseRounds: sequentialRounds(
          done.filter((c) => c.kind === "database"),
        ),
        indexBytes: bytes(blockGets),
        indexBlockGets: blockGets.length,
        indexBlockGetsInFlight: blockGets.length - completedBlocks.length,
        indexBlocksRead: new Set(completedBlocks.map((c) => c.block!.request))
          .size,
      };
    },
  };
}
