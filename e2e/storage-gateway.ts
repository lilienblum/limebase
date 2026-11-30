import { onTestFinished } from "bun:test";

// Count request and response bodies, including errors and
// background work. A HEAD response's Content-Length is the entire object size,
// which is not transferred. Count actual bodies on this bounded fixture.
export function meteredBucket(
  endpoint: string,
  imageBytes = Infinity,
  allowBulk?: (path: string, start: number, end: number) => Promise<boolean>,
) {
  const delayMs = Number(Bun.env.LIMEBASE_TEST_BUCKET_DELAY_MS ?? 0);
  if (!Number.isInteger(delayMs) || delayMs < 0 || delayMs > 1000)
    throw Error(
      "LIMEBASE_TEST_BUCKET_DELAY_MS must be an integer from 0 to 1000",
    );
  const totals = {
    received: 0,
    sent: 0,
    requests: 0,
    commitPuts: 0,
    commitGets: 0,
    confirmationPuts: 0,
    readSnapshotPuts: 0,
    readSnapshotPutBytes: 0,
    readSnapshotGets: 0,
  };
  const checkpoint = { ranges: 0, fullTransfers: 0, bulkBytes: 0, bulkGets: 0 };
  const access = {
    available: true,
    allowPayloadGets: true,
    deniedRanges: 0,
    deniedPayloadGets: 0,
    blockedPrefix: "",
    deniedPrefixRequests: 0,
  };
  const proxy = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    async fetch(request) {
      totals.requests++;
      if (delayMs) await Bun.sleep(delayMs);
      const url = new URL(request.url);
      const key =
        url.searchParams.get("prefix") ??
        url.pathname.split("/").slice(2).join("/");
      if (access.blockedPrefix && key.startsWith(access.blockedPrefix)) {
        access.deniedPrefixRequests++;
        return new Response(null, { status: 403 });
      }
      const payload =
        request.method === "GET" && /\/(images|patches)\//.test(url.pathname);
      const range = request.headers.get("range")?.match(/^bytes=(\d+)-(\d+)$/);
      // SQL faults one 64 KiB range at a time. The background download groups
      // contiguous ranges into larger requests on this indexed workload.
      const bulk =
        payload && range && Number(range[2]) - Number(range[1]) + 1 > 65536;
      if (payload && !access.allowPayloadGets) {
        access.deniedPayloadGets++;
        return new Response(null, { status: 403 });
      }
      if (!access.available) {
        if (request.headers.has("range")) access.deniedRanges++;
        // Deny only this test process's bucket access. A non-retryable S3
        // response lets the test observe a cache miss without SDK backoff.
        return new Response(null, { status: 403 });
      }
      const body = request.body && (await request.arrayBuffer());
      totals.sent += body?.byteLength ?? 0;
      const upstream = await fetch(endpoint + url.pathname + url.search, {
        method: request.method,
        headers: request.headers,
        body,
        redirect: "manual",
        decompress: false,
      });
      if (request.method === "GET") {
        if (/\/commits\/\d{20}$/.test(url.pathname)) totals.commitGets++;
        if (url.pathname.endsWith("/archive/read-snapshot"))
          totals.readSnapshotGets++;
      }
      if (upstream.ok && request.method === "PUT") {
        if (/\/commits\/\d{20}$/.test(url.pathname)) totals.commitPuts++;
        if (/\/archive\/through\/\d{20}$/.test(url.pathname))
          totals.confirmationPuts++;
        if (url.pathname.endsWith("/archive/read-snapshot")) {
          totals.readSnapshotPuts++;
          totals.readSnapshotPutBytes += body?.byteLength ?? 0;
        }
      }
      if (request.method === "GET" && url.pathname.includes("/images/")) {
        if (upstream.status === 206) checkpoint.ranges++;
        if (Number(upstream.headers.get("content-length")) >= imageBytes) {
          checkpoint.fullTransfers++;
        }
      }
      if (!upstream.body || request.method === "HEAD") return upstream;
      const received = await upstream.arrayBuffer();
      if (bulk && upstream.ok) {
        if (
          allowBulk &&
          !(await allowBulk(url.pathname, Number(range[1]), Number(range[2])))
        ) {
          return new Response(null, { status: 403 });
        }
        checkpoint.bulkBytes += received.byteLength;
        checkpoint.bulkGets++;
      }
      totals.received += received.byteLength;
      return new Response(received, {
        status: upstream.status,
        headers: upstream.headers,
      });
    },
  });
  onTestFinished(() => proxy.stop(true));
  return { endpoint: proxy.url.origin, totals, checkpoint, access };
}
