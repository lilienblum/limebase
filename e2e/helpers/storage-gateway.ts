// Bun can turn a proxied response stream into a chunked transfer. Buffer the
// test response so ranged S3 reads retain the required Content-Length.
export async function bucketResponse(request: Request, upstream: Response) {
  if (!upstream.body || request.method === "HEAD") return upstream;
  return new Response(await upstream.arrayBuffer(), {
    status: upstream.status,
    headers: upstream.headers,
  });
}

// Gate the local test bucket and count verified archive publications.
export function meteredBucket(endpoint: string) {
  const totals = { requests: 0, partPuts: 0, confirmationPuts: 0 };
  const access = {
    available: true,
    blockedPrefix: "",
    deniedPrefixRequests: 0,
  };
  const proxy = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    async fetch(request) {
      totals.requests++;
      const url = new URL(request.url);
      const key =
        url.searchParams.get("prefix") ??
        url.pathname.split("/").slice(2).join("/");
      if (access.blockedPrefix && key.startsWith(access.blockedPrefix)) {
        access.deniedPrefixRequests++;
        return new Response(null, { status: 403 });
      }
      if (!access.available) return new Response(null, { status: 403 });
      const body = request.body && (await request.arrayBuffer());
      const upstream = await fetch(endpoint + url.pathname + url.search, {
        method: request.method,
        headers: request.headers,
        body,
        redirect: "manual",
        decompress: false,
      });
      if (upstream.ok && request.method === "PUT") {
        if (/\/archive\/v1\/data\//.test(url.pathname)) totals.partPuts++;
        if (/\/archive\/v1\/through\/\d{20}$/.test(url.pathname))
          totals.confirmationPuts++;
      }
      return bucketResponse(request, upstream);
    },
  });
  return {
    [Symbol.asyncDispose]: async () => {
      await proxy.stop(true);
    },
    endpoint: proxy.url.origin,
    totals,
    access,
  };
}
