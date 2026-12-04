// Gate the local test bucket and count verified archive publications.
export function meteredBucket(endpoint: string) {
  const totals = { requests: 0, partPuts: 0, confirmationPuts: 0 };
  const access = {
    available: true,
    blockedPrefix: "",
    deniedPrefixRequests: 0,
    beforeRequest: undefined as ((key: string) => Promise<void>) | undefined,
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
      await access.beforeRequest?.(key);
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
        if (/\/archive\/native-v1\/data\//.test(url.pathname))
          totals.partPuts++;
        if (/\/archive\/native-v1\/through\/\d{20}$/.test(url.pathname))
          totals.confirmationPuts++;
      }
      if (!upstream.body || request.method === "HEAD") return upstream;
      // RustFS clients need Content-Length on ranged GETs through this Bun proxy.
      return new Response(await upstream.arrayBuffer(), {
        status: upstream.status,
        headers: upstream.headers,
      });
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
