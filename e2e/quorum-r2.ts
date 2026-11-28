import assert from "node:assert/strict";
import { test } from "bun:test";
import { buildTestServer } from "./fixtures";
import { verifyPaymentFailover } from "./quorum-payments";
import { cloudSettings, storageConnection, storageScope } from "./storage";

buildTestServer();

// Re-sign the loopback storage request for R2 after validating the object scope.
// Once blocked, this gateway returns locally before sending any request to R2.
test("alternating payment quorums recover with APAC R2 blocked", async () => {
  const settings = cloudSettings("Cloudflare R2");
  const { env, client } = storageConnection(settings);
  const scope = storageScope(client, settings.bucket, "e2e");
  const storagePrefix = scope.prefix + "quorum";
  const destination = new URL(settings.endpoint!);
  const signer = await client.config.signer();
  const access = { available: true };
  const totals = { requests: 0, denied: 0, remote: 0 };
  const gateway = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    async fetch(request) {
      totals.requests++;
      if (!access.available) {
        totals.denied++;
        return new Response(null, { status: 403 });
      }
      const url = new URL(request.url);
      const root = "/" + settings.bucket;
      const key = decodeURIComponent(url.pathname.slice(root.length + 1));
      const prefix = url.searchParams.get("prefix") ?? "";
      const listing =
        request.method === "GET" &&
        url.searchParams.get("list-type") === "2" &&
        (url.pathname === root || url.pathname === root + "/");
      const object =
        url.pathname.startsWith(root + "/") &&
        key.startsWith(storagePrefix + "/") &&
        !url.search;
      if (!(
        (listing &&
          (prefix === storagePrefix ||
            prefix.startsWith(storagePrefix + "/"))) ||
        (object && ["PUT", "GET", "HEAD"].includes(request.method))
      )) {
        console.error(
          "Rejected unscoped gateway request",
          request.method,
          url.pathname,
          url.searchParams.get("prefix"),
        );
        return new Response(null, { status: 403 });
      }
      if (totals.remote >= 256) return new Response(null, { status: 429 });
      totals.remote++;
      const headers: Record<string, string> = { host: destination.host };
      for (const name of [
        "content-type",
        "range",
        "if-match",
        "if-none-match",
        "x-amz-content-sha256",
      ]) {
        const value = request.headers.get(name);
        if (value !== null) headers[name] = value;
      }
      const body = request.body
        ? new Uint8Array(await request.arrayBuffer())
        : undefined;
      const signed = await signer.sign(
        {
          method: request.method,
          hostname: destination.hostname,
          protocol: "https:",
          path: url.pathname,
          query: Object.fromEntries(url.searchParams),
          headers,
          body,
        },
        { signingService: "s3", signingRegion: settings.region },
      );
      const response = await fetch(
        destination.origin + url.pathname + url.search,
        {
          method: request.method,
          headers: signed.headers,
          body,
          decompress: false,
          redirect: "error",
        },
      );
      if (!response.body || request.method === "HEAD") return response;
      // Keep object lengths on the loopback HTTP leg. Bun streams a forwarded
      // ReadableStream as chunked even when R2 supplies Content-Length.
      return new Response(await response.arrayBuffer(), {
        status: response.status,
        headers: response.headers,
      });
    },
  });
  try {
    Object.assign(env, {
      LIMEBASE_STORAGE_ENDPOINT: gateway.url.origin,
      LIMEBASE_STORAGE_ALLOW_HTTP: "true",
      LIMEBASE_STORAGE_VIRTUAL_HOSTED_STYLE_REQUEST: "false",
      LIMEBASE_STORAGE_ACCESS_KEY_ID: "fixture-gateway",
      LIMEBASE_STORAGE_SECRET_ACCESS_KEY: "fixture-gateway",
    });
    delete env.LIMEBASE_STORAGE_SESSION_TOKEN;
    await verifyPaymentFailover(env, { access, totals }, storagePrefix);
    assert(totals.denied > 0 && totals.remote < 256);
    console.log("Archive gateway requests", totals);
  } finally {
    await gateway.stop(true);
    try {
      await scope.clean();
    } finally {
      client.destroy();
    }
  }
}, 360_000);
