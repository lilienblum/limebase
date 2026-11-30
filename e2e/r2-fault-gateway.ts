import assert from "node:assert/strict";
import {
  CreateBucketCommand,
  type ServiceInputTypes,
  type ServiceOutputTypes,
} from "@aws-sdk/client-s3";
import type { FinalizeRequestMiddleware } from "@smithy/types";
import { cloudSettings, storageConnection, storageScope } from "./storage";

export type R2Call = {
  method: string;
  key: string;
  start: number;
  end?: number;
  status?: number;
  bytes: number;
  sentBytes: number;
  range?: string;
  sql?: boolean;
};

// Re-sign the loopback storage request for R2 after validating the object scope.
// Once blocked, this gateway returns locally before sending any request to R2.
export async function withR2FaultGateway(
  name: "fixed" | "recovery" | "cold-catalog",
  requestLimit: number,
  run: (
    env: NodeJS.ProcessEnv,
    bucket: {
      endpoint: string;
      access: { available: boolean };
      totals: { requests: number; denied: number; remote: number };
      calls: R2Call[];
    },
    storagePrefix: string,
  ) => Promise<void>,
  observePut?: (key: string, bytes: Uint8Array) => void,
  settings = cloudSettings("Cloudflare R2"),
  rangeDelayMs = 0,
) {
  const { env, client } = storageConnection(settings);
  if (settings.createBucket) {
    // Only the disposable RustFS container requests bucket creation.
    await client.send(new CreateBucketCommand({ Bucket: settings.bucket }));
  }
  const scope = storageScope(client, settings.bucket, "e2e");
  const provider =
    settings.backend === "Cloudflare R2" ? "R2" : settings.backend;
  const storagePrefix = scope.prefix + name;
  const destination = new URL(settings.endpoint!);
  const signer = await client.config.signer();
  const access = { available: true };
  const totals = { requests: 0, denied: 0, remote: 0, cleanup: 0 };
  // The UUID prefix contains at most one object per forwarded write. Reserve
  // room for paginated deletes and SDK retries after the processes stop.
  const cleanupReserve = 3 * (2 * Math.ceil(requestLimit / 1000) + 2);
  assert(requestLimit > cleanupReserve);
  const calls: R2Call[] = [];
  const pending = new Set<Promise<Response>>();
  // Count every uploaded byte in the catalog run, including replacement objects.
  const catalogByteLimit = 16 * 1024 * 1024;
  let catalogBytes = 0;
  async function forward(request: Request) {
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
    const scoped =
      url.pathname.startsWith(root + "/") &&
      key.startsWith(storagePrefix + "/");
    const object = scoped && !url.search;
    const image =
      scoped &&
      /^images\/[0-9a-f-]{36}$/.test(key.slice(storagePrefix.length + 1));
    if (name === "cold-catalog" && image && request.method === "GET") {
      const bounds = /^bytes=(\d+)-(\d+)$/.exec(
        request.headers.get("range") ?? "",
      );
      if (
        !bounds ||
        Number(bounds[2]) < Number(bounds[1]) ||
        Number(bounds[2]) - Number(bounds[1]) >= 1024 * 1024
      ) {
        totals.denied++;
        return new Response(null, { status: 416 });
      }
    }
    if (!(
      (listing &&
        (prefix === storagePrefix || prefix.startsWith(storagePrefix + "/"))) ||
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
    let catalogBody: Uint8Array<ArrayBuffer> | undefined;
    if (name === "cold-catalog" && request.method === "PUT") {
      catalogBody = new Uint8Array(await request.arrayBuffer());
      if (catalogBody.byteLength > catalogByteLimit - catalogBytes) {
        totals.denied++;
        return new Response("cold catalog exceeds 16 MiB upload budget", {
          status: 413,
        });
      }
      catalogBytes += catalogBody.byteLength;
    }
    if (totals.remote >= requestLimit - cleanupReserve)
      return new Response(null, { status: 429 });
    totals.remote++;
    const call: R2Call = {
      method: listing ? "LIST" : request.method,
      key: (listing ? prefix : key).slice(storagePrefix.length + 1),
      start: performance.now(),
      bytes: 0,
      sentBytes: 0,
      range: request.headers.get("range") ?? undefined,
      sql: request.headers.get("x-limebase-bench-query") === "1",
    };
    calls.push(call);
    try {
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
      const body =
        catalogBody ??
        (request.body
          ? new Uint8Array(await request.arrayBuffer())
          : undefined);
      call.sentBytes = body?.byteLength ?? 0;
      const signed = await signer.sign(
        {
          method: request.method,
          hostname: destination.hostname,
          protocol: destination.protocol,
          path: url.pathname,
          query: Object.fromEntries(url.searchParams),
          headers,
          body,
        },
        { signingService: "s3", signingRegion: settings.region },
      );
      if (
        rangeDelayMs &&
        call.range &&
        request.method === "GET" &&
        /^(images|index-blocks)\//.test(call.key)
      )
        await Bun.sleep(rangeDelayMs);
      const response = await fetch(
        destination.origin + url.pathname + url.search,
        {
          method: request.method,
          headers: signed.headers,
          body,
          decompress: false,
          redirect: "error",
          signal: AbortSignal.timeout(
            request.method === "PUT" ? 90_000 : 20_000,
          ),
        },
      );
      call.status = response.status;
      if (response.ok && request.method === "PUT" && body)
        observePut?.(call.key, body);
      if (!response.body || request.method === "HEAD") {
        return response;
      }
      // Keep object lengths on the loopback HTTP leg. Bun streams a forwarded
      // ReadableStream as chunked even when R2 supplies Content-Length.
      const data = await response.arrayBuffer();
      call.bytes = data.byteLength;
      return new Response(data, {
        status: response.status,
        headers: response.headers,
      });
    } finally {
      call.end = performance.now();
    }
  }
  const gateway = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    idleTimeout: 120,
    ...(name === "cold-catalog" && { maxRequestBodySize: catalogByteLimit }),
    fetch(request) {
      const flight = forward(request).catch((error: unknown) => {
        console.error(
          "R2 gateway request failed",
          request.method,
          String(error),
        );
        return new Response(null, { status: 502 });
      });
      pending.add(flight);
      return flight.finally(() => pending.delete(flight));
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
    await run(
      env,
      { endpoint: gateway.url.origin, access, totals, calls },
      storagePrefix,
    );
    assert(
      (name !== "fixed" || totals.denied > 0) && totals.remote < requestLimit,
    );
  } finally {
    await gateway.stop(true);
    await Promise.allSettled(pending);
    const countAttempts: FinalizeRequestMiddleware<
      ServiceInputTypes,
      ServiceOutputTypes
    > = (next) => async (args) => {
      assert(
        totals.remote + totals.cleanup < requestLimit,
        "R2 test request limit exhausted",
      );
      totals.cleanup++;
      return next(args);
    };
    client.middlewareStack.addRelativeTo(countAttempts, {
      name: "countScopedCleanupRequests",
      relation: "after",
      toMiddleware: "retryMiddleware",
    });
    try {
      await scope.clean();
      console.log(`Verified empty ${provider} test prefix`, scope.prefix);
    } finally {
      console.log(`${provider} test requests`, JSON.stringify(totals));
      client.destroy();
    }
  }
}
