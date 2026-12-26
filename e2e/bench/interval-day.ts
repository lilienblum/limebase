// Run from the repo root. A new loopback bucket is created and destroyed per run.
// Measure the clients independently, excluding our own object inventories.
import { ListObjectsV2Command, S3Client } from "@aws-sdk/client-s3";
import { withRustFS } from "../helpers/rustfs-container";

function meter(endpoint: string) {
  const counts: Record<string, number> = {};
  const add = (k: string, n = 1) => {
    counts[k] = (counts[k] ?? 0) + n;
  };
  return {
    counts,
    server: Bun.serve({
      hostname: "127.0.0.1",
      port: 0,
      async fetch(request) {
        const url = new URL(request.url);
        const op = url.searchParams.has("list-type")
          ? "LIST"
          : url.searchParams.has("delete")
            ? "BATCH_DELETE"
            : request.method;
        add(op);
        // Separate publication and maintenance costs. Avoid recording object
        // names, credentials, or full paths in the benchmark output.
        const path = url.searchParams.get("prefix") ?? url.pathname;
        const group = path.match(
          /(?:^|\/)(storage-owner|through|data|intervals|retained-since|readers|[0-9]{4})(?:\/|$)/,
        )?.[1];
        add(op + "_" + (group ?? "other"));
        const body = request.body && (await request.arrayBuffer());
        const upstream = await fetch(endpoint + url.pathname + url.search, {
          method: request.method,
          headers: request.headers,
          body,
          redirect: "manual",
          decompress: false,
        });
        if (upstream.ok && request.method === "PUT") {
          add("putBytes", body?.byteLength ?? 0);
          if (url.pathname.includes("/through/")) add("points");
          if (url.pathname.includes("/intervals/")) add("bundles");
        }
        if (!upstream.ok) add("status" + upstream.status);
        if (!upstream.body || request.method === "HEAD") return upstream;
        const data = await upstream.arrayBuffer();
        add("responseBytes", data.byteLength);
        return new Response(data, {
          status: upstream.status,
          headers: upstream.headers,
        });
      },
    }),
  };
}

await withRustFS(async (env, endpoint) => {
  const client = new S3Client({
    endpoint,
    region: "us-east-1",
    forcePathStyle: true,
    credentials: {
      accessKeyId: env.LIMEBASE_STORAGE_ACCESS_KEY_ID!,
      secretAccessKey: env.LIMEBASE_STORAGE_SECRET_ACCESS_KEY!,
    },
  });
  const lb = meter(endpoint),
    lt = meter(endpoint);
  const stats = Bun.serve({
    idleTimeout: 240,
    hostname: "127.0.0.1",
    port: 0,
    async fetch(request) {
      const objects: Record<string, number> = {};
      if (new URL(request.url).pathname === "/objects") {
        let token: string | undefined;
        do {
          const page = await client.send(
            new ListObjectsV2Command({
              Bucket: env.LIMEBASE_STORAGE_BUCKET,
              ContinuationToken: token,
            }),
          );
          for (const obj of page.Contents ?? []) objects[obj.Key!] = obj.Size!;
          token = page.NextContinuationToken;
        } while (token);
      }
      return Response.json({ lb: lb.counts, lt: lt.counts, objects });
    },
  });
  try {
    const p = Bun.spawn(
      ["python3", "-u", "scripts/bench-interval-day.py", ...Bun.argv.slice(2)],
      {
        env: {
          ...env,
          LIMEBASE_STORAGE_ENDPOINT: lb.server.url.origin,
          // Test the AWS default against RustFS, which implements DeleteObjects.
          LIMEBASE_STORAGE_DISABLE_BULK_DELETE:
            Bun.env.LIMEBASE_STORAGE_DISABLE_BULK_DELETE ?? "false",
          LT_ENDPOINT: lt.server.url.origin,
          METRICS: stats.url.origin,
          LIMEBASE_BIN: env.LIMEBASE_BIN ?? "target/release/limebase",
        },
        stdout: "inherit",
        stderr: "inherit",
      },
    );
    if (await p.exited) throw Error("interval benchmark failed");
  } finally {
    client.destroy();
    await Promise.all([stats, lb.server, lt.server].map((s) => s.stop(true)));
  }
});
