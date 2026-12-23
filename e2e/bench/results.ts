import { rename } from "node:fs/promises";
import { hostname } from "node:os";
import { join } from "node:path";

type Sample = {
  engine: string;
  phase: string;
  stage: string;
  clients: number;
  count: number;
  trial: number;
  rejected: number;
  rows_per_sec: number;
  p95_ms: number;
};

function valid(value: number) {
  return value > 0 && Number.isFinite(value);
}

export function delta(value: number, previous: number) {
  const change = 100 * (value / previous - 1);
  return (change >= 0 ? "+" : "") + change.toFixed(1) + "%";
}

export function summarize(rows: Sample[]) {
  const groups = new Map<string, Sample[]>();
  for (const row of rows) {
    if (row.rejected) return "Rejected requests.";
    if (row.stage !== "timed") continue;
    const name = `${row.engine} ${row.phase} (${row.clients} clients)`;
    const group = groups.get(name) ?? [];
    group.push(row);
    groups.set(name, group);
  }
  const results: Record<string, { rate: number; p95: number }> = {};
  const counts: Record<string, number> = {};
  for (const [name, group] of groups) {
    if (
      group.map((r) => r.trial).join() !== "1,2,3" ||
      group.some(
        (r) =>
          r.count !== group[0].count ||
          !valid(r.p95_ms) ||
          !valid(r.rows_per_sec),
      )
    ) {
      return `Incomplete measurements in ${name}.`;
    }
    const median = (key: "rows_per_sec" | "p95_ms") =>
      group.map((r) => r[key]).sort((a, b) => a - b)[1];
    results[name] = { rate: median("rows_per_sec"), p95: median("p95_ms") };
    counts[name] = group[0].count;
  }
  if (!groups.size) return "No timed samples.";
  return { results, counts };
}

export async function localComparison(
  directory: string,
  options: Record<string, unknown>,
  rows: Sample[],
) {
  const summary = summarize(rows);
  if (typeof summary === "string")
    return summary + " Local baseline unchanged.";
  const { results, counts } = summary;

  const profile = JSON.stringify([
    hostname(),
    process.platform,
    process.arch,
    Object.entries(options).sort(),
    Object.entries(counts).sort(),
  ]);
  const path = join(directory, Bun.SHA256.hash(profile, "hex") + ".json");
  const file = Bun.file(path);
  const lines = [];
  if (await file.exists()) {
    const previous: typeof results = await file.json().catch(() => null);
    lines.push("Change since the previous local run (median of three trials)");
    for (const [name, { rate, p95 }] of Object.entries(results)) {
      if (!valid(previous?.[name]?.rate) || !valid(previous?.[name]?.p95))
        return `Invalid saved baseline in ${path}. Local baseline unchanged.`;
      lines.push(
        `${name}  rows/s ${delta(rate, previous[name].rate)}  p95 ${delta(p95, previous[name].p95)}`,
      );
    }
  } else {
    lines.push("First local run for this configuration.");
  }
  const temporary = path + "." + process.pid;
  await Bun.write(temporary, JSON.stringify(results));
  await rename(temporary, path);
  lines.push(`Saved local baseline in ${path}`);
  return lines.join("\n");
}
