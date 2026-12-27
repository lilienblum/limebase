import { execFileSync } from "node:child_process";
import { appendFileSync, mkdirSync, writeFileSync } from "node:fs";
import { delta } from "./results";

const marker = "<!-- limebase-oltp -->";
const checkName = "Bencher Report (Limebase)";

const maxBuildBytes = 128 * 1024 * 1024;

function api(
  path: string,
  args: string[] = [],
  data?: object,
  maxBuffer = 1024 * 1024,
) {
  return execFileSync(
    "gh",
    [
      "api",
      `repos/${Bun.env.GITHUB_REPOSITORY}/${path}`,
      ...args,
      ...(data ? ["--input", "-", "--silent"] : []),
    ],
    {
      input: JSON.stringify(data),
      maxBuffer,
    },
  );
}

type Pull = {
  number: number;
  head: { sha: string; ref: string; repo: { id: number } | null };
  base: { sha: string; ref: string };
};

type Run = {
  id: number;
  run_attempt: number;
  event: string;
  head_sha: string;
  head_branch: string;
  head_repository: { id: number };
  pull_requests: Pull[];
};

export function revision(run: Run, github = api) {
  if (run.event === "push" || run.event === "workflow_dispatch")
    return run.head_branch === "master"
      ? { branch: "master", base: "" }
      : undefined;
  if (run.event !== "pull_request") throw new Error("Unexpected event");

  // Fork runs can omit pull_requests. Only trust an exact match from GitHub.
  const pulls: Pull[] = run.pull_requests.length
    ? run.pull_requests
    : JSON.parse(github(`commits/${run.head_sha}/pulls`).toString());
  const matches = pulls.filter(
    ({ head }) =>
      head.sha === run.head_sha &&
      head.ref === run.head_branch &&
      head.repo?.id === run.head_repository.id,
  );
  if (matches.length !== 1) return;
  const { number, base } = matches[0];
  return {
    branch: `pr-${number}`,
    base: base.ref === "master" ? base.sha : "",
  };
}

const workloads = [
  "read (64 clients)",
  "replica_read (64 clients)",
  "cursor_read (8 clients)",
  ...[2, 4, 8].map((n) => `write (${n} clients)`),
  ...["cold", "reopen"].flatMap((phase) =>
    [0, 10].map((ms) => `sparse_${phase}_${ms}ms (8 clients)`),
  ),
].map((name) => `Limebase ${name}`);

function valid(value: unknown): value is number {
  return typeof value === "number" && value > 0 && value < 1e12;
}

export function bencherMetrics(
  metrics: Record<string, Record<string, unknown>>,
) {
  if (Object.keys(metrics).length !== workloads.length)
    throw new Error("Unexpected benchmark set");
  return Object.fromEntries(
    workloads.map((name) => {
      const values = metrics[name];
      if (
        !values ||
        Object.keys(values).length !== 2 ||
        !valid(values.rate) ||
        !valid(values.p95)
      ) {
        throw new Error(`Invalid measurements for ${name}`);
      }
      const measures = {
        "rows-per-second": { median: values.rate },
        "p95-ms": { median: values.p95 },
      };
      return [name, [{ measures }]];
    }),
  );
}

type CommentEvent = {
  issue: { number: number; pull_request?: object };
  comment: { body: string; user: { login: string } };
};

type BuildRun = Run & { path: string; status: string; conclusion: string };
type CheckRun = {
  name: string;
  app?: { slug: string };
  status: string;
  conclusion: string;
  external_id?: string | null;
};

type CommentSelection =
  | { run: BuildRun; target: { branch: string; base: string } }
  | { reason: string };

export function commentRun(
  event: CommentEvent,
  github = api,
): CommentSelection {
  const { issue, comment } = event;
  if (!issue.pull_request || comment.body !== "/bench")
    return { reason: "Not a benchmark request." };

  // Check actual repository permissions; association alone can include readers.
  const { permission } = JSON.parse(
    github(
      `collaborators/${encodeURIComponent(comment.user.login)}/permission`,
    ).toString(),
  );
  if (!["admin", "maintain", "write"].includes(permission))
    return { reason: "Only maintainers can request a benchmark." };

  const pull: Pull & { state: string } = JSON.parse(
    github(`pulls/${issue.number}`).toString(),
  );
  if (pull.state !== "open" || pull.base.ref !== "master" || !pull.head.repo)
    return { reason: "Benchmarks require an open PR targeting master." };

  const branch = `pr-${pull.number}`;
  const sha = pull.head.sha;
  const { check_runs }: { check_runs: CheckRun[] } = JSON.parse(
    github(
      `commits/${sha}/check-runs?check_name=${encodeURIComponent(checkName)}&filter=all&per_page=100`,
    ).toString(),
  );
  if (
    check_runs.some(
      (check) =>
        check.name === checkName &&
        check.app?.slug === "github-actions" &&
        check.status === "completed" &&
        ["success", "neutral"].includes(check.conclusion) &&
        (!check.external_id || check.external_id === branch),
    )
  )
    return { reason: "This PR revision already has a benchmark report." };

  const { workflow_runs }: { workflow_runs: BuildRun[] } = JSON.parse(
    github(
      `actions/workflows/benchmarks.yml/runs?event=pull_request&head_sha=${sha}&status=success&per_page=100`,
    ).toString(),
  );
  const run = workflow_runs.find(
    (run) =>
      run.path === ".github/workflows/benchmarks.yml" &&
      run.event === "pull_request" &&
      run.status === "completed" &&
      run.conclusion === "success" &&
      run.head_sha === sha &&
      run.head_branch === pull.head.ref &&
      run.head_repository?.id === pull.head.repo!.id &&
      (!run.pull_requests.length ||
        run.pull_requests.some(({ number }) => number === pull.number)),
  );
  if (!run)
    return {
      reason:
        "No successful OLTP build for the current PR head. Wait for the build, then request /bench again.",
    };
  const builtPull = run.pull_requests.find(
    ({ number }) => number === pull.number,
  );
  return {
    run,
    target: {
      branch,
      base:
        builtPull?.base.ref === "master" ? builtPull.base.sha : pull.base.sha,
    },
  };
}

async function prepare() {
  const event = await Bun.file(Bun.env.GITHUB_EVENT_PATH!).json();
  let run: Run;
  let target: ReturnType<typeof revision>;
  if (Bun.env.GITHUB_EVENT_NAME === "issue_comment") {
    const selection = commentRun(event);
    if ("reason" in selection) {
      console.log(selection.reason);
      appendFileSync(Bun.env.GITHUB_STEP_SUMMARY!, selection.reason + "\n");
      return;
    }
    ({ run, target } = selection);
  } else {
    run = event.workflow_run;
    if (run.event !== "push" && run.event !== "workflow_dispatch")
      throw new Error("Automatic benchmark publication is master-only");
    target = revision(run);
  }
  if (!target) {
    console.log("No unique matching revision. Skipping publication.");
    return;
  }

  const name = `oltp-build-${run.run_attempt}`;
  const { artifacts } = JSON.parse(
    api(`actions/runs/${run.id}/artifacts?name=${name}`).toString(),
  );
  if (
    artifacts.length !== 1 ||
    artifacts[0].name !== name ||
    artifacts[0].expired ||
    artifacts[0].size_in_bytes > maxBuildBytes
  )
    throw new Error("Unexpected benchmark artifact");

  // The archive may come from a fork. Ignore its paths, permissions and links.
  // Only copy bounded bytes into the trusted Dockerfile's fixed COPY sources.
  mkdirSync("oltp");
  writeFileSync(
    "oltp.zip",
    api(
      `actions/artifacts/${artifacts[0].id}/zip`,
      [],
      undefined,
      maxBuildBytes,
    ),
  );
  for (const file of ["limebase", "replica_reads", "primary.js"]) {
    const bytes = execFileSync("unzip", ["-p", "oltp.zip", file], {
      maxBuffer: maxBuildBytes,
    });
    if (!bytes.length) throw new Error(`Empty benchmark input: ${file}`);
    writeFileSync(`oltp/${file}`, bytes);
  }
  appendFileSync(
    Bun.env.GITHUB_OUTPUT!,
    `branch=${target.branch}\nbase=${target.base}\nsha=${run.head_sha}\n`,
  );
}

type Benchmark = { name: string };
type Measure = { slug: string };
type Metric = {
  value: number;
  boundaries: { boundary: { baseline: number | null } }[];
};
export type Report = {
  uuid: string;
  project: { slug: string };
  alerts: {
    benchmark: Benchmark;
    threshold: { measure: Measure };
    value: number;
    boundary: {
      baseline: number;
      upper_limit: number | null;
      lower_limit: number | null;
    };
  }[];
  results: {
    benchmark: Benchmark;
    measures: { measure: Measure; metrics: Metric[] }[];
  }[][];
};

const rate = (n: number) => Math.round(n).toLocaleString("en-US");
const ms = (n: number) => n.toFixed(2);
const minimumRegression = 0.2;

export function render(report: Report, sha: string) {
  // Bencher already applied the statistical threshold. Compare unrounded
  // ratios so exactly 20% qualifies in either direction.
  const warnings = report.alerts.filter(({ threshold, value, boundary }) => {
    const ratio = value / boundary.baseline;
    switch (threshold.measure.slug) {
      case "rows-per-second":
        return ratio <= 1 - minimumRegression;
      case "p95-ms":
        return ratio >= 1 + minimumRegression;
      default:
        throw new Error(
          `Unexpected Bencher measure: ${threshold.measure.slug}`,
        );
    }
  });
  const count = warnings.length;
  const title = count
    ? `⚠️ ${count} performance warning${count === 1 ? "" : "s"}`
    : "No performance warnings";
  const lines = [
    marker,
    `### OLTP benchmarks · ${title}`,
    "",
    `Compared \`${sha.slice(0, 7)}\` with recent \`master\` medians. Higher rows/s and lower p95 latency are better.`,
    `GitHub warns when Bencher flags a throughput drop or p95 increase of at least ${minimumRegression * 100}%.`,
    "",
  ];
  for (const { benchmark, threshold, value, boundary } of warnings) {
    const percent = (100 * (value / boundary.baseline - 1)).toFixed(2);
    const change =
      threshold.measure.slug === "p95-ms"
        ? `p95 rose from ${ms(boundary.baseline)} to ${ms(value)} ms (limit ${ms(boundary.upper_limit!)} ms)`
        : `throughput fell from ${boundary.baseline.toFixed(2)} to ${value.toFixed(2)} rows/s (limit ${boundary.lower_limit!.toFixed(2)} rows/s)`;
    lines.push(
      `- **${benchmark.name.replace(/^Limebase /, "")}** (${percent}%) — ${change}.`,
    );
  }
  if (count)
    lines.push(
      "",
      "These warnings are advisory. For an unexpected slowdown, compare both revisions on the same machine with `mise run bench`.",
      "",
    );

  lines.push(
    "| Workload | Rows/s | vs master | p95 (ms) | vs master |",
    "| --- | ---: | ---: | ---: | ---: |",
  );
  const [results] = report.results;
  if (report.results.length !== 1 || !results.length)
    throw new Error("Expected one set of Bencher results");
  let missingBaseline = false;
  for (const { benchmark, measures } of results) {
    const cells = [benchmark.name.replace(/^Limebase /, "")];
    for (const slug of ["rows-per-second", "p95-ms"]) {
      const metric = measures.find((m) => m.measure.slug === slug)?.metrics[0];
      if (!metric) throw new Error(`Missing ${slug} for ${benchmark.name}`);
      const baseline = metric.boundaries[0]?.boundary.baseline;
      if (!baseline) missingBaseline = true;
      cells.push(
        slug === "p95-ms" ? ms(metric.value) : rate(metric.value),
        baseline ? delta(metric.value, baseline) : "—",
      );
    }
    lines.push(`| ${cells.join(" | ")} |`);
  }
  if (missingBaseline) lines.push("", "A dash means there is no baseline yet.");
  lines.push(
    "",
    `[Full Bencher report](https://bencher.dev/console/projects/${report.project.slug}/reports/${report.uuid})`,
  );
  return { title, summary: lines.join("\n"), warningCount: count };
}

// A fork controls the program that generated the remote report. Accept only
// the expected workloads and measurements before writing anything to GitHub.
export function validateReport(report: Report) {
  const [rows] = report.results;
  if (
    report.results.length !== 1 ||
    rows.length !== workloads.length ||
    report.alerts.some(
      ({ benchmark, value }) =>
        !workloads.includes(benchmark.name) || !valid(value),
    )
  ) {
    throw new Error("Unexpected benchmark report");
  }
  const metrics = Object.fromEntries(
    rows.map(({ benchmark, measures }) => {
      const median = (slug: string) =>
        measures.find((m) => m.measure.slug === slug)?.metrics[0]?.value;
      return [
        benchmark.name,
        { rate: median("rows-per-second"), p95: median("p95-ms") },
      ];
    }),
  );
  bencherMetrics(metrics);
}

export function publish(
  report: Report,
  branch: string,
  sha: string,
  github = api,
) {
  const pr = /^pr-(\d+)$/.exec(branch)?.[1];
  if (!pr && branch !== "master")
    throw new Error("Unexpected benchmark branch");
  const output = render(report, sha);
  github("check-runs", ["--method", "POST"], {
    name: checkName,
    external_id: branch,
    head_sha: sha,
    status: "completed",
    conclusion: output.warningCount ? "neutral" : "success",
    output: { title: output.title, summary: output.summary },
  });
  if (!pr) return output;

  const path = `issues/${pr}/comments`;
  const ids = github(path, [
    "--paginate",
    "--jq",
    `.[] | select(.user.login == "github-actions[bot]" and (.body | startswith("${marker}"))) | .id`,
  ])
    .toString()
    .trim();
  // A newer revision may have superseded this result.
  if (github(`pulls/${pr}`, ["--jq", ".head.sha"]).toString().trim() !== sha)
    return output;
  const id = ids.split("\n")[0];
  github(
    id ? `issues/comments/${id}` : path,
    ["--method", id ? "PATCH" : "POST"],
    { body: output.summary },
  );
  return output;
}

if (import.meta.main) {
  if (Bun.argv[2] === "prepare") await prepare();
  else if (Bun.argv[2] === "publish") {
    const report: Report = await Bun.file("report.json").json();
    validateReport(report);
    const branch = Bun.env.BRANCH!;
    const { title, summary, warningCount } = publish(
      report,
      branch,
      Bun.env.HEAD_SHA!,
    );
    appendFileSync(Bun.env.GITHUB_STEP_SUMMARY!, summary + "\n");
    if (warningCount)
      console.log(
        `::warning::${title} on ${branch}. See the benchmark report for details.`,
      );
  } else throw new Error("Expected prepare or publish");
}
