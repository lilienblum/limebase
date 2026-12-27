import assert from "node:assert/strict";
import { test } from "bun:test";
import {
  bencherMetrics,
  publish,
  render,
  selectBuild,
  validateReport,
  type Report,
} from "../bench/bencher";

const commentEvent = {
  issue: { number: 42, pull_request: {} },
  comment: { body: "/bench", user: { login: "maintainer" } },
};
const currentPull = {
  number: 42,
  state: "open",
  head: { sha: "abc", ref: "feature", repo: { id: 5 } },
  base: { sha: "def", ref: "master" },
};
const currentBuild = {
  id: 123,
  run_attempt: 1,
  path: ".github/workflows/benchmarks.yml",
  event: "pull_request",
  status: "completed",
  conclusion: "success",
  head_sha: "abc",
  head_branch: "feature",
  head_repository: { id: 5 },
  pull_requests: [] as (typeof currentPull)[],
};
const publishedCheck = {
  name: "Bencher Report (Limebase)",
  app: { slug: "github-actions" },
  status: "completed",
  conclusion: "neutral",
  external_id: "pr-42",
};

function commentApi({
  permission = "write",
  pull = currentPull,
  runs = [currentBuild],
  checks = [] as (typeof publishedCheck)[],
} = {}) {
  const calls: string[] = [];
  const responses: Record<string, object> = {
    "collaborators/maintainer/permission": { permission },
    "pulls/42": pull,
    "commits/abc/check-runs?check_name=Bencher%20Report%20(Limebase)&filter=all&per_page=100":
      { check_runs: checks },
    "actions/workflows/benchmarks.yml/runs?event=pull_request&head_sha=abc&status=success&per_page=100":
      { workflow_runs: runs },
  };
  function api(path: string) {
    calls.push(path);
    assert(Object.hasOwn(responses, path), `Unexpected request: ${path}`);
    return Buffer.from(JSON.stringify(responses[path]));
  }
  return { api, calls };
}

test("only pushes and manual builds on master run automatically", () => {
  const automatic = (workflow_run: typeof currentBuild) =>
    selectBuild({ workflow_run });
  for (const event of ["push", "workflow_dispatch"]) {
    const run = { ...currentBuild, event, head_branch: "master" };
    assert.deepEqual(automatic(run), { run, branch: "master", base: "" });
    assert("reason" in automatic({ ...currentBuild, event }));
  }
  assert("reason" in automatic({ ...currentBuild, head_branch: "master" }));
});

test("only an authorized exact PR comment selects a build", () => {
  const { api, calls } = commentApi();
  for (const body of ["/bench now", "/BENCH", "looks good"]) {
    const value = selectBuild(
      { ...commentEvent, comment: { ...commentEvent.comment, body } },
      api,
    );
    assert("reason" in value);
  }
  assert(
    "reason" in selectBuild({ ...commentEvent, issue: { number: 42 } }, api),
  );
  assert.equal(calls.length, 0);
  const reader = commentApi({ permission: "read" });
  assert("reason" in selectBuild(commentEvent, reader.api));
  assert.deepEqual(reader.calls, ["collaborators/maintainer/permission"]);
  assert.deepEqual(selectBuild(commentEvent, api), {
    run: currentBuild,
    branch: "pr-42",
    base: "def",
  });
});

test("comment uses only a successful matching current PR artifact", () => {
  const otherBase = { ...currentPull, base: { ref: "release", sha: "old" } };
  for (const changed of [
    { event: "workflow_dispatch" },
    { path: ".github/workflows/other.yml" },
    { conclusion: "failure" },
    { status: "in_progress" },
    { head_sha: "old" },
    { head_branch: "other" },
    { head_repository: { id: 6 } },
    { pull_requests: [{ ...currentPull, number: 7 }] },
    { pull_requests: [otherBase] },
  ]) {
    const { api } = commentApi({ runs: [{ ...currentBuild, ...changed }] });
    assert("reason" in selectBuild(commentEvent, api));
  }
  assert("reason" in selectBuild(commentEvent, commentApi({ runs: [] }).api));
  // GitHub's nested PR snapshot may predate the run's authoritative head SHA.
  const linked = {
    ...currentBuild,
    pull_requests: [
      {
        ...currentPull,
        head: { ...currentPull.head, sha: "older" },
        base: { ...currentPull.base, sha: "built-base" },
      },
    ],
  };
  const runs = [{ ...currentBuild, pull_requests: [otherBase] }, linked];
  assert.deepEqual(selectBuild(commentEvent, commentApi({ runs }).api), {
    run: linked,
    branch: "pr-42",
    base: "built-base",
  });
  const closed = commentApi({ pull: { ...currentPull, state: "closed" } });
  assert("reason" in selectBuild(commentEvent, closed.api));
});

test("a completed report on the same PR head deduplicates comments", () => {
  for (const conclusion of ["success", "neutral"]) {
    const { api, calls } = commentApi({
      checks: [{ ...publishedCheck, conclusion }],
    });
    assert("reason" in selectBuild(commentEvent, api));
    assert.equal(calls.length, 3);
  }
  for (const changed of [
    { external_id: "pr-99" },
    { conclusion: "failure" },
    { status: "in_progress" },
    { app: { slug: "other" } },
  ]) {
    const { api } = commentApi({ checks: [{ ...publishedCheck, ...changed }] });
    assert("run" in selectBuild(commentEvent, api));
  }
});

test("only the expected numeric OLTP measures reach Bencher", () => {
  const names = [
    "read (64 clients)",
    "replica_read (64 clients)",
    "cursor_read (8 clients)",
    "write (2 clients)",
    "write (4 clients)",
    "write (8 clients)",
    "sparse_cold_0ms (8 clients)",
    "sparse_cold_10ms (8 clients)",
    "sparse_reopen_0ms (8 clients)",
    "sparse_reopen_10ms (8 clients)",
  ];
  const metrics = Object.fromEntries(
    names.map((name) => [`Limebase ${name}`, { rate: 900, p95: 12 }]),
  );
  const report: Report = {
    uuid: "example",
    project: { slug: "limebase" },
    alerts: [],
    results: [
      Object.keys(metrics).map((name) => ({
        benchmark: { name },
        measures: [
          measurement("p95-ms", 12, null),
          measurement("rows-per-second", 900, null),
        ],
      })),
    ],
  };
  validateReport(report);
  const first = report.results[0][0];
  first.measures[0].metrics[0].value = 0;
  assert.throws(() => validateReport(report));
  first.measures[0].metrics[0].value = 12;
  first.benchmark.name = "foreign";
  assert.throws(() => validateReport(report));
  const read = "Limebase read (64 clients)";
  assert.deepEqual(bencherMetrics(metrics)[read], [
    {
      measures: {
        "rows-per-second": { median: 900 },
        "p95-ms": { median: 12 },
      },
    },
  ]);
  for (const rate of [0, -1, 1e12, Infinity, "123", true]) {
    const invalid = { ...metrics, [read]: { rate, p95: 12 } };
    assert.throws(() => bencherMetrics(invalid));
  }
  assert.throws(() =>
    bencherMetrics({ ...metrics, [read]: { ...metrics[read], other: 1 } }),
  );
  assert.throws(() => bencherMetrics({ ...metrics, other: metrics[read] }));
  delete metrics[read];
  assert.throws(() => bencherMetrics(metrics));
});

const benchmark = { name: "Limebase read (64 clients)" };
function measurement(slug: string, value: number, baseline: number | null) {
  const boundaries = baseline ? [{ boundary: { baseline } }] : [];
  return { measure: { slug }, metrics: [{ value, boundaries }] };
}

function reportWithAlerts(alerts: Report["alerts"]): Report {
  const measures = [
    measurement("p95-ms", 12, alerts.length ? 10 : null),
    measurement("rows-per-second", 900, 1000),
  ];
  return {
    uuid: "example",
    project: { slug: "limebase" },
    results: [[{ benchmark, measures }]],
    alerts,
  };
}

function simulate(alerts: Report["alerts"], comment = "", head = "abc") {
  const report = reportWithAlerts(alerts);
  const writes: { path: string; args: string[]; data: object }[] = [];
  const output = publish(report, "pr-42", "abc", (path, args = [], data) => {
    if (data) writes.push({ path, args, data });
    return Buffer.from(path === "pulls/42" ? head : comment);
  });
  return { writes, output };
}

test("master keeps a 6.64% alert in the table without warning or accessing PR comments", () => {
  const benchmark = { name: "Limebase sparse_cold_10ms (8 clients)" };
  const measures = [
    measurement("rows-per-second", 397.86, 426.15),
    measurement("p95-ms", 34.42, 34.13),
  ];
  const report = {
    uuid: "example",
    project: { slug: "limebase" },
    results: [[{ benchmark, measures }]],
    alerts: [
      {
        benchmark,
        threshold: { measure: { slug: "rows-per-second" } },
        value: 397.86,
        boundary: { baseline: 426.15, lower_limit: 405.66, upper_limit: null },
      },
    ],
  };
  const calls: string[] = [];
  const output = publish(report, "master", "abc", (path, args, data) => {
    calls.push(path);
    assert.deepEqual(args, ["--method", "POST"]);
    assert.partialDeepStrictEqual(data, {
      head_sha: "abc",
      conclusion: "success",
    });
    return Buffer.alloc(0);
  });
  assert.deepEqual(calls, ["check-runs"]);
  assert.match(output.summary, /sparse_cold_10ms/);
  assert.match(output.summary, /-6\.6%/);
  assert.equal(output.warningCount, 0);
  assert.equal(output.title, "No performance warnings");
  assert.doesNotMatch(output.summary, /throughput fell/);
});

test("warnings require a Bencher alert and at least 20% regression before rounding", () => {
  function warnings(rate: number, p95: number, flagged = true) {
    const measures = [
      measurement("rows-per-second", rate, 100),
      measurement("p95-ms", p95, 100),
    ];
    const alerts = measures.map(({ measure, metrics }) => ({
      benchmark,
      threshold: { measure },
      value: metrics[0].value,
      boundary: { baseline: 100, lower_limit: 90, upper_limit: 110 },
    }));
    return render(
      {
        uuid: "example",
        project: { slug: "limebase" },
        results: [[{ benchmark, measures }]],
        alerts: flagged ? alerts : [],
      },
      "abc",
    ).warningCount;
  }
  assert.equal(warnings(80.001, 119.999), 0);
  assert.equal(warnings(80, 120), 2);
  assert.equal(warnings(70, 130, false), 0);
  assert.equal(warnings(130, 70), 0);
});

test("only qualifying warnings appear in the neutral check and PR comment", () => {
  const { writes, output } = simulate(
    [
      {
        benchmark,
        threshold: { measure: { slug: "rows-per-second" } },
        value: 900,
        boundary: { baseline: 1000, lower_limit: 950, upper_limit: null },
      },
      {
        benchmark,
        threshold: { measure: { slug: "p95-ms" } },
        value: 12,
        boundary: { baseline: 10, upper_limit: 11, lower_limit: null },
      },
    ],
    "123",
  );
  assert.equal(output.warningCount, 1);
  assert.equal(output.title, "⚠️ 1 performance warning");
  assert.doesNotMatch(output.summary, /throughput fell/);
  assert.match(output.summary, /limit 11.00 ms/);
  assert(output.summary.includes("| 900 | -10.0% | 12.00 | +20.0% |"));
  assert.deepEqual(writes[1].data, {
    name: "Bencher Report (Limebase)",
    external_id: "pr-42",
    head_sha: "abc",
    status: "completed",
    conclusion: "neutral",
    output: { title: output.title, summary: output.summary },
  });
  assert.deepEqual(writes[0], {
    path: "issues/comments/123",
    args: ["--method", "PATCH"],
    data: { body: output.summary },
  });
});

test("a clean run posts results even without a baseline", () => {
  const { writes, output } = simulate([]);
  assert.equal(
    (writes[1].data as { conclusion: string }).conclusion,
    "success",
  );
  assert(output.summary.includes("| 12.00 | — |"));
  assert.deepEqual(writes[0], {
    path: "issues/42/comments",
    args: ["--method", "POST"],
    data: { body: output.summary },
  });
});

test("a superseded commit only receives its own check", () => {
  const { writes } = simulate([], "123", "new");
  assert.deepEqual(
    writes.map((w) => w.path),
    ["check-runs"],
  );
});

test("a failed PR comment leaves the revision eligible for another /bench", () => {
  const report = reportWithAlerts([]);
  const writes: string[] = [];
  assert.throws(
    () =>
      publish(report, "pr-42", "abc", (path, args, data) => {
        if (data) writes.push(path);
        if (path === "issues/comments/123") throw new Error("PATCH failed");
        return Buffer.from(path === "pulls/42" ? "abc" : "123");
      }),
    /PATCH failed/,
  );
  assert.deepEqual(writes, ["issues/comments/123"]);
});
