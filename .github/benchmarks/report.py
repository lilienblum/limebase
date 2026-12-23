"""Publish one advisory Bencher report per pull request."""

import json
import os
import subprocess
import sys

MARKER = "<!-- limebase-oltp -->"


def render(report, sha):
    alerts = report["alerts"]
    if alerts:
        title = f"⚠️ {len(alerts)} performance warning" + ("s" if len(alerts) != 1 else "")
    else:
        title = "No performance warnings"

    lines = [
        MARKER,
        f"### OLTP benchmarks · {title}",
        "",
        f"Compared `{sha[:7]}` with recent `master` medians. Higher rows/s and lower p95 latency are better.",
        "",
    ]
    for alert in alerts:
        name = alert["benchmark"]["name"].removeprefix("Limebase ")
        boundary = alert["boundary"]
        if alert["threshold"]["measure"]["slug"] == "p95-ms":
            change = (
                f"p95 rose from {boundary['baseline']:.2f} to {alert['value']:.2f} ms "
                f"(limit {boundary['upper_limit']:.2f} ms)"
            )
        else:
            change = (
                f"throughput fell from {boundary['baseline']:,.0f} to {alert['value']:,.0f} rows/s "
                f"(limit {boundary['lower_limit']:,.0f} rows/s)"
            )
        lines.append(f"- **{name}** — {change}.")
    if alerts:
        lines += [
            "",
            (
                "These warnings are advisory. If the tradeoff is expected, explain it in the PR. "
                "Otherwise, compare both revisions on the same machine with `mise run bench`. "
                "Hosted runners vary between runs."
            ),
            "",
        ]

    lines += [
        "| Workload | Rows/s | vs master | p95 (ms) | vs master |",
        "| --- | ---: | ---: | ---: | ---: |",
    ]
    (results,) = report["results"]
    if not results:
        raise ValueError("Bencher returned no benchmark results")
    missing_baseline = False
    for result in results:
        name = result["benchmark"]["name"].removeprefix("Limebase ")
        metrics = {m["measure"]["slug"]: m["metrics"][0] for m in result["measures"]}
        cells = [name]
        for slug, fmt in [("rows-per-second", ",.0f"), ("p95-ms", ".2f")]:
            metric = metrics[slug]
            value = metric["value"]
            bounds = metric["boundaries"]
            baseline = bounds[0]["boundary"]["baseline"] if bounds else None
            if not baseline:
                missing_baseline = True
            cells += [format(value, fmt), f"{value / baseline - 1:+.1%}" if baseline else "—"]
        lines.append("| " + " | ".join(cells) + " |")

    url = (
        f"https://bencher.dev/console/projects/{report['project']['slug']}/reports/{report['uuid']}"
    )
    if missing_baseline:
        lines += ["", "A dash means there is no baseline yet."]
    lines += ["", f"[Full Bencher report]({url})"]
    return title, "\n".join(lines)


def api(path, *args, method="GET", **data):
    cmd = [
        "gh",
        "api",
        f"repos/{os.environ['GITHUB_REPOSITORY']}/{path}",
        "--method",
        method,
        *args,
    ]
    if data:
        subprocess.run(
            [*cmd, "--input", "-", "--silent"], input=json.dumps(data), text=True, check=True
        )
    else:
        return subprocess.check_output(cmd, text=True).strip()


def publish(report, pr, sha):
    title, body = render(report, sha)
    with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as summary:
        print(body, file=summary)
    if report["alerts"]:
        print(f"::warning::{title} on PR #{pr}. See the benchmark report for details.")
    api(
        "check-runs",
        method="POST",
        name="Bencher Report (Limebase)",
        head_sha=sha,
        status="completed",
        conclusion="neutral" if report["alerts"] else "success",
        output={"title": title, "summary": body},
    )

    # Only edit this workflow's comment, even when other bots share the Actions identity.
    path = f"issues/{pr}/comments"
    ids = api(
        path,
        "--paginate",
        "--jq",
        f'.[] | select(.user.login == "github-actions[bot]" and (.body | startswith("{MARKER}"))) | .id',
    )
    if api(f"pulls/{pr}", "--jq", ".head.sha") != sha:
        return  # A newer revision has superseded these results.
    if ids:
        api(f"issues/comments/{ids.splitlines()[0]}", method="PATCH", body=body)
    else:
        api(path, method="POST", body=body)


if __name__ == "__main__":
    publish(
        json.load(sys.stdin), int(os.environ["BRANCH"].removeprefix("pr-")), os.environ["HEAD_SHA"]
    )
