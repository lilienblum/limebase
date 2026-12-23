import io
import os
import unittest
from contextlib import redirect_stdout
from unittest.mock import patch

import report


def measurement(slug, value, baseline):
    boundaries = [{"boundary": {"baseline": baseline}}] if baseline else []
    return {"measure": {"slug": slug}, "metrics": [{"value": value, "boundaries": boundaries}]}


class ReportTest(unittest.TestCase):
    def setUp(self):
        benchmark = {"name": "Limebase read (64 clients)"}
        measures = [measurement("p95-ms", 12, 10), measurement("rows-per-second", 900, 1000)]
        self.data = {
            "project": {"slug": "limebase"},
            "uuid": "example",
            "results": [[{"benchmark": benchmark, "measures": measures}]],
            "alerts": [],
        }
        self.alert = {
            "benchmark": benchmark,
            "threshold": {"measure": {"slug": "p95-ms"}},
            "value": 12,
            "boundary": {"baseline": 10, "upper_limit": 11},
        }

    def publish(self, comment="", head="abc"):
        with (
            patch.dict(os.environ, GITHUB_STEP_SUMMARY=os.devnull),
            patch.object(report, "api", side_effect=[None, comment, head, None]) as api,
            redirect_stdout(io.StringIO()) as log,
        ):
            report.publish(self.data, 42, "abc")
        return api.call_args_list, log.getvalue()

    def test_alert_is_advisory_and_updates_comment(self):
        self.data["alerts"].append(self.alert)
        calls, log = self.publish(comment="123")
        self.assertIn("::warning::", log)
        self.assertEqual(calls[0].kwargs["conclusion"], "neutral")
        body = calls[0].kwargs["output"]["summary"]
        self.assertIn("limit 11.00 ms", body)
        self.assertIn("| 900 | -10.0% | 12.00 | +20.0% |", body)
        self.assertEqual(calls[-1].args, ("issues/comments/123",))
        self.assertEqual(calls[-1].kwargs, {"method": "PATCH", "body": body})

    def test_clean_run_still_posts_results_without_baseline(self):
        self.data["results"][0][0]["measures"][0] = measurement("p95-ms", 12, None)
        calls, log = self.publish()
        self.assertEqual(log, "")
        self.assertEqual(calls[0].kwargs["conclusion"], "success")
        self.assertEqual(calls[-1].args, ("issues/42/comments",))
        self.assertEqual(calls[-1].kwargs["method"], "POST")
        self.assertIn("| 12.00 | — |", calls[-1].kwargs["body"])

    def test_old_commit_cannot_replace_current_comment(self):
        calls, _ = self.publish(comment="123", head="new")
        writes = [call.args[0] for call in calls if "method" in call.kwargs]
        self.assertEqual(writes, ["check-runs"])
