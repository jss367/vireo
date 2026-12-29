"""Exercise host orchestration without Linux, network access or a real home."""

import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import qa
import report
import sandbox


class ControllerTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.runs = self.root / "runs"
        self.runs.mkdir()
        for module in (qa, report):
            self.enterContext(patch.object(module, "STORE", self.root))

    def test_public_sandbox_has_no_private_data_or_shared_network(self):
        src = self.root / "source"
        cmd = sandbox.command(src, self.runs, ["/qa/explore.py"])
        self.assertIn("--unshare-all", cmd)
        self.assertIn("--clearenv", cmd)
        self.assertNotIn("/fixtures", cmd)
        self.assertNotIn("/models", cmd)
        self.assertNotIn(str(Path.home()), cmd)
        private = sandbox.command(src, self.runs, ["/qa/quality.py"], private=True)
        self.assertEqual(private[private.index("/fixtures") - 2], "--ro-bind")

    def test_all_batches_reference_existing_tests(self):
        root = Path(__file__).resolve().parents[2]
        for manifest in ("smoke.txt", "journeys.txt", "storage.txt"):
            for node in Path(__file__).with_name(manifest).read_text().splitlines():
                name, _, function = node.partition("::")
                source = (root / name).read_text()
                if function:
                    self.assertIn("def " + function + "(", source)

    def test_viewer_performance_saves_browser_metrics_and_reports_changes(self):
        name, args, env = next(job for job in qa.jobs("performance", 0) if job[0] == "viewer")
        self.assertIn("tests/e2e/test_library_viewer_performance.py", args)
        self.assertIn("-s", args)
        rows = []
        for run, median, p95 in [("before", 30, 50), ("after", 25, 60)]:
            rows.append({"run": run})
            metrics = dict(browser="chromium", switches=30, median_ms=median, p95_ms=p95)

            def browser_check(*args, stdout, result=metrics, **kwargs):
                stdout.write("Server started\n" + json.dumps(result) + "\n.\n1 passed\n")
                return qa.subprocess.CompletedProcess(args, 0)

            folder = self.runs / run / name
            with patch.object(qa.subprocess, "run", browser_check):
                self.assertEqual(qa.check(self.root, folder, name, args, env), [])
            self.assertEqual(json.loads((folder / "metrics.json").read_text()), metrics)
        summary = report.trends(rows)
        self.assertEqual(len(summary), 1)
        self.assertIn("median 25 (-5) ms", summary[0])
        self.assertIn("95th percentile 60 (+10) ms", summary[0])

    def test_retry_uses_fresh_source_and_identical_seed(self):
        name, args, env = next(qa.jobs("stress", 510))
        with patch.object(qa, "materialize") as extract, patch.object(qa, "check", side_effect=[["test_a"], []]) as check:
            result = qa.run_job("abc", self.runs, name, args, env)
        self.assertEqual(result["state"], "flaky")
        self.assertNotEqual(*[call.args[1] for call in extract.call_args_list])
        self.assertEqual([call.args[-1]["VIREO_QA_SEED"] for call in check.call_args_list], [510, 510])

    def test_smoke_checks_each_head_once_but_explicit_replay_does_not_change_latest(self):
        with patch.object(qa, "update", return_value="a" * 40), patch.object(qa, "git", return_value="b" * 40), \
             patch.object(qa, "run_job", return_value={"state": "passed"}) as check, \
             patch.object(qa.shutil, "disk_usage") as space, patch("builtins.print"):
            space.return_value.free = 64 * 1024**3
            self.assertEqual(qa.execute("smoke"), 0)
            self.assertEqual(qa.execute("smoke"), 0)
            self.assertEqual(check.call_count, 1)
            self.assertEqual(qa.execute("smoke", "b" * 40), 0)
        self.assertEqual(json.loads((self.root / "smoke.json").read_text())["commit"], "a" * 40)
        self.assertEqual(len(list(report.results())), 1)

    def test_report_distinguishes_an_unconfirmed_observation_from_a_failure(self):
        folder = self.runs / "exploration"
        folder.mkdir()
        (folder / "review.txt").write_text("FINDING The grid lost focus.")
        entry = dict(mode="explore", run=folder.name, state="review", started=50,
                     checks=[dict(name="explorer", state="review", goal="Crop", independent_run="passed")])
        summary = "\n".join(report.summarize([entry], 100))
        self.assertIn("The grid lost focus.", summary)
        self.assertIn("Independent attempt · passed", summary)
        self.assertNotIn("failed", summary)

    def test_daily_report_groups_seeds_and_uses_only_public_logs(self):
        rows = []
        for seed in (33, 51):
            run = str(seed)
            folder = self.runs / run
            checks = []
            for name in ("navigation", "mixed-trip"):
                (folder / name).mkdir(parents=True)
                (folder / name / "run.log").write_text("private data" if name == "mixed-trip" else "public evidence")
                failure = f"test_{name}[chromium-{seed}]" if name == "navigation" else "private data"
                checks.append(dict(name=name, state="failed", attempts=[[failure]]))
            rows.append(dict(mode="stress", run=run, checks=checks, state="failed", started=seed))
        with patch.object(report, "propose") as propose:
            report.triage(rows, 100)
        propose.assert_called_once()
        self.assertNotIn("private data", propose.call_args.args[1])
        self.assertIn("public evidence", propose.call_args.args[1])
        summary = "\n".join(report.summarize(rows, 100))
        self.assertEqual(summary.count("test_navigation"), 1)
        self.assertNotIn("private data", summary)


if __name__ == "__main__":
    unittest.main()
