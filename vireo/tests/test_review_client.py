"""Review client behavior across sessions and interrupted requests."""

import tempfile
import unittest
from unittest.mock import patch

from vireo.review_client import BASE, EXTRA, FIELDS, HISTORY, PAUSED, Client, Deferred, Refused, Review


class Catalog(Client):
    def __init__(self, count=1):
        self.catalog = "/example/catalog"
        self.workspace = self.active_id = 1
        self.expired, self.unsupported, self.terminal = set(), set(), {}
        self.requests, self.paused = [], False
        self.failure = self.write_error = None
        self.rows = {
            i: dict.fromkeys(BASE + EXTRA)
            | dict(
                id=i,
                file_size=42,
                file_mtime=1,
                file_hash=str(i),
                path=f"/a/{i}",
                folder_id=3,
                filename=str(i),
                flag="none",
                rating=0,
                disk_status="unchecked",
                species_assignments=[],
                subject=dict(primary_detection_id=None, selection="automatic", choice_unavailable=False, revision=None),
            )
            for i in range(1, count + 1)
        }

    def request(self, path, body=None):
        self.requests.append(path)
        if self.paused and path != "/api/catalog?include_folders=0":
            raise Deferred(PAUSED)
        if path.startswith("/api/catalog"):
            return {"id": self.active_id}
        if path.endswith("/photo-ids"):
            return {"photo_ids": list(self.rows)}
        if path == "/api/v1/review/photos":
            if self.failure:
                raise self.failure
            return dict(
                workspace_id=1,
                guards={"version": 1, **FIELDS},
                unavailable=[],
                photos=[dict(self.rows[i]) for i in body["photo_ids"]],
            )
        if path == "/api/v1/photos/1":
            return self.rows[1]
        if path == "/api/jobs/missing":
            raise Refused(404, "missing")
        if path == "/api/jobs/import":
            return dict(
                id="import",
                workspace_id=1,
                status="completed",
                result=dict(photo_ids=list(self.rows), collection_id=2, nested={"failed": 3}),
            )
        if path.endswith("/flag"):
            if self.write_error:
                raise self.write_error
            assert body["observed_review"]["photos"]["1"]["flag"] == "none"
            self.rows[1].update(flag=body["flag"], flag_note={k: body[k] for k in ("source", "reason")})
            raise TimeoutError("Lost reply")
        raise AssertionError(path)


class ReviewTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.folder = temp.name
        self.addCleanup(temp.cleanup)

    def run_for(self, api):
        return Review(api, self.folder, "import", 2, api.rows)

    def test_separate_new_metadata_from_conflicts_across_sessions(self):
        api = Catalog(6)
        for row in api.rows.values():
            row["location_state"] = dict(gps_review=None, links=[])
        api.rows[3]["species_assignments"] = [{"id": 5}]
        run = self.run_for(api)
        run.start()
        for row in api.rows.values():
            row.update(location="Lagoon", location_state=dict(gps_review=None, links=[{"keyword_id": 8}]),
                       species_assignments=[{"id": 10}])
        run.record("flag", [1, 2], "checked crops", "verified", after=api.rows)
        run.record("species", [4], "checked ID", "verified", after=api.rows)
        api.rows[2]["species_assignments"] = [{"id": 11}]
        api.rows[4]["species_assignments"] = []
        api.rows[5]["location_state"]["gps_review"] = {"latitude": 1}
        report = self.run_for(api).reconcile()
        self.assertEqual(report["reviewed"], 1)
        self.assertEqual(set(report["conflicts"]), {2, 3, 4, 5})
        self.assertEqual(report["changed"][2], ["species_assignments"])
        self.assertEqual(report["unverified_metadata_additions"][1], ["location", "location_state", "species_assignments"])
        self.assertIn(6, report["remaining"])
        api.rows[1]["species_assignments"] = []
        self.assertEqual(self.run_for(api).reconcile()["changed"][1], ["species_assignments"])

    def test_first_location_status_is_an_addition_but_gps_status_conflicts(self):
        api = Catalog(2)
        for row in api.rows.values():
            row.update(location_status="none", location_state=dict(gps_review=None, links=[]))
        run = self.run_for(api)
        run.start()
        for row in api.rows.values():
            row.update(location="Lagoon", location_state=dict(gps_review=None, links=[{"keyword_id": 8}]))
        api.rows[1]["location_status"] = "assigned"
        api.rows[2]["location_status"] = "reviewed_gps"
        run.record("flag", [1, 2], "checked crops", "verified", after=api.rows)
        report = self.run_for(api).reconcile()
        self.assertEqual(report["reviewed"], 1)
        self.assertEqual(set(report["conflicts"]), {2})
        self.assertEqual(report["changed"][2], ["location_status"])
        self.assertEqual(
            report["unverified_metadata_additions"][1], ["location", "location_state", "location_status"]
        )

    def test_whole_card_and_verified_move(self):
        api = Catalog(2257)
        run = self.run_for(api)
        self.assertEqual(run.start()["checked"], 2257)
        api.rows[1].update(path="/b/1", folder_id=8)
        api.rows[2].update(path="/b/2", folder_id=8, file_hash=None)
        report = self.run_for(api).reconcile([(1, "/a/1", "/b/1"), (2, "/a/2", "/b/2")])
        self.assertEqual(report["transferred"], [1])
        self.assertEqual(list(report["changed"]), [2])
        self.assertEqual(api.requests.count("/api/v1/review/photos"), 24)
        self.assertEqual(report["reviewed"], 0)

    def test_legacy_probe_once_and_no_downgrade_on_other_errors(self):
        for status in (401, 403, 409, 500):
            api = Catalog()
            api.failure = Refused(status, "refused")
            with self.assertRaises(Refused):
                api.photos([1])
            self.assertFalse(api.unsupported)
        api = Catalog()
        api.failure = Refused(405, "unknown")
        api.photos([1])
        api.photos([1])
        self.assertEqual(api.requests.count("/api/v1/review/photos"), 1)
        self.assertEqual(api.unsupported, {"photos"})

    def test_expiry_and_identity_bound_receipt(self):
        api = Catalog()
        run = self.run_for(api)
        run.start()
        run.job("import")
        for _ in range(2):
            with self.assertRaisesRegex(Deferred, HISTORY):
                self.run_for(api).job("missing")
        self.assertEqual(api.requests.count("/api/jobs/missing"), 1)
        resumed = self.run_for(Catalog()).job("import")
        self.assertTrue(resumed["historical"])
        self.assertEqual(resumed["result"]["nested"]["failed"], 3)
        api.rows[1]["file_hash"] = None
        with self.assertRaisesRegex(Deferred, HISTORY):
            self.run_for(api).job("import")

    def test_busy_recheck_then_lost_acknowledgment(self):
        api = Catalog()
        run = self.run_for(api)
        run.start()
        before, _, _ = api.photos([1], ["subject"])
        args = ("flag", before, {"flag": "flagged", "reason": "sharp", "source": "tester"}, "crop")
        api.write_error = Refused(409, "workspace_busy")
        with self.assertRaises(Refused):
            run.save(*args)
        run = self.run_for(api)
        self.assertIn(("flag", 1), run.pending)
        api.write_error = None
        with patch("vireo.review_client.time.time", return_value=run.pending["flag", 1]["retry_after"] + 1):
            run.save(*args, retry=True)
        self.assertEqual(self.run_for(api).reconcile()["reviewed"], 1)
        self.assertEqual(api.requests.count("/api/v1/photos/1/flag"), 2)

    def test_workspace_wait_only_uses_short_read(self):
        api = Catalog()
        api.active_id = 2
        with self.assertRaisesRegex(Deferred, PAUSED):
            api.active()
        api.active_id = 1
        api.active()
        self.assertEqual(api.requests, ["/api/catalog?include_folders=0"] * 2)

    def test_reconcile_resumes_after_workspace_changed(self):
        api = Catalog()
        run = self.run_for(api)
        run.start()
        # State after a request received workspace_changed.
        api.paused, api.active_id = True, 2
        with self.assertRaisesRegex(Deferred, PAUSED):
            run.reconcile()
        self.assertTrue(api.paused)
        api.active_id = 1
        self.assertEqual(run.reconcile()["checked"], 1)
        self.assertFalse(api.paused)


def test_cli_and_python_share_one_review_against_running_app(app_and_db, tmp_path):
    """Exercise the public module entry point, actual guards and journal replay."""
    import json
    import subprocess
    import sys
    import threading
    from pathlib import Path

    from testing.waits import synchronization_timeout
    from werkzeug.serving import make_server

    app, db = app_and_db
    selected = sorted(p["id"] for p in db.photos.list_page())[:2]
    collection = db.collections.add_import("Batch", selected)
    db.commit()
    workspace = db.catalog_key
    selection = tmp_path / "ids.json"
    selection.write_text(json.dumps(selected), encoding="utf-8")
    runtime = tmp_path / "runtime.json"

    def cli(action, key_option="--catalog-key"):
        result = subprocess.run(
            [
                sys.executable,
                "-m",
                "vireo.review_client",
                action,
                "--run",
                str(tmp_path),
                "--runtime",
                str(runtime),
                key_option,
                str(workspace),
                "--collection",
                str(collection),
                "--import-id",
                "import",
                "--ids",
                str(selection),
            ],
            cwd=Path(__file__).resolve().parents[2],
            capture_output=True,
            text=True,
            check=True,
            timeout=synchronization_timeout(30),
        )
        return json.loads(result.stdout)

    with make_server("127.0.0.1", 0, app) as http:
        runtime.write_text(
            json.dumps({"port": http.server_port, "token": "test-token-123", "db_path": str(db._db_path)}),
            encoding="utf-8",
        )
        thread = threading.Thread(target=http.serve_forever, daemon=True)
        thread.start()
        try:
            assert cli("start")["checked"] == len(selected)
            api = Client(workspace, runtime)
            run = Review(api, tmp_path, "import", collection, selected)
            before, _, _ = api.photos(selected)
            # The location routes store the stripped name; verification must accept it.
            after = run.save("location", before, {"name": " Lac Été \n"}, "field notes")
            assert all(after[pid]["location"]["name"] == "Lac Été" for pid in selected)
            assert run.pending == {}
            before, _, _ = api.photos(selected, include=["subject"])
            decision = {"flag": "flagged", "source": "reviewer", "reason": "sharp eye"}
            run.save("flag", before, decision, "focus crops")
            report = cli("reconcile", "--workspace")
            assert report["reviewed"] == len(selected)
            assert report["conflicts"] == {}
            assert all(db.photos.get(pid)["flag"] == "flagged" for pid in selected)
        finally:
            http.shutdown()
            thread.join(timeout=synchronization_timeout(10))
