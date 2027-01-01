"""Bounded, read-only troubleshooting snapshots."""

from services import troubleshooting


def test_snapshot_expires_and_does_not_cross_app_instances(monkeypatch):
    now = 0
    monkeypatch.setattr(troubleshooting.time, "monotonic", lambda: now)
    cases = troubleshooting.TroubleshootingCases()
    key = cases.add({"summary": "test"})
    assert troubleshooting.TroubleshootingCases().get(key) is None
    assert cases.get(key) == {"summary": "test"}
    now = 1800
    assert cases.get(key) is None
    for _ in range(65):
        cases.add({})
    assert len(cases._cases) == 64


def test_only_known_fields_and_labels_reach_a_case():
    private = "secret-location"
    job = {"type": private, "status": "completed", "coverage_incomplete": True,
           "steps": [{"id": private, "status": private, "error": private, "label": private}],
           "result": {"copied": private, "failed": 2, "errors": [private, {"file": private}]}}
    snapshot = troubleshooting.describe_job(job, "1", "Linux")
    assert private not in str(snapshot)
    assert "completed with gaps" in snapshot["summary"]
    assert snapshot["job_logs"] == ["other (unknown) — unclassified"]
    job["type"] = "import"
    snapshot = troubleshooting.describe_job(job, "1", "Linux")
    assert snapshot["context"]["import_counts"] == {"failed": 2}
    assert private not in str(snapshot)


def test_long_plans_keep_the_failed_step_even_before_many_pending_steps():
    steps = [{"id": "copy", "status": "completed"}] * 60
    steps.append({"id": "verify", "status": "failed", "error": "checksum mismatch"})
    steps.extend([{"id": "move", "status": "pending"}] * 70)
    log = troubleshooting.describe_job({"status": "failed", "tree": steps}, "1", "Linux")["job_logs"]
    assert "verify (failed) — verification" in log
    assert log[0] == "Earlier steps omitted" and log[-1] == "Later steps omitted"
    assert len(log) == 42
