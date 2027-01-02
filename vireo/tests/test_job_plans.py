"""External plans are display-only and yield to the actual job on submission."""

import json
from datetime import datetime, timedelta

from services import job_plans


def _plan():
    now = datetime.now()
    return {
        "version": 1, "source": "Photo workflow",
        "created_at": (now - timedelta(hours=1)).isoformat(),
        "expires_at": (now + timedelta(days=1)).isoformat(),
        "steps": [
            {"type": "publish-site", "title": "Website export", "after": "After processing",
             "match": {"destination": "/private/site"}},
            {"type": "representatives", "title": "Full review", "after": "After inspection",
             "match": {"species": None, "photos": None}},
        ],
    }


def test_jobs_only_exposes_display_text_until_submission(app_and_db, monkeypatch):
    app, db = app_and_db
    client = app.test_client()
    path = job_plans.location(db._db_path, db.catalog_key)
    plan = _plan()
    other = job_plans.location(db._db_path, db.catalog_key + 1)
    other.write_text(json.dumps(plan))
    assert client.get("/api/jobs").get_json()["planned"] == []
    path.write_text(json.dumps(plan))
    data = client.get("/api/jobs").get_json()
    assert data["active"] == []
    assert data["planned"] == [
        {"type": "publish-site", "title": "Website export", "after": "After processing",
         "source": "Photo workflow"},
        {"type": "representatives", "title": "Full review", "after": "After inspection",
         "source": "Photo workflow"},
    ]

    def job(kind, **config):
        return {"id": kind, "type": kind, "status": "running", "config": config,
                "workspace_id": db.catalog_key, "started_at": datetime.now().isoformat()}

    export = job("publish-site", destination="/other")
    review = job("representatives", photos=50, species=None)
    monkeypatch.setattr(app._job_runner, "list_jobs", lambda: [export, review])
    assert client.get("/api/jobs").get_json()["planned"] == data["planned"]
    export["config"]["destination"] = "/private/site"
    assert client.get("/api/jobs").get_json()["planned"] == data["planned"][1:]
    review["config"].pop("photos")
    assert client.get("/api/jobs").get_json()["planned"] == data["planned"][1:]
    review["config"]["photos"] = None
    review["workspace_id"] += 1
    assert client.get("/api/jobs").get_json()["planned"] == data["planned"][1:]
    review["workspace_id"] = db.catalog_key
    assert client.get("/api/jobs").get_json()["planned"] == []


def test_finished_steps_stay_hidden_outside_recent_history(app_and_db):
    app, db = app_and_db
    plan = _plan()
    path = job_plans.location(db._db_path, db.catalog_key)
    path.write_text(json.dumps(plan))
    now = datetime.now()
    jobs = [
        ("old", "representatives", now - timedelta(days=1), {"species": None, "photos": None}),
        ("export", "publish-site", now - timedelta(minutes=10), {"destination": "/private/site"}),
        *[(f"other-{i}", "scan", now, {}) for i in range(12)],
    ]
    db.conn.executemany(
        "INSERT INTO job_history (id, type, started_at, config, workspace_id, status) "
        "VALUES (?, ?, ?, ?, ?, 'completed')",
        [(key, kind, start.isoformat(), json.dumps(config), db.catalog_key)
         for key, kind, start, config in jobs],
    )
    db.commit()
    data = app.test_client().get("/api/jobs").get_json()
    assert len(data["history"]) == 10
    assert [step["type"] for step in data["planned"]] == ["representatives"]


def test_expired_and_unreadable_plans_leave_jobs_available(app_and_db):
    app, db = app_and_db
    path = job_plans.location(db._db_path, db.catalog_key)
    plan = _plan()
    plan["expires_at"] = (datetime.now() - timedelta(minutes=1)).isoformat()
    path.write_text(json.dumps(plan))
    client = app.test_client()
    data = client.get("/api/jobs").get_json()
    assert data["planned"] == [] and not data.get("plans_unavailable")
    for raw in ("{", "x" * 33000, json.dumps({**_plan(), "steps": [{}]})):
        path.write_text(raw)
        data = client.get("/api/jobs").get_json()
        assert data["plans_unavailable"] and data["planned"] == []
        assert "active" in data and "history" in data
    path.unlink()
    assert not client.get("/api/jobs").get_json().get("plans_unavailable")
