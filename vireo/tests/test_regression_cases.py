"""Exercise the review helper and catalog checker with synthetic, local data only."""

import json
import sqlite3
from types import SimpleNamespace

import pytest

from vireo import regression_cases as cases
from vireo import regression_check as check
from vireo import regression_replay as replay
from vireo.repositories import regression_data as data
from vireo.review_client import Client, Review, private_json

BIRD = [0.1, 0.2, 0.12, 0.18]
BRANCH = [0.55, 0.44, 0.17, 0.25]


class LocalClient(Client):
    """Route a real Review through the Flask test application."""

    def __init__(self, app, db):
        self.catalog = str(db._db_path)
        self.workspace = db.catalog_key
        self.client = app.test_client()
        self.client.environ_base["HTTP_X_VIREO_TOKEN"] = "test-token-123"
        self.paused = False
        self.unsupported = set()
        self.writes = []

    def request(self, path, body=None):
        if body is None:
            response = self.client.get(path)
        else:
            if path.startswith("/api/collections"):
                self.writes.append(path)
            response = self.client.post(path, json=body)
        assert response.status_code == 200, response.get_json()
        return response.get_json()


@pytest.fixture
def suite(app_and_db, tmp_path):
    app, db = app_and_db
    api = LocalClient(app, db)
    first, other, last = sorted(p["id"] for p in db.photos.list_page())
    db.conn.execute("UPDATE photos SET file_hash='file-' || id")
    source = db.collections.add_import("Incoming", [first, other, last])
    rules = [{"field": "photo_ids", "value": [first]}]
    target = db.collections.add("Test photos", json.dumps(rules))
    db.commit()
    run = Review(api, tmp_path / "run", "import", source, [first, other, last])
    run.start()
    folder = tmp_path / "private suite"
    p = run.expected[first]
    original = dict(
        photo_id=first, bird=BIRD, keywords=[], **{k: p[k] for k in ("flag", "rating", "filename", "file_hash")}
    )
    spec = dict(
        version=1, name="Test photos", collection_id=target, workspace_id=api.workspace, cases=[original], min_iou=0.3
    )
    # A retained success is now missing. New cases must never erase that regression.
    saved = dict(catalog={str(first): dict(bird=True, primary_on_bird=True)}, replay={"frozen": True})
    private_json(folder / "cases.json", spec)
    private_json(folder / "baseline.json", saved)
    return SimpleNamespace(run=run, api=api, db=db, folder=folder, ids=(first, other, last), target=target, saved=saved)


def record(s, pid, **extra):
    cases.record_candidate(
        s.run,
        pid,
        source="Test review",
        group="Foliage",
        observed="Scored the branch",
        expected="Keep the bird",
        evidence="Full frame and adjacent view",
        **extra,
    )


def test_preview_apply_retry_and_later_confirmation(suite):
    s = suite
    first, bird, pending = s.ids
    record(s, first)
    record(s, pending)
    record(s, bird, bird=BIRD, background={"box": BRANCH, "scene": "Tree"}, verified_by="Reviewer", promote=True)
    before = s.api.photos(list(s.ids), include=["subject"])
    # Data directories must never be treated as executable code.
    (s.folder / "check.py").write_text("raise AssertionError", encoding="utf-8")
    preview = cases.sync(s.run, folder=s.folder)
    assert not s.api.writes and not preview["applied"] and not (s.folder / "reviews").exists()
    assert preview["new_candidates"] == [bird, pending] and preview["duplicates"] == [first]
    assert preview["promotions"] == [bird] and len(preview["regressions"]) == 2
    result = cases.sync(s.run, folder=s.folder, apply=True)
    assert result["applied"] and set(s.api.scope(result["candidate_collection"])) == {bird, pending}
    assert set(s.api.scope(s.target)) == {first, bird}
    extended = check.read(s.folder / "baseline.json")
    assert extended["catalog"][str(first)] == s.saved["catalog"][str(first)]
    assert extended["replay"] == s.saved["replay"]
    assert not extended["catalog"][str(bird)]["bird"]
    assert extended["catalog"][str(bird)]["background_clear"]
    assert s.api.photos(list(s.ids), include=["subject"]) == before
    repeat = cases.sync(s.run, folder=s.folder, apply=True)
    assert repeat["promotions"] == repeat["new_candidates"] == []
    assert len(s.api.writes) == 2
    cases.record_candidate(
        s.run, pending, manual="Check wing tips against the original", verified_by="Reviewer", promote=True
    )
    updated = cases.sync(s.run, folder=s.folder, apply=True)
    assert updated["manual"] == updated["promotions"] == [pending]
    snapshot = check.check(s.folder, s.api.catalog)
    assert snapshot["manual"] == [pending] and snapshot["regressions"] == preview["regressions"]
    assert len(s.api.writes) == 3


@pytest.mark.parametrize("failure", ["candidate", "promotion", "local"])
def test_resume_even_if_server_committed_before_response(suite, monkeypatch, failure):
    s = suite
    _, pid, _ = s.ids
    record(s, pid, promote=True, verified_by="Reviewer", bird=BIRD)
    request = s.api.request

    def interrupted(path, body=None):
        reply = request(path, body)
        if body and path == (
            "/api/collections" if failure == "candidate" else f"/api/collections/{s.target}/add-photos"
        ):
            raise TimeoutError("Lost reply")
        return reply

    def broken_write(path, value):
        if path == s.folder / "baseline.json":
            raise OSError("Write interrupted")
        private_json(path, value)

    with monkeypatch.context() as patch:
        if failure == "local":
            patch.setattr(cases, "private_json", broken_write)
        else:
            patch.setattr(s.api, "request", interrupted)
        with pytest.raises(OSError):
            cases.sync(s.run, folder=s.folder, apply=True)
    with pytest.raises(ValueError, match="pending promotion"):
        check.check(s.folder, s.api.catalog)
    result = cases.sync(s.run, folder=s.folder, apply=True)
    assert result["applied"] and len(s.api.writes) == 2
    assert pid in s.api.scope(s.target) and not (s.folder / ".pending-promotion.json").exists()
    assert check.check(s.folder, s.api.catalog)["regressions"] == result["regressions"]


def test_safety_checks_and_empty_review(suite):
    s = suite
    _, pid, _ = s.ids
    assert not cases.sync(s.run, folder=s.folder, apply=True)["new_candidates"]
    assert not s.api.writes
    with pytest.raises(ValueError, match="original import"):
        record(s, max(s.ids) + 1)
    record(s, pid, promote=True, bird=BIRD)
    with pytest.raises(ValueError, match="evidence"):
        cases.sync(s.run, folder=s.folder, apply=True)
    cases.record_candidate(s.run, pid, verified_by="Reviewer", bird=[0.6, 0.2, 0.6, 0.05])
    with pytest.raises(ValueError, match="box"):
        cases.sync(s.run, folder=s.folder, apply=True)
    cases.record_candidate(s.run, pid, bird=BIRD)
    s.db.conn.execute("UPDATE photos SET file_hash='other' WHERE id=?", (pid,))
    s.db.commit()
    with pytest.raises(ValueError, match="identity"):
        cases.sync(s.run, folder=s.folder, apply=True)
    assert not s.api.writes


def test_checker_exits_and_membership_guard(suite, capsys):
    s = suite
    cli = ["--suite", str(s.folder), "--db", s.api.catalog]
    assert check.main(cli + ["--no-write"]) == 1
    assert not (s.folder / "latest-catalog.json").exists()
    assert "2 new regressions" in capsys.readouterr().out
    saved = check.check(s.folder, s.api.catalog)
    private_json(s.folder / "baseline.json", {"catalog": saved["catalog"]})
    assert check.main(cli) == 0
    assert check.read(s.folder / "latest-catalog.json")["regressions"] == []
    s.db.conn.execute("UPDATE collections SET rules='[]' WHERE id=?", (s.target,))
    s.db.commit()
    assert check.main(cli) == 2
    with pytest.raises(ValueError):
        cases.sync(s.run, folder=s.folder, apply=True)
    assert not s.api.writes


def test_geometry_survives_new_ids_and_keeps_dismissals_separate():
    def region(did, box, **fields):
        return (
            dict(
                id=did,
                category="animal",
                detector_model="megadetector-v6",
                detector_confidence=0.8,
                subject_verdict=None,
                kept_subject=0,
                **{"box_" + k: v for k, v in zip("xywh", box, strict=True)},
            )
            | fields
        )

    case = dict(bird=BIRD, background={"box": BRANCH})
    bird = region(87, BIRD, detector_confidence=0.02, kept_subject=1)
    branch = region(315, BRANCH, subject_verdict="not_animal")
    wide = region(1, [0, 0, 1, 1])
    result = check.measure(case, [bird, branch, wide], 0.2, 87, 0.3)
    assert result["bird"] and result["primary_on_bird"] and result["closest"] == 87
    assert result["background_clear"] and result["dismissals"] == [315]
    after = check.measure(case, [region(534, BIRD), region(317, BRANCH)], 0.2, 317, 0.3)
    assert after["bird"] and not after["primary_on_bird"] and not after["background_clear"]
    assert after["false_boxes"] == [317]
    assert not check.measure(case, [wide], 0.2, 1, 0.3)["retained"]


def test_frozen_inputs_ignore_manual_verdict_only_in_memory():
    tables = dict(
        photos=dict(columns=["id"], rows=[[1], [2]]),
        detections=dict(columns=["photo_id", "id", "subject_verdict"], rows=[[1, 3, "not_animal"]]),
    )
    for context in (False, True):
        db = sqlite3.connect(":memory:")
        try:
            assert data.load_frozen(db, tables, context=context) == {1: 3}
            assert db.execute("SELECT subject_verdict FROM detections").fetchone() == (None,)
            assert db.execute("SELECT COUNT(*) FROM photos").fetchone()[0] == 1 + int(context)
            assert tables["detections"]["rows"][0][2] == "not_animal"
        finally:
            db.close()


def test_replay_requires_one_localized_animal_and_preserves_missing_attempts(tmp_path):
    path = tmp_path / "input.jpg"
    path.touch()
    photo = dict(path=str(tmp_path), filename=path.name, id=3)
    inputs = {"photos": [photo], "dets": {"3": []}}
    spec = dict(cases=[dict(photo_id=3, filename=path.name, bird=BIRD)], min_iou=0.3)
    bird = dict(category="animal", box=dict(zip("xywh", BIRD, strict=True)))
    search = SimpleNamespace(search_windows=lambda *args: [(photo, None)])
    for proposals, passed in (([bird], True), ([bird, bird], False), ([], False)):
        detector = SimpleNamespace(detect_near_neighbors=lambda *args, p=proposals: p)
        models = (None, None, None, search, detector)
        assert replay._flight(inputs, spec, {"3": {}}, models)["3"]["recovered"] is passed
    search.search_windows = lambda *args: []
    assert not replay._flight(inputs, spec, {"3": {}}, models)["3"]["recovered"]


def test_duplicate_file_and_import_named_like_candidates(suite):
    s = suite
    first, second, third = s.ids
    s.db.conn.execute("UPDATE photos SET file_hash=? WHERE id=?", (s.run.expected[second]["file_hash"], third))
    s.db.commit()
    run = Review(s.api, s.folder.parent / "again", "import", s.run.collection, list(s.ids))
    run.start()
    s.run = run
    record(s, second)
    record(s, third, promote=True, verified_by="Reviewer", bird=BIRD)
    report = cases.sync(run, folder=s.folder)
    assert report["duplicates"] == [second]
    assert report["new_candidates"] == report["promotions"] == [third]
    s.db.collections.add_import(cases.CANDIDATES, [first])
    s.db.commit()
    with pytest.raises(ValueError, match="dedicated static collection"):
        cases.sync(run, folder=s.folder, apply=True)
    assert not s.api.writes


def test_replay_rejects_a_file_backed_database(tmp_path):
    db = sqlite3.connect(tmp_path / "catalog.db")
    try:
        with pytest.raises(ValueError, match="in-memory"):
            data.load_frozen(db, {}, context=True)
    finally:
        db.close()
