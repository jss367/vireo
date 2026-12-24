"""Behavior pins for the model-runs domain of ``Database``.

The behavior tests go through the ``db.model_runs`` accessor and the
coordinated ``Database`` methods that stay on the façade; the structural
tests at the end pin the accessor's shape, keep the old forwarding wrappers
gone and keep the SQL in ``repositories/model_runs.py``. They cover detector runs (recording, global stats, the
review pin, the cached-run skip set), classifier runs and their runtime
gates, match scores, the classify preflight's cache-hit and
unclassifiable sets, and the labels-fingerprint sidecar.
"""

import ast
import inspect
import json
import sqlite3
import textwrap

import config as cfg
import db as db_module
import pytest
from db import AUTO_MATCH_REVIEW_MARKER, Database
from repositories.model_runs import ModelRunsRepository
from services import classify_preflight, detection_store, photo_ingest, review_decisions, workspace_folders

MODEL = "BioCLIP-2.5"


@pytest.fixture(autouse=True)
def isolated_config(tmp_path, monkeypatch):
    monkeypatch.setattr(cfg, "CONFIG_PATH", str(tmp_path / "config.json"))


def _reader(db):
    """A second connection: sees only what the façade has committed."""
    conn = sqlite3.connect(db._db_path)
    conn.row_factory = sqlite3.Row
    return conn


def _folder(db):
    return workspace_folders.add_folder(db, "/photos", name="photos")


def _photo(db, name, folder_id=None):
    fid = folder_id if folder_id is not None else _folder(db)
    return photo_ingest.add_photo(
        db, folder_id=fid, filename=name, extension=".jpg",
        file_size=1, file_mtime=1.0, timestamp=None, width=1, height=1,
    )


def _det(db, photo_id, detector_model="test-det", conf=0.9,
         category="animal", runtime_fingerprint="legacy"):
    cur = db.conn.execute(
        """INSERT INTO detections
             (photo_id, detector_model, runtime_fingerprint,
              box_x, box_y, box_w, box_h, detector_confidence, category)
           VALUES (?, ?, ?, 0.0, 0.0, 1.0, 1.0, ?, ?)""",
        (photo_id, detector_model, runtime_fingerprint, conf, category),
    )
    db.conn.commit()
    return cur.lastrowid


def _pred(db, detection_id, fingerprint, species="Robin", model=MODEL,
          confidence=0.9):
    db.predictions.add(
        detection_id, species=species, confidence=confidence, model=model,
        labels_fingerprint=fingerprint,
    )
    db.commit()
    return db.conn.execute(
        """SELECT id FROM predictions
            WHERE detection_id = ? AND classifier_model = ?
              AND labels_fingerprint = ? AND species = ?""",
        (detection_id, model, fingerprint, species),
    ).fetchone()["id"]


def _usable(db, detection_id, fingerprint="fp-a", model=MODEL, **run_kwargs):
    db.model_runs.record_classifier_run(
        detection_id, model, fingerprint, prediction_count=1, **run_kwargs,
    )
    db.commit()
    return _pred(db, detection_id, fingerprint, model=model)


def _review(db, prediction_id, status, individual=None):
    review_decisions.set_review_status(db, prediction_id, db._ws_id(), status,
                         individual=individual)


def _set_floor(db, value):
    db.catalog_settings.update(
        db._ws_id(), config_overrides={"detector_confidence": value},
    )
    db.commit()


# -- detector runs ------------------------------------------------------------


def test_record_detector_run_inserts_upserts_and_commits(db):
    pid = _photo(db, "a.jpg")
    db.model_runs.record_detector_run(pid, "megadetector-v6", 2)
    db.commit()

    reader = _reader(db)
    row = reader.execute(
        "SELECT * FROM detector_runs WHERE photo_id = ?", (pid,),
    ).fetchone()
    assert row["detector_model"] == "megadetector-v6"
    assert row["runtime_fingerprint"] == "legacy"
    assert row["input_fingerprint"] is None
    assert row["box_count"] == 2
    assert row["run_at"] is not None

    db.model_runs.record_detector_run(
        pid, "megadetector-v6", 0,
        runtime_fingerprint="rt-2", input_fingerprint="in-2",
    )
    db.commit()
    rows = reader.execute(
        "SELECT * FROM detector_runs WHERE photo_id = ?", (pid,),
    ).fetchall()
    assert len(rows) == 1
    assert (rows[0]["runtime_fingerprint"], rows[0]["input_fingerprint"],
            rows[0]["box_count"]) == ("rt-2", "in-2", 0)
    assert not db.conn.in_transaction
    reader.close()


def test_get_global_detection_stats_counts_distinct_photos_and_models(db):
    assert db.model_runs.get_global_detection_stats() == {
        "photo_count": 0, "model_count": 0,
    }
    fid = _folder(db)
    p1 = _photo(db, "a.jpg", fid)
    p2 = _photo(db, "b.jpg", fid)
    db.model_runs.record_detector_run(p1, "megadetector-v6", 1)
    db.model_runs.record_detector_run(p1, "megadetector-v5", 0)
    db.model_runs.record_detector_run(p2, "megadetector-v6", 3)
    db.commit()
    assert db.model_runs.get_global_detection_stats() == {
        "photo_count": 2, "model_count": 2,
    }


def test_detector_run_is_pinned_only_by_real_manual_reviews(db):
    pid = _photo(db, "a.jpg")
    assert db.model_runs.detector_run_is_pinned(pid, "megadetector-v6") is False

    det = _det(db, pid, "megadetector-v6")
    pred = _pred(db, det, "fp-a")
    assert db.model_runs.detector_run_is_pinned(pid, "megadetector-v6") is False

    _review(db, pred, "pending")
    assert db.model_runs.detector_run_is_pinned(pid, "megadetector-v6") is False

    _review(db, pred, "accepted", individual=AUTO_MATCH_REVIEW_MARKER)
    assert db.model_runs.detector_run_is_pinned(pid, "megadetector-v6") is False

    db.conn.execute(
        "UPDATE prediction_review SET individual = NULL WHERE prediction_id = ?",
        (pred,),
    )
    db.conn.commit()
    assert db.model_runs.detector_run_is_pinned(pid, "megadetector-v6") is True
    assert db.model_runs.detector_run_is_pinned(pid, "megadetector-v5") is False

    _review(db, pred, "rejected", individual="Robin")
    assert db.model_runs.detector_run_is_pinned(pid, "megadetector-v6") is True


def test_pinned_detector_photo_ids_answers_for_many_photos_per_model(db):
    fid = _folder(db)
    reviewed = _photo(db, "reviewed.jpg", fid)
    auto = _photo(db, "auto.jpg", fid)
    unreviewed = _photo(db, "unreviewed.jpg", fid)
    _review(db, _pred(db, _det(db, reviewed, "megadetector-v6"), "fp-a"), "accepted")
    _review(db, _pred(db, _det(db, auto, "megadetector-v6"), "fp-a"), "accepted",
            individual=AUTO_MATCH_REVIEW_MARKER)
    _pred(db, _det(db, unreviewed, "megadetector-v6"), "fp-a")

    photos = [reviewed, auto, unreviewed, reviewed]
    assert db.model_runs.pinned_detector_photo_ids(photos, "megadetector-v6") == {reviewed}
    assert db.model_runs.pinned_detector_photo_ids(photos, "megadetector-v5") == set()
    assert db.model_runs.pinned_detector_photo_ids([], "megadetector-v6") == set()


def test_get_detector_run_photo_ids_excludes_torn_runs(db):
    fid = _folder(db)
    empty = _photo(db, "empty.jpg", fid)
    torn = _photo(db, "torn.jpg", fid)
    ok = _photo(db, "ok.jpg", fid)
    other = _photo(db, "other.jpg", fid)
    db.model_runs.record_detector_run(empty, "megadetector-v6", 0)
    db.model_runs.record_detector_run(torn, "megadetector-v6", 2)
    db.model_runs.record_detector_run(ok, "megadetector-v6", 1)
    db.commit()
    _det(db, ok, "megadetector-v6")
    db.model_runs.record_detector_run(other, "megadetector-v5", 0)
    db.commit()
    # A detection under a different model does not make the torn row whole.
    _det(db, torn, "megadetector-v5")

    result = db.model_runs.get_detector_run_photo_ids("megadetector-v6")
    assert isinstance(result, set)
    assert result == {empty, ok}
    assert db.model_runs.get_detector_run_photo_ids("missing-model") == set()


def test_get_detector_run_photo_ids_runtime_filter(db):
    fid = _folder(db)
    match = _photo(db, "match.jpg", fid)
    legacy = _photo(db, "legacy.jpg", fid)
    stale = _photo(db, "stale.jpg", fid)
    reviewed = _photo(db, "reviewed.jpg", fid)
    auto = _photo(db, "auto.jpg", fid)
    pending = _photo(db, "pending.jpg", fid)

    db.model_runs.record_detector_run(match, "megadetector-v6", 0,
                           runtime_fingerprint="rt-new")
    db.model_runs.record_detector_run(legacy, "megadetector-v6", 0)
    db.model_runs.record_detector_run(stale, "megadetector-v6", 0,
                           runtime_fingerprint="rt-old")
    db.commit()
    for pid, status, individual in (
        (reviewed, "accepted", None),
        (auto, "accepted", AUTO_MATCH_REVIEW_MARKER),
        (pending, "pending", None),
    ):
        db.model_runs.record_detector_run(pid, "megadetector-v6", 1,
                               runtime_fingerprint="rt-old")
        db.commit()
        det = _det(db, pid, "megadetector-v6")
        _review(db, _pred(db, det, "fp-a"), status, individual=individual)

    assert db.model_runs.get_detector_run_photo_ids("megadetector-v6") == {
        match, legacy, stale, reviewed, auto, pending,
    }
    assert db.model_runs.get_detector_run_photo_ids(
        "megadetector-v6", runtime_fingerprint="rt-new",
    ) == {match, legacy, reviewed}


def test_detector_input_checks_only_parse_cache_candidates_in_bounded_batches(db):
    from cache_identity import catalog_detector_input

    model = "megadetector-v6"
    file_hash = "a" * 64
    _, fingerprint = catalog_detector_input(file_hash, model, None)
    candidate_ids = range(1, 1002)
    stale = candidate_ids[-1]
    other_runtime = stale + 1
    parsed = []
    db.conn.create_function("vireo_focus_area", 1, parsed.append)
    for pid in range(1, other_runtime + 1):
        db.conn.execute(
            "INSERT INTO photos (id, file_hash, exif_data) VALUES (?, ?, ?)",
            (pid, file_hash, str(pid)),
        )
        db.model_runs.record_detector_run(
            pid, model, 0, runtime_fingerprint="old" if pid == other_runtime else "current",
            input_fingerprint="b" * 64 if pid == stale else fingerprint,
        )

    db.commit()
    db.conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 999)
    assert db.model_runs.get_detector_run_photo_ids(model, "current") == set(candidate_ids) - {stale}
    assert sorted(map(int, parsed)) == list(candidate_ids)


def test_detector_run_photo_ids_for_given_photos_never_check_the_rest(db):
    """A burst-sized question must not parse the whole catalog's metadata."""
    from cache_identity import catalog_detector_input

    model = "megadetector-v6"
    file_hash = "a" * 64
    _, fingerprint = catalog_detector_input(file_hash, model, None)
    parsed = []
    db.conn.create_function("vireo_focus_area", 1, parsed.append)
    stale, torn, last = 2, 3, 1500
    for pid in range(1, last + 1):
        db.conn.execute(
            "INSERT INTO photos (id, file_hash, exif_data) VALUES (?, ?, ?)", (pid, file_hash, str(pid)),
        )
        db.model_runs.record_detector_run(
            pid, model, 1 if pid == torn else 0, runtime_fingerprint="current",
            input_fingerprint="b" * 64 if pid == stale else fingerprint,
        )
    db.commit()

    asked = [5, stale, torn, 1, 5]
    for runtime in (None, "current"):
        parsed.clear()
        assert db.model_runs.get_detector_run_photo_ids(model, runtime, photo_ids=asked) == {1, 5}
        assert {int(pid) for pid in parsed} <= set(asked)
    parsed.clear()
    assert db.model_runs.get_detector_run_photo_ids(model, photo_ids=[]) == set()
    assert parsed == []
    # A selection past SQLite's parameter limit gives the unscoped answer.
    db.conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 999)
    everything = db.model_runs.get_detector_run_photo_ids(model, "current")
    assert everything == set(range(1, last + 1)) - {stale, torn}
    assert db.model_runs.get_detector_run_photo_ids(
        model, "current", photo_ids=range(1, last + 1)) == everything


# -- classifier runs ----------------------------------------------------------


def test_record_classifier_run_inserts_upserts_and_leaves_commit_to_caller(
    db, monkeypatch,
):
    commits = []
    real = db_module.commit_with_retry

    def recording(conn, *args, **kwargs):
        commits.append(conn)
        return real(conn, *args, **kwargs)

    det = _det(db, _photo(db, "a.jpg"))
    monkeypatch.setattr(db_module, "commit_with_retry", recording)
    db.model_runs.record_classifier_run(det, MODEL, "fp-a", 3)
    db.commit()
    assert commits == []

    reader = _reader(db)
    row = reader.execute(
        "SELECT * FROM classifier_runs WHERE detection_id = ?", (det,),
    ).fetchone()
    assert dict(row) | {"run_at": None} == {
        "detection_id": det, "classifier_model": MODEL,
        "labels_fingerprint": "fp-a", "labels_fingerprint_full": None,
        "runtime_fingerprint": "legacy", "input_recipe": None, "input_source": None,
        "input_fingerprint": None, "run_at": None, "prediction_count": 3,
    }

    db.model_runs.record_classifier_run(
        det, MODEL, "fp-a", 5, labels_fingerprint_full="full-a",
        runtime_fingerprint="rt", input_fingerprint="in",
        input_recipe="raw",
    )
    db.commit()
    rows = reader.execute(
        "SELECT * FROM classifier_runs WHERE detection_id = ?", (det,),
    ).fetchall()
    assert len(rows) == 1
    assert (rows[0]["labels_fingerprint_full"], rows[0]["runtime_fingerprint"],
            rows[0]["input_fingerprint"], rows[0]["prediction_count"],
            rows[0]["input_recipe"]) == ("full-a", "rt", "in", 5, "raw")
    db.model_runs.record_classifier_run(det, MODEL, "fp-b", 1)
    db.commit()
    assert reader.execute(
        "SELECT COUNT(*) FROM classifier_runs WHERE detection_id = ?", (det,),
    ).fetchone()[0] == 2
    reader.close()


def test_record_classifier_match_score_upserts_and_leaves_commit_to_caller(
    db, monkeypatch,
):
    commits = []
    real = db_module.commit_with_retry

    def recording(conn, *args, **kwargs):
        commits.append(conn)
        return real(conn, *args, **kwargs)

    det = _det(db, _photo(db, "a.jpg"))
    monkeypatch.setattr(db_module, "commit_with_retry", recording)
    db.model_runs.record_classifier_match_score(det, MODEL, "fp-a", 0.4)
    db.commit()
    assert commits == []

    reader = _reader(db)
    row = reader.execute(
        "SELECT * FROM classifier_match_scores WHERE detection_id = ?", (det,),
    ).fetchone()
    assert row["max_match_score"] == 0.4
    assert (row["match_margin"], row["top_species"], row["label_count"],
            row["score_kind"]) == (None, None, None, None)

    db.model_runs.record_classifier_match_score(
        det, MODEL, "fp-a", 0.7, match_margin=0.1, top_species="Robin",
        label_count=12, score_kind="cosine",
    )
    db.commit()
    rows = reader.execute(
        "SELECT * FROM classifier_match_scores WHERE detection_id = ?", (det,),
    ).fetchall()
    assert len(rows) == 1
    assert (rows[0]["max_match_score"], rows[0]["match_margin"],
            rows[0]["top_species"], rows[0]["label_count"],
            rows[0]["score_kind"]) == (0.7, 0.1, "Robin", 12, "cosine")
    reader.close()


def test_has_classifier_match_score_matches_the_exact_key(db):
    det = _det(db, _photo(db, "a.jpg"))
    assert db.model_runs.has_classifier_match_score(det, MODEL, "fp-a") is False
    db.model_runs.record_classifier_match_score(det, MODEL, "fp-a", 0.2)
    db.commit()
    assert db.model_runs.has_classifier_match_score(det, MODEL, "fp-a") is True
    assert db.model_runs.has_classifier_match_score(det, MODEL, "fp-b") is False
    assert db.model_runs.has_classifier_match_score(det, "other", "fp-a") is False
    assert db.model_runs.has_classifier_match_score(det + 1, MODEL, "fp-a") is False


def test_get_unscored_current_prediction_runs(db):
    fid = _folder(db)
    pid = _photo(db, "a.jpg", fid)
    other = _photo(db, "b.jpg", fid)
    assert db.model_runs.get_unscored_current_prediction_runs(pid) == []

    det = _det(db, pid, "megadetector-v6")
    _pred(db, det, "fp-old")
    _pred(db, det, "fp-new", species="Wren")
    # A score recorded only for the superseded list does not cover the
    # current one.
    db.model_runs.record_classifier_match_score(det, MODEL, "fp-old", 0.8)
    db.commit()
    other_det = _det(db, other)
    _pred(db, other_det, "fp-new")

    rows = db.model_runs.get_unscored_current_prediction_runs(pid)
    assert rows == [{
        "detection_id": det, "classifier_model": MODEL,
        "detector_model": "megadetector-v6", "labels_fingerprint": "fp-new",
    }]
    assert isinstance(rows[0], dict)

    db.model_runs.record_classifier_match_score(det, MODEL, "fp-new", 0.3)
    db.commit()
    assert db.model_runs.get_unscored_current_prediction_runs(pid) == []


def test_get_current_prediction_detector_confidences(db):
    fid = _folder(db)
    pid = _photo(db, "a.jpg", fid)
    other = _photo(db, "b.jpg", fid)
    for full_image in (False, True):
        assert db.model_runs.current_prediction_detector_confidences(
            pid, full_image=full_image,
        ) == []

    low = _det(db, pid, "megadetector-v6", conf=0.05)
    _pred(db, low, "fp-old")
    current = _pred(db, low, "fp-new", species="Wren")
    full = _det(db, pid, "full-image", conf=1.0)
    full_pred = _pred(db, full, "fp-new")
    _pred(db, _det(db, other), "fp-new")

    # Only the latest label set per (detection, model), at any confidence.
    rows = db.model_runs.current_prediction_detector_confidences(pid, full_image=False)
    assert [(r["id"], r["detector_confidence"]) for r in rows] == [(current, 0.05)]
    rows = db.model_runs.current_prediction_detector_confidences(pid, full_image=True)
    assert [(r["id"], r["detector_confidence"]) for r in rows] == [(full_pred, 1.0)]


def test_get_classifier_runs_for_photo(db):
    fid = _folder(db)
    pid = _photo(db, "a.jpg", fid)
    other = _photo(db, "b.jpg", fid)
    assert db.model_runs.classifier_runs_for_photo(pid, full_image=False) == []

    low = _det(db, pid, "megadetector-v6", conf=0.05)
    db.model_runs.record_classifier_run(low, MODEL, "fp-a", prediction_count=0)
    db.model_runs.record_classifier_run(low, MODEL, "fp-b", prediction_count=2)
    db.commit()
    full = _det(db, pid, "full-image", conf=1.0)
    db.model_runs.record_classifier_run(full, MODEL, "fp-a", prediction_count=5)
    db.model_runs.record_classifier_run(_det(db, other), MODEL, "fp-a", prediction_count=1)
    db.commit()

    rows = db.model_runs.classifier_runs_for_photo(pid, full_image=False)
    assert sorted(
        (r["prediction_count"], r["detector_confidence"]) for r in rows
    ) == [(0, 0.05), (2, 0.05)]
    rows = db.model_runs.classifier_runs_for_photo(pid, full_image=True)
    assert [(r["prediction_count"], r["detector_confidence"]) for r in rows] == [(5, 1.0)]


def test_get_match_scores_for_photo_orders_and_stamps_is_current(db):
    fid = _folder(db)
    pid = _photo(db, "a.jpg", fid)
    assert db.model_runs.get_match_scores_for_photo(pid) == []

    det = _det(db, pid, "megadetector-v6", conf=0.05)
    _pred(db, det, "fp-old")
    _pred(db, det, "fp-new", species="Wren")
    db.model_runs.record_classifier_match_score(det, MODEL, "fp-old", 0.9)
    db.model_runs.record_classifier_match_score(det, MODEL, "fp-new", 0.3)
    db.commit()

    # No predictions at all: the latest match-score row is current.
    bare = _det(db, pid, "megadetector-v6", conf=0.5)
    db.model_runs.record_classifier_match_score(bare, MODEL, "fp-x", 0.5)
    db.model_runs.record_classifier_match_score(bare, MODEL, "fp-y", 0.1)
    db.commit()
    db.conn.execute(
        """UPDATE classifier_match_scores SET run_at = ?
            WHERE detection_id = ? AND labels_fingerprint = ?""",
        ("2020-01-01 00:00:00", bare, "fp-x"),
    )
    db.conn.commit()
    other_det = _det(db, _photo(db, "b.jpg", fid))
    db.model_runs.record_classifier_match_score(other_det, MODEL, "fp-a", 1.0)
    db.commit()

    rows = db.model_runs.get_match_scores_for_photo(pid)
    assert [(r["detection_id"], r["labels_fingerprint"], r["is_current"])
            for r in rows] == [
        (det, "fp-old", 0),
        (bare, "fp-x", 0),
        (det, "fp-new", 1),
        (bare, "fp-y", 1),
    ]
    assert rows[0]["detector_confidence"] == 0.05
    assert rows[0]["detector_model"] == "megadetector-v6"
    assert rows[0]["classifier_model"] == MODEL
    assert isinstance(rows[0], dict)


def test_get_match_scores_is_current_breaks_run_at_ties_by_rowid(db):
    det = _det(db, _photo(db, "a.jpg"))
    db.model_runs.record_classifier_match_score(det, MODEL, "fp-x", 0.5)
    db.model_runs.record_classifier_match_score(det, MODEL, "fp-y", 0.4)
    db.commit()
    db.conn.execute(
        "UPDATE classifier_match_scores SET run_at = '2020-01-01 00:00:00'",
    )
    db.conn.commit()
    rows = db.model_runs.get_match_scores_for_photo(
        db.conn.execute(
            "SELECT photo_id FROM detections WHERE id = ?", (det,),
        ).fetchone()[0],
    )
    assert {r["labels_fingerprint"]: r["is_current"] for r in rows} == {
        "fp-x": 0, "fp-y": 1,
    }


def test_get_classifier_run_keys_filters_recipe_incomplete_and_runtime(db):
    det = _det(db, _photo(db, "a.jpg"))
    assert db.model_runs.get_classifier_run_keys(det) == set()

    db.model_runs.record_classifier_run(det, MODEL, "fp-current", 1,
                             runtime_fingerprint="rt-new")
    db.model_runs.record_classifier_run(det, MODEL, "fp-legacy", 1)
    db.model_runs.record_classifier_run(det, MODEL, "fp-stale", 1,
                             runtime_fingerprint="rt-old")
    db.model_runs.record_classifier_run(det, MODEL, "fp-reviewed", 1,
                             runtime_fingerprint="rt-old")
    db.model_runs.record_classifier_run(det, MODEL, "fp-auto", 1,
                             runtime_fingerprint="rt-old")
    db.model_runs.record_classifier_run(det, MODEL, "fp-raw", 1,
                             runtime_fingerprint="rt-new", input_recipe="raw")
    db.model_runs.record_classifier_run(det, MODEL, "fp-incomplete", 1,
                             runtime_fingerprint="incomplete")
    db.commit()
    _review(db, _pred(db, det, "fp-reviewed"), "rejected")
    _review(db, _pred(db, det, "fp-auto"), "accepted",
            individual=AUTO_MATCH_REVIEW_MARKER)

    assert db.model_runs.get_classifier_run_keys(det) == {
        (MODEL, "fp-current"), (MODEL, "fp-legacy"), (MODEL, "fp-stale"),
        (MODEL, "fp-reviewed"), (MODEL, "fp-auto"),
    }
    assert db.model_runs.get_classifier_run_keys(det, runtime_fingerprint="rt-new") == {
        (MODEL, "fp-current"), (MODEL, "fp-legacy"), (MODEL, "fp-reviewed"),
    }


def test_get_classifier_run_key_gate_partitions_rows(db):
    det = _det(db, _photo(db, "a.jpg"))
    assert db.model_runs.get_classifier_run_key_gate(det, None) == (set(), set())
    assert db.model_runs.get_classifier_run_key_gate(det, "rt-new") == (set(), set())

    db.model_runs.record_classifier_run(det, MODEL, "fp-current", 1,
                             runtime_fingerprint="rt-new")
    db.model_runs.record_classifier_run(det, MODEL, "fp-legacy", 1)
    db.model_runs.record_classifier_run(det, MODEL, "fp-stale", 1,
                             runtime_fingerprint="rt-old")
    db.model_runs.record_classifier_run(det, MODEL, "fp-reviewed", 1,
                             runtime_fingerprint="rt-old")
    db.model_runs.record_classifier_run(det, MODEL, "fp-auto", 1,
                             runtime_fingerprint="rt-old")
    db.model_runs.record_classifier_run(det, MODEL, "fp-raw", 1,
                             runtime_fingerprint="rt-new", input_recipe="raw")
    db.model_runs.record_classifier_run(det, MODEL, "fp-incomplete", 1,
                             runtime_fingerprint="incomplete")
    db.model_runs.record_classifier_run(det, MODEL, "fp-raw-reviewed", 1,
                             input_recipe="raw")
    db.commit()
    _review(db, _pred(db, det, "fp-reviewed"), "accepted", individual="Robin")
    _review(db, _pred(db, det, "fp-auto"), "accepted",
            individual=AUTO_MATCH_REVIEW_MARKER)
    _review(db, _pred(db, det, "fp-raw-reviewed"), "accepted")

    accepted, rejected = db.model_runs.get_classifier_run_key_gate(det, "rt-new")
    assert accepted == {
        (MODEL, "fp-current"), (MODEL, "fp-legacy"), (MODEL, "fp-reviewed"),
    }
    assert rejected == {
        (MODEL, "fp-stale"), (MODEL, "fp-auto"), (MODEL, "fp-raw"),
        (MODEL, "fp-incomplete"), (MODEL, "fp-raw-reviewed"),
    }
    # Mirrors the runtime-filtered key set.
    assert accepted == db.model_runs.get_classifier_run_keys(
        det, runtime_fingerprint="rt-new",
    )
    assert db.model_runs.get_classifier_run_key_gate(det, None) == (set(), set())


# -- classify preflight: cache hits -------------------------------------------


def test_cache_hits_and_unclassifiable_return_early_without_config(
    db, monkeypatch,
):
    def boom(self, *_args, **_kwargs):
        raise AssertionError("config must not be read for an empty id list")

    monkeypatch.setattr(Database, "get_effective_config", boom)
    for empty in ([], (), set(), None):
        assert classify_preflight.get_classifier_run_cache_hits(db, empty, MODEL, "fp-a") == set()
        assert classify_preflight.count_classifier_runs(db, empty, MODEL, "fp-a") == 0
        assert classify_preflight.get_unclassifiable_photos(db, empty) == set()


def test_cache_hits_read_the_workspace_detector_floor(db):
    fid = _folder(db)
    pid = _photo(db, "a.jpg", fid)
    cached = _det(db, pid, conf=0.9)
    _usable(db, cached)
    _det(db, pid, conf=0.3)  # uncached, qualifies only under the default floor

    assert classify_preflight.get_classifier_run_cache_hits(db, [pid], MODEL, "fp-a") == set()
    _set_floor(db, 0.5)
    assert classify_preflight.get_classifier_run_cache_hits(db, [pid], MODEL, "fp-a") == {pid}
    assert classify_preflight.count_classifier_runs(db, [pid], MODEL, "fp-a") == 1


def test_cache_hits_ignore_negative_confidence_predictions_and_other_keys(db):
    fid = _folder(db)
    neg = _photo(db, "neg.jpg", fid)
    other_model = _photo(db, "model.jpg", fid)
    other_fp = _photo(db, "fp.jpg", fid)

    d = _det(db, neg)
    db.model_runs.record_classifier_run(d, MODEL, "fp-a", 1)
    db.commit()
    _pred(db, d, "fp-a", confidence=-1)
    _usable(db, _det(db, other_model), model="other")
    _usable(db, _det(db, other_fp), fingerprint="fp-b")

    assert classify_preflight.get_classifier_run_cache_hits(
        db, [neg, other_model, other_fp], MODEL, "fp-a",
    ) == set()


def test_cache_hits_count_runs_that_matched_nothing(db):
    """A completed run with no predictions but a match-score row is a cache hit.

    The classify loop skips such a detection (its
    ``classifier_match_scores`` row is the run's output of record), so the
    preflight's cached estimate has to count it too, on every branch.
    A torn run with neither predictions nor a match score stays uncached.
    """
    fid = _folder(db)
    normal = _photo(db, "normal.jpg", fid)
    weak = _photo(db, "weak.jpg", fid)
    anchor = _photo(db, "anchor.jpg", fid)
    fresh_photo = _photo(db, "fresh.jpg", fid)
    torn = _photo(db, "torn.jpg", fid)

    def _no_match(det):
        db.model_runs.record_classifier_run(det, MODEL, "fp-a", 0)
        db.model_runs.record_classifier_match_score(det, MODEL, "fp-a", 0.04)
        db.commit()

    _no_match(_det(db, normal))
    _no_match(_det(db, weak, "megadetector-v6", conf=0.1))
    _no_match(_det(db, anchor, "full-image", conf=0))
    fresh_det = _det(db, fresh_photo, "megadetector-v6")
    _no_match(fresh_det)
    db.model_runs.record_classifier_run(_det(db, torn), MODEL, "fp-a", 0)
    db.commit()

    ids = [normal, weak, anchor, fresh_photo, torn]
    assert classify_preflight.get_classifier_run_cache_hits(
        db, ids, MODEL, "fp-a",
        contextual_weak_photo_ids={weak}, weak_confidence=0.05,
        fresh_detections_by_photo={fresh_photo: [
            {"id": fresh_det, "detector_model": "megadetector-v6",
             "confidence": 0.9},
        ]},
        fresh_processed_photo_ids={fresh_photo},
    ) == {normal, weak, anchor, fresh_photo}


def test_cache_hits_chunk_large_id_lists(db):
    fid = _folder(db)
    normal = _photo(db, "normal.jpg", fid)
    weak = _photo(db, "weak.jpg", fid)
    anchor_photo = _photo(db, "anchor.jpg", fid)
    _usable(db, _det(db, normal))
    _usable(db, _det(db, weak, "megadetector-v6", conf=0.1))
    _usable(db, _det(db, anchor_photo, "full-image", conf=0))

    filler = list(range(10_000, 10_000 + 1_200))
    ids = filler + [normal, weak, anchor_photo]
    hits = classify_preflight.get_classifier_run_cache_hits(
        db, ids, MODEL, "fp-a",
        contextual_weak_photo_ids={weak}, weak_confidence=0.05,
    )
    assert hits == {normal, weak, anchor_photo}


def test_cache_hits_fresh_candidates_skip_ineligible_detections(db):
    fid = _folder(db)
    pid = _photo(db, "a.jpg", fid)
    cached = _det(db, pid, "megadetector-v6", conf=0.9)
    _usable(db, cached)
    uncached_full = _det(db, pid, "full-image", conf=0)
    uncached_person = _det(db, pid, "megadetector-v6", conf=0.9,
                           category="person")
    uncached_bad = _det(db, pid, "megadetector-v6", conf=0.9)
    uncached_low = _det(db, pid, "megadetector-v6", conf=0.05)

    fresh = {pid: [
        {"id": cached, "detector_model": "megadetector-v6",
         "confidence": 0.9, "category": "animal"},
        {"id": uncached_full, "detector_model": "full-image",
         "confidence": 1.0},
        {"id": uncached_person, "detector_model": "megadetector-v6",
         "confidence": 0.9, "category": "person"},
        {"id": uncached_bad, "detector_model": "megadetector-v6",
         "confidence": "not-a-number"},
        {"id": uncached_bad, "detector_model": "megadetector-v6",
         "confidence": [0.9]},
        {"id": uncached_low, "detector_model": "megadetector-v6",
         "detector_confidence": 0.05},
        {"detector_model": "megadetector-v6", "confidence": 0.9},  # no id
    ]}
    assert classify_preflight.get_classifier_run_cache_hits(
        db, [pid], MODEL, "fp-a",
        fresh_detections_by_photo=fresh, fresh_processed_photo_ids={pid},
    ) == {pid}
    # Without the fresh map the DB fallback sees the uncached rows.
    assert classify_preflight.get_classifier_run_cache_hits(db, [pid], MODEL, "fp-a") == set()


def test_cache_hits_fresh_contextual_weak_uses_top_megadetector_box(db):
    fid = _folder(db)
    top_cached = _photo(db, "top.jpg", fid)
    low_cached = _photo(db, "low.jpg", fid)

    def _weak_pair(pid, cache_top):
        top = _det(db, pid, "megadetector-v6", conf=0.15)
        low = _det(db, pid, "megadetector-v6", conf=0.1)
        foreign = _det(db, pid, "megadetector-v5", conf=0.9)
        _usable(db, top if cache_top else low)
        _usable(db, foreign)
        return [
            {"id": low, "detector_model": "megadetector-v6",
             "confidence": 0.1},
            {"id": foreign, "detector_model": "megadetector-v5",
             "confidence": 0.9},
            {"id": top, "detector_model": "megadetector-v6",
             "confidence": 0.15},
        ]

    fresh = {
        top_cached: _weak_pair(top_cached, True),
        low_cached: _weak_pair(low_cached, False),
    }
    hits = classify_preflight.get_classifier_run_cache_hits(
        db, [top_cached, low_cached], MODEL, "fp-a",
        contextual_weak_photo_ids={top_cached, low_cached},
        weak_confidence=0.05,
        fresh_detections_by_photo=fresh,
        fresh_processed_photo_ids={top_cached, low_cached},
    )
    assert hits == {top_cached}


def test_cache_hits_fresh_weak_photo_without_candidates_uses_db(db):
    fid = _folder(db)
    pid = _photo(db, "a.jpg", fid)
    _usable(db, _det(db, pid, "megadetector-v6", conf=0.1))
    assert classify_preflight.get_classifier_run_cache_hits(
        db, [pid], MODEL, "fp-a",
        contextual_weak_photo_ids=[pid], weak_confidence=0.05,
        fresh_detections_by_photo={pid: []},
        fresh_processed_photo_ids=[pid],
    ) == {pid}


def test_cache_hits_fresh_full_image_anchor_unless_confident_non_animal(db):
    fid = _folder(db)
    noise = _photo(db, "noise.jpg", fid)
    person = _photo(db, "person.jpg", fid)
    no_anchor = _photo(db, "no-anchor.jpg", fid)
    uncached_anchor = _photo(db, "uncached.jpg", fid)
    for pid in (noise, person):
        _usable(db, _det(db, pid, "full-image", conf=0))
    _det(db, uncached_anchor, "full-image", conf=0)

    fresh = {
        noise: [
            {"id": 1, "detector_model": "full-image", "confidence": 1.0,
             "category": "person"},
            {"detector_model": "megadetector-v6", "confidence": "bad",
             "category": "person"},
            {"detector_model": "megadetector-v6", "confidence": 0.1,
             "category": "vehicle"},
        ],
        person: [
            {"detector_model": "megadetector-v6",
             "detector_confidence": 0.9, "category": "person"},
        ],
        no_anchor: [],
        uncached_anchor: [],
    }
    ids = [noise, person, no_anchor, uncached_anchor]
    assert classify_preflight.get_classifier_run_cache_hits(
        db, ids, MODEL, "fp-a",
        fresh_detections_by_photo=fresh, fresh_processed_photo_ids=set(ids),
    ) == {noise}


def test_cache_hits_fresh_map_is_ignored_without_processed_ids(db):
    fid = _folder(db)
    pid = _photo(db, "a.jpg", fid)
    stale = _det(db, pid, "megadetector-v5", conf=0.9)
    fresh_id = _det(db, pid, "megadetector-v6", conf=0.9)
    _usable(db, fresh_id)
    fresh = {pid: [{"id": fresh_id, "detector_model": "megadetector-v6",
                    "confidence": 0.9}]}
    assert stale
    assert classify_preflight.get_classifier_run_cache_hits(
        db, [pid], MODEL, "fp-a", fresh_detections_by_photo=fresh,
    ) == set()
    assert classify_preflight.get_classifier_run_cache_hits(
        db, [pid], MODEL, "fp-a", fresh_processed_photo_ids={pid},
    ) == set()


def test_cache_hits_db_full_image_anchor_requires_consistent_detector_run(db):
    fid = _folder(db)
    consistent = _photo(db, "consistent.jpg", fid)
    torn = _photo(db, "torn.jpg", fid)
    empty_run = _photo(db, "empty.jpg", fid)
    blocked = _photo(db, "blocked.jpg", fid)
    for pid in (consistent, torn, empty_run, blocked):
        _usable(db, _det(db, pid, "full-image", conf=0))
    # consistent: a detector run with a surviving (below-floor) box.
    db.model_runs.record_detector_run(consistent, "megadetector-v6", 1)
    db.commit()
    _det(db, consistent, "megadetector-v6", conf=0.05)
    # torn: box_count > 0 but no megadetector-v6 rows remain.
    db.model_runs.record_detector_run(torn, "megadetector-v6", 2)
    db.model_runs.record_detector_run(empty_run, "megadetector-v6", 0)
    db.commit()
    # blocked: a confident non-animal box blocks the fallback.
    _det(db, blocked, "megadetector-v6", conf=0.9, category="vehicle")

    assert classify_preflight.get_classifier_run_cache_hits(
        db, [consistent, torn, empty_run, blocked], MODEL, "fp-a",
    ) == {consistent, empty_run}


def test_cache_hits_with_large_runtime_map(db):
    db.conn.setlimit(sqlite3.SQLITE_LIMIT_EXPR_DEPTH, 1000)
    fid = _folder(db)
    runtimes = {f"det-{i}": f"cls-{i}" for i in range(1200)}
    runtimes["permissive"] = None
    fresh = {}
    expected = set()
    for det_rt, cls_rt, hit in [
        ("det-1199", "cls-1199", True),
        ("det-0", "cls-1199", False),
        ("permissive", "any-runtime", True),
        ("unknown", "any-runtime", False),
    ]:
        pid = _photo(db, f"{det_rt}.jpg", fid)
        det = _det(db, pid, runtime_fingerprint=det_rt)
        _usable(db, det, runtime_fingerprint=cls_rt)
        fresh[pid] = [{"id": det, "confidence": 0.9}]
        if hit:
            expected.add(pid)

    assert classify_preflight.get_classifier_run_cache_hits(
        db, list(fresh), MODEL, "fp-a",
        fresh_detections_by_photo=fresh,
        fresh_processed_photo_ids=fresh,
        expected_classifier_runtime_by_detector_runtime=runtimes,
    ) == expected


def test_cache_hits_with_missing_detector_runtime(db):
    fid = _folder(db)
    fresh = {}
    for runtime in ("missing", "null"):
        pid = _photo(db, f"{runtime}.jpg", fid)
        det = _det(db, pid, runtime_fingerprint=runtime)
        _usable(db, det, runtime_fingerprint="cls")
        fresh[pid] = [{"id": det, "confidence": 0.9}]
    missing, literal_null = fresh

    # Model a nullable legacy runtime while keeping the current schema intact.
    db.conn.execute(
        "CREATE TEMP VIEW detections AS SELECT id, "
        "NULLIF(runtime_fingerprint, 'missing') AS runtime_fingerprint "
        "FROM main.detections"
    )
    for runtimes, expected in [
        ({None: None}, {missing}),
        ({None: "cls"}, {missing}),
        ({None: "stale", "null": "cls"}, {literal_null}),
    ]:
        assert classify_preflight.get_classifier_run_cache_hits(
            db, list(fresh), MODEL, "fp-a",
            fresh_detections_by_photo=fresh,
            fresh_processed_photo_ids=fresh,
            expected_classifier_runtime_by_detector_runtime=runtimes,
        ) == expected


def test_cache_hits_runtime_map_applies_to_every_branch(db):
    fid = _folder(db)
    normal = _photo(db, "normal.jpg", fid)
    weak = _photo(db, "weak.jpg", fid)
    anchor = _photo(db, "anchor.jpg", fid)
    fresh_photo = _photo(db, "fresh.jpg", fid)
    raw = _photo(db, "raw.jpg", fid)
    incomplete = _photo(db, "incomplete.jpg", fid)

    _usable(db, _det(db, normal, runtime_fingerprint="rt-det"),
            runtime_fingerprint="cls-old")
    _usable(db, _det(db, weak, "megadetector-v6", conf=0.1,
                     runtime_fingerprint="rt-det"),
            runtime_fingerprint="cls-old")
    _usable(db, _det(db, anchor, "full-image", conf=0,
                     runtime_fingerprint="rt-det"),
            runtime_fingerprint="cls-old")
    fresh_det = _det(db, fresh_photo, "megadetector-v6",
                     runtime_fingerprint="rt-det")
    _usable(db, fresh_det, runtime_fingerprint="cls-old")
    _usable(db, _det(db, raw), input_recipe="raw")
    _usable(db, _det(db, incomplete), runtime_fingerprint="incomplete")

    kwargs = dict(
        contextual_weak_photo_ids={weak}, weak_confidence=0.05,
        fresh_detections_by_photo={fresh_photo: [
            {"id": fresh_det, "detector_model": "megadetector-v6",
             "confidence": 0.9},
        ]},
        fresh_processed_photo_ids={fresh_photo},
    )
    ids = [normal, weak, anchor, fresh_photo, raw, incomplete]
    assert classify_preflight.get_classifier_run_cache_hits(
        db, ids, MODEL, "fp-a", **kwargs,
    ) == {normal, weak, anchor, fresh_photo}
    assert classify_preflight.get_classifier_run_cache_hits(
        db, ids, MODEL, "fp-a",
        expected_classifier_runtime_by_detector_runtime={},
        **kwargs,
    ) == {normal, weak, anchor, fresh_photo}
    assert classify_preflight.get_classifier_run_cache_hits(
        db, ids, MODEL, "fp-a",
        expected_classifier_runtime_by_detector_runtime={"rt-det": "cls-new"},
        **kwargs,
    ) == set()
    assert classify_preflight.get_classifier_run_cache_hits(
        db, ids, MODEL, "fp-a",
        expected_classifier_runtime_by_detector_runtime={
            "rt-det": "cls-old", "other-rt": None,
        },
        **kwargs,
    ) == {normal, weak, anchor, fresh_photo}
    assert classify_preflight.count_classifier_runs(
        db, ids, MODEL, "fp-a",
        expected_classifier_runtime_by_detector_runtime={"rt-det": None},
        **kwargs,
    ) == 4


# -- classify preflight: unclassifiable ---------------------------------------


def test_unclassifiable_db_path(db):
    fid = _folder(db)
    person_only = _photo(db, "person.jpg", fid)
    with_animal = _photo(db, "animal.jpg", fid)
    low_person = _photo(db, "low.jpg", fid)
    full_image_only = _photo(db, "full.jpg", fid)
    weak_foreign = _photo(db, "weak-foreign.jpg", fid)
    weak_mdv6 = _photo(db, "weak-mdv6.jpg", fid)

    _det(db, person_only, conf=0.9, category="person")
    _det(db, with_animal, conf=0.9, category="vehicle")
    _det(db, with_animal, conf=0.9)
    _det(db, low_person, conf=0.1, category="person")
    _det(db, full_image_only, "full-image", conf=1.0, category="person")
    for pid in (weak_foreign, weak_mdv6):
        _det(db, pid, conf=0.9, category="person")
    _det(db, weak_foreign, "megadetector-v5", conf=0.9)
    _det(db, weak_mdv6, "megadetector-v6", conf=0.1)

    filler = list(range(10_000, 10_000 + 1_100))
    result = classify_preflight.get_unclassifiable_photos(
        db, filler + [person_only, with_animal, low_person, full_image_only,
                  weak_foreign, weak_mdv6],
        contextual_weak_photo_ids={weak_foreign, weak_mdv6},
        weak_confidence=0.05,
    )
    assert result == {person_only, weak_foreign}

    _set_floor(db, 0.95)
    assert classify_preflight.get_unclassifiable_photos(db, [person_only]) == set()


def test_unclassifiable_fresh_path_without_processed_ids(db):
    fid = _folder(db)
    person = _photo(db, "person.jpg", fid)
    animal = _photo(db, "animal.jpg", fid)
    missing = _photo(db, "missing.jpg", fid)
    # DB rows are ignored on this path.
    _det(db, missing, conf=0.9, category="person")

    fresh = {
        person: [
            {"category": "animal", "confidence": "bad"},
            {"category": "animal", "confidence": 0.05},
            {"detector_model": "full-image", "category": "person",
             "confidence": 1.0},
            {"category": "person", "confidence": None},
            {"category": "person", "confidence": [1]},
            {"category": "person", "detector_confidence": 0.9},
        ],
        animal: [
            {"confidence": 0.9},
            {"category": "person", "confidence": 0.9},
        ],
    }
    assert classify_preflight.get_unclassifiable_photos(
        db, [person, animal, missing], fresh_detections_by_photo=fresh,
    ) == {person}


def test_unclassifiable_fresh_path_with_processed_ids(db):
    fid = _folder(db)
    person = _photo(db, "person.jpg", fid)
    no_person = _photo(db, "no-person.jpg", fid)
    unprocessed = _photo(db, "unprocessed.jpg", fid)
    weak_fresh = _photo(db, "weak-fresh.jpg", fid)
    weak_db = _photo(db, "weak-db.jpg", fid)

    _det(db, unprocessed, conf=0.9, category="person")
    _det(db, weak_db, conf=0.9, category="person")
    _det(db, weak_db, "megadetector-v5", conf=0.9)

    fresh = {
        person: [{"category": "person", "confidence": 0.9}],
        no_person: [{"detector_model": "full-image", "category": "person",
                     "confidence": 1.0}],
        weak_fresh: [
            {"detector_model": "megadetector-v6", "confidence": 0.1},
            {"category": "person", "confidence": 0.9},
        ],
        weak_db: [
            {"detector_model": "megadetector-v5", "confidence": 0.9},
            {"detector_model": "megadetector-v6", "confidence": "bad"},
            {"category": "person", "confidence": 0.9},
        ],
    }
    assert classify_preflight.get_unclassifiable_photos(
        db, [person, no_person, unprocessed, weak_fresh, weak_db],
        contextual_weak_photo_ids=[weak_fresh, weak_db],
        weak_confidence=0.05,
        fresh_detections_by_photo=fresh,
        fresh_processed_photo_ids=[person, no_person, weak_fresh, weak_db],
    ) == {person, unprocessed, weak_db}


# -- labels fingerprints ------------------------------------------------------


def test_labels_fingerprint_upsert_round_trip_and_commit(db):
    assert db.model_runs.get_labels_fingerprints() == []
    db.model_runs.upsert_labels_fingerprint("fp-a", "Birds", ["/a.txt"], 10,
                                 full_fingerprint="full-a")
    db.commit()
    reader = _reader(db)
    row = reader.execute(
        "SELECT * FROM labels_fingerprints WHERE fingerprint = 'fp-a'",
    ).fetchone()
    assert row["sources_json"] == json.dumps(["/a.txt"])
    assert not db.conn.in_transaction

    # A later write without the full digest keeps the stored one.
    db.model_runs.upsert_labels_fingerprint("fp-a", "Birds 2", ["/a.txt", "/b.txt"], 11)
    db.model_runs.upsert_labels_fingerprint("fp-b", None, None, None)
    db.commit()
    rows = sorted(db.model_runs.get_labels_fingerprints(), key=lambda r: r["fingerprint"])
    assert rows == [
        {"fingerprint": "fp-a", "full_fingerprint": "full-a",
         "display_name": "Birds 2", "sources": ["/a.txt", "/b.txt"],
         "label_count": 11},
        {"fingerprint": "fp-b", "full_fingerprint": None,
         "display_name": None, "sources": [], "label_count": None},
    ]
    assert reader.execute(
        "SELECT sources_json FROM labels_fingerprints WHERE fingerprint = 'fp-b'",
    ).fetchone()[0] == "[]"
    db.model_runs.upsert_labels_fingerprint("fp-a", "Birds 3", [], 1,
                                 full_fingerprint="full-a2")
    db.commit()
    assert [r["full_fingerprint"] for r in db.model_runs.get_labels_fingerprints()
            if r["fingerprint"] == "fp-a"] == ["full-a2"]
    reader.close()


@pytest.mark.parametrize("raw, expected", [
    (None, []),
    ("", []),
    ("{", []),
    ('["x"]', ["x"]),
    ('{"a": 1}', {"a": 1}),
])
def test_get_labels_fingerprints_tolerates_malformed_sources(db, raw, expected):
    db.conn.execute(
        "INSERT INTO labels_fingerprints (fingerprint, sources_json) VALUES (?, ?)",
        ("fp", raw),
    )
    db.conn.commit()
    assert db.model_runs.get_labels_fingerprints()[0]["sources"] == expected


# -- classify job: run lookups and cache coverage ------------------------------


def test_detector_source_identity_reads_hash_and_companion(db):
    pid = _photo(db, "a.jpg")
    db.conn.execute(
        "UPDATE photos SET file_hash = 'h1', companion_path = NULL WHERE id = ?",
        (pid,),
    )
    db.conn.commit()
    row = db.model_runs.detector_source_identity(pid)
    assert (row["file_hash"], row["companion_path"]) == ("h1", None)
    assert db.model_runs.detector_source_identity(pid + 999) is None


def test_detector_runtime_fingerprint_is_per_photo_and_model(db):
    pid = _photo(db, "a.jpg")
    db.model_runs.record_detector_run(pid, "megadetector-v6", 1, runtime_fingerprint="rt-md")
    db.model_runs.record_detector_run(pid, "full-image", 1, runtime_fingerprint="rt-full")
    db.commit()
    assert db.model_runs.detector_runtime_fingerprint(pid, "megadetector-v6") == "rt-md"
    assert db.model_runs.detector_runtime_fingerprint(pid, "full-image") == "rt-full"
    assert db.model_runs.detector_runtime_fingerprint(pid, "other") is None


def test_detector_runtime_fingerprints_are_distinct_per_chunk(db):
    fid = _folder(db)
    a, b, c = (_photo(db, f"{n}.jpg", fid) for n in "abc")
    db.model_runs.record_detector_run(a, "megadetector-v6", 1, runtime_fingerprint="rt-1")
    db.model_runs.record_detector_run(b, "megadetector-v6", 1, runtime_fingerprint="rt-1")
    db.model_runs.record_detector_run(b, "full-image", 1, runtime_fingerprint="rt-2")
    db.model_runs.record_detector_run(c, "megadetector-v6", 1, runtime_fingerprint="rt-3")
    db.commit()
    assert sorted(db.model_runs.detector_runtime_fingerprints([a, b])) == ["rt-1", "rt-2"]


def test_classifier_cache_run_filter_shapes():
    repo = ModelRunsRepository(
        None, auto_match_review_marker="AUTO",
    )
    filter_sql, filter_args, runtime_clause, runtime_args = (
        repo.classifier_cache_run_filter(None, None, set(), True)
    )
    assert filter_sql == " AND cr.input_recipe IS NULL"
    assert filter_args == [] and runtime_args == []
    assert runtime_clause == " AND cr.runtime_fingerprint != 'incomplete'"

    filter_sql, filter_args, runtime_clause, runtime_args = (
        repo.classifier_cache_run_filter(MODEL, "fp", {"rt"}, True)
    )
    assert filter_sql.endswith(
        " AND cr.classifier_model = ? AND cr.labels_fingerprint = ?"
    )
    assert filter_args == [MODEL, "fp"]
    assert "cr.runtime_fingerprint IN (?)" in runtime_clause
    assert "OR cr.runtime_fingerprint = 'legacy'" in runtime_clause
    assert runtime_clause.endswith(" AND cr.runtime_fingerprint != 'incomplete'")
    assert runtime_args == ["rt", "AUTO"]

    _sql, _args, strict_clause, _rargs = repo.classifier_cache_run_filter(
        None, None, {"rt"}, False,
    )
    assert "'legacy'" not in strict_clause


def test_cache_coverage_counts_and_covering_identities(db):
    fid = _folder(db)
    a, b = _photo(db, "a.jpg", fid), _photo(db, "b.jpg", fid)
    det_a = _det(db, a)
    _det(db, b)  # classifiable, uncovered
    _det(db, b, conf=0.05)  # below the floor: not classifiable
    _usable(db, det_a, "fp-a")
    run_filter = db.model_runs.classifier_cache_run_filter(None, None, set(), True)
    assert db.model_runs.cache_coverage_counts([a, b], run_filter, 0.2) == (2, 1, 2)
    identities = [
        (r["m"], r["fp"]) for r in db.model_runs.covering_classifier_identities(
            [a, b], run_filter, 0.2,
        )
    ]
    assert identities == [(MODEL, "fp-a")]


def test_covering_identities_count_runs_with_stored_output_only(db):
    """A run covers when it stored predictions or a match-score summary.

    A completed run that matched nothing keeps only its
    ``classifier_match_scores`` row; it covers the detection and names its
    label set. A torn run with neither does not, and neither does a
    RAW-recipe run, which never satisfies the normal-image cache.
    """
    fid = _folder(db)
    a, b, c = (_photo(db, f"{n}.jpg", fid) for n in "abc")
    det_a, det_b, det_c = _det(db, a), _det(db, b), _det(db, c)
    db.model_runs.record_classifier_run(det_a, MODEL, "fp-no-match", 0)
    db.model_runs.record_classifier_match_score(det_a, MODEL, "fp-no-match", 0.04)
    db.model_runs.record_classifier_run(det_b, MODEL, "fp-torn", 0)
    db.commit()
    _pred(db, det_c, "fp-recipe")
    db.model_runs.record_classifier_run(
        det_c, MODEL, "fp-recipe", 1, input_recipe="raw-recipe",
    )
    db.commit()
    run_filter = db.model_runs.classifier_cache_run_filter(None, None, set(), True)

    assert db.model_runs.cache_coverage_counts([a, b, c], run_filter, 0.2) == (3, 1, 3)
    identities = [
        (r["m"], r["fp"]) for r in db.model_runs.covering_classifier_identities(
            [a, b, c], run_filter, 0.2,
        )
    ]
    assert identities == [(MODEL, "fp-no-match")]
    assert not list(db.model_runs.covering_classifier_identities([a], run_filter, 0.95))


def test_release_incomplete_classifier_run_needs_stored_output_and_leaves_commit(db):
    pid = _photo(db, "a.jpg")
    det = _det(db, pid)
    db.model_runs.record_classifier_run(
        det, MODEL, "fp-a", 1, runtime_fingerprint="incomplete",
    )
    db.commit()
    db.model_runs.release_incomplete_classifier_run(det, MODEL, "fp-a")
    run = "SELECT runtime_fingerprint FROM classifier_runs WHERE detection_id = ?"
    assert db.conn.execute(run, (det,)).fetchone()[0] == "incomplete"

    _pred(db, det, "fp-a")
    db.model_runs.release_incomplete_classifier_run(det, MODEL, "fp-a")
    assert db.conn.execute(run, (det,)).fetchone()[0] == "legacy"
    assert db.in_transaction
    reader = _reader(db)
    try:
        assert reader.execute(run, (det,)).fetchone()[0] == "incomplete"
    finally:
        reader.close()
    db.commit()


def test_classify_job_reaches_model_runs_through_the_accessor():
    """``classify_job`` runs no SQL of its own; its run reads live here."""
    from pathlib import Path

    import classify_job

    source = "\n".join(
        path.read_text(encoding="utf-8")
        for path in sorted(Path(classify_job.__file__).parent.glob("*.py"))
    )
    for name in (
        "detector_source_identity", "detector_runtime_fingerprint",
        "detector_runtime_fingerprints", "classifier_cache_run_filter",
        "cache_coverage_counts", "covering_classifier_identities",
        "release_incomplete_classifier_run",
    ):
        assert f"model_runs.{name}(" in source, name
    tree = ast.parse(source)
    assert not [
        node.lineno for node in ast.walk(tree)
        if isinstance(node, ast.Attribute) and node.attr == "conn"
    ]


# -- structure ----------------------------------------------------------------

_REMOVED_MODEL_RUN_WRAPPERS = (
    "record_detector_run",
    "get_global_detection_stats",
    "get_detector_run_photo_ids",
    "record_classifier_run",
    "record_classifier_match_score",
    "has_classifier_match_score",
    "get_unscored_current_prediction_runs",
    "get_match_scores_for_photo",
    "get_current_prediction_detector_confidences",
    "get_classifier_runs_for_photo",
    "get_classifier_run_keys",
    "get_classifier_run_key_gate",
    "get_labels_fingerprints",
    "upsert_labels_fingerprint",
)

# In ``services/classify_preflight.py``: the classify preflight reads resolve
# the workspace's detector floor first.
_PREFLIGHT_FUNCTIONS = (
    "get_classifier_run_cache_hits",
    "get_unclassifiable_photos",
)


def _self_attrs(fn_obj):
    source = textwrap.dedent(inspect.getsource(fn_obj))
    fn = ast.parse(source).body[0]
    return {
        node.attr
        for node in ast.walk(fn)
        if isinstance(node, ast.Attribute)
        and isinstance(node.value, ast.Name)
        and node.value.id == "self"
    }


def test_model_runs_is_a_fresh_repository_on_the_connection_per_access(db):
    """``db.model_runs`` builds a new repository each time, never a cached one.

    Every model-run table is catalog-wide, so it needs no workspace.
    """
    first, second = db.model_runs, db.model_runs
    assert isinstance(first, ModelRunsRepository)
    assert first is not second
    assert first.conn is db.conn
    assert first.auto_match_review_marker == AUTO_MATCH_REVIEW_MARKER
    assert db.model_runs.get_global_detection_stats() == {"photo_count": 0, "model_count": 0}


def test_accessor_writes_never_commit(db, monkeypatch):
    det = _det(db, _photo(db, "a.jpg"))
    db.model_runs.get_classifier_run_keys(det)  # an access before the patch
    commits = []
    real = db_module.commit_with_retry

    def recording(conn, *args, **kwargs):
        commits.append(conn)
        return real(conn, *args, **kwargs)

    monkeypatch.setattr(db_module, "commit_with_retry", recording)
    db.model_runs.record_classifier_run(det, MODEL, "fp-a", 1)
    assert commits == []
    assert db.conn.in_transaction
    db.commit()


def test_model_runs_has_no_forwarding_wrappers_on_database():
    """The domain is reached through ``db.model_runs``; Database keeps no aliases."""
    for name in _REMOVED_MODEL_RUN_WRAPPERS:
        assert not hasattr(Database, name), f"Database.{name} came back; call db.model_runs"
    accessor = Database.__dict__["model_runs"]
    assert isinstance(accessor, property)
    attrs = _self_attrs(accessor.fget)
    assert "_model_runs_repository" in attrs
    assert "conn" not in attrs


def _db_attrs(fn_obj):
    """Attributes a service function reads off its ``db`` argument."""
    source = textwrap.dedent(inspect.getsource(fn_obj))
    fn = ast.parse(source).body[0]
    return {
        node.attr
        for node in ast.walk(fn)
        if isinstance(node, ast.Attribute)
        and isinstance(node.value, ast.Name)
        and node.value.id == "db"
    }


@pytest.mark.parametrize("name", _PREFLIGHT_FUNCTIONS)
def test_preflight_function_delegates_to_repository(name):
    attrs = _db_attrs(getattr(classify_preflight, name))
    assert "conn" not in attrs, (
        f"classify_preflight.{name} touches db.conn; move the SQL to ModelRunsRepository"
    )
    assert "model_runs" in attrs, (
        f"classify_preflight.{name} no longer delegates to ModelRunsRepository"
    )
    assert not hasattr(Database, name), f"Database.{name} came back"


def test_pin_check_is_bound_into_the_detection_writes():
    """The detection writes take the pin check from ``db.model_runs`` as a callback."""
    source = textwrap.dedent(inspect.getsource(detection_store.write_detection_batch))
    assert "is_pinned=db.model_runs.detector_run_is_pinned" in source
    assert not hasattr(Database, "detector_run_is_pinned")


def test_count_classifier_runs_composes_the_cache_hits():
    source = textwrap.dedent(inspect.getsource(classify_preflight.count_classifier_runs))
    fn = ast.parse(source).body[0]
    called = {
        node.func.id for node in ast.walk(fn)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
    }
    assert "conn" not in _db_attrs(classify_preflight.count_classifier_runs)
    assert "get_classifier_run_cache_hits" in called
    assert not hasattr(Database, "count_classifier_runs")


@pytest.mark.parametrize("name", [
    "get_classifier_run_cache_hits", "get_unclassifiable_photos",
])
def test_preflight_reads_config_through_the_facade(name):
    """The workspace floor comes from ``Database.get_effective_config``."""
    assert "get_effective_config" in _db_attrs(getattr(classify_preflight, name))


def test_repository_imports_no_db_code():
    import repositories.model_runs as module

    tree = ast.parse(inspect.getsource(module))
    imported = {
        alias.name.split(".")[0]
        for node in ast.walk(tree) if isinstance(node, ast.Import)
        for alias in node.names
    } | {
        node.module.split(".")[0]
        for node in ast.walk(tree) if isinstance(node, ast.ImportFrom)
    }
    assert "db" not in imported


def test_record_classifier_match_score_keeps_the_background_match(db):
    """The run's best background-prompt score rides with its match summary
    and reads back through the per-photo rows; a run without prompts leaves
    both NULL rather than inventing a low score."""
    photo_id = _photo(db, "bg.jpg")
    det = _det(db, photo_id)
    db.model_runs.record_classifier_match_score(
        det, MODEL, "fp-a", 0.41, score_kind="cosine",
        background_score=0.27, background_prompt="leaves",
    )
    db.commit()
    (row,) = db.model_runs.get_match_scores_for_photo(photo_id)
    assert (row["background_score"], row["background_prompt"]) == (0.27, "leaves")

    db.model_runs.record_classifier_match_score(det, MODEL, "fp-a", 0.5, score_kind="cosine")
    db.commit()
    (row,) = db.model_runs.get_match_scores_for_photo(photo_id)
    assert (row["max_match_score"], row["background_score"], row["background_prompt"]) == (0.5, None, None)


@pytest.mark.parametrize("fresh", [False, True])
@pytest.mark.parametrize("bypass", [False, True])
def test_classification_counts_only_pending_regions_in_partial_flocks(db, fresh, bypass):
    fid = _folder(db)
    pid = _photo(db, "flock.jpg", fid)
    _set_floor(db, 0.5)
    ids = [_det(db, pid) for _ in range(5)]
    _usable(db, ids[0])
    _usable(db, ids[2])
    detections = [{"id": i, "confidence": 0.9} for i in ids]
    detections += [
        {"id": _det(db, pid, conf=0.1), "confidence": 0.1},
        {"id": _det(db, pid, category="person"), "confidence": 0.9, "category": "person"},
    ]
    if fresh:
        _det(db, pid)  # stale row excluded by this detector pass
    extra = {}
    hits = classify_preflight.get_classifier_run_cache_hits(
        db, [pid], MODEL, "fp-a", extra_regions=extra, bypass_cache=bypass,
        fresh_detections_by_photo={pid: detections} if fresh else None,
        fresh_processed_photo_ids={pid} if fresh else None,
    )
    assert hits == set()
    assert extra == {pid: 4 if bypass else 2}
