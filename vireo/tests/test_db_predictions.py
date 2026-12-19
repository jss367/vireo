"""Behavior pins for the predictions domain of ``Database``.

The tests go through the public ``Database`` façade only, so they hold
whether the SQL lives in ``db.py`` or in ``repositories/predictions.py``.
They pin prediction storage (normalize-on-write, INSERT OR IGNORE re-use,
fingerprint / match-score backfill, refreshed outputs), the per-workspace
review state (absence == pending, preserved manual decisions, the auto-match
marker), the ``_commit=False`` nested-transaction seams of the review
mutators, commit visibility and ``commit_with_retry`` routing, chunking,
workspace scoping and lazy active-workspace resolution, and that
composition (``get_effective_config``, ``build_query_from_rules``,
``accept_prediction``) still routes through the façade so monkeypatches take
effect.
"""

import ast
import contextlib
import inspect
import sqlite3
import textwrap

import pytest
from db import AUTO_MATCH_REVIEW_MARKER, Database
from services import photo_ingest, review_decisions, workspace_folders
from signature_contract import calling_signature


def _visible(db, sql, params=()):
    """Rows as a second connection sees them (i.e. committed)."""
    with contextlib.closing(sqlite3.connect(db._db_path)) as conn:
        return [tuple(r) for r in conn.execute(sql, params).fetchall()]


def _trace(db):
    statements = []
    db.conn.set_trace_callback(statements.append)
    return statements


def _review(db, pred_id, ws=None):
    ws = db._active_workspace_id if ws is None else ws
    row = db.conn.execute(
        "SELECT status, individual, group_id, vote_count, total_votes "
        "FROM prediction_review WHERE prediction_id = ? AND workspace_id = ?",
        (pred_id, ws),
    ).fetchone()
    return tuple(row) if row else None


def _det(db, pid, conf=0.9, model="md", x=0.1):
    return db.detections.save(
        pid,
        [{"box": {"x": x, "y": 0.1, "w": 0.5, "h": 0.5}, "confidence": conf,
          "category": "animal"}],
        model,
    )[0]


def _pred_id(db, det, species, model="m1", fp="fp1"):
    return db.conn.execute(
        "SELECT id FROM predictions WHERE detection_id = ? AND classifier_model = ? "
        "AND labels_fingerprint = ? AND species IS ?",
        (det, model, fp, species),
    ).fetchone()[0]


@pytest.fixture
def cat(db, tmp_path, monkeypatch):
    import config as cfg

    monkeypatch.setattr(cfg, "CONFIG_PATH", str(tmp_path / "config.json"))
    ws = db._active_workspace_id
    fid = workspace_folders.add_folder(db, "/pred", name="pred")
    other_folder = workspace_folders.add_folder(db, "/elsewhere", name="elsewhere", link_to_workspace=False)
    photos = [photo_ingest.add_photo(db, fid, f"p{i}.jpg", ".jpg", 10 + i, float(i)) for i in range(4)]
    outside = photo_ingest.add_photo(db, other_folder, "out.jpg", ".jpg", 99, 9.0)
    return {"ws": ws, "fid": fid, "p": photos, "outside": outside}


# -- add_prediction ------------------------------------------------------------------------


def test_add_prediction_requires_detection(db, cat):
    with pytest.raises(ValueError, match="non-null detection_id"):
        db.predictions.add(None, "Robin", 0.5, "m1")
        db.commit()


def test_add_prediction_stores_normalized_output_and_commits(db, cat):
    det = _det(db, cat["p"][0])
    db.predictions.add(
        det, "Swinhoe’s White-eye", 0.7, "m1", category="match",
        taxonomy={"kingdom": "K", "phylum": "P", "class": "C", "order": "O",
                  "family": "F", "genus": "G", "scientific_name": "S", "taxon_id": 7},
        labels_fingerprint="fp1", labels_fingerprint_full="full", match_score=3.5,
    )
    db.commit()
    assert not db.conn.in_transaction
    assert _visible(
        db,
        "SELECT species, confidence, category, taxonomy_kingdom, taxonomy_genus, "
        "scientific_name, source_taxon_id, match_score, labels_fingerprint_full "
        "FROM predictions",
    ) == [("Swinhoe's White-eye", 0.7, "match", "K", "G", "S", 7, 3.5, "full")]
    # Pending default: no review row (absence == pending).
    assert db.conn.execute("SELECT COUNT(*) FROM prediction_review").fetchone()[0] == 0
    # A label that normalizes to empty keeps its raw spelling.
    db.predictions.add(det, "’", 0.1, "m1", labels_fingerprint="fp1")
    db.commit()
    assert _pred_id(db, det, "’")


def test_add_prediction_pending_needs_no_workspace(db, cat):
    det = _det(db, cat["p"][0])
    db.set_active_workspace(None)
    db.predictions.add(det, "Robin", 0.5, "m1")
    db.commit()
    with pytest.raises(RuntimeError):
        db.predictions.add(det, "Robin", 0.5, "m1", status="accepted")
        db.commit()


def test_add_prediction_reuse_backfills_without_overwriting(db, cat):
    det = _det(db, cat["p"][0])
    db.predictions.add(det, "Robin", 0.5, "m1", labels_fingerprint="fp1")
    db.predictions.add(det, "Robin", 0.9, "m1", labels_fingerprint="fp1",
                      labels_fingerprint_full="full-1", match_score=1.0)
    db.predictions.add(det, "Robin", 0.9, "m1", labels_fingerprint="fp1",
                      labels_fingerprint_full="full-2", match_score=2.0)
    db.commit()
    row = db.conn.execute(
        "SELECT confidence, labels_fingerprint_full, match_score FROM predictions"
    ).fetchone()
    assert tuple(row) == (0.5, "full-1", 1.0)
    db.predictions.add(det, "Robin", 0.9, "m1", labels_fingerprint="fp1",
                      match_score=4.0, from_fresh_inference=True)
    db.commit()
    assert db.conn.execute("SELECT match_score FROM predictions").fetchone()[0] == 4.0
    assert db.conn.execute("SELECT COUNT(*) FROM predictions").fetchone()[0] == 1


def test_add_prediction_refresh_output_keeps_id_and_clears_alternative(db, cat):
    det = _det(db, cat["p"][0])
    db.predictions.add(det, "Robin", 0.5, "m1", labels_fingerprint="fp1",
                      status="alternative")
    db.commit()
    pid = _pred_id(db, det, "Robin")
    db.predictions.add(det, "Robin", 0.8, "m1", category="change",
                      taxonomy={"genus": "Turdus"}, labels_fingerprint="fp1",
                      refresh_output=True, group_id="g", vote_count=2, total_votes=3,
                      individual='{"Robin": 2}')
    db.commit()
    assert _pred_id(db, det, "Robin") == pid
    row = db.conn.execute(
        "SELECT confidence, category, taxonomy_genus FROM predictions WHERE id = ?",
        (pid,),
    ).fetchone()
    assert tuple(row) == (0.8, "change", "Turdus")
    assert _review(db, pid) == ("pending", '{"Robin": 2}', "g", 2, 3)
    # A refresh with no burst clears the old metadata (plain overwrite).
    db.predictions.add(det, "Robin", 0.8, "m1", labels_fingerprint="fp1",
                      refresh_output=True)
    db.commit()
    assert _review(db, pid) == ("pending", None, None, None, None)


def test_add_prediction_review_state_coalesces(db, cat):
    det = _det(db, cat["p"][0])
    db.predictions.add(det, "Robin", 0.5, "m1", group_id="g1", vote_count=3,
                      total_votes=4, individual='{"Robin": 3}')
    db.commit()
    pid = _pred_id(db, det, "Robin", fp="legacy")
    assert _review(db, pid) == ("pending", '{"Robin": 3}', "g1", 3, 4)
    db.predictions.add(det, "Robin", 0.5, "m1", status="accepted")
    db.commit()
    assert _review(db, pid) == ("accepted", '{"Robin": 3}', "g1", 3, 4)
    assert not db.conn.in_transaction


@pytest.mark.parametrize("status", ["accepted", "rejected"])
def test_add_prediction_preserves_manual_decisions(db, cat, status):
    det = _det(db, cat["p"][0])
    db.predictions.add(det, "Robin", 0.5, "m1", status=status)
    db.commit()
    pid = _pred_id(db, det, "Robin", fp="legacy")
    db.predictions.add(det, "Robin", 0.5, "m1", status="pending", group_id="g",
                      preserve_manual_review=True)
    db.commit()
    assert _review(db, pid)[:3] == (status, None, None)
    assert not db.conn.in_transaction
    # refresh_output keeps the decision but recomputes burst membership,
    # dropping the auto-match marker.
    db.predictions.add(det, "Robin", 0.5, "m1", refresh_output=True, group_id="g2",
                      vote_count=1, total_votes=1, individual=AUTO_MATCH_REVIEW_MARKER)
    db.commit()
    assert _review(db, pid) == (status, None, "g2", 1, 1)


def test_add_prediction_overrides_auto_match_review(db, cat):
    det = _det(db, cat["p"][0])
    db.predictions.add(det, "Robin", 0.5, "m1", status="accepted",
                      individual=AUTO_MATCH_REVIEW_MARKER)
    db.commit()
    pid = _pred_id(db, det, "Robin", fp="legacy")
    db.predictions.add(det, "Robin", 0.5, "m1", status="pending", group_id="g",
                      preserve_manual_review=True)
    db.commit()
    assert _review(db, pid)[:3] == ("pending", AUTO_MATCH_REVIEW_MARKER, "g")


def test_retain_prediction_candidates(db, cat):
    det = _det(db, cat["p"][0])
    for sp in ("Robin", "Swinhoe's White-eye", "Old"):
        db.predictions.add(det, sp, 0.5, "m1", labels_fingerprint="fp1")
        db.commit()
    db.predictions.add(det, "Other fp", 0.5, "m1", labels_fingerprint="fp2")
    db.predictions.retain_candidates(det, "m1", "fp1",
                                    ["Robin", "Swinhoe’s White-eye"])
    db.commit()
    assert not db.conn.in_transaction
    assert sorted(r[0] for r in _visible(db, "SELECT species FROM predictions")) == [
        "Other fp", "Robin", "Swinhoe's White-eye",
    ]


# -- reconcile / clear ---------------------------------------------------------------------


def test_reconcile_match_review_state(db, cat, monkeypatch):
    import db as dbmod

    commits = []
    real = dbmod.commit_with_retry
    monkeypatch.setattr(dbmod, "commit_with_retry",
                        lambda conn, *a, **k: commits.append(conn) or real(conn, *a, **k))
    det = _det(db, cat["p"][0])
    db.predictions.add(det, "Robin", 0.5, "m1", category="match", status="accepted",
                      individual=AUTO_MATCH_REVIEW_MARKER, labels_fingerprint="fp1")
    db.commit()
    pid = _pred_id(db, det, "Robin")
    commits.clear()
    db.predictions.reconcile_match_review_state(det, "m1", "fp1", "Missing", "new")
    db.commit()
    assert commits == []
    db.predictions.reconcile_match_review_state(det, "m1", "fp1", "Robin", "match")
    db.commit()
    assert _review(db, pid)[0] == "accepted"
    assert commits == []  # the caller's ``db.commit()`` committed it
    db.predictions.reconcile_match_review_state(det, "m1", "fp1", "Robin", "match", auto_accept=False)
    db.commit()
    assert _review(db, pid) is None
    db.predictions.add(det, "Robin", 0.5, "m1", status="accepted",
                      individual=AUTO_MATCH_REVIEW_MARKER, labels_fingerprint="fp1")
    db.predictions.reconcile_match_review_state(det, "m1", "fp1", "Robin", "new")
    db.commit()
    assert _review(db, pid) is None
    assert db.conn.execute("SELECT category FROM predictions WHERE id = ?",
                           (pid,)).fetchone()[0] == "new"
    assert not db.conn.in_transaction


def test_reconcile_keeps_manual_accept_and_normalizes_species(db, cat):
    det = _det(db, cat["p"][0])
    db.predictions.add(det, "Say's phoebe", 0.5, "m1", category="match",
                      status="accepted", labels_fingerprint="fp1")
    db.commit()
    pid = _pred_id(db, det, "Say's phoebe")
    db.predictions.reconcile_match_review_state(det, "m1", "fp1", "Say’s phoebe", "change")
    db.commit()
    assert _review(db, pid)[0] == "accepted"
    assert db.conn.execute("SELECT category FROM predictions").fetchone()[0] == "change"


def _seed_runs(db, det, model="m1", fp="fp1"):
    db.conn.execute(
        "INSERT INTO classifier_runs (detection_id, classifier_model, labels_fingerprint) "
        "VALUES (?, ?, ?)", (det, model, fp))
    db.conn.execute(
        "INSERT INTO classifier_match_scores (detection_id, classifier_model, "
        "labels_fingerprint) VALUES (?, ?, ?)", (det, model, fp))


def test_clear_predictions_filters_and_run_keys(db, cat):
    p0, p1 = cat["p"][:2]
    d0, d1 = _det(db, p0), _det(db, p1)
    dout = _det(db, cat["outside"])
    for det in (d0, d1, dout):
        db.predictions.add(det, "Robin", 0.5, "m1", labels_fingerprint="fp1")
        db.predictions.add(det, "Robin", 0.5, "m1", labels_fingerprint="fp2")
        db.predictions.add(det, "Robin", 0.5, "m2", labels_fingerprint="fp1")
        db.commit()
        _seed_runs(db, det)
        _seed_runs(db, det, fp="fp2")
    db.conn.commit()
    db.predictions.clear(model="m1", labels_fingerprint="fp1", collection_photo_ids=[p0])
    db.commit()
    assert not db.conn.in_transaction
    left = _visible(db, "SELECT detection_id, classifier_model, labels_fingerprint "
                        "FROM predictions ORDER BY 1, 2, 3")
    assert (d0, "m1", "fp1") not in left
    assert (d1, "m1", "fp1") in left and (dout, "m1", "fp1") in left
    runs = _visible(db, "SELECT detection_id, labels_fingerprint FROM classifier_runs")
    assert (d0, "fp1") not in runs and (d0, "fp2") in runs
    scores = _visible(db, "SELECT detection_id, labels_fingerprint FROM classifier_match_scores")
    assert (d0, "fp1") not in scores and (d0, "fp2") in scores
    # clear_run_keys=False keeps the runs but still drops the match scores.
    db.predictions.clear(model="m2", clear_run_keys=False)
    db.commit()
    assert not db.conn.in_transaction
    assert (d1, "m2") not in _visible(db, "SELECT detection_id, classifier_model FROM predictions")
    assert (d1, "fp1") in _visible(db, "SELECT detection_id, labels_fingerprint FROM classifier_runs")
    # No filters: every workspace-visible row goes, the other folder's stay.
    db.predictions.clear()
    db.commit()
    left = _visible(db, "SELECT DISTINCT detection_id FROM predictions")
    assert left == [(dout,)]
    assert _visible(db, "SELECT DISTINCT detection_id FROM classifier_runs") == [(dout,)]


def test_clear_predictions_chunks_photo_ids(db, cat):
    p0 = cat["p"][0]
    db.predictions.add(_det(db, p0), "Robin", 0.5, "m1")
    db.commit()
    statements = _trace(db)
    db.predictions.clear(collection_photo_ids=list(range(10_000, 10_800)) + [p0])
    db.commit()
    db.conn.set_trace_callback(None)
    distinct = list(dict.fromkeys(s.strip() for s in statements))
    assert len([s for s in distinct if s.startswith("DELETE FROM predictions")]) == 2
    assert len([s for s in distinct if s.startswith("DELETE FROM classifier_runs")]) == 2
    assert db.conn.execute("SELECT COUNT(*) FROM predictions").fetchone()[0] == 0


# -- reads ---------------------------------------------------------------------------------


def test_prediction_states(db, cat, monkeypatch):
    p0, p1, p2, p3 = cat["p"]
    assert db.predictions.get_states([]) == {}
    d0 = _det(db, p0, conf=0.9)
    _det(db, p1, conf=0.05)
    db.conn.execute(
        "INSERT INTO detector_runs (photo_id, detector_model) VALUES (?, 'md'), (?, 'md')",
        (p0, p1))
    db.conn.execute(
        "INSERT INTO classifier_runs (detection_id, classifier_model, labels_fingerprint) "
        "VALUES (?, 'm1', 'fp1')", (d0,))
    from repositories.predictions import PredictionRepository

    seen = []
    real = PredictionRepository.effective_config
    monkeypatch.setattr(PredictionRepository, "effective_config",
                        lambda self: seen.append(1) or dict(real(self), classifier_confidence=0.3))
    states = db.predictions.get_states([p0, p1, p2, p0])
    assert seen == [1]
    assert list(states) == [p0, p1, p2]
    assert states[p0] == {"detector_ran": True, "detection_count": 1,
                          "classifier_ran": True, "threshold": 0.3}
    assert states[p1] == {"detector_ran": True, "detection_count": 0,
                          "classifier_ran": False, "threshold": 0.3}
    assert states[p2]["detector_ran"] is False


def test_get_predictions_filters(db, cat, monkeypatch):
    p0, p1 = cat["p"][:2]
    d0, d1 = _det(db, p0), _det(db, p1)
    db.predictions.add(d0, "Robin", 0.5, "m1", labels_fingerprint="fp1")
    db.predictions.add(d0, "Sparrow", 0.9, "m2", labels_fingerprint="fp1",
                      status="accepted")
    db.predictions.add(d1, "Jay", 0.7, "m1", labels_fingerprint="fp1")
    db.predictions.add(_det(db, cat["outside"]), "Hidden", 0.99, "m1")
    db.commit()
    rows = db.predictions.get_rows()
    assert [r["species"] for r in rows] == ["Sparrow", "Jay", "Robin"]
    assert rows[0]["status"] == "accepted" and rows[0]["model"] == "m2"
    assert [r["species"] for r in db.predictions.get_rows(model="m1")] == ["Jay", "Robin"]
    assert [r["species"] for r in db.predictions.get_rows(status="pending")] == ["Jay", "Robin"]
    assert [r["species"] for r in db.predictions.get_rows(photo_ids=[p1, p1])] == ["Jay"]


def test_get_predictions_latest_fingerprint_only(db, cat):
    det = _det(db, cat["p"][0])
    db.predictions.add(det, "Old", 0.9, "m1", labels_fingerprint="old")
    db.predictions.add(det, "New", 0.2, "m1", labels_fingerprint="new")
    db.commit()
    db.conn.execute("UPDATE predictions SET created_at = '2030-01-01' WHERE species = 'New'")
    assert [r["species"] for r in db.predictions.get_rows()] == ["New"]


@pytest.mark.parametrize("floor", [None, 0.8])
@pytest.mark.parametrize("scope", ["workspace", "photo", "chunked"])
def test_get_predictions_detector_floor_and_current_labels(db, cat, floor, scope):
    """Only current, eligible rows surface; cached rows reappear when lowered."""
    pid = cat["p"][0]
    threshold = 0.2 if floor is None else floor
    if floor is not None:
        db.workspaces.update(cat["ws"], config_overrides={"detector_confidence": floor})
        db.commit()
    high = _det(db, pid, conf=0.9, model="md-high")
    boundary = _det(db, pid, conf=threshold, model="md-boundary")
    low = _det(db, pid, conf=0.1, model="md-low")
    full = _det(db, pid, conf=0.0, model="full-image")
    for det, species, confidence, fingerprint in [
        (high, "Old", 0.99, "old"),
        (high, "Current", 0.6, "new"),
        (boundary, "Boundary", 0.7, "new"),
        (low, "Hidden", 0.95, "new"),
        (full, "Full Image", 0.8, "new"),
    ]:
        db.predictions.add(det, species, confidence, "m1", labels_fingerprint=fingerprint)
        db.commit()
    # All inserts can share a timestamp: the larger id must break the tie.
    db.conn.execute("UPDATE predictions SET created_at = '2026-01-01'")
    db.commit()
    photo_ids = {
        "workspace": None,
        "photo": [pid],
        "chunked": list(range(10_000, 10_800)) + [pid],
    }[scope]
    assert [r["species"] for r in db.predictions.get_rows(photo_ids=photo_ids)] == [
        "Full Image", "Boundary", "Current",
    ]
    db.workspaces.update(cat["ws"], config_overrides={"detector_confidence": 0})
    db.commit()
    assert [r["species"] for r in db.predictions.get_rows(photo_ids=photo_ids)] == [
        "Hidden", "Full Image", "Boundary", "Current",
    ]


def test_get_predictions_chunks_and_resorts(db, cat):
    p0, p1 = cat["p"][:2]
    db.predictions.add(_det(db, p0), "Low", 0.2, "m1")
    db.predictions.add(_det(db, p1), "High", 0.8, "m1")
    db.commit()
    db.conn.execute("UPDATE predictions SET confidence = NULL WHERE species = 'Low'")
    ids = [p0] + list(range(10_000, 10_800)) + [p1]
    statements = _trace(db)
    rows = db.predictions.get_rows(photo_ids=ids)
    db.conn.set_trace_callback(None)
    assert [r["species"] for r in rows] == ["High", "Low"]
    assert len([s for s in dict.fromkeys(statements) if "FROM predictions pr" in s]) == 2


def test_get_predictions_by_id_tests_each_photos_visibility(db, cat):
    """An id list is scoped by a per-photo test, never by joining the view.

    The view is a UNION, so joining it builds every photo the workspace can
    see once per chunk; Review passes every photo of its queue. A photo in an
    unlinked folder stays out, and a per-photo grant brings it in.
    """
    p0 = cat["p"][0]
    db.predictions.add(_det(db, p0), "Robin", 0.5, "m1")
    db.predictions.add(_det(db, cat["outside"]), "Hidden", 0.99, "m1")
    db.commit()
    ids = [cat["outside"], p0]
    statements = _trace(db)
    assert [r["species"] for r in db.predictions.get_rows(photo_ids=ids)] == ["Robin"]
    db.conn.set_trace_callback(None)
    queries = [s for s in statements if "FROM predictions pr" in s]
    assert queries and not any("photo_workspace_visibility" in s for s in queries)

    db.photo_visibility.grant(cat["ws"], [cat["outside"]])
    db.commit()
    assert [r["species"] for r in db.predictions.get_rows(photo_ids=ids)] == ["Hidden", "Robin"]
    assert [r["species"] for r in db.predictions.get_rows()] == ["Hidden", "Robin"]


def test_get_predictions_by_id_binds_every_filter_in_order(db, cat):
    """Model, status and rules still bind to their own placeholders."""
    p0, p1 = cat["p"][:2]
    d0 = _det(db, p0)
    db.predictions.add(d0, "Robin", 0.5, "m1", labels_fingerprint="fp1")
    db.predictions.add(d0, "Sparrow", 0.9, "m2", labels_fingerprint="fp1", status="accepted")
    db.predictions.add(_det(db, p1), "Jay", 0.95, "m1", labels_fingerprint="fp1")
    db.predictions.add(_det(db, cat["outside"]), "Hidden", 0.99, "m1")
    db.commit()
    ids = [p0, p1, cat["outside"]]
    rules = [{"field": "prediction_confidence", "op": ">=", "value": 0.8}]

    def species(**filters):
        return [r["species"] for r in db.predictions.get_rows(photo_ids=ids, **filters)]

    assert species() == ["Jay", "Sparrow", "Robin"]
    assert species(model="m1") == ["Jay", "Robin"]
    assert species(status="accepted") == ["Sparrow"]
    assert species(rules=rules) == ["Jay", "Sparrow"]
    assert species(rules=rules, model="m1", status="pending") == ["Jay"]
    for filters in ({}, {"model": "m1"}, {"status": "accepted"}, {"rules": rules}):
        by_id = db.predictions.get_rows(photo_ids=ids, **filters)
        whole = db.predictions.get_rows(**filters)
        assert [tuple(r) for r in by_id] == [tuple(r) for r in whole]


def test_get_predictions_rules_route_through_facade(db, cat, monkeypatch):
    p0, p1 = cat["p"][:2]
    db.predictions.add(_det(db, p0), "Robin", 0.5, "m1")
    db.predictions.add(_det(db, p1), "Jay", 0.9, "m1")
    db.commit()
    from repositories.collections import CollectionRepository

    calls = []
    real_build = CollectionRepository.build_query_from_rules
    monkeypatch.setattr(CollectionRepository, "build_query_from_rules",
                        lambda self, rules, **kw: calls.append(("build", rules, kw))
                        or real_build(self, rules, **kw))
    import repositories.predictions as predictions_module

    real_relax = predictions_module.relax_negated_prediction_leaves
    monkeypatch.setattr(predictions_module, "relax_negated_prediction_leaves",
                        lambda rules: calls.append(("relax", rules)) or real_relax(rules))
    real_filter = predictions_module.filter_prediction_rows_by_rules
    monkeypatch.setattr(predictions_module, "filter_prediction_rows_by_rules",
                        lambda rows, rules, collections: calls.append(("filter", len(rows)))
                        or real_filter(rows, rules, collections))
    rules = [{"field": "prediction_confidence", "op": ">=", "value": 0.8}]
    rows = db.predictions.get_rows(rules=rules)
    assert [r["species"] for r in rows] == ["Jay"]
    assert [c[0] for c in calls] == ["relax", "build", "filter"]
    assert calls[1][2] == {"row_scoped": True}


def test_prediction_reads_require_workspace(db):
    db.set_active_workspace(None)
    for call in (
        lambda: db.predictions.get_rows(),
        lambda: db.predictions.get_group("g"),
        lambda: db.predictions.get_existing_photo_ids("m1"),
        lambda: db.predictions.get_top_for_photo(1),
        lambda: db.predictions.get_for_photo(1, "m1"),
        lambda: review_decisions.update_prediction_status(db, 1, "accepted"),
        lambda: review_decisions.update_predictions_status_by_photo(db, 1, "accepted"),
        lambda: review_decisions.ungroup_prediction(db, 1),
        lambda: db.predictions.clear(),
        lambda: db.predictions.clear_group_info(1, "m1"),
        lambda: db.predictions.update_group_info(1, "m1", "g", 1, 1, None),
        lambda: review_decisions.accept_subject_species(db, 1),
        lambda: db.predictions.reconcile_match_review_state(1, "m1", "fp", "x", "new"),
    ):
        with pytest.raises(RuntimeError):
            call()
    # Empty inputs return before resolving the workspace.
    assert db.predictions.get_states([]) == {}
    assert db.predictions.get_top_confidences([]) == {}


def test_group_predictions_with_alternatives(db, cat):
    p0, p1 = cat["p"][:2]
    d0, d1 = _det(db, p0), _det(db, p1)
    assert db.predictions.get_group("g1") == []
    db.predictions.add(d0, "Robin", 0.9, "m1", group_id="g1", labels_fingerprint="fp1")
    db.predictions.add(d0, "Thrush", 0.3, "m1", status="alternative", labels_fingerprint="fp1")
    db.predictions.add(d0, "Stale", 0.2, "m1", status="alternative", labels_fingerprint="fp0")
    db.predictions.add(d1, "Robin", 0.8, "m1", group_id="g1", labels_fingerprint="fp1")
    db.commit()
    db.conn.execute("UPDATE photos SET quality_score = ? WHERE id = ?", (0.9, p1))
    db.conn.execute("UPDATE photos SET quality_score = ? WHERE id = ?", (0.1, p0))
    rows = db.predictions.get_group("g1")
    assert [r["photo_id"] for r in rows] == [p1, p0]
    assert rows[1]["alternatives"] == [{"species": "Thrush", "confidence": 0.3}]
    assert rows[0]["alternatives"] == []


def test_existing_prediction_photo_ids(db, cat):
    p0, p1 = cat["p"][:2]
    db.predictions.add(_det(db, p0), "Robin", 0.5, "m1", labels_fingerprint="fp1")
    db.predictions.add(_det(db, p1), "Robin", 0.5, "m1", labels_fingerprint="fp2")
    db.predictions.add(_det(db, cat["outside"]), "Robin", 0.5, "m1", labels_fingerprint="fp1")
    db.commit()
    assert db.predictions.get_existing_photo_ids("m1") == {p0, p1}
    assert db.predictions.get_existing_photo_ids("m1", "fp1") == {p0}
    assert db.predictions.get_existing_photo_ids("m2") == set()


def test_top_prediction_for_photo(db, cat):
    p0 = cat["p"][0]
    high = _det(db, p0, conf=0.9, x=0.1, model="md-a")
    low = _det(db, p0, conf=0.1, x=0.6, model="md-b")
    db.predictions.add(high, "Robin", 0.6, "m1", taxonomy={"scientific_name": "T. m."})
    db.predictions.add(low, "Hawk", 0.95, "m1")
    db.commit()
    top = db.predictions.get_top_for_photo(p0)
    # Provenance rides along so readers can tell a guessed binomial from evidence.
    # The last three say which higher-scored guess a location pick displaced: none here.
    assert tuple(top) == ("Hawk", None, 0.95, low, "m1", "legacy", None, None, None, None)
    top = db.predictions.get_top_for_photo(p0, min_detector_confidence=0.5)
    assert tuple(top) == ("Robin", "T. m.", 0.6, high, "m1", "legacy", None, None, None, None)
    assert db.predictions.get_top_for_photo(cat["p"][1]) is None


def test_top_prediction_confidences(db, cat, monkeypatch):
    p0, p1 = cat["p"][:2]
    db.predictions.add(_det(db, p0), "Robin", 0.6, "m1")
    db.commit()
    from repositories.collections import CollectionRepository

    calls = []
    real = CollectionRepository.top_prediction_confidence_params
    monkeypatch.setattr(CollectionRepository, "top_prediction_confidence_params",
                        lambda self: calls.append(1) or real(self))
    got = db.predictions.get_top_confidences([p0, p1])
    assert calls == [1]
    assert got == {p0: pytest.approx(0.6)}
    statements = _trace(db)
    db.predictions.get_top_confidences([p0] + list(range(10_000, 10_800)))
    db.conn.set_trace_callback(None)
    assert len([s for s in dict.fromkeys(statements) if "p.id IN (" in s]) == 2


def test_top_unrejected_predictions_by_photo(db, cat):
    p0, p1, p2, p3 = cat["p"]
    det = _det(db, p0)
    db.predictions.add(det, "Robin", 0.99, "m1", labels_fingerprint="old")
    db.predictions.add(det, "Jay", 0.7, "m1", labels_fingerprint="new")
    db.predictions.add(det, "Wren", 0.8, "m1", labels_fingerprint="new")
    db.commit()
    jay = _pred_id(db, det, "Jay", fp="new")
    wren = _pred_id(db, det, "Wren", fp="new")
    review_decisions.update_prediction_status(db, wren, "rejected")
    review_decisions.set_review_status(db, jay, cat["ws"], "reviewed", group_id="g")
    # Another workspace's rejection does not hide a row here.
    other = db.create_workspace("Other")
    db.commit()
    review_decisions.set_review_status(db, jay, other, "rejected")

    tie = _det(db, p1)
    db.predictions.add(tie, "Hawk", 0.5, "m1")
    db.predictions.add(tie, "Kite", 0.5, "m1")
    db.commit()
    kite = _pred_id(db, tie, "Kite", fp="legacy")

    only_rejected = _det(db, p2)
    db.predictions.add(only_rejected, "Owl", 0.9, "m1")
    db.commit()
    review_decisions.update_prediction_status(db, _pred_id(db, only_rejected, "Owl", fp="legacy"), "rejected")

    # Not filtered by workspace visibility.
    db.predictions.add(_det(db, cat["outside"]), "Crow", 0.4, "m1")
    db.commit()

    got = db.predictions.top_unrejected_by_photo([p0, p1, p2, p3, cat["outside"]])
    assert set(got) == {p0, p1, cat["outside"]}
    assert dict(got[p0]) == {
        "photo_id": p0, "detection_id": det, "id": jay, "species": "Jay",
        "confidence": 0.7, "classifier_model": "m1", "group_id": "g",
        "status": "reviewed",
        # The region evidence ``species_memberships`` ranks subjects by; no
        # match summary was recorded for this run.
        "detector_confidence": 0.9, "detector_model": "md",
        "max_match_score": None, "background_score": None, "score_kind": None,
        # Its place in the photo's primary-subject order, and the box: its
        # dimensions for the frame-spanning rule, its position for
        # ``species_presence`` to test against the photo's crop.
        "subject_rank": 1, "subject_chosen": 0,
        "box_x": 0.1, "box_y": 0.1, "box_w": 0.5, "box_h": 0.5,
        # The higher-scored guess a location pick put this one ahead of: none.
        "displaced_species": None, "displaced_confidence": None, "displaced_model": None,
    }
    # Equal confidence: the higher id wins.
    assert got[p1]["id"] == kite
    assert (got[p1]["status"], got[p1]["group_id"]) == ("pending", None)
    assert got[cat["outside"]]["species"] == "Crow"

    statements = _trace(db)
    padded = list(range(10_000, 10_800)) + [p1]
    assert set(db.predictions.top_unrejected_by_photo(padded)) == {p1}
    db.conn.set_trace_callback(None)
    assert len([s for s in dict.fromkeys(statements) if "d.photo_id IN" in s]) == 2


def test_top_unrejected_predictions_by_detection_keeps_every_subject(db, cat):
    """A photo with two subjects keeps each subject's top prediction, most
    confident first, instead of only the photo's single top species."""
    p0, p1 = cat["p"][:2]
    teal_det, wigeon_det = db.detections.save(
        p0,
        [{"box": {"x": x, "y": 0.1, "w": 0.3, "h": 0.3}, "confidence": 0.9,
          "category": "animal"} for x in (0.1, 0.6)],
        "md",
    )
    db.predictions.add(teal_det, "Green-winged Teal", 0.9, "m1")
    db.predictions.add(teal_det, "Mallard", 0.3, "m1")
    db.predictions.add(wigeon_det, "American Wigeon", 0.8, "m1")
    db.predictions.add(wigeon_det, "Gadwall", 0.85, "m1")
    db.commit()
    review_decisions.update_prediction_status(
        db, _pred_id(db, wigeon_det, "Gadwall", fp="legacy"), "rejected",
    )
    db.predictions.add(_det(db, p1), "Robin", 0.5, "m1")
    db.commit()

    got = db.predictions.top_unrejected_by_detection([p0, p1])
    assert [(r["detection_id"], r["species"]) for r in got[p0]] == [
        (teal_det, "Green-winged Teal"), (wigeon_det, "American Wigeon"),
    ]
    assert [r["species"] for r in got[p1]] == ["Robin"]
    # The per-photo read is each photo's first subject.
    assert db.predictions.top_unrejected_by_photo([p0])[p0]["id"] == got[p0][0]["id"]
    assert db.predictions.top_unrejected_by_detection([]) == {}


def test_top_unrejected_predictions_by_photo_workspace_resolution(db, cat):
    db.set_active_workspace(None)
    assert db.predictions.top_unrejected_by_photo([]) == {}
    with pytest.raises(RuntimeError):
        db.predictions.top_unrejected_by_photo([cat["p"][0]])


def test_prediction_for_photo(db, cat):
    p0 = cat["p"][0]
    det = _det(db, p0)
    db.predictions.add(det, "Robin", 0.6, "m1", labels_fingerprint="fp1")
    db.commit()
    assert tuple(db.predictions.get_for_photo(p0, "m1")) == ("Robin", 0.6, det)
    assert tuple(db.predictions.get_for_photo(p0, "m1", "fp1")) == ("Robin", 0.6, det)
    assert db.predictions.get_for_photo(p0, "m1", "fp2") is None
    assert db.predictions.get_for_photo(cat["outside"], "m1") is None


def test_inspector_predictions_for_photo(db, cat):
    p0 = cat["p"][0]
    ws = cat["ws"]
    high = _det(db, p0, conf=0.9, x=0.1, model="md-a")
    low = _det(db, p0, conf=0.1, x=0.6, model="md-b")
    full = _det(db, p0, conf=1.0, model="full-image")
    db.predictions.add(high, "Old Robin", 0.99, "m1", labels_fingerprint="fp-old")
    db.predictions.add(high, "Robin", 0.6, "m1", labels_fingerprint="fp-new",
                      taxonomy={"scientific_name": "T. m."})
    db.predictions.add(high, "Wren", 0.7, "m2", labels_fingerprint="fp-x")
    db.predictions.add(low, "Hawk", 0.95, "m1", labels_fingerprint="fp-new")
    db.predictions.add(full, "Heron", 0.8, "m1", labels_fingerprint="fp-new")
    db.commit()
    robin = _pred_id(db, high, "Robin", fp="fp-new")
    review_decisions.set_review_status(db, robin, ws, "accepted", individual="Bob", group_id="g1")
    other_ws = db.create_workspace("Other")
    db.commit()
    wren = _pred_id(db, high, "Wren", model="m2", fp="fp-x")
    review_decisions.set_review_status(db, wren, other_ws, "rejected")

    rows = db.predictions.inspector_rows_for_photo(p0, db.active_workspace_id, 0.5)
    # Latest label set per (detection, model), real detections at or above
    # the floor, best first; review state comes from the active workspace.
    assert [(r["species"], r["model"], r["status"]) for r in rows] == [
        ("Wren", "m2", "pending"), ("Robin", "m1", "accepted"),
    ]
    robin_row = rows[1]
    assert (robin_row["individual"], robin_row["group_id"]) == ("Bob", "g1")
    assert (robin_row["scientific_name"], robin_row["labels_fingerprint"]) == ("T. m.", "fp-new")
    assert robin_row["detector_confidence"] == 0.9
    assert rows[0]["vote_count"] is None

    assert [r["species"] for r in db.predictions.inspector_rows_for_photo(p0, db.active_workspace_id, 0.0)] == [
        "Hawk", "Wren", "Robin",
    ]
    db.set_active_workspace(None)
    assert {r["status"] for r in db.predictions.inspector_rows_for_photo(p0, db.active_workspace_id, 0.5)} == {"pending"}
    assert db.predictions.inspector_rows_for_photo(cat["p"][1], db.active_workspace_id, 0.0) == []


# -- review mutators leave the commit to the caller ----------------------------------------


def test_update_prediction_status_leaves_commit_to_caller(db, cat):
    det = _det(db, cat["p"][0])
    db.predictions.add(det, "Robin", 0.5, "m1")
    db.commit()
    pid = _pred_id(db, det, "Robin", fp="legacy")
    review_decisions.update_prediction_status(db, pid, "rejected")
    assert db.conn.in_transaction
    assert _visible(db, "SELECT COUNT(*) FROM prediction_review") == [(0,)]
    db.conn.commit()
    with db.transaction():
        review_decisions.update_prediction_status(db, pid, "accepted")
    assert not db.conn.in_transaction
    assert _visible(db, "SELECT status FROM prediction_review") == [("accepted",)]


def test_update_predictions_status_by_photo_leaves_commit_to_caller(db, cat):
    p0 = cat["p"][0]
    d0 = _det(db, p0, x=0.1, model="md-a")
    d1 = _det(db, p0, x=0.6, model="md-b")
    db.predictions.add(d0, "Robin", 0.5, "m1")
    db.predictions.add(d1, "Jay", 0.5, "m1", status="accepted")
    db.commit()
    db.conn.commit()
    review_decisions.update_predictions_status_by_photo(db, p0, "rejected")
    assert db.conn.in_transaction
    assert _visible(db, "SELECT status FROM prediction_review") == [("accepted",)]
    db.conn.commit()
    with db.transaction():
        review_decisions.update_predictions_status_by_photo(db, p0, "reviewed")
    assert not db.conn.in_transaction
    assert sorted(_visible(db, "SELECT status FROM prediction_review")) == [
        ("reviewed",), ("reviewed",)]


def test_ungroup_prediction_leaves_commit_to_caller(db, cat):
    det = _det(db, cat["p"][0])
    db.predictions.add(det, "Robin", 0.5, "m1", group_id="g1")
    db.commit()
    pid = _pred_id(db, det, "Robin", fp="legacy")
    db.conn.commit()
    review_decisions.ungroup_prediction(db, pid)
    assert db.conn.in_transaction
    assert _visible(db, "SELECT group_id FROM prediction_review") == [("g1",)]
    db.conn.rollback()
    with db.transaction():
        review_decisions.ungroup_prediction(db, pid)
    assert not db.conn.in_transaction
    assert _visible(db, "SELECT group_id FROM prediction_review") == [(None,)]


def test_review_status_get_and_set(db, cat):
    det = _det(db, cat["p"][0])
    db.predictions.add(det, "Robin", 0.5, "m1")
    db.commit()
    pid = _pred_id(db, det, "Robin", fp="legacy")
    other = db.create_workspace("Other")
    db.commit()
    assert db.predictions.get_review_status(pid, cat["ws"]) == "pending"
    review_decisions.set_review_status(db, pid, other, "accepted", individual="i", group_id="g")
    assert db.conn.in_transaction  # the caller commits
    review_decisions.set_review_status(db, pid, other, "rejected")
    assert db.predictions.get_review_status(pid, other) == "rejected"
    assert _review(db, pid, other) == ("rejected", "i", "g", None, None)
    assert db.predictions.get_review_status(pid, cat["ws"]) == "pending"


@pytest.mark.parametrize("fp", [None, "fp1"])
def test_group_info_update_and_clear(db, cat, monkeypatch, fp):
    import db as dbmod

    commits = []
    real = dbmod.commit_with_retry
    monkeypatch.setattr(dbmod, "commit_with_retry",
                        lambda conn, *a, **k: commits.append(1) or real(conn, *a, **k))
    det = _det(db, cat["p"][0])
    db.predictions.add(det, "Robin", 0.8, "m1", labels_fingerprint="fp1")
    db.predictions.add(det, "Thrush", 0.9, "m1", labels_fingerprint="fp1",
                      status="alternative")
    db.commit()
    primary = _pred_id(db, det, "Robin")
    commits.clear()
    db.predictions.update_group_info(det, "m1", "g1", 2, 3, '{"Robin": 2}',
                                    labels_fingerprint=fp)
    db.commit()
    assert commits == []  # the repository never commits
    assert not db.conn.in_transaction
    assert _review(db, primary) == ("pending", '{"Robin": 2}', "g1", 2, 3)
    db.predictions.clear_group_info(det, "m1", labels_fingerprint=fp)
    db.commit()
    assert commits == []
    assert _review(db, primary) == ("pending", None, None, None, None)
    # No matching primary: nothing written, nothing committed.
    db.predictions.update_group_info(det, "m9", "g", 1, 1, None, labels_fingerprint=fp)
    db.predictions.clear_group_info(det, "m9", labels_fingerprint=fp)
    db.commit()
    assert commits == []


def test_clear_group_info_never_inserts(db, cat):
    det = _det(db, cat["p"][0])
    db.predictions.add(det, "Robin", 0.8, "m1")
    db.predictions.clear_group_info(det, "m1")
    db.commit()
    assert db.conn.execute("SELECT COUNT(*) FROM prediction_review").fetchone()[0] == 0


# -- legacy burst repair -------------------------------------------------------------------


# -- accepts -------------------------------------------------------------------------------


def test_accept_prediction_leaves_commit_to_caller_and_rolls_back_with_its_unit(db, cat, monkeypatch):
    p0 = cat["p"][0]
    det = _det(db, p0)
    db.predictions.add(det, "Robin", 0.9, "m1")
    db.commit()
    pid = _pred_id(db, det, "Robin", fp="legacy")
    db.conn.commit()
    result = review_decisions.accept_prediction(db, pid)
    assert result["accepted_prediction_ids"] == [pid]
    assert db.conn.in_transaction
    assert _visible(db, "SELECT COUNT(*) FROM photo_keywords") == [(0,)]
    db.conn.rollback()

    def boom(*a, **k):
        raise RuntimeError("tag failed")

    from repositories.keyword_provenance import KeywordProvenanceRepository

    monkeypatch.setattr(KeywordProvenanceRepository, "tag", boom)
    with pytest.raises(RuntimeError, match="tag failed"), db.transaction():
        review_decisions.accept_prediction(db, pid)
    assert not db.conn.in_transaction
    assert _visible(db, "SELECT COUNT(*) FROM prediction_review") == [(0,)]


def test_accept_subject_species(db, cat, monkeypatch):
    p0 = cat["p"][0]
    det = _det(db, p0)
    db.predictions.add(det, "Robin", 0.9, "m1", labels_fingerprint="fp1")
    db.predictions.add(det, "robin ", 0.7, "m2", labels_fingerprint="fp1")
    db.predictions.add(det, "Robin", 0.6, "m3", labels_fingerprint="fp1",
                      status="rejected")
    db.predictions.add(det, "Jay", 0.5, "m1", labels_fingerprint="fp1")
    db.commit()
    top = _pred_id(db, det, "Robin")
    calls = []
    real = review_decisions.accept_prediction
    monkeypatch.setattr(review_decisions, "accept_prediction",
                        lambda d, pid, **kw: calls.append((pid, kw)) or real(d, pid, **kw))
    result = review_decisions.accept_subject_species(db, top)
    assert db.conn.in_transaction
    assert [kw for _, kw in calls] == [
        {"photo_ids": [p0], "prediction_ids": [pid]} for pid, _ in calls
    ]
    assert result["photo_id"] == p0
    assert result["prediction_ids"][0] == top
    assert len(result["prediction_ids"]) == 2
    db.conn.commit()
    assert review_decisions.accept_subject_species(db, 999_999) is None
    # A prediction on a photo outside the workspace is not a target.
    out_det = _det(db, cat["outside"])
    db.predictions.add(out_det, "Robin", 0.9, "m1")
    db.commit()
    assert review_decisions.accept_subject_species(db, _pred_id(db, out_det, "Robin", fp="legacy")) is None


def test_accept_subject_species_rolls_back(db, cat, monkeypatch):
    det = _det(db, cat["p"][0])
    db.predictions.add(det, "Robin", 0.9, "m1")
    db.commit()
    pid = _pred_id(db, det, "Robin", fp="legacy")
    db.conn.commit()

    def boom(*a, **k):
        db.conn.execute("INSERT INTO db_meta (key, value) VALUES ('probe', '1')")
        raise RuntimeError("accept failed")

    monkeypatch.setattr(review_decisions, "accept_prediction", boom)
    with pytest.raises(RuntimeError, match="accept failed"), db.transaction():
        review_decisions.accept_subject_species(db, pid)
    assert not db.conn.in_transaction
    assert db.meta.get("probe") is None
    with pytest.raises(RuntimeError, match="accept failed"):
        review_decisions.accept_subject_species(db, pid)
    assert db.conn.in_transaction
    db.conn.rollback()


def test_accept_subject_species_no_accept(db, cat, monkeypatch):
    det = _det(db, cat["p"][0])
    db.predictions.add(det, "Robin", 0.9, "m1")
    db.commit()
    pid = _pred_id(db, det, "Robin", fp="legacy")
    monkeypatch.setattr(review_decisions, "accept_prediction",
                        lambda _db, pid, **kw: {"accepted_prediction_ids": [], "affected": []})
    assert review_decisions.accept_subject_species(db, pid) is None
    assert not db.conn.in_transaction


def test_decided_statuses_are_pinned():
    assert Database.DECIDED_PREDICTION_STATUSES == ("accepted", "rejected", "reviewed")


# -- prediction-decision reads ------------------------------------------------------------


def _scope_preds(db, photo_id, species, model="m1", fp="fp1", x=0.1):
    """One detection carrying a prediction per species in one label set."""
    det = _det(db, photo_id, x=x)
    ids = []
    for name in species:
        db.predictions.add(det, name, 0.5, model, labels_fingerprint=fp)
        db.commit()
        ids.append(_pred_id(db, det, name, model=model, fp=fp))
    return det, ids


def test_decision_row_and_status(db, cat):
    det, (pid,) = _scope_preds(db, cat["p"][0], ["Robin"])
    other = db.create_workspace("Other")
    db.commit()
    review_decisions.set_review_status(db, pid, other, "accepted", group_id="other-g")

    row = db.predictions.get_decision_row(pid)
    assert dict(row) == {
        "id": pid, "species": "Robin", "detection_id": det, "model": "m1",
        "labels_fingerprint": "fp1", "photo_id": cat["p"][0],
        "group_id": None, "status": "pending",
    }
    assert db.predictions.current_status(pid) == "pending"

    review_decisions.set_review_status(db, pid, cat["ws"], "rejected", group_id="g")
    row = db.predictions.get_decision_row(pid)
    assert (row["status"], row["group_id"]) == ("rejected", "g")
    assert db.predictions.current_status(pid) == "rejected"

    assert db.predictions.get_decision_row(987_654) is None
    assert db.predictions.current_status(987_654) is None
    assert db.conn.in_transaction  # set_review_status leaves the commit to the caller
    db.conn.rollback()


def test_predictions_by_id_keeps_superseded_rows_and_votes(db, cat):
    det = _det(db, cat["p"][0])
    db.predictions.add(det, "Robin", 0.5, "m1", labels_fingerprint="old")
    db.predictions.add(det, "Robin", 0.6, "m1", labels_fingerprint="new",
                      group_id="g", individual="Robin")
    db.commit()
    old = _pred_id(db, det, "Robin", fp="old")
    new = _pred_id(db, det, "Robin", fp="new")
    rows = {r["id"]: r for r in db.predictions.get_rows_by_ids([old, new, 987_654])}
    assert set(rows) == {old, new}
    assert rows[new]["photo_id"] == cat["p"][0]
    assert rows[new]["model"] == "m1"
    assert (rows[new]["group_id"], rows[new]["individual"]) == ("g", "Robin")
    assert (rows[old]["group_id"], rows[old]["individual"]) == (None, None)
    assert db.predictions.get_rows_by_ids([]) == []


def test_decided_and_superseded_prediction_ids(db, cat):
    det = _det(db, cat["p"][0])
    db.predictions.add(det, "Robin", 0.5, "m1", labels_fingerprint="old")
    db.predictions.add(det, "Robin", 0.5, "m1", labels_fingerprint="new")
    db.predictions.add(det, "Jay", 0.5, "m2", labels_fingerprint="old")
    db.commit()
    old = _pred_id(db, det, "Robin", fp="old")
    new = _pred_id(db, det, "Robin", fp="new")
    jay = _pred_id(db, det, "Jay", model="m2", fp="old")
    # m2 has only the one label set, so its row is current.
    assert db.predictions.superseded_ids([old, new, jay]) == {old}

    review_decisions.update_prediction_status(db, old, "accepted")
    review_decisions.update_prediction_status(db, new, "alternative")
    review_decisions.update_prediction_status(db, jay, "reviewed")
    other = db.create_workspace("Other")
    db.commit()
    review_decisions.set_review_status(db, new, other, "rejected")
    assert db.predictions.decided_ids([old, new, jay]) == {old, jay}
    assert db.predictions.decided_ids([]) == set()
    assert db.predictions.superseded_ids([]) == set()

    # Chunked under SQLite's variable limit.
    statements = _trace(db)
    padded = list(range(1_000_000, 1_000_900)) + [old]
    assert db.predictions.decided_ids(padded) == {old}
    assert db.predictions.superseded_ids(padded) == {old}
    db.conn.set_trace_callback(None)
    assert len([s for s in dict.fromkeys(statements)
                if "FROM prediction_review" in s]) == 2


def test_out_of_workspace_prediction_ids(db, cat):
    _, (inside,) = _scope_preds(db, cat["p"][0], ["Robin"])
    _, (outside,) = _scope_preds(db, cat["outside"], ["Robin"])
    assert db.predictions.out_of_workspace_ids([inside, outside]) == {outside}
    assert db.predictions.out_of_workspace_ids([]) == set()


def test_prediction_photo_ids_in_id_order_and_stops_early(db, cat):
    _, (a,) = _scope_preds(db, cat["p"][1], ["Robin"])
    _, (b,) = _scope_preds(db, cat["p"][0], ["Jay"])
    got = db.predictions.photo_ids_by_prediction([b, 987_654, a])
    assert list(got.items()) == [(a, cat["p"][1]), (b, cat["p"][0])]

    statements = _trace(db)
    payload = [a, b] + list(range(1_000_000, 1_000_900))
    assert db.predictions.photo_ids_by_prediction(payload) == {a: cat["p"][1], b: cat["p"][0]}
    assert len([s for s in dict.fromkeys(statements) if "pr.id IN" in s]) == 2
    statements.clear()
    # Two photos in the first chunk already exceed the bound: stop there.
    assert len(db.predictions.photo_ids_by_prediction(payload, stop_after_photos=1)) == 2
    db.conn.set_trace_callback(None)
    assert len([s for s in dict.fromkeys(statements) if "pr.id IN" in s]) == 1


def test_non_alternative_predictions_for_photos(db, cat):
    p0, p1 = cat["p"][0], cat["p"][1]
    _, (lead, runner_up) = _scope_preds(db, p0, ["Robin", "Jay"])
    _, (plain,) = _scope_preds(db, p1, ["Wren"])
    review_decisions.update_prediction_status(db, runner_up, "alternative")
    review_decisions.set_review_status(db, lead, cat["ws"], "pending", group_id="g")
    rows = db.predictions.non_alternative_rows_for_photos([p1, p0])
    assert [(r["id"], r["photo_id"], bool(r["in_group"])) for r in rows] == [
        (lead, p0, True), (plain, p1, False),
    ]


def test_scope_review_statuses(db, cat):
    det, (pick, sib, unreviewed) = _scope_preds(
        db, cat["p"][0], ["Robin", "Jay", "Wren"],
    )
    db.predictions.add(det, "Robin", 0.5, "m1", labels_fingerprint="fp2")
    db.commit()
    other_set = _pred_id(db, det, "Robin", fp="fp2")
    review_decisions.update_prediction_status(db, pick, "rejected")
    review_decisions.update_prediction_status(db, sib, "accepted")
    review_decisions.update_prediction_status(db, other_set, "accepted")
    rows = db.predictions.scope_review_statuses([pick])
    assert sorted((r["pick_id"], r["prediction_id"], r["status"]) for r in rows) == [
        (pick, pick, "rejected"), (pick, sib, "accepted"),
    ]
    assert unreviewed not in {r["prediction_id"] for r in rows}


def test_prediction_scope_and_sibling_reads(db, cat):
    det, (lead, alt, decided, pending) = _scope_preds(
        db, cat["p"][0], ["Robin", "Jay", "Wren", "Crow"],
    )
    db.predictions.add(det, "Robin", 0.5, "m1", labels_fingerprint="fp2")
    db.commit()
    other_set = _pred_id(db, det, "Robin", fp="fp2")
    review_decisions.update_prediction_status(db, alt, "alternative")
    review_decisions.update_prediction_status(db, decided, "rejected")
    review_decisions.update_prediction_status(db, other_set, "alternative")

    scope = db.predictions.get_scope(lead)
    assert tuple(scope) == (det, "m1", "fp1")
    assert db.predictions.get_scope(987_654) is None

    assert sorted(db.predictions.open_scope_sibling_ids(*scope, [lead])) == sorted(
        [alt, pending]
    )
    assert db.predictions.open_scope_sibling_ids(*scope, [lead, alt]) == [pending]
    assert db.predictions.alternative_sibling_ids(*scope, lead) == [alt]
    assert db.predictions.alternative_sibling_ids(*scope, alt) == []


def test_prediction_statuses_with_supersession(db, cat):
    det = _det(db, cat["p"][0])
    db.predictions.add(det, "Robin", 0.5, "m1", labels_fingerprint="old")
    db.predictions.add(det, "Robin", 0.5, "m1", labels_fingerprint="new")
    db.commit()
    old = _pred_id(db, det, "Robin", fp="old")
    new = _pred_id(db, det, "Robin", fp="new")
    review_decisions.update_prediction_status(db, new, "accepted")
    rows = {
        r["prediction_id"]: (r["photo_id"], r["status"], bool(r["is_superseded"]))
        for r in db.predictions.statuses_with_supersession([old, new])
    }
    assert rows == {
        old: (cat["p"][0], "pending", True),
        new: (cat["p"][0], "accepted", False),
    }


def test_burst_group_members(db, cat):
    ws = cat["ws"]
    _, (lead,) = _scope_preds(db, cat["p"][0], ["Robin"])
    _, (member,) = _scope_preds(db, cat["p"][1], ["Robin"])
    _, (decided,) = _scope_preds(db, cat["p"][2], ["Robin"])
    _, (other_model,) = _scope_preds(db, cat["p"][3], ["Robin"], model="m2")
    _, (hidden,) = _scope_preds(db, cat["outside"], ["Robin"])
    review_decisions.set_review_status(db, lead, ws, "pending", group_id="g")
    review_decisions.set_review_status(db, member, ws, "pending", group_id="g")
    review_decisions.set_review_status(db, decided, ws, "rejected", group_id="g")
    review_decisions.set_review_status(db, other_model, ws, "pending", group_id="g")
    review_decisions.set_review_status(db, hidden, ws, "pending", group_id="g")
    rows = db.predictions.burst_group_members("g", "m1", lead)
    assert [(r["id"], r["photo_id"], r["status"]) for r in rows] == [
        (member, cat["p"][1], "pending"), (decided, cat["p"][2], "rejected"),
    ]


def test_count_workspace_predictions_counts_visible_photos_only(db, cat):
    assert db.predictions.count_in_workspace() == 0
    _scope_preds(db, cat["p"][0], ["Robin", "Wren"])
    _scope_preds(db, cat["p"][1], ["Robin"], model="m2")
    _scope_preds(db, cat["outside"], ["Robin"])
    assert db.predictions.count_in_workspace() == 3
    db.set_active_workspace(None)
    with pytest.raises(RuntimeError, match="No active workspace"):
        db.predictions.count_in_workspace()


# -- classify job (db.predictions) --------------------------------------------------------


def test_replace_row_upserts_raw_output_without_committing(db, cat):
    det = _det(db, cat["p"][0])
    tax = {"kingdom": "K", "genus": "G", "scientific_name": "S", "taxon_id": 7}
    db.set_active_workspace(None)  # catalog-wide: needs no workspace
    db.predictions.replace_row(det, "m1", "fp1", "Robin", 0.4, "new", tax, 1.5)
    assert db.in_transaction
    assert _visible(db, "SELECT COUNT(*) FROM predictions") == [(0,)]
    db.commit()
    first = _pred_id(db, det, "Robin")
    db.predictions.replace_row(det, "m1", "fp1", "Robin", 0.8, "match", {}, None)
    db.commit()
    assert _visible(
        db,
        "SELECT confidence, category, taxonomy_kingdom, scientific_name, "
        "source_taxon_id, match_score FROM predictions",
    ) == [(0.8, "match", None, None, None, None)]
    # REPLACE deletes and reinserts: the row keeps its key, not its id.
    assert _pred_id(db, det, "Robin") != first
    assert db.conn.execute("SELECT COUNT(*) FROM prediction_review").fetchone()[0] == 0


def test_id_for_key_matches_the_full_cache_key(db, cat):
    det = _det(db, cat["p"][0])
    db.predictions.add(det, "Robin", 0.5, "m1", labels_fingerprint="fp1")
    db.commit()
    pred = _pred_id(db, det, "Robin")
    db.set_active_workspace(None)
    assert db.predictions.id_for_key(det, "m1", "fp1", "Robin") == pred
    assert db.predictions.id_for_key(det, "m2", "fp1", "Robin") is None
    assert db.predictions.id_for_key(det, "m1", "fp2", "Robin") is None
    assert db.predictions.id_for_key(det, "m1", "fp1", "Wren") is None


def test_predictions_is_a_fresh_repository_on_the_connection_per_access(db):
    from repositories.predictions import PredictionRepository

    first, second = db.predictions, db.predictions
    assert isinstance(first, PredictionRepository)
    assert first is not second
    assert first.conn is db.conn
    # It never commits, so it carries no commit helper.
    assert not hasattr(first, "commit_with_retry")
    # The workspace is still resolved lazily, at each read.
    db.set_active_workspace(None)
    repo = db.predictions
    with pytest.raises(RuntimeError, match="No active workspace"):
        repo.workspace_id  # noqa: B018
    db.set_active_workspace(cat_ws := db.create_workspace("Other"))
    assert repo.workspace_id == cat_ws


def test_predictions_accessor_hands_the_connection_to_the_factory_only():
    accessor = Database.__dict__["predictions"]
    assert isinstance(accessor, property)
    attrs = _self_attrs(accessor.fget)
    assert "_prediction_repository" in attrs
    assert "conn" not in attrs


def test_classify_job_reaches_predictions_through_the_accessor():
    from pathlib import Path

    import classify_job

    source = "\n".join(
        path.read_text(encoding="utf-8")
        for path in sorted(Path(classify_job.__file__).parent.glob("*.py"))
    )
    assert "db.predictions.replace_row(" in source
    assert "db.predictions.id_for_key(" in source


# -- structure ----------------------------------------------------------------------------


# The forwarding wrappers this domain used to have on ``Database``; callers
# reach the same methods through ``db.predictions`` now.
_REMOVED_PREDICTION_WRAPPERS = (
    "add_prediction",
    "retain_prediction_candidates",
    "reconcile_match_review_state",
    "clear_predictions",
    "get_prediction_states",
    "get_predictions",
    "get_group_predictions",
    "get_existing_prediction_photo_ids",
    "get_top_prediction_for_photo",
    "get_top_prediction_confidences",
    "get_top_unrejected_predictions_by_photo",
    "get_prediction_for_photo",
    "clear_prediction_group_info",
    "update_prediction_group_info",
    "get_review_status",
    "get_prediction_decision_row",
    "get_prediction_status",
    "get_predictions_by_id",
    "get_decided_prediction_ids",
    "get_superseded_prediction_ids",
    "get_out_of_workspace_prediction_ids",
    "get_prediction_photo_ids",
    "get_non_alternative_predictions_for_photos",
    "get_scope_review_statuses",
    "get_prediction_scope",
    "get_open_scope_sibling_ids",
    "get_alternative_sibling_ids",
    "get_prediction_statuses_with_supersession",
    "get_burst_group_members",
    "get_inspector_predictions_for_photo",
    "count_workspace_predictions",
    "get_live_prediction_rows_by_photo",
    "_relax_negated_prediction_leaves",
    "_filter_prediction_rows_by_rules",
)

# The decision writers ``test_route_contract`` keys the decision lock to:
# ``services.review_decisions`` functions, no longer ``Database`` methods.
_PREDICTION_MUTATORS = (
    "accept_prediction",
    "accept_subject_species",
    "update_prediction_status",
    "update_predictions_status_by_photo",
    "ungroup_prediction",
    "set_review_status",
)


def _self_attrs(fn):
    source = textwrap.dedent(inspect.getsource(fn))
    node = ast.parse(source).body[0]
    return {
        n.attr
        for n in ast.walk(node)
        if isinstance(n, ast.Attribute)
        and isinstance(n.value, ast.Name)
        and n.value.id == "self"
    }


@pytest.mark.parametrize("name", _PREDICTION_MUTATORS)
def test_prediction_mutators_live_in_the_decision_service(name):
    assert callable(getattr(review_decisions, name, None))
    assert not hasattr(Database, name), f"Database.{name} came back; call review_decisions"


def test_predictions_has_no_forwarding_wrappers_on_database():
    """The domain is reached through ``db.predictions``; Database keeps no aliases."""
    for name in _REMOVED_PREDICTION_WRAPPERS:
        assert not hasattr(Database, name), f"Database.{name} came back; call db.predictions"
    accessor = Database.__dict__["predictions"]
    assert isinstance(accessor, property)
    attrs = _self_attrs(accessor.fget)
    assert "_prediction_repository" in attrs
    assert "conn" not in attrs


def test_accept_prediction_delegates_to_keyword_provenance_repository():
    """It tags through ``tag_photo`` mid-transaction, so it lives with the
    provenance writers rather than in ``PredictionRepository``."""
    source = inspect.getsource(review_decisions.accept_prediction)
    assert "db.keyword_provenance.accept_prediction(" in source
    assert "db.predictions" not in source


def test_prediction_repository_never_references_keyword_writers():
    import repositories.predictions as module

    tree = ast.parse(inspect.getsource(module))
    names = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute):
            names.add(node.attr)
        elif isinstance(node, ast.Name):
            names.add(node.id)
        elif isinstance(node, ast.Constant) and isinstance(node.value, str):
            names.add(node.value)
    assert not names & {"tag_photo", "untag_photo", "_merge_keyword_into",
                        "link_keyword_to_place"}


def test_prediction_repository_takes_no_facade(db):
    import repositories.predictions as module

    assert not hasattr(module, "FACADE_METHODS")
    params = inspect.signature(module.PredictionRepository).parameters
    assert list(params) == ["conn", "resolve_workspace_id"]
    repo = db._prediction_repository()
    assert repo._collections().conn is db.conn


def test_prediction_facade_signatures_unchanged():
    from repositories.predictions import PredictionRepository

    sig = {n: calling_signature(getattr(review_decisions, n))
           for n in _PREDICTION_MUTATORS if n != "accept_prediction"}
    sig.update({
        f"repo.{n}": str(inspect.signature(getattr(PredictionRepository, n)))
        for n in ("add", "clear", "get_rows")
    })
    assert sig["repo.add"] == (
        "(self, detection_id, species, confidence, model, category='new', "
        "status='pending', group_id=None, vote_count=None, total_votes=None, "
        "individual=None, taxonomy=None, labels_fingerprint='legacy', "
        "labels_fingerprint_full=None, preserve_manual_review=False, "
        "match_score=None, from_fresh_inference=False, refresh_output=False)"
    )
    assert sig["repo.clear"] == (
        "(self, model=None, collection_photo_ids=None, labels_fingerprint=None, "
        "clear_run_keys=True, exclude_detector_model=None)"
    )
    assert sig["update_prediction_status"] == "(db, prediction_id, status)"
    assert sig["update_predictions_status_by_photo"] == "(db, photo_id, status)"
    assert sig["ungroup_prediction"] == "(db, prediction_id)"
    assert sig["accept_subject_species"] == "(db, prediction_id)"
    assert sig["set_review_status"] == (
        "(db, prediction_id, workspace_id, status, individual=None, group_id=None)"
    )
    assert sig["repo.get_rows"] == (
        "(self, photo_ids=None, model=None, status=None, rules=None)"
    )


@pytest.mark.parametrize('clear_run_keys', [False, True])
def test_clear_can_preserve_reviewer_outputs_and_companion_state(db, cat, clear_run_keys):
    pid = cat['p'][0]
    ordinary = _det(db, pid)
    reviewer = _det(db, pid, model='reviewer-selected')
    for det in (ordinary, reviewer):
        db.predictions.add(det, 'Robin', .5, 'm1', labels_fingerprint='fp1', status='accepted')
        _seed_runs(db, det)
    db.commit()
    reviewer_prediction = _pred_id(db, reviewer, 'Robin')
    with db.transaction():
        db.predictions.clear(model='m1', collection_photo_ids=[pid], labels_fingerprint='fp1',
                             clear_run_keys=clear_run_keys, exclude_detector_model='reviewer-selected')
    assert _visible(db, 'SELECT detection_id FROM predictions') == [(reviewer,)]
    assert _review(db, reviewer_prediction)[0] == 'accepted'
    assert _visible(db, 'SELECT detection_id FROM classifier_match_scores') == [(reviewer,)]
    runs = {row[0] for row in _visible(db, 'SELECT detection_id FROM classifier_runs')}
    assert runs == ({reviewer} if clear_run_keys else {ordinary, reviewer})
