"""Behavior pins for the pipeline feature-load domain of ``Database``.

``pipeline.load_photo_features``, the review-readiness counters, the
eye-keypoint helpers and the results-cache reconciliation read through the
``db.pipeline_features`` accessor. These tests pin each repository method on
a real catalog; the structural tests at the end keep the SQL in
``repositories/pipeline_features.py``.
"""

import ast
import inspect
import textwrap

import pytest
from db import Database
from library_setup import unlink_library_folders
from repositories.pipeline_features import PipelineFeaturesRepository
from services import detection_store, photo_ingest, workspace_folders


@pytest.fixture
def catalog(db, tmp_path):
    ws = db.catalog_key
    folder = workspace_folders.add_folder(db, str(tmp_path), name="Pipeline")
    photos = [
        photo_ingest.add_photo(db, folder_id=folder, filename=f"{i}.jpg", extension=".jpg",
                     file_size=1, file_mtime=1, timestamp=f"2026-01-01T00:00:0{i}")
        for i in range(3)
    ]
    dets = {
        photos[0]: detection_store.write_detection_batch(db, photos[0], "megadetector-v6", [
            {"box": {"x": .1, "y": .1, "w": .3, "h": .3}, "confidence": .9, "category": "animal"},
            {"box": {"x": .5, "y": .5, "w": .3, "h": .3}, "confidence": .15, "category": "animal"},
        ]),
        photos[1]: detection_store.write_detection_batch(db, photos[1], "megadetector-v6", [
            {"box": {"x": .2, "y": .2, "w": .3, "h": .3}, "confidence": .1, "category": "animal"},
        ]),
    }
    return ws, photos, dets


def test_library_membership(db, catalog, tmp_path):
    ws, photos, _dets = catalog
    other = db.catalog_key + 1
    db.commit()
    features = db.pipeline_features
    assert features.workspace_photo_ids(ws) == set(photos)
    assert features.workspace_photo_ids(other) == set()
    ids = list(photos) + [10**9] + list(range(10**6, 10**6 + 1000))
    assert features.present_workspace_photo_ids(ws, ids) == set(photos)
    assert features.present_workspace_photo_ids(other, ids) == set()


def test_feature_rows_whole_workspace_and_staged_scope(db, catalog):
    ws, photos, _dets = catalog
    features = db.pipeline_features
    rows = features.feature_rows(ws, scoped=False)
    assert [r["id"] for r in rows] == photos
    assert rows[0]["dino_subject_embedding"] is None
    with db.transaction(join=True):
        features.stage_scope_photo_ids([photos[2], photos[0]])
    assert not db.in_transaction  # the joined unit commits the TEMP write it opened
    assert [r["id"] for r in features.feature_rows(ws, scoped=True)] == [photos[0], photos[2]]
    features.stage_scope_photo_ids([photos[1]])
    assert [r["id"] for r in features.feature_rows(ws, scoped=True)] == [photos[1]]


def test_staging_inside_an_outer_transaction_leaves_it_open(db, catalog):
    ws, photos, _dets = catalog
    db.begin()
    with db.transaction(join=True):
        db.pipeline_features.stage_scope_photo_ids([photos[0]])
    assert db.in_transaction
    db.rollback()


def test_subject_detection_rows_apply_floor_weak_candidates_and_scope(db, catalog):
    ws, photos, dets = catalog
    features = db.pipeline_features
    rows = features.subject_detection_rows(ws, min_conf=.2, weak_confidence=None, scoped=False)
    assert [r["detection_id"] for r in rows] == [dets[photos[0]][0]]

    features.stage_weak_detection_photo_ids({photos[1]})
    rows = features.subject_detection_rows(ws, min_conf=.2, weak_confidence=.05, scoped=False)
    assert [r["detection_id"] for r in rows] == [dets[photos[0]][0], dets[photos[1]][0]]

    features.stage_scope_photo_ids([photos[1]])
    rows = features.subject_detection_rows(ws, min_conf=.2, weak_confidence=.05, scoped=True)
    assert [r["detection_id"] for r in rows] == [dets[photos[1]][0]]


def test_prediction_rows_latest_or_pinned_label_set_and_continuity(db, catalog):
    ws, photos, dets = catalog
    strong, weak = dets[photos[0]]
    db.predictions.add(strong, "Old", 0.95, "m", labels_fingerprint="old")
    db.commit()
    db.conn.execute("UPDATE predictions SET created_at='2000-01-01'")
    db.predictions.add(strong, "Robin", 0.9, "m", labels_fingerprint="new")
    db.predictions.add(weak, "Wren", 0.5, "m", labels_fingerprint="new")
    db.commit()
    features = db.pipeline_features

    def species(**kw):
        args = {"min_conf": .2, "weak_confidence": None, "scoped": False,
                "labels_fingerprint": None, **kw}
        return [r["species"] for r in features.prediction_rows(ws, **args)]

    assert species() == ["Robin"]
    assert species(labels_fingerprint="old") == ["Old"]
    assert species(min_conf=.1) == ["Robin", "Wren"]
    assert species(full_image_only=True) == []
    features.stage_continuity_detection_ids([weak])
    assert species(continuity_only=True) == ["Wren"]


def _staged_species(db, workspace_id, **kw):
    args = {"min_conf": .2, "weak_confidence": None, "scoped": False,
            "labels_fingerprint": None, **kw}
    return [r["species"] for r in db.pipeline_features.prediction_rows(workspace_id, **args)]


def test_staged_prediction_rows_cover_exactly_the_visible_photos(db, catalog):
    """A photo granted on its own is read; one the library cannot see is not."""
    ws, photos, dets = catalog
    granted, unseen = dets[photos[0]][0], dets[photos[1]][0]
    db.predictions.add(granted, "Robin", 0.9, "m", labels_fingerprint="fp")
    db.predictions.add(unseen, "Wren", 0.8, "m", labels_fingerprint="fp")
    db.commit()
    features = db.pipeline_features
    with db.transaction(join=True):
        features.stage_scope_photo_ids(photos)
        features.stage_continuity_detection_ids([granted, unseen])
    for staged in ({"scoped": True}, {"continuity_only": True}, {"scoped": True, "continuity_only": True}):
        assert _staged_species(db, ws, min_conf=0, **staged) == ["Robin", "Wren"]
    unlink_library_folders(db)
    db.photo_visibility.grant(ws, [photos[0]])
    for staged in ({"scoped": True}, {"continuity_only": True}, {"scoped": True, "continuity_only": True}):
        assert _staged_species(db, ws, min_conf=0, **staged) == ["Robin"]
        assert _staged_species(db, ws, min_conf=0, labels_fingerprint="fp", **staged) == ["Robin"]


def test_burst_features_follow_photo_only_grants_without_loading_other_photos(db, catalog):
    ws, photos, _ = catalog
    db.commit()
    features = db.pipeline_features
    with db.transaction(join=True):
        features.stage_scope_photo_ids(photos[:2])
    for visible in (photos[:2], photos[:1]):
        if len(visible) == 1:
            unlink_library_folders(db)
            db.photo_visibility.grant(ws, visible)
        subjects = features.subject_detection_rows(ws, min_conf=0, weak_confidence=None, scoped=True)
        assert {row["photo_id"] for row in subjects} == set(visible)
        provenance = features.analysis_provenance_rows(ws, scoped=True)
        assert {row["id"] for row in provenance} == set(visible)
        neighbors = features.selected_folder_context(ws)
        assert {row["id"] for row in neighbors} == set(photos if len(visible) == 2 else visible)


def test_staged_prediction_rows_order_equal_confidences(db, catalog):
    """Which species lead a photo's list must not depend on the query plan.

    Equal classifier confidences break stronger-detection-first, matching
    ``subject_order.primary_order_sql``: ``pipeline.load_predictions``
    truncates these rows at ``top_k_predictions``, so a weak box must not
    displace the equally scored prediction from the primary, higher-confidence
    box.
    """
    ws, photos, dets = catalog
    strong, weak = dets[photos[0]]
    db.predictions.add(strong, "Strong box", 0.7, "m", labels_fingerprint="fp")
    db.predictions.add(weak, "Weak box", 0.7, "m", labels_fingerprint="fp")
    db.predictions.add(weak, "Weak box, second model", 0.7, "n", labels_fingerprint="fp")
    db.commit()
    features = db.pipeline_features
    with db.transaction(join=True):
        features.stage_scope_photo_ids(photos)
        features.stage_continuity_detection_ids([weak, strong])
    assert _staged_species(db, ws, min_conf=0, scoped=True) == [
        "Strong box", "Weak box", "Weak box, second model",
    ]
    by_detection_id = {strong: ["Strong box"], weak: ["Weak box", "Weak box, second model"]}
    assert _staged_species(db, ws, continuity_only=True) == [
        species for detection_id in sorted(by_detection_id) for species in by_detection_id[detection_id]
    ]


def test_staged_prediction_rows_never_build_the_workspace_photo_set(db, catalog):
    """A staged read costs its own rows, however many photos the workspace holds.

    Opening Process Review reads the saved run's predictions through these
    queries. A plan that joins the visibility view builds every photo the
    workspace can see on each read, and walks staged photos against staged
    detections: seconds on an 80,000-photo workspace.
    """
    ws, photos, dets = catalog
    db.predictions.add(dets[photos[0]][0], "Robin", 0.9, "m", labels_fingerprint="fp")
    db.commit()
    features = db.pipeline_features
    with db.transaction(join=True):
        features.stage_scope_photo_ids(photos)
        features.stage_continuity_detection_ids(dets[photos[0]])
    for staged in ({"scoped": True}, {"scoped": True, "continuity_only": True}):
        statements = []
        db.conn.set_trace_callback(statements.append)
        try:
            assert _staged_species(db, ws, **staged) == ["Robin"]
        finally:
            db.conn.set_trace_callback(None)
        (read,) = [s for s in statements if "FROM predictions pr" in s]
        plan = [row[3] for row in db.conn.execute("EXPLAIN QUERY PLAN " + read)]
        assert not [step for step in plan if "CO-ROUTINE" in step or "photo_workspace_visibility" in step]


def test_readiness_counts(db, catalog):
    ws, photos, dets = catalog
    features = db.pipeline_features
    assert features.count_detected_photos(ws, .2) == 1
    assert features.count_detected_photos(ws, .05) == 2

    emb = b"\0" * 16
    db.conn.execute("UPDATE photos SET dino_subject_embedding=?, dino_embedding_variant='v' WHERE id=?",
                    (emb, photos[0]))
    db.conn.execute("UPDATE photos SET dino_subject_embedding=? WHERE id=?", (emb, photos[2]))
    assert features.count_subject_embeddings(ws) == 2
    assert features.count_subject_embeddings(ws, detection_min_conf=.2) == 1
    assert features.count_subject_embeddings(ws, variant="v") == 1
    assert features.count_subject_embeddings(ws, variant="v", legacy_bytes=16) == 2
    assert features.count_subject_embeddings(ws, variant="v", legacy_bytes=8) == 1

    db.predictions.add(dets[photos[0]][0], "Robin", 0.9, "m")
    db.commit()
    db.conn.execute("UPDATE photos SET mask_path='/m.png', eye_kp_fingerprint='fp' WHERE id=?",
                    (photos[0],))
    assert features.count_eye_keypoint_attempts(ws, .2, "fp") == 1
    assert features.count_eye_keypoint_attempts(ws, .2, "other") == 0
    assert features.count_eye_keypoint_attempts(ws, .95, "fp") == 0


def test_effective_primary_box_and_taxon_lookup(db, catalog):
    _ws, photos, dets = catalog
    features = db.pipeline_features
    assert features.effective_primary_box(photos[0], .1)["id"] == dets[photos[0]][0]
    assert features.effective_primary_box(photos[1], .2) is None
    assert features.effective_primary_box(photos[2], 0) is None
    assert features.taxon_by_name("No Such Taxon") is None
    db.conn.execute("INSERT INTO taxa (inat_id, name, rank) VALUES (12345, 'Turdus migratorius', 'species')")
    assert features.taxon_by_name("Turdus migratorius")["inat_id"] == 12345


# -- structure ------------------------------------------------------------------


def test_pipeline_features_is_a_fresh_repository_on_the_connection_per_access(db):
    first, second = db.pipeline_features, db.pipeline_features
    assert isinstance(first, PipelineFeaturesRepository)
    assert first is not second
    assert first.conn is db.conn


def test_pipeline_features_accessor_only_builds_the_repository():
    accessor = Database.__dict__["pipeline_features"]
    assert isinstance(accessor, property)
    source = textwrap.dedent(inspect.getsource(accessor.fget))
    attrs = {
        node.attr
        for node in ast.walk(ast.parse(source))
        if isinstance(node, ast.Attribute)
        and isinstance(node.value, ast.Name)
        and node.value.id == "self"
    }
    assert "_pipeline_features_repository" in attrs
    assert "conn" not in attrs


def test_pipeline_module_has_no_sql():
    """``pipeline.py`` reaches the catalog only through ``Database``."""
    import pipeline

    tree = ast.parse(inspect.getsource(pipeline))
    assert not [n for n in ast.walk(tree) if isinstance(n, ast.Attribute) and n.attr == "conn"]
