"""Behavior pins for the detections domain of ``Database``.

The tests exercise the coordinated detection and miss methods through the
``Database`` façade and the pass-through operations (``upsert_rows``,
``clear``, ``get_ids_for_photos``, ``confidence_summary``,
``subject_exposure_ev``) through the ``db.detections`` accessor. They cover the content-addressed detection
upsert and its stale-row sweep, the atomic detection batch (runtime
retirement, the review pin, rollback), the threshold-at-read-time readers,
clears and id-based deletes, and the workspace-scoped misses queue.
"""

import ast
import inspect
import json
import sqlite3
import textwrap

import config as cfg
import db as db_module
import pytest
from db import Database
from detection_id import detection_id
from repositories.detections import DetectionsRepository
from repositories.model_runs import ModelRunsRepository
from services import detection_store, miss_flags, photo_ingest, review_decisions, workspace_folders

MODEL = "megadetector-v6"


@pytest.fixture(autouse=True)
def isolated_config(tmp_path, monkeypatch):
    monkeypatch.setattr(cfg, "CONFIG_PATH", str(tmp_path / "config.json"))


def _reader(db):
    """A second connection: sees only what the façade has committed."""
    conn = sqlite3.connect(db._db_path)
    conn.row_factory = sqlite3.Row
    return conn


def _folder(db, path="/photos"):
    return workspace_folders.add_folder(db, path, name=path.strip("/") or "root")


def _photo(db, name="a.jpg", folder_id=None, timestamp=None):
    fid = folder_id if folder_id is not None else _folder(db)
    return photo_ingest.add_photo(
        db, folder_id=fid, filename=name, extension=".jpg",
        file_size=1, file_mtime=1.0, timestamp=timestamp, width=1, height=1,
    )


def _bulk_photos(db, folder_id, n, **columns):
    """Insert ``n`` photos with raw SQL (fast) and return their ids."""
    names = ["folder_id", "filename", "extension", "file_size", "file_mtime",
             *columns]
    placeholders = ",".join("?" for _ in names)
    ids = []
    for i in range(n):
        cur = db.conn.execute(
            f"INSERT INTO photos ({','.join(names)}) VALUES ({placeholders})",
            (folder_id, f"bulk{i}.jpg", ".jpg", 1, 1.0, *columns.values()),
        )
        ids.append(cur.lastrowid)
    db.conn.commit()
    return ids


def _box(x=0.1, y=0.1, w=0.2, h=0.2):
    return {"x": x, "y": y, "w": w, "h": h}


def _d(conf=0.9, category="animal", **box):
    det = {"box": _box(**box), "confidence": conf}
    if category is not None:
        det["category"] = category
    return det


def _raw_det(db, photo_id, conf=0.9, model=MODEL, category="animal",
             runtime_fingerprint="legacy", x=0.0):
    cur = db.conn.execute(
        """INSERT INTO detections
             (photo_id, detector_model, runtime_fingerprint,
              box_x, box_y, box_w, box_h, detector_confidence, category)
           VALUES (?, ?, ?, ?, 0.0, 1.0, 1.0, ?, ?)""",
        (photo_id, model, runtime_fingerprint, x, conf, category),
    )
    db.conn.commit()
    return cur.lastrowid


def _det_rows(db, photo_id):
    return db.conn.execute(
        """SELECT id, detector_model, runtime_fingerprint, box_x,
                  detector_confidence, category
           FROM detections WHERE photo_id = ? ORDER BY id""",
        (photo_id,),
    ).fetchall()


def _run_row(db, photo_id, model=MODEL):
    return db.conn.execute(
        """SELECT runtime_fingerprint, input_fingerprint, box_count
           FROM detector_runs WHERE photo_id = ? AND detector_model = ?""",
        (photo_id, model),
    ).fetchone()


def _commit_recorder(monkeypatch):
    calls = []
    real = db_module.commit_with_retry

    def recording(conn, *args, **kwargs):
        calls.append(conn)
        return real(conn, *args, **kwargs)

    monkeypatch.setattr(db_module, "commit_with_retry", recording)
    return calls


def _trace(db):
    statements = []
    db.conn.set_trace_callback(statements.append)
    return statements


def _config_recorder(monkeypatch, db, effective):
    calls = []

    def fake(base):
        calls.append(base)
        return dict(effective)

    monkeypatch.setattr(db, "get_effective_config", fake)
    return calls


# -- save_detections / _upsert_detection_rows --------------------------------


def test_save_detections_requires_a_detector_model(db):
    pid = _photo(db)
    with pytest.raises(ValueError, match="detector_model is required"):
        db.detections.save(pid, [_d()], None)
        db.commit()
    assert _det_rows(db, pid) == []


def test_save_detections_writes_content_addressed_rows_and_leaves_commit_to_caller(db, monkeypatch):
    pid = _photo(db)
    commits = _commit_recorder(monkeypatch)
    ids = db.detections.save(
        pid,
        [_d(0.8, x=0.1), _d(0.7, category=None, x=0.5), _d(0.6, "person", x=0.7)],
        MODEL,
        runtime_fingerprint="rt-1",
    )
    db.commit()
    assert ids == [
        detection_id(pid, MODEL, (0.1, 0.1, 0.2, 0.2), "animal"),
        detection_id(pid, MODEL, (0.5, 0.1, 0.2, 0.2), "animal"),
        detection_id(pid, MODEL, (0.7, 0.1, 0.2, 0.2), "person"),
    ]
    # The repository never commits; the caller's ``db.commit()`` did.
    assert commits == []
    assert not db.conn.in_transaction
    with _reader(db) as reader:
        rows = reader.execute(
            """SELECT id, runtime_fingerprint, detector_confidence, category
               FROM detections WHERE photo_id = ?""", (pid,),
        ).fetchall()
    assert {r["id"]: (r["runtime_fingerprint"], r["detector_confidence"],
                      r["category"]) for r in rows} == {
        ids[0]: ("rt-1", 0.8, "animal"),
        ids[1]: ("rt-1", 0.7, "animal"),
        ids[2]: ("rt-1", 0.6, "person"),
    }
    # save_detections never touches detector_runs.
    assert _run_row(db, pid) is None


def test_promote_full_image_runtime_stamps_only_full_image_rows_without_committing(db):
    pid = _photo(db)
    other = _photo(db, "b.jpg")
    _raw_det(db, pid, model="full-image", conf=0.0)
    _raw_det(db, pid, model=MODEL)
    _raw_det(db, other, model="full-image", conf=0.0)
    db.detections.promote_full_image_runtime(pid, "rt-full")
    assert db.in_transaction
    assert [r["runtime_fingerprint"] for r in _reader(db).execute(
        "SELECT runtime_fingerprint FROM detections WHERE photo_id = ?", (pid,),
    )] == ["legacy", "legacy"]
    db.commit()
    assert [(r["detector_model"], r["runtime_fingerprint"]) for r in _det_rows(db, pid)] == [
        ("full-image", "rt-full"), (MODEL, "legacy"),
    ]
    assert [r["runtime_fingerprint"] for r in _det_rows(db, other)] == ["legacy"]


def test_runtime_fingerprints_for_photos_are_distinct_over_the_given_photos(db):
    a = _photo(db)
    b = _photo(db, "b.jpg")
    c = _photo(db, "c.jpg")
    _raw_det(db, a, runtime_fingerprint="rt-1")
    _raw_det(db, a, runtime_fingerprint="rt-1", x=0.5)
    _raw_det(db, b, runtime_fingerprint="rt-2")
    _raw_det(db, c, runtime_fingerprint="rt-3")
    assert db.detections.runtime_fingerprints_for_photos([a, b]) == {"rt-1", "rt-2"}
    assert db.detections.runtime_fingerprints_for_photos([c]) == {"rt-3"}


def test_save_detections_defaults_runtime_fingerprint_to_legacy(db):
    pid = _photo(db)
    db.detections.save(pid, [_d()], MODEL)
    db.commit()
    assert [r["runtime_fingerprint"] for r in _det_rows(db, pid)] == ["legacy"]


def test_duplicate_boxes_keep_highest_confidence_then_latest(db):
    pid = _photo(db)
    ids = db.detections.save(
        pid,
        [
            _d(0.5, x=0.1),   # A, first seen
            _d(0.3, x=0.4),   # B
            _d(0.9, x=0.1),   # A again, higher: wins
            _d(0.3, x=0.4),   # B again, equal: later index wins (same values)
            _d(0.2, x=0.1),   # A again, lower: ignored
        ],
        MODEL,
    )
    db.commit()
    a = detection_id(pid, MODEL, (0.1, 0.1, 0.2, 0.2), "animal")
    b = detection_id(pid, MODEL, (0.4, 0.1, 0.2, 0.2), "animal")
    assert ids == [a, b]
    confs = {r["id"]: r["detector_confidence"] for r in _det_rows(db, pid)}
    assert confs == {a: 0.9, b: 0.3}


def test_resave_upserts_in_place_and_keeps_predictions(db):
    pid = _photo(db)
    (det_id,) = db.detections.save(pid, [_d(0.5)], MODEL)
    db.predictions.add(det_id, species="Robin", confidence=0.9, model="clf")
    db.commit()
    statements = _trace(db)
    assert db.detections.save(pid, [_d(0.75)], MODEL) == [det_id]
    db.conn.set_trace_callback(None)
    assert not any("INSERT OR REPLACE" in s for s in statements)
    assert [r["detector_confidence"] for r in _det_rows(db, pid)] == [0.75]
    assert db.conn.execute(
        "SELECT COUNT(*) FROM predictions WHERE detection_id = ?", (det_id,),
    ).fetchone()[0] == 1


def test_resave_retires_only_same_model_same_runtime_stale_rows(db):
    pid = _photo(db)
    keep, stale = db.detections.save(
        pid, [_d(0.9, x=0.1), _d(0.8, x=0.3)], MODEL, runtime_fingerprint="rt",
    )
    db.commit()
    other_runtime = _raw_det(db, pid, runtime_fingerprint="other", x=0.9)
    other_model = _raw_det(db, pid, model="other-det", runtime_fingerprint="rt")

    assert db.detections.save(
        pid, [_d(0.9, x=0.1)], MODEL, runtime_fingerprint="rt",
    ) == [keep]
    ids = {r["id"] for r in _det_rows(db, pid)}
    assert ids == {keep, other_runtime, other_model}
    assert stale not in ids


def test_save_empty_list_clears_same_runtime_rows(db):
    pid = _photo(db)
    db.detections.save(pid, [_d(x=0.1), _d(x=0.2)], MODEL)
    db.commit()
    assert db.detections.save(pid, [], MODEL) == []
    assert _det_rows(db, pid) == []


def test_upsert_detection_rows_leaves_the_transaction_open(db):
    pid = _photo(db)
    ids = db.detections.upsert_rows(pid, MODEL, [_d(x=0.1)], "rt")
    assert db.conn.in_transaction
    with _reader(db) as reader:
        assert reader.execute(
            "SELECT COUNT(*) FROM detections WHERE photo_id = ?", (pid,),
        ).fetchone()[0] == 0
    db.conn.rollback()
    assert ids == [detection_id(pid, MODEL, (0.1, 0.1, 0.2, 0.2), "animal")]
    assert _det_rows(db, pid) == []


def test_stale_sweep_deletes_in_chunks_of_500(db):
    pid = _photo(db)
    for i in range(1001):
        _raw_det(db, pid, x=i / 10000)
    statements = _trace(db)
    db.detections.save(pid, [], MODEL)
    db.commit()
    db.conn.set_trace_callback(None)
    # Cascade sub-programs re-report the statement; count distinct ones.
    deletes = list(dict.fromkeys(
        s for s in statements if s.startswith("DELETE FROM detections")))
    assert [s.count(",") + 1 for s in deletes] == [500, 500, 1]
    assert _det_rows(db, pid) == []


# -- write_detection_batch ---------------------------------------------------


def test_write_detection_batch_requires_a_detector_model(db):
    pid = _photo(db)
    with pytest.raises(ValueError, match="detector_model is required"):
        detection_store.write_detection_batch(db, pid, None, [_d()])


def test_write_detection_batch_records_run_in_one_unit(db, monkeypatch):
    pid = _photo(db)
    commits = _commit_recorder(monkeypatch)
    ids = detection_store.write_detection_batch(
        db, pid, MODEL, [_d(0.9, x=0.1), _d(0.8, x=0.2)],
        runtime_fingerprint="rt", input_fingerprint="in",
    )
    # The service's unit of work commits, not the repository.
    assert commits == []
    assert not db.conn.in_transaction
    with _reader(db) as reader:
        run = reader.execute(
            """SELECT runtime_fingerprint, input_fingerprint, box_count
               FROM detector_runs WHERE photo_id = ?""", (pid,),
        ).fetchone()
        det_ids = [r["id"] for r in reader.execute(
            "SELECT id FROM detections WHERE photo_id = ?", (pid,),
        )]
    assert tuple(run) == ("rt", "in", 2)
    assert sorted(det_ids) == sorted(ids)


def test_write_detection_batch_empty_scene_records_zero_boxes(db):
    pid = _photo(db)
    detection_store.write_detection_batch(db, pid, MODEL, [_d()])
    assert detection_store.write_detection_batch(db, pid, MODEL, []) == []
    assert _det_rows(db, pid) == []
    assert tuple(_run_row(db, pid)) == ("legacy", None, 0)


def test_write_detection_batch_same_identity_keeps_other_runtime_rows(db):
    pid = _photo(db)
    detection_store.write_detection_batch(db, pid, MODEL, [_d(x=0.1)],
                             runtime_fingerprint="rt", input_fingerprint="in")
    leftover = _raw_det(db, pid, runtime_fingerprint="old", x=0.9)
    # input_fingerprint None on the new call never counts as a change.
    ids = detection_store.write_detection_batch(db, pid, MODEL, [_d(x=0.2)],
                                   runtime_fingerprint="rt")
    assert {r["id"] for r in _det_rows(db, pid)} == {ids[0], leftover}
    assert tuple(_run_row(db, pid)) == ("rt", None, 1)


@pytest.mark.parametrize("change", [
    {"runtime_fingerprint": "rt-2", "input_fingerprint": "in"},
    {"runtime_fingerprint": "rt", "input_fingerprint": "in-2"},
])
def test_identity_change_retires_every_row_for_the_model(db, change):
    pid = _photo(db)
    detection_store.write_detection_batch(db, pid, MODEL, [_d(x=0.1)],
                             runtime_fingerprint="rt", input_fingerprint="in")
    leftover = _raw_det(db, pid, runtime_fingerprint="old", x=0.9)
    other_model = _raw_det(db, pid, model="other-det")
    ids = detection_store.write_detection_batch(db, pid, MODEL, [_d(x=0.2)], **change)
    assert {r["id"] for r in _det_rows(db, pid)} == {ids[0], other_model}
    assert leftover not in ids
    assert tuple(_run_row(db, pid)) == (
        change["runtime_fingerprint"], change["input_fingerprint"], 1,
    )


def test_pinned_identity_change_returns_existing_ids_untouched(db, monkeypatch):
    pid = _photo(db)
    detection_store.write_detection_batch(db, pid, MODEL, [_d(0.5, x=0.1), _d(0.9, x=0.2)],
                             runtime_fingerprint="rt")
    tie = _raw_det(db, pid, conf=0.5, runtime_fingerprint="rt", x=0.3)
    calls = []

    def pinned(self, photo_id, detector_model):
        calls.append((photo_id, detector_model))
        return True

    monkeypatch.setattr(ModelRunsRepository, "detector_run_is_pinned", pinned)
    before = [tuple(r) for r in _det_rows(db, pid)]
    ids = detection_store.write_detection_batch(db, pid, MODEL, [_d(0.7, x=0.6)],
                                   runtime_fingerprint="rt-2")
    assert calls == [(pid, MODEL)]
    by_conf = sorted(
        before, key=lambda r: (-r[4], r[0]),
    )
    assert ids == [r[0] for r in by_conf]
    assert tie in ids
    assert [tuple(r) for r in _det_rows(db, pid)] == before
    assert _run_row(db, pid)["runtime_fingerprint"] == "rt"


def test_real_manual_review_pins_the_detector_run(db):
    pid = _photo(db)
    (det_id,) = detection_store.write_detection_batch(db, pid, MODEL, [_d()],
                                         runtime_fingerprint="rt")
    db.predictions.add(det_id, species="Robin", confidence=0.9, model="clf")
    db.commit()
    pred_id = db.conn.execute(
        "SELECT id FROM predictions WHERE detection_id = ?", (det_id,),
    ).fetchone()["id"]
    review_decisions.set_review_status(db, pred_id, db._ws_id(), "accepted")
    assert detection_store.write_detection_batch(db, pid, MODEL, [_d(x=0.5)],
                                    runtime_fingerprint="rt-2") == [det_id]
    assert db.conn.execute(
        "SELECT COUNT(*) FROM predictions WHERE detection_id = ?", (det_id,),
    ).fetchone()[0] == 1


def test_force_runtime_replace_skips_the_pin_check(db, monkeypatch):
    pid = _photo(db)
    detection_store.write_detection_batch(db, pid, MODEL, [_d(x=0.1)], runtime_fingerprint="rt")

    def boom(*args):
        raise AssertionError("pin check must be skipped")

    monkeypatch.setattr(ModelRunsRepository, "detector_run_is_pinned", boom)
    ids = detection_store.write_detection_batch(db, pid, MODEL, [_d(x=0.5)],
                                   runtime_fingerprint="rt-2",
                                   force_runtime_replace=True)
    assert [r["id"] for r in _det_rows(db, pid)] == ids
    # Unchanged identity never consults the pin either.
    detection_store.write_detection_batch(db, pid, MODEL, [_d(x=0.5)], runtime_fingerprint="rt-2")


def test_first_run_never_consults_the_pin(db, monkeypatch):
    pid = _photo(db)
    monkeypatch.setattr(ModelRunsRepository, "detector_run_is_pinned",
                        lambda *a: pytest.fail("no previous run"))
    assert len(detection_store.write_detection_batch(db, pid, MODEL, [_d()])) == 1


def test_force_replace_with_no_run_record_retires_stray_rows(db):
    pid = _photo(db)
    # A stray row with a different runtime and no ``detector_runs`` entry:
    # a torn state ``save_detections`` (which never touches ``detector_runs``)
    # or a legacy write can leave behind. Same-model, different box: the new
    # write's same-runtime sweep would not touch it.
    stray = _raw_det(db, pid, runtime_fingerprint="old-rt", x=0.9)
    other_model = _raw_det(db, pid, model="other-det",
                           runtime_fingerprint="old-rt")
    ids = detection_store.write_detection_batch(db, pid, MODEL, [_d(x=0.1)],
                                   runtime_fingerprint="rt-new",
                                   force_runtime_replace=True)
    remaining = {r["id"] for r in _det_rows(db, pid)}
    assert remaining == {ids[0], other_model}
    assert stray not in remaining
    # ``detector_runs`` now records the new authoritative run.
    assert _run_row(db, pid)["runtime_fingerprint"] == "rt-new"


def test_no_force_replace_with_no_run_record_keeps_stray_rows(db):
    pid = _photo(db)
    stray = _raw_det(db, pid, runtime_fingerprint="old-rt", x=0.9)
    ids = detection_store.write_detection_batch(db, pid, MODEL, [_d(x=0.1)],
                                   runtime_fingerprint="rt-new")
    # Non-forced writes keep unrelated-runtime rows: the pre-existing
    # non-reclassify behavior for save_detections stays intact.
    remaining = {r["id"] for r in _det_rows(db, pid)}
    assert remaining == {ids[0], stray}


def test_write_detection_batch_rolls_back_on_failure(db):
    pid = _photo(db)
    first = detection_store.write_detection_batch(db, pid, MODEL, [_d(x=0.1)],
                                     runtime_fingerprint="rt")
    db.conn.execute(
        """CREATE TEMP TRIGGER fail_run BEFORE UPDATE ON detector_runs
           BEGIN SELECT RAISE(ABORT, 'run write failed'); END""",
    )
    with pytest.raises(sqlite3.IntegrityError, match="run write failed"):
        detection_store.write_detection_batch(db, pid, MODEL, [_d(x=0.5)],
                                 runtime_fingerprint="rt-2")
    assert not db.conn.in_transaction
    assert [r["id"] for r in _det_rows(db, pid)] == first
    assert _run_row(db, pid)["runtime_fingerprint"] == "rt"


# -- readers -----------------------------------------------------------------


def test_get_detections_filters_at_read_time_and_orders_primary_first(db):
    pid = _photo(db)
    low = _raw_det(db, pid, conf=0.1)
    person = _raw_det(db, pid, conf=0.95, category="person")
    full = _raw_det(db, pid, conf=0.99, model="full-image")
    mid = _raw_det(db, pid, conf=0.6)
    high = _raw_det(db, pid, conf=0.8)
    rows = detection_store.get_detections(db, pid, min_conf=0.5)
    assert isinstance(rows[0], sqlite3.Row)
    assert [r["id"] for r in rows] == [high, mid, full, person]
    assert [r["id"] for r in detection_store.get_detections(db, pid, min_conf=0)] == [
        high, mid, low, full, person,
    ]
    assert [r["id"] for r in detection_store.get_detections(
        db, pid, min_conf=0, detector_model="full-image")] == [full]


def test_subject_group_counts_puts_every_photo_in_exactly_one_group(db):
    fid = _folder(db)
    one_animal, two_animals, person_only, vehicle_only, below_floor, rejected, empty, mixed, kept, anchor = (
        _photo(db, f"{i}.jpg", fid) for i in range(10)
    )
    _raw_det(db, one_animal, conf=0.9)
    _raw_det(db, two_animals, conf=0.9)
    _raw_det(db, two_animals, conf=0.4, x=0.5)
    _raw_det(db, person_only, conf=0.8, category="person")
    _raw_det(db, vehicle_only, conf=0.8, category="vehicle")
    _raw_det(db, below_floor, conf=0.19)
    _raw_det(db, below_floor, conf=0.1, category="person", x=0.5)
    # A region the reviewer rejected is not retained, whatever its confidence.
    not_animal = _raw_det(db, rejected, conf=0.95)
    db.detections.set_subject_verdict(not_animal, "not_animal")
    # An animal beside a person is a photo with an animal.
    _raw_det(db, mixed, conf=0.9, category="person")
    _raw_det(db, mixed, conf=0.2, x=0.5)
    # A person region the classifier kept reads ``animal``.
    _raw_det(db, kept, conf=0.7, category="animal")
    # The whole-frame anchor is not a region the detector found.
    _raw_det(db, anchor, conf=0.99, model="full-image")
    db.commit()

    every = [one_animal, two_animals, person_only, vehicle_only, below_floor, rejected, empty, mixed, kept, anchor]
    counts = db.detections.subject_group_counts(every, 0.2)
    assert counts == {"with_animal": 4, "person_or_vehicle_only": 2, "nothing_detected": 4}
    assert sum(counts.values()) == len(every)

    # Only the photos asked about are counted, each once.
    assert db.detections.subject_group_counts([person_only, person_only, empty], 0.2) == {
        "with_animal": 0, "person_or_vehicle_only": 1, "nothing_detected": 1,
    }
    assert db.detections.subject_group_counts([], 0.2) == {
        "with_animal": 0, "person_or_vehicle_only": 0, "nothing_detected": 0,
    }
    # The floor is applied at read time: a lower one retains the faint regions.
    assert db.detections.subject_group_counts([below_floor], 0.15) == {
        "with_animal": 1, "person_or_vehicle_only": 0, "nothing_detected": 0,
    }
    assert db.detections.subject_group_counts([below_floor], 0.05)["with_animal"] == 1
    assert db.detections.subject_group_counts([mixed], 0.5) == {
        "with_animal": 0, "person_or_vehicle_only": 1, "nothing_detected": 0,
    }


def test_subject_group_counts_spans_chunks(db):
    ids = _bulk_photos(db, _folder(db), 7)
    for pid in ids[:3]:
        _raw_det(db, pid, conf=0.9)
    _raw_det(db, ids[3], conf=0.9, category="person")
    repo = DetectionsRepository(db.conn, chunk_size=2)
    assert repo.subject_group_counts(ids, 0.2) == {
        "with_animal": 3, "person_or_vehicle_only": 1, "nothing_detected": 3,
    }


def _region_box(db, photo_id, conf, w=0.2, h=0.2, match=None, background=None, quality=None):
    """A detection with an explicit box, optionally with a newest classifier
    run (cosine ``match`` against its best label, ``background`` against the
    best scenery prompt) and a subject-quality analysis."""
    det = db.conn.execute(
        """INSERT INTO detections
             (photo_id, detector_model, runtime_fingerprint,
              box_x, box_y, box_w, box_h, detector_confidence, category)
           VALUES (?, ?, 'legacy', 0.0, 0.0, ?, ?, ?, 'animal')""",
        (photo_id, MODEL, w, h, conf),
    ).lastrowid
    if match is not None:
        db.conn.execute(
            """INSERT INTO classifier_match_scores
                 (detection_id, classifier_model, labels_fingerprint,
                  max_match_score, background_score, score_kind)
               VALUES (?, 'BioCLIP-2.5', 'fp', ?, ?, 'cosine')""",
            (det, match, background),
        )
    if quality is not None:
        db.conn.execute(
            """INSERT INTO detection_subjects
                 (detection_id, source_key, crop, quality_score, exposure_ev, features)
               VALUES (?, 'k', '{}', ?, 0.0, '{}')""", (det, quality),
        )
    db.conn.commit()
    return det


def _order(db, photo_id):
    return [r["id"] for r in detection_store.get_detections(db, photo_id, min_conf=0)]


def test_primary_is_the_region_that_best_matches_a_species_label(db):
    """The hawk beside a trunk strip: the detector scores the strip higher and
    subject quality favors a sharp speck, but the hawk crop fits its label best."""
    pid = _photo(db)
    strip = _region_box(db, pid, 0.47, w=0.34, h=1.0, match=0.445, background=0.20)
    speck = _region_box(db, pid, 0.30, w=0.02, h=0.02, match=0.35, background=0.10, quality=0.95)
    hawk = _region_box(db, pid, 0.37, w=0.35, h=0.74, match=0.494, background=0.10, quality=0.68)
    assert _order(db, pid) == [hawk, speck, strip]


def test_frame_spanning_and_background_like_regions_rank_last(db):
    pid = _photo(db)
    spanning = _region_box(db, pid, 0.9, w=0.4, h=0.97, match=0.60, background=0.10)
    scenery = _region_box(db, pid, 0.4, match=0.50, background=0.45)
    bird = _region_box(db, pid, 0.3, match=0.48, background=0.10)
    unscored = _region_box(db, pid, 0.8)
    # A confident box is never background-like, so its match decides.
    confident = _region_box(db, pid, 0.6, match=0.47, background=0.45)
    assert _order(db, pid) == [bird, confident, unscored, scenery, spanning]


def test_manual_choice_beats_every_other_rule(db):
    pid = _photo(db)
    best = _region_box(db, pid, 0.9, match=0.6, background=0.1)
    chosen = _region_box(db, pid, 0.3, w=1.0, h=1.0, match=0.2, background=0.3)
    db.conn.execute(
        "INSERT INTO photo_subject_choices (photo_id, detection_id) VALUES (?, ?)", (pid, chosen),
    )
    db.conn.commit()
    assert _order(db, pid) == [chosen, best]


def test_newest_classifier_run_decides_and_cosine_outranks_other_scales(db):
    pid = _photo(db)
    a = _region_box(db, pid, 0.5, match=0.40, background=0.1)
    b = _region_box(db, pid, 0.5, match=0.45, background=0.1)
    # An older run that scored ``a`` higher no longer counts.
    db.conn.execute(
        """INSERT INTO classifier_match_scores
             (detection_id, classifier_model, labels_fingerprint, max_match_score,
              background_score, score_kind, run_at)
           VALUES (?, 'BioCLIP-2.5', 'old', 0.9, 0.1, 'cosine', '2020-01-01')""", (a,),
    )
    # A logit run is on another scale: its larger number must not win.
    c = _region_box(db, pid, 0.5)
    db.conn.execute(
        """INSERT INTO classifier_match_scores
             (detection_id, classifier_model, labels_fingerprint, max_match_score, score_kind)
           VALUES (?, 'iNat21', 'fp', 12.0, 'logit')""", (c,),
    )
    db.conn.commit()
    assert _order(db, pid) == [b, a, c]


def test_get_detections_default_floor_comes_from_workspace_config(db, monkeypatch):
    pid = _photo(db)
    _raw_det(db, pid, conf=0.3)
    keep = _raw_det(db, pid, conf=0.7)
    calls = _config_recorder(monkeypatch, db, {"detector_confidence": 0.5})
    assert [r["id"] for r in detection_store.get_detections(db, pid)] == [keep]
    assert len(calls) == 1
    _config_recorder(monkeypatch, db, {})
    assert len(detection_store.get_detections(db, pid)) == 2  # default floor 0.2


def test_get_detections_for_photos_shape_and_omissions(db):
    fid = _folder(db)
    p1, p2, p3 = (_photo(db, n, fid) for n in ("1.jpg", "2.jpg", "3.jpg"))
    a = _raw_det(db, p1, conf=0.6)
    b = _raw_det(db, p1, conf=0.9, model="other-det", category="animal", x=0.5)
    _raw_det(db, p2, conf=0.1)
    result = detection_store.get_detections_for_photos(db, [p1, p2, p3], min_conf=0.5)
    assert result == {p1: [
        {"id": b, "x": 0.5, "y": 0.0, "w": 1.0, "h": 1.0, "confidence": 0.9,
         "category": "animal", "detector_model": "other-det", "kept_subject": 0},
        {"id": a, "x": 0.0, "y": 0.0, "w": 1.0, "h": 1.0, "confidence": 0.6,
         "category": "animal", "detector_model": MODEL, "kept_subject": 0},
    ]}
    assert [d["id"] for d in detection_store.get_detections_for_photos(
        db, [p1], min_conf=0, detector_model=MODEL)[p1]] == [a]


def test_get_detections_for_photos_empty_input_skips_config(db, monkeypatch):
    monkeypatch.setattr(db, "get_effective_config",
                        lambda base: pytest.fail("config read"))
    assert detection_store.get_detections_for_photos(db, []) == {}
    assert detection_store.get_detections_for_photos(db, ()) == {}


def test_get_detections_for_photos_default_floor(db, monkeypatch):
    pid = _photo(db)
    _raw_det(db, pid, conf=0.3)
    calls = _config_recorder(monkeypatch, db, {"detector_confidence": 0.5})
    assert detection_store.get_detections_for_photos(db, [pid]) == {}
    assert len(calls) == 1
    _config_recorder(monkeypatch, db, {})
    assert len(detection_store.get_detections_for_photos(db, [pid])[pid]) == 1


def test_get_detections_for_photos_dedups_across_chunks(db):
    fid = _folder(db)
    target = _photo(db, "t.jpg", fid)
    det = _raw_det(db, target)
    fillers = _bulk_photos(db, fid, db_module._SQLITE_PARAM_CHUNK_SIZE)
    statements = _trace(db)
    result = detection_store.get_detections_for_photos(db, [target, *fillers, target], min_conf=0)
    db.conn.set_trace_callback(None)
    selects = [s for s in statements if "FROM detections" in s]
    assert len(selects) == 2
    assert [d["id"] for d in result[target]] == [det]
    assert list(result) == [target]


def test_get_predictions_for_detection_filters_and_orders(db, monkeypatch):
    pid = _photo(db)
    (det_id,) = db.detections.save(pid, [_d()], MODEL)
    db.commit()
    for species, conf, model, fp in [
        ("Robin", 0.4, "clf-a", "fp1"),
        ("Wren", 0.9, "clf-a", "fp1"),
        ("Jay", 0.7, "clf-b", "fp1"),
        ("Crow", 0.8, "clf-a", "fp2"),
    ]:
        db.predictions.add(det_id, species=species, confidence=conf,
                          model=model, labels_fingerprint=fp)
        db.commit()

    def species(rows):
        return [r["species"] for r in rows]

    assert species(detection_store.get_predictions_for_detection(
        db, det_id, min_classifier_conf=0)) == ["Wren", "Crow", "Jay", "Robin"]
    assert species(detection_store.get_predictions_for_detection(
        db, det_id, min_classifier_conf=0.5, classifier_model="clf-a",
    )) == ["Wren", "Crow"]
    assert species(detection_store.get_predictions_for_detection(
        db, det_id, min_classifier_conf=0, classifier_model="clf-a",
        labels_fingerprint="fp1",
    )) == ["Wren", "Robin"]
    calls = _config_recorder(monkeypatch, db, {"classifier_confidence": 0.75})
    assert species(detection_store.get_predictions_for_detection(db, det_id)) == ["Wren", "Crow"]
    assert len(calls) == 1
    _config_recorder(monkeypatch, db, {})
    assert len(detection_store.get_predictions_for_detection(db, det_id)) == 4


# -- clears and deletes ------------------------------------------------------


def test_clear_detections_for_every_model(db):
    fid = _folder(db)
    pid, other = _photo(db, "a.jpg", fid), _photo(db, "b.jpg", fid)
    detection_store.write_detection_batch(db, pid, MODEL, [_d()])
    detection_store.write_detection_batch(db, pid, "other-det", [_d()])
    detection_store.write_detection_batch(db, other, MODEL, [_d()])
    db.detections.clear(pid)
    db.commit()
    assert not db.conn.in_transaction
    with _reader(db) as reader:
        assert reader.execute(
            "SELECT COUNT(*) FROM detections WHERE photo_id = ?", (pid,),
        ).fetchone()[0] == 0
        assert reader.execute(
            "SELECT COUNT(*) FROM detector_runs WHERE photo_id = ?", (pid,),
        ).fetchone()[0] == 0
    assert len(_det_rows(db, other)) == 1
    assert _run_row(db, other) is not None


def test_clear_detections_for_one_model(db):
    pid = _photo(db)
    detection_store.write_detection_batch(db, pid, MODEL, [_d()])
    (kept,) = detection_store.write_detection_batch(db, pid, "other-det", [_d()])
    db.detections.clear(pid, detector_model=MODEL)
    db.commit()
    assert not db.conn.in_transaction
    assert [r["id"] for r in _det_rows(db, pid)] == [kept]
    assert _run_row(db, pid) is None
    assert _run_row(db, pid, "other-det") is not None


def test_get_detection_subject_exposure_ev(db):
    pid = _photo(db)
    det = _raw_det(db, pid)
    assert db.detections.subject_exposure_ev(det) is None
    db.conn.execute(
        """INSERT INTO detection_subjects
             (detection_id, source_key, crop, quality_score, exposure_ev, features)
           VALUES (?, 'k', '{}', 0.5, 0.0, '{}')""",
        (det,),
    )
    db.conn.commit()
    # 0.0 is a real correction, not a missing analysis.
    assert db.detections.subject_exposure_ev(det) == 0.0
    db.conn.execute(
        "UPDATE detection_subjects SET exposure_ev = -1.25 WHERE detection_id = ?",
        (det,),
    )
    assert db.detections.subject_exposure_ev(det) == -1.25
    assert db.detections.subject_exposure_ev(99999) is None


def test_get_detection_ids_for_photos(db):
    fid = _folder(db)
    p1, p2, p3 = (_photo(db, n, fid) for n in ("1.jpg", "2.jpg", "3.jpg"))
    a = _raw_det(db, p1, conf=0.01)
    b = _raw_det(db, p1, model="other-det")
    c = _raw_det(db, p2)
    assert db.detections.get_ids_for_photos([]) == {}
    assert db.detections.get_ids_for_photos(
        iter([p1, p2, p3])) == {p1: {a, b}, p2: {c}}


def test_get_detection_ids_for_photos_chunks_by_900(db):
    fid = _folder(db)
    pids = _bulk_photos(db, fid, 901)
    det = _raw_det(db, pids[-1])
    statements = _trace(db)
    assert db.detections.get_ids_for_photos(pids) == {pids[-1]: {det}}
    db.conn.set_trace_callback(None)
    selects = [s for s in statements if "FROM detections" in s]
    assert [s.count(",") + 1 for s in selects] == [900 + 1, 1 + 1]


def test_delete_detections_by_ids_empty_is_a_no_op(db):
    statements = _trace(db)
    assert detection_store.delete_detections_by_ids(db, []) is None
    db.conn.set_trace_callback(None)
    assert statements == []


def test_delete_detections_by_ids_cascades_and_commits(db):
    pid = _photo(db)
    a, b = db.detections.save(pid, [_d(x=0.1), _d(x=0.2)], MODEL)
    db.predictions.add(a, species="Robin", confidence=0.9, model="clf")
    db.commit()
    detection_store.delete_detections_by_ids(db, {a})
    assert not db.conn.in_transaction
    with _reader(db) as reader:
        assert [r["id"] for r in reader.execute(
            "SELECT id FROM detections WHERE photo_id = ?", (pid,),
        )] == [b]
        assert reader.execute(
            "SELECT COUNT(*) FROM predictions WHERE detection_id = ?", (a,),
        ).fetchone()[0] == 0


def test_delete_detections_by_ids_resyncs_subject_state(db):
    fid = _folder(db)
    moved, cleared = _photo(db, "m.jpg", fid), _photo(db, "c.jpg", fid)
    top = _raw_det(db, moved, conf=0.9)
    nxt = _raw_det(db, moved, conf=0.8)
    only = _raw_det(db, cleared, conf=0.9)
    db.conn.executemany(
        "INSERT INTO photo_subject_state (photo_id, detection_id) VALUES (?, ?)",
        [(moved, top), (cleared, only)],
    )
    db.conn.execute("UPDATE photos SET quality_score = 0.5 WHERE id = ?",
                    (cleared,))
    db.conn.commit()
    detection_store.delete_detections_by_ids(db, [top, only])
    assert not db.conn.in_transaction
    with _reader(db) as reader:
        state = dict(reader.execute(
            "SELECT photo_id, detection_id FROM photo_subject_state",
        ).fetchall())
        quality = reader.execute(
            "SELECT quality_score FROM photos WHERE id = ?", (cleared,),
        ).fetchone()[0]
    assert state == {moved: nxt}
    assert quality is None


def test_delete_detections_by_ids_chunks_by_900(db):
    pid = _photo(db)
    ids = [_raw_det(db, pid, x=i / 10000) for i in range(901)]
    statements = _trace(db)
    detection_store.delete_detections_by_ids(db, ids)
    db.conn.set_trace_callback(None)
    # Cascade sub-programs re-report the statement; count distinct ones.
    deletes = list(dict.fromkeys(
        s for s in statements if s.startswith("DELETE FROM detections")))
    assert [s.count(",") + 1 for s in deletes] == [900, 1]
    assert _det_rows(db, pid) == []


# -- misses ------------------------------------------------------------------


def _miss(db, pid, **cols):
    sets = ", ".join(f"{k} = ?" for k in cols)
    db.conn.execute(f"UPDATE photos SET {sets} WHERE id = ?",
                    (*cols.values(), pid))
    db.conn.commit()


def test_list_misses_categories_order_and_exclusions(db):
    fid = _folder(db)
    ns = _photo(db, "ns.jpg", fid, timestamp="2024-01-01T00:00:00")
    clip = _photo(db, "clip.jpg", fid, timestamp="2024-01-03T00:00:00")
    oof = _photo(db, "oof.jpg", fid, timestamp="2024-01-02T00:00:00")
    rejected = _photo(db, "rej.jpg", fid)
    null_flag = _photo(db, "null.jpg", fid, timestamp="2023-01-01T00:00:00")
    _photo(db, "clean.jpg", fid)
    _miss(db, ns, miss_no_subject=1)
    _miss(db, clip, miss_clipped=1)
    _miss(db, oof, miss_oof=1)
    _miss(db, rejected, miss_clipped=1, flag="rejected")
    _miss(db, null_flag, miss_oof=1, flag=None)

    assert [m["id"] for m in miss_flags.list_misses(db)] == [clip, oof, ns, null_flag]
    assert [m["id"] for m in miss_flags.list_misses(db, "no_subject")] == [ns]
    assert [m["id"] for m in miss_flags.list_misses(db, "clipped")] == [clip]
    assert [m["id"] for m in miss_flags.list_misses(db, "oof")] == [oof, null_flag]
    with pytest.raises(KeyError):
        miss_flags.list_misses(db, "blurry")
    row = miss_flags.list_misses(db, "clipped")[0]
    assert set(row) == {
        "id", "folder_id", "filename", "companion_path", "timestamp",
        "burst_id", "subject_size", "crop_complete", "subject_tenengrad",
        "bg_tenengrad", "miss_no_subject", "miss_clipped", "miss_oof",
        "miss_computed_at", "flag", "raw_detection_conf",
        "detector_confidence_threshold", "detection_box", "detection_conf",
    }


def test_list_misses_since_and_photo_scope(db):
    fid = _folder(db)
    old, new = _photo(db, "old.jpg", fid), _photo(db, "new.jpg", fid)
    _miss(db, old, miss_clipped=1, miss_computed_at="2024-01-01")
    _miss(db, new, miss_clipped=1, miss_computed_at="2024-02-01")
    assert [m["id"] for m in miss_flags.list_misses(db, since="2024-01-15")] == [new]
    assert [m["id"] for m in miss_flags.list_misses(db, "clipped", since="2024-01-15")] == [new]
    assert miss_flags.list_misses(db, photo_ids=[]) == []
    assert [m["id"] for m in miss_flags.list_misses(db, photo_ids={old})] == [old]
    assert miss_flags.list_misses(db, since="2024-01-15", photo_ids=[old]) == []


def test_list_misses_large_photo_scope_is_staged(db):
    fid = _folder(db)
    pids = _bulk_photos(db, fid, db_module._SQLITE_PARAM_CHUNK_SIZE + 1,
                        miss_oof=1)
    got = miss_flags.list_misses(db, photo_ids=pids[1:])
    assert {m["id"] for m in got} == set(pids[1:])


def test_list_misses_is_scoped_to_the_active_workspace(db):
    fid = _folder(db)
    mine = _photo(db, "mine.jpg", fid)
    _miss(db, mine, miss_clipped=1)
    other_ws = db.create_workspace("Other")
    db.commit()
    db.set_active_workspace(other_ws)
    assert miss_flags.list_misses(db) == []
    assert miss_flags.bulk_reject_miss_category(db, "clipped") == []


def test_list_misses_requires_an_active_workspace_before_category(db):
    db.set_active_workspace(None)
    with pytest.raises(RuntimeError, match="No active workspace"):
        miss_flags.list_misses(db, "blurry")


def test_list_misses_empty_skips_config(db, monkeypatch):
    _photo(db)
    monkeypatch.setattr(db, "get_effective_config",
                        lambda base: pytest.fail("config read"))
    assert miss_flags.list_misses(db) == []


def test_list_misses_attaches_primary_and_raw_detections(db, monkeypatch):
    fid = _folder(db)
    calls = _config_recorder(monkeypatch, db, {"detector_confidence": 0.5})
    strong = _photo(db, "s.jpg", fid, timestamp="2024-03-01")
    weak = _photo(db, "w.jpg", fid, timestamp="2024-02-01")
    none = _photo(db, "n.jpg", fid, timestamp="2024-01-01")
    for pid in (strong, weak, none):
        _miss(db, pid, miss_clipped=1)
    _raw_det(db, strong, conf=0.6, x=0.1)
    _raw_det(db, strong, conf=0.8, x=0.2)
    _raw_det(db, strong, conf=0.99, category="person")
    _raw_det(db, strong, conf=0.97, model="full-image")
    _raw_det(db, weak, conf=0.3)
    _raw_det(db, weak, conf=0.4, x=0.3)
    _raw_det(db, none, conf=0.9, category="vehicle")

    misses = {m["id"]: m for m in miss_flags.list_misses(db)}
    assert len(calls) == 1
    s, w, n = misses[strong], misses[weak], misses[none]
    assert s["detection_conf"] == 0.8
    assert json.loads(s["detection_box"]) == {"x": 0.2, "y": 0.0, "w": 1.0, "h": 1.0}
    assert s["raw_detection_conf"] == 0.8
    assert w["detection_box"] is None and w["detection_conf"] is None
    assert w["raw_detection_conf"] == 0.4
    assert n["raw_detection_conf"] is None and n["detection_conf"] is None
    assert {m["detector_confidence_threshold"] for m in misses.values()} == {0.5}


def test_list_misses_default_floor_and_detection_chunks(db):
    fid = _folder(db)
    pids = _bulk_photos(db, fid, 501, miss_oof=1)
    _raw_det(db, pids[0], conf=0.25)
    _raw_det(db, pids[-1], conf=0.15)
    statements = _trace(db)
    misses = {m["id"]: m for m in miss_flags.list_misses(db)}
    db.conn.set_trace_callback(None)
    det_selects = [s for s in statements if "FROM detections" in s
                   and "photo_id IN" in s]
    assert len(det_selects) == 2
    assert misses[pids[0]]["detection_conf"] == 0.25
    assert misses[pids[-1]]["detection_conf"] is None
    assert misses[pids[-1]]["raw_detection_conf"] == 0.15
    assert misses[pids[0]]["detector_confidence_threshold"] == 0.2


def test_clear_miss_flag_zeroes_one_column_and_commits(db):
    pid = _photo(db)
    _miss(db, pid, miss_no_subject=1, miss_clipped=1, miss_oof=1)
    miss_flags.clear_miss_flag(db, pid, "oof")
    miss_flags.clear_miss_flag(db, pid, "no_subject")
    assert not db.conn.in_transaction
    with _reader(db) as reader:
        row = reader.execute(
            "SELECT miss_no_subject, miss_clipped, miss_oof FROM photos WHERE id = ?",
            (pid,),
        ).fetchone()
    assert tuple(row) == (0, 1, 0)
    with pytest.raises(KeyError):
        miss_flags.clear_miss_flag(db, pid, "blurry")


def test_clear_miss_flag_rejects_other_workspace_photos_first(db):
    pid = _photo(db)
    _miss(db, pid, miss_clipped=1)
    db.set_active_workspace(db.create_workspace("Other"))
    with pytest.raises(ValueError, match="does not belong to the active workspace"):
        miss_flags.clear_miss_flag(db, pid, "blurry")
    assert db.conn.execute(
        "SELECT miss_clipped FROM photos WHERE id = ?", (pid,),
    ).fetchone()[0] == 1


def test_bulk_reject_returns_old_values_and_commits(db):
    fid = _folder(db)
    a, b, c, d = (_photo(db, n, fid) for n in ("a.jpg", "b.jpg", "c.jpg", "d.jpg"))
    _miss(db, a, miss_clipped=1)
    _miss(db, b, miss_clipped=1, flag=None)
    _miss(db, c, miss_clipped=1, flag="rejected")
    _miss(db, d, miss_oof=1, flag="flagged")
    affected = miss_flags.bulk_reject_miss_category(db, "clipped")
    assert sorted(affected, key=lambda r: r["photo_id"]) == [
        {"photo_id": a, "old_value": "none"},
        {"photo_id": b, "old_value": None},
    ]
    assert not db.conn.in_transaction
    with _reader(db) as reader:
        flags = dict(reader.execute("SELECT id, flag FROM photos").fetchall())
    assert flags == {a: "rejected", b: "rejected", c: "rejected", d: "flagged"}


def test_bulk_reject_since_and_scope(db):
    fid = _folder(db)
    old, new, other = (_photo(db, n, fid) for n in ("o.jpg", "n.jpg", "x.jpg"))
    _miss(db, old, miss_oof=1, miss_computed_at="2024-01-01")
    _miss(db, new, miss_oof=1, miss_computed_at="2024-02-01")
    _miss(db, other, miss_oof=1, miss_computed_at="2024-02-01")
    assert miss_flags.bulk_reject_miss_category(db, "oof", photo_ids=[]) == []
    assert miss_flags.bulk_reject_miss_category(
        db, "oof", since="2024-01-15", photo_ids=[new, old],
    ) == [{"photo_id": new, "old_value": "none"}]
    assert miss_flags.bulk_reject_miss_category(db, "oof", since="2024-01-15") == [
        {"photo_id": other, "old_value": "none"},
    ]
    assert miss_flags.bulk_reject_miss_category(db, "oof") == [
        {"photo_id": old, "old_value": "none"},
    ]


def test_bulk_reject_validates_category_before_workspace(db):
    db.set_active_workspace(None)
    with pytest.raises(KeyError):
        miss_flags.bulk_reject_miss_category(db, "blurry")
    with pytest.raises(RuntimeError, match="No active workspace"):
        miss_flags.bulk_reject_miss_category(db, "oof")


def test_bulk_reject_uses_shared_flag_writer_chunks(db):
    fid = _folder(db)
    pids = _bulk_photos(db, fid, 801, miss_no_subject=1)
    statements = _trace(db)
    affected = miss_flags.bulk_reject_miss_category(db, "no_subject")
    db.conn.set_trace_callback(None)
    # Distinct texts, in order: the trace callback re-reports the parent
    # statement each time the per-row duplicate_rejections trigger fires.
    updates = list(dict.fromkeys(
        s for s in statements if s.startswith("UPDATE photos SET flag")
    ))
    assert [s.count(",") + 1 for s in updates] == [800, 1]
    assert {a["photo_id"] for a in affected} == set(pids)


def test_get_detection_confidence_summary_covers_every_model_and_chunks(
        db, monkeypatch):
    fid = _folder(db)
    a = _photo(db, "a.jpg", fid)
    b = _photo(db, "b.jpg", fid)
    bare = _photo(db, "bare.jpg", fid)
    _raw_det(db, a, conf=0.3, x=0.0)
    _raw_det(db, a, conf=0.05, model="other-detector", x=0.1)
    _raw_det(db, b, conf=None, x=0.0)
    assert db.detections.confidence_summary([]) == []
    monkeypatch.setattr(db_module, "_SQLITE_PARAM_CHUNK_SIZE", 2)
    statements = _trace(db)
    rows = db.detections.confidence_summary([a, b, bare])
    db.conn.set_trace_callback(None)
    # No confidence floor and no model filter; a photo without detections
    # has no row.
    assert sorted(tuple(r) for r in rows) == [(a, 0.3, 2, 0), (b, None, 1, 0)]
    assert len([s for s in statements if "MAX(detector_confidence)" in s]) == 2


# -- structure ---------------------------------------------------------------

# Coordinated detection operations in the services: each adds a config
# floor, workspace/filter scope, the pinned-run lookup or a follow-up step
# before or after the repository call.
_DELEGATING_DETECTION_FUNCTIONS = (
    (detection_store, "write_detection_batch"),
    (detection_store, "get_detections"),
    (detection_store, "get_detections_for_photos"),
    (detection_store, "get_predictions_for_detection"),
    (detection_store, "delete_detections_by_ids"),
    (miss_flags, "list_misses"),
    (miss_flags, "clear_miss_flag"),
    (miss_flags, "bulk_reject_miss_category"),
)

# The modules that compose the repository methods below.
_DETECTION_SERVICES = ("detection_store.py", "miss_flags.py")

_REMOVED_DETECTION_WRAPPERS = (
    "_upsert_detection_rows",
    "save_detections",
    "get_existing_detection_photo_ids",
    "clear_detections",
    "get_detection_ids_for_photos",
    "get_detection_subject_exposure_ev",
    "get_detection_confidence_summary",
)

# Repository methods reached only through the service functions above.
_FACADE_ONLY_DETECTION_METHODS = (
    "write_batch", "get", "get_for_photos", "get_predictions",
    "delete_by_ids", "miss_column", "miss_where", "list_miss_photos",
    "attach_miss_detections", "clear_miss_flag", "select_misses_to_reject",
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


@pytest.mark.parametrize(
    "module,name", _DELEGATING_DETECTION_FUNCTIONS,
    ids=[name for _module, name in _DELEGATING_DETECTION_FUNCTIONS],
)
def test_detection_function_delegates_to_repository(module, name):
    attrs = _db_attrs(getattr(module, name))
    assert "conn" not in attrs, (
        f"{name} touches db.conn; move the SQL to DetectionsRepository"
    )
    assert "detections" in attrs, (
        f"{name} no longer delegates to DetectionsRepository"
    )
    assert not hasattr(Database, name), f"Database.{name} came back"


def test_detections_is_a_fresh_repository_on_the_connection_per_access(db, monkeypatch):
    """``db.detections`` builds a new repository each time, never a cached one.

    It never commits, so it carries no commit helper.
    """
    first, second = db.detections, db.detections
    assert isinstance(first, DetectionsRepository)
    assert first is not second
    assert first.conn is db.conn
    assert not hasattr(first, "commit_with_retry")


def test_detections_has_no_forwarding_wrappers_on_database():
    """The pass-through operations are reached through ``db.detections``."""
    for name in _REMOVED_DETECTION_WRAPPERS:
        assert not hasattr(Database, name), f"Database.{name} came back; call db.detections"
    accessor = Database.__dict__["detections"]
    assert isinstance(accessor, property)
    attrs = _self_attrs(accessor.fget)
    assert "_detections_repository" in attrs
    assert "conn" not in attrs


def test_production_code_uses_facade_for_coordinated_detection_work():
    """Nothing outside the data layer reaches past a detection service."""
    import re
    from pathlib import Path

    root = Path(__file__).resolve().parents[1]
    pattern = re.compile(
        r"\.detections\.(" + "|".join(_FACADE_ONLY_DETECTION_METHODS) + r")\("
    )
    offenders = []
    for path in sorted(root.rglob("*.py")):
        rel = path.relative_to(root)
        if rel.parts[0] in ("tests", "repositories") or rel.name == "db.py":
            continue
        if rel.parts[0] == "services" and rel.name in _DETECTION_SERVICES:
            continue
        text = path.read_text(encoding="utf-8")
        offenders += [f"{rel}: {m.group(0)}" for m in pattern.finditer(text)]
    assert offenders == [], (
        "Call the service instead (detection_store.write_detection_batch, "
        "detection_store.get_detections, miss_flags.list_misses, "
        f"detection_store.delete_detections_by_ids, ...): {offenders}"
    )


def test_pin_check_comes_from_the_model_runs_domain():
    """``detector_run_is_pinned`` belongs to the model-runs domain."""
    assert "model_runs" in _db_attrs(detection_store.write_detection_batch)


@pytest.mark.parametrize("fn", [
    detection_store.detector_floor, detection_store.get_predictions_for_detection, miss_flags.list_misses,
])
def test_floors_read_config_through_the_facade(fn):
    assert "get_effective_config" in _db_attrs(fn)


@pytest.mark.parametrize("fn", [miss_flags.list_misses, miss_flags.bulk_reject_miss_category])
def test_misses_scope_through_the_facade(fn):
    attrs = _db_attrs(fn)
    assert "require_workspace_id" in attrs
    # The scope is staged from ``db.stats`` through the joined-unit helper.
    assert "staged_scope_clause" in inspect.getsource(fn)


def test_repository_imports_no_db_code():
    import repositories.detections as module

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


def test_workspace_miss_rows_read_visible_photos_with_their_best_scores(db):
    pid = _photo(db)
    bare = _photo(db, "b.jpg")
    _raw_det(db, pid, conf=0.3)
    _raw_det(db, pid, conf=0.7, x=0.5)
    _raw_det(db, pid, conf=0.95, model="full-image")
    _raw_det(db, pid, conf=0.99, category="person", x=0.7)
    rows = {r["id"]: r for r in db.detections.workspace_miss_rows(db.active_workspace_id, 0.5)}
    assert set(rows) == {pid, bare}
    assert rows[pid]["detection_conf"] == 0.7
    assert rows[pid]["max_prediction_conf"] is None
    assert rows[bare]["detection_conf"] is None
    high = {r["id"]: r for r in db.detections.workspace_miss_rows(db.active_workspace_id, 0.8)}
    assert high[pid]["detection_conf"] is None
    other = db.create_workspace("Other")
    db.commit()
    assert db.detections.workspace_miss_rows(other, 0.5) == []


def test_miss_detection_rows_skip_full_image_and_non_animal_rows(db):
    a = _photo(db)
    b = _photo(db, "b.jpg")
    _raw_det(db, a, conf=0.3)
    _raw_det(db, a, conf=0.7, x=0.5)
    _raw_det(db, a, conf=0.9, model="full-image")
    _raw_det(db, b, conf=0.9, category="person")
    rows = db.detections.miss_detection_rows([a, b])
    assert [(r["photo_id"], r["detector_confidence"]) for r in rows] == [(a, 0.7), (a, 0.3)]


def test_write_miss_flags_updates_each_photo_without_committing(db):
    a = _photo(db)
    b = _photo(db, "b.jpg")
    db.detections.write_miss_flags([(1, 0, 0, "t1", a), (0, 1, 1, "t2", b)])
    assert db.in_transaction
    rows = {
        r["id"]: tuple(r)[1:] for r in db.conn.execute(
            "SELECT id, miss_no_subject, miss_clipped, miss_oof, miss_computed_at "
            "FROM photos WHERE id IN (?, ?)", (a, b),
        )
    }
    assert rows == {a: (1, 0, 0, "t1"), b: (0, 1, 1, "t2")}
    assert _reader(db).execute(
        "SELECT miss_computed_at FROM photos WHERE id = ?", (a,),
    ).fetchone()[0] is None
    db.rollback()


def test_snapshot_excludes_only_requested_model_in_nullable_legacy_storage():
    # Fresh schema requires a model; an older nullable table must still expose
    # unknown-model rows to stale-output cleanup instead of hiding them.
    with sqlite3.connect(':memory:') as conn:
        conn.row_factory = sqlite3.Row
        conn.execute('CREATE TABLE detections(id INTEGER, photo_id INTEGER, detector_model TEXT)')
        conn.executemany('INSERT INTO detections VALUES (?, 1, ?)', [
            (1, None), (2, 'megadetector-v6'), (3, 'reviewer-selected')])
        repo = DetectionsRepository(conn)
        assert repo.get_ids_for_photos([1]) == {1: {1, 2, 3}}
        assert repo.get_ids_for_photos([1], exclude_model='reviewer-selected') == {1: {1, 2}}


@pytest.mark.parametrize("replace_runtime", [False, True])
def test_bound_detector_runtime_retires_changed_frame_masks_and_old_run_rows(db, tmp_path, replace_runtime):
    from repositories.masks_features import MaskQuality
    from services.detection_store import write_detection_batch

    pid = _photo(db)
    boxes = [{"box": dict(x=x, y=.1, w=.2, h=.2), "confidence": .9, "frame_id": "a" * 64} for x in (.1, .6)]
    kept, stale = write_detection_batch(db, pid, "megadetector-v6", boxes, "synthetic-runtime")
    assert db.model_runs.detector_runtime_fingerprint(pid, "megadetector-v6") == "synthetic-runtime"
    assert db.detections.row(kept)["frame_id"] == "a" * 64
    db.predictions.add(kept, "Synthetic bird", .9, "synthetic-classifier", status="accepted")
    png = tmp_path / "immutable.png"
    png.write_bytes(b"synthetic immutable artifact, never decoded")
    db.masks_features.upsert_mask(pid, "sam2-small", str(png), "megadetector-v6", (.1, .1, .2, .2),
                                  MaskQuality(subject_detail=123, subject_detail_px=100))
    db.subjects.set_choice(pid, kept)
    db.photo_review.set_rating(pid, 5)
    boxes[0]["frame_id"] = "b" * 64
    assert write_detection_batch(db, pid, "megadetector-v6", boxes[:1],
                                 "replacement-runtime" if replace_runtime else "synthetic-runtime",
                                 force_runtime_replace=True) == [kept]
    assert db.detections.row(stale) is None
    assert db.masks_features.get_mask(pid, "sam2-small") is None
    assert png.exists()
    assert db.subjects.choice(pid)["detection_id"] == kept
    assert db.photos.get(pid)["rating"] == 5
    if not replace_runtime:
        assert db.conn.execute("SELECT species FROM predictions WHERE detection_id=?", (kept,)).fetchone()[0] == "Synthetic bird"
