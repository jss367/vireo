"""Behavior pins for the masks/features domain of ``Database``.

The tests exercise the SAM-mask, pipeline-feature and embedding operations
through the ``db.masks_features`` accessor and the coordinated ``Database``
methods that stay on the façade; the structural tests at the end pin the
accessor's shape and keep the old forwarding wrappers gone. They cover mask rows and
variant activation, the storage-cleanup deletes and their masks-directory
containment check, the per-variant coverage and rerun warning, the
pipeline-feature and raw-analysis writers, the mask and eye-keypoint stage
selectors, and the DINOv2 / per-model embedding stores.
"""

import ast
import contextlib
import inspect
import json
import os
import sqlite3
import textwrap

import config as cfg
import db as db_module
import pytest
from canonical_schema import highlight_ranking_triggers
from db import Database
from repositories.masks_features import MaskQuality, MasksFeaturesRepository, PipelineFeatures, safe_remove_mask_file
from services import detection_store, photo_ingest, subject_masks, workspace_folders

BOX = (0.1, 0.2, 0.3, 0.4)
OTHER_BOX = (0.5, 0.5, 0.2, 0.2)


@pytest.fixture(autouse=True)
def isolated_config(tmp_path, monkeypatch):
    monkeypatch.setattr(cfg, "CONFIG_PATH", str(tmp_path / "config.json"))


@contextlib.contextmanager
def _reader(db):
    """A second connection: sees only what the façade has committed."""
    conn = sqlite3.connect(db._db_path)
    conn.row_factory = sqlite3.Row
    try:
        yield conn
    finally:
        conn.close()


def _folder(db, path="/photos"):
    return workspace_folders.add_folder(db, path, name=os.path.basename(path))


def _photo(db, name, folder_id=None):
    fid = folder_id if folder_id is not None else _folder(db)
    return photo_ingest.add_photo(
        db, folder_id=fid, filename=name, extension=".jpg",
        file_size=1, file_mtime=1.0, timestamp=None, width=40, height=30,
    )


def _det(db, photo_id, detector_model="megadetector-v6", conf=0.9, box=BOX,
         category="animal"):
    cur = db.conn.execute(
        """INSERT INTO detections
             (photo_id, detector_model, box_x, box_y, box_w, box_h,
              detector_confidence, category)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
        (photo_id, detector_model, *box, conf, category),
    )
    db.conn.commit()
    return cur.lastrowid


def _mask(db, photo_id, variant="sam2-small", path=None,
          detector_model="megadetector-v6", box=BOX, leave_open=False, **features):
    db.masks_features.upsert_mask(
        photo_id, variant, path or f"/nowhere/{photo_id}_{variant}.png",
        detector_model, box, MaskQuality(**features),
    )
    if not leave_open:
        db.commit()


def _row(db, photo_id):
    return db.conn.execute(
        "SELECT * FROM photos WHERE id=?", (photo_id,),
    ).fetchone()


def _set_floor(db, value):
    db.workspaces.update(
        db._ws_id(), config_overrides={"detector_confidence": value},
    )
    db.commit()


def _masks_dir(db):
    d = os.path.join(os.path.dirname(db._db_path), "masks")
    os.makedirs(d, exist_ok=True)
    return d


def _mask_file(db, name):
    path = os.path.join(_masks_dir(db), name)
    with open(path, "wb") as f:
        f.write(b"x" * 10)
    return path


def _other_workspace_photo(db, name="foreign.jpg"):
    home = db._ws_id()
    other = db.create_workspace("Other")
    db.commit()
    db.set_active_workspace(other)
    pid = _photo(db, name, folder_id=_folder(db, "/elsewhere"))
    db.set_active_workspace(home)
    return pid


def _commit_recorder(monkeypatch):
    calls = []
    real = db_module.commit_with_retry

    def recording(conn, *args, **kwargs):
        calls.append(conn)
        return real(conn, *args, **kwargs)

    monkeypatch.setattr(db_module, "commit_with_retry", recording)
    return calls


# -- mask rows ----------------------------------------------------------------


def test_get_photo_mask_returns_dict_or_none(db):
    pid = _photo(db, "a.jpg")
    assert db.masks_features.get_mask(pid, "sam2-small") is None
    _mask(db, pid, subject_size=0.25)
    row = db.masks_features.get_mask(pid, "sam2-small")
    assert isinstance(row, dict)
    assert row["photo_id"] == pid
    assert row["variant"] == "sam2-small"
    assert row["subject_size"] == 0.25
    assert (row["prompt_x"], row["prompt_y"], row["prompt_w"],
            row["prompt_h"]) == BOX


def test_list_masks_for_photo_orders_newest_first(db):
    pid = _photo(db, "a.jpg")
    assert db.masks_features.list_masks_for_photo(pid) == []
    _mask(db, pid, "old")
    _mask(db, pid, "new")
    db.conn.execute(
        "UPDATE photo_masks SET created_at = CASE variant "
        "WHEN 'old' THEN 100 ELSE 200 END"
    )
    db.conn.commit()
    rows = db.masks_features.list_masks_for_photo(pid)
    assert [r["variant"] for r in rows] == ["new", "old"]
    assert all(isinstance(r, dict) for r in rows)


def test_upsert_photo_mask_inserts_replaces_and_leave_commit_to_caller(db, monkeypatch):
    pid = _photo(db, "a.jpg")
    calls = _commit_recorder(monkeypatch)
    _mask(db, pid, path="/m/a.png", subject_size=0.1, subject_tenengrad=1.0,
          bg_tenengrad=2.0, crop_complete=1.0, quality_input_recipe="r1",
          subject_clip_high=0.01, subject_clip_low=0.02, subject_y_median=0.5,
          bg_separation=3.0, phash_crop="abc", noise_estimate=0.7)
    assert calls == []  # the repository never commits
    with _reader(db) as reader:
        row = reader.execute("SELECT * FROM photo_masks").fetchone()
    assert row["path"] == "/m/a.png"
    assert isinstance(row["created_at"], int)
    assert row["quality_input_recipe"] == "r1"
    assert row["phash_crop"] == "abc"
    assert row["noise_estimate"] == 0.7

    _mask(db, pid, path="/m/b.png", detector_model="other", box=OTHER_BOX)
    rows = db.masks_features.list_masks_for_photo(pid)
    assert len(rows) == 1
    assert rows[0]["path"] == "/m/b.png"
    assert rows[0]["detector_model"] == "other"
    assert rows[0]["prompt_x"] == OTHER_BOX[0]
    # Every feature column is replaced, not merged.
    assert rows[0]["subject_size"] is None
    assert rows[0]["phash_crop"] is None


def test_upsert_photo_mask_without_commit_leaves_transaction_open(db):
    pid = _photo(db, "a.jpg")
    _mask(db, pid, leave_open=True)
    assert db.conn.in_transaction
    with _reader(db) as reader:
        assert reader.execute("SELECT COUNT(*) FROM photo_masks").fetchone()[0] == 0
    db.conn.commit()


# -- set_active_mask_variant --------------------------------------------------


def test_set_active_mask_variant_missing_row_raises(db):
    pid = _photo(db, "a.jpg")
    with pytest.raises(ValueError, match=rf"No photo_masks row for photo {pid} variant 'nope'"):
        subject_masks.set_active_mask_variant(db, pid, "nope")
        db.commit()


def test_set_active_mask_variant_denormalizes_and_leave_commit_to_caller(db, monkeypatch):
    pid = _photo(db, "a.jpg")
    _det(db, pid)
    _mask(db, pid, path="/m/a.png", subject_size=0.3, subject_tenengrad=1.5,
          bg_tenengrad=0.5, crop_complete=1.0, quality_input_recipe="rec",
          subject_clip_high=0.1, subject_clip_low=0.2, subject_y_median=0.4,
          bg_separation=2.5, phash_crop="ff", noise_estimate=0.05)
    calls = _commit_recorder(monkeypatch)
    subject_masks.set_active_mask_variant(db, pid, "sam2-small")
    db.commit()
    assert calls == []  # the repository never commits
    with _reader(db) as reader:
        p = reader.execute("SELECT * FROM photos WHERE id=?", (pid,)).fetchone()
    assert p["mask_path"] == "/m/a.png"
    assert p["active_mask_variant"] == "sam2-small"
    assert p["subject_size"] == 0.3
    assert p["subject_tenengrad"] == 1.5
    assert p["bg_tenengrad"] == 0.5
    assert p["crop_complete"] == 1.0
    assert p["quality_input_recipe"] == "rec"
    assert p["subject_clip_high"] == 0.1
    assert p["subject_clip_low"] == 0.2
    assert p["subject_y_median"] == 0.4
    assert p["bg_separation"] == 2.5
    assert p["phash_crop"] == "ff"
    assert p["noise_estimate"] == 0.05


def test_active_mask_variant_and_mask_path_reads(db):
    pid = _photo(db, "a.jpg")
    assert db.masks_features.active_variant(pid) is None
    assert db.masks_features.photo_mask_path(pid) is None
    assert db.masks_features.active_variant(99999) is None
    assert db.masks_features.photo_mask_path(99999) is None
    _det(db, pid)
    _mask(db, pid, path="/m/a.png")
    subject_masks.set_active_mask_variant(db, pid, "sam2-small")
    db.commit()
    assert db.masks_features.active_variant(pid) == "sam2-small"
    assert db.masks_features.photo_mask_path(pid) == "/m/a.png"


def test_set_active_mask_variant_without_commit(db):
    pid = _photo(db, "a.jpg")
    _det(db, pid)
    _mask(db, pid)
    subject_masks.set_active_mask_variant(db, pid, "sam2-small")
    assert db.conn.in_transaction
    with _reader(db) as reader:
        row = reader.execute(
            "SELECT active_mask_variant FROM photos WHERE id=?", (pid,),
        ).fetchone()
    assert row["active_mask_variant"] is None
    db.conn.commit()


@pytest.mark.parametrize("mask_kwargs", [
    {"box": OTHER_BOX},
    {"detector_model": "other-det"},
])
def test_set_active_mask_variant_rejects_mask_of_another_subject(db, mask_kwargs):
    pid = _photo(db, "a.jpg")
    _det(db, pid)
    _mask(db, pid, **mask_kwargs)
    with pytest.raises(ValueError, match="belongs to another subject"):
        subject_masks.set_active_mask_variant(db, pid, "sam2-small")
        db.commit()
    assert _row(db, pid)["active_mask_variant"] is None


def test_set_active_mask_variant_uses_primary_ordering(db):
    """The top-ordered detection is the primary; a secondary's mask is rejected."""
    pid = _photo(db, "a.jpg")
    _det(db, pid, conf=0.95, box=BOX)
    _det(db, pid, conf=0.5, box=OTHER_BOX)
    _mask(db, pid, "primary", box=BOX)
    _mask(db, pid, "secondary", box=OTHER_BOX)
    with pytest.raises(ValueError, match="another subject"):
        subject_masks.set_active_mask_variant(db, pid, "secondary")
        db.commit()
    subject_masks.set_active_mask_variant(db, pid, "primary")
    db.commit()
    assert _row(db, pid)["active_mask_variant"] == "primary"


def test_set_active_mask_variant_accepts_pre_detection_migration_row(db):
    pid = _photo(db, "a.jpg")
    _mask(db, pid, "unknown", path="/m/legacy.png")
    subject_masks.set_active_mask_variant(db, pid, "unknown")
    db.commit()
    p = _row(db, pid)
    assert p["active_mask_variant"] == "unknown"
    assert p["mask_path"] == "/m/legacy.png"


def test_set_active_mask_variant_rejects_when_only_detector_run_exists(db):
    pid = _photo(db, "a.jpg")
    db.model_runs.record_detector_run(pid, "megadetector-v6", 0)
    db.commit()
    _mask(db, pid)
    with pytest.raises(ValueError, match="another subject"):
        subject_masks.set_active_mask_variant(db, pid, "sam2-small")
        db.commit()


def test_set_active_mask_variant_reads_floor_from_workspace_config(db):
    pid = _photo(db, "a.jpg")
    _det(db, pid, conf=0.5)
    _mask(db, pid)
    _set_floor(db, 0.6)
    with pytest.raises(ValueError, match="another subject"):
        subject_masks.set_active_mask_variant(db, pid, "sam2-small")
        db.commit()
    _set_floor(db, 0.4)
    subject_masks.set_active_mask_variant(db, pid, "sam2-small")
    db.commit()
    assert _row(db, pid)["active_mask_variant"] == "sam2-small"


def test_set_active_mask_variant_weak_rescue_lowers_floor_for_megadetector(db):
    pid = _photo(db, "a.jpg")
    _det(db, pid, conf=0.1)
    _mask(db, pid)
    with pytest.raises(ValueError, match="another subject"):
        subject_masks.set_active_mask_variant(db, pid, "sam2-small")
        db.commit()
    subject_masks.set_active_mask_variant(db, pid, "sam2-small", weak_rescue_min_conf=0.05)
    db.commit()
    assert _row(db, pid)["active_mask_variant"] == "sam2-small"


def test_set_active_mask_variant_weak_rescue_keeps_reviewer_region(db):
    pid = _photo(db, "a.jpg")
    _det(db, pid, conf=0.1)
    reviewer_box = (0.5, 0.5, 0.3, 0.3)
    _det(db, pid, detector_model="reviewer-selected", conf=1, box=reviewer_box)
    _mask(db, pid, detector_model="reviewer-selected", box=reviewer_box)
    subject_masks.set_active_mask_variant(db, pid, "sam2-small", weak_rescue_min_conf=0.05)
    db.commit()
    assert _row(db, pid)["active_mask_variant"] == "sam2-small"


def test_set_active_mask_variant_weak_rescue_only_considers_megadetector(db):
    pid = _photo(db, "a.jpg")
    _det(db, pid, detector_model="yolo", conf=0.9)
    _mask(db, pid, detector_model="yolo")
    # Without rescue the yolo box is the primary and matches.
    subject_masks.set_active_mask_variant(db, pid, "sam2-small")
    db.commit()
    db.conn.rollback()
    with pytest.raises(ValueError, match="another subject"):
        subject_masks.set_active_mask_variant(db, pid, "sam2-small", weak_rescue_min_conf=0.05)
        db.commit()


# -- masks directory containment ----------------------------------------------


def test_masks_dir_real(db, tmp_path):
    assert db._masks_dir_real() == os.path.realpath(str(tmp_path / "masks"))
    db._db_path = ":memory:"
    assert db._masks_dir_real() is None
    db._db_path = "bare.db"
    assert db._masks_dir_real() is None


def test_safe_remove_mask_file_removes_only_inside_masks_dir(db, tmp_path):
    inside = _mask_file(db, "a.png")
    outside = tmp_path / "outside.png"
    outside.write_bytes(b"x")
    safe_remove_mask_file(db._masks_dir_real(), None)
    safe_remove_mask_file(db._masks_dir_real(), "")
    safe_remove_mask_file(db._masks_dir_real(), str(outside))
    assert outside.exists()
    # The masks directory itself is inside the root but is not a file.
    safe_remove_mask_file(db._masks_dir_real(), _masks_dir(db))
    assert os.path.isdir(_masks_dir(db))
    safe_remove_mask_file(db._masks_dir_real(), os.path.join(_masks_dir(db), "missing.png"))
    safe_remove_mask_file(db._masks_dir_real(), inside)
    assert not os.path.exists(inside)


def test_safe_remove_mask_file_refuses_without_masks_dir(db):
    inside = _mask_file(db, "a.png")
    db._db_path = ":memory:"
    safe_remove_mask_file(db._masks_dir_real(), inside)
    assert os.path.exists(inside)


def test_safe_remove_mask_file_tolerates_os_errors(db, monkeypatch):
    inside = _mask_file(db, "a.png")
    unresolvable = os.path.join(_masks_dir(db), "bad.png")
    real_realpath = os.path.realpath

    def realpath(p, *args, **kwargs):
        if p == unresolvable:
            raise OSError("cannot resolve")
        return real_realpath(p, *args, **kwargs)

    monkeypatch.setattr(os.path, "realpath", realpath)
    safe_remove_mask_file(db._masks_dir_real(), unresolvable)

    def boom(path):
        raise OSError("busy")

    monkeypatch.setattr(os, "remove", boom)
    safe_remove_mask_file(db._masks_dir_real(), inside)
    assert os.path.exists(inside)


# -- cleanup deletes -----------------------------------------------------------


def test_delete_masks_for_variant_refuses_active_variant(db):
    pid = _photo(db, "a.jpg")
    _det(db, pid)
    _mask(db, pid)
    subject_masks.set_active_mask_variant(db, pid, "sam2-small")
    db.commit()
    with pytest.raises(ValueError, match=r"Variant 'sam2-small' is active for 1 photo\(s\)"):
        db.masks_features.delete_for_variant("sam2-small")
        db.commit()
    assert db.masks_features.get_mask(pid, "sam2-small") is not None


def test_delete_masks_for_variant_removes_rows_and_contained_files(db, tmp_path, monkeypatch):
    fid = _folder(db)
    a, b, c = (_photo(db, n, fid) for n in ("a.jpg", "b.jpg", "c.jpg"))
    fa = _mask_file(db, "a.png")
    outside = tmp_path / "b.png"
    outside.write_bytes(b"x")
    _mask(db, a, "large", path=fa)
    _mask(db, b, "large", path=str(outside))
    _mask(db, c, "small")
    calls = _commit_recorder(monkeypatch)
    assert db.masks_features.delete_for_variant("large") == 2
    assert calls == []  # the repository never commits
    db.commit()
    assert not os.path.exists(fa)
    assert outside.exists()
    with _reader(db) as reader:
        variants = [r[0] for r in reader.execute("SELECT variant FROM photo_masks")]
    assert variants == ["small"]
    assert db.masks_features.delete_for_variant("absent") == 0


def test_delete_inactive_masks(db, monkeypatch):
    fid = _folder(db)
    a, b = _photo(db, "a.jpg", fid), _photo(db, "b.jpg", fid)
    fa_old = _mask_file(db, "a_old.png")
    fa_new = _mask_file(db, "a_new.png")
    _mask(db, a, "new", path=fa_new)
    _mask(db, a, "old", path=fa_old)
    subject_masks.set_active_mask_variant(db, a, "new")
    db.commit()
    # b has masks but no active variant: never touched.
    _mask(db, b, "x")
    _mask(db, b, "y")
    calls = _commit_recorder(monkeypatch)
    assert db.masks_features.delete_inactive() == 1
    assert calls == []  # the repository never commits
    db.commit()
    assert not os.path.exists(fa_old)
    assert os.path.exists(fa_new)
    with _reader(db) as reader:
        rows = sorted(tuple(r) for r in reader.execute(
            "SELECT photo_id, variant FROM photo_masks"))
    assert rows == [(a, "new"), (b, "x"), (b, "y")]
    assert db.masks_features.delete_inactive() == 0


def test_drop_cache_entry_pins_the_row_to_the_supplied_path(db):
    # The DELETE must guard by path so a concurrent writer that has
    # published a replacement generation (mask files use unique
    # generation paths) is not discarded along with the row that was
    # measured as corrupt.
    pid = _photo(db, "a.jpg")
    old = _mask_file(db, "old.png")
    _mask(db, pid, "sam2-small", path=old, subject_size=0.3,
          subject_tenengrad=1.5)
    # Simulate a concurrent writer publishing a new generation for the
    # same (photo_id, variant). The mask file's generation path differs.
    fresh = _mask_file(db, "fresh.png")
    db.conn.execute(
        "UPDATE photo_masks SET path=? WHERE photo_id=? AND variant=?",
        (fresh, pid, "sam2-small"),
    )
    db.commit()

    # The caller still holds a snapshot that names the old path.
    dropped = db.masks_features.drop_cache_entry(pid, "sam2-small", old)
    db.commit()

    assert dropped is False
    row = db.masks_features.get_mask(pid, "sam2-small")
    assert row is not None and row["path"] == fresh
    # The fresh file stays; only the mismatched old path was offered.
    assert os.path.exists(fresh)


def test_drop_cache_entry_clears_the_active_projection_in_the_same_transaction(db):
    # The corrupt row is the photo's active variant: dropping just
    # ``photo_masks`` leaves ``photos.mask_path`` / ``active_mask_variant``
    # and every denormalized feature column pointing at the invalid
    # generation. Downstream consumers (readiness checks, mask-based
    # filters) would still treat the photo as masked even though its
    # backing row is gone. The eye projection must come down too: the
    # eye stage skips a photo whose stored fingerprint matches the
    # pipeline's current version, so leaving a stale fingerprint would
    # strand the regenerated mask's keypoints.
    pid = _photo(db, "a.jpg")
    _det(db, pid)
    fa = _mask_file(db, "active.png")
    _mask(db, pid, "sam2-small", path=fa, subject_size=0.3,
          subject_tenengrad=1.5)
    subject_masks.set_active_mask_variant(db, pid, "sam2-small")
    db.conn.execute(
        "UPDATE photos SET eye_x=?, eye_y=?, eye_conf=?, eye_tenengrad=?, "
        "eye_kp_fingerprint=? WHERE id=?",
        (0.4, 0.5, 0.9, 2.5, "kp-v1:stale", pid),
    )
    db.commit()
    before = _row(db, pid)
    assert before["active_mask_variant"] == "sam2-small"
    assert before["mask_path"] == fa
    assert before["subject_size"] == 0.3
    assert before["subject_tenengrad"] == 1.5
    assert before["eye_kp_fingerprint"] == "kp-v1:stale"

    assert db.masks_features.drop_cache_entry(pid, "sam2-small", fa) is True
    db.commit()

    after = _row(db, pid)
    assert after["active_mask_variant"] is None
    assert after["mask_path"] is None
    for col in (
        "subject_size", "subject_tenengrad", "bg_tenengrad", "crop_complete",
        "quality_input_recipe", "subject_clip_high", "subject_clip_low",
        "subject_y_median", "bg_separation", "phash_crop", "noise_estimate",
        "subject_detail", "subject_detail_px",
        "eye_x", "eye_y", "eye_conf", "eye_tenengrad", "eye_kp_fingerprint",
    ):
        assert after[col] is None, f"{col} should be cleared when the active row drops"
    assert not os.path.exists(fa)


def test_drop_cache_entry_preserves_another_variants_active_projection(db):
    # Only the projection that still matches (variant, path) is
    # cleared. A different variant may have been activated since the
    # measurement snapshot, and its denormalized columns stay intact.
    pid = _photo(db, "a.jpg")
    _det(db, pid)
    fa_old = _mask_file(db, "old.png")
    fa_new = _mask_file(db, "new.png")
    _mask(db, pid, "sam2-small", path=fa_old, subject_size=0.3,
          subject_tenengrad=1.5)
    _mask(db, pid, "sam2-base", path=fa_new, subject_size=0.6,
          subject_tenengrad=4.0)
    subject_masks.set_active_mask_variant(db, pid, "sam2-base")
    db.commit()
    before = _row(db, pid)
    assert before["active_mask_variant"] == "sam2-base"

    dropped = db.masks_features.drop_cache_entry(pid, "sam2-small", fa_old)
    db.commit()

    assert dropped is True
    assert db.masks_features.get_mask(pid, "sam2-small") is None
    # The active variant's projection is untouched.
    after = _row(db, pid)
    assert after["active_mask_variant"] == "sam2-base"
    assert after["mask_path"] == fa_new
    assert after["subject_size"] == 0.6
    assert after["subject_tenengrad"] == 4.0
    # The sam2-base row is also untouched.
    assert db.masks_features.get_mask(pid, "sam2-base")["path"] == fa_new


def test_drop_cache_entry_leaves_the_file_when_the_row_did_not_match(db):
    # When another connection has already replaced the generation, the
    # old path argument matches no row. The file on disk is not
    # unlinked, because it may be the fresh generation's file.
    pid = _photo(db, "a.jpg")
    old = _mask_file(db, "stale-but-not-ours.png")
    _mask(db, pid, "sam2-small", path="/nowhere/some-other-path.png")

    assert db.masks_features.drop_cache_entry(pid, "sam2-small", old) is False
    db.commit()

    assert os.path.exists(old)
    assert db.masks_features.get_mask(pid, "sam2-small") is not None


def test_find_stale_masks(db):
    fid = _folder(db)
    a, b, c = (_photo(db, n, fid) for n in ("a.jpg", "b.jpg", "c.jpg"))
    _det(db, a, conf=0.9, box=BOX)
    _det(db, a, conf=0.4, box=OTHER_BOX)
    _mask(db, a, "fresh", box=BOX)
    _mask(db, a, "secondary", box=OTHER_BOX)
    _det(db, b, conf=0.3, box=BOX)
    _mask(db, b, "weak", box=BOX)
    _mask(db, c, "orphan")  # no detections at all
    # Full-image rows never count as the primary.
    _det(db, c, detector_model="full-image", conf=1.0, box=BOX)

    stale = db.masks_features.find_stale()
    assert db.masks_features.count_stale() == len(stale)
    keys = {(s["photo_id"], s["variant"]) for s in stale}
    assert keys == {(a, "secondary"), (c, "orphan")}
    assert set(stale[0]) == {
        "photo_id", "variant", "path", "detector_model",
        "prompt_x", "prompt_y", "prompt_w", "prompt_h",
    }
    # A floor above b's only box hides it, so b's mask is stale too.
    keys = {(s["photo_id"], s["variant"])
            for s in db.masks_features.find_stale(detector_confidence=0.5)}
    assert keys == {(a, "secondary"), (b, "weak"), (c, "orphan")}
    assert db.masks_features.count_stale(detector_confidence=0.5) == len(keys)


def test_delete_stale_masks_skips_active_and_forwards_confidence(db, monkeypatch):
    fid = _folder(db)
    a, b = _photo(db, "a.jpg", fid), _photo(db, "b.jpg", fid)
    _det(db, a, conf=0.3)
    stale_file = _mask_file(db, "a.png")
    _mask(db, a, "weak", path=stale_file)
    _mask(db, b, "legacy")
    subject_masks.set_active_mask_variant(db, b, "legacy")  # no detections → allowed
    db.commit()

    seen = []
    real_find = MasksFeaturesRepository.find_stale

    def spy(self, detector_confidence=None):
        seen.append(detector_confidence)
        return real_find(self, detector_confidence=detector_confidence)

    monkeypatch.setattr(MasksFeaturesRepository, "find_stale", spy)
    calls = _commit_recorder(monkeypatch)
    assert subject_masks.delete_stale_masks(db) == 0
    assert calls == []  # the repository never commits
    assert subject_masks.delete_stale_masks(db, detector_confidence=0.5) == 1
    assert seen == [None, 0.5]
    assert not os.path.exists(stale_file)
    with _reader(db) as reader:
        rows = [tuple(r) for r in reader.execute(
            "SELECT photo_id, variant FROM photo_masks")]
    assert rows == [(b, "legacy")]


# -- coverage and summaries ---------------------------------------------------


def test_mask_variant_coverage_is_workspace_scoped(db):
    fid = _folder(db)
    a, b = _photo(db, "a.jpg", fid), _photo(db, "b.jpg", fid)
    foreign = _other_workspace_photo(db)
    _mask(db, a, "large")
    _mask(db, a, "small")
    _mask(db, b, "small")
    subject_masks.set_active_mask_variant(db, b, "small")
    db.commit()
    _mask(db, foreign, "tiny")
    _mask(db, foreign, "small")
    assert db.masks_features.variant_coverage() == [
        {"variant": "large", "count": 1, "active_count": 0},
        {"variant": "small", "count": 2, "active_count": 1},
    ]
    db.set_active_workspace(None)
    with pytest.raises(RuntimeError, match="No active workspace"):
        db.masks_features.variant_coverage()


def test_get_workspace_photo_ids_with_mask_variant_is_workspace_scoped(db):
    fid = _folder(db)
    a, b, c = (_photo(db, n, fid) for n in ("a.jpg", "b.jpg", "c.jpg"))
    foreign = _other_workspace_photo(db)
    _mask(db, a, "large")
    _mask(db, b, "large")
    _mask(db, b, "small")
    _mask(db, c, "small")
    _mask(db, foreign, "large")
    assert sorted(db.masks_features.workspace_photo_ids_with_variant("large")) == [a, b]
    assert db.masks_features.workspace_photo_ids_with_variant("tiny") == []
    db.set_active_workspace(None)
    with pytest.raises(RuntimeError, match="No active workspace"):
        db.masks_features.workspace_photo_ids_with_variant("large")


def test_get_photo_pipeline_features_reads_the_feature_columns(db):
    foreign = _other_workspace_photo(db)
    db.masks_features.update_pipeline_features(
        foreign, PipelineFeatures(
            subject_tenengrad=4.5,
            bg_tenengrad=1.5,
            subject_y_median=0.2,
        ),
    )
    db.commit()
    row = db.masks_features.pipeline_feature_row(foreign)
    assert list(row.keys()) == [
        "id", "filename", "timestamp", "width", "height",
        "mask_path", "subject_tenengrad", "bg_tenengrad",
        "crop_complete", "bg_separation",
        "subject_clip_high", "subject_clip_low", "subject_y_median",
        "phash_crop", "subject_size",
    ]
    assert (row["id"], row["filename"]) == (foreign, "foreign.jpg")
    assert (row["subject_tenengrad"], row["bg_tenengrad"], row["subject_y_median"]) == (4.5, 1.5, 0.2)
    db.set_active_workspace(None)  # catalog-wide
    assert db.masks_features.pipeline_feature_row(foreign)["id"] == foreign
    assert db.masks_features.pipeline_feature_row(999999) is None


def test_mask_variant_coverage_empty(db):
    assert db.masks_features.variant_coverage() == []


def test_mask_variants_summary_counts_bytes_across_catalog(db):
    fid = _folder(db)
    a, b = _photo(db, "a.jpg", fid), _photo(db, "b.jpg", fid)
    foreign = _other_workspace_photo(db)
    fa = _mask_file(db, "a.png")
    _mask(db, a, "large", path=fa)
    _mask(db, b, "large", path="/does/not/exist.png")
    _mask(db, foreign, "small", path=_mask_file(db, "f.png"))
    subject_masks.set_active_mask_variant(db, foreign, "small")
    db.commit()
    assert db.masks_features.variants_summary() == [
        {"variant": "large", "count": 2, "active_count": 0, "bytes": 10},
        {"variant": "small", "count": 1, "active_count": 1, "bytes": 10},
    ]

    os.unlink(fa)
    assert [s["bytes"] for s in db.masks_features.variants_summary()] == [0, 10]


def test_mask_variants_summary_empty(db):
    assert db.masks_features.variants_summary() == []


# -- sam_variant_rerun_warning -------------------------------------------------


def _sam_fixture(db, n_photos=4, selected=0, alternate=4, conf=0.9):
    fid = _folder(db)
    pids = [_photo(db, f"p{i}.jpg", fid) for i in range(n_photos)]
    for i, pid in enumerate(pids):
        _det(db, pid, conf=conf)
        if i < alternate:
            _mask(db, pid, "sam2-large", path=f"/m/{pid}_l.png")
        if i < selected:
            _mask(db, pid, "sam2-small", path=f"/m/{pid}_s.png")
        if i < max(selected, alternate):
            db.masks_features.update_pipeline_features(pid, PipelineFeatures(mask_path=f"/m/{pid}.png"))
            db.commit()
    return pids


@pytest.mark.parametrize("variant", [None, "", "unknown"])
def test_sam_variant_rerun_warning_skips_without_variant_before_workspace(db, variant):
    db.set_active_workspace(None)
    assert subject_masks.sam_variant_rerun_warning(db, variant) is None


def test_sam_variant_rerun_warning_no_targets(db):
    assert subject_masks.sam_variant_rerun_warning(db, "sam2-small") is None


def test_sam_variant_rerun_warning_reports_high_alternate(db):
    _sam_fixture(db, n_photos=4, selected=1, alternate=4)
    warning = subject_masks.sam_variant_rerun_warning(db, "sam2-small")
    assert warning == {
        "code": "sam_variant_rerun",
        "selected_variant": "sam2-small",
        "selected_count": 1,
        "selected_ratio": 0.25,
        "alternate_variant": "sam2-large",
        "alternate_count": 4,
        "alternate_ratio": 1.0,
        "target_count": 4,
        "message": (
            "sam2-small has masks for 1 of 4 target photos, while sam2-large "
            "already has masks for 4. Starting will rerun SAM for the "
            "selected variant."
        ),
    }


def test_sam_variant_rerun_warning_thresholds(db):
    _sam_fixture(db, n_photos=4, selected=2, alternate=3)
    # 2/4 selected is above the default 25% cap.
    assert subject_masks.sam_variant_rerun_warning(db, "sam2-small") is None
    # With a higher cap, the 75% alternate misses the default 80% floor ...
    assert subject_masks.sam_variant_rerun_warning(db, "sam2-small", selected_max_ratio=0.5) is None
    # ... and clears a lower floor.
    warning = subject_masks.sam_variant_rerun_warning(
        db, "sam2-small", selected_max_ratio=0.5, alternate_min_ratio=0.75,
    )
    assert warning["alternate_count"] == 3
    assert warning["selected_ratio"] == 0.5


def test_sam_variant_rerun_warning_without_alternates(db):
    _sam_fixture(db, n_photos=2, selected=0, alternate=0)
    assert subject_masks.sam_variant_rerun_warning(db, "sam2-small") is None


def test_sam_variant_rerun_warning_min_conf_and_scope(db):
    pids = _sam_fixture(db, n_photos=4, selected=0, alternate=4, conf=0.3)
    # Workspace floor 0.2 by default: all four photos are targets.
    assert subject_masks.sam_variant_rerun_warning(db, "sam2-small")["target_count"] == 4
    _set_floor(db, 0.5)
    assert subject_masks.sam_variant_rerun_warning(db, "sam2-small") is None
    assert subject_masks.sam_variant_rerun_warning(db, "sam2-small", min_conf=0.1)["target_count"] == 4
    scoped = subject_masks.sam_variant_rerun_warning(
        db, "sam2-small", photo_ids=pids[:2], min_conf=0.1,
    )
    assert scoped["target_count"] == 2
    assert subject_masks.sam_variant_rerun_warning(db, "sam2-small", photo_ids=[], min_conf=0.1) is None


def test_sam_variant_rerun_warning_ignores_unknown_and_empty_paths(db):
    fid = _folder(db)
    pids = [_photo(db, f"p{i}.jpg", fid) for i in range(2)]
    for pid in pids:
        _det(db, pid)
        _mask(db, pid, "unknown")
        db.masks_features.update_pipeline_features(pid, PipelineFeatures(mask_path="/m/x.png"))
        db.commit()
    db.conn.execute("UPDATE photo_masks SET path='', variant='sam2-large' "
                    "WHERE photo_id=?", (pids[0],))
    db.conn.commit()
    assert subject_masks.sam_variant_rerun_warning(db, "sam2-small") is None


# -- pipeline features and raw analysis ---------------------------------------


def test_save_subject_raw_analysis_upserts_and_leave_commit_to_caller(db, monkeypatch):
    pid = _photo(db, "a.jpg")
    det = _det(db, pid)
    calls = _commit_recorder(monkeypatch)
    db.masks_features.save_subject_raw_analysis(det, {"recipe": "r1", "ev": 1.5})
    db.commit()
    assert calls == []  # the repository never commits
    with _reader(db) as reader:
        row = reader.execute("SELECT * FROM subject_raw_analysis").fetchone()
    assert row["detection_id"] == det
    assert row["recipe"] == "r1"
    assert json.loads(row["report_json"]) == {"recipe": "r1", "ev": 1.5}
    assert isinstance(row["created_at"], int)

    db.masks_features.save_subject_raw_analysis(det, {"recipe": "r2"})
    assert db.conn.in_transaction
    db.conn.commit()
    rows = db.conn.execute("SELECT recipe FROM subject_raw_analysis").fetchall()
    assert [r["recipe"] for r in rows] == ["r2"]


def test_save_subject_raw_analysis_rejects_nan(db):
    pid = _photo(db, "a.jpg")
    det = _det(db, pid)
    with pytest.raises(ValueError):
        db.masks_features.save_subject_raw_analysis(det, {"recipe": "r", "v": float("nan")})
        db.commit()


def test_update_photo_pipeline_features_writes_only_provided_columns(db, monkeypatch):
    pid = _photo(db, "a.jpg")
    db.masks_features.update_pipeline_features(
        pid, PipelineFeatures(
            mask_path="/m/a.png",
            subject_tenengrad=1.0,
            bg_tenengrad=2.0,
            crop_complete=1.0,
            bg_separation=3.0,
            subject_clip_high=0.1,
            subject_clip_low=0.2,
            subject_y_median=0.3,
            phash_crop="ab",
            noise_estimate=0.4,
            eye_x=5.0,
            eye_y=6.0,
            eye_conf=0.7,
            eye_tenengrad=8.0,
            eye_kp_fingerprint="v1",
            quality_input_recipe="q",
        ),
    )
    db.commit()
    with _reader(db) as reader:
        p = reader.execute("SELECT * FROM photos WHERE id=?", (pid,)).fetchone()
    assert (p["mask_path"], p["subject_tenengrad"], p["bg_tenengrad"],
            p["crop_complete"], p["bg_separation"], p["subject_clip_high"],
            p["subject_clip_low"], p["subject_y_median"], p["phash_crop"],
            p["noise_estimate"], p["eye_x"], p["eye_y"], p["eye_conf"],
            p["eye_tenengrad"], p["eye_kp_fingerprint"],
            p["quality_input_recipe"]) == (
        "/m/a.png", 1.0, 2.0, 1.0, 3.0, 0.1, 0.2, 0.3, "ab", 0.4,
        5.0, 6.0, 0.7, 8.0, "v1", "q",
    )

    # SQLite reports a statement again for every trigger program it starts,
    # so the one write is counted without the Highlights ranking triggers.
    for name, _sql in highlight_ranking_triggers():
        db.conn.execute(f"DROP TRIGGER {name}")
    statements = []
    db.conn.set_trace_callback(statements.append)
    db.masks_features.update_pipeline_features(pid, PipelineFeatures(eye_x=None, noise_estimate=0.9))
    db.commit()
    db.conn.set_trace_callback(None)
    updates = [s for s in statements if s.startswith("UPDATE photos")]
    assert updates == [f"UPDATE photos SET noise_estimate=0.9, eye_x=NULL WHERE id={pid}"]
    p = _row(db, pid)
    assert p["eye_x"] is None
    assert p["noise_estimate"] == 0.9
    assert p["mask_path"] == "/m/a.png"


def test_update_photo_pipeline_features_noop_without_columns(db, monkeypatch):
    pid = _photo(db, "a.jpg")
    calls = _commit_recorder(monkeypatch)
    statements = []
    db.conn.set_trace_callback(statements.append)
    db.masks_features.update_pipeline_features(pid, PipelineFeatures())
    db.commit()
    db.conn.set_trace_callback(None)
    assert statements == []
    assert calls == []


def test_update_photo_pipeline_features_leaves_commit_to_caller(db, monkeypatch):
    pid = _photo(db, "a.jpg")
    calls = _commit_recorder(monkeypatch)
    db.masks_features.update_pipeline_features(pid, PipelineFeatures(mask_path="/m/a.png"))
    assert calls == []
    assert db.conn.in_transaction
    db.conn.rollback()
    db.masks_features.update_pipeline_features(pid, PipelineFeatures(mask_path="/m/b.png"))
    db.commit()
    assert calls == []  # the repository never commits
    with _reader(db) as reader:
        assert reader.execute(
            "SELECT mask_path FROM photos WHERE id=?", (pid,),
        ).fetchone()[0] == "/m/b.png"


# -- get_photos_missing_masks --------------------------------------------------


def test_get_photos_missing_masks_whole_workspace(db):
    fid = _folder(db)
    a, b, c = (_photo(db, n, fid) for n in ("a.jpg", "b.jpg", "c.jpg"))
    _det(db, a, conf=0.5, box=OTHER_BOX)
    _det(db, a, conf=0.9, box=BOX)
    _det(db, b, conf=0.1)  # below the default 0.2 floor
    _det(db, c, conf=0.9)
    db.masks_features.update_pipeline_features(c, PipelineFeatures(mask_path="/m/c.png"))
    db.commit()
    foreign = _other_workspace_photo(db)
    _det(db, foreign, conf=0.9)

    rows = subject_masks.get_photos_missing_masks(db)
    assert rows == [{
        "id": a, "folder_id": fid, "filename": "a.jpg",
        "detection_box": json.dumps({"x": BOX[0], "y": BOX[1],
                                     "w": BOX[2], "h": BOX[3]}),
        "detection_conf": 0.9,
    }]
    _set_floor(db, 0.95)
    assert subject_masks.get_photos_missing_masks(db) == []


def test_get_photos_missing_masks_folder_filter_stays_workspace_scoped(db):
    f1, f2 = _folder(db, "/one"), _folder(db, "/two")
    a, b = _photo(db, "a.jpg", f1), _photo(db, "b.jpg", f2)
    _det(db, a)
    _det(db, b)
    foreign = _other_workspace_photo(db)
    _det(db, foreign)
    foreign_folder = _row(db, foreign)["folder_id"]

    assert [r["id"] for r in subject_masks.get_photos_missing_masks(db, folder_ids=[f2])] == [b]
    assert [r["id"] for r in subject_masks.get_photos_missing_masks(
        db, folder_ids=[f1, f2, foreign_folder])] == [a, b]
    # An empty list means "no filter", not "no folders".
    assert [r["id"] for r in subject_masks.get_photos_missing_masks(db, folder_ids=[])] == [a, b]


# -- workspace_mask_candidate_detections ----------------------------------------


def test_workspace_mask_candidate_detections_rows_and_order(db):
    fid = _folder(db)
    a, b, c = (_photo(db, n, fid) for n in ("a.jpg", "b.jpg", "c.jpg"))
    _det(db, a, conf=0.5, box=OTHER_BOX)
    _det(db, a, conf=0.9, box=BOX)
    _det(db, a, detector_model="full-image", conf=1.0)
    _det(db, b, conf=0.1)  # below the floor the caller passes
    _det(db, c, conf=0.3)
    # Already masked photos stay: the job checks the cache per photo.
    db.masks_features.update_pipeline_features(c, PipelineFeatures(mask_path="/m/c.png"))
    db.commit()
    foreign = _other_workspace_photo(db)
    _det(db, foreign, conf=0.9)

    rows = db.masks_features.workspace_mask_candidate_detections(0.2)
    got = [(r["id"], r["detector_confidence"]) for r in rows]
    # Photo id first, then the primary ordering (confidence among animals).
    assert got == [(a, 0.9), (a, 0.5), (c, 0.3)]
    first = dict(rows[0])
    assert first == {
        "id": a, "folder_id": fid, "filename": "a.jpg", "width": 40, "height": 30,
        "detector_model": "megadetector-v6",
        "box_x": BOX[0], "box_y": BOX[1], "box_w": BOX[2], "box_h": BOX[3],
        "detector_confidence": 0.9,
    }
    assert [r["id"] for r in db.masks_features.workspace_mask_candidate_detections(0.6)] == [a]


def test_workspace_mask_candidate_detections_needs_a_workspace(db):
    db.set_active_workspace(None)
    with pytest.raises(RuntimeError):
        db.masks_features.workspace_mask_candidate_detections(0.2)


# -- photo_mask_state -----------------------------------------------------------


def test_get_photo_mask_state_reads_the_three_columns(db):
    pid = _photo(db, "a.jpg")
    state = db.masks_features.photo_mask_state(pid)
    assert dict(state) == {
        "active_mask_variant": None,
        "dino_embedding_variant": None,
        "quality_input_recipe": None,
    }
    _det(db, pid)
    _mask(db, pid, path="/m/a.png")
    subject_masks.set_active_mask_variant(db, pid, "sam2-small")
    db.masks_features.update_embeddings(pid, dino_subject_embedding=b"s",
                               dino_global_embedding=b"g", variant="vit-b14")
    db.masks_features.update_pipeline_features(pid, PipelineFeatures(quality_input_recipe="r1"))
    db.commit()
    assert dict(db.masks_features.photo_mask_state(pid)) == {
        "active_mask_variant": "sam2-small",
        "dino_embedding_variant": "vit-b14",
        "quality_input_recipe": "r1",
    }
    assert db.masks_features.photo_mask_state(99999) is None


# -- list_photos_for_eye_keypoint_stage ----------------------------------------


def _eye_ready(db, name, fid, conf=0.9, box=BOX, taxonomy=None, species="Robin",
               species_conf=0.8, model="BioCLIP"):
    pid = _photo(db, name, fid)
    det = _det(db, pid, conf=conf, box=box)
    db.predictions.add(det, species=species, confidence=species_conf,
                      model=model, taxonomy=taxonomy)
    db.commit()
    _mask(db, pid, box=box, path=f"/m/{pid}.png")
    subject_masks.set_active_mask_variant(db, pid, "sam2-small")
    db.commit()
    return pid, det


def test_list_photos_for_eye_keypoint_stage_returns_eligible_rows(db):
    fid = _folder(db)
    a, det_a = _eye_ready(db, "a.jpg", fid,
                          taxonomy={"class": "Aves", "scientific_name": "Turdus"})
    rows = subject_masks.list_photos_for_eye_keypoint_stage(db)
    assert rows == [{
        "id": a, "folder_id": fid, "filename": "a.jpg",
        "width": 40, "height": 30, "mask_path": f"/m/{a}.png",
        "detection_id": det_a,
        "box_x": BOX[0], "box_y": BOX[1], "box_w": BOX[2], "box_h": BOX[3],
        "species_conf": 0.8, "taxonomy_class": "Aves",
        "scientific_name": "Turdus", "species": "Robin",
    }]


def test_list_photos_for_eye_keypoint_stage_filters(db):
    import pipeline

    fid = _folder(db)
    ready, _ = _eye_ready(db, "ready.jpg", fid)
    stamped, _ = _eye_ready(db, "stamped.jpg", fid)
    db.masks_features.update_pipeline_features(
        stamped, PipelineFeatures(eye_kp_fingerprint=pipeline.EYE_KP_FINGERPRINT_VERSION),
    )
    db.commit()
    old_stamp, _ = _eye_ready(db, "old.jpg", fid)
    db.masks_features.update_pipeline_features(old_stamp, PipelineFeatures(eye_kp_fingerprint="v0"))
    db.commit()
    stale, _ = _eye_ready(db, "stale.jpg", fid)
    # A new, stronger detection makes the active mask's prompt stale.
    _det(db, stale, conf=0.99, box=OTHER_BOX)
    unmasked = _photo(db, "unmasked.jpg", fid)
    det = _det(db, unmasked)
    db.predictions.add(det, species="Robin", confidence=0.5, model="BioCLIP")
    db.commit()
    no_pred = _photo(db, "nopred.jpg", fid)
    _det(db, no_pred)
    _mask(db, no_pred)
    subject_masks.set_active_mask_variant(db, no_pred, "sam2-small")
    db.commit()

    ids = [r["id"] for r in subject_masks.list_photos_for_eye_keypoint_stage(db)]
    assert ids == [ready, old_stamp]
    assert subject_masks.list_photos_for_eye_keypoint_stage(db, photo_ids=[]) == []
    assert [r["id"] for r in subject_masks.list_photos_for_eye_keypoint_stage(
        db, photo_ids=iter([old_stamp, stamped]))] == [old_stamp]

    _set_floor(db, 0.95)
    assert subject_masks.list_photos_for_eye_keypoint_stage(db) == []


def test_list_photos_for_eye_keypoint_stage_prefers_routable_predictions(db):
    fid = _folder(db)
    pid, det = _eye_ready(db, "a.jpg", fid, species="Bird", species_conf=0.95)
    db.predictions.add(det, species="Robin", confidence=0.4, model="BioCLIP",
                      taxonomy={"scientific_name": "Turdus migratorius"})
    db.commit()
    rows = subject_masks.list_photos_for_eye_keypoint_stage(db)
    assert len(rows) == 1
    assert rows[0]["species"] == "Robin"
    assert rows[0]["scientific_name"] == "Turdus migratorius"


def test_list_photos_for_eye_keypoint_stage_uses_latest_label_set(db):
    fid = _folder(db)
    pid, det = _eye_ready(db, "a.jpg", fid, species="Old", species_conf=0.99)
    db.conn.execute(
        "UPDATE predictions SET created_at='2000-01-01' WHERE detection_id=?",
        (det,),
    )
    db.conn.commit()
    db.predictions.add(det, species="New", confidence=0.1, model="BioCLIP",
                      labels_fingerprint="fp-new")
    db.commit()
    rows = subject_masks.list_photos_for_eye_keypoint_stage(db)
    assert [r["species"] for r in rows] == ["New"]


def test_list_photos_for_eye_keypoint_stage_is_workspace_scoped(db):
    fid = _folder(db)
    _eye_ready(db, "a.jpg", fid)
    other = db.create_workspace("Other")
    db.commit()
    db.set_active_workspace(other)
    assert subject_masks.list_photos_for_eye_keypoint_stage(db) == []


def _rescued_eye_ready(db, name, fid, conf=0.1, floor=0.05, policy_model="megadetector-v6"):
    """A masked, classified photo whose only box is under the detector floor.

    ``policy_model`` is what the photo's stored subject policy names: the
    mask stage writes ``megadetector-v6`` for a frame it rescued, and every
    other sync of the subject writes None.
    """
    pid = _photo(db, name, fid)
    det = _det(db, pid, conf=conf)
    db.predictions.add(det, species="Robin", confidence=0.8, model="BioCLIP",
                      taxonomy={"class": "Aves", "scientific_name": "Turdus"})
    _mask(db, pid, path=f"/m/{pid}.png")
    subject_masks.set_active_mask_variant(db, pid, "sam2-small", weak_rescue_min_conf=min(conf, floor))
    db.subjects.set_primary_state(pid, det, floor, policy_model)
    db.commit()
    return pid, det


def test_eye_stage_covers_a_weak_rescued_subject(db):
    """The eye stage and its counts find a rescued frame's subject at its rescue floor."""
    from services import stage_counts

    fid = _folder(db)
    rescued, det = _rescued_eye_ready(db, "rescued.jpg", fid)
    # The same weak box and active mask under a policy no rescue wrote (a
    # floor the workspace later raised) and under a rescue floor the box
    # does not reach: neither is a subject.
    _rescued_eye_ready(db, "raised.jpg", fid, policy_model=None)
    _rescued_eye_ready(db, "under.jpg", fid, conf=0.03)

    def covered():
        return [r["id"] for r in subject_masks.list_photos_for_eye_keypoint_stage(db)]

    assert covered() == [rescued]
    assert stage_counts.count_eye_keypoint_eligible(db) == 1
    assert stage_counts.count_eye_keypoint_attemptable(db, 0.5) == 1
    assert db.pipeline_features.effective_primary_box(rescued, 0.2)["id"] == det
    assert db.pipeline_features.effective_primary_box(rescued, 0.2, rescue=False) is None

    db.masks_features.update_pipeline_features(
        rescued, PipelineFeatures(eye_kp_fingerprint="v0", eye_tenengrad=1.0),
    )
    db.commit()
    assert stage_counts.count_eye_keypoint_stale(db) == 1
    assert db.pipeline_features.count_eye_keypoint_attempts(db._ws_id(), 0.2, "v0") == 1
    assert db.pipeline_features.count_eye_keypoint_attempts(db._ws_id(), 0.2, "v0", rescue=False) == 0

    db.workspaces.update(db._ws_id(), config_overrides={
        "pipeline": {"weak_detection_rescue_enabled": False},
    })
    db.commit()
    assert covered() == []
    assert stage_counts.count_eye_keypoint_eligible(db) == 0
    assert stage_counts.count_eye_keypoint_stale(db) == 0


# -- embeddings ----------------------------------------------------------------


def test_update_photo_embeddings_stores_blobs_and_leave_commit_to_caller(db, monkeypatch):
    pid = _photo(db, "a.jpg")
    calls = _commit_recorder(monkeypatch)
    db.masks_features.update_embeddings(pid, b"\x01\x02", b"\x03", variant="vit-b14")
    db.commit()
    assert calls == []  # the repository never commits
    with _reader(db) as reader:
        p = reader.execute("SELECT * FROM photos WHERE id=?", (pid,)).fetchone()
    assert (p["dino_subject_embedding"], p["dino_global_embedding"],
            p["dino_embedding_variant"]) == (b"\x01\x02", b"\x03", "vit-b14")

    db.masks_features.update_embeddings(pid)
    assert calls == []  # the repository never commits
    assert db.conn.in_transaction
    db.conn.commit()
    p = _row(db, pid)
    assert (p["dino_subject_embedding"], p["dino_global_embedding"],
            p["dino_embedding_variant"]) == (None, None, None)


def test_photo_embedding_roundtrip_and_upsert(db):
    pid = _photo(db, "a.jpg")
    assert db.masks_features.get_embedding(pid, "bioclip") is None
    detection_store.upsert_photo_embedding(db, pid, "bioclip", b"one")
    assert not db.conn.in_transaction
    with _reader(db) as reader:
        assert reader.execute(
            "SELECT embedding FROM photo_embeddings").fetchone()[0] == b"one"
    detection_store.upsert_photo_embedding(db, pid, "bioclip", b"two")
    detection_store.upsert_photo_embedding(db, pid, "bioclip", b"v2", variant="v2")
    assert db.masks_features.get_embedding(pid, "bioclip") == b"two"
    assert db.masks_features.get_embedding(pid, "bioclip", variant="v2") == b"v2"
    assert db.masks_features.get_embedding(pid, "other") is None
    assert db.conn.execute(
        "SELECT COUNT(*) FROM photo_embeddings").fetchone()[0] == 2


def test_upsert_photo_embedding_verify_workspace(db):
    mine = _photo(db, "a.jpg")
    foreign = _other_workspace_photo(db)
    # Unverified writes accept any photo (background jobs pre-scope).
    detection_store.upsert_photo_embedding(db, foreign, "m", b"x")
    with pytest.raises(ValueError, match=f"Photo {foreign} does not belong"):
        detection_store.upsert_photo_embedding(db, foreign, "m", b"y", verify_workspace=True)
    assert db.masks_features.get_embedding(foreign, "m") == b"x"
    detection_store.upsert_photo_embedding(db, mine, "m", b"z", verify_workspace=True)
    assert db.masks_features.get_embedding(mine, "m") == b"z"


def test_get_photos_with_embedding_scope_and_offline_folders(db):
    online, offline = _folder(db, "/online"), _folder(db, "/offline")
    a, b = _photo(db, "a.jpg", online), _photo(db, "b.jpg", offline)
    c = _photo(db, "c.jpg", online)
    foreign = _other_workspace_photo(db)
    db.conn.execute("UPDATE folders SET status='missing' WHERE id=?", (offline,))
    db.conn.execute("UPDATE folders SET status='partial' WHERE id=?",
                    (_row(db, c)["folder_id"],))
    db.conn.commit()
    for pid in (a, b, c, foreign):
        detection_store.upsert_photo_embedding(db, pid, "m", bytes([pid]))
    detection_store.upsert_photo_embedding(db, a, "m", b"v", variant="v2")
    detection_store.upsert_photo_embedding(db, a, "n", b"n")

    assert sorted(db.masks_features.photos_with_embedding("m")) == [
        (a, bytes([a])), (c, bytes([c]))]
    assert sorted(db.masks_features.photos_with_embedding(
        "m", include_offline_folders=True)) == [
        (a, bytes([a])), (b, bytes([b])), (c, bytes([c]))]
    assert db.masks_features.photos_with_embedding("m", variant="v2") == [(a, b"v")]
    assert db.masks_features.photos_with_embedding("m", photo_ids=[c, foreign]) == [
        (c, bytes([c]))]
    assert db.masks_features.photos_with_embedding("m", photo_ids=[]) == []
    db.set_active_workspace(None)
    with pytest.raises(RuntimeError):
        db.masks_features.photos_with_embedding("m", photo_ids=[])


def test_get_photos_with_embedding_chunks_photo_ids(db):
    fid = _folder(db)
    a = _photo(db, "a.jpg", fid)
    detection_store.upsert_photo_embedding(db, a, "m", b"x")
    statements = []
    db.conn.set_trace_callback(statements.append)
    ids = list(range(100000, 101850)) + [a]
    assert db.masks_features.photos_with_embedding("m", photo_ids=ids) == [(a, b"x")]
    db.conn.set_trace_callback(None)
    selects = [s for s in statements if "FROM photo_embeddings" in s]
    assert len(selects) == 3  # 900 + 900 + 51


# -- workspace scoping --------------------------------------------------------


def _trace(db):
    statements = []
    db.conn.set_trace_callback(statements.append)
    return statements


def test_scoped_selectors_raise_before_any_sql_without_a_workspace(db):
    """The workspace-scoped selectors need a workspace, exactly where the wrappers did.

    The workspace is resolved lazily, so reaching ``db.masks_features`` with
    none active is fine; each scoped call raises ``RuntimeError`` before
    touching a table, as the wrapper's eagerly scoped repository did.
    """
    db.set_active_workspace(None)
    repo = db.masks_features
    statements = _trace(db)
    try:
        for call in (
            repo.variant_coverage,
            lambda: repo.workspace_photo_ids_with_variant("large"),
            lambda: repo.workspace_mask_candidate_detections(0.2),
            lambda: repo.photos_with_embedding("m"),
            # The empty-ids early return still comes after the resolve.
            lambda: repo.photos_with_embedding("m", photo_ids=[]),
            lambda: repo.photos_missing_masks(None, 0.2),
            lambda: repo.list_photos_for_eye_keypoint_stage(
                0.2, "", [], eye_kp_fingerprint_version="v1",
            ),
            lambda: repo.sam_variant_rerun_warning("large", 0.2, "", []),
        ):
            with pytest.raises(RuntimeError, match="No active workspace"):
                call()
    finally:
        db.conn.set_trace_callback(None)
    assert statements == []


def test_photo_keyed_operations_need_no_workspace(db):
    pid = _photo(db, "a.jpg", _folder(db))
    db.set_active_workspace(None)
    repo = db.masks_features
    repo.upsert_mask(pid, "sam2-small", "/m/a.png", "megadetector-v6", BOX)
    assert repo.get_mask(pid, "sam2-small")["path"] == "/m/a.png"
    assert [m["variant"] for m in repo.list_masks_for_photo(pid)] == ["sam2-small"]
    repo.update_pipeline_features(pid, PipelineFeatures(mask_path="/m/a.png"))
    assert repo.photo_mask_path(pid) == "/m/a.png"
    assert repo.pipeline_feature_row(pid)["mask_path"] == "/m/a.png"
    repo.update_embeddings(pid, b"s", b"g", variant="vit-b14")
    assert repo.get_embedding(pid, "m") is None
    assert [s["variant"] for s in repo.variants_summary()] == ["sam2-small"]
    assert len(repo.find_stale()) == 1  # no detection backs the mask


@pytest.mark.parametrize("call", [
    # ``min_conf`` given: this one reads the config before resolving, as it
    # always did, but still raises before staging its large photo scope.
    lambda db: subject_masks.sam_variant_rerun_warning(db, "large", photo_ids=list(range(1, 2000)), min_conf=0.2),
    lambda db: subject_masks.get_photos_missing_masks(db),
    lambda db: subject_masks.list_photos_for_eye_keypoint_stage(db, photo_ids=[]),
], ids=["sam_variant_rerun_warning", "get_photos_missing_masks", "list_photos_for_eye_keypoint_stage"])
def test_coordinated_selectors_raise_before_reading_config_or_scope(db, monkeypatch, call):
    """The mask workflows still resolve the workspace first.

    Before the lazy resolver they built an eagerly scoped repository before
    staging the photo scope (and, except for the rerun warning, before
    reading the detector floor), so with no workspace they raised first;
    they still do. An empty eye-stage scope still raises instead of
    returning ``[]``.
    """
    def no_config_read():
        raise AssertionError("read the config before resolving the workspace")

    db.set_active_workspace(None)
    monkeypatch.setattr(cfg, "load", no_config_read)
    statements = _trace(db)
    try:
        with pytest.raises(RuntimeError, match="No active workspace"):
            call(db)
    finally:
        db.conn.set_trace_callback(None)
    assert statements == []


def test_scoped_selectors_read_the_workspace_active_at_the_call(db):
    """A fresh repository per access, and each scoped call reads the current workspace."""
    home = db._ws_id()
    mine = _photo(db, "a.jpg", _folder(db))
    foreign = _other_workspace_photo(db)
    _mask(db, mine, "large")
    _mask(db, foreign, "large")
    assert db.masks_features.workspace_photo_ids_with_variant("large") == [mine]
    other = next(w["id"] for w in db.workspaces.list_all() if w["id"] != home)
    db.set_active_workspace(other)
    assert db.masks_features.workspace_photo_ids_with_variant("large") == [foreign]
    # Even a repository held across the switch reads the workspace per call.
    repo = db.masks_features
    db.set_active_workspace(home)
    assert repo.workspace_photo_ids_with_variant("large") == [mine]


# -- structure ----------------------------------------------------------------

_REMOVED_MASKS_FEATURES_WRAPPERS = (
    "get_photo_mask",
    "list_masks_for_photo",
    "get_workspace_photo_ids_with_mask_variant",
    "get_photo_pipeline_features",
    "get_active_mask_variant",
    "get_photo_mask_path",
    "get_photo_mask_state",
    "delete_masks_for_variant",
    "delete_inactive_masks",
    "find_stale_masks",
    "mask_variant_coverage",
    "mask_variants_summary",
    "upsert_photo_mask",
    "save_subject_raw_analysis",
    "update_photo_pipeline_features",
    "get_workspace_mask_candidate_detections",
    "update_photo_embeddings",
    "get_photo_embedding",
    "get_photos_with_embedding",
)

# Mask workflows in ``services/subject_masks.py``: each reads the workspace
# config or the photo scope around its ``db.masks_features`` calls.
_MASK_WORKFLOWS = (
    "set_active_mask_variant",
    "delete_stale_masks",
    "sam_variant_rerun_warning",
    "get_photos_missing_masks",
    "list_photos_for_eye_keypoint_stage",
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


def test_masks_features_is_a_fresh_repository_on_the_connection_per_access(db):
    """``db.masks_features`` builds a new repository each time, never a cached one.

    The workspace is passed as ``Database._ws_id`` itself, uncalled, so
    building the repository resolves nothing; the cleanup deletes get the
    façade's contained file delete. It never commits, so it carries no
    commit helper.
    """
    first, second = db.masks_features, db.masks_features
    assert isinstance(first, MasksFeaturesRepository)
    assert first is not second
    assert first.conn is db.conn
    assert first.workspace_id_fn == db._ws_id
    assert first.masks_dir == db._masks_dir_real()
    assert not hasattr(first, "commit_with_retry")


def test_accessor_writes_never_commit(db, monkeypatch):
    pid = _photo(db, "a.jpg")
    db.masks_features.get_mask(pid, "sam2-small")  # an access before the patch
    calls = _commit_recorder(monkeypatch)
    db.masks_features.update_pipeline_features(pid, PipelineFeatures(mask_path="/m/a.png"))
    db.commit()
    assert calls == []  # the repository never commits


def test_masks_features_has_no_forwarding_wrappers_on_database():
    """The domain is reached through ``db.masks_features``; Database keeps no aliases."""
    for name in _REMOVED_MASKS_FEATURES_WRAPPERS:
        assert not hasattr(Database, name), f"Database.{name} came back; call db.masks_features"
    accessor = Database.__dict__["masks_features"]
    assert isinstance(accessor, property)
    attrs = _self_attrs(accessor.fget)
    assert "_masks_features_repository" in attrs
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


@pytest.mark.parametrize("name", _MASK_WORKFLOWS)
def test_mask_workflow_delegates_to_repository(name):
    attrs = _db_attrs(getattr(subject_masks, name))
    assert "conn" not in attrs, (
        f"subject_masks.{name} touches db.conn; move the SQL to MasksFeaturesRepository"
    )
    assert "masks_features" in attrs, (
        f"subject_masks.{name} no longer delegates to MasksFeaturesRepository"
    )
    assert not hasattr(Database, name), f"Database.{name} came back; call subject_masks.{name}"


def test_mask_file_helpers_hold_no_sql():
    """The masks-directory root reads ``_db_path`` state and stays on ``Database``."""
    assert "conn" not in _self_attrs(Database._masks_dir_real)
    assert not hasattr(Database, "_safe_remove_mask_file")


def test_cleanup_deletes_remove_files_inside_the_masks_dir(db, monkeypatch):
    """The factory hands over the masks directory as a value, and the
    repository's file deletes go through the containment check with it."""
    import repositories.masks_features as module

    assert "_masks_dir_real" in _self_attrs(Database._masks_features_repository)
    calls = []
    monkeypatch.setattr(module, "safe_remove_mask_file",
                        lambda masks_dir, path: calls.append((masks_dir, path)))
    db.masks_features.remove_file("/x/a.png")
    assert calls == [(db._masks_dir_real(), "/x/a.png")]


@pytest.mark.parametrize("name", [
    "set_active_mask_variant", "sam_variant_rerun_warning",
    "get_photos_missing_masks", "list_photos_for_eye_keypoint_stage",
])
def test_detector_floor_reads_config_through_the_facade(name):
    assert "get_effective_config" in _db_attrs(getattr(subject_masks, name))


@pytest.mark.parametrize("name", [
    "sam_variant_rerun_warning", "list_photos_for_eye_keypoint_stage",
])
def test_photo_scope_comes_from_the_stats_repository(name):
    # Through ``stage_counts.staged_scope_clause``, which stages the scope
    # from ``db.stats`` inside a joined unit of work.
    assert "staged_scope_clause" in inspect.getsource(getattr(subject_masks, name))


def test_upsert_photo_embedding_guards_through_the_facade():
    attrs = _db_attrs(detection_store.upsert_photo_embedding)
    assert {"_verify_photo_in_workspace", "masks_features"} <= attrs
    assert "conn" not in attrs
    assert not hasattr(Database, "upsert_photo_embedding")


def test_repository_imports_no_db_code():
    import repositories.masks_features as module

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
    assert "pipeline" not in imported
    assert "config" not in imported
