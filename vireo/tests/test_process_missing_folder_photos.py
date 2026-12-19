"""Process says which photos it leaves out because their folder is marked missing.

A folder keeps the ``missing`` mark until the next folder check, even after
its drive comes back. ``collections.get_photos`` leaves its photos out, so a
run over them alone finished "Processing complete" with nothing done while the
plan promised to run every photo.
"""

import json

import classifier as classifier_mod
import detector
import numpy as np
import pytest
from pipeline_job import PipelineParams, run_pipeline_job
from pipeline_plan import PipelinePlanParams, compute_plan
from services import photo_ingest, pipeline_scope, workspace_folders
from test_pipeline_detect_summary import _finished, _groups
from test_pipeline_job import FakeRunner, _drop_jpeg, _make_job, _open_db, _setup_fake_downloaded_model

CHECK = "Choose Review on the missing folders notice and Check Again"


def _catalog(tmp_path, *, reachable=1, missing=2):
    """A catalog with ``reachable`` photos in a healthy folder and ``missing`` in one marked missing."""
    db_path, db, ws_id = _open_db(tmp_path)
    here = tmp_path / "here"
    here.mkdir()
    here_id = workspace_folders.add_folder(db, str(here))
    gone_id = workspace_folders.add_folder(db, "/Volumes/NAS/Brazil")
    here_ids = []
    for index in range(reachable):
        _drop_jpeg(str(here), f"here{index}.jpg")
        here_ids.append(photo_ingest.add_photo(db, here_id, f"here{index}.jpg", ".jpg", 100, 1_000_000.0))
    gone_ids = [
        photo_ingest.add_photo(db, gone_id, f"gone{index}.jpg", ".jpg", 100, 1_000_000.0)
        for index in range(missing)
    ]
    db.conn.execute("UPDATE folders SET status = 'missing' WHERE id = ?", (gone_id,))
    db.commit()
    return db_path, db, ws_id, here_ids, gone_ids


@pytest.mark.parametrize("folders,processed,finished,expected", [
    ({}, 3, True, None),
    ({"/a": [1, 2]}, 3, False,
     f"2 photos will be skipped: their folder is marked missing (/a). {CHECK} to include them"),
    ({"/a": [1, 2]}, 0, False,
     f"None of the 2 photos can be processed: their folder is marked missing (/a). {CHECK} to include them"),
    ({"/a": [1]}, 0, False,
     f"The only photo cannot be processed: its folder is marked missing (/a). {CHECK} to include them"),
    ({"/b": [1], "/a": [2, 3]}, 5, True,
     f"3 more photos were skipped: their folders are marked missing (/a and 1 more). {CHECK}, then run Process again"),
    ({"/a": [1]}, 4, True,
     f"1 more photo was skipped: its folder is marked missing (/a). {CHECK}, then run Process again"),
    ({"/a": [1, 2]}, 0, True,
     f"All 2 photos were skipped: their folder is marked missing (/a). {CHECK}, then run Process again"),
])
def test_missing_folder_note_wording(folders, processed, finished, expected):
    assert pipeline_scope.missing_folder_note(folders, processed=processed, finished=finished) == expected


def test_missing_folder_photos_leaves_out_excluded_and_not_wildlife_photos(tmp_path):
    _, db, _, here_ids, gone_ids = _catalog(tmp_path, missing=4)
    db.conn.execute("UPDATE photos SET wildlife_excluded = 1 WHERE id = ?", (gone_ids[3],))
    db.commit()

    found = pipeline_scope.missing_folder_photos(db, here_ids + gone_ids, {gone_ids[0]})

    assert found == {"/Volumes/NAS/Brazil": gone_ids[1:3]}
    db.close()


def test_plan_for_a_photo_scope_leaves_out_photos_in_a_missing_folder(tmp_path):
    db_path, db, _, here_ids, gone_ids = _catalog(tmp_path)

    plan = compute_plan(db, PipelinePlanParams(photo_ids=here_ids + gone_ids, skip_classify=True), db_path)

    assert plan["scope"]["photo_count"] == 1
    assert plan["scope"]["missing_folder_count"] == 2
    assert plan["scope"]["missing_folder_note"].startswith(
        "2 photos will be skipped: their folder is marked missing (/Volumes/NAS/Brazil)")
    db.close()


def test_plan_says_when_no_photo_in_the_scope_can_be_processed(tmp_path):
    db_path, db, _, _, gone_ids = _catalog(tmp_path)

    plan = compute_plan(db, PipelinePlanParams(photo_ids=gone_ids, skip_classify=True), db_path)

    assert plan["scope"]["photo_count"] == 0
    assert plan["scope"]["missing_folder_note"].startswith("None of the 2 photos can be processed")
    db.close()


def test_plan_for_a_collection_reports_its_members_in_a_missing_folder(tmp_path):
    db_path, db, _, here_ids, gone_ids = _catalog(tmp_path)
    collection_id = db.collections.add(
        "Trip", json.dumps([{"field": "photo_ids", "value": here_ids + gone_ids}]),
    )
    db.commit()

    plan = compute_plan(db, PipelinePlanParams(collection_id=collection_id, skip_classify=True), db_path)

    assert plan["scope"]["photo_count"] == 1
    assert plan["scope"]["missing_folder_count"] == 2
    db.close()


def test_plan_with_every_folder_reachable_has_no_note(tmp_path):
    db_path, db, _, here_ids, _ = _catalog(tmp_path, missing=0)

    plan = compute_plan(db, PipelinePlanParams(photo_ids=here_ids, skip_classify=True), db_path)

    assert plan["scope"]["missing_folder_count"] == 0
    assert plan["scope"]["missing_folder_note"] is None
    db.close()


def test_detect_summary_adds_the_skipped_photos_to_a_run_that_processed_others():
    step, result, _ = _finished(
        [1, 2, 3], [1, 2, 3], groups=_groups(with_animal=2, nothing_detected=1),
        missing_folders={"/Volumes/NAS/Brazil": [8, 9]},
    )

    assert step["summary"] == (
        "Animal found in 2 of 3 photos. 1 has nothing at or above the detector confidence setting (0.20). "
        "2 more photos were skipped: their folder is marked missing "
        f"(/Volumes/NAS/Brazil). {CHECK}, then run Process again"
    )
    assert result["missing_folders"] == {"/Volumes/NAS/Brazil": 2}
    assert result["errors"] == []


def test_detect_fails_the_run_when_every_photo_was_skipped():
    step, result, _ = _finished([], [], missing_folders={"/Volumes/NAS/Brazil": [8, 9]})

    note = (
        "All 2 photos were skipped: their folder is marked missing "
        f"(/Volumes/NAS/Brazil). {CHECK}, then run Process again"
    )
    assert step["summary"] == note
    assert result["errors"] == [f"[detect] {note}"]


def _run(tmp_path, monkeypatch, db_path, db, ws_id, photo_ids):
    collection_id = db.collections.add("Run", json.dumps([{"field": "photo_ids", "value": photo_ids}]))
    db.commit()
    _setup_fake_downloaded_model(tmp_path, monkeypatch)
    monkeypatch.setattr(detector, "ensure_megadetector_weights", lambda **_k: None)

    class FakeClassifier:
        def __init__(self, *args, **kwargs):
            pass

        def classify_batch_with_embedding(self, images, threshold=0):
            return [([{"species": "Robin", "score": 0.9}], np.zeros(512, dtype=np.float32)) for _ in images]

    monkeypatch.setattr(classifier_mod, "Classifier", FakeClassifier)
    job, runner = _make_job(), FakeRunner()
    result = run_pipeline_job(
        job, runner, db_path, ws_id,
        PipelineParams(collection_id=collection_id, model_id="bioclip-vit-b-16",
                       skip_extract_masks=True, skip_regroup=True),
    )
    summaries = [
        fields["summary"] for _job_id, step_id, fields in runner.step_updates
        if step_id == "detect" and "summary" in fields
    ]
    return job, result, summaries


def test_a_run_over_a_missing_folder_alone_fails_and_says_why(tmp_path, monkeypatch):
    db_path, db, ws_id, _, gone_ids = _catalog(tmp_path, reachable=0)

    job, result, summaries = _run(tmp_path, monkeypatch, db_path, db, ws_id, gone_ids)

    note = (
        "All 2 photos were skipped: their folder is marked missing "
        f"(/Volumes/NAS/Brazil). {CHECK}, then run Process again"
    )
    assert summaries == [note]
    assert f"[detect] {note}" in job["errors"]
    assert result["stages"]["detect"]["missing_folders"] == {"/Volumes/NAS/Brazil": 2}
