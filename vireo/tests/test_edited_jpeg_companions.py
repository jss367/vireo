"""An editor's JPEG beside its RAW stays a photo of its own."""

import json
import os

import pytest
import representative_feedback
import scanner
from detection_id import COMPANION_FRAME_RUNTIME
from edited_jpeg import is_edited_export, is_editor_software
from flask import Flask
from PIL import Image
from scanner import ScanOptions, scan
from services import companion_separation
from web.companion_separation import create_companion_separation_blueprint

LIGHTROOM = "Adobe Photoshop Lightroom Classic 12.2.1 (Windows)"
BOX = {"box": {"x": .3, "y": .3, "w": .4, "h": .4}, "confidence": .9, "category": "animal"}


@pytest.mark.parametrize(("software", "edited"), [
    (LIGHTROOM, True), ("Capture One 23 Macintosh", True), ("darktable 4.6.0", True),
    ("Ver.1.10", False), ("NIKON Z 8 Ver.03.10", False), ("S918BXXU3AWGJ", False),
    ("Microsoft Windows Photo Viewer 6.1.7600.16385", False), (9.2, False), (None, False),
])
def test_editor_software_is_told_from_camera_firmware(software, edited):
    assert is_editor_software(software) is edited
    assert is_edited_export({"EXIF": {"Software": software}}) is edited


class Folder:
    """A RAW and a JPEG of one exposure, with metadata the test controls."""

    def __init__(self, tmp_path, monkeypatch):
        from db import Database

        self.path = tmp_path / "photos"
        self.path.mkdir()
        self.raw = self.path / "IMG_1.nef"
        self.jpeg = self.path / "IMG_1.jpg"
        self.raw.write_bytes(b"\x00" * 200)
        Image.new("RGB", (60, 40), "green").save(self.jpeg)
        self.raw_time = self.jpeg_time = "2023:09:20 15:41:14"
        self.software = LIGHTROOM
        self.sizes = {".nef": (800, 600), ".jpg": (600, 400)}
        self.vireo_dir = tmp_path / "vireo"
        self.thumbs = self.vireo_dir / "thumbnails"
        self.thumbs.mkdir(parents=True)
        self.db = Database(str(self.vireo_dir / "vireo.db"))
        for module in (scanner.scan_run, companion_separation):
            monkeypatch.setattr(module, "extract_metadata", self._metadata)

    def _metadata(self, paths, **_kwargs):
        result = {}
        for path in filter(os.path.exists, paths):
            ext = os.path.splitext(path)[1].lower()
            width, height = self.sizes[ext]
            jpeg = ext == ".jpg"
            result[path] = {
                "File": {"ImageWidth": width, "ImageHeight": height},
                "EXIF": {
                    "Make": "NIKON CORPORATION", "Model": "NIKON D850",
                    "Software": self.software if jpeg else "Ver.1.10",
                    "DateTimeOriginal": self.jpeg_time if jpeg else self.raw_time,
                    "ImageWidth": width, "ImageHeight": height,
                },
            }
        return result

    def scan(self, **options):
        scan(str(self.path), self.db, options=ScanOptions(
            vireo_dir=str(self.vireo_dir), thumb_cache_dir=str(self.thumbs), **options,
        ))
        return self.photos()

    def photos(self):
        return {r["filename"]: r for r in self.db.conn.execute("SELECT * FROM photos")}

    def boxes(self, photo_id):
        return self.db.conn.execute(
            "SELECT * FROM detections WHERE photo_id=? ORDER BY detector_model", (photo_id,),
        ).fetchall()

    def separate(self, *ids):
        return companion_separation.separate(
            self.db, list(ids), vireo_dir=str(self.vireo_dir), thumb_cache_dir=str(self.thumbs),
        )


@pytest.fixture
def folder(tmp_path, monkeypatch):
    made = Folder(tmp_path, monkeypatch)
    yield made
    made.db.close()


@pytest.mark.parametrize("extract_full_metadata", [True, False])
@pytest.mark.parametrize(("software", "names"), [
    (LIGHTROOM, {"IMG_1.nef", "IMG_1.jpg"}), ("Ver.1.10", {"IMG_1.nef"}),
])
def test_first_scan_keeps_only_an_edited_jpeg_separate(folder, software, names, extract_full_metadata):
    folder.software = software
    assert folder.scan(extract_full_metadata=extract_full_metadata).keys() == names
    assert folder.scan(incremental=True, extract_full_metadata=extract_full_metadata).keys() == names


@pytest.mark.parametrize("stored_exif", [
    None,
    {},
    {"EXIF": {"Software": "Ver.1.10", "Make": "NIKON CORPORATION"}},
])
def test_correcting_the_raws_clock_does_not_fold_an_edited_jpeg_in(folder, stored_exif):
    """Times 8 hours apart kept them separate; equal times must not merge them."""
    folder.raw_time = "2023:09:20 07:41:14"
    before = folder.scan()
    if stored_exif is not None:
        folder.db.conn.execute(
            "UPDATE photos SET exif_data=? WHERE id=?",
            (json.dumps(stored_exif), before["IMG_1.jpg"]["id"]),
        )
        folder.db.commit()
    folder.raw_time = folder.jpeg_time
    after = folder.scan(extract_full_metadata=stored_exif is None)
    assert after["IMG_1.nef"]["timestamp"] == after["IMG_1.jpg"]["timestamp"]
    assert {n: r["id"] for n, r in after.items()} == {n: r["id"] for n, r in before.items()}
    assert after["IMG_1.nef"]["companion_path"] is None
    exif = json.loads(after["IMG_1.jpg"]["exif_data"])["EXIF"]
    assert exif["Software"] == LIGHTROOM
    if stored_exif and "EXIF" in stored_exif:
        assert exif["Make"] == stored_exif["EXIF"]["Make"]


def test_existing_pair_survives_its_jpeg_being_edited(folder):
    folder.software = "Ver.1.10"
    folder.scan()
    folder.software = LIGHTROOM
    Image.new("RGB", (60, 40), "blue").save(folder.jpeg)
    photos = folder.scan()
    assert photos.keys() == {"IMG_1.nef"}
    assert photos["IMG_1.nef"]["companion_path"] == "IMG_1.jpg"


@pytest.mark.parametrize(("jpeg_size", "kept"), [
    ((792, 594), {"full-image", "megadetector-v6"}),
    ((594, 792), {"full-image", "megadetector-v6"}),
    ((600, 450), {"full-image"}),
    ((800, 450), {"full-image"}),
])
def test_merge_carries_boxes_only_between_matching_frames(folder, jpeg_size, kept):
    folder.software = "Ver.1.10"
    folder.sizes[".jpg"] = jpeg_size
    folder.raw_time = "2023:09:20 07:41:14"
    jpeg_id = folder.scan()["IMG_1.jpg"]["id"]
    folder.db.detections.save(jpeg_id, [BOX], detector_model="megadetector-v6")
    folder.db.detections.save(
        jpeg_id, [{**BOX, "box": {"x": 0, "y": 0, "w": 1, "h": 1}}], detector_model="full-image",
    )
    folder.db.commit()
    folder.raw_time = folder.jpeg_time
    photos = folder.scan()
    assert photos.keys() == {"IMG_1.nef"}
    assert {b["detector_model"] for b in folder.boxes(photos["IMG_1.nef"]["id"])} == kept


@pytest.fixture
def folded(folder):
    """A RAW that already holds the edited JPEG, its box, and its decisions."""
    folder.software = "Ver.1.10"
    raw_id = folder.scan()["IMG_1.nef"]["id"]
    folder.software = LIGHTROOM
    db = folder.db
    db.detections.save(raw_id, [BOX], detector_model="megadetector-v6")
    db.conn.execute("UPDATE detections SET runtime_fingerprint=?", (COMPANION_FRAME_RUNTIME,))
    db.detections.save(
        raw_id, [{**BOX, "box": {"x": .1, "y": .1, "w": .2, "h": .2}}], detector_model="own",
    )
    db.conn.execute("UPDATE photos SET flag='flagged', rating=4 WHERE id=?", (raw_id,))
    db.conn.execute(
        "INSERT INTO species_representatives(species, photo_id, selected_order) VALUES('Common raven', ?, 1)",
        (raw_id,),
    )
    db.conn.execute("INSERT INTO keywords(id, name) VALUES(900, 'Common raven')")
    db.conn.execute("INSERT INTO photo_keywords(photo_id, keyword_id) VALUES(?, 900)", (raw_id,))
    db.commit()
    path = representative_feedback.location(db._db_path, db.catalog_key)
    path.write_text(json.dumps({"version": 1, "excluded": [], "choices": [
        {"species": "Common raven", "preferred": 99999, "filename": "IMG_1.jpg"},
        {"species": "Other", "preferred": 88888, "filename": "IMG_2.jpg"},
    ], "published": [{"species": "Common raven", "preferred": 99999, "filename": "IMG_1.jpg"}]}))
    return raw_id


def test_separating_returns_the_edited_photo_and_its_decisions(folder, folded):
    display = folder.thumbs / f"{folded}_jpeg.jpg"
    display.write_bytes(b"render of the JPEG")
    result = folder.separate(folded)
    photos = folder.photos()
    raw, jpeg = photos["IMG_1.nef"], photos["IMG_1.jpg"]
    assert result == companion_separation.SeparationResult({folded: jpeg["id"]}, {}, True)
    assert raw["companion_path"] is None
    assert (raw["flag"], jpeg["flag"], jpeg["rating"]) == ("none", "flagged", 4)
    assert (jpeg["width"], jpeg["height"], jpeg["timestamp"]) == (600, 400, raw["timestamp"])
    assert jpeg["camera_model"] == "NIKON D850"
    assert [b["detector_model"] for b in folder.boxes(raw["id"])] == ["own"]
    assert [b["detector_model"] for b in folder.boxes(jpeg["id"])] == ["megadetector-v6"]
    rows = folder.db.conn.execute
    assert [r[0] for r in rows("SELECT photo_id FROM species_representatives")] == [jpeg["id"]]
    assert {r[0] for r in rows("SELECT photo_id FROM photo_keywords WHERE keyword_id=900")} == {raw["id"], jpeg["id"]}
    assert folder.db.photos.get(jpeg["id"], verify_workspace=True) is not None
    assert not display.exists()

    saved = representative_feedback.preferences(folder.db)
    assert [c["preferred"] for c in saved["choices"]] == [jpeg["id"], 88888]
    assert saved["published"][0]["preferred"] == jpeg["id"]

    # The next scans, which see equal capture times, leave both photos alone.
    for incremental in (True, False):
        after = folder.scan(incremental=incremental)
        assert {n: r["id"] for n, r in after.items()} == {"IMG_1.nef": raw["id"], "IMG_1.jpg": jpeg["id"]}


def _verdicts(db, photo_id):
    return [tuple(row) for row in db.conn.execute(
        "SELECT subject_verdict, kept_subject FROM detections WHERE photo_id=? AND detector_model='megadetector-v6'",
        (photo_id,),
    )]


def test_separating_keeps_a_rejected_region_rejected(folder, folded):
    db = folder.db
    box_id = db.conn.execute(
        "SELECT id FROM detections WHERE detector_model='megadetector-v6'",
    ).fetchone()[0]
    db.detections.set_subject_verdict(box_id, "not_animal")
    db.commit()
    jpeg_id = folder.separate(folded).separated[folded]
    assert _verdicts(db, jpeg_id) == [("not_animal", 0)]


def test_detecting_again_replaces_the_marker_and_keeps_the_verdict(folder, folded):
    db = folder.db
    jpeg_id = folder.separate(folded).separated[folded]
    (box,) = folder.boxes(jpeg_id)
    db.detections.set_subject_verdict(box["id"], "not_animal")
    db.detections.save(jpeg_id, [BOX], detector_model="megadetector-v6", runtime_fingerprint="measured")
    rows = db.conn.execute(
        "SELECT id, runtime_fingerprint, subject_verdict FROM detections WHERE photo_id=?", (jpeg_id,),
    ).fetchall()
    assert [tuple(row) for row in rows] == [(box["id"], "measured", "not_animal")]


def test_merging_onto_the_same_region_takes_its_rejection(folder):
    """A RAW already holding the JPEG's region learns that it was rejected."""
    folder.software = "Ver.1.10"
    folder.sizes[".jpg"] = (594, 792)
    folder.raw_time = "2023:09:20 07:41:14"
    photos = folder.scan()
    db = folder.db
    for name in ("IMG_1.nef", "IMG_1.jpg"):
        db.detections.save(photos[name]["id"], [BOX], detector_model="megadetector-v6")
    (box,) = folder.boxes(photos["IMG_1.jpg"]["id"])
    db.detections.set_subject_verdict(box["id"], "not_animal")
    db.commit()
    folder.raw_time = folder.jpeg_time
    photos = folder.scan()
    assert photos.keys() == {"IMG_1.nef"}
    assert _verdicts(db, photos["IMG_1.nef"]["id"]) == [("not_animal", 0)]


def test_separating_leaves_unsuitable_photos_alone(folder, folded):
    folder.software = "Ver.1.10"
    assert "not exported by a photo editor" in folder.separate(folded).skipped[folded]
    folder.software = LIGHTROOM
    parked = folder.jpeg.rename(folder.path / "parked")
    assert "could not be read" in folder.separate(folded).skipped[folded]
    parked.rename(folder.jpeg)
    assert folder.separate(12345).skipped == {12345: "Photo not found"}
    assert folder.photos().keys() == {"IMG_1.nef"}
    assert folder.separate(folded).separated
    assert folder.separate(folded).skipped == {folded: "This photo has no paired JPEG"}


def test_a_file_changed_since_its_scan_is_read_again(folder, folded):
    os.utime(folder.jpeg, (1, 1))
    assert folder.separate(folded).separated
    jpeg = folder.photos()["IMG_1.jpg"]
    assert (jpeg["file_hash"], jpeg["file_mtime"]) == (None, None)
    rescanned = folder.scan(incremental=True)["IMG_1.jpg"]
    assert rescanned["id"] == jpeg["id"]
    assert rescanned["file_hash"] and rescanned["file_mtime"] == 1
    assert folder.boxes(jpeg["id"])


def test_a_failed_separation_changes_nothing(folder, folded, monkeypatch):
    before = [tuple(r) for r in folder.db.conn.execute("SELECT * FROM photos")]
    monkeypatch.setattr(
        companion_separation, "rekey_detections", lambda *_a: (_ for _ in ()).throw(RuntimeError("disk")),
    )
    with pytest.raises(RuntimeError, match="disk"):
        folder.separate(folded)
    assert [tuple(r) for r in folder.db.conn.execute("SELECT * FROM photos")] == before
    assert len(folder.boxes(folded)) == 2


def test_busy_choices_file_is_reported(folder, folded):
    path = representative_feedback.location(folder.db._db_path, folder.db.catalog_key)
    path.with_suffix(".lock").touch()
    result = folder.separate(folded)
    assert result.separated and result.choices_saved is False


def test_batch_separation_leaves_ambiguous_website_choices_unresolved(folder):
    dated = folder.path / "2023-09-21"
    dated.mkdir()
    (dated / folder.raw.name).write_bytes(b"\x01" * 200)
    Image.new("RGB", (60, 40), "blue").save(dated / folder.jpeg.name)
    (dated / "IMG_2.nef").write_bytes(b"\x02" * 200)
    Image.new("RGB", (60, 40), "red").save(dated / "IMG_2.jpg")
    folder.software = "Ver.1.10"
    folder.scan()
    db = folder.db
    pairs = db.conn.execute("SELECT id, folder_id, companion_path FROM photos ORDER BY id").fetchall()
    assert sorted(p["companion_path"] for p in pairs) == ["IMG_1.jpg", "IMG_1.jpg", "IMG_2.jpg"]
    assert len({p["folder_id"] for p in pairs if p["companion_path"] == "IMG_1.jpg"}) == 2
    folder.software = LIGHTROOM
    path = representative_feedback.location(db._db_path, db.catalog_key)
    path.write_text(json.dumps({
        "version": 1, "excluded": [],
        "published": [{"species": "Common raven", "preferred": 99999, "filename": "IMG_1.jpg"}],
        "choices": [
            {"species": "Common raven", "preferred": 88888, "filename": "IMG_1.jpg"},
            {"species": "Other", "preferred": 77777, "filename": "IMG_2.jpg"},
        ],
    }))

    app = Flask(__name__)
    app.config["THUMB_CACHE_DIR"] = str(folder.thumbs)
    app.register_blueprint(create_companion_separation_blueprint(
        lambda: db, lambda message, status: ({"error": message}, status), app.config,
    ))
    raw_ids = [p["id"] for p in pairs]
    response = app.test_client().post("/api/photos/separate-edited-jpegs", json={"photo_ids": raw_ids})
    assert response.status_code == 200
    result = response.get_json()
    separated = {p["raw_photo_id"]: p["photo_id"] for p in result["separated"]}
    assert separated.keys() == set(raw_ids)
    assert not result["skipped"]
    assert result["website_choices_saved"] is False
    saved = representative_feedback.preferences(db)
    unique_raw = next(p["id"] for p in pairs if p["companion_path"] == "IMG_2.jpg")
    assert [c["preferred"] for c in saved["published"]] == [99999]
    assert [c["preferred"] for c in saved["choices"]] == [88888, separated[unique_raw]]


def test_route_reports_each_photo(app_and_db):
    app, db = app_and_db
    client = app.test_client()
    photo_id = db.conn.execute("SELECT id FROM photos LIMIT 1").fetchone()[0]
    response = client.post("/api/photos/separate-edited-jpegs", json={"photo_ids": [photo_id]})
    assert response.get_json() == {
        "separated": [], "website_choices_saved": True,
        "skipped": [{"photo_id": photo_id, "reason": "This photo has no paired JPEG"}],
    }
    for bad in ({}, [], {"photo_ids": []}, {"photo_ids": ["1"]}, {"photo_ids": [True]}, {"photo_ids": [1] * 201}):
        assert client.post("/api/photos/separate-edited-jpegs", json=bad).status_code == 400
